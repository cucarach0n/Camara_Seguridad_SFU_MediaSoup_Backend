import {
  BadRequestException,
  ForbiddenException,
  forwardRef,
  Inject,
  Injectable,
  Logger,
  NotFoundException,
  OnModuleInit,
  UnauthorizedException,
} from '@nestjs/common';
import { JwtService } from '@nestjs/jwt';
import { InjectRepository } from '@nestjs/typeorm';
import { Repository } from 'typeorm';
import * as crypto from 'crypto';
import * as fs from 'fs';
import * as path from 'path';
import { execFile } from 'child_process';
import { TransmisionesService } from '../transmisiones/transmisiones.service';
import { GrabacionesService } from '../grabaciones/grabaciones.service';
import { LogsService } from '../logs/logs.service';
import { Usuario } from '../usuarios/entities/usuario.entity';
import { DvrUploaderService } from './dvr-uploader.service';
import { buildCameraRelativeDir, getRecordingsRoot, resolveRecordingPath } from './storage-path.util';

export interface GatewayEdgeJwtPayload {
  scope: 'gateway-edge-upload';
  gatewayId: string;
  gatewayDbId: number;
}

interface EdgeUploadSessionMeta {
  uploadId: string;
  gatewayId: string;
  gatewayDbId: number;
  cameraId: string;
  transmisionId: number;
  userId: number;
  fileName: string;
  totalSize: number;
  totalChunks: number;
  sha256: string;
  createdAt: number;
}

interface TranscodeTask {
  sourcePath: string;
  targetPath: string;
  streamerId: string;
  cameraId: string;
  fileName: string;
}

@Injectable()
export class EdgeUploadService implements OnModuleInit {
  private readonly logger = new Logger(EdgeUploadService.name);
  private readonly stagingRoot = path.join(getRecordingsRoot(), '.edge-uploads');
  private readonly transcodeQueueDir = path.join(this.stagingRoot, 'transcode-queue');
  private readonly FILE_NAME_REGEX = /^rec__rtsp-[a-zA-Z0-9_-]+__\d+__\d+__\d{8}_\d{6}\.mp4$/;
  private readonly transcodeQueue: TranscodeTask[] = [];
  private isTranscoding = false;
  private syncedClipsCount = 0;

  constructor(
    private readonly jwtService: JwtService,
    private readonly transmisionesService: TransmisionesService,
    private readonly grabacionesService: GrabacionesService,
    @Inject(forwardRef(() => DvrUploaderService))
    private readonly dvrUploaderService: DvrUploaderService,
    private readonly logsService: LogsService,
    @InjectRepository(Usuario)
    private readonly usuariosRepo: Repository<Usuario>,
  ) {}

  onModuleInit() {
    if (!fs.existsSync(this.stagingRoot)) {
      fs.mkdirSync(this.stagingRoot, { recursive: true });
    }
    if (!fs.existsSync(this.transcodeQueueDir)) {
      fs.mkdirSync(this.transcodeQueueDir, { recursive: true });
    }
    this.cleanupStaleStagingSessions();
  }

  public getStats() {
    return {
      syncedClipsCount: this.syncedClipsCount,
      transcodeQueueLength: this.transcodeQueue.length + (this.isTranscoding ? 1 : 0),
    };
  }

  public verifyGatewayToken(authHeader?: string): GatewayEdgeJwtPayload {
    if (!authHeader || !authHeader.startsWith('Bearer ')) {
      throw new UnauthorizedException('Token Bearer de Gateway requerido');
    }
    const token = authHeader.slice('Bearer '.length).trim();
    try {
      const payload = this.jwtService.verify<GatewayEdgeJwtPayload>(token);
      if (payload?.scope !== 'gateway-edge-upload' || !payload.gatewayId || !payload.gatewayDbId) {
        throw new UnauthorizedException('Alcance de token inválido para subida Edge');
      }
      return payload;
    } catch {
      throw new UnauthorizedException('Token de subida Edge inválido o expirado');
    }
  }

  private getSessionDir(uploadId: string): string {
    if (!/^[a-f0-9-]{16,64}$/i.test(uploadId)) {
      throw new BadRequestException('uploadId inválido');
    }
    return path.join(this.stagingRoot, uploadId);
  }

  private readSessionMeta(uploadId: string): EdgeUploadSessionMeta {
    const metaPath = path.join(this.getSessionDir(uploadId), 'meta.json');
    if (!fs.existsSync(metaPath)) {
      throw new NotFoundException('Sesión de subida Edge no encontrada o expirada');
    }
    return JSON.parse(fs.readFileSync(metaPath, 'utf8')) as EdgeUploadSessionMeta;
  }

  private listUploadedChunks(sessionDir: string): number[] {
    if (!fs.existsSync(sessionDir)) return [];
    const chunks: number[] = [];
    for (const name of fs.readdirSync(sessionDir)) {
      const m = name.match(/^chunk_(\d+)\.part$/);
      if (m) chunks.push(parseInt(m[1], 10));
    }
    chunks.sort((a, b) => a - b);
    return chunks;
  }

  async initUpload(
    gw: GatewayEdgeJwtPayload,
    body: {
      fileName: string;
      cameraId: string;
      transmisionId: number;
      userId: number;
      totalSize: number;
      totalChunks: number;
      sha256: string;
      existingUploadId?: string;
    },
  ) {
    const fileName = String(body?.fileName || '').trim();
    if (!this.FILE_NAME_REGEX.test(fileName)) {
      throw new BadRequestException('Nombre de archivo Edge inválido');
    }
    const transmisionId = Number(body.transmisionId);
    const totalSize = Number(body.totalSize);
    const totalChunks = Number(body.totalChunks);
    const sha256 = String(body.sha256 || '').trim().toLowerCase();

    if (!transmisionId || totalSize < 1024 || totalSize > 1024 * 1024 * 1024 || totalChunks < 1 || totalChunks > 256) {
      throw new BadRequestException('Metadatos de tamaño o bloques inválidos');
    }
    if (!/^[a-f0-9]{64}$/.test(sha256)) {
      throw new BadRequestException('Checksum SHA-256 inválido');
    }

    // Validar que la cámara pertenece al gateway autenticado
    const transmision = await this.transmisionesService.findById(transmisionId, true);
    if (!transmision || Number(transmision.gateway_id) !== Number(gw.gatewayDbId)) {
      throw new ForbiddenException('La cámara no pertenece al Gateway autenticado');
    }

    // Idempotencia: si el clip ya existe en tabla grabaciones, evitar duplicados
    const existing = await this.grabacionesService.findByFileName(fileName);
    if (existing) {
      return { duplicate: true, grabacionId: existing.id };
    }

    // Intentar reanudar sesión previa si el Gateway envió existingUploadId válido
    if (body.existingUploadId && /^[a-f0-9-]{16,64}$/i.test(body.existingUploadId)) {
      const prevDir = path.join(this.stagingRoot, body.existingUploadId);
      const prevMetaPath = path.join(prevDir, 'meta.json');
      if (fs.existsSync(prevMetaPath)) {
        try {
          const prevMeta = JSON.parse(fs.readFileSync(prevMetaPath, 'utf8')) as EdgeUploadSessionMeta;
          if (
            prevMeta.gatewayDbId === gw.gatewayDbId &&
            prevMeta.fileName === fileName &&
            prevMeta.sha256 === sha256 &&
            prevMeta.totalChunks === totalChunks
          ) {
            return {
              duplicate: false,
              uploadId: prevMeta.uploadId,
              uploadedChunks: this.listUploadedChunks(prevDir),
            };
          }
        } catch {}
      }
    }

    const uploadId = crypto.randomUUID();
    const sessionDir = this.getSessionDir(uploadId);
    fs.mkdirSync(sessionDir, { recursive: true });

    const meta: EdgeUploadSessionMeta = {
      uploadId,
      gatewayId: gw.gatewayId,
      gatewayDbId: gw.gatewayDbId,
      cameraId: String(body.cameraId || transmisionId),
      transmisionId,
      userId: Number(transmision.user_id || body.userId),
      fileName,
      totalSize,
      totalChunks,
      sha256,
      createdAt: Date.now(),
    };
    fs.writeFileSync(path.join(sessionDir, 'meta.json'), JSON.stringify(meta));

    return {
      duplicate: false,
      uploadId,
      uploadedChunks: [],
    };
  }

  getChunkTargetPath(gw: GatewayEdgeJwtPayload, uploadId: string, chunkIndex: number): string {
    const meta = this.readSessionMeta(uploadId);
    if (meta.gatewayDbId !== gw.gatewayDbId) {
      throw new ForbiddenException('Sesión de subida pertenece a otro Gateway');
    }
    if (!Number.isInteger(chunkIndex) || chunkIndex < 0 || chunkIndex >= meta.totalChunks) {
      throw new BadRequestException('Índice de bloque fuera de rango');
    }
    return path.join(this.getSessionDir(uploadId), `chunk_${chunkIndex}.part`);
  }

  async completeUpload(gw: GatewayEdgeJwtPayload, uploadId: string, expectedSha256?: string) {
    const meta = this.readSessionMeta(uploadId);
    if (meta.gatewayDbId !== gw.gatewayDbId) {
      throw new ForbiddenException('Sesión de subida pertenece a otro Gateway');
    }

    const sessionDir = this.getSessionDir(uploadId);
    const uploaded = this.listUploadedChunks(sessionDir);
    if (uploaded.length !== meta.totalChunks) {
      throw new BadRequestException(`Faltan bloques por subir (${uploaded.length}/${meta.totalChunks})`);
    }

    const assembledPath = path.join(sessionDir, 'assembled.mp4');
    const hash = crypto.createHash('sha256');
    let assembledBytes = 0;

    // Ensamblar bloques secuencialmente en streaming calculando SHA-256 sin cargar en RAM
    const out = fs.createWriteStream(assembledPath);
    try {
      for (let i = 0; i < meta.totalChunks; i++) {
        const partPath = path.join(sessionDir, `chunk_${i}.part`);
        if (!fs.existsSync(partPath)) {
          throw new BadRequestException(`Falta bloque ${i}`);
        }
        await new Promise<void>((resolve, reject) => {
          const rs = fs.createReadStream(partPath);
          rs.on('data', (chunk: Buffer) => {
            hash.update(chunk);
            assembledBytes += chunk.length;
          });
          rs.on('error', reject);
          rs.on('end', resolve);
          rs.pipe(out, { end: false });
        });
      }
      await new Promise<void>((resolve, reject) => {
        out.on('finish', resolve);
        out.on('error', reject);
        out.end();
      });
    } catch (err) {
      out.destroy();
      try { fs.unlinkSync(assembledPath); } catch {}
      throw err;
    }

    const computedSha = hash.digest('hex');
    const targetSha = (expectedSha256 || meta.sha256).trim().toLowerCase();
    if (computedSha !== targetSha) {
      try { fs.unlinkSync(assembledPath); } catch {}
      throw new BadRequestException(`Checksum SHA-256 no coincide (esperado=${targetSha}, calculado=${computedSha})`);
    }

    // Resolver carpeta destino de la cámara en recordings/<user>/<cam>/
    const transmision = await this.transmisionesService.findById(meta.transmisionId, true);
    let username = transmision?.usuario?.username || null;
    if (!username && meta.userId) {
      const user = await this.usuariosRepo.findOne({ where: { id: meta.userId } });
      username = user?.username || null;
    }
    const relDir = buildCameraRelativeDir(username, meta.userId, transmision?.nombre || null, meta.transmisionId);
    const destDir = resolveRecordingPath(relDir);
    if (!fs.existsSync(destDir)) {
      fs.mkdirSync(destDir, { recursive: true });
    }

    const finalTargetPath = path.join(destDir, meta.fileName);
    const streamerId = `rtsp-${meta.cameraId}`;
    const videoCodec = await this.detectVideoCodec(assembledPath);
    const shouldTranscodeHevc =
      process.env.DVR_EDGE_TRANSCODE_HEVC !== 'false' &&
      (videoCodec === 'hevc' || videoCodec === 'h265');

    if (shouldTranscodeHevc) {
      // Mover a cola asíncrona de transcodificación HEVC -> H.264 para compatibilidad universal en navegadores
      const queuedPath = path.join(this.transcodeQueueDir, `${uploadId}_${meta.fileName}`);
      this.moveFileSafe(assembledPath, queuedPath);
      this.removeDirSafe(sessionDir);

      this.transcodeQueue.push({
        sourcePath: queuedPath,
        targetPath: finalTargetPath,
        streamerId,
        cameraId: meta.cameraId,
        fileName: meta.fileName,
      });
      void this.processTranscodeQueue();
    } else {
      this.moveFileSafe(assembledPath, finalTargetPath);
      this.removeDirSafe(sessionDir);
      // Disparar indexación inmediata en BD + Google Drive
      setTimeout(() => {
        void this.dvrUploaderService.processAllImmediate(streamerId).catch((e) =>
          this.logger.error(`Error indexando clip Edge ${meta.fileName}: ${e.message}`),
        );
      }, 500);
    }

    this.syncedClipsCount++;
    this.logger.log(
      `[Edge Upload] Recibido y verificado clip de contingencia ${meta.fileName} (${Math.round(assembledBytes / 1024 / 1024)} MB, codec=${videoCodec}${shouldTranscodeHevc ? ' -> cola H.264' : ''}) desde ${gw.gatewayId}`,
    );
    await this.logsService
      .info(
        'DVR_EDGE',
        `Clip de contingencia Edge recibido y verificado (${meta.fileName}, ${Math.round(assembledBytes / 1024 / 1024)} MB${shouldTranscodeHevc ? ', transcodificando HEVC->H.264' : ''})`,
        meta.cameraId,
        { gatewayId: gw.gatewayId, fileName: meta.fileName, bytes: assembledBytes, videoCodec, shouldTranscodeHevc },
      )
      .catch(() => {});

    return {
      success: true,
      fileName: meta.fileName,
      bytes: assembledBytes,
      videoCodec,
      queuedTranscode: shouldTranscodeHevc,
      grabacionId: null,
    };
  }

  private detectVideoCodec(filePath: string): Promise<string> {
    return new Promise((resolve) => {
      execFile(
        'ffprobe',
        ['-v', 'error', '-select_streams', 'v:0', '-show_entries', 'stream=codec_name', '-of', 'default=nw=1:nk=1', filePath],
        { timeout: 10_000 },
        (err, stdout) => {
          if (err) return resolve('unknown');
          resolve(String(stdout || '').trim().toLowerCase() || 'unknown');
        },
      );
    });
  }

  private async processTranscodeQueue() {
    if (this.isTranscoding) return;
    this.isTranscoding = true;

    try {
      while (this.transcodeQueue.length > 0) {
        const task = this.transcodeQueue.shift()!;
        if (!fs.existsSync(task.sourcePath)) continue;

        const tmpOut = `${task.targetPath}.faststart.mp4`;
        const ok = await new Promise<boolean>((resolve) => {
          const args = [
            '-y',
            '-i', task.sourcePath,
            '-c:v', 'libx264',
            '-preset', 'veryfast',
            '-crf', '24',
            '-pix_fmt', 'yuv420p',
            '-c:a', 'copy',
            '-movflags', '+faststart',
            tmpOut,
          ];
          execFile('ffmpeg', args, { timeout: 600_000 }, (err) => {
            if (err) {
              this.logger.warn(
                `[Edge Upload] Falló transcodificación HEVC->H.264 para ${task.fileName}: ${err.message}. Conservando original.`,
              );
              try { if (fs.existsSync(tmpOut)) fs.unlinkSync(tmpOut); } catch {}
              resolve(false);
              return;
            }
            resolve(true);
          });
        });

        if (ok && fs.existsSync(tmpOut)) {
          this.moveFileSafe(tmpOut, task.targetPath);
          try { fs.unlinkSync(task.sourcePath); } catch {}
          this.logger.log(`[Edge Upload] Transcodificación HEVC -> H.264 completada para ${task.fileName}.`);
        } else {
          // Fallback seguro: nunca perder el clip aunque falle transcodificación
          this.moveFileSafe(task.sourcePath, task.targetPath);
        }

        await this.dvrUploaderService.processAllImmediate(task.streamerId).catch((e) =>
          this.logger.error(`Error indexando clip Edge transcodificado ${task.fileName}: ${e.message}`),
        );
      }
    } finally {
      this.isTranscoding = false;
    }
  }

  private moveFileSafe(src: string, dst: string) {
    const dir = path.dirname(dst);
    if (!fs.existsSync(dir)) fs.mkdirSync(dir, { recursive: true });
    try {
      fs.renameSync(src, dst);
    } catch {
      fs.copyFileSync(src, dst);
      try { fs.unlinkSync(src); } catch {}
    }
  }

  private removeDirSafe(dirPath: string) {
    try {
      fs.rmSync(dirPath, { recursive: true, force: true });
    } catch {}
  }

  private cleanupStaleStagingSessions() {
    try {
      const cutoff = Date.now() - 24 * 60 * 60 * 1000;
      for (const entry of fs.readdirSync(this.stagingRoot, { withFileTypes: true })) {
        if (!entry.isDirectory() || entry.name === 'transcode-queue') continue;
        const full = path.join(this.stagingRoot, entry.name);
        try {
          const st = fs.statSync(full);
          if (st.mtimeMs < cutoff) {
            this.removeDirSafe(full);
          }
        } catch {}
      }
    } catch {}
  }
}
