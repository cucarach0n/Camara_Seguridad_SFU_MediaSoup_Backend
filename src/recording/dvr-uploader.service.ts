import { Injectable, Logger, forwardRef, Inject, OnApplicationBootstrap } from '@nestjs/common';
import { Cron, CronExpression } from '@nestjs/schedule';
import { InjectRepository } from '@nestjs/typeorm';
import { Repository } from 'typeorm';
import { GoogleDriveService } from '../google-drive/google-drive.service';
import { GrabacionesService } from '../grabaciones/grabaciones.service';
import { DeteccionesService } from '../detecciones/detecciones.service';
import { TransmisionesService } from '../transmisiones/transmisiones.service';
import { RecordingService } from './recording.service';
import { Usuario } from '../usuarios/entities/usuario.entity';
import {
  buildCameraDateRelativeDir,
  buildCameraFolder,
  buildUserFolder,
  formatDateFolder,
  getRecordingsRoot,
  resolveRecordingPath,
} from './storage-path.util';
import * as fs from 'fs';
import * as path from 'path';
import { execFile } from 'child_process';
const ffmpeg = require('fluent-ffmpeg');

@Injectable()
export class DvrUploaderService implements OnApplicationBootstrap {
  private readonly logger = new Logger(DvrUploaderService.name);
  private readonly recordingsDir = getRecordingsRoot();
  private isIndexingLocal = false;
  private isUploadingDrive = false;
  private pendingDriveRescan = false;
  private pendingImmediateStreamers: Set<string> = new Set();
  private missingLocalDriveIds: Set<number> = new Set();

  constructor(
    private googleDriveService: GoogleDriveService,
    private grabacionesService: GrabacionesService,
    private deteccionesService: DeteccionesService,
    private transmisionesService: TransmisionesService,
    @Inject(forwardRef(() => RecordingService))
    private recordingService: RecordingService,
    @InjectRepository(Usuario)
    private usuariosRepo: Repository<Usuario>,
  ) {}

  onApplicationBootstrap() {
    // Al iniciar el backend, indexar cualquier grabación pendiente en disco sin esperar al cron de 5 min
    setTimeout(() => {
      this.processLocalFiles(true)
        .then(() => this.triggerDriveUploadQueue())
        .catch((e) => this.logger.error(`Error en indexación inicial de DVR: ${e.message}`));
    }, 4000);
  }

  /**
   * Consolida un MP4 fragmentado (frag_keyframe+empty_moov) en un MP4 estándar con
   * átomo moov al inicio (+faststart) sin recodificar (-c copy), escribiendo directamente
   * en targetFilePath (que puede estar dentro de la subcarpeta diaria YYYY-MM-DD).
   */
  private remuxToFaststart(sourcePath: string, targetFilePath: string): Promise<boolean> {
    return new Promise((resolve) => {
      if (!sourcePath.endsWith('.mp4')) return resolve(false);

      const targetDir = path.dirname(targetFilePath);
      if (!fs.existsSync(targetDir)) {
        fs.mkdirSync(targetDir, { recursive: true });
      }

      const tmpPath = targetFilePath.replace(/\.mp4$/i, '.faststart.mp4');
      const args = [
        '-y',
        '-i', sourcePath,
        '-c', 'copy',
        '-movflags', '+faststart',
        tmpPath,
      ];

      execFile('ffmpeg', args, { timeout: 120000 }, (err) => {
        if (err) {
          this.logger.warn(`No se pudo remuxear a +faststart (${path.basename(sourcePath)}): ${err.message}`);
          try { if (fs.existsSync(tmpPath)) fs.unlinkSync(tmpPath); } catch {}
          return resolve(false);
        }

        try {
          const tmpStat = fs.statSync(tmpPath);
          if (tmpStat.size < 1024) {
            fs.unlinkSync(tmpPath);
            return resolve(false);
          }

          try {
            fs.renameSync(tmpPath, targetFilePath);
          } catch {
            // En Windows renameSync puede fallar si el destino existe; reemplazar de forma segura
            if (fs.existsSync(targetFilePath)) fs.unlinkSync(targetFilePath);
            fs.renameSync(tmpPath, targetFilePath);
          }

          // Si se reubicó a la subcarpeta diaria, eliminar el fMP4 original de la carpeta padre
          if (path.resolve(sourcePath) !== path.resolve(targetFilePath) && fs.existsSync(sourcePath)) {
            try { fs.unlinkSync(sourcePath); } catch {}
          }

          this.logger.log(`Remux +faststart completado para ${path.basename(targetFilePath)} (${Math.round(tmpStat.size / 1024 / 1024)} MB)`);
          resolve(true);
        } catch (fsErr) {
          this.logger.warn(`Error reemplazando archivo remuxeado ${path.basename(sourcePath)}: ${(fsErr as Error).message}`);
          try { if (fs.existsSync(tmpPath)) fs.unlinkSync(tmpPath); } catch {}
          resolve(false);
        }
      });
    });
  }

  private moveFileSafe(sourcePath: string, targetFilePath: string): boolean {
    if (path.resolve(sourcePath) === path.resolve(targetFilePath)) return true;
    try {
      const targetDir = path.dirname(targetFilePath);
      if (!fs.existsSync(targetDir)) {
        fs.mkdirSync(targetDir, { recursive: true });
      }
      try {
        fs.renameSync(sourcePath, targetFilePath);
      } catch {
        fs.copyFileSync(sourcePath, targetFilePath);
        fs.unlinkSync(sourcePath);
      }
      return true;
    } catch (err) {
      this.logger.warn(`No se pudo reubicar ${path.basename(sourcePath)} a carpeta diaria: ${(err as Error).message}`);
      return false;
    }
  }

  private getVideoDuration(filePath: string): Promise<number> {
    return new Promise((resolve) => {
      ffmpeg.ffprobe(filePath, (err, metadata) => {
        if (err || !metadata || !metadata.format || !metadata.format.duration) {
          return resolve(0);
        }
        resolve(Math.floor(metadata.format.duration));
      });
    });
  }

  /**
   * Recorre recursivamente recordings/ recolectando videos (.mp4, .webm, .mkv)
   * dentro de la nueva estructura <usuario>_id_<id>/<camara>_id_<id>/ y de carpetas legadas YYYY-MM-DD/.
   * Omite directorios de imágenes ('imagenes' y 'snapshots').
   */
  private collectVideoFiles(currentDir: string, acc: Array<{ filePath: string; fileName: string; relDir: string }>) {
    let entries: fs.Dirent[];
    try {
      entries = fs.readdirSync(currentDir, { withFileTypes: true });
    } catch {
      return;
    }

    for (const entry of entries) {
      const fullPath = path.join(currentDir, entry.name);
      if (entry.isDirectory()) {
        if (entry.name.startsWith('.') || entry.name === 'snapshots' || entry.name === 'imagenes') continue;
        this.collectVideoFiles(fullPath, acc);
      } else if (entry.isFile()) {
        const name = entry.name;
        if (
          !name.endsWith('.faststart.mp4') &&
          (name.endsWith('.mp4') || name.endsWith('.webm') || name.endsWith('.mkv'))
        ) {
          const relDir = path.relative(this.recordingsDir, currentDir).replace(/\\/g, '/');
          acc.push({ filePath: fullPath, fileName: name, relDir });
        }
      }
    }
  }

  // Se ejecuta cada 5 minutos: Fase 1 (indexación local rápida) + Fase 2 (cola asíncrona de Google Drive)
  @Cron(CronExpression.EVERY_5_MINUTES)
  async handleCron() {
    await this.processLocalFiles(true);
    this.triggerDriveUploadQueue();
  }

  /**
   * Procesa inmediatamente (solo indexación local: remux + BD + detecciones IA) los fragmentos cerrados
   * de un streamer específico, sin bloquearse esperando subidas lentas a Google Drive y sin tocar jamás
   * los archivos activos de otras cámaras que siguen grabando.
   */
  async processAllImmediate(targetStreamerId?: string) {
    if (targetStreamerId) {
      this.logger.debug(`Indexación local inmediata invocada solo para streamer ${targetStreamerId}...`);
      await this.processLocalFiles(false, targetStreamerId);
    } else {
      this.logger.debug('Indexación local inmediata global invocada (respetando grabaciones activas)...');
      await this.processLocalFiles(true);
    }
    this.triggerDriveUploadQueue();
  }

  private extractStreamerId(fileName: string): string | null {
    const parts = fileName.split('__');
    return parts.length >= 5 && parts[1] ? parts[1] : null;
  }

  private triggerDriveUploadQueue() {
    if (!this.googleDriveService.isEnabled()) return;
    void this.uploadPendingDriveQueue().catch((e) =>
      this.logger.error(`Error en cola de subida a Google Drive: ${e.message}`),
    );
  }

  /**
   * FASE 1 (Rápida, ~1-2s por segmento): Remux +faststart, registro en BD y vinculación IA.
   * Nunca espera a Google Drive, garantizando que los clips aparezcan casi al instante en la línea de tiempo.
   */
  private async processLocalFiles(useCoolingTime: boolean, targetStreamerId?: string) {
    if (!fs.existsSync(this.recordingsDir)) return;
    if (this.isIndexingLocal) {
      if (targetStreamerId) {
        this.pendingImmediateStreamers.add(targetStreamerId);
      }
      this.logger.debug('Indexación local DVR ya en curso; encolando solicitud.');
      return;
    }

    this.isIndexingLocal = true;
    try {
      this.logger.debug('Buscando nuevos fragmentos locales de video para indexar en BD...');
      const now = Date.now();
      const DEFAULT_COOLING_MS = 2 * 60 * 1000;

      const videoEntries: Array<{ filePath: string; fileName: string; relDir: string }> = [];
      this.collectVideoFiles(this.recordingsDir, videoEntries);

      // Identificar los archivos actualmente abiertos por cada streamer (1 normal, 2 durante relevo Make-Before-Break)
      const activeStreamers = this.recordingService.getActiveStreamerIds();
      const protectedFilePaths = this.recordingService.getProtectedFilePaths();
      const filesByActiveStreamer = new Map<string, Array<{ filePath: string; mtimeMs: number; fileName: string }>>();

      for (const entry of videoEntries) {
        const sid = this.extractStreamerId(entry.fileName);
        if (!sid || !activeStreamers.has(sid)) continue;
        try {
          const st = fs.statSync(entry.filePath);
          let list = filesByActiveStreamer.get(sid);
          if (!list) {
            list = [];
            filesByActiveStreamer.set(sid, list);
          }
          list.push({ filePath: entry.filePath, mtimeMs: st.mtimeMs, fileName: entry.fileName });
        } catch {
          // archivo puede haber sido eliminado
        }
      }

      for (const [sid, list] of filesByActiveStreamer.entries()) {
        list.sort((a, b) => (b.mtimeMs !== a.mtimeMs ? b.mtimeMs - a.mtimeMs : b.fileName.localeCompare(a.fileName)));
        const keepCount = Math.max(1, this.recordingService.getActiveSessionCount(sid));
        for (let i = 0; i < Math.min(keepCount, list.length); i++) {
          protectedFilePaths.add(path.resolve(list[i].filePath));
        }
      }

      for (const { filePath, fileName: file, relDir } of videoEntries) {
        const markerPath = `${filePath}.processed`;

        // Si ya está procesado y registrado en DB, lo ignoramos
        if (fs.existsSync(markerPath)) continue;

        // Soporte temporal para marcadores antiguos
        if (fs.existsSync(`${filePath}.uploaded`)) {
          fs.renameSync(`${filePath}.uploaded`, markerPath);
          continue;
        }

        const fileStreamerId = this.extractStreamerId(file);

        // Si fue invocado para un streamer específico que acaba de detenerse/rotar, NO tocar archivos de otras cámaras
        if (targetStreamerId && fileStreamerId !== targetStreamerId) {
          continue;
        }

        // Protección crítica: NUNCA remuxear ni reemplazar segmentos abiertos por FFmpeg (incluyendo solapamiento Make-Before-Break)
        const isStreamerActive = Boolean(fileStreamerId && this.recordingService.isRecordingActive(fileStreamerId));
        if (protectedFilePaths.has(path.resolve(filePath))) {
          this.logger.debug(`Omitiendo segmento actualmente en grabación activa/relevo: ${file}`);
          continue;
        }

        let stat: fs.Stats;
        try {
          stat = fs.statSync(filePath);
        } catch {
          continue;
        }
        const originalMtimeMs = stat.mtimeMs;
        const ageMs = now - originalMtimeMs;

        // Para el streamer recién cerrado o recién rotado (archivo cerrado no protegido):
        // 0ms si está inactivo, 1.5s si sigue activo con un nuevo proceso FFmpeg (ej. tras relevo Make-Before-Break)
        const isTarget = !useCoolingTime && Boolean(targetStreamerId) && fileStreamerId === targetStreamerId;
        const minAgeMs = isTarget ? (isStreamerActive ? 1500 : 0) : DEFAULT_COOLING_MS;

        // Si el archivo se modificó recientemente, esperar a que FFmpeg termine de cerrarlo
        if (ageMs < minAgeMs) continue;

        // Descartar archivos vacíos o truncados sin datos útiles (< 1KB)
        if (stat.size < 1024) {
          this.logger.warn(`Archivo de grabación vacío o corrupto (${stat.size} bytes), descartando: ${file}`);
          try {
            fs.writeFileSync(markerPath, '');
          } catch {}
          continue;
        }

        // El formato es: rec__streamerId__transmisionId__userId__fecha_hora.mp4
        let transmisionId: number | null = null;
        let userId: number | null = null;
        let duracion_segundos = 0;
        let startDate: Date | undefined;
        const parts = file.split('__');
        if (parts.length >= 5) {
          transmisionId = parts[2] !== 'NA' ? parseInt(parts[2], 10) : null;
          userId = parts[3] !== 'NA' ? parseInt(parts[3], 10) : null;

          try {
            const dateStr = parts[4].replace('.mp4', '').replace('.webm', '').replace('.mkv', '');
            if (dateStr.length >= 15) { // ej: 20260627_110335
              const year = parseInt(dateStr.substring(0, 4), 10);
              const month = parseInt(dateStr.substring(4, 6), 10) - 1;
              const day = parseInt(dateStr.substring(6, 8), 10);
              const hour = parseInt(dateStr.substring(9, 11), 10);
              const min = parseInt(dateStr.substring(11, 13), 10);
              const sec = parseInt(dateStr.substring(13, 15), 10);

              startDate = new Date(year, month, day, hour, min, sec);
            }
          } catch {
            this.logger.warn(`No se pudo extraer la fecha de inicio del archivo: ${file}`);
          }
        }

        // Resolver metadatos de usuario y cámara (incluyendo cámaras eliminadas lógicamente)
        let username: string | null = null;
        let cameraName: string | null = null;

        if (transmisionId) {
          try {
            const trans = await this.transmisionesService.findById(transmisionId, true);
            cameraName = trans.nombre || null;
            username = trans.usuario?.username || null;
            if (!userId && trans.user_id) userId = trans.user_id;
          } catch {
            // Cámara borrada físicamente en el pasado; se usará el nombre de carpeta si está disponible
          }
        }

        if (!username && userId) {
          const user = await this.usuariosRepo.findOne({ where: { id: userId } });
          username = user?.username || null;
        }

        // Carpeta diaria definitiva (Opción 1): <usuario>_id_<userId>/<camara>_id_<camaraId>/<YYYY-MM-DD>
        const effectiveDate = startDate || new Date(originalMtimeMs);
        const dateFolder = formatDateFolder(effectiveDate);
        const storedRelDir = userId
          ? buildCameraDateRelativeDir(username, userId, cameraName, transmisionId, effectiveDate)
          : relDir || dateFolder;
        const targetDirAbs = resolveRecordingPath(storedRelDir);
        const targetFilePath = path.join(targetDirAbs, file);
        const targetMarkerPath = `${targetFilePath}.processed`;

        // Evitar duplicados si ya existía procesado en la subcarpeta diaria
        if (fs.existsSync(targetMarkerPath)) {
          if (path.resolve(filePath) !== path.resolve(targetFilePath) && fs.existsSync(filePath)) {
            try { fs.unlinkSync(filePath); } catch {}
          }
          continue;
        }

        // Consolidar fMP4 -> MP4 +faststart directamente en la carpeta diaria YYYY-MM-DD (inmune a medianoche)
        let finalFilePath = filePath;
        if (file.endsWith('.mp4')) {
          const remuxed = await this.remuxToFaststart(filePath, targetFilePath);
          if (remuxed) {
            finalFilePath = targetFilePath;
          } else if (this.moveFileSafe(filePath, targetFilePath)) {
            finalFilePath = targetFilePath;
          }
        } else if (this.moveFileSafe(filePath, targetFilePath)) {
          finalFilePath = targetFilePath;
        }

        stat = fs.statSync(finalFilePath);
        const finalRelDir = path.relative(this.recordingsDir, path.dirname(finalFilePath)).replace(/\\/g, '/');
        const finalMarkerPath = `${finalFilePath}.processed`;

        if (startDate) {
          const duracion_matematica = Math.floor((originalMtimeMs - startDate.getTime()) / 1000);
          const duracion_real = await this.getVideoDuration(finalFilePath);
          duracion_segundos = duracion_real > 0 ? duracion_real : Math.max(0, duracion_matematica);
        }

        let grabacionId: number | null = null;
        if (userId) {
          try {
            const g = await this.grabacionesService.registrarInicio({
              user_id: userId,
              transmision_id: transmisionId,
              camara_nombre: cameraName,
              nombre_archivo: file,
              ruta_archivo: finalRelDir,
              creado_en: startDate,
            });
            grabacionId = g.id;

            await this.grabacionesService.finalizar(grabacionId, stat.size, duracion_segundos, file);

            // Vincular detecciones IA registradas durante el intervalo de este segmento MP4
            if (transmisionId && startDate) {
              await this.deteccionesService.vincularConGrabacion(
                transmisionId,
                grabacionId,
                startDate,
                duracion_segundos,
              );
            }

            // Crear el marcador junto al archivo definitivo en la carpeta diaria
            fs.writeFileSync(finalMarkerPath, '');
            this.logger.log(`Video registrado en BD y marcado como procesado: ${finalRelDir}/${file}`);
          } catch (dbErr) {
            this.logger.error(`Error registrando el fragmento ${file} en BD:`, dbErr);
            continue;
          }
        }
      }
    } finally {
      this.isIndexingLocal = false;
      if (this.pendingImmediateStreamers.size > 0) {
        const nextStreamer = this.pendingImmediateStreamers.values().next().value;
        this.pendingImmediateStreamers.delete(nextStreamer);
        setImmediate(() => {
          this.processLocalFiles(false, nextStreamer)
            .then(() => this.triggerDriveUploadQueue())
            .catch((e) => this.logger.error(`Error procesando streamer pendiente ${nextStreamer}: ${e.message}`));
        });
      }
    }
  }

  /**
   * FASE 2 (Segundo plano independiente): Sube a Google Drive los videos ya registrados en BD con subido_drive=0
   * y las imágenes IA pendientes, sin bloquear jamás la indexación local ni la aparición en la línea de tiempo.
   */
  private async uploadPendingDriveQueue() {
    if (!this.googleDriveService.isEnabled()) return;
    if (this.isUploadingDrive) {
      this.pendingDriveRescan = true;
      return;
    }

    this.isUploadingDrive = true;
    try {
      const BATCH_SIZE = 15;
      const MAX_SKIP_BATCHES = 5;
      // Solo intentar subir grabaciones dentro de una ventana de 72h (DvrCleaner purga videos locales > 24h)
      const minDate = new Date(Date.now() - 72 * 60 * 60 * 1000);

      if (this.missingLocalDriveIds.size > 2000) {
        this.missingLocalDriveIds.clear();
      }

      for (let batch = 0; batch < MAX_SKIP_BATCHES; batch++) {
        const excludeIds = Array.from(this.missingLocalDriveIds);
        const pendientes = await this.grabacionesService.getPendientesSubidaDrive(BATCH_SIZE, excludeIds, minDate);
        if (pendientes.length === 0) break;

        let uploadedInBatch = 0;
        let missingInBatch = 0;

        for (const grab of pendientes) {
          if (this.missingLocalDriveIds.has(grab.id)) {
            missingInBatch++;
            continue;
          }

          let filePath: string;
          try {
            filePath = resolveRecordingPath(grab.ruta_archivo, grab.nombre_archivo);
          } catch {
            this.missingLocalDriveIds.add(grab.id);
            missingInBatch++;
            continue;
          }

          if (!fs.existsSync(filePath)) {
            this.missingLocalDriveIds.add(grab.id);
            missingInBatch++;
            continue;
          }

          const dateFolder = formatDateFolder(grab.creado_en ? new Date(grab.creado_en) : new Date());
          const relSegments = String(grab.ruta_archivo || '').replace(/\\/g, '/').split('/').filter(Boolean);
          const driveSegments = relSegments.length >= 2
            ? relSegments
            : [
                buildUserFolder(grab.usuario?.username, grab.user_id),
                buildCameraFolder(grab.transmision?.nombre || grab.camara_nombre, grab.transmision_id),
                dateFolder,
              ];

          try {
            const fileId = await this.googleDriveService.uploadFileToPath(filePath, grab.nombre_archivo, driveSegments);
            if (fileId) {
              const urlDrive = `https://drive.google.com/file/d/${fileId}/view`;
              await this.grabacionesService.marcarSubidaDrive(grab.id, urlDrive);
              this.logger.log(`Base de datos actualizada con URL de Drive para grabación ID: ${grab.id}`);
              uploadedInBatch++;
            }
          } catch (err) {
            this.logger.error(`Error subiendo grabación ID ${grab.id} (${grab.nombre_archivo}) a Drive:`, err);
          }
        }

        if (uploadedInBatch > 0) {
          if (pendientes.length === BATCH_SIZE) {
            this.pendingDriveRescan = true;
          }
          break;
        }

        // Si el lote completo contenía archivos ya purgados del disco, avanzar al siguiente lote de inmediato
        if (missingInBatch > 0 && pendientes.length === BATCH_SIZE) {
          continue;
        }

        break;
      }

      // Subir imágenes de detecciones IA pendientes (lote ampliado para acompañar postprocesamiento rápido en Colab)
      const snapshotBatch = Math.min(500, Math.max(10, Number(process.env.DRIVE_SNAPSHOT_BATCH_SIZE || 150)));
      await this.deteccionesService.uploadPendingSnapshots(snapshotBatch);
    } finally {
      this.isUploadingDrive = false;
      if (this.pendingDriveRescan) {
        this.pendingDriveRescan = false;
        setImmediate(() => this.triggerDriveUploadQueue());
      }
    }
  }
}
