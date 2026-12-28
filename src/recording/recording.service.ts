import { Injectable, Logger, OnModuleDestroy, OnModuleInit } from '@nestjs/common';
import { MediasoupService } from '../mediasoup/mediasoup.service';
import { types } from 'mediasoup';
const ffmpeg = require('fluent-ffmpeg');
import * as fs from 'fs';
import * as path from 'path';
import * as os from 'os';
import { spawn } from 'child_process';
import { GrabacionesService } from '../grabaciones/grabaciones.service';
import { TransmisionesService } from '../transmisiones/transmisiones.service';
import { DvrUploaderService } from './dvr-uploader.service';
import { forwardRef, Inject } from '@nestjs/common';
import { InjectRepository } from '@nestjs/typeorm';
import { Repository } from 'typeorm';
import { RtpProxy } from './rtp-proxy';
import { LogsService } from '../logs/logs.service';
import { Usuario } from '../usuarios/entities/usuario.entity';
import { buildCameraRelativeDir, resolveRecordingPath } from './storage-path.util';

interface RecordingSession {
  streamerId: string;
  generation: number;
  proc: any;
  sdpPath: string;
  dirPath: string;
  transmisionId?: number;
  userId?: number;
  targetFps: number;
  hasAudio: boolean;
  videoOnly: boolean;
  producers: types.Producer[];
  transports: types.PlainTransport[];
  consumers: types.Consumer[];
  ports: Map<string, number>;
  proxies: Map<string, RtpProxy>;
  startedAt: number;
  nextRefreshAfterMs: number;
  paused: boolean;
  intentionalStop: boolean;
  finalized: boolean;
  stopPromise?: Promise<void>;
  stopResolve?: () => void;
  // Liveness tracking
  lastObservedFilePath: string | null;
  lastObservedFileSize: number;
  lastFileGrowthAt: number;
}

export interface RecordingSessionDiagnostic {
  streamerId: string;
  generation: number;
  startedAt: number;
  uptimeSec: number;
  paused: boolean;
  rotating: boolean;
  videoOnly: boolean;
  hasAudio: boolean;
  lastFileName: string | null;
  lastFileSizeBytes: number;
  lastFileGrowthAgoSec: number;
  videoRtpIdleSec: number | null;
  videoPacketCount: number;
  videoReanchorCount: number;
  audioRtpIdleSec: number | null;
}

@Injectable()
export class RecordingService implements OnModuleInit, OnModuleDestroy {
  private readonly logger = new Logger(RecordingService.name);

  private activeSessions: Map<string, RecordingSession> = new Map();
  private standbySessions: Map<string, RecordingSession> = new Map();
  private startingRecordings: Map<string, Promise<void>> = new Map();
  private rotatingStreamers: Set<string> = new Set();

  private allocatedPorts: Set<number> = new Set();
  private portCursor = 20000;
  private sessionGenCounter = 0;
  private shuttingDown = false;
  private monitorTimer: NodeJS.Timeout | null = null;
  private isMonitoringTick = false;

  // Configuración de resiliencia (sobreescribible por variables de entorno)
  private readonly MONITOR_INTERVAL_MS = 15_000;
  private readonly STARTUP_LIVENESS_GRACE_MS = 25_000;
  private readonly FILE_STALL_THRESHOLD_MS = Math.max(
    15_000,
    Number(process.env.DVR_LIVENESS_STALL_MS || 30_000),
  );
  private readonly ZOMBIE_NO_RTP_THRESHOLD_MS = Math.max(
    50_000,
    Number(process.env.DVR_ZOMBIE_NO_RTP_MS || 55_000),
  );
  private readonly AUDIO_STALL_THRESHOLD_MS = Math.max(
    10_000,
    Number(process.env.DVR_AUDIO_STALL_MS || 20_000),
  );
  private readonly REFRESH_INTERVAL_MS = (() => {
    const raw = Number(process.env.DVR_REFRESH_INTERVAL_MS || 4 * 60 * 60 * 1000); // 4 horas por defecto
    const allowShort = process.env.DVR_REFRESH_ALLOW_SHORT === 'true';
    const minMs = allowShort ? 60_000 : 10 * 60 * 1000;
    return Number.isFinite(raw) && raw > 0 ? Math.max(minMs, raw) : 4 * 60 * 60 * 1000;
  })();
  private readonly HANDOFF_CONFIRM_TIMEOUT_MS = 12_000;
  private readonly HANDOFF_MIN_BYTES = 32 * 1024; // 32 KB confirmados en disco
  private readonly SEGMENT_TIME_SEC = Math.max(
    60,
    Number(process.env.DVR_SEGMENT_TIME_SEC || 900), // Confirmado: 15 minutos (900s) alineados al reloj
  );
  private rotationSuccessCount = 0;

  public onRecordingStoppedUnexpectedly?: (
    streamerId: string,
    info?: { errorMessage?: string; ranMs: number },
  ) => void;

  constructor(
    private mediasoupService: MediasoupService,
    private grabacionesService: GrabacionesService,
    private transmisionesService: TransmisionesService,
    @Inject(forwardRef(() => DvrUploaderService))
    private dvrUploaderService: DvrUploaderService,
    private logsService: LogsService,
    @InjectRepository(Usuario)
    private usuariosRepo: Repository<Usuario>,
  ) {}

  onModuleInit() {
    this.cleanupOrphanSdpFiles();
    this.monitorTimer = setInterval(() => {
      void this.runHealthAndRefreshCycle();
    }, this.MONITOR_INTERVAL_MS);
    this.logger.log(
      `Monitor DVR iniciado (liveness cada ${this.MONITOR_INTERVAL_MS / 1000}s, stall=${this.FILE_STALL_THRESHOLD_MS / 1000}s, audioStall=${this.AUDIO_STALL_THRESHOLD_MS / 1000}s, refresco Make-Before-Break=${Math.round(this.REFRESH_INTERVAL_MS / 60000)}m)`,
    );
  }

  private getSdpDirectory(): string {
    return path.join(__dirname, '..', '..');
  }

  private cleanupOrphanSdpFiles() {
    try {
      const sdpDir = this.getSdpDirectory();
      const files = fs.readdirSync(sdpDir);
      let cleaned = 0;
      for (const f of files) {
        if (/^stream-.*\.sdp$/i.test(f)) {
          try {
            fs.unlinkSync(path.join(sdpDir, f));
            cleaned++;
          } catch {}
        }
      }
      if (cleaned > 0) {
        this.logger.log(`Limpiados ${cleaned} archivo(s) SDP huérfano(s) al iniciar.`);
      }
    } catch {}
  }

  private allocatePort(): number {
    const minPort = 20000;
    const maxPort = 40000;
    const totalSlots = Math.floor((maxPort - minPort) / 2);

    for (let i = 0; i < totalSlots; i++) {
      this.portCursor += 2;
      if (this.portCursor >= maxPort) {
        this.portCursor = minPort;
      }
      if (!this.allocatedPorts.has(this.portCursor)) {
        this.allocatedPorts.add(this.portCursor);
        return this.portCursor;
      }
    }

    throw new Error('No hay puertos UDP locales disponibles en el rango 20000-40000 para grabación DVR');
  }

  private releasePorts(portsMap: Map<string, number>) {
    for (const port of portsMap.values()) {
      this.allocatedPorts.delete(port);
    }
    portsMap.clear();
  }

  private computeNextRefreshMs(): number {
    // Jitter de 0 a 3 minutos para escalonar relevos entre múltiples cámaras
    const jitter = Math.floor(Math.random() * Math.min(180_000, Math.floor(this.REFRESH_INTERVAL_MS * 0.15)));
    return this.REFRESH_INTERVAL_MS + jitter;
  }

  public isRecordingActive(streamerId: string): boolean {
    return this.activeSessions.has(streamerId) || this.standbySessions.has(streamerId);
  }

  public getActiveStreamerIds(): Set<string> {
    const ids = new Set<string>(this.activeSessions.keys());
    for (const id of this.standbySessions.keys()) {
      ids.add(id);
    }
    return ids;
  }

  public getActiveSessionCount(streamerId: string): number {
    let count = 0;
    if (this.activeSessions.has(streamerId)) count++;
    if (this.standbySessions.has(streamerId)) count++;
    return count;
  }

  public getRotationSuccessCount(): number {
    return this.rotationSuccessCount;
  }

  public getSessionDiagnostic(streamerId: string): RecordingSessionDiagnostic | null {
    const session = this.activeSessions.get(streamerId);
    if (!session) return null;
    const now = Date.now();
    const videoStats = session.proxies.get('video')?.getStats();
    const audioStats = session.proxies.get('audio')?.getStats();
    return {
      streamerId,
      generation: session.generation,
      startedAt: session.startedAt,
      uptimeSec: Math.max(0, Math.floor((now - session.startedAt) / 1000)),
      paused: session.paused,
      rotating: this.rotatingStreamers.has(streamerId),
      videoOnly: session.videoOnly,
      hasAudio: session.hasAudio,
      lastFileName: session.lastObservedFilePath ? path.basename(session.lastObservedFilePath) : null,
      lastFileSizeBytes: session.lastObservedFileSize,
      lastFileGrowthAgoSec: Math.max(0, Math.floor((now - session.lastFileGrowthAt) / 1000)),
      videoRtpIdleSec: videoStats ? Math.floor(videoStats.idleMs / 1000) : null,
      videoPacketCount: videoStats?.packetCount ?? 0,
      videoReanchorCount: videoStats?.reanchorCount ?? 0,
      audioRtpIdleSec: audioStats ? Math.floor(audioStats.idleMs / 1000) : null,
    };
  }

  /**
   * Devuelve las rutas absolutas de todos los archivos MP4 actualmente abiertos por procesos FFmpeg
   * (incluyendo tanto la sesión principal como cualquier sesión en relevo Make-Before-Break).
   */
  public getProtectedFilePaths(): Set<string> {
    const protectedPaths = new Set<string>();
    const dirsByStreamer = new Map<string, { dirPath: string; count: number }>();

    const collectSession = (session: RecordingSession) => {
      if (session.lastObservedFilePath) {
        protectedPaths.add(path.resolve(session.lastObservedFilePath));
      }
      const prev = dirsByStreamer.get(session.streamerId);
      if (prev) {
        prev.count++;
      } else {
        dirsByStreamer.set(session.streamerId, { dirPath: session.dirPath, count: 1 });
      }
    };

    for (const s of this.activeSessions.values()) collectSession(s);
    for (const s of this.standbySessions.values()) collectSession(s);

    for (const [streamerId, info] of dirsByStreamer.entries()) {
      const files = this.listStreamerMp4Stats(info.dirPath, streamerId);
      for (let i = 0; i < Math.min(info.count, files.length); i++) {
        protectedPaths.add(path.resolve(files[i].filePath));
      }
    }

    return protectedPaths;
  }

  private listStreamerMp4Stats(
    dirPath: string,
    streamerId: string,
  ): Array<{ fileName: string; filePath: string; size: number; mtimeMs: number }> {
    const prefix = `rec__${streamerId}__`;
    const result: Array<{ fileName: string; filePath: string; size: number; mtimeMs: number }> = [];
    try {
      const entries = fs.readdirSync(dirPath, { withFileTypes: true });
      for (const entry of entries) {
        if (!entry.isFile()) continue;
        if (!entry.name.startsWith(prefix)) continue;
        if (!entry.name.endsWith('.mp4') || entry.name.endsWith('.faststart.mp4')) continue;
        const fullPath = path.join(dirPath, entry.name);
        try {
          const st = fs.statSync(fullPath);
          result.push({
            fileName: entry.name,
            filePath: fullPath,
            size: st.size,
            mtimeMs: st.mtimeMs,
          });
        } catch {}
      }
    } catch {}

    // Ordenar del más reciente al más antiguo
    result.sort((a, b) => (b.mtimeMs !== a.mtimeMs ? b.mtimeMs - a.mtimeMs : b.fileName.localeCompare(a.fileName)));
    return result;
  }

  private closeSessionMediaResources(session: RecordingSession) {
    for (const consumer of session.consumers) {
      try { consumer.close(); } catch {}
    }
    session.consumers = [];

    for (const transport of session.transports) {
      try { transport.close(); } catch {}
    }
    session.transports = [];
  }

  private closeSessionProxiesAndPorts(session: RecordingSession) {
    for (const proxy of session.proxies.values()) {
      proxy.stop();
    }
    session.proxies.clear();
    this.releasePorts(session.ports);
  }

  private extractCamId(streamerId: string): string | undefined {
    if (streamerId.startsWith('rtsp-')) {
      return streamerId.slice('rtsp-'.length);
    }
    return undefined;
  }

  async startRecording(
    producers: types.Producer[],
    streamerId: string,
    transmisionId?: number,
    userId?: number,
    options?: { videoOnly?: boolean },
  ) {
    if (this.shuttingDown || producers.length === 0) return;

    const existingStart = this.startingRecordings.get(streamerId);
    if (existingStart) {
      this.logger.warn(`Ya existe un inicio de grabación en curso para ${streamerId}. Esperando finalización...`);
      try {
        await existingStart;
      } catch {}
    }

    const startPromise = this.doStartRecording(producers, streamerId, transmisionId, userId, options);
    this.startingRecordings.set(streamerId, startPromise);
    try {
      await startPromise;
    } finally {
      if (this.startingRecordings.get(streamerId) === startPromise) {
        this.startingRecordings.delete(streamerId);
      }
    }
  }

  /**
   * Verifica si un productor de audio está recibiendo paquetes RTP activos en MediaSoup.
   * Evita que un audio mudo/atascado bloquee el demuxer SDP de FFmpeg y provoque
   * "Too many packets buffered for output stream 0:0".
   */
  private async isAudioProducerActive(audioProducer: types.Producer): Promise<{ active: boolean; bitrate: number; packetDelta: number }> {
    try {
      const readTotals = async () => {
        if (audioProducer.closed) return { bitrate: 0, packets: 0 };
        const stats = await audioProducer.getStats();
        let bitrate = 0;
        let packets = 0;
        for (const s of stats as any[]) {
          bitrate += Number(s?.bitrate || 0);
          packets += Number(s?.packetCount || 0);
        }
        return { bitrate, packets };
      };

      const first = await readTotals();
      if (first.bitrate > 0) {
        return { active: true, bitrate: first.bitrate, packetDelta: 0 };
      }

      // Dar una ventana breve de 500ms para no dar falso positivo si el audio recién empezó
      await new Promise((r) => setTimeout(r, 500));
      const second = await readTotals();
      const packetDelta = Math.max(0, second.packets - first.packets);
      return {
        active: second.bitrate > 0 || packetDelta > 0,
        bitrate: second.bitrate,
        packetDelta,
      };
    } catch {
      return { active: true, bitrate: 0, packetDelta: 0 };
    }
  }

  private buildNoRtxCapabilities(router: types.Router) {
    return {
      ...router.rtpCapabilities,
      codecs: (router.rtpCapabilities.codecs || []).filter(
        (c) =>
          !c.mimeType.toLowerCase().includes('/rtx') &&
          !c.mimeType.toLowerCase().includes('/ulpfec') &&
          !c.mimeType.toLowerCase().includes('/flexfec') &&
          !c.mimeType.toLowerCase().includes('/red'),
      ),
    };
  }

  private async resolveRecordingMetadata(
    transmisionId?: number,
    userId?: number,
  ): Promise<{
    allowed: boolean;
    targetFps: number;
    dirPath: string;
    resolvedUserId?: number;
  }> {
    let targetFps = 20;
    let cameraName: string | null = null;
    let username: string | null = null;
    let resolvedUserId = userId;

    if (transmisionId) {
      const t = await this.transmisionesService.findById(transmisionId);
      // Solo las cámaras RTSP validan grabacion_activa. Las webcams graban a petición del usuario.
      if (t.tipo_origen === 'RTSP' && t.grabacion_activa === 0) {
        this.logger.log(`Grabación deshabilitada (DVR OFF) para la transmisión ${transmisionId}`);
        return { allowed: false, targetFps, dirPath: '', resolvedUserId };
      }
      if (t?.video_fps) {
        targetFps = Number(t.video_fps);
      }
      cameraName = t?.nombre || null;
      username = t?.usuario?.username || null;
      if (!resolvedUserId && t?.user_id) {
        resolvedUserId = t.user_id;
      }
    }

    if (!username && resolvedUserId) {
      const user = await this.usuariosRepo.findOne({ where: { id: resolvedUserId } });
      username = user?.username || null;
    }

    // Estructura jerárquica unificada: <username>_id_<userId>/<camara>_id_<camaraId>/
    const relDir = resolvedUserId
      ? buildCameraRelativeDir(username, resolvedUserId, cameraName, transmisionId || null)
      : (() => {
          const now = new Date();
          return `${now.getFullYear()}-${String(now.getMonth() + 1).padStart(2, '0')}-${String(now.getDate()).padStart(2, '0')}`;
        })();
    const dirPath = resolveRecordingPath(relDir);
    if (!fs.existsSync(dirPath)) {
      fs.mkdirSync(dirPath, { recursive: true });
    }

    return { allowed: true, targetFps, dirPath, resolvedUserId };
  }

  private async doStartRecording(
    producers: types.Producer[],
    streamerId: string,
    transmisionId?: number,
    userId?: number,
    options?: { videoOnly?: boolean },
  ) {
    if (this.shuttingDown || producers.length === 0) return;

    let validProducers = producers.filter((p) => !p.closed);
    if (validProducers.length === 0) {
      this.logger.warn(`No hay productores abiertos para iniciar grabación de ${streamerId}`);
      return;
    }

    const existingSession = this.activeSessions.get(streamerId);
    const hasVideo = validProducers.some((p) => p.kind === 'video');
    const audioProducer = validProducers.find((p) => p.kind === 'audio');
    let effectiveVideoOnly = Boolean(options?.videoOnly);

    if (hasVideo && audioProducer && !existingSession) {
      if (options?.videoOnly) {
        this.logger.warn(`Iniciando grabación en modo solo-video (fallback) para ${streamerId}.`);
        validProducers = validProducers.filter((p) => p.kind !== 'audio');
        effectiveVideoOnly = true;
      } else {
        const audioHealth = await this.isAudioProducerActive(audioProducer);
        if (!audioHealth.active) {
          this.logger.warn(
            `Audio producer de ${streamerId} sin tráfico RTP activo (bitrate=${audioHealth.bitrate}, deltaPackets=${audioHealth.packetDelta}). Omitiendo pista de audio para evitar bloqueo de FFmpeg DVR.`,
          );
          validProducers = validProducers.filter((p) => p.kind !== 'audio');
          effectiveVideoOnly = true;
        }
      }
    }

    const meta = await this.resolveRecordingMetadata(transmisionId, userId);
    if (!meta.allowed || this.shuttingDown) return;

    // Caso 1: Reanudación de una sesión existente (ej. webcam pausada que reconectó dentro de 45s)
    if (existingSession && !existingSession.intentionalStop) {
      const existingIds = existingSession.consumers
        .filter((c) => !c.closed)
        .map((c) => c.producerId)
        .sort()
        .join(',');
      const incomingIds = validProducers
        .map((p) => p.id)
        .sort()
        .join(',');

      if (!existingSession.paused && existingIds && existingIds === incomingIds) {
        this.logger.log(
          `Grabación para ${streamerId} ya está activa con los mismos productores (${incomingIds}). Omitiendo duplicado.`,
        );
        return;
      }

      // Verificar que los proxies existentes soporten el video entrante; si no, iniciar sesión limpia
      const canReuseProxies = validProducers.some((p) => existingSession.proxies.has(p.kind));
      if (canReuseProxies) {
        this.logger.log(
          `Resumiendo grabación g${existingSession.generation} para ${streamerId} (${validProducers.length} productores). Cerrando consumers previos...`,
        );
        this.closeSessionMediaResources(existingSession);

        const router = this.mediasoupService.getRouter();
        const noRtxCapabilities = this.buildNoRtxCapabilities(router);
        const attachedProducers: types.Producer[] = [];

        for (const producer of validProducers) {
          const proxy = existingSession.proxies.get(producer.kind);
          if (!proxy) continue;

          const plainTransport = await this.mediasoupService.createPlainTransport();
          existingSession.transports.push(plainTransport);

          await plainTransport.connect({
            ip: '127.0.0.1',
            port: proxy.proxyPort,
            rtcpPort: proxy.proxyPort,
          });

          const consumer = await plainTransport.consume({
            producerId: producer.id,
            rtpCapabilities: noRtxCapabilities,
            paused: true,
          });
          existingSession.consumers.push(consumer);
          attachedProducers.push(producer);
          await consumer.resume();
        }

        existingSession.producers = attachedProducers;
        existingSession.paused = false;
        existingSession.lastFileGrowthAt = Date.now();
        this.scheduleKeyframeRequests(existingSession, [1500]);
        return;
      }

      // No coincide el perfil de pistas; detener sesión previa antes de iniciar la nueva
      await this.stopRecording(streamerId);
    }

    this.logger.log(
      `Iniciando grabación para ${streamerId} con ${validProducers.length} productores: ${validProducers.map((p) => p.kind).join(', ')}`,
    );

    const session = await this.createAndStartSession({
      streamerId,
      producers: validProducers,
      transmisionId,
      userId: meta.resolvedUserId,
      targetFps: meta.targetFps,
      dirPath: meta.dirPath,
      videoOnly: effectiveVideoOnly,
      isStandby: false,
    });

    this.activeSessions.set(streamerId, session);
    this.scheduleKeyframeRequests(session, [1500]);
  }

  private async createAndStartSession(params: {
    streamerId: string;
    producers: types.Producer[];
    transmisionId?: number;
    userId?: number;
    targetFps: number;
    dirPath: string;
    videoOnly: boolean;
    isStandby: boolean;
  }): Promise<RecordingSession> {
    const { streamerId, producers, transmisionId, userId, targetFps, dirPath, videoOnly, isStandby } = params;
    const generation = ++this.sessionGenCounter;
    const router = this.mediasoupService.getRouter();
    const noRtxCapabilities = this.buildNoRtxCapabilities(router);

    const transports: types.PlainTransport[] = [];
    const consumers: types.Consumer[] = [];
    const portsMap = new Map<string, number>();
    const proxiesMap = new Map<string, RtpProxy>();

    const sdpLines = [
      'v=0',
      'o=- 0 0 IN IP4 127.0.0.1',
      's=FFmpeg',
      'c=IN IP4 127.0.0.1',
      't=0 0',
    ];

    try {
      for (const producer of producers) {
        if (producer.closed) continue;

        const plainTransport = await this.mediasoupService.createPlainTransport();
        transports.push(plainTransport);

        const ffmpegPort = this.allocatePort();
        portsMap.set(producer.kind, ffmpegPort);

        const proxy = new RtpProxy(ffmpegPort);
        await proxy.start();
        proxiesMap.set(producer.kind, proxy);

        // Mediasoup enviará RTP/RTCP al proxy. El proxy filtra RTCP y normaliza RTP.
        await plainTransport.connect({
          ip: '127.0.0.1',
          port: proxy.proxyPort,
          rtcpPort: proxy.proxyPort,
        });

        const consumer = await plainTransport.consume({
          producerId: producer.id,
          rtpCapabilities: noRtxCapabilities,
          paused: true,
        });
        consumers.push(consumer);

        const rtpParameters = consumer.rtpParameters;
        const pt = rtpParameters.codecs[0].payloadType;
        const codecName = rtpParameters.codecs[0].mimeType.split('/')[1];
        const clockRate = rtpParameters.codecs[0].clockRate;
        const channels = rtpParameters.codecs[0].channels || 1;

        proxy.setMainPt(pt, clockRate);

        sdpLines.push(`m=${producer.kind} ${ffmpegPort} RTP/AVP ${pt}`);
        if (producer.kind === 'audio') {
          sdpLines.push(`a=rtpmap:${pt} ${codecName}/${clockRate}/${channels}`);
        } else {
          sdpLines.push(`a=rtpmap:${pt} ${codecName}/${clockRate}`);
          sdpLines.push(`a=framerate:${targetFps}`);
          const fmtpParams: string[] = [];
          for (const [key, value] of Object.entries(rtpParameters.codecs[0].parameters || {})) {
            fmtpParams.push(`${key}=${value}`);
          }
          if (fmtpParams.length > 0) {
            sdpLines.push(`a=fmtp:${pt} ${fmtpParams.join(';')}`);
          }
        }

        await consumer.resume();
      }
    } catch (setupErr) {
      for (const c of consumers) { try { c.close(); } catch {} }
      for (const t of transports) { try { t.close(); } catch {} }
      for (const p of proxiesMap.values()) { p.stop(); }
      this.releasePorts(portsMap);
      throw setupErr;
    }

    const sdpString = sdpLines.join('\n');
    const sdpPath = path.join(this.getSdpDirectory(), `stream-${streamerId}-g${generation}.sdp`);
    fs.writeFileSync(sdpPath, sdpString);

    const tId = transmisionId || 'NA';
    const uId = userId || 'NA';
    const fileNameFormat = `rec__${streamerId}__${tId}__${uId}__%Y%m%d_%H%M%S.mp4`;
    const outputPath = path.join(dirPath, fileNameFormat);

    const dvrDebug = globalThis.process.env.FFMPEG_DVR_DEBUG === 'true';
    const stderrTail: string[] = [];
    const now = Date.now();

    const session: RecordingSession = {
      streamerId,
      generation,
      proc: null,
      sdpPath,
      dirPath,
      transmisionId,
      userId,
      targetFps,
      hasAudio: proxiesMap.has('audio'),
      videoOnly,
      producers: producers.filter((p) => !p.closed),
      transports,
      consumers,
      ports: portsMap,
      proxies: proxiesMap,
      startedAt: now,
      nextRefreshAfterMs: this.computeNextRefreshMs(),
      paused: false,
      intentionalStop: false,
      finalized: false,
      lastObservedFilePath: null,
      lastObservedFileSize: 0,
      lastFileGrowthAt: now,
    };

    const proc = ffmpeg(sdpPath)
      .inputOptions([
        '-nostats',
        '-loglevel', 'warning',
        '-protocol_whitelist', 'file,rtp,udp',
        '-fflags', '+genpts+discardcorrupt',
        '-rw_timeout', '45000000', // 45s de tolerancia para reconexiones transitorias
        '-analyzeduration', '5000000',
        '-probesize', '5000000',
      ])
      .outputOptions([
        '-map', '0:v?',
        '-map', '0:a?',
        '-c:v', 'copy',
        '-c:a', 'aac',
        '-b:a', '128k',
        '-ar', '48000',
        '-strict', 'experimental',
        '-max_muxing_queue_size', '4096',
        '-f', 'segment',
        '-segment_time', String(this.SEGMENT_TIME_SEC), // 15 minutos por defecto
        '-segment_atclocktime', '1', // Cortes alineados al reloj (:00, :15, :30, :45)
        '-segment_format', 'mp4',
        '-segment_format_options', 'movflags=frag_keyframe+empty_moov+default_base_moof',
        '-reset_timestamps', '1',
        '-strftime', '1',
        '-y',
      ])
      .on('start', (cmd: string) =>
        this.logger.log(`FFmpeg started (${streamerId} g${generation}${isStandby ? ' [standby]' : ''}): ${cmd}`),
      )
      .on('stderr', (stderrLine: string) => {
        const line = String(stderrLine || '').trim();
        if (!line || /^frame=/i.test(line) || /\bspeed=\s*/i.test(line) || /^size=\s*/i.test(line)) {
          return;
        }
        stderrTail.push(line.slice(0, 400));
        if (stderrTail.length > 15) {
          stderrTail.shift();
        }
        if (dvrDebug) {
          this.logger.debug(`[FFmpeg-DVR-${streamerId}-g${generation}]: ${line}`);
        }
      })
      .on('error', async (err: Error) => {
        if (session.intentionalStop) {
          this.logger.debug(`Grabación DVR g${generation} detenida intencionalmente para ${streamerId} (${err.message})`);
          await this.finalizeSession(session);
          return;
        }

        const wasPrimary = this.activeSessions.get(streamerId) === session;
        const lastErrLine = stderrTail.length > 0 ? stderrTail[stderrTail.length - 1] : null;
        const summary = lastErrLine ? `${err.message} | ${lastErrLine}` : err.message;
        const ranMs = Date.now() - session.startedAt;

        if (wasPrimary) {
          this.logger.error(`FFmpeg error (${streamerId} g${generation}): ${summary}`);
          await this.logsService
            .error(
              'DVR',
              `FFmpeg crasheó para streamer ${streamerId} (g${generation}): ${summary}`,
              this.extractCamId(streamerId),
              { streamerId, generation, transmisionId, userId, error: err.message, lastStderr: stderrTail },
            )
            .catch(() => {});
        } else {
          this.logger.warn(`FFmpeg standby g${generation} falló durante relevo (${streamerId}): ${summary}`);
        }

        await this.finalizeSession(session);

        if (wasPrimary && !this.shuttingDown && !this.activeSessions.has(streamerId)) {
          this.onRecordingStoppedUnexpectedly?.(streamerId, { errorMessage: summary, ranMs });
        }
      })
      .on('end', async () => {
        const wasPrimary = this.activeSessions.get(streamerId) === session;
        const ranMs = Date.now() - session.startedAt;

        if (session.intentionalStop) {
          this.logger.log(`Grabación finalizada limpiamente para streamer ${streamerId} (g${generation})`);
        } else if (wasPrimary) {
          this.logger.warn(`Grabación finalizada inesperadamente (EOF/timeout RTP) para streamer ${streamerId} (g${generation})`);
        } else {
          this.logger.warn(`Grabación standby g${generation} terminó antes del relevo (${streamerId})`);
        }

        await this.finalizeSession(session);

        if (!session.intentionalStop && wasPrimary && !this.shuttingDown && !this.activeSessions.has(streamerId)) {
          this.onRecordingStoppedUnexpectedly?.(streamerId, { errorMessage: 'EOF/timeout RTP', ranMs });
        }
      });

    session.proc = proc;
    if (isStandby) {
      this.standbySessions.set(streamerId, session);
    }

    proc.save(outputPath);
    return session;
  }

  private scheduleKeyframeRequests(session: RecordingSession, delaysMs: number[]) {
    for (const delay of delaysMs) {
      setTimeout(async () => {
        if (session.finalized || session.intentionalStop) return;
        for (const consumer of session.consumers) {
          if (consumer.closed) continue;
          try {
            if (consumer.kind === 'video') {
              await consumer.requestKeyFrame();
              this.logger.log(`Keyframe requested for video consumer ${consumer.id} (${session.streamerId} g${session.generation})`);
            }
          } catch (e) {
            this.logger.error(`Failed to request keyframe (${consumer.kind}): ${e}`);
          }
        }
      }, delay);
    }
  }

  /**
   * Relevo Solapado (Make-Before-Break):
   * Lanza un segundo proceso FFmpeg sobre los mismos productores MediaSoup, confirma que escribe
   * fragmentos fMP4 válidos en disco (> 32 KB y crecimiento sostenido) y SOLO ENTONCES cierra
   * el proceso anterior limpiamente. Logra 0 segundos de pérdida y rollback automático si el relevo falla.
   */
  public async rotateRecording(
    streamerId: string,
    reason: string,
    options?: { videoOnly?: boolean; forceReplaceOnFail?: boolean },
  ): Promise<boolean> {
    if (this.shuttingDown) return false;
    if (this.rotatingStreamers.has(streamerId) || this.startingRecordings.has(streamerId)) {
      return false;
    }

    const oldSession = this.activeSessions.get(streamerId);
    if (!oldSession || oldSession.paused || oldSession.intentionalStop || oldSession.finalized) {
      return false;
    }

    let candidateProducers = oldSession.producers.filter((p) => !p.closed);
    const useVideoOnly = Boolean(options?.videoOnly || oldSession.videoOnly);
    if (useVideoOnly) {
      candidateProducers = candidateProducers.filter((p) => p.kind !== 'audio');
    }

    if (candidateProducers.length === 0) {
      return false;
    }

    this.rotatingStreamers.add(streamerId);
    let newSession: RecordingSession | null = null;

    try {
      this.logger.log(
        `[Make-Before-Break] Iniciando relevo solapado para ${streamerId} (g${oldSession.generation}, motivo: ${reason}${useVideoOnly ? ', solo-video' : ''})...`,
      );

      // Evitar cualquier colisión de nombre si oldSession abrió un segmento en el mismo segundo
      const existingBefore = this.listStreamerMp4Stats(oldSession.dirPath, streamerId);
      const nowSecStamp = this.formatFileTimestamp(new Date());
      if (existingBefore.some((f) => f.fileName.includes(`__${nowSecStamp}.mp4`))) {
        await new Promise((r) => setTimeout(r, 1100));
      }

      const knownFileNames = new Set(
        this.listStreamerMp4Stats(oldSession.dirPath, streamerId).map((f) => f.fileName),
      );

      newSession = await this.createAndStartSession({
        streamerId,
        producers: candidateProducers,
        transmisionId: oldSession.transmisionId,
        userId: oldSession.userId,
        targetFps: oldSession.targetFps,
        dirPath: oldSession.dirPath,
        videoOnly: useVideoOnly,
        isStandby: true,
      });

      // Solicitar keyframes tempranos para que el relevo bloquee vídeo rápidamente
      this.scheduleKeyframeRequests(newSession, [400, 1500]);

      // Esperar confirmación real de escritura en disco antes de tocar la sesión anterior
      const confirmResult = await this.waitForStandbyDiskConfirmation(
        streamerId,
        oldSession,
        newSession,
        knownFileNames,
      );

      if (
        confirmResult.confirmed &&
        !this.shuttingDown &&
        this.activeSessions.get(streamerId) === oldSession &&
        this.standbySessions.get(streamerId) === newSession
      ) {
        // Promover el relevo como sesión activa
        newSession.lastObservedFilePath = confirmResult.filePath;
        newSession.lastObservedFileSize = confirmResult.size;
        newSession.lastFileGrowthAt = Date.now();

        this.activeSessions.set(streamerId, newSession);
        this.standbySessions.delete(streamerId);

        // Detener limpiamente la sesión anterior tras el solapamiento confirmado
        oldSession.intentionalStop = true;
        await this.stopSession(oldSession);
        this.rotationSuccessCount++;

        this.logger.log(
          `[Make-Before-Break] Relevo completado sin cortes para ${streamerId} (g${oldSession.generation} -> g${newSession.generation}, ${Math.round(confirmResult.size / 1024)} KB escritos, motivo: ${reason})`,
        );
        this.logsService
          .info(
            'DVR',
            `Relevo solapado de FFmpeg DVR completado sin pérdida para ${streamerId} (g${oldSession.generation} -> g${newSession.generation}, motivo: ${reason})`,
            this.extractCamId(streamerId),
            {
              streamerId,
              oldGeneration: oldSession.generation,
              newGeneration: newSession.generation,
              reason,
              videoOnly: useVideoOnly,
              confirmedBytes: confirmResult.size,
            },
          )
          .catch(() => {});

        return true;
      }

      // Rollback: el relevo no confirmó escritura saludable
      this.logger.warn(
        `[Make-Before-Break] Rollback para ${streamerId}: relevo g${newSession.generation} no confirmó escritura (${confirmResult.failReason}).`,
      );
      if (this.standbySessions.get(streamerId) === newSession) {
        this.standbySessions.delete(streamerId);
      }
      newSession.intentionalStop = true;
      await this.stopSession(newSession);

      if (options?.forceReplaceOnFail && this.activeSessions.get(streamerId) === oldSession) {
        // La sesión original ya estaba atascada; forzar cierre y escalar al gateway
        const ranMs = Date.now() - oldSession.startedAt;
        oldSession.intentionalStop = true;
        await this.stopSession(oldSession);
        if (!this.shuttingDown && !this.activeSessions.has(streamerId)) {
          this.onRecordingStoppedUnexpectedly?.(streamerId, {
            errorMessage: `FFmpeg atascado y relevo fallido (${reason}: ${confirmResult.failReason})`,
            ranMs,
          });
        }
      } else if (this.activeSessions.get(streamerId) === oldSession) {
        // Sesión original sigue viva; posponer el próximo intento preventivo 15 min
        oldSession.nextRefreshAfterMs = Date.now() - oldSession.startedAt + 15 * 60 * 1000;
        this.logger.log(
          `[Make-Before-Break] Sesión g${oldSession.generation} de ${streamerId} conservada activa tras rollback. Próximo intento en 15m.`,
        );
      }

      return false;
    } catch (err) {
      this.logger.error(
        `[Make-Before-Break] Error inesperado durante relevo de ${streamerId}: ${(err as Error).message}`,
      );
      if (newSession) {
        if (this.standbySessions.get(streamerId) === newSession) {
          this.standbySessions.delete(streamerId);
        }
        newSession.intentionalStop = true;
        await this.stopSession(newSession).catch(() => {});
      }
      if (this.activeSessions.get(streamerId) === oldSession) {
        oldSession.nextRefreshAfterMs = Date.now() - oldSession.startedAt + 15 * 60 * 1000;
      }
      return false;
    } finally {
      this.rotatingStreamers.delete(streamerId);
    }
  }

  private formatFileTimestamp(date: Date): string {
    const pad = (n: number) => String(n).padStart(2, '0');
    return `${date.getFullYear()}${pad(date.getMonth() + 1)}${pad(date.getDate())}_${pad(date.getHours())}${pad(date.getMinutes())}${pad(date.getSeconds())}`;
  }

  private async waitForStandbyDiskConfirmation(
    streamerId: string,
    oldSession: RecordingSession,
    newSession: RecordingSession,
    knownFileNames: Set<string>,
  ): Promise<{ confirmed: boolean; filePath: string | null; size: number; failReason?: string }> {
    const deadline = Date.now() + this.HANDOFF_CONFIRM_TIMEOUT_MS;
    let trackedPath: string | null = null;
    let lastSize = 0;
    let growthCount = 0;
    let firstGrowthAt = 0;

    while (Date.now() < deadline) {
      await new Promise((r) => setTimeout(r, 1000));

      if (this.shuttingDown) {
        return { confirmed: false, filePath: trackedPath, size: lastSize, failReason: 'apagado del servidor' };
      }
      if (this.activeSessions.get(streamerId) !== oldSession) {
        return { confirmed: false, filePath: trackedPath, size: lastSize, failReason: 'sesión original detenida externamente' };
      }
      if (this.standbySessions.get(streamerId) !== newSession || newSession.finalized) {
        return { confirmed: false, filePath: trackedPath, size: lastSize, failReason: 'proceso de relevo cerró prematuramente' };
      }

      const currentFiles = this.listStreamerMp4Stats(newSession.dirPath, streamerId);
      const createdByStandby = currentFiles.find((f) => !knownFileNames.has(f.fileName));

      if (createdByStandby) {
        if (trackedPath !== createdByStandby.filePath) {
          trackedPath = createdByStandby.filePath;
          newSession.lastObservedFilePath = trackedPath;
        }

        if (createdByStandby.size > lastSize) {
          lastSize = createdByStandby.size;
          newSession.lastObservedFileSize = lastSize;
          newSession.lastFileGrowthAt = Date.now();
          if (lastSize >= 8192) {
            growthCount++;
            if (!firstGrowthAt) firstGrowthAt = Date.now();
          }
        }

        // Confirmar al menos 2 lecturas crecientes, >= 32 KB y >= 2s de solapamiento efectivo
        if (
          growthCount >= 2 &&
          lastSize >= this.HANDOFF_MIN_BYTES &&
          firstGrowthAt > 0 &&
          Date.now() - firstGrowthAt >= 2000
        ) {
          return { confirmed: true, filePath: trackedPath, size: lastSize };
        }
      }
    }

    return {
      confirmed: false,
      filePath: trackedPath,
      size: lastSize,
      failReason: trackedPath
        ? `escritura insuficiente (${lastSize} bytes, lecturas crecientes=${growthCount})`
        : 'no creó archivo MP4 en 12s',
    };
  }

  /**
   * Ciclo periódico cada 15s:
   * 1) Verifica crecimiento real en disco (detecta FFmpeg congelados/zombis).
   * 2) Detecta audio mudo en vivo (previene crash por max_muxing_queue_size mediante relevo solo-video).
   * 3) Ejecuta refresco preventivo Make-Before-Break antes del wraparound RTP de 32 bits (13.25h).
   */
  private async runHealthAndRefreshCycle() {
    if (this.shuttingDown || this.isMonitoringTick) return;
    this.isMonitoringTick = true;

    try {
      const now = Date.now();
      const entries = [...this.activeSessions.entries()];

      for (const [streamerId, session] of entries) {
        if (this.shuttingDown) break;
        if (session.paused || session.intentionalStop || session.finalized) continue;
        if (this.rotatingStreamers.has(streamerId) || this.startingRecordings.has(streamerId)) continue;

        // 1. Inspeccionar crecimiento del archivo más reciente en disco
        const files = this.listStreamerMp4Stats(session.dirPath, streamerId);
        const newest = files[0];
        if (newest) {
          const prevFilePath = session.lastObservedFilePath;
          if (newest.filePath !== prevFilePath || newest.size > session.lastObservedFileSize) {
            session.lastObservedFilePath = newest.filePath;
            session.lastObservedFileSize = newest.size;
            session.lastFileGrowthAt = now;

            // Indexación por evento (Fase 4): si FFmpeg abrió un nuevo segmento de 15 min,
            // el segmento anterior acaba de cerrarse -> indexarlo en ~2s sin esperar al cron de 5 min.
            if (prevFilePath && newest.filePath !== prevFilePath) {
              this.logger.log(
                `[DVR Segment] Nuevo segmento detectado para ${streamerId} (${newest.fileName}). Indexando segmento cerrado previo...`,
              );
              setTimeout(() => {
                void this.dvrUploaderService.processAllImmediate(streamerId).catch((e) =>
                  this.logger.error(`Error en indexación por rotación de segmento (${streamerId}): ${e.message}`),
                );
              }, 2000);
            }
          }
        }

        const uptimeMs = now - session.startedAt;
        const staleDiskMs = now - session.lastFileGrowthAt;

        const videoProxy = session.proxies.get('video');
        const audioProxy = session.proxies.get('audio');
        const videoStats = videoProxy?.getStats();
        const audioStats = audioProxy?.getStats();
        const videoRtpFlowing = Boolean(videoStats?.hasReceivedPackets && videoStats.idleMs < 15_000);

        // 2. Detección dinámica de audio mudo en vivo (solo si video sigue llegando normal)
        if (
          uptimeMs > this.STARTUP_LIVENESS_GRACE_MS &&
          session.hasAudio &&
          audioStats &&
          videoRtpFlowing &&
          audioStats.idleMs > this.AUDIO_STALL_THRESHOLD_MS
        ) {
          this.logger.warn(
            `[DVR Liveness] Audio sin paquetes RTP por ${Math.round(audioStats.idleMs / 1000)}s en ${streamerId} (g${session.generation}) mientras el video fluye normal. Ejecutando relevo Make-Before-Break en modo solo-video...`,
          );
          void this.rotateRecording(streamerId, 'audio mudo en vivo (prevención muxing overflow)', {
            videoOnly: true,
          });
          continue;
        }

        // 3. Detección de FFmpeg congelado/sin escritura en disco
        if (uptimeMs > this.STARTUP_LIVENESS_GRACE_MS && staleDiskMs > this.FILE_STALL_THRESHOLD_MS) {
          if (videoRtpFlowing) {
            this.logger.warn(
              `[DVR Liveness] FFmpeg de ${streamerId} (g${session.generation}) lleva ${Math.round(staleDiskMs / 1000)}s sin escribir bytes en disco pese a recibir RTP activo. Ejecutando relevo de recuperación...`,
            );
            void this.rotateRecording(streamerId, `FFmpeg sin escritura en disco por ${Math.round(staleDiskMs / 1000)}s`, {
              forceReplaceOnFail: true,
            });
            continue;
          }

          if (staleDiskMs > this.ZOMBIE_NO_RTP_THRESHOLD_MS) {
            this.logger.warn(
              `[DVR Liveness] FFmpeg zombi en ${streamerId} (g${session.generation}): sin RTP ni escritura en disco por ${Math.round(staleDiskMs / 1000)}s. Forzando cierre para recuperación...`,
            );
            const ranMs = now - session.startedAt;
            session.intentionalStop = true;
            await this.stopSession(session);
            if (!this.shuttingDown && !this.activeSessions.has(streamerId)) {
              this.onRecordingStoppedUnexpectedly?.(streamerId, {
                errorMessage: `FFmpeg zombi sin RTP ni escritura por ${Math.round(staleDiskMs / 1000)}s`,
                ranMs,
              });
            }
            continue;
          }
        }

        // 4. Refresco preventivo periódico (Make-Before-Break)
        if (uptimeMs >= session.nextRefreshAfterMs && videoRtpFlowing) {
          this.logger.log(
            `[DVR Refresh] Sesión ${streamerId} (g${session.generation}) alcanzó ${Math.round(uptimeMs / 60000)} min activos. Programando relevo preventivo Make-Before-Break...`,
          );
          void this.rotateRecording(
            streamerId,
            `refresco preventivo tras ${Math.round(uptimeMs / 60000)} min`,
          );
        }
      }
    } catch (err) {
      this.logger.error(`Error en ciclo de salud/refresco DVR: ${(err as Error).message}`);
    } finally {
      this.isMonitoringTick = false;
    }
  }

  private async stopSession(session: RecordingSession): Promise<void> {
    if (session.finalized) return;
    if (session.stopPromise) {
      await session.stopPromise;
      return;
    }

    session.intentionalStop = true;
    const proc = session.proc;
    const isWin = process.platform === 'win32';
    let sigtermTimer1: NodeJS.Timeout | null = null;
    let sigtermTimer2: NodeJS.Timeout | null = null;
    let killTimer: NodeJS.Timeout | null = null;

    session.stopPromise = new Promise<void>((resolve) => {
      const done = () => {
        if (sigtermTimer1) clearTimeout(sigtermTimer1);
        if (sigtermTimer2) clearTimeout(sigtermTimer2);
        if (killTimer) clearTimeout(killTimer);
        resolve();
      };

      session.stopResolve = done;

      if (!isWin) {
        sigtermTimer1 = setTimeout(() => {
          try {
            if (proc?.ffmpegProc && proc.ffmpegProc.exitCode === null) {
              proc.ffmpegProc.kill('SIGTERM');
            }
          } catch {}
        }, 800);

        sigtermTimer2 = setTimeout(() => {
          try {
            if (proc?.ffmpegProc && proc.ffmpegProc.exitCode === null) {
              proc.ffmpegProc.kill('SIGTERM');
            }
          } catch {}
        }, 1600);
      }

      // Timeout de seguridad (3.5s en Windows, 3s en Linux; fMP4 ya persiste cada keyframe)
      killTimer = setTimeout(() => {
        this.logger.warn(
          `FFmpeg DVR para ${session.streamerId} (g${session.generation}) no salió a tiempo tras señal de cierre. Finalizando proceso.`,
        );
        try {
          if (proc?.ffmpegProc && proc.ffmpegProc.exitCode === null) {
            proc.ffmpegProc.kill('SIGKILL');
          }
        } catch {}
        void this.finalizeSession(session);
        done();
      }, isWin ? 3500 : 3000);
    });

    // Sacar de mapas inmediatamente para que no reciba nuevos comandos
    if (this.activeSessions.get(session.streamerId) === session) {
      this.activeSessions.delete(session.streamerId);
    }
    if (this.standbySessions.get(session.streamerId) === session) {
      this.standbySessions.delete(session.streamerId);
    }

    // Enviar señal limpia 'q' + paquete RTCP BYE para desbloquear udp_read
    if (proc?.ffmpegProc && proc.ffmpegProc.stdin && proc.ffmpegProc.stdin.writable) {
      try {
        proc.ffmpegProc.stdin.write('q\n');
        proc.ffmpegProc.stdin.end();
      } catch {}

      const dgram = require('dgram');
      const dummyClient = dgram.createSocket('udp4');
      const rtcpBye = Buffer.from([0x81, 0xcb, 0x00, 0x01, 0x00, 0x00, 0x00, 0x00]);
      const minRtp = Buffer.alloc(12);
      minRtp[0] = 0x80;
      for (const port of session.ports.values()) {
        dummyClient.send(rtcpBye, port + 1, '127.0.0.1', () => {});
        dummyClient.send(minRtp, port, '127.0.0.1', () => {});
      }
      setTimeout(() => {
        try { dummyClient.close(); } catch {}
      }, 150);
    } else if (proc) {
      try { proc.kill('SIGINT'); } catch {}
    }

    // Cerrar consumers/transports y proxies de ESTA sesión únicamente
    this.closeSessionMediaResources(session);
    this.closeSessionProxiesAndPorts(session);

    try {
      await session.stopPromise;
    } catch (e) {
      this.logger.error(`Error esperando a que ffmpeg termine (${session.streamerId} g${session.generation}): ${(e as Error).message}`);
    }
  }

  async stopRecording(streamerId: string): Promise<void> {
    const sessionsToStop: RecordingSession[] = [];
    const active = this.activeSessions.get(streamerId);
    const standby = this.standbySessions.get(streamerId);
    if (active) sessionsToStop.push(active);
    if (standby && standby !== active) sessionsToStop.push(standby);

    if (sessionsToStop.length === 0) return;

    await Promise.allSettled(sessionsToStop.map((s) => this.stopSession(s)));
  }

  async pauseRecording(streamerId: string): Promise<void> {
    const session = this.activeSessions.get(streamerId);
    if (!session) {
      return; // No es un streamer activo, ignorar silenciosamente
    }

    this.logger.log(
      `Pausando grabación (cerrando consumers) para ${streamerId} (g${session.generation}). FFmpeg se quedará esperando reconexión por 45s...`,
    );

    session.paused = true;
    this.closeSessionMediaResources(session);
    // IMPORTANTE: NO matamos a ffmpegProc ni cerramos proxies/puertos para permitir reanudación sin corte.
  }

  /**
   * Nivel 4 de /captura: extrae el último frame del segmento MP4 activo en Cloud DVR.
   */
  async extractLatestDvrFrame(cameraId: string, timeoutMs = 6000): Promise<Buffer | null> {
    const streamerId = cameraId.startsWith('rtsp-') ? cameraId : `rtsp-${cameraId}`;
    const session = this.activeSessions.get(streamerId);
    const filePath = session?.lastObservedFilePath;
    if (!filePath) return null;

    const stat = await fs.promises.stat(filePath).catch(() => null);
    if (!stat || stat.size < 10_000) return null;

    return new Promise<Buffer | null>((resolve) => {
      const chunks: Buffer[] = [];
      let settled = false;
      const args = [
        '-hide_banner',
        '-loglevel',
        'error',
        '-sseof',
        '-2',
        '-i',
        filePath,
        '-frames:v',
        '1',
        '-q:v',
        '3',
        '-f',
        'image2',
        'pipe:1',
      ];
      const proc = spawn('ffmpeg', args, { stdio: ['ignore', 'pipe', 'ignore'] });

      const timer = setTimeout(() => {
        if (settled) return;
        settled = true;
        try {
          proc.kill('SIGKILL');
        } catch {}
        resolve(null);
      }, timeoutMs);

      proc.stdout?.on('data', (chunk: Buffer) => chunks.push(chunk));
      proc.on('error', () => {
        if (settled) return;
        settled = true;
        clearTimeout(timer);
        resolve(null);
      });
      proc.on('close', (code) => {
        if (settled) return;
        settled = true;
        clearTimeout(timer);
        const buf = Buffer.concat(chunks);
        resolve(code === 0 && buf.length > 100 ? buf : null);
      });
    });
  }

  /**
   * Fallback de /clip: recorta los últimos `durationSec` segundos del segmento MP4 activo en Cloud DVR.
   */
  async extractLatestDvrClip(cameraId: string, durationSec = 8, timeoutMs = 15000): Promise<Buffer | null> {
    const streamerId = cameraId.startsWith('rtsp-') ? cameraId : `rtsp-${cameraId}`;
    const session = this.activeSessions.get(streamerId);
    const filePath = session?.lastObservedFilePath;
    if (!filePath) return null;

    const stat = await fs.promises.stat(filePath).catch(() => null);
    if (!stat || stat.size < 50_000) return null;

    const dur = Math.max(3, Math.min(15, Math.round(Number(durationSec) || 8)));
    const tmpPath = path.join(os.tmpdir(), `dvr_clip_${streamerId}_${Date.now()}_${Math.random().toString(36).slice(2, 7)}.mp4`);

    try {
      const ok = await new Promise<boolean>((resolve) => {
        let settled = false;
        const args = [
          '-hide_banner',
          '-loglevel',
          'error',
          '-sseof',
          `-${dur}`,
          '-i',
          filePath,
          '-t',
          String(dur),
          '-c:v',
          'libx264',
          '-preset',
          'ultrafast',
          '-crf',
          '28',
          '-vf',
          "scale='min(960,iw)':-2",
          '-an',
          '-movflags',
          '+faststart',
          '-y',
          tmpPath,
        ];
        const proc = spawn('ffmpeg', args, { stdio: ['ignore', 'ignore', 'ignore'] });

        const timer = setTimeout(() => {
          if (settled) return;
          settled = true;
          try {
            proc.kill('SIGKILL');
          } catch {}
          resolve(false);
        }, timeoutMs);

        proc.on('error', () => {
          if (settled) return;
          settled = true;
          clearTimeout(timer);
          resolve(false);
        });
        proc.on('close', (code) => {
          if (settled) return;
          settled = true;
          clearTimeout(timer);
          resolve(code === 0);
        });
      });

      if (!ok) return null;
      const buf = await fs.promises.readFile(tmpPath).catch(() => null);
      return buf && buf.length > 1024 ? buf : null;
    } finally {
      await fs.promises.unlink(tmpPath).catch(() => {});
    }
  }

  async onModuleDestroy() {
    this.shuttingDown = true;
    if (this.monitorTimer) {
      clearInterval(this.monitorTimer);
      this.monitorTimer = null;
    }

    const allSessions = new Set<RecordingSession>([
      ...this.activeSessions.values(),
      ...this.standbySessions.values(),
    ]);

    if (allSessions.size === 0) return;

    this.logger.log(
      `Cerrando limpiamente ${allSessions.size} proceso(s) FFmpeg y transportes de grabación al detener el módulo...`,
    );
    await Promise.allSettled([...allSessions].map((session) => this.stopSession(session)));
    this.logger.log('Todos los procesos FFmpeg DVR cerrados correctamente.');
  }

  private async finalizeSession(session: RecordingSession) {
    if (session.finalized) return;
    session.finalized = true;

    if (this.activeSessions.get(session.streamerId) === session) {
      this.activeSessions.delete(session.streamerId);
    }
    if (this.standbySessions.get(session.streamerId) === session) {
      this.standbySessions.delete(session.streamerId);
    }

    this.closeSessionMediaResources(session);
    this.closeSessionProxiesAndPorts(session);

    if (session.sdpPath && fs.existsSync(session.sdpPath)) {
      try {
        fs.unlinkSync(session.sdpPath);
      } catch {}
    }

    // Notificar al DvrUploaderService para procesar los fragmentos cerrados de este streamer
    if (!this.shuttingDown) {
      setTimeout(() => {
        this.dvrUploaderService.processAllImmediate(session.streamerId).catch((e) =>
          this.logger.error(`Error en procesamiento inmediato de DVR (${session.streamerId}): ${e.message}`),
        );
      }, 1500); // 1.5s para garantizar liberación del lock del archivo
    }

    if (session.stopResolve) {
      const resolve = session.stopResolve;
      session.stopResolve = undefined;
      resolve();
    }
  }
}
