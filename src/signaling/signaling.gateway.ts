import {
  WebSocketGateway,
  WebSocketServer,
  SubscribeMessage,
  OnGatewayConnection,
  OnGatewayDisconnect,
  MessageBody,
  ConnectedSocket,
} from '@nestjs/websockets';
import { Server, Socket } from 'socket.io';
import { MediasoupService } from '../mediasoup/mediasoup.service';
import { RecordingService } from '../recording/recording.service';
import { types } from 'mediasoup';
import { Logger } from '@nestjs/common';
import * as fs from 'fs';
import * as path from 'path';

// Fase 3
import { JwtService } from '@nestjs/jwt';
import { GatewaysDbService } from '../gateways-db/gateways-db.service';
import { TransmisionesService } from '../transmisiones/transmisiones.service';
import { WsAuthMiddleware } from './ws-auth.middleware';
import { LogsService } from '../logs/logs.service';
import { DeteccionesService } from '../detecciones/detecciones.service';
import type { IncomingAiDetectionPayload } from '../detecciones/detecciones.service';
import { GeminiService } from '../gemini/gemini.service';
import { TelegramService } from '../telegram/telegram.service';

@WebSocketGateway({
  cors: true,
  pingInterval: 25000,
  pingTimeout: 60000,
  maxHttpBufferSize: 5e6,
})
export class SignalingGateway implements OnGatewayConnection, OnGatewayDisconnect {
  @WebSocketServer()
  server: Server;

  private logger = new Logger(SignalingGateway.name);

  // Mappings to track state per peer
  private transports: Map<string, types.Transport> = new Map();
  private producers: Map<string, types.Producer> = new Map();
  private consumers: Map<string, types.Consumer> = new Map();
  private streamerSocketId: string | null = null;

  // RTSP Gateways state
  private gateways: Map<string, { gatewayId: string; cameras: Array<{ id: string; name: string; rtspUrl: string }> }> = new Map();
  private rtspStreams: Map<string, {
    videoTransport: types.PlainTransport;
    audioTransport: types.PlainTransport | null;
    videoProducer: types.Producer;
    audioProducer: types.Producer | null;
  }> = new Map();
  private cameraViewers: Map<string, Set<string>> = new Map();
  private rtspCamerasStatus: Map<string, boolean> = new Map();
  private pendingStopTimers: Map<string, NodeJS.Timeout> = new Map();
  private pendingDvrTimers: Map<string, NodeJS.Timeout> = new Map();
  private pendingReconnectTimers: Map<string, NodeJS.Timeout> = new Map();
  private gatewayDisconnectTimers: Map<string, NodeJS.Timeout> = new Map();
  private startingStreams: Map<string, Promise<any>> = new Map();
  private streamGenerations: Map<string, number> = new Map();
  private reconnectAttempts: Map<string, { count: number; lastFailAt: number }> = new Map();
  private dvrFailureStreak: Map<string, { count: number; lastFailAt: number; videoOnlyFallback: boolean }> = new Map();
  private reconcilerBackoff: Map<string, { attempts: number; nextAttemptAt: number }> = new Map();
  private isReconcilingDvr = false;
  private readonly VIEWER_GRACE_PERIOD_MS = 8000;
  private readonly GATEWAY_DISCONNECT_GRACE_MS = 15000;

  private isGatewayConnected(gatewayId: string): boolean {
    for (const gw of this.gateways.values()) {
      if (gw.gatewayId === gatewayId) return true;
    }
    return false;
  }

  public getConnectedGatewayIds(): Set<string> {
    const ids = new Set<string>();
    for (const gw of this.gateways.values()) {
      ids.add(gw.gatewayId);
    }
    return ids;
  }

  public getCameraLiveStatus(cameraId: string): { isOnline: boolean; isStreamActive: boolean } {
    const camIdStr = String(cameraId);
    return {
      isOnline: Boolean(this.rtspCamerasStatus.get(camIdStr)),
      isStreamActive: this.rtspStreams.has(camIdStr),
    };
  }

  public emitDvrHealthAlert(
    alert: {
      severity: 'INFO' | 'WARNING' | 'CRITICAL';
      type: string;
      cameraId?: string;
      cameraName?: string;
      message: string;
      timestamp: string;
      details?: any;
    },
    ownerUserId?: number,
  ) {
    if (!this.server?.sockets?.sockets) return;
    for (const s of this.server.sockets.sockets.values()) {
      if (s.data?.isGateway || !s.data?.user) continue;
      if (s.data.user.rol === 'ADMIN' || (ownerUserId && s.data.user.id === ownerUserId)) {
        s.emit('dvr-health-alert', alert);
      }
    }
  }

  private issueGatewayEdgeUploadToken(gatewayId: string, gatewayDbId: number): string {
    return this.jwtService.sign(
      {
        scope: 'gateway-edge-upload',
        gatewayId,
        gatewayDbId,
      },
      { expiresIn: '12h' },
    );
  }

  public async emitDvrCatalogToGateway(gatewayId: string) {
    try {
      const gwSockets = [...this.server.sockets.sockets.values()].filter(
        (s) => s.data?.isGateway && s.data?.gatewayId === gatewayId,
      );
      if (gwSockets.length === 0) return;

      const transList = await this.transmisionesService.getList(0, 'ADMIN');
      const cameras = transList
        .filter((t) => t.tipo_origen === 'RTSP' && t.gateway?.identificador === gatewayId && t.url_rtsp)
        .map((t) => ({
          cameraId: t.id.toString(),
          transmisionId: t.id,
          userId: t.user_id,
          nombre: t.nombre,
          rtspUrl: t.url_rtsp,
          grabacion_activa: Number(t.grabacion_activa) === 1,
          videoResolucion: Number(t.video_resolucion || 1080),
          videoFps: Number(t.video_fps || 20),
          videoBitrateKbps: Number(t.video_bitrate_kbps || 2500),
          videoPreset: t.video_preset || 'veryfast',
        }));

      for (const s of gwSockets) {
        s.emit('sync-dvr-catalog', { cameras });
      }
    } catch (err) {
      this.logger.warn(`Error enviando sync-dvr-catalog a ${gatewayId}: ${(err as Error).message}`);
    }
  }

  private clearGatewayDisconnectTimer(gatewayId: string) {
    const timer = this.gatewayDisconnectTimers.get(gatewayId);
    if (timer) {
      clearTimeout(timer);
      this.gatewayDisconnectTimers.delete(gatewayId);
    }
  }

  private clearPendingStop(cameraId: string) {
    const timer = this.pendingStopTimers.get(cameraId);
    if (timer) {
      clearTimeout(timer);
      this.pendingStopTimers.delete(cameraId);
    }
  }

  private clearPendingDvr(cameraId: string) {
    const timer = this.pendingDvrTimers.get(cameraId);
    if (timer) {
      clearTimeout(timer);
      this.pendingDvrTimers.delete(cameraId);
    }
  }

  private clearPendingReconnect(cameraId: string) {
    const timer = this.pendingReconnectTimers.get(cameraId);
    if (timer) {
      clearTimeout(timer);
      this.pendingReconnectTimers.delete(cameraId);
    }
  }

  private async ensureRtspRecordingRunning(
    cameraId: string,
    reason: string,
    options?: { videoOnly?: boolean; skipDbLog?: boolean },
  ) {
    if ((process.env.RECORDING_MODE || 'A') !== 'B') return;
    const stream = this.rtspStreams.get(cameraId);
    if (!stream || stream.videoProducer.closed) return;
    if (this.pendingDvrTimers.has(cameraId) || this.pendingReconnectTimers.has(cameraId)) return;

    const streamerId = `rtsp-${cameraId}`;
    if (this.recordingService.isRecordingActive(streamerId)) return;

    const transmision = await this.transmisionesService.findByCameraId(cameraId);
    if (!transmision || Number(transmision.grabacion_activa) !== 1) return;

    // Revalidar tras el await a BD por si el stream se detuvo o ya arrancó el DVR
    if (
      this.rtspStreams.get(cameraId) !== stream ||
      stream.videoProducer.closed ||
      this.pendingDvrTimers.has(cameraId) ||
      this.pendingReconnectTimers.has(cameraId) ||
      this.recordingService.isRecordingActive(streamerId)
    ) {
      return;
    }

    const streak = this.dvrFailureStreak.get(cameraId);
    const useVideoOnly = Boolean(options?.videoOnly || streak?.videoOnlyFallback);

    const producers: types.Producer[] = [stream.videoProducer];
    if (!useVideoOnly && stream.audioProducer && !stream.audioProducer.closed) {
      producers.push(stream.audioProducer);
    }

    const modeSuffix = useVideoOnly ? ' [fallback solo-video]' : '';
    this.logger.warn(`[DVR Watchdog] Reiniciando grabación DVR para cámara ${cameraId} (${reason})${modeSuffix}`);
    if (!options?.skipDbLog) {
      this.logsService
        .warning('DVR', `Reiniciando grabación DVR automáticamente para cámara ${cameraId} (${reason})${modeSuffix}`, cameraId)
        .catch(() => {});
    }

    await this.recordingService.startRecording(producers, streamerId, transmision.id, transmision.user_id, {
      videoOnly: useVideoOnly,
    });
  }

  private async escalateDvrFailureToFullStreamRestart(cameraId: string) {
    this.logger.warn(
      `[DVR Watchdog] Bucle de fallos DVR en cámara ${cameraId}. Escalando a reinicio completo del stream RTSP en el Gateway...`,
    );
    this.logsService
      .warning(
        'DVR',
        `Bucle de fallos DVR detectado en cámara ${cameraId}. Reiniciando stream RTSP completo en el Gateway para restaurar video y audio.`,
        cameraId,
      )
      .catch(() => {});

    await this.stopRtspStream(cameraId, false);

    const transmision = await this.transmisionesService.findByCameraId(cameraId);
    if (!transmision || Number(transmision.grabacion_activa) !== 1) return;

    this.clearPendingReconnect(cameraId);
    const timer = setTimeout(async () => {
      this.pendingReconnectTimers.delete(cameraId);
      if (this.rtspStreams.has(cameraId) || this.startingStreams.has(cameraId)) return;
      try {
        const res = await this.internalStartCameraStream(cameraId);
        if (res?.error && !this.rtspStreams.has(cameraId)) {
          this.logger.warn(`Reinicio escalado del stream ${cameraId} falló (${res.error}). Reintentando en 10s...`);
          const retryTimer = setTimeout(() => {
            this.pendingReconnectTimers.delete(cameraId);
            if (!this.rtspStreams.has(cameraId) && !this.startingStreams.has(cameraId)) {
              this.internalStartCameraStream(cameraId).catch((e) =>
                this.logger.error(`Error en reintento escalado de stream ${cameraId}: ${e.message}`),
              );
            }
          }, 10000);
          this.pendingReconnectTimers.set(cameraId, retryTimer);
        }
      } catch (e) {
        this.logger.error(`Error ejecutando reinicio completo del stream ${cameraId}: ${(e as Error).message}`);
      }
    }, 2000);
    this.pendingReconnectTimers.set(cameraId, timer);
  }

  /**
   * Reconciliador de Estado Deseado (cada 30s y al volver online una cámara):
   * 1) Garantiza que toda cámara con stream activo y grabacion_activa=1 tenga grabador DVR corriendo.
   * 2) Detecta cámaras en BD con grabacion_activa=1 cuyo gateway está conectado pero SIN stream activo
   *    (ej. tras un fallo de cámara, reinicio de Wi-Fi o fallo de reintento único) y las levanta con
   *    backoff acotado sin rendirse nunca.
   */
  private async reconcileDesiredDvrStreams() {
    if ((process.env.RECORDING_MODE || 'A') !== 'B') return;
    if (this.isReconcilingDvr) return;
    this.isReconcilingDvr = true;

    try {
      // Paso 1: Verificar grabador activo para todos los streams RTSP vivos
      for (const cameraId of [...this.rtspStreams.keys()]) {
        try {
          await this.ensureRtspRecordingRunning(cameraId, 'watchdog periódico');
        } catch (e) {
          this.logger.error(`Error en watchdog DVR para cámara ${cameraId}: ${(e as Error).message}`);
        }
      }

      // Paso 2: Reconciliar estado deseado (BD grabacion_activa=1 vs rtspStreams actuales)
      const transList = await this.transmisionesService.getList(0, 'ADMIN');
      const desiredCameras = transList.filter(
        (t) => t.tipo_origen === 'RTSP' && Number(t.grabacion_activa) === 1 && t.gateway?.identificador,
      );

      const now = Date.now();
      for (const cam of desiredCameras) {
        const camIdStr = cam.id.toString();
        const gatewayId = cam.gateway!.identificador;

        if (this.rtspStreams.has(camIdStr)) {
          this.reconcilerBackoff.delete(camIdStr);
          continue;
        }
        if (this.startingStreams.has(camIdStr) || this.pendingReconnectTimers.has(camIdStr)) {
          continue;
        }
        if (!this.isGatewayConnected(gatewayId)) {
          continue;
        }

        const backoff = this.reconcilerBackoff.get(camIdStr);
        if (backoff && now < backoff.nextAttemptAt) {
          continue;
        }

        this.logger.warn(
          `[DVR Reconciler] Cámara ${camIdStr} (${cam.nombre}) requiere grabación 24/7 y gateway ${gatewayId} está conectado, pero no tiene stream activo. Iniciando recuperación...`,
        );

        try {
          const res = await this.internalStartCameraStream(camIdStr);
          if (res?.error) {
            const attempts = (backoff?.attempts || 0) + 1;
            const delayMs = Math.min(60_000, 10_000 * Math.pow(2, Math.min(attempts - 1, 3)));
            this.reconcilerBackoff.set(camIdStr, { attempts, nextAttemptAt: Date.now() + delayMs });
            this.logger.warn(
              `[DVR Reconciler] Recuperación fallida para cámara ${camIdStr} (intento #${attempts}: ${res.error}). Reintento en ${Math.round(delayMs / 1000)}s.`,
            );
            if (attempts === 1 || attempts % 10 === 0) {
              this.logsService
                .warning(
                  'DVR',
                  `Reconciliador DVR no pudo reactivar cámara ${cam.nombre} (${camIdStr}) en intento #${attempts}: ${res.error}`,
                  camIdStr,
                )
                .catch(() => {});
            }
          } else {
            this.reconcilerBackoff.delete(camIdStr);
            this.logger.log(`[DVR Reconciler] Stream y grabación DVR restaurados para cámara ${camIdStr} (${cam.nombre}).`);
            this.logsService
              .info(
                'DVR',
                `Reconciliador DVR restauró automáticamente la grabación de cámara ${cam.nombre} (${camIdStr}).`,
                camIdStr,
              )
              .catch(() => {});
          }
        } catch (err) {
          const attempts = (backoff?.attempts || 0) + 1;
          const delayMs = Math.min(60_000, 10_000 * Math.pow(2, Math.min(attempts - 1, 3)));
          this.reconcilerBackoff.set(camIdStr, { attempts, nextAttemptAt: Date.now() + delayMs });
          this.logger.error(`[DVR Reconciler] Error intentando reactivar cámara ${camIdStr}: ${(err as Error).message}`);
        }
      }
    } catch (e) {
      this.logger.error(`Error en reconciliador DVR: ${(e as Error).message}`);
    } finally {
      this.isReconcilingDvr = false;
    }
  }

  /**
   * Inicia el grabador DVR tan pronto como MediaSoup detecta los primeros paquetes RTP de video
   * (en vez de esperar 5 segundos ciegos), reduciendo el hueco de arranque de ~9s a ~2s.
   */
  private scheduleRtpTriggeredDvrStart(
    cameraId: string,
    myGen: number,
    videoProducer: types.Producer,
    transmision: { id: number; user_id: number },
  ) {
    this.clearPendingDvr(cameraId);
    const startedWaitAt = Date.now();
    const MAX_WAIT_MS = 5000;
    const POLL_MS = 300;

    const launchRecording = () => {
      this.pendingDvrTimers.delete(cameraId);
      if ((this.streamGenerations.get(cameraId) || 0) !== myGen) return;
      const stream = this.rtspStreams.get(cameraId);
      if (stream && stream.videoProducer.id === videoProducer.id && !stream.videoProducer.closed) {
        const producers: types.Producer[] = [stream.videoProducer];
        if (stream.audioProducer && !stream.audioProducer.closed) {
          producers.push(stream.audioProducer);
        }

        this.recordingService
          .startRecording(producers, `rtsp-${cameraId}`, transmision.id, transmision.user_id)
          .catch((e) => this.logger.error(`Error en inicio DVR para ${cameraId}: ${e.message}`));
      }
    };

    const poll = async () => {
      if ((this.streamGenerations.get(cameraId) || 0) !== myGen) {
        this.pendingDvrTimers.delete(cameraId);
        return;
      }

      const stream = this.rtspStreams.get(cameraId);
      if (!stream || stream.videoProducer.id !== videoProducer.id || videoProducer.closed) {
        this.pendingDvrTimers.delete(cameraId);
        return;
      }

      let hasVideoPackets = false;
      try {
        const stats = await videoProducer.getStats();
        for (const s of stats as any[]) {
          if (Number(s?.packetCount || 0) > 0 || Number(s?.bitrate || 0) > 0) {
            hasVideoPackets = true;
            break;
          }
        }
      } catch {}

      const elapsed = Date.now() - startedWaitAt;
      if (hasVideoPackets) {
        this.logger.log(
          `Primeros paquetes RTP detectados para cámara ${cameraId} en ${elapsed}ms. Iniciando grabación DVR...`,
        );
        // Si hay audio, dar 300ms breves para que también lleguen sus primeros paquetes RTP
        if (stream.audioProducer && !stream.audioProducer.closed) {
          const audioGraceTimer = setTimeout(launchRecording, 300);
          this.pendingDvrTimers.set(cameraId, audioGraceTimer);
        } else {
          launchRecording();
        }
        return;
      }

      if (elapsed >= MAX_WAIT_MS) {
        this.logger.log(
          `Ventana de espera RTP (${MAX_WAIT_MS}ms) completada para cámara ${cameraId}. Iniciando grabación DVR...`,
        );
        launchRecording();
        return;
      }

      const nextTimer = setTimeout(() => {
        void poll();
      }, POLL_MS);
      this.pendingDvrTimers.set(cameraId, nextTimer);
    };

    const initialTimer = setTimeout(() => {
      void poll();
    }, POLL_MS);
    this.pendingDvrTimers.set(cameraId, initialTimer);
  }

  // Mapa para reconectar webcams persistentes (socket.id -> webcam-transmisionId)
  private socketStreamerMap: Map<string, string> = new Map();

  constructor(
    private mediasoupService: MediasoupService,
    private recordingService: RecordingService,
    private jwtService: JwtService,
    private gatewaysDbService: GatewaysDbService,
    private transmisionesService: TransmisionesService,
    private logsService: LogsService,
    private deteccionesService: DeteccionesService,
    private geminiService: GeminiService,
    private telegramService: TelegramService,
  ) {}

  afterInit(server: Server) {
    server.use(WsAuthMiddleware(this.jwtService, this.gatewaysDbService));

    // Hooks para detener streams/DVR y refrescar el muro al eliminar lógicamente una cámara
    this.transmisionesService.onBeforeCameraDeleted = async (cameraId: string) => {
      await this.stopRtspStream(cameraId, true);
      this.cameraViewers.delete(cameraId);
      this.rtspCamerasStatus.delete(cameraId);
    };
    this.transmisionesService.onAfterCameraDeleted = async () => {
      await this.broadcastCameras();
    };

    // Retransmitir en vivo al frontend y al pipeline Telegram cuando Gemini enriquece una detección IA
    this.geminiService.onDetectionEnriched = (enriched) => {
      void this.telegramService.handleGeminiEnriched(enriched);
      for (const s of this.server.sockets.sockets.values()) {
        if (s.data?.isGateway || !s.data?.user) continue;
        if (s.data.user.rol === 'ADMIN' || s.data.user.id === enriched.userId) {
          s.emit('camera-ai-enriched', enriched);
        }
      }
    };

    // Auto-recuperación con detección de crash-loop y escalado si FFmpeg DVR falla mientras el stream RTSP sigue vivo
    this.recordingService.onRecordingStoppedUnexpectedly = (streamerId: string, info) => {
      if (!streamerId.startsWith('rtsp-')) return;
      const cameraId = streamerId.slice('rtsp-'.length);
      if (!this.rtspStreams.has(cameraId) || this.pendingDvrTimers.has(cameraId)) return;

      const now = Date.now();
      const ranMs = info?.ranMs ?? 0;
      const prev = this.dvrFailureStreak.get(cameraId);
      const isFreshStreak = ranMs >= 90_000 || !prev || now - prev.lastFailAt > 180_000;
      const count = isFreshStreak ? 1 : prev.count + 1;
      const isMuxQueueCrash = /Too many packets buffered/i.test(info?.errorMessage || '');
      const videoOnlyFallback = count >= 3 || (isFreshStreak ? false : prev.videoOnlyFallback);

      this.dvrFailureStreak.set(cameraId, { count, lastFailAt: now, videoOnlyFallback });

      if (count === 2) {
        this.logger.warn(
          `Grabación DVR de cámara ${cameraId} falló 2 veces consecutivas (ranMs=${Math.round(ranMs / 1000)}s). Programando reinicio completo del stream RTSP en 3s...`,
        );
        const timer = setTimeout(() => {
          this.pendingDvrTimers.delete(cameraId);
          this.escalateDvrFailureToFullStreamRestart(cameraId).catch((e) =>
            this.logger.error(`Error escalando reinicio RTSP para cámara ${cameraId}: ${e.message}`),
          );
        }, 3000);
        this.pendingDvrTimers.set(cameraId, timer);
        return;
      }

      const delayMs = count === 1 ? 3000 : Math.min(60_000, 15_000 * Math.pow(2, count - 3));
      const useVideoOnly = videoOnlyFallback || isMuxQueueCrash;
      const skipDbLog = count > 4 && count % 5 !== 0;

      this.logger.warn(
        `Grabación DVR de cámara ${cameraId} finalizó inesperadamente (fallo #${count}, ranMs=${Math.round(ranMs / 1000)}s). Programando reinicio en ${Math.round(delayMs / 1000)}s${useVideoOnly ? ' [solo-video]' : ''}...`,
      );
      const timer = setTimeout(() => {
        this.pendingDvrTimers.delete(cameraId);
        this.ensureRtspRecordingRunning(cameraId, `cierre inesperado de FFmpeg DVR #${count}`, {
          videoOnly: useVideoOnly,
          skipDbLog,
        }).catch((e) =>
          this.logger.error(`Error reiniciando DVR tras cierre inesperado (${cameraId}): ${e.message}`),
        );
      }, delayMs);
      this.pendingDvrTimers.set(cameraId, timer);
    };

    // Watchdog + Reconciliador de Estado Deseado cada 30s:
    // garantiza que toda cámara con grabacion_activa=1 tenga stream vivo y grabador activo
    setInterval(() => {
      void this.reconcileDesiredDvrStreams();
    }, 30000);
    
    // Iniciar sondeo automático a Gateways cada 10 segundos
    setInterval(async () => {
      try {
        const transList = await this.transmisionesService.getList(0, 'ADMIN'); // ADMIN gets all
        const rtspList = transList.filter(t => t.tipo_origen === 'RTSP' && t.gateway);
        
        // Agrupar por gateway
        const byGateway = new Map<string, any[]>();
        rtspList.forEach(t => {
          const gwId = t.gateway?.identificador;
          if (gwId) {
            if (!byGateway.has(gwId)) byGateway.set(gwId, []);
            byGateway.get(gwId)!.push({ id: t.id.toString(), rtspUrl: t.url_rtsp });
          }
        });
        
        for (const [gatewayId, cameras] of byGateway.entries()) {
          const gwSockets = [...this.server.sockets.sockets.values()].filter(s => s.data.isGateway && s.data.gatewayId === gatewayId);
          if (gwSockets.length > 0) {
            gwSockets.forEach(s => s.emit('probe-cameras', cameras));
          }
        }
      } catch (e) {
        this.logger.error(`Error en validación periódica RTSP: ${e}`);
      }
    }, 10000);
  }

  handleConnection(client: Socket) {
    this.logger.log(`Client connected: ${client.id}`);
    
    // Solo enviamos configuración a usuarios, no a gateways
    if (!client.data.isGateway) {
      const recordingMode = process.env.RECORDING_MODE || 'A';
      client.emit('config-mode', recordingMode);

      // Enviar lista filtrada por rol de usuario
      this.broadcastCamerasToUser(client);
    } else {
      const gatewayId = client.data.gatewayId;
      const hadPendingDisconnect = this.gatewayDisconnectTimers.has(gatewayId);
      this.clearGatewayDisconnectTimer(gatewayId);

      // Es un gateway. Lo marcamos en la BD como conectado
      this.gatewaysDbService.marcarConectado(client.data.gatewayDbId, 1);
      this.gateways.set(client.id, { gatewayId, cameras: [] }); // cameras ya no se usa localmente, viene de BD
      this.broadcastCameras();

      if (hadPendingDisconnect) {
        this.logger.log(`Gateway ${gatewayId} reconectó dentro del período de gracia (${this.GATEWAY_DISCONNECT_GRACE_MS / 1000}s). Manteniendo streams y grabaciones activas sin interrupción.`);
      }

      // Auto-reconectar streams DVR que no estén vivos tras un breve delay (si ya siguen vivos en rtspStreams, internalStartCameraStream los omite)
      setTimeout(async () => {
        if (!this.isGatewayConnected(gatewayId)) return;
        try {
          const transList = await this.transmisionesService.getList(0, 'ADMIN');
          const myCameras = transList.filter(t => t.tipo_origen === 'RTSP' && t.gateway?.identificador === gatewayId && Number(t.grabacion_activa) === 1);
          for (const cam of myCameras) {
            const camIdStr = cam.id.toString();
            if (this.rtspStreams.has(camIdStr) || this.startingStreams.has(camIdStr)) continue;
            this.logger.log(`Auto-reanudando stream RTSP para cámara ${camIdStr} por reconexión de Gateway`);
            this.internalStartCameraStream(camIdStr).catch(e => this.logger.error(`Error auto-reanudando cámara ${camIdStr}: ${e.message}`));
          }
        } catch(e) {
          this.logger.error(`Error en auto-reconexión de gateway: ${e.message}`);
        }
      }, 5000);
      
      this.logsService.info('Gateway', `Gateway conectado: ${gatewayId}`, undefined, { socketId: client.id });
    }
  }

  async handleDisconnect(client: Socket) {
    this.logger.log(`Client disconnected: ${client.id}`);
    this.chunkFiles.delete(client.id);

    // Si el cliente desconectado es un gateway
    if (client.data.isGateway) {
      const gatewayId = client.data.gatewayId;
      const gatewayDbId = client.data.gatewayDbId;
      this.gateways.delete(client.id);

      // Si ya existe otro socket activo para este mismo gateway (reconexión solapada), NO tocar streams ni marcar offline
      if (this.isGatewayConnected(gatewayId)) {
        this.logger.log(`Socket antiguo ${client.id} del gateway ${gatewayId} desconectado, pero ya existe una conexión activa. Omitiendo apagado.`);
        return;
      }

      this.logger.warn(`Gateway ${gatewayId} desconectado temporalmente. Esperando ${this.GATEWAY_DISCONNECT_GRACE_MS / 1000}s de gracia antes de apagar streams y DVR...`);
      this.clearGatewayDisconnectTimer(gatewayId);

      const timer = setTimeout(async () => {
        this.gatewayDisconnectTimers.delete(gatewayId);

        // Si el gateway ya reconectó durante el período de gracia, abortar apagado
        if (this.isGatewayConnected(gatewayId)) {
          this.logger.log(`Gateway ${gatewayId} ya está reconectado al vencer la gracia. Abortando apagado.`);
          return;
        }

        // 1. Marcar como desconectado en BD
        this.gatewaysDbService.marcarConectado(gatewayDbId, 0);
        this.logger.warn(`Gateway Desconectado definitivamente (sin reconexión tras ${this.GATEWAY_DISCONNECT_GRACE_MS / 1000}s): ${gatewayId}`);
        this.logsService.warning('Gateway', `Gateway desconectado: ${gatewayId}`, undefined, { socketId: client.id });

        // 2. Apagar EN PARALELO todas las transmisiones activas que dependían de este gateway local
        const camerasToStop: string[] = [];
        for (const [cameraId] of [...this.rtspStreams.entries()]) {
          try {
            const trans = await this.transmisionesService.findByCameraId(cameraId);
            if (trans && trans.gateway?.identificador === gatewayId) {
              camerasToStop.push(cameraId);
            }
          } catch {}
        }

        if (camerasToStop.length > 0 && !this.isGatewayConnected(gatewayId)) {
          await Promise.all(
            camerasToStop.map(async (cameraId) => {
              this.logger.warn(`Gateway ${gatewayId} desconectado. Apagando stream de cámara ${cameraId}`);
              await this.stopRtspStream(cameraId, false);
            }),
          );
        }

        // Si reconectó justo mientras cerrábamos DVR, NO sobrescribir cámaras a OFFLINE
        if (this.isGatewayConnected(gatewayId)) {
          this.logger.log(`Gateway ${gatewayId} reconectó durante el cierre. Omitiendo marcado OFFLINE.`);
          return;
        }

        // 3. Marcar todas las cámaras de este gateway como OFFLINE
        try {
          const allTransmisiones = await this.transmisionesService.getList(0, 'ADMIN');
          for (const t of allTransmisiones) {
            if (t.tipo_origen === 'RTSP' && t.gateway?.identificador === gatewayId) {
              this.rtspCamerasStatus.set(t.id.toString(), false);
            }
          }
        } catch {}

        this.broadcastCameras();
      }, this.GATEWAY_DISCONNECT_GRACE_MS);

      this.gatewayDisconnectTimers.set(gatewayId, timer);
    }

    // Si el cliente desconectado era espectador de alguna cámara IP
    for (const [cameraId, viewers] of this.cameraViewers.entries()) {
      if (viewers.has(client.id)) {
        this.removeViewerFromCamera(client.id, cameraId);
      }
    }

    // Clean up streamer
    if (this.streamerSocketId === client.id) {
      this.streamerSocketId = null;
      this.server.emit('streamer-disconnected', client.id);
    }
    
    const recordingMode = process.env.RECORDING_MODE || 'A';
    if (recordingMode === 'B') {
      const streamerId = this.socketStreamerMap.get(client.id) || client.id;
      this.recordingService.pauseRecording(streamerId);
      this.socketStreamerMap.delete(client.id);
    }

    const transportsToClose = [...this.transports.entries()].filter(([id]) => id.startsWith(client.id));
    for (const [id, transport] of transportsToClose) {
      transport.close();
      this.transports.delete(id);
    }
  }

  @SubscribeMessage('getRouterRtpCapabilities')
  handleGetRouterRtpCapabilities() {
    return this.mediasoupService.getRouterRtpCapabilities();
  }

  @SubscribeMessage('createWebRtcTransport')
  async handleCreateTransport(@ConnectedSocket() client: Socket) {
    const transport = await this.mediasoupService.createWebRtcTransport();
    this.transports.set(`${client.id}_${transport.id}`, transport);

    return {
      id: transport.id,
      iceParameters: transport.iceParameters,
      iceCandidates: transport.iceCandidates,
      dtlsParameters: transport.dtlsParameters,
    };
  }

  @SubscribeMessage('connectTransport')
  async handleConnectTransport(
    @ConnectedSocket() client: Socket,
    @MessageBody() data: { transportId: string; dtlsParameters: any },
  ) {
    const transport = this.transports.get(`${client.id}_${data.transportId}`);
    if (!transport) throw new Error('Transport not found');
    await transport.connect({ dtlsParameters: data.dtlsParameters });
    return true;
  }

  @SubscribeMessage('produce')
  async handleProduce(
    @ConnectedSocket() client: Socket,
    @MessageBody() data: { transportId: string; kind: 'audio'|'video'; rtpParameters: any; streamName?: string },
  ) {
    const transport = this.transports.get(`${client.id}_${data.transportId}`);
    if (!transport) throw new Error('Transport not found');
    
    const producer = await transport.produce({
      kind: data.kind,
      rtpParameters: data.rtpParameters,
      appData: { socketId: client.id, streamName: data.streamName }
    });
    
    this.producers.set(producer.id, producer);

    producer.on('transportclose', () => {
      this.producers.delete(producer.id);
    });
    
    if (data.kind === 'video') {
      this.streamerSocketId = client.id;
      client.broadcast.emit('new-producer', producer.id);
    }

    return { id: producer.id };
  }

  @SubscribeMessage('consume')
  async handleConsume(
    @ConnectedSocket() client: Socket,
    @MessageBody() data: { producerId: string; rtpCapabilities: any },
  ) {
    const router = this.mediasoupService.getRouter();
    if (!router.canConsume({ producerId: data.producerId, rtpCapabilities: data.rtpCapabilities })) {
      throw new Error('Cannot consume');
    }

    const transportEntry = [...this.transports.entries()].find(([id]) => id.startsWith(client.id));
    if (!transportEntry) throw new Error('Transport not found');
    const transport = transportEntry[1];

    const producer = this.producers.get(data.producerId);
    if (!producer) throw new Error('Producer not found');

    const consumer = await transport.consume({
      producerId: data.producerId,
      rtpCapabilities: data.rtpCapabilities,
      paused: true,
      appData: { ...producer.appData, consumerSocketId: client.id },
    });

    this.consumers.set(consumer.id, consumer);

    consumer.on('transportclose', () => {
      this.consumers.delete(consumer.id);
    });

    consumer.on('producerclose', () => {
      this.consumers.delete(consumer.id);
      client.emit('producer-closed', { consumerId: consumer.id });
    });

    return {
      id: consumer.id,
      producerId: data.producerId,
      kind: consumer.kind,
      rtpParameters: consumer.rtpParameters,
      appData: consumer.appData,
    };
  }

  @SubscribeMessage('resume')
  async handleResume(@MessageBody() data: { consumerId: string }) {
    const consumer = this.consumers.get(data.consumerId);
    if (!consumer) throw new Error('Consumer not found');
    await consumer.resume();
    return true;
  }

  @SubscribeMessage('stop-streaming')
  async handleExplicitStopStreaming(@ConnectedSocket() client: Socket) {
    const streamerId = this.socketStreamerMap.get(client.id) || client.id;
    this.logger.log(`Deteniendo transmisión explícitamente para ${streamerId}`);

    // Limpiar para que el disconnect posterior no intente pausar
    this.socketStreamerMap.delete(client.id);

    const recordingMode = process.env.RECORDING_MODE || 'A';
    if (recordingMode === 'B') {
      await this.recordingService.stopRecording(streamerId);
    }
  }

  // --- MODO A: Chunk recording ---
  private chunkFiles: Map<string, { path: string; startTime: number }> = new Map();

  @SubscribeMessage('video-chunk')
  handleVideoChunk(@ConnectedSocket() client: Socket, @MessageBody() data: { chunk: ArrayBuffer, transmisionId: number }) {
    const recordingMode = process.env.RECORDING_MODE || 'A';
    if (recordingMode === 'A') {
      const now = Date.now();
      let fileInfo = this.chunkFiles.get(client.id);

      // Si no existe o han pasado más de 15 minutos (900000 ms)
      if (!fileInfo || (now - fileInfo.startTime) > 15 * 60 * 1000) {
        const nowTime = new Date();
        const dateStr = `${nowTime.getFullYear()}-${String(nowTime.getMonth()+1).padStart(2,'0')}-${String(nowTime.getDate()).padStart(2,'0')}`;
        const dirPath = path.join(__dirname, '..', '..', 'recordings', dateStr);
        if (!fs.existsSync(dirPath)) {
          fs.mkdirSync(dirPath, { recursive: true });
        }
        
        const timeStr = `${String(nowTime.getHours()).padStart(2,'0')}-${String(nowTime.getMinutes()).padStart(2,'0')}-${String(nowTime.getSeconds()).padStart(2,'0')}`;
        // Formato esperado por dvr-uploader: rec__[socketId]__[transmisionId]__[userId]__[fecha_hora].webm
        const fileName = path.join(dirPath, `rec__${client.id}__${data.transmisionId}__${client.data.user?.id || 'NA'}__${dateStr}_${timeStr}.webm`);
        
        fileInfo = { path: fileName, startTime: now };
        this.chunkFiles.set(client.id, fileInfo);
        this.logger.log(`Nuevo segmento de WebM creado: ${fileName}`);
      }

      fs.appendFileSync(fileInfo.path, Buffer.from(data.chunk));
    }
  }

  @SubscribeMessage('getStreamerId')
  handleGetStreamerId() {
    // Retorna solo productores de webcam (!appData.cameraId); las cámaras RTSP se reconectan
    // mediante get-rtsp-cameras + request-camera-stream para registrar al espectador y evitar duplicados
    return [...this.producers.values()]
      .filter((p) => !p.appData?.cameraId)
      .map((p) => p.id);
  }

  @SubscribeMessage('start-recording')
  async handleStartRecording(@ConnectedSocket() client: Socket, @MessageBody() data?: { transmisionId?: number }) {
    const recordingMode = process.env.RECORDING_MODE || 'A';
    if (recordingMode === 'B') {
      const myProducers = [...this.producers.values()].filter(p => p.appData.socketId === client.id);
      
      let tId = data?.transmisionId;
      if (!tId) {
        // Fallback: Busca si el usuario registró una transmisión web
        const transList = await this.transmisionesService.getList(client.data.user.id, 'USER');
        const transmision = transList.find(t => t.tipo_origen === 'NAVEGADOR');
        tId = transmision?.id;
      }
      
      const streamerId = tId ? `webcam-${tId}` : client.id;
      this.socketStreamerMap.set(client.id, streamerId);

      this.recordingService.startRecording(
        myProducers, 
        streamerId, 
        tId, 
        client.data.user?.id
      );
    }
  }

  // --- MÉTODOS DE INTEGRACIÓN RTSP GATEWAY ---

  @SubscribeMessage('register-gateway')
  async handleRegisterGateway(
    @ConnectedSocket() client: Socket,
    @MessageBody() payload?: { activeCameraIds?: string[]; edgeRecordingCameraIds?: string[] },
  ) {
    // Ya validado en WsAuthMiddleware
    const gatewayId = client.data.gatewayId;
    const gatewayDbId = client.data.gatewayDbId;
    const activeOnGateway = new Set((payload?.activeCameraIds || []).map(String));
    const edgeOnGateway = Array.isArray(payload?.edgeRecordingCameraIds)
      ? payload!.edgeRecordingCameraIds.map(String)
      : [];
    this.logger.log(
      `Gateway registrado exitosamente: ${gatewayId} (streams activos: [${[...activeOnGateway].join(', ')}]${edgeOnGateway.length > 0 ? `, Edge Failover activo: [${edgeOnGateway.join(', ')}]` : ''})`,
    );

    if (edgeOnGateway.length > 0) {
      this.logsService
        .info(
          'DVR_EDGE',
          `Gateway ${gatewayId} reconectó con grabación local de contingencia activa en cámara(s): ${edgeOnGateway.join(', ')}. Iniciando relevo y sincronización.`,
          undefined,
          { gatewayId, edgeCameraIds: edgeOnGateway },
        )
        .catch(() => {});
    }

    // Enviar catálogo DVR actualizado para persistir en MySQL local (camaras_catalogo)
    void this.emitDvrCatalogToGateway(gatewayId);

    // Emitir token JWT temporal (12h) para sincronización HTTP por bloques de 8 MB
    const uploadToken = this.issueGatewayEdgeUploadToken(gatewayId, gatewayDbId);

    // Si hubo una desconexión temporal del gateway pero el backend seguía vivo:
    // - Si el gateway YA sigue transmitiendo esa cámara (reconexión dentro de la gracia), NO reiniciar nada.
    // - Si el gateway reinició su proceso y ya no tiene el FFmpeg, re-emitir start-rtsp-stream hacia los puertos activos.
    for (const [cameraId, streamInfo] of this.rtspStreams.entries()) {
      if (this.startingStreams.has(cameraId)) continue;
      if (activeOnGateway.has(String(cameraId))) {
        this.logger.log(`Cámara ${cameraId} ya sigue transmitiendo activamente en gateway ${gatewayId}. Continuidad preservada sin cortes.`);
        continue;
      }
      try {
        const transmision = await this.transmisionesService.findByCameraId(cameraId);
        if (transmision && transmision.gateway && transmision.gateway.identificador === gatewayId) {
          const listenIp = process.env.LISTEN_IP || '127.0.0.1';
          this.logger.log(`Auto-recuperación: Re-emitiendo start-rtsp-stream al gateway ${gatewayId} para cámara ${cameraId}`);
          
          client.emit('start-rtsp-stream', {
            cameraId,
            rtspUrl: transmision.url_rtsp,
            videoPort: streamInfo.videoTransport.tuple.localPort,
            audioPort: streamInfo.audioTransport ? streamInfo.audioTransport.tuple.localPort : 0,
            backendIp: listenIp,
            videoConfig: this.transmisionesService.extractVideoConfig(transmision),
            aiConfig: this.transmisionesService.extractAiConfig(transmision),
          });
        }
      } catch (e) {
        this.logger.error(`Error en auto-recuperación de cámara ${cameraId} para gateway ${gatewayId}:`, e);
      }
    }

    return { ok: true, uploadToken };
  }

  @SubscribeMessage('refresh-edge-token')
  handleRefreshEdgeToken(@ConnectedSocket() client: Socket) {
    if (!client.data?.isGateway || !client.data?.gatewayId || !client.data?.gatewayDbId) {
      return { error: 'No autorizado' };
    }
    return {
      uploadToken: this.issueGatewayEdgeUploadToken(client.data.gatewayId, client.data.gatewayDbId),
    };
  }

  private mapRtspCameraForClient(t: any) {
    return {
      id: t.id.toString(),
      name: t.nombre,
      rtspUrl: t.url_rtsp,
      isOnline: this.rtspCamerasStatus.get(t.id.toString()) || false,
      isLive: this.rtspStreams.has(t.id.toString()),
      grabacion_activa: t.grabacion_activa === 1,
      onvifHabilitado: t.onvif_habilitado === 1,
      soportaPtz: t.soporta_ptz === 1,
      fabricante: t.fabricante,
      modelo: t.modelo,
      videoConfig: this.transmisionesService.extractVideoConfig(t),
      aiConfig: this.transmisionesService.extractAiConfig(t),
    };
  }

  @SubscribeMessage('get-rtsp-cameras')
  async handleGetRtspCameras(@ConnectedSocket() client: Socket) {
    if (client.data?.user) {
      try {
        const transList = await this.transmisionesService.getList(client.data.user.id, client.data.user.rol);
        const rtspList = transList.filter(t => t.tipo_origen === 'RTSP');
        return rtspList.map(t => this.mapRtspCameraForClient(t));
      } catch(e) {}
    }
    return [];
  }

  @SubscribeMessage('request-camera-stream')
  async handleRequestCameraStream(
    @ConnectedSocket() client: Socket,
    @MessageBody() data: { cameraId: string }
  ) {
    try {
      const { cameraId } = data; // cameraId ahora es el ID en la BD
      this.logger.log(`Viewer ${client.id} (user ${client.data.user.username}) solicita cámara: ${cameraId}`);

      // Verificar permisos en DB
      const transmision = await this.transmisionesService.findByCameraId(cameraId);
      if (!transmision || !transmision.gateway) {
        return { error: 'Transmisión o Gateway no encontrado' };
      }
      
      if (client.data.user.rol !== 'ADMIN' && transmision.user_id !== client.data.user.id) {
        return { error: 'No tienes permiso para ver esta cámara' };
      }

      let viewers = this.cameraViewers.get(cameraId);
      if (!viewers) {
        viewers = new Set();
        this.cameraViewers.set(cameraId, viewers);
      }
      viewers.add(client.id);
      this.clearPendingStop(cameraId);

      // Si el stream ya está activo
      const activeStream = this.rtspStreams.get(cameraId);
      if (activeStream) {
        return {
          videoProducerId: activeStream.videoProducer.id,
          audioProducerId: activeStream.audioProducer ? activeStream.audioProducer.id : null
        };
      }

      // Buscar socket id del gateway conectado
      return await this.internalStartCameraStream(cameraId);
    } catch(e) {
      this.logger.error(`Error en request-camera-stream: ${e.message}`);
      return { error: e.message };
    }
  }

  public async internalStartCameraStream(cameraId: string): Promise<any> {
    const camIdStr = String(cameraId);
    this.clearPendingReconnect(camIdStr);

    const activeStream = this.rtspStreams.get(camIdStr);
    if (activeStream) {
      return {
        videoProducerId: activeStream.videoProducer.id,
        audioProducerId: activeStream.audioProducer ? activeStream.audioProducer.id : null
      };
    }

    const inflight = this.startingStreams.get(camIdStr);
    if (inflight) {
      this.logger.log(`Inicio de stream ya en curso para cámara ${camIdStr}; esperando solicitud activa...`);
      return inflight;
    }

    const startPromise = this.doStartCameraStream(camIdStr);
    this.startingStreams.set(camIdStr, startPromise);
    try {
      return await startPromise;
    } finally {
      if (this.startingStreams.get(camIdStr) === startPromise) {
        this.startingStreams.delete(camIdStr);
      }
    }
  }

  private async doStartCameraStream(cameraId: string): Promise<any> {
    let videoTransport: types.PlainTransport | null = null;
    let audioTransport: types.PlainTransport | null = null;
    const myGen = this.streamGenerations.get(cameraId) || 0;

    const cleanupTransports = () => {
      if (videoTransport) {
        try { videoTransport.close(); } catch {}
        this.transports.delete(`gateway_video_${videoTransport.id}`);
        videoTransport = null;
      }
      if (audioTransport) {
        try { audioTransport.close(); } catch {}
        this.transports.delete(`gateway_audio_${audioTransport.id}`);
        audioTransport = null;
      }
    };

    try {
      const transmision = await this.transmisionesService.findByCameraId(cameraId);
      if (!transmision || !transmision.gateway) {
        return { error: 'Transmisión o Gateway no encontrado' };
      }

      const activeStream = this.rtspStreams.get(cameraId);
      if (activeStream) {
        return {
          videoProducerId: activeStream.videoProducer.id,
          audioProducerId: activeStream.audioProducer ? activeStream.audioProducer.id : null
        };
      }
      let gatewaySocketId: string | null = null;
      for (const [sId, gw] of this.gateways.entries()) {
        if (gw.gatewayId === transmision.gateway.identificador) {
          gatewaySocketId = sId;
          break;
        }
      }

      if (!gatewaySocketId) {
        return { error: `Gateway de la cámara ${cameraId} está offline` };
      }

      // 1. Crear PlainTransports de MediaSoup con comedia: true para el ingreso de paquetes RTP
      videoTransport = await this.mediasoupService.createPlainTransport({ comedia: true });
      audioTransport = await this.mediasoupService.createPlainTransport({ comedia: true });

      this.transports.set(`gateway_video_${videoTransport.id}`, videoTransport);
      this.transports.set(`gateway_audio_${audioTransport.id}`, audioTransport);

      // 2. Notificar al gateway local para iniciar el streaming RTP vía FFmpeg y esperar confirmación
      const listenIp = process.env.LISTEN_IP || '127.0.0.1';
      this.logger.log(`Emitiendo start-rtsp-stream a gateway para cámara: ${cameraId}`);

      const gatewayResponse = await new Promise<{ hasAudio: boolean; error?: string; superseded?: boolean } | null>((resolve) => {
        const timeout = setTimeout(() => {
          this.logger.warn(`Timeout esperando respuesta del gateway local para cámara: ${cameraId}`);
          resolve(null);
        }, 12000);

        const gatewaySocket = this.server.sockets.sockets.get(gatewaySocketId!);
        if (!gatewaySocket) {
          this.logger.error(`Gateway socket ${gatewaySocketId} no encontrado al intentar emitir start-rtsp-stream`);
          clearTimeout(timeout);
          resolve(null);
          return;
        }

        gatewaySocket.emit('start-rtsp-stream', {
          cameraId,
          rtspUrl: transmision.url_rtsp,
          videoPort: videoTransport!.tuple.localPort,
          audioPort: audioTransport!.tuple.localPort,
          backendIp: listenIp,
          videoConfig: this.transmisionesService.extractVideoConfig(transmision),
          aiConfig: this.transmisionesService.extractAiConfig(transmision),
        }, (ack: any) => {
          clearTimeout(timeout);
          this.logger.log(`Respuesta DIRECTA del gateway local para ${cameraId}: ${JSON.stringify(ack)}`);
          resolve(ack);
        });
      });

      // Verificar si la cámara fue detenida o reemplazada mientras esperábamos al gateway
      if ((this.streamGenerations.get(cameraId) || 0) !== myGen || this.rtspStreams.has(cameraId)) {
        this.logger.warn(`Inicio de cámara ${cameraId} cancelado/obsoleto durante handshake con gateway. Limpiando transportes.`);
        cleanupTransports();
        const existing = this.rtspStreams.get(cameraId);
        if (existing) {
          return {
            videoProducerId: existing.videoProducer.id,
            audioProducerId: existing.audioProducer ? existing.audioProducer.id : null
          };
        }
        return { error: 'Inicio de transmisión cancelado' };
      }

      if (gatewayResponse?.error || gatewayResponse?.superseded) {
        cleanupTransports();
        return { error: gatewayResponse.error || 'Solicitud reemplazada por una nueva orden' };
      }

      const hasAudio = gatewayResponse ? Boolean(gatewayResponse.hasAudio) : false;

      // 3. Crear los productores en MediaSoup con codecs correspondientes
      const videoProducer = await videoTransport.produce({
        kind: 'video',
        rtpParameters: {
          codecs: [
            {
              mimeType: 'video/H264',
              payloadType: 101,
              clockRate: 90000,
              parameters: {
                'packetization-mode': 1,
                'profile-level-id': '42e01f',
                'level-asymmetry-allowed': 1
              }
            }
          ],
          encodings: [{ ssrc: 11111 }]
        },
        appData: { cameraId }
      });
      this.producers.set(videoProducer.id, videoProducer);

      let audioProducer: types.Producer | null = null;
      if (hasAudio) {
        audioProducer = await audioTransport.produce({
          kind: 'audio',
          rtpParameters: {
            codecs: [
              {
                mimeType: 'audio/opus',
                payloadType: 102,
                clockRate: 48000,
                channels: 2
              }
            ],
            encodings: [{ ssrc: 22222 }]
          },
          appData: { cameraId }
        });
        this.producers.set(audioProducer.id, audioProducer);
      } else {
        // Si la cámara no tiene audio, cerramos el PlainTransport de audio
        audioTransport.close();
        this.transports.delete(`gateway_audio_${audioTransport.id}`);
        audioTransport = null;
      }

      this.rtspStreams.set(cameraId, {
        videoTransport,
        audioTransport: hasAudio ? audioTransport : null,
        videoProducer,
        audioProducer
      });

      // Iniciar grabación del servidor (Modo B) tan pronto lleguen los primeros paquetes RTP
      const recordingMode = process.env.RECORDING_MODE || 'A';
      if (recordingMode === 'B') {
        this.scheduleRtpTriggeredDvrStart(cameraId, myGen, videoProducer, transmision);
      }

      // Notificar estado a todos
      this.broadcastCameras();

      // Broadcast a los clientes de que hay nuevos productores disponibles para consumir
      this.server.emit('new-producer', videoProducer.id);
      if (audioProducer) {
        this.server.emit('new-producer', audioProducer.id);
      }

      return {
        videoProducerId: videoProducer.id,
        audioProducerId: audioProducer ? audioProducer.id : null
      };
    } catch(e) {
      cleanupTransports();
      this.logger.error(`Error en internalStartCameraStream: ${e.message}`);
      return { error: e.message };
    }
  }

  @SubscribeMessage('stop-camera-broadcast')
  async handleStopCameraBroadcast(
    @ConnectedSocket() client: Socket,
    @MessageBody() data: { cameraId: string }
  ) {
    const { cameraId } = data;

    // 1. Apagar DVR en DB
    try {
      const transmision = await this.transmisionesService.findByCameraId(cameraId);
      if (transmision) {
        await this.transmisionesService.setGrabacion(parseInt(cameraId), transmision.user_id, 'ADMIN', 0);
        this.logsService
          .info('DVR_STATE', `DVR_OFF por detención de transmisión en cámara ${transmision.nombre} (${cameraId})`, String(cameraId), {
            state: 'OFF',
          })
          .catch(() => {});
        if (transmision.gateway?.identificador) {
          void this.emitDvrCatalogToGateway(transmision.gateway.identificador);
        }
      }
    } catch(e) {
      this.logger.error(`Error apagando DVR: ${e.message}`);
    }

    // 2. Cerrar y limpiar consumers de todos los clientes
    for (const [id, consumer] of this.consumers.entries()) {
      if (consumer.appData.cameraId === cameraId) {
        consumer.close();
        this.consumers.delete(id);
      }
    }
    this.cameraViewers.delete(cameraId);

    // 3. Matar el stream FFmpeg (esto detendrá la grabación si estaba corriendo)
    this.stopRtspStream(cameraId);

    return true;
  }


  @SubscribeMessage('leave-camera-stream')
  handleLeaveCameraStream(
    @ConnectedSocket() client: Socket,
    @MessageBody() data: { cameraId: string }
  ) {
    const { cameraId } = data;
    this.removeViewerFromCamera(client.id, cameraId);

    // Cerrar los consumers del cliente para esta cámara para ahorrar ancho de banda
    for (const [id, consumer] of this.consumers.entries()) {
      if (consumer.appData.consumerSocketId === client.id && consumer.appData.cameraId === cameraId) {
        consumer.close();
        this.consumers.delete(id);
      }
    }

    return true;
  }

  @SubscribeMessage('toggle-dvr')
  async handleToggleDvr(
    @ConnectedSocket() client: Socket,
    @MessageBody() data: { cameraId: string, state: boolean }
  ) {
    const { cameraId, state } = data;
    try {
      const transmision = await this.transmisionesService.findByCameraId(cameraId);
      if (!transmision) throw new Error('Transmisión no encontrada');

      if (client.data.user.rol !== 'ADMIN' && transmision.user_id !== client.data.user.id) {
        throw new Error('No tienes permiso');
      }

      // 1. Actualizar DB y registrar transición para el auditor de continuidad (Fase 4)
      const estado = state ? 1 : 0;
      await this.transmisionesService.setGrabacion(parseInt(cameraId), client.data.user.id, client.data.user.rol, estado);
      this.logsService
        .info(
          'DVR_STATE',
          state ? `DVR_ON manual para cámara ${transmision.nombre} (${cameraId})` : `DVR_OFF manual para cámara ${transmision.nombre} (${cameraId})`,
          String(cameraId),
          { state: state ? 'ON' : 'OFF', userId: client.data.user.id },
        )
        .catch(() => {});

      if (transmision.gateway?.identificador) {
        void this.emitDvrCatalogToGateway(transmision.gateway.identificador);
      }

      // 2. Aplicar dinámicamente si el stream está vivo
      const stream = this.rtspStreams.get(cameraId);
      const recordingMode = process.env.RECORDING_MODE || 'A';
      
      if (stream && recordingMode === 'B') {
        if (state) {
          this.clearPendingStop(cameraId);
          // Iniciar grabación (solo si no hay una ya activa para evitar dobles procesos)
          const activeProducers = [stream.videoProducer];
          if (stream.audioProducer) activeProducers.push(stream.audioProducer);
          
          this.recordingService.startRecording(
            activeProducers, 
            `rtsp-${cameraId}`, 
            transmision.id, 
            transmision.user_id
          );
        } else {
          // Cancelar cualquier inicio/reinicio DVR pendiente y detener grabación
          this.clearPendingDvr(cameraId);
          this.dvrFailureStreak.delete(cameraId);
          await this.recordingService.stopRecording(`rtsp-${cameraId}`);
        }
      }

      // 3. Notificar a todos el nuevo estado del switch
      this.broadcastCameras();

      return { success: true, grabacion_activa: state };
    } catch (e) {
      this.logger.error(`Error toggling DVR: ${e.message}`);
      return { success: false, error: e.message };
    }
  }

  private async removeViewerFromCamera(socketId: string, cameraId: string) {
    const viewers = this.cameraViewers.get(cameraId);
    if (viewers) {
      viewers.delete(socketId);
      if (viewers.size === 0) {
        this.cameraViewers.delete(cameraId);
        // Verificar si la cámara está grabando (DVR = ON)
        try {
          const transmision = await this.transmisionesService.findByCameraId(cameraId);
          if (transmision && Number(transmision.grabacion_activa) === 1) {
            this.logger.log(`Último viewer salió, pero la cámara ${cameraId} está GRABANDO. Persistiendo stream RTSP.`);
            return;
          }
        } catch(e) {}

        // Periodo de gracia para tolerar recargas del navegador (F5) sin cortar el stream ni la grabación
        this.clearPendingStop(cameraId);
        this.logger.log(`Último viewer salió de cámara ${cameraId}. Esperando ${this.VIEWER_GRACE_PERIOD_MS / 1000}s de gracia antes de detener...`);
        const timer = setTimeout(async () => {
          this.pendingStopTimers.delete(cameraId);
          const currentViewers = this.cameraViewers.get(cameraId);
          if (currentViewers && currentViewers.size > 0) return;
          try {
            const transmision = await this.transmisionesService.findByCameraId(cameraId);
            if (transmision && Number(transmision.grabacion_activa) === 1) return;
          } catch(e) {}
          this.stopRtspStream(cameraId);
        }, this.VIEWER_GRACE_PERIOD_MS);
        this.pendingStopTimers.set(cameraId, timer);
      }
    }
  }

  public async stopRtspStream(cameraId: string, intentional = true) {
    const camIdStr = String(cameraId);
    this.streamGenerations.set(camIdStr, (this.streamGenerations.get(camIdStr) || 0) + 1);
    this.clearPendingStop(camIdStr);
    this.clearPendingDvr(camIdStr);
    if (intentional) {
      this.clearPendingReconnect(camIdStr);
      this.dvrFailureStreak.delete(camIdStr);
      this.reconcilerBackoff.delete(camIdStr);
    }

    const stream = this.rtspStreams.get(camIdStr);
    if (stream) {
      this.rtspStreams.delete(camIdStr);
      this.logger.log(`Deteniendo stream RTSP de cámara: ${camIdStr}`);

      let dvrActive = false;

      // Notificar al gateway para apagar el FFmpeg
      try {
        const transmision = await this.transmisionesService.findByCameraId(camIdStr);
        dvrActive = Boolean(transmision && Number(transmision.grabacion_activa) === 1);
        if (transmision && transmision.gateway) {
          const gatewayId = transmision.gateway.identificador;
          const gatewayEntry = [...this.gateways.entries()].find(([_, gw]) => gw.gatewayId === gatewayId);
          if (gatewayEntry) {
            const [gatewaySocketId] = gatewayEntry;
            this.server.to(gatewaySocketId).emit('stop-rtsp-stream', { cameraId: camIdStr });
          }
        }
      } catch (e) {
        this.logger.error(`Error al detener stream RTSP en gateway local: ${e}`);
      }

      // Detener grabación del servidor y esperar a que cierre limpiamente el archivo
      const recordingMode = process.env.RECORDING_MODE || 'A';
      if (recordingMode === 'B') {
        await this.recordingService.stopRecording(`rtsp-${camIdStr}`);
      }

      // Cerrar productores
      this.producers.delete(stream.videoProducer.id);
      try { stream.videoProducer.close(); } catch {}
      
      if (stream.audioProducer) {
        this.producers.delete(stream.audioProducer.id);
        try { stream.audioProducer.close(); } catch {}
      }

      // Cerrar transportes y remover del map para evitar fugas de memoria
      try { stream.videoTransport.close(); } catch {}
      this.transports.delete(`gateway_video_${stream.videoTransport.id}`);
      
      if (stream.audioTransport) {
        try { stream.audioTransport.close(); } catch {}
        this.transports.delete(`gateway_audio_${stream.audioTransport.id}`);
      }

      this.broadcastCameras();
      
      // Notificar a todos los clientes para que cierren el reproductor de inmediato
      // dvrActive indica al frontend si el backend ya se encargará de auto-reconectar la cámara
      this.server.emit('camera-stopped', { cameraId: camIdStr, intentional, dvrActive });
    }
  }

  private async broadcastCameras() {
    for (const socket of this.server.sockets.sockets.values()) {
      if (!socket.data.isGateway) {
        await this.broadcastCamerasToUser(socket);
      }
    }
  }

  private async broadcastCamerasToUser(client: Socket) {
    if (client.data?.user) {
      try {
        const transList = await this.transmisionesService.getList(client.data.user.id, client.data.user.rol);
        const rtspList = transList.filter(t => t.tipo_origen === 'RTSP');
        client.emit('rtsp-cameras-updated', rtspList.map(t => this.mapRtspCameraForClient(t)));
      } catch(e) {}
    }
  }

  @SubscribeMessage('restart-camera-stream')
  async handleRestartCameraStream(
    @ConnectedSocket() client: Socket,
    @MessageBody() data: { cameraId: string },
  ) {
    const user = client.data?.user;
    if (!user || !data?.cameraId) return { success: false };

    try {
      const transmision = await this.transmisionesService.findByCameraId(data.cameraId);
      if (!transmision) return { success: false };
      if (user.rol !== 'ADMIN' && transmision.user_id !== user.id) {
        return { success: false, error: 'No autorizado' };
      }

      const camIdStr = String(data.cameraId);
      if (this.rtspStreams.has(camIdStr)) {
        this.logger.log(`Reiniciando stream de cámara ${camIdStr} para aplicar nueva configuración de calidad...`);
        await this.stopRtspStream(camIdStr, false);

        if (Number(transmision.grabacion_activa) === 1) {
          setTimeout(() => {
            this.internalStartCameraStream(camIdStr).catch((e) =>
              this.logger.error(`Error reiniciando stream DVR de cámara ${camIdStr}: ${e.message}`),
            );
          }, 1500);
        }
      } else {
        await this.broadcastCameras();
      }
      return { success: true };
    } catch (e) {
      this.logger.error(`Error en restart-camera-stream: ${(e as Error).message}`);
      return { success: false, error: (e as Error).message };
    }
  }

  @SubscribeMessage('cameras-status')
  handleCamerasStatus(
    @ConnectedSocket() client: Socket,
    @MessageBody() statuses: Array<{id: string, isOnline: boolean}>
  ) {
    if (!client.data.isGateway) return;
    let changed = false;
    let anyCameBackOnline = false;
    this.logger.debug(`Recibido status de ${statuses.length} cámaras del gateway ${client.data.gatewayId}`);
    for (const stat of statuses) {
      const prev = this.rtspCamerasStatus.get(stat.id);
      this.logger.debug(`Cam ${stat.id}: Prev=${prev}, New=${stat.isOnline}`);
      if (prev !== stat.isOnline) {
        this.rtspCamerasStatus.set(stat.id, stat.isOnline);
        changed = true;
        if (stat.isOnline) {
          this.reconcilerBackoff.delete(stat.id);
          anyCameBackOnline = true;
        }
      }
    }
    if (changed) {
      this.logger.debug('Estado de cámaras cambió, haciendo broadcast...');
      this.broadcastCameras();
    }
    if (anyCameBackOnline && (process.env.RECORDING_MODE || 'A') === 'B') {
      void this.reconcileDesiredDvrStreams();
    }
  }

  @SubscribeMessage('gateway-stream-failed')
  async handleGatewayStreamFailed(
    @ConnectedSocket() client: Socket,
    @MessageBody()
    data: {
      cameraId: string;
      reason?: string;
      exitCode?: number | null;
      signal?: string | null;
      transport?: string;
      encoder?: string;
      sawCseqDesync?: boolean;
      receivedFrames?: boolean;
      uptimeMs?: number;
      spawnError?: string | null;
      probeError?: string | null;
      lastStderr?: string[];
      timestamp?: string;
    },
  ) {
    if (!client.data.isGateway) return;
    const camIdStr = String(data.cameraId);
    const maskRtsp = (txt: string) => txt.replace(/(rtsp:\/\/)([^/@\s]+)@/gi, '$1***@');

    let transmision: any = null;
    try {
      transmision = await this.transmisionesService.findByCameraId(camIdStr);
    } catch (e) {
      this.logger.error(`Error consultando transmisión ${camIdStr} en gateway-stream-failed: ${(e as Error).message}`);
    }

    const camLabel = transmision?.nombre ? `${transmision.nombre} (${camIdStr})` : `cámara ${camIdStr}`;
    const safeReason = data.reason ? maskRtsp(String(data.reason)).trim().slice(0, 260) : null;

    const metaParts: string[] = [];
    if (data.exitCode !== undefined && data.exitCode !== null) metaParts.push(`code=${data.exitCode}`);
    if (data.signal) metaParts.push(`signal=${data.signal}`);
    if (data.transport) metaParts.push(String(data.transport).toUpperCase());
    if (typeof data.uptimeMs === 'number') metaParts.push(`activo ${Math.round(data.uptimeMs / 1000)}s`);
    const metaSuffix = metaParts.length > 0 ? ` [${metaParts.join(', ')}]` : '';

    const logMessage = safeReason
      ? `Fallo en ${camLabel}: ${safeReason}${metaSuffix}`
      : `Fallo definitivo reportado por Gateway local en ${camLabel}${metaSuffix}`;

    const detalles = {
      gatewayId: client.data.gatewayId || null,
      reason: safeReason,
      exitCode: data.exitCode ?? null,
      signal: data.signal ?? null,
      transport: data.transport ?? null,
      encoder: data.encoder ?? null,
      sawCseqDesync: Boolean(data.sawCseqDesync),
      receivedFrames: data.receivedFrames ?? null,
      uptimeMs: typeof data.uptimeMs === 'number' ? data.uptimeMs : null,
      spawnError: data.spawnError ? maskRtsp(String(data.spawnError)).slice(0, 300) : null,
      probeError: data.probeError ? maskRtsp(String(data.probeError)).slice(0, 300) : null,
      lastStderr: Array.isArray(data.lastStderr)
        ? data.lastStderr.slice(-12).map((line) => maskRtsp(String(line)).slice(0, 350))
        : [],
      reportedAt: data.timestamp || new Date().toISOString(),
    };

    this.logger.warn(`Gateway notificó fallo definitivo en ${camLabel}: ${safeReason || 'sin detalle'}${metaSuffix}`);
    await this.logsService.error('Gateway', logMessage, camIdStr, detalles);
    await this.stopRtspStream(camIdStr, false);

    // Auto-reconectar desde el backend si la grabación está activa (para asegurar DVR 24/7)
    try {
      if (!transmision) {
        transmision = await this.transmisionesService.findByCameraId(camIdStr);
      }
      if (transmision && Number(transmision.grabacion_activa) === 1) {
        this.clearPendingReconnect(camIdStr);

        // Backoff progresivo: 3s en caída aislada, 6s si reitera en <2 min, 10s a partir del 3er intento
        const now = Date.now();
        const prev = this.reconnectAttempts.get(camIdStr);
        const count = prev && now - prev.lastFailAt < 120_000 ? prev.count + 1 : 1;
        this.reconnectAttempts.set(camIdStr, { count, lastFailAt: now });
        const delayMs = count === 1 ? 3000 : count === 2 ? 6000 : 10000;

        this.logger.log(`Cámara ${camIdStr} tiene DVR activo. Intentando auto-reconectar en ${delayMs / 1000}s (intento #${count})...`);
        const timer = setTimeout(() => {
          this.pendingReconnectTimers.delete(camIdStr);
          if (this.rtspStreams.has(camIdStr) || this.startingStreams.has(camIdStr)) {
            this.logger.log(`Auto-reconexión de cámara ${camIdStr} omitida porque ya está activa o iniciando.`);
            return;
          }
          this.logger.log(`Ejecutando auto-reconexión para cámara ${camIdStr}`);
          this.internalStartCameraStream(camIdStr).catch(e => this.logger.error(`Error auto-reconexión: ${e.message}`));
        }, delayMs);
        this.pendingReconnectTimers.set(camIdStr, timer);
      }
    } catch(e) {
      this.logger.error(`Error verificando grabacion_activa: ${e.message}`);
    }
  }

  /**
   * Envía un evento con respuesta ack al socket conectado de un Gateway local.
   */
  public async emitToGatewayWithAck<T = any>(
    gatewayIdentificador: string,
    event: string,
    payload: unknown,
    timeoutMs = 10000,
  ): Promise<T> {
    const gatewayEntry = [...this.gateways.entries()].find(
      ([_, gw]) => gw.gatewayId === gatewayIdentificador,
    );

    if (!gatewayEntry) {
      throw new Error(`El gateway "${gatewayIdentificador}" no está conectado actualmente.`);
    }

    const [gatewaySocketId] = gatewayEntry;
    const gatewaySocket = this.server?.sockets?.sockets?.get(gatewaySocketId);
    if (!gatewaySocket) {
      throw new Error(`Socket del gateway "${gatewayIdentificador}" no disponible.`);
    }

    return new Promise<T>((resolve, reject) => {
      const timer = setTimeout(() => {
        reject(new Error(`Tiempo de espera agotado (${timeoutMs}ms) para evento ${event}`));
      }, timeoutMs);

      gatewaySocket.emit(event, payload, (response: T) => {
        clearTimeout(timer);
        resolve(response);
      });
    });
  }

  // ==================== CONTROL PTZ EN TIEMPO REAL Y EVENTOS ONVIF ====================

  @SubscribeMessage('onvif-ptz-move')
  async handleOnvifPtzMove(
    @ConnectedSocket() client: Socket,
    @MessageBody() data: { cameraId: string; x?: number; y?: number; zoom?: number },
  ) {
    const user = client.data?.user;
    if (!user || !data?.cameraId) return { success: false, error: 'No autorizado' };

    try {
      const ctx = await this.transmisionesService.getAuthorizedOnvifContext(
        Number(data.cameraId),
        user.id,
        user.rol,
      );
      return await this.emitToGatewayWithAck(
        ctx.gatewayIdentificador,
        'onvif-ptz-move',
        { config: ctx.config, x: data.x ?? 0, y: data.y ?? 0, zoom: data.zoom ?? 0 },
        5000,
      );
    } catch (err) {
      return { success: false, error: (err as Error).message };
    }
  }

  @SubscribeMessage('onvif-ptz-stop')
  async handleOnvifPtzStop(
    @ConnectedSocket() client: Socket,
    @MessageBody() data: { cameraId: string },
  ) {
    const user = client.data?.user;
    if (!user || !data?.cameraId) return { success: false, error: 'No autorizado' };

    try {
      const ctx = await this.transmisionesService.getAuthorizedOnvifContext(
        Number(data.cameraId),
        user.id,
        user.rol,
      );
      return await this.emitToGatewayWithAck(
        ctx.gatewayIdentificador,
        'onvif-ptz-stop',
        { config: ctx.config },
        5000,
      );
    } catch (err) {
      return { success: false, error: (err as Error).message };
    }
  }

  @SubscribeMessage('onvif-motion-event')
  async handleOnvifMotionEvent(
    @ConnectedSocket() client: Socket,
    @MessageBody() data: { cameraId: string; topic: string; isMotion: boolean; timestamp: string },
  ) {
    if (!client.data?.isGateway || !data?.cameraId) return;

    try {
      const transmision = await this.transmisionesService.findByCameraId(data.cameraId);
      if (!transmision) return;

      await this.logsService.info(
        'ONVIF',
        `Movimiento detectado en cámara ${transmision.nombre} (${data.cameraId})`,
        data.cameraId,
      );

      void this.telegramService.handleOnvifMotion({
        userId: transmision.user_id,
        cameraId: String(transmision.id),
        cameraName: transmision.nombre,
        timestamp: data.timestamp,
      });

      for (const s of this.server.sockets.sockets.values()) {
        if (s.data?.isGateway || !s.data?.user) continue;
        if (s.data.user.rol === 'ADMIN' || s.data.user.id === transmision.user_id) {
          s.emit('camera-motion', {
            cameraId: data.cameraId,
            cameraName: transmision.nombre,
            timestamp: data.timestamp,
          });
        }
      }
    } catch (err) {
      this.logger.warn(`Error procesando onvif-motion-event: ${(err as Error).message}`);
    }
  }

  @SubscribeMessage('ai-detection-event')
  async handleAiDetectionEvent(
    @ConnectedSocket() client: Socket,
    @MessageBody() data: IncomingAiDetectionPayload,
  ) {
    if (!client.data?.isGateway || !data?.cameraId) return;

    try {
      const transmision = await this.transmisionesService.findByCameraId(data.cameraId);
      if (!transmision) return;

      const saved = await this.deteccionesService.registrarOActualizarDesdeGateway(
        transmision.user_id,
        transmision.id,
        data,
        {
          username: transmision.usuario?.username,
          cameraName: transmision.nombre,
        },
      );

      if (!data.isUpdate) {
        const pct = Math.round((Number(data.confidence) || 0) * 100);
        await this.logsService.info(
          'IA',
          `YOLO detectó ${data.label} (${data.category}, ${pct}%) en cámara ${transmision.nombre} (${data.cameraId})`,
          data.cameraId,
        );

        // Si la cámara tiene Gemini automático habilitado y la detección guardó imagen, encolar análisis asíncrono
        if (Number(transmision.gemini_habilitado) === 1 && saved.snapshot_ruta) {
          this.geminiService.enqueueAutoAnalysis(Number(saved.id), String(transmision.id), transmision.user_id);
        }

        // Despachar al pipeline inteligente de Telegram (espera a Gemini si aplica + BBox SVG)
        void this.telegramService.handleIncomingAiDetection({
          deteccionId: Number(saved.id),
          userId: transmision.user_id,
          cameraId: String(transmision.id),
          cameraName: transmision.nombre,
          label: data.label,
          category: data.category,
          confidence: Number(data.confidence),
          count: data.count,
          bboxes: Array.isArray(data.bboxes) ? data.bboxes : [],
          snapshotRuta: saved.snapshot_ruta,
          geminiEnabled: Number(transmision.gemini_habilitado) === 1,
          detectedAt: data.detectedAt,
        });

        for (const s of this.server.sockets.sockets.values()) {
          if (s.data?.isGateway || !s.data?.user) continue;
          if (s.data.user.rol === 'ADMIN' || s.data.user.id === transmision.user_id) {
            s.emit('camera-ai-detection', {
              id: Number(saved.id),
              cameraId: String(transmision.id),
              cameraName: transmision.nombre,
              label: data.label,
              category: data.category,
              confidence: Number(data.confidence),
              count: data.count,
              snapshotRuta: saved.snapshot_ruta,
              detectedAt: data.detectedAt,
            });
          }
        }
      }
    } catch (err) {
      this.logger.warn(`Error procesando ai-detection-event: ${(err as Error).message}`);
    }
  }

  @SubscribeMessage('ai-live-boxes')
  handleAiLiveBoxes(
    @ConnectedSocket() client: Socket,
    @MessageBody()
    data: {
      cameraId: string;
      timestamp?: number;
      boxes: Array<{
        label: string;
        category: string;
        confidence: number;
        bbox: [number, number, number, number];
      }>;
    },
  ) {
    if (!client.data?.isGateway || !data?.cameraId) return;

    const camIdStr = String(data.cameraId);
    const viewers = this.cameraViewers.get(camIdStr);
    if (!viewers || viewers.size === 0) return;

    const payload = {
      cameraId: camIdStr,
      timestamp: data.timestamp || Date.now(),
      boxes: Array.isArray(data.boxes) ? data.boxes : [],
    };

    for (const viewerSocketId of viewers) {
      const viewerSocket = this.server?.sockets?.sockets?.get(viewerSocketId);
      if (viewerSocket) {
        viewerSocket.emit('camera-ai-boxes', payload);
      }
    }
  }
}
