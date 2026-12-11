import { Injectable, Logger, OnModuleDestroy } from '@nestjs/common';
import { MediasoupService } from '../mediasoup/mediasoup.service';
import { types } from 'mediasoup';
const ffmpeg = require('fluent-ffmpeg');
import * as fs from 'fs';
import * as path from 'path';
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

@Injectable()
export class RecordingService implements OnModuleDestroy {
  private readonly logger = new Logger(RecordingService.name);
  private recordTransports: Map<string, types.PlainTransport[]> = new Map();
  private recordConsumers: Map<string, types.Consumer[]> = new Map();
  private ffmpegProcesses: Map<string, any> = new Map();
  private stopResolvers: Map<string, () => void> = new Map();
  private recordPorts: Map<string, Map<string, number>> = new Map();
  private rtpProxies: Map<string, Map<string, RtpProxy>> = new Map();
  private startingRecordings: Map<string, Promise<void>> = new Map();
  private recordingStartedAt: Map<string, number> = new Map();
  private intentionalStopProcs = new WeakSet<any>();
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

  private portCounter = 20000;

  getFreePort() {
    this.portCounter += 2;
    if (this.portCounter > 40000) {
      this.portCounter = 20000;
    }
    return this.portCounter;
  }

  public isRecordingActive(streamerId: string): boolean {
    return this.ffmpegProcesses.has(streamerId);
  }

  public getActiveStreamerIds(): Set<string> {
    return new Set(this.ffmpegProcesses.keys());
  }

  private closeMediaResources(streamerId: string) {
    const consumers = this.recordConsumers.get(streamerId) || [];
    for (const consumer of consumers) {
      try { consumer.close(); } catch {}
    }
    this.recordConsumers.delete(streamerId);

    const transports = this.recordTransports.get(streamerId) || [];
    for (const transport of transports) {
      try { transport.close(); } catch {}
    }
    this.recordTransports.delete(streamerId);
  }

  async startRecording(
    producers: types.Producer[],
    streamerId: string,
    transmisionId?: number,
    userId?: number,
    options?: { videoOnly?: boolean },
  ) {
    if (producers.length === 0) return;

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

  private async doStartRecording(
    producers: types.Producer[],
    streamerId: string,
    transmisionId?: number,
    userId?: number,
    options?: { videoOnly?: boolean },
  ) {
    if (producers.length === 0) return;

    // Filtrar productores que pudieron cerrarse mientras esperábamos
    let validProducers = producers.filter(p => !p.closed);
    if (validProducers.length === 0) {
      this.logger.warn(`No hay productores abiertos para iniciar grabación de ${streamerId}`);
      return;
    }

    const hasVideo = validProducers.some(p => p.kind === 'video');
    const audioProducer = validProducers.find(p => p.kind === 'audio');
    if (hasVideo && audioProducer && !this.ffmpegProcesses.has(streamerId)) {
      if (options?.videoOnly) {
        this.logger.warn(`Iniciando grabación en modo solo-video (fallback) para ${streamerId}.`);
        validProducers = validProducers.filter(p => p.kind !== 'audio');
      } else {
        const audioHealth = await this.isAudioProducerActive(audioProducer);
        if (!audioHealth.active) {
          this.logger.warn(
            `Audio producer de ${streamerId} sin tráfico RTP activo (bitrate=${audioHealth.bitrate}, deltaPackets=${audioHealth.packetDelta}). Omitiendo pista de audio para evitar bloqueo de FFmpeg DVR.`,
          );
          validProducers = validProducers.filter(p => p.kind !== 'audio');
        }
      }
    }

    let targetFps = 20;
    let cameraName: string | null = null;
    let username: string | null = null;
    let resolvedUserId = userId;

    if (transmisionId) {
      const t = await this.transmisionesService.findById(transmisionId);
      // Solo las cámaras RTSP validan grabacion_activa. Las webcams graban a petición del usuario.
      if (t.tipo_origen === 'RTSP' && t.grabacion_activa === 0) {
        this.logger.log(`Grabación deshabilitada (DVR OFF) para la transmisión ${transmisionId}`);
        return;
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

    const isResume = this.ffmpegProcesses.has(streamerId);
    if (isResume) {
      const existingConsumers = this.recordConsumers.get(streamerId) || [];
      const existingIds = existingConsumers.filter(c => !c.closed).map(c => c.producerId).sort().join(',');
      const incomingIds = validProducers.map(p => p.id).sort().join(',');

      if (existingIds && existingIds === incomingIds) {
        this.logger.log(`Grabación para ${streamerId} ya está activa con los mismos productores (${incomingIds}). Omitiendo duplicado.`);
        return;
      }

      this.logger.log(`Resumiendo grabación para ${streamerId} (${validProducers.length} productores). Cerrando consumers previos...`);
      this.closeMediaResources(streamerId);
    } else {
      this.logger.log(`Iniciando grabación para ${streamerId} con ${validProducers.length} productores: ${validProducers.map(p => p.kind).join(', ')}`);
      await this.stopRecording(streamerId);
    }

    const router = this.mediasoupService.getRouter();
    const transports: types.PlainTransport[] = [];
    const consumers: types.Consumer[] = [];
    const portsMap: Map<string, number> = isResume ? (this.recordPorts.get(streamerId) || new Map()) : new Map();
    const proxiesMap: Map<string, RtpProxy> = isResume ? (this.rtpProxies.get(streamerId) || new Map()) : new Map();

    let sdpLines = [
      'v=0',
      'o=- 0 0 IN IP4 127.0.0.1',
      's=FFmpeg',
      'c=IN IP4 127.0.0.1',
      't=0 0'
    ];

    for (const producer of validProducers) {
      const plainTransport = await this.mediasoupService.createPlainTransport();
      transports.push(plainTransport);

      let ffmpegPort = portsMap.get(producer.kind);
      let proxy = proxiesMap.get(producer.kind);
      
      if (!ffmpegPort || !proxy) {
        ffmpegPort = this.getFreePort();
        portsMap.set(producer.kind, ffmpegPort);

        proxy = new RtpProxy(ffmpegPort);
        await proxy.start();
        proxiesMap.set(producer.kind, proxy);
      }

      const activeProxy = proxy!;
      const activeFfmpegPort = ffmpegPort!;

      // Mediasoup enviará el flujo RTP y RTCP al proxy. El proxy filtra el RTCP y normaliza el RTP.
      await plainTransport.connect({
        ip: '127.0.0.1',
        port: activeProxy.proxyPort,
        rtcpPort: activeProxy.proxyPort
      });

      // Filter out RTX and FEC from router capabilities so Mediasoup only sends the raw stream
      const noRtxCapabilities = {
        ...router.rtpCapabilities,
        codecs: (router.rtpCapabilities.codecs || []).filter(c => 
          !c.mimeType.toLowerCase().includes('/rtx') && 
          !c.mimeType.toLowerCase().includes('/ulpfec') &&
          !c.mimeType.toLowerCase().includes('/flexfec') &&
          !c.mimeType.toLowerCase().includes('/red')
        )
      };

      const consumer = await plainTransport.consume({
        producerId: producer.id,
        rtpCapabilities: noRtxCapabilities,
        paused: true
      });
      consumers.push(consumer);

      if (!isResume) {
        const rtpParameters = consumer.rtpParameters;
        const pt = rtpParameters.codecs[0].payloadType;
        const codecName = rtpParameters.codecs[0].mimeType.split('/')[1];
        const clockRate = rtpParameters.codecs[0].clockRate;
        const channels = rtpParameters.codecs[0].channels || 1;

        activeProxy.setMainPt(pt, clockRate);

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
      }

      await consumer.resume();
    }

    this.recordTransports.set(streamerId, transports);
    this.recordConsumers.set(streamerId, consumers);
    this.recordPorts.set(streamerId, portsMap);
    this.rtpProxies.set(streamerId, proxiesMap);

    if (!isResume) {
      const sdpString = sdpLines.join('\n');
      const sdpPath = path.join(__dirname, '..', '..', `stream-${streamerId}.sdp`);
      fs.writeFileSync(sdpPath, sdpString);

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
    
    // El nombre incluye los IDs para que DvrUploaderService sepa a quién asignarlo
    const tId = transmisionId || 'NA';
    const uId = resolvedUserId || 'NA';
    const fileNameFormat = `rec__${streamerId}__${tId}__${uId}__%Y%m%d_%H%M%S.mp4`;
    const outputPath = path.join(dirPath, fileNameFormat);

      const dvrDebug = globalThis.process.env.FFMPEG_DVR_DEBUG === 'true';
      const stderrTail: string[] = [];

      const process = ffmpeg(sdpPath)
        .inputOptions([
          '-nostats',
          '-loglevel', 'warning',
          '-protocol_whitelist', 'file,rtp,udp',
          '-fflags', '+genpts+discardcorrupt',
          '-rw_timeout', '45000000', // 45 seconds of tolerance for transient RTSP hiccups/reconnects
          '-analyzeduration', '5000000', // 5s (suficiente para GOP 2-3s, evita acumular cientos de frames en cola)
          '-probesize', '5000000'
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
        '-segment_time', '900', // 15 minutos en segundos
        '-segment_format', 'mp4',
        '-segment_format_options', 'movflags=frag_keyframe+empty_moov+default_base_moof',
        '-reset_timestamps', '1',
        '-strftime', '1',
        '-y'
      ])
      .on('start', (cmd) => this.logger.log(`FFmpeg started: ${cmd}`))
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
          this.logger.debug(`[FFmpeg-DVR-${streamerId}]: ${line}`);
        }
      })
      .on('error', async (err) => {
        if (this.intentionalStopProcs.has(process)) {
          this.logger.debug(`Grabación DVR detenida intencionalmente para ${streamerId} (${err.message})`);
          await this.finalizeRecording(streamerId, dirPath, process);
          return;
        }

        const lastErrLine = stderrTail.length > 0 ? stderrTail[stderrTail.length - 1] : null;
        const summary = lastErrLine ? `${err.message} | ${lastErrLine}` : err.message;
        this.logger.error(`FFmpeg error (${streamerId}): ${summary}`);
        
        // Extract camera ID if streamerId starts with rtsp-
        let camId: string | undefined = undefined;
        if (streamerId.startsWith('rtsp-')) {
          camId = streamerId.split('rtsp-')[1];
        }
        
        const ranMs = Date.now() - (this.recordingStartedAt.get(streamerId) || Date.now());
        await this.logsService.error(
          'DVR',
          `FFmpeg crasheó para streamer ${streamerId}: ${summary}`,
          camId,
          { streamerId, transmisionId, userId, error: err.message, lastStderr: stderrTail },
        );
        await this.finalizeRecording(streamerId, dirPath, process);
        if (!this.ffmpegProcesses.has(streamerId)) {
          this.onRecordingStoppedUnexpectedly?.(streamerId, { errorMessage: summary, ranMs });
        }
      })
        .on('end', async () => {
          const wasIntentional = this.intentionalStopProcs.has(process);
          const ranMs = Date.now() - (this.recordingStartedAt.get(streamerId) || Date.now());
          if (wasIntentional) {
            this.logger.log(`Grabación finalizada para streamer ${streamerId}`);
          } else {
            this.logger.warn(`Grabación finalizada inesperadamente (EOF/timeout RTP) para streamer ${streamerId}`);
          }
          await this.finalizeRecording(streamerId, dirPath, process);
          if (!wasIntentional && !this.ffmpegProcesses.has(streamerId)) {
            this.onRecordingStoppedUnexpectedly?.(streamerId, { errorMessage: 'EOF/timeout RTP', ranMs });
          }
        });

      process.save(outputPath);
      this.ffmpegProcesses.set(streamerId, process);
      this.recordingStartedAt.set(streamerId, Date.now());
    }

    // FIX: FFmpeg takes a few milliseconds to start and bind the UDP ports.
    // If Mediasoup sends the initial keyframe before FFmpeg is listening, it gets lost,
    // and FFmpeg drops the stream because it can't find the resolution.
    // We wait 1.5 seconds to ensure FFmpeg is listening, then request a fresh keyframe.
    setTimeout(async () => {
      for (const consumer of consumers) {
        if (consumer.closed) continue;
        try {
          if (consumer.kind === 'video') {
            await consumer.requestKeyFrame();
            this.logger.log(`Keyframe requested for video consumer ${consumer.id}`);
          }

          const producer = validProducers.find(p => p.id === consumer.producerId);
          if (producer && !producer.closed) {
            const stats = await producer.getStats();
            this.logger.debug(`Stats de red del cliente [${consumer.kind}] (${consumer.id}): ${JSON.stringify(stats)}`);
          }
        } catch (e) {
          this.logger.error(`Failed to inspect/request keyframe (${consumer.kind}): ${e}`);
        }
      }
    }, 1500);
  }

  async stopRecording(streamerId: string): Promise<void> {
    const proc = this.ffmpegProcesses.get(streamerId);
    let stopPromise = Promise.resolve();

    if (proc) {
      this.intentionalStopProcs.add(proc);
      const isWin = process.platform === 'win32';
      let sigtermTimer1: NodeJS.Timeout | null = null;
      let sigtermTimer2: NodeJS.Timeout | null = null;
      let killTimer: NodeJS.Timeout | null = null;

      stopPromise = new Promise<void>((resolve) => {
        const done = () => {
          if (sigtermTimer1) clearTimeout(sigtermTimer1);
          if (sigtermTimer2) clearTimeout(sigtermTimer2);
          if (killTimer) clearTimeout(killTimer);
          resolve();
        };

        // En Linux/macOS, enviar SIGTERM escalonado (800ms y 1600ms) para interrumpir demuxer SDP multipista
        if (!isWin) {
          sigtermTimer1 = setTimeout(() => {
            try {
              if (proc.ffmpegProc && proc.ffmpegProc.exitCode === null) {
                proc.ffmpegProc.kill('SIGTERM');
              }
            } catch {}
          }, 800);

          sigtermTimer2 = setTimeout(() => {
            try {
              if (proc.ffmpegProc && proc.ffmpegProc.exitCode === null) {
                proc.ffmpegProc.kill('SIGTERM');
              }
            } catch {}
          }, 1600);
        }

        // Timeout de seguridad (3.5s en Windows, 3s en Linux; fMP4 ya persiste cada keyframe)
        killTimer = setTimeout(() => {
          this.logger.warn(`FFmpeg DVR para ${streamerId} no salió a tiempo tras señal de cierre. Finalizando proceso.`);
          try {
            if (proc.ffmpegProc && proc.ffmpegProc.exitCode === null) {
              proc.ffmpegProc.kill('SIGKILL');
            }
          } catch {}
          if (this.stopResolvers.get(streamerId) === done) {
            this.stopResolvers.delete(streamerId);
          }
          done();
        }, isWin ? 3500 : 3000);

        this.stopResolvers.set(streamerId, done);
      });

      if (proc.ffmpegProc && proc.ffmpegProc.stdin && proc.ffmpegProc.stdin.writable) {
        try {
          proc.ffmpegProc.stdin.write('q\n');
          proc.ffmpegProc.stdin.end();
        } catch {}

        // Enviar paquete RTCP BYE válido (PT=203) y RTP mínimo (12 bytes) para desbloquear udp_read en Windows
        const dgram = require('dgram');
        const dummyClient = dgram.createSocket('udp4');
        const rtcpBye = Buffer.from([0x81, 0xcb, 0x00, 0x01, 0x00, 0x00, 0x00, 0x00]);
        const minRtp = Buffer.alloc(12);
        minRtp[0] = 0x80;
        const portsMap = this.recordPorts.get(streamerId);
        if (portsMap) {
          for (const port of portsMap.values()) {
            dummyClient.send(rtcpBye, port + 1, '127.0.0.1', () => {});
            dummyClient.send(minRtp, port, '127.0.0.1', () => {});
          }
        }
        setTimeout(() => {
          try { dummyClient.close(); } catch {}
        }, 150);

      } else {
        try { proc.kill('SIGINT'); } catch {}
      }
      this.ffmpegProcesses.delete(streamerId);
      this.recordingStartedAt.delete(streamerId);
      this.recordPorts.delete(streamerId);
      
      const proxiesMap = this.rtpProxies.get(streamerId);
      if (proxiesMap) {
        for (const proxy of proxiesMap.values()) {
          proxy.stop();
        }
        this.rtpProxies.delete(streamerId);
      }
    }
    
    // Close consumers and transports FIRST so Mediasoup sends RTCP BYE to FFmpeg
    // This allows FFmpeg to gracefully end the stream, even on Windows
    this.closeMediaResources(streamerId);

    // Esperar a que FFmpeg termine de escribir el archivo
    try {
      await stopPromise;
    } catch (e) {
      this.logger.error(`Error esperando a que ffmpeg termine: ${e.message}`);
    }
  }

  async pauseRecording(streamerId: string): Promise<void> {
    if (!this.ffmpegProcesses.has(streamerId)) {
      return; // No es un streamer activo, ignorar silenciosamente
    }
    
    this.logger.log(`Pausando grabación (cerrando consumers) para ${streamerId}. FFmpeg se quedará esperando reconexión por 45s...`);
    
    this.closeMediaResources(streamerId);
    
    // IMPORTANTE: NO matamos a ffmpegProc, ni borramos ffmpegProcesses ni recordPorts.
  }

  onModuleDestroy() {
    this.logger.log('Cerrando procesos FFmpeg y transportes de grabación al detener el módulo...');
    for (const streamerId of this.ffmpegProcesses.keys()) {
      this.stopRecording(streamerId);
    }
  }

  private async finalizeRecording(streamerId: string, dirPath: string, procRef?: any) {
    // Si FFmpeg terminó inesperadamente (crash/timeout sin pasar por stopRecording), limpiar estado para no dejar proceso zombi en el Map
    if (procRef && this.ffmpegProcesses.get(streamerId) === procRef) {
      this.ffmpegProcesses.delete(streamerId);
      this.recordingStartedAt.delete(streamerId);
      this.recordPorts.delete(streamerId);
      const proxiesMap = this.rtpProxies.get(streamerId);
      if (proxiesMap) {
        for (const proxy of proxiesMap.values()) {
          proxy.stop();
        }
        this.rtpProxies.delete(streamerId);
      }
      this.closeMediaResources(streamerId);
    }

    const sdpPath = path.join(__dirname, '..', '..', `stream-${streamerId}.sdp`);
    if (fs.existsSync(sdpPath) && !this.ffmpegProcesses.has(streamerId)) {
      try { fs.unlinkSync(sdpPath); } catch (e) {}
    }

    // Notificamos al DvrUploaderService para procesar inmediatamente SOLO los fragmentos cerrados de este streamer
    setTimeout(() => {
      this.dvrUploaderService.processAllImmediate(streamerId).catch(e => 
        this.logger.error(`Error en procesamiento inmediato de DVR (${streamerId}): ${e.message}`)
      );
    }, 1000); // 1 sec delay to ensure file lock is released
    
    const resolve = this.stopResolvers.get(streamerId);
    if (resolve) {
      resolve();
      this.stopResolvers.delete(streamerId);
    }
  }
}
