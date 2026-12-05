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
    return this.portCounter;
  }

  async startRecording(producers: types.Producer[], streamerId: string, transmisionId?: number, userId?: number) {
    if (producers.length === 0) return;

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
      this.logger.log(`Resumiendo grabación para ${streamerId} (${producers.length} productores)`);
    } else {
      this.logger.log(`Iniciando grabación para ${streamerId} con ${producers.length} productores: ${producers.map(p => p.kind).join(', ')}`);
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

    for (const producer of producers) {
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

      const process = ffmpeg(sdpPath)
        .inputOptions([
          '-protocol_whitelist', 'file,rtp,udp',
          '-rw_timeout', '10000000', // 10 seconds of tolerance for reconnects
          '-analyzeduration', '20000000',
          '-probesize', '20000000'
        ])
      .outputOptions([
        '-map', '0:v?',
        '-map', '0:a?',
        '-c:v', 'copy',
        '-c:a', 'aac',
        '-b:a', '128k',
        '-ar', '48000',
        '-strict', 'experimental',
        '-f', 'segment',
        '-segment_time', '900', // 15 minutos en segundos
        '-segment_format', 'mp4',
        '-segment_format_options', 'movflags=frag_keyframe+empty_moov+default_base_moof',
        '-reset_timestamps', '1',
        '-strftime', '1',
        '-y'
      ])
      .on('start', (cmd) => this.logger.log(`FFmpeg started: ${cmd}`))
      .on('stderr', (stderrLine) => this.logger.debug(`FFmpeg stderr: ${stderrLine}`))
      .on('error', async (err) => {
        this.logger.error(`FFmpeg error: ${err.message}`);
        
        // Extract camera ID if streamerId starts with rtsp-
        let camId: string | undefined = undefined;
        if (streamerId.startsWith('rtsp-')) {
          camId = streamerId.split('rtsp-')[1];
        }
        
        await this.logsService.error('DVR', `FFmpeg crasheó para streamer ${streamerId}: ${err.message}`, camId, { streamerId, transmisionId, userId });
        await this.finalizeRecording(streamerId, dirPath);
      })
        .on('end', async () => {
          this.logger.log(`Grabación finalizada para streamer ${streamerId}`);
          await this.finalizeRecording(streamerId, dirPath);
        });

      process.save(outputPath);
      this.ffmpegProcesses.set(streamerId, process);
    }

    // FIX: FFmpeg takes a few milliseconds to start and bind the UDP ports.
    // If Mediasoup sends the initial keyframe before FFmpeg is listening, it gets lost,
    // and FFmpeg drops the stream because it can't find the resolution.
    // We wait 1.5 seconds to ensure FFmpeg is listening, then request a fresh keyframe.
    setTimeout(async () => {
      for (const consumer of consumers) {
        if (consumer.kind === 'video') {
          try {
            await consumer.requestKeyFrame();
            this.logger.log(`Keyframe requested for video consumer ${consumer.id}`);
            
            // Check if Mediasoup is actually receiving video from the browser
            const producer = producers.find(p => p.id === consumer.producerId);
            if (producer) {
              const stats = await producer.getStats();
              this.logger.debug(`Stats de red del cliente (${consumer.id}): ${JSON.stringify(stats)}`);
            }
          } catch (e) {
            this.logger.error(`Failed to request keyframe: ${e}`);
          }
        }
      }
    }, 1500);
  }

  async stopRecording(streamerId: string): Promise<void> {
    const process = this.ffmpegProcesses.get(streamerId);
    let stopPromise = Promise.resolve();

    if (process) {
      stopPromise = new Promise<void>((resolve) => {
        this.stopResolvers.set(streamerId, resolve);
      });

      if (process.ffmpegProc && process.ffmpegProc.stdin) {
        process.ffmpegProc.stdin.write('q\n');

        // Send a dummy UDP packet to unblock FFmpeg on Windows so it can process 'q'
        const dgram = require('dgram');
        const dummyClient = dgram.createSocket('udp4');
        const portsMap = this.recordPorts.get(streamerId);
        if (portsMap) {
          for (const port of portsMap.values()) {
            dummyClient.send(Buffer.from([0x00]), port, '127.0.0.1', () => {});
          }
        }
        setTimeout(() => dummyClient.close(), 100);

      } else {
        process.kill('SIGINT');
      }
      this.ffmpegProcesses.delete(streamerId);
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
    const consumers = this.recordConsumers.get(streamerId) || [];
    for (const consumer of consumers) {
      consumer.close();
    }
    this.recordConsumers.delete(streamerId);

    const transports = this.recordTransports.get(streamerId) || [];
    for (const transport of transports) {
      transport.close();
    }
    this.recordTransports.delete(streamerId);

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
    
    this.logger.log(`Pausando grabación (cerrando consumers) para ${streamerId}. FFmpeg se quedará esperando reconexión por 10s...`);
    
    const consumers = this.recordConsumers.get(streamerId) || [];
    for (const consumer of consumers) {
      consumer.close();
    }
    this.recordConsumers.delete(streamerId);

    const transports = this.recordTransports.get(streamerId) || [];
    for (const transport of transports) {
      transport.close();
    }
    this.recordTransports.delete(streamerId);
    
    // IMPORTANTE: NO matamos a ffmpegProc, ni borramos ffmpegProcesses ni recordPorts.
  }

  onModuleDestroy() {
    this.logger.log('Cerrando procesos FFmpeg y transportes de grabación al detener el módulo...');
    for (const streamerId of this.ffmpegProcesses.keys()) {
      this.stopRecording(streamerId);
    }
  }

  private async finalizeRecording(streamerId: string, dirPath: string) {
    const sdpPath = path.join(__dirname, '..', '..', `stream-${streamerId}.sdp`);
    if (fs.existsSync(sdpPath)) {
      try { fs.unlinkSync(sdpPath); } catch (e) {}
    }

    // Notificamos al DvrUploaderService para procesar inmediatamente el archivo cerrado
    setTimeout(() => {
      this.dvrUploaderService.processAllImmediate().catch(e => 
        this.logger.error(`Error en procesamiento inmediato de DVR: ${e.message}`)
      );
    }, 1000); // 1 sec delay to ensure file lock is released
    
    const resolve = this.stopResolvers.get(streamerId);
    if (resolve) {
      resolve();
      this.stopResolvers.delete(streamerId);
    }
  }
}
