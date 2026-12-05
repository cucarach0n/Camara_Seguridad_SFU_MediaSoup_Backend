import { Injectable, OnModuleInit, Logger } from '@nestjs/common';
import * as mediasoup from 'mediasoup';
import { types } from 'mediasoup';
import { config } from './config';

@Injectable()
export class MediasoupService implements OnModuleInit {
  private readonly logger = new Logger(MediasoupService.name);
  private worker: types.Worker;
  private router: types.Router;

  async onModuleInit() {
    await this.initMediasoup();
  }

  private async initMediasoup() {
    this.worker = await mediasoup.createWorker({
      logLevel: config.worker.logLevel as any,
      logTags: config.worker.logTags as any[],
      rtcMinPort: config.worker.rtcMinPort,
      rtcMaxPort: config.worker.rtcMaxPort,
    });

    this.worker.on('died', () => {
      this.logger.error('Mediasoup worker died, exiting in 2 seconds... [pid:%d]', this.worker.pid);
      setTimeout(() => process.exit(1), 2000);
    });

    this.logger.log(`Mediasoup worker created [pid:${this.worker.pid}]`);

    this.router = await this.worker.createRouter({ mediaCodecs: config.router.mediaCodecs });
    this.logger.log('Mediasoup router created');
  }

  getRouterRtpCapabilities() {
    return this.router.rtpCapabilities;
  }

  async createWebRtcTransport(): Promise<types.WebRtcTransport> {
    const udpBufferBytes = 4 * 1024 * 1024; // 4 MB para absorber keyframes 1080p sin descartes UDP en Windows
    const listenInfos: types.TransportListenInfo[] = [];

    for (const listenIp of config.webRtcTransport.listenIps) {
      if (config.webRtcTransport.enableUdp) {
        listenInfos.push({
          protocol: 'udp',
          ip: listenIp.ip,
          announcedAddress: listenIp.announcedIp,
          recvBufferSize: udpBufferBytes,
          sendBufferSize: udpBufferBytes,
        });
      }
      if (config.webRtcTransport.enableTcp) {
        listenInfos.push({
          protocol: 'tcp',
          ip: listenIp.ip,
          announcedAddress: listenIp.announcedIp,
          recvBufferSize: udpBufferBytes,
          sendBufferSize: udpBufferBytes,
        });
      }
    }

    const transport = await this.router.createWebRtcTransport({
      listenInfos,
      enableUdp: config.webRtcTransport.enableUdp,
      enableTcp: config.webRtcTransport.enableTcp,
      preferUdp: config.webRtcTransport.preferUdp,
      initialAvailableOutgoingBitrate: config.webRtcTransport.initialAvailableOutgoingBitrate,
    });

    transport.on('dtlsstatechange', dtlsState => {
      if (dtlsState === 'closed') transport.close();
    });

    transport.on('@close', () => {
      this.logger.log(`Transport closed: ${transport.id}`);
    });

    return transport;
  }

  async createPlainTransport(options?: Partial<types.PlainTransportOptions>): Promise<types.PlainTransport> {
    const udpBufferBytes = 4 * 1024 * 1024; // 4 MB para evitar pérdida de ráfagas IDR 1080p desde FFmpeg
    const plainTransportOptions: any = {
      listenInfo: {
        protocol: 'udp',
        ip: config.plainTransport.listenIp.ip,
        recvBufferSize: udpBufferBytes,
        sendBufferSize: udpBufferBytes,
      },
      rtcpMux: false,
      comedia: false,
      ...options,
    };
    return await this.router.createPlainTransport(plainTransportOptions);
  }

  getRouter() {
    return this.router;
  }
}
