import * as dgram from 'dgram';
import { AddressInfo } from 'net';

export interface RtpProxyStats {
  packetCount: number;
  lastPacketTime: number;
  idleMs: number;
  reanchorCount: number;
  hasReceivedPackets: boolean;
}

export class RtpProxy {
  private server: dgram.Socket;
  public proxyPort: number = 0;

  private initialSsrc: number | null = null;
  private currentSsrc: number | null = null;

  private lastRawSeq: number = 0;
  private lastRawTs: number = 0;
  private lastOutSeq: number = 0;
  private lastOutTs: number = 0;

  private seqOffset: number = 0;
  private tsOffset: number = 0;
  private useOffsets: boolean = false;
  private mainPt?: number;
  private clockRate: number = 90000;
  private readonly createdAt: number = Date.now();
  private lastPacketTime: number = 0;
  private packetCount: number = 0;
  private reanchorCount: number = 0;
  private closed: boolean = false;

  constructor(private targetPort: number, private targetIp: string = '127.0.0.1') {
    this.server = dgram.createSocket({
      type: 'udp4',
      recvBufferSize: 4 * 1024 * 1024,
      sendBufferSize: 4 * 1024 * 1024,
    });

    this.server.on('error', () => {
      // Evitar unhandled socket error en cierres o errores transitorios UDP
    });

    this.server.on('message', (msg, rinfo) => {
      if (this.closed) return;

      // Ignore packets from FFmpeg itself
      if (rinfo.port === this.targetPort || rinfo.port === this.targetPort + 1) return;

      if (msg.length >= 12) {
        const pt = msg.readUInt8(1) & 0x7F;

        // Validar si es RTP real y no RTCP (PT 200-206)
        if (pt >= 200 && pt <= 206) {
          return; // Ignore RTCP
        }

        // Si tenemos un PT principal configurado, ignorar todos los demas (e.g. RTX, FEC, Padding)
        if (this.mainPt !== undefined && pt !== this.mainPt) {
          return;
        }

        const now = Date.now();
        const currentSeq = msg.readUInt16BE(2);
        const currentTs = msg.readUInt32BE(4);
        const currentSsrc = msg.readUInt32BE(8);

        if (this.initialSsrc === null) {
          // Primer paquete recibido: Guardar como ancla
          this.initialSsrc = currentSsrc;
          this.currentSsrc = currentSsrc;
          this.lastRawSeq = currentSeq;
          this.lastRawTs = currentTs;
          this.lastOutSeq = currentSeq;
          this.lastOutTs = currentTs;
          this.lastPacketTime = now;
          this.packetCount = 1;
        } else {
          const wallElapsedMs = Math.max(0, now - this.lastPacketTime);
          const ssrcChanged = currentSsrc !== this.currentSsrc;

          // Detectar también reinicios o saltos abruptos de seq/ts con el MISMO SSRC
          // (ej. reconexión de Gateway sobre el mismo PlainTransport con ssrc fijo 11111/22222)
          const seqDelta = ((currentSeq - this.lastRawSeq + 0x8000) & 0xFFFF) - 0x8000;
          const tsDelta = (currentTs - this.lastRawTs) | 0;
          const backwardTsJump = tsDelta < -(this.clockRate * 2);
          const hugeForwardTsJump = tsDelta > this.clockRate * 30 && wallElapsedMs < 15000;
          const abruptSeqJump = Math.abs(seqDelta) > 500;

          if (ssrcChanged || abruptSeqJump || backwardTsJump || hugeForwardTsJump) {
            // Reanclar offsets para mantener secuencia y reloj RTP monotónicos hacia FFmpeg
            const clampedElapsedMs = Math.min(60000, Math.max(20, wallElapsedMs));
            const elapsedTicks = Math.floor(clampedElapsedMs * (this.clockRate / 1000));

            this.seqOffset = (this.lastOutSeq + 1 - currentSeq) & 0xFFFF;
            this.tsOffset = (this.lastOutTs + elapsedTicks - currentTs) >>> 0;
            this.currentSsrc = currentSsrc;
            this.useOffsets = true;
            this.reanchorCount++;
          }

          if (this.useOffsets) {
            const newSeq = (currentSeq + this.seqOffset) & 0xFFFF;
            const newTs = (currentTs + this.tsOffset) >>> 0;

            msg.writeUInt16BE(newSeq, 2);
            msg.writeUInt32BE(newTs, 4);
            msg.writeUInt32BE(this.initialSsrc, 8);

            this.lastOutSeq = newSeq;
            this.lastOutTs = newTs;
          } else {
            this.lastOutSeq = currentSeq;
            this.lastOutTs = currentTs;
          }

          this.lastRawSeq = currentSeq;
          this.lastRawTs = currentTs;
          this.lastPacketTime = now;
          this.packetCount++;
        }
      }

      if (!this.closed) {
        this.server.send(msg, this.targetPort, this.targetIp);
      }
    });
  }

  setMainPt(pt: number, clockRate: number = 90000) {
    this.mainPt = pt;
    this.clockRate = clockRate;
  }

  getStats(): RtpProxyStats {
    const now = Date.now();
    const hasReceivedPackets = this.packetCount > 0;
    const referenceTime = hasReceivedPackets ? this.lastPacketTime : this.createdAt;
    return {
      packetCount: this.packetCount,
      lastPacketTime: this.lastPacketTime,
      idleMs: Math.max(0, now - referenceTime),
      reanchorCount: this.reanchorCount,
      hasReceivedPackets,
    };
  }

  async start(): Promise<number> {
    return new Promise((resolve) => {
      this.server.bind(0, '127.0.0.1', () => {
        this.proxyPort = (this.server.address() as AddressInfo).port;
        resolve(this.proxyPort);
      });
    });
  }

  stop() {
    this.closed = true;
    try {
      this.server.close();
    } catch {}
  }
}
