import * as dgram from 'dgram';
import * as fs from 'fs';
import * as os from 'os';
import * as path from 'path';
import { RtpProxy } from './rtp-proxy';
import { DvrCleanerService } from './dvr-cleaner.service';
import { RecordingService } from './recording.service';

function makeRtpPacket(pt: number, seq: number, ts: number, ssrc: number): Buffer {
  const buf = Buffer.alloc(16);
  buf.writeUInt8(0x80, 0);
  buf.writeUInt8(pt & 0x7f, 1);
  buf.writeUInt16BE(seq & 0xffff, 2);
  buf.writeUInt32BE(ts >>> 0, 4);
  buf.writeUInt32BE(ssrc >>> 0, 8);
  return buf;
}

describe('DVR Resilience (Fase 1 + Fase 2)', () => {
  describe('RtpProxy', () => {
    it('re-ancla secuencias y timestamps incluso cuando el Gateway reconecta con el mismo SSRC', async () => {
      const received: Array<{ seq: number; ts: number; ssrc: number }> = [];
      const sink = dgram.createSocket('udp4');

      const sinkPort = await new Promise<number>((resolve) => {
        sink.on('message', (msg) => {
          received.push({
            seq: msg.readUInt16BE(2),
            ts: msg.readUInt32BE(4),
            ssrc: msg.readUInt32BE(8),
          });
        });
        sink.bind(0, '127.0.0.1', () => resolve(sink.address().port));
      });

      const proxy = new RtpProxy(sinkPort);
      proxy.setMainPt(101, 90000);
      const proxyPort = await proxy.start();
      const sender = dgram.createSocket('udp4');

      const sendPkt = (pkt: Buffer) =>
        new Promise<void>((resolve, reject) =>
          sender.send(pkt, proxyPort, '127.0.0.1', (err) => (err ? reject(err) : resolve())),
        );

      try {
        // Flujo inicial con SSRC 11111
        await sendPkt(makeRtpPacket(101, 5000, 900000, 11111));
        await sendPkt(makeRtpPacket(101, 5001, 903600, 11111));
        await new Promise((r) => setTimeout(r, 40));

        // Simular reinicio del Gateway con el MISMO SSRC 11111 pero seq/ts reiniciados a 1 / 0
        await sendPkt(makeRtpPacket(101, 1, 0, 11111));
        await sendPkt(makeRtpPacket(101, 2, 3600, 11111));
        await new Promise((r) => setTimeout(r, 60));

        expect(received.length).toBe(4);
        // Secuencia estrictamente continua (5000, 5001, 5002, 5003)
        expect(received.map((r) => r.seq)).toEqual([5000, 5001, 5002, 5003]);
        // Timestamps monotónicos crecientes (sin salto hacia atrás a 0)
        expect(received[2].ts).toBeGreaterThan(received[1].ts);
        expect(received[3].ts).toBeGreaterThan(received[2].ts);
        // SSRC consistente
        expect(received.every((r) => r.ssrc === 11111)).toBe(true);

        const stats = proxy.getStats();
        expect(stats.packetCount).toBe(4);
        expect(stats.reanchorCount).toBe(1);
        expect(stats.hasReceivedPackets).toBe(true);
      } finally {
        proxy.stop();
        sender.close();
        sink.close();
      }
    });
  });

  describe('DvrCleanerService', () => {
    it('retiene videos >24h no subidos a Drive y en emergencia prioriza borrar los ya respaldados', async () => {
      const tmpDir = fs.mkdtempSync(path.join(os.tmpdir(), 'dvr-cleaner-test-'));
      try {
        const oldBackedUp = path.join(tmpDir, 'rec__rtsp-1__1__1__20261210_010000.mp4');
        const oldUnbacked = path.join(tmpDir, 'rec__rtsp-1__1__1__20261210_011500.mp4');
        const activeOpen = path.join(tmpDir, 'rec__rtsp-1__1__1__20261210_013000.mp4');

        fs.writeFileSync(oldBackedUp, Buffer.alloc(2048, 1));
        fs.writeFileSync(oldUnbacked, Buffer.alloc(2048, 2));
        fs.writeFileSync(activeOpen, Buffer.alloc(2048, 3));

        // Simular archivos con 30 horas de antigüedad (> 24h, < 72h)
        const thirtyHoursAgo = new Date(Date.now() - 30 * 60 * 60 * 1000);
        for (const f of [oldBackedUp, oldUnbacked, activeOpen]) {
          fs.utimesSync(f, thirtyHoursAgo, thirtyHoursAgo);
        }

        const grabacionesMock: any = {
          isVideoSafeToPurge: jest.fn(async (name: string) =>
            name.includes('010000')
              ? { safe: true, reason: 'backed_up_drive' }
              : { safe: false, reason: 'pending_drive_upload' },
          ),
          getUploadedVideoNames: jest.fn(async () => new Set([path.basename(oldBackedUp)])),
        };
        const driveMock: any = { isEnabled: () => true };
        const deteccionesMock: any = { isSnapshotSafeToPurge: jest.fn(async () => false) };
        const recordingMock: any = {
          getProtectedFilePaths: () => new Set([path.resolve(activeOpen)]),
        };

        const cleaner = new DvrCleanerService(deteccionesMock, grabacionesMock, driveMock, recordingMock);
        (cleaner as any).recordingsDir = tmpDir;

        await cleaner.handleCron();

        // El respaldado en Drive (>24h) se borra; el pendiente de Drive y el archivo activo protegido permanecen
        expect(fs.existsSync(oldBackedUp)).toBe(false);
        expect(fs.existsSync(oldUnbacked)).toBe(true);
        expect(fs.existsSync(activeOpen)).toBe(true);

        // Recrear el respaldado y probar purga de emergencia sin permiso extremo (<5GB pero >=1.5GB)
        fs.writeFileSync(oldBackedUp, Buffer.alloc(2048, 1));
        fs.utimesSync(oldBackedUp, thirtyHoursAgo, thirtyHoursAgo);

        await (cleaner as any).emergencyCleanup(2, false);
        expect(fs.existsSync(oldBackedUp)).toBe(false);
        // No debe borrar el pendiente de Drive si aún hay >= 1.5GB libres
        expect(fs.existsSync(oldUnbacked)).toBe(true);
        expect(fs.existsSync(activeOpen)).toBe(true);
      } finally {
        fs.rmSync(tmpDir, { recursive: true, force: true });
      }
    });
  });

  describe('RecordingService (Puertos seguros y Make-Before-Break)', () => {
    function createService(): RecordingService {
      return new RecordingService(
        {} as any,
        {} as any,
        {} as any,
        { processAllImmediate: jest.fn(async () => {}) } as any,
        { info: jest.fn(async () => {}), error: jest.fn(async () => {}) } as any,
        {} as any,
      );
    }

    it('evita colisiones de puertos y los libera al cerrar sesión', () => {
      const svc = createService();
      const p1 = (svc as any).allocatePort();
      const p2 = (svc as any).allocatePort();
      expect(p1).not.toBe(p2);
      expect((svc as any).allocatedPorts.has(p1)).toBe(true);

      const map = new Map<string, number>([['video', p1]]);
      (svc as any).releasePorts(map);
      expect((svc as any).allocatedPorts.has(p1)).toBe(false);
      expect((svc as any).allocatedPorts.has(p2)).toBe(true);
    });

    it('realiza rollback conservando la sesión original si el relevo Make-Before-Break no escribe en disco', async () => {
      const tmpDir = fs.mkdtempSync(path.join(os.tmpdir(), 'dvr-mbb-test-'));
      try {
        const svc = createService();
        const oldSession: any = {
          streamerId: 'rtsp-99',
          generation: 1,
          dirPath: tmpDir,
          targetFps: 20,
          hasAudio: false,
          videoOnly: true,
          producers: [{ id: 'p1', kind: 'video', closed: false }],
          startedAt: Date.now() - 4 * 60 * 60 * 1000,
          nextRefreshAfterMs: 4 * 60 * 60 * 1000,
          paused: false,
          intentionalStop: false,
          finalized: false,
          ports: new Map(),
          proxies: new Map(),
          transports: [],
          consumers: [],
        };
        const standbySession: any = {
          ...oldSession,
          generation: 2,
        };

        (svc as any).activeSessions.set('rtsp-99', oldSession);
        jest.spyOn(svc as any, 'createAndStartSession').mockImplementation(async () => {
          (svc as any).standbySessions.set('rtsp-99', standbySession);
          return standbySession;
        });
        jest.spyOn(svc as any, 'scheduleKeyframeRequests').mockImplementation(() => {});
        jest.spyOn(svc as any, 'waitForStandbyDiskConfirmation').mockResolvedValue({
          confirmed: false,
          filePath: null,
          size: 0,
          failReason: 'timeout simulado',
        });
        const stopSpy = jest.spyOn(svc as any, 'stopSession').mockResolvedValue(undefined);

        const ok = await svc.rotateRecording('rtsp-99', 'test rollback');
        expect(ok).toBe(false);
        // La sesión original DEBE seguir activa intacta
        expect((svc as any).activeSessions.get('rtsp-99')).toBe(oldSession);
        // Solo se detuvo el standby fallido
        expect(stopSpy).toHaveBeenCalledTimes(1);
        expect(stopSpy).toHaveBeenCalledWith(standbySession);
      } finally {
        fs.rmSync(tmpDir, { recursive: true, force: true });
      }
    });

    it('promueve el relevo Make-Before-Break y cierra la sesión anterior solo tras confirmar escritura en disco', async () => {
      const tmpDir = fs.mkdtempSync(path.join(os.tmpdir(), 'dvr-mbb-ok-'));
      try {
        const svc = createService();
        const oldSession: any = {
          streamerId: 'rtsp-100',
          generation: 1,
          dirPath: tmpDir,
          targetFps: 20,
          hasAudio: false,
          videoOnly: true,
          producers: [{ id: 'p1', kind: 'video', closed: false }],
          startedAt: Date.now() - 4 * 60 * 60 * 1000,
          nextRefreshAfterMs: 4 * 60 * 60 * 1000,
          paused: false,
          intentionalStop: false,
          finalized: false,
          ports: new Map(),
          proxies: new Map(),
          transports: [],
          consumers: [],
        };
        const standbySession: any = {
          ...oldSession,
          generation: 2,
        };

        (svc as any).activeSessions.set('rtsp-100', oldSession);
        jest.spyOn(svc as any, 'createAndStartSession').mockImplementation(async () => {
          (svc as any).standbySessions.set('rtsp-100', standbySession);
          return standbySession;
        });
        jest.spyOn(svc as any, 'scheduleKeyframeRequests').mockImplementation(() => {});
        jest.spyOn(svc as any, 'waitForStandbyDiskConfirmation').mockResolvedValue({
          confirmed: true,
          filePath: path.join(tmpDir, 'rec__rtsp-100__100__1__20261214_190000.mp4'),
          size: 65536,
        });
        const stopSpy = jest.spyOn(svc as any, 'stopSession').mockResolvedValue(undefined);

        const ok = await svc.rotateRecording('rtsp-100', 'refresco preventivo');
        expect(ok).toBe(true);
        // La sesión promovida es standbySession (g2)
        expect((svc as any).activeSessions.get('rtsp-100')).toBe(standbySession);
        expect((svc as any).standbySessions.has('rtsp-100')).toBe(false);
        // La sesión anterior (g1) fue cerrada limpiamente después de promover g2
        expect(stopSpy).toHaveBeenCalledTimes(1);
        expect(stopSpy).toHaveBeenCalledWith(oldSession);
      } finally {
        fs.rmSync(tmpDir, { recursive: true, force: true });
      }
    });
  });
});
