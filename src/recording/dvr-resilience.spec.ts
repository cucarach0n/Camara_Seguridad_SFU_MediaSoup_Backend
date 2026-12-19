import * as dgram from 'dgram';
import * as fs from 'fs';
import * as os from 'os';
import * as path from 'path';
import { RtpProxy } from './rtp-proxy';
import { DvrCleanerService } from './dvr-cleaner.service';
import { RecordingService } from './recording.service';
import { computeContinuityForIntervals } from './dvr-audit.service';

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

  describe('DvrAuditService (Fase 4: Unión de intervalos SLA y huecos)', () => {
    it('fusiona solapamientos de Make-Before-Break sin inflar SLA y detecta huecos reales descontando DVR OFF', () => {
      const base = new Date('2026-12-19T00:00:00').getTime();
      const min = 60 * 1000;

      // 00:00-00:15, 00:14:55-00:30 (solapamiento 5s por Make-Before-Break),
      // hueco real de 2 min (00:30-00:32),
      // 00:32-00:45,
      // apagado manual DVR OFF (00:45-01:00) -> NO debe contarse como hueco ni penalizar SLA
      const clips = [
        { startMs: base, endMs: base + 15 * min },
        { startMs: base + 15 * min - 5000, endMs: base + 30 * min },
        { startMs: base + 32 * min, endMs: base + 45 * min },
      ];
      const offWindows = [{ startMs: base + 45 * min, endMs: base + 60 * min }];

      const res = computeContinuityForIntervals(clips, base, base + 60 * min, {
        toleranceSec: 15,
        offWindows,
        checkTrailingGap: true,
        trailingGraceSec: 60,
      });

      // Cubiertos exactos: 30m + 13m = 43m (2580s), sin duplicar los 5s solapados
      expect(res.coveredSec).toBe(43 * 60);
      // Esperados: 60m - 15m (DVR OFF) = 45m (2700s)
      expect(res.expectedSec).toBe(45 * 60);
      // SLA = 43 / 45 = 95.56% (nunca > 100%)
      expect(res.slaPercent).toBeCloseTo(95.56, 1);
      // Solo 1 hueco real (el de 2 min, severidad 'major'); la ventana DVR OFF no genera hueco
      expect(res.gaps.length).toBe(1);
      expect(res.gaps[0].durationSec).toBe(120);
      expect(res.gaps[0].severity).toBe('major');
    });
  });
});
