import { forwardRef, Inject, Injectable, Logger } from '@nestjs/common';
import { Cron, CronExpression } from '@nestjs/schedule';
import { InjectRepository } from '@nestjs/typeorm';
import { Repository } from 'typeorm';
import * as fs from 'fs';
import { TransmisionesService } from '../transmisiones/transmisiones.service';
import { GrabacionesService } from '../grabaciones/grabaciones.service';
import { GoogleDriveService } from '../google-drive/google-drive.service';
import { LogsService } from '../logs/logs.service';
import { Log } from '../logs/entities/log.entity';
import { RecordingService } from './recording.service';
import { EdgeUploadService } from './edge-upload.service';
import { SignalingGateway } from '../signaling/signaling.gateway';
import { formatDateFolder, getRecordingsRoot } from './storage-path.util';

export interface ContinuityInterval {
  startMs: number;
  endMs: number;
}

export interface ContinuityGap {
  startMs: number;
  endMs: number;
  startIso: string;
  endIso: string;
  startLabel: string;
  endLabel: string;
  durationSec: number;
  severity: 'minor' | 'major' | 'critical';
}

export interface ContinuityResult {
  coveredSec: number;
  expectedSec: number;
  slaPercent: number;
  gaps: ContinuityGap[];
  clipsCount: number;
}

export function computeContinuityForIntervals(
  rawClips: ContinuityInterval[],
  windowStartMs: number,
  windowEndMs: number,
  options?: {
    toleranceSec?: number;
    offWindows?: ContinuityInterval[];
    checkTrailingGap?: boolean;
    trailingGraceSec?: number;
  },
): ContinuityResult {
  const toleranceMs = Math.max(5, options?.toleranceSec ?? 15) * 1000;
  const trailingGraceMs = Math.max(0, options?.trailingGraceSec ?? 16 * 60) * 1000;

  if (windowEndMs <= windowStartMs) {
    return { coveredSec: 0, expectedSec: 0, slaPercent: 100, gaps: [], clipsCount: rawClips.length };
  }

  // 1. Acotar clips a la ventana y ordenar
  const clamped = rawClips
    .map((c) => ({
      startMs: Math.max(windowStartMs, c.startMs),
      endMs: Math.min(windowEndMs, c.endMs),
    }))
    .filter((c) => c.endMs > c.startMs)
    .sort((a, b) => a.startMs - b.startMs);

  // 2. Unión exacta de intervalos (deduplica solapamientos de 3-5s del Make-Before-Break sin inflar SLA)
  const merged: ContinuityInterval[] = [];
  for (const iv of clamped) {
    const last = merged[merged.length - 1];
    if (!last || iv.startMs > last.endMs) {
      merged.push({ startMs: iv.startMs, endMs: iv.endMs });
    } else if (iv.endMs > last.endMs) {
      last.endMs = iv.endMs;
    }
  }

  const coveredMs = merged.reduce((sum, iv) => sum + (iv.endMs - iv.startMs), 0);

  // Normalizar ventanas de DVR OFF manual
  const offMerged: ContinuityInterval[] = [];
  for (const off of (options?.offWindows || [])
    .map((w) => ({
      startMs: Math.max(windowStartMs, w.startMs),
      endMs: Math.min(windowEndMs, w.endMs),
    }))
    .filter((w) => w.endMs > w.startMs)
    .sort((a, b) => a.startMs - b.startMs)) {
    const last = offMerged[offMerged.length - 1];
    if (!last || off.startMs > last.endMs) {
      offMerged.push({ ...off });
    } else if (off.endMs > last.endMs) {
      last.endMs = off.endMs;
    }
  }

  const isCoveredByOffWindow = (gapStart: number, gapEnd: number): boolean => {
    for (const off of offMerged) {
      if (off.startMs <= gapStart + 5000 && off.endMs >= gapEnd - 5000) {
        return true;
      }
    }
    return false;
  };

  const formatTimeLabel = (ms: number): string => {
    const d = new Date(ms);
    const pad = (n: number) => String(n).padStart(2, '0');
    return `${pad(d.getHours())}:${pad(d.getMinutes())}:${pad(d.getSeconds())}`;
  };

  const pushGapIfValid = (gaps: ContinuityGap[], startMs: number, endMs: number) => {
    const diffMs = endMs - startMs;
    if (diffMs <= toleranceMs) return;
    if (isCoveredByOffWindow(startMs, endMs)) return;
    const durationSec = Math.round(diffMs / 1000);
    const severity: ContinuityGap['severity'] =
      durationSec > 300 ? 'critical' : durationSec > 60 ? 'major' : 'minor';
    gaps.push({
      startMs,
      endMs,
      startIso: new Date(startMs).toISOString(),
      endIso: new Date(endMs).toISOString(),
      startLabel: formatTimeLabel(startMs),
      endLabel: formatTimeLabel(endMs),
      durationSec,
      severity,
    });
  };

  // 3. Detectar huecos entre intervalos consecutivos (y hueco final si aplica)
  const gaps: ContinuityGap[] = [];
  for (let i = 0; i < merged.length - 1; i++) {
    pushGapIfValid(gaps, merged[i].endMs, merged[i + 1].startMs);
  }

  if (options?.checkTrailingGap && merged.length > 0) {
    const lastEnd = merged[merged.length - 1].endMs;
    if (windowEndMs - lastEnd > trailingGraceMs) {
      pushGapIfValid(gaps, lastEnd, windowEndMs);
    }
  }

  // Ventana efectiva esperada: desde el inicio del primer clip (o windowStart si se audita día completo)
  const effectiveStart = merged.length > 0 ? Math.min(merged[0].startMs, windowStartMs) : windowStartMs;
  const effectiveEnd =
    merged.length > 0 && !options?.checkTrailingGap
      ? Math.max(merged[merged.length - 1].endMs, Math.min(windowEndMs, merged[0].startMs))
      : windowEndMs;
  const offDurationMs = offMerged.reduce((s, w) => s + (w.endMs - w.startMs), 0);
  const rawExpectedMs = Math.max(0, effectiveEnd - effectiveStart - offDurationMs);
  const expectedMs = Math.max(coveredMs, rawExpectedMs);

  const slaPercent =
    expectedMs > 0 ? Math.min(100, Number(((coveredMs / expectedMs) * 100).toFixed(2))) : 100;

  return {
    coveredSec: Math.round(coveredMs / 1000),
    expectedSec: Math.round(expectedMs / 1000),
    slaPercent,
    gaps,
    clipsCount: rawClips.length,
  };
}

@Injectable()
export class DvrAuditService {
  private readonly logger = new Logger(DvrAuditService.name);
  private readonly recordingsDir = getRecordingsRoot();
  private readonly ALERT_COOLDOWN_MS = Math.max(
    60_000,
    Number(process.env.DVR_ALERT_COOLDOWN_MS || 15 * 60 * 1000),
  );
  private readonly GAP_TOLERANCE_SEC = Math.max(5, Number(process.env.DVR_GAP_TOLERANCE_SEC || 15));

  private alertCooldowns = new Map<string, number>();
  private cameraUnhealthySince = new Map<string, number>();
  private reportedHistoricalGaps = new Set<string>();
  private isAuditCronRunning = false;
  private minuteCounter = 0;

  constructor(
    private readonly transmisionesService: TransmisionesService,
    private readonly grabacionesService: GrabacionesService,
    private readonly googleDriveService: GoogleDriveService,
    private readonly logsService: LogsService,
    @Inject(forwardRef(() => RecordingService))
    private readonly recordingService: RecordingService,
    @Inject(forwardRef(() => EdgeUploadService))
    private readonly edgeUploadService: EdgeUploadService,
    @Inject(forwardRef(() => SignalingGateway))
    private readonly signalingGateway: SignalingGateway,
    @InjectRepository(Log)
    private readonly logsRepo: Repository<Log>,
  ) {}

  public isTelegramConfigured(): boolean {
    return Boolean((process.env.TELEGRAM_BOT_TOKEN || '').trim() && (process.env.TELEGRAM_CHAT_ID || '').trim());
  }

  public getDiskHealth(): {
    freeBytes: number;
    totalBytes: number;
    freeGB: number;
    totalGB: number;
    usedPercent: number;
    status: 'OK' | 'WARNING' | 'CRITICAL';
  } {
    try {
      const target = fs.existsSync(this.recordingsDir) ? this.recordingsDir : process.cwd();
      const st = fs.statfsSync(target);
      const freeBytes = st.bavail * st.bsize;
      const totalBytes = st.blocks * st.bsize;
      const freeGB = Number((freeBytes / 1024 / 1024 / 1024).toFixed(2));
      const totalGB = Number((totalBytes / 1024 / 1024 / 1024).toFixed(2));
      const usedPercent = totalBytes > 0 ? Number((((totalBytes - freeBytes) / totalBytes) * 100).toFixed(1)) : 0;
      const status: 'OK' | 'WARNING' | 'CRITICAL' =
        freeGB < 2 ? 'CRITICAL' : freeGB < 5 ? 'WARNING' : 'OK';
      return { freeBytes, totalBytes, freeGB, totalGB, usedPercent, status };
    } catch {
      return { freeBytes: 0, totalBytes: 0, freeGB: 0, totalGB: 0, usedPercent: 0, status: 'OK' };
    }
  }

  private async getManualOffWindows(fecha: string): Promise<Map<string, ContinuityInterval[]>> {
    const result = new Map<string, ContinuityInterval[]>();
    try {
      const rows = await this.logsRepo
        .createQueryBuilder('l')
        .where("l.origen = 'DVR_STATE'")
        .andWhere('l.creado_en >= :inicio AND l.creado_en <= :fin', {
          inicio: `${fecha} 00:00:00`,
          fin: `${fecha} 23:59:59`,
        })
        .orderBy('l.creado_en', 'ASC')
        .getMany();

      const openOffByCam = new Map<string, number>();
      const dayEndMs = Math.min(Date.now(), new Date(`${fecha}T23:59:59`).getTime());

      for (const row of rows) {
        const camId = String(row.camara_id || '');
        if (!camId) continue;
        const ts = new Date(row.creado_en).getTime();
        const isOff = String(row.mensaje || '').includes('DVR_OFF');
        const isOn = String(row.mensaje || '').includes('DVR_ON');

        if (isOff && !openOffByCam.has(camId)) {
          openOffByCam.set(camId, ts);
        } else if (isOn && openOffByCam.has(camId)) {
          const startMs = openOffByCam.get(camId)!;
          openOffByCam.delete(camId);
          if (!result.has(camId)) result.set(camId, []);
          result.get(camId)!.push({ startMs, endMs: ts });
        }
      }

      for (const [camId, startMs] of openOffByCam.entries()) {
        if (!result.has(camId)) result.set(camId, []);
        result.get(camId)!.push({ startMs, endMs: dayEndMs });
      }
    } catch {}
    return result;
  }

  public async getContinuityReport(
    fecha: string,
    userId: number,
    rol: string,
    transmisionId?: number,
  ) {
    const cleanDate = /^\d{4}-\d{2}-\d{2}$/.test(fecha) ? fecha : formatDateFolder(new Date());
    const todayStr = formatDateFolder(new Date());
    const isToday = cleanDate === todayStr;

    const dayStartMs = new Date(`${cleanDate}T00:00:00`).getTime();
    const dayEndMs = isToday ? Date.now() : new Date(`${cleanDate}T23:59:59`).getTime();

    const [transList, recordings, offWindowsMap] = await Promise.all([
      this.transmisionesService.getList(userId, rol),
      this.grabacionesService.getRecordingsForAuditDay(cleanDate, transmisionId),
      this.getManualOffWindows(cleanDate),
    ]);

    const allowedTrans = transList.filter((t) => {
      if (t.tipo_origen !== 'RTSP') return false;
      if (transmisionId && t.id !== transmisionId) return false;
      return true;
    });

    const clipsByTrans = new Map<number, ContinuityInterval[]>();
    for (const g of recordings) {
      if (!g.transmision_id) continue;
      if (rol !== 'ADMIN' && g.user_id !== userId) continue;
      const startMs = new Date(g.creado_en).getTime();
      if (isNaN(startMs)) continue;
      const durSec = Math.max(1, Number(g.duracion_segundos || 0));
      let arr = clipsByTrans.get(g.transmision_id);
      if (!arr) {
        arr = [];
        clipsByTrans.set(g.transmision_id, arr);
      }
      arr.push({ startMs, endMs: startMs + durSec * 1000 });
    }

    const cameras = allowedTrans.map((t) => {
      const clips = clipsByTrans.get(t.id) || [];
      const createdMs = t.creado_en ? new Date(t.creado_en).getTime() : dayStartMs;
      // Para no penalizar antes de que la cámara existiera o antes de su primer clip si el DVR no estaba activo todo el día
      const effectiveStartMs =
        clips.length > 0
          ? Number(t.grabacion_activa) === 1
            ? Math.max(dayStartMs, createdMs)
            : clips[0].startMs
          : Math.max(dayStartMs, createdMs);

      const continuity = computeContinuityForIntervals(clips, effectiveStartMs, dayEndMs, {
        toleranceSec: this.GAP_TOLERANCE_SEC,
        offWindows: offWindowsMap.get(String(t.id)) || [],
        checkTrailingGap: isToday && Number(t.grabacion_activa) === 1,
        trailingGraceSec: 17 * 60, // tolera el segmento en curso de 15 min + 2 min
      });

      return {
        cameraId: String(t.id),
        transmisionId: t.id,
        nombre: t.nombre,
        grabacionActiva: Number(t.grabacion_activa) === 1,
        ...continuity,
      };
    });

    const activeForSla = cameras.filter((c) => c.grabacionActiva || c.clipsCount > 0);
    const totalExpected = activeForSla.reduce((s, c) => s + c.expectedSec, 0);
    const totalCovered = activeForSla.reduce((s, c) => s + c.coveredSec, 0);
    const globalSlaPercent =
      totalExpected > 0 ? Math.min(100, Number(((totalCovered / totalExpected) * 100).toFixed(2))) : 100;
    const totalGaps = cameras.reduce((s, c) => s + c.gaps.length, 0);

    return {
      fecha: cleanDate,
      globalSlaPercent,
      totalGaps,
      toleranceSec: this.GAP_TOLERANCE_SEC,
      cameras,
    };
  }

  public async getLiveOverview(userId: number, rol: string) {
    const todayStr = formatDateFolder(new Date());
    const [transList, driveQueue, continuityToday] = await Promise.all([
      this.transmisionesService.getList(userId, rol),
      this.grabacionesService.getDriveQueueHealth(),
      this.getContinuityReport(todayStr, userId, rol),
    ]);

    const connectedGateways = this.signalingGateway.getConnectedGatewayIds();
    const continuityByCam = new Map(continuityToday.cameras.map((c) => [c.cameraId, c]));
    const rtspCameras = transList.filter((t) => t.tipo_origen === 'RTSP');

    const cameras = rtspCameras.map((t) => {
      const camId = String(t.id);
      const streamerId = `rtsp-${camId}`;
      const gwId = t.gateway?.identificador || null;
      const gatewayConnected = Boolean(gwId && connectedGateways.has(gwId));
      const live = this.signalingGateway.getCameraLiveStatus(camId);
      const diag = this.recordingService.getSessionDiagnostic(streamerId);
      const dvrEnabled = Number(t.grabacion_activa) === 1;
      const cont = continuityByCam.get(camId);

      let recordingState: 'RECORDING' | 'ROTATING' | 'AUDIO_FALLBACK' | 'PAUSED' | 'STALLED' | 'STOPPED' | 'DVR_OFF' =
        'DVR_OFF';
      if (!dvrEnabled) {
        recordingState = 'DVR_OFF';
      } else if (diag) {
        if (diag.rotating) recordingState = 'ROTATING';
        else if (diag.paused) recordingState = 'PAUSED';
        else if (diag.uptimeSec > 25 && diag.lastFileGrowthAgoSec > 35) recordingState = 'STALLED';
        else if (diag.videoOnly) recordingState = 'AUDIO_FALLBACK';
        else recordingState = 'RECORDING';
      } else {
        recordingState = 'STOPPED';
      }

      return {
        cameraId: camId,
        transmisionId: t.id,
        nombre: t.nombre,
        gatewayId: gwId,
        gatewayConnected,
        cameraOnline: live.isOnline,
        streamActive: live.isStreamActive,
        grabacionActiva: dvrEnabled,
        recordingState,
        diagnostic: diag,
        todaySlaPercent: cont?.slaPercent ?? 100,
        todayGapsCount: cont?.gaps.length ?? 0,
        todayClipsCount: cont?.clipsCount ?? 0,
      };
    });

    const dvrExpectedCount = cameras.filter((c) => c.grabacionActiva).length;
    const dvrHealthyCount = cameras.filter(
      (c) =>
        c.grabacionActiva &&
        (c.recordingState === 'RECORDING' || c.recordingState === 'ROTATING' || c.recordingState === 'AUDIO_FALLBACK'),
    ).length;

    const disk = this.getDiskHealth();
    const driveEnabled = this.googleDriveService.isEnabled();
    const driveStatus: 'OK' | 'WARNING' | 'DISABLED' = !driveEnabled
      ? 'DISABLED'
      : driveQueue.oldestPendingMinutes > 120 || driveQueue.pendingCount > 15
        ? 'WARNING'
        : 'OK';

    return {
      generatedAt: new Date().toISOString(),
      recordingMode: process.env.RECORDING_MODE || 'A',
      today: todayStr,
      summary: {
        globalSlaPercent: continuityToday.globalSlaPercent,
        totalGapsToday: continuityToday.totalGaps,
        dvrExpectedCount,
        dvrHealthyCount,
        makeBeforeBreakRotations: this.recordingService.getRotationSuccessCount(),
        edgeStats: this.edgeUploadService.getStats(),
        telegramConfigured: this.isTelegramConfigured(),
      },
      disk,
      drive: {
        enabled: driveEnabled,
        status: driveStatus,
        pendingCount: driveQueue.pendingCount,
        oldestPendingMinutes: driveQueue.oldestPendingMinutes,
      },
      cameras,
    };
  }

  public async dispatchAlert(params: {
    cooldownKey: string;
    severity: 'INFO' | 'WARNING' | 'CRITICAL';
    type: string;
    message: string;
    cameraId?: string;
    cameraName?: string;
    ownerUserId?: number;
    details?: any;
    bypassCooldown?: boolean;
  }): Promise<{ sentTelegram: boolean; throttled: boolean }> {
    const now = Date.now();
    if (!params.bypassCooldown) {
      const lastSent = this.alertCooldowns.get(params.cooldownKey) || 0;
      if (now - lastSent < this.ALERT_COOLDOWN_MS) {
        return { sentTelegram: false, throttled: true };
      }
      this.alertCooldowns.set(params.cooldownKey, now);
    }

    const timestamp = new Date().toISOString();

    // 1. Guardar en tabla logs
    const logFn =
      params.severity === 'CRITICAL'
        ? this.logsService.error.bind(this.logsService)
        : params.severity === 'WARNING'
          ? this.logsService.warning.bind(this.logsService)
          : this.logsService.info.bind(this.logsService);
    await logFn('DVR_AUDIT', params.message, params.cameraId, {
      type: params.type,
      severity: params.severity,
      ...(params.details || {}),
    }).catch(() => {});

    // 2. Emitir alerta en tiempo real vía WebSocket
    this.signalingGateway.emitDvrHealthAlert(
      {
        severity: params.severity,
        type: params.type,
        cameraId: params.cameraId,
        cameraName: params.cameraName,
        message: params.message,
        timestamp,
        details: params.details,
      },
      params.ownerUserId,
    );

    // 3. Despachar por Telegram Bot si está configurado en .env
    const sentTelegram = await this.sendTelegramMessage(params.severity, params.type, params.message, params.cameraName);
    return { sentTelegram, throttled: false };
  }

  private async sendTelegramMessage(
    severity: 'INFO' | 'WARNING' | 'CRITICAL',
    type: string,
    message: string,
    cameraName?: string,
  ): Promise<boolean> {
    const token = (process.env.TELEGRAM_BOT_TOKEN || '').trim();
    const chatId = (process.env.TELEGRAM_CHAT_ID || '').trim();
    if (!token || !chatId) return false;

    const icon = severity === 'CRITICAL' ? '🚨' : severity === 'WARNING' ? '⚠️' : 'ℹ️';
    const lines = [
      `${icon} <b>[DVR ${severity}] ${type}</b>`,
      cameraName ? `📹 Cámara: <b>${this.escapeHtml(cameraName)}</b>` : null,
      this.escapeHtml(message),
      `🕒 ${new Date().toLocaleString()}`,
    ].filter(Boolean);

    try {
      const controller = new AbortController();
      const timer = setTimeout(() => controller.abort(), 8000);
      const res = await fetch(`https://api.telegram.org/bot${token}/sendMessage`, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({
          chat_id: chatId,
          text: lines.join('\n'),
          parse_mode: 'HTML',
          disable_web_page_preview: true,
        }),
        signal: controller.signal,
      });
      clearTimeout(timer);
      if (!res.ok) {
        const body = await res.text().catch(() => '');
        this.logger.warn(`Telegram Bot respondió HTTP ${res.status}: ${body.slice(0, 200)}`);
        return false;
      }
      return true;
    } catch (err) {
      this.logger.warn(`Error enviando alerta a Telegram Bot: ${(err as Error).message}`);
      return false;
    }
  }

  private escapeHtml(str: string): string {
    return str.replace(/&/g, '&amp;').replace(/</g, '&lt;').replace(/>/g, '&gt;');
  }

  /**
   * Cron cada minuto: verifica salud viva de cámaras DVR, espacio en disco, cola Google Drive
   * y cada 10 minutos audita huecos históricos del día actual.
   */
  @Cron(CronExpression.EVERY_MINUTE)
  async handleHealthMonitorCron() {
    if ((process.env.RECORDING_MODE || 'A') !== 'B') return;
    if (this.isAuditCronRunning) return;
    this.isAuditCronRunning = true;
    this.minuteCounter++;

    try {
      const now = Date.now();
      const transList = await this.transmisionesService.getList(0, 'ADMIN');
      const dvrCameras = transList.filter((t) => t.tipo_origen === 'RTSP' && Number(t.grabacion_activa) === 1);
      const connectedGateways = this.signalingGateway.getConnectedGatewayIds();

      // 1. Verificar que ninguna cámara DVR lleve >90s sin grabar o congelada
      for (const cam of dvrCameras) {
        const camId = String(cam.id);
        const diag = this.recordingService.getSessionDiagnostic(`rtsp-${camId}`);
        const healthy = Boolean(diag && (diag.uptimeSec <= 25 || diag.lastFileGrowthAgoSec <= 45));

        if (healthy) {
          this.cameraUnhealthySince.delete(camId);
          continue;
        }

        const firstSeen = this.cameraUnhealthySince.get(camId) || now;
        if (!this.cameraUnhealthySince.has(camId)) {
          this.cameraUnhealthySince.set(camId, firstSeen);
        }

        const downSec = Math.floor((now - firstSeen) / 1000);
        if (downSec >= 90) {
          const gwId = cam.gateway?.identificador;
          const gwConnected = Boolean(gwId && connectedGateways.has(gwId));
          const live = this.signalingGateway.getCameraLiveStatus(camId);
          const cause = !gwConnected
            ? `Gateway ${gwId || 'N/A'} desconectado (contingencia Edge activa en LAN si aplica)`
            : !live.isOnline
              ? 'Cámara IP offline en red local'
              : diag
                ? `FFmpeg sin escritura en disco por ${diag.lastFileGrowthAgoSec}s`
                : 'Sin sesión FFmpeg DVR activa';

          await this.dispatchAlert({
            cooldownKey: `CAM_DOWN:${camId}`,
            severity: 'CRITICAL',
            type: 'CAMERA_NOT_RECORDING',
            cameraId: camId,
            cameraName: cam.nombre,
            ownerUserId: cam.user_id,
            message: `La cámara "${cam.nombre}" (${camId}) lleva ${downSec}s sin grabar en Cloud. Causa: ${cause}.`,
            details: { downSec, gatewayId: gwId, gatewayConnected: gwConnected, cameraOnline: live.isOnline },
          });
        }
      }

      // 2. Verificar espacio en disco
      const disk = this.getDiskHealth();
      if (disk.status !== 'OK') {
        await this.dispatchAlert({
          cooldownKey: `DISK:${disk.status}`,
          severity: disk.status === 'CRITICAL' ? 'CRITICAL' : 'WARNING',
          type: 'LOW_DISK_SPACE',
          message: `Espacio libre en disco DVR en estado ${disk.status}: quedan ${disk.freeGB} GB libres (${disk.usedPercent}% usado).`,
          details: disk,
        });
      }

      // 3. Verificar cola de Google Drive (alerta temprana de token expirado o cuota agotada)
      if (this.googleDriveService.isEnabled()) {
        const queue = await this.grabacionesService.getDriveQueueHealth();
        if (queue.oldestPendingMinutes >= 120 || queue.pendingCount >= 15) {
          await this.dispatchAlert({
            cooldownKey: 'DRIVE_BACKLOG',
            severity: 'WARNING',
            type: 'DRIVE_UPLOAD_BACKLOG',
            message: `Cola de Google Drive atrasada: ${queue.pendingCount} clip(s) pendientes, el más antiguo lleva ${queue.oldestPendingMinutes} min esperando respaldo. Verifique token OAuth o cuota.`,
            details: queue,
          });
        }
      }

      // 4. Cada 10 minutos: auditoría de huecos históricos del día actual (> 60s)
      if (this.minuteCounter % 10 === 0) {
        const todayStr = formatDateFolder(new Date());
        const report = await this.getContinuityReport(todayStr, 0, 'ADMIN');
        if (this.reportedHistoricalGaps.size > 500) {
          this.reportedHistoricalGaps.clear();
        }
        for (const cam of report.cameras) {
          if (!cam.grabacionActiva) continue;
          for (const gap of cam.gaps) {
            if (gap.durationSec < 60) continue;
            const gapKey = `${cam.cameraId}:${todayStr}:${gap.startLabel}`;
            if (this.reportedHistoricalGaps.has(gapKey)) continue;
            this.reportedHistoricalGaps.add(gapKey);

            await this.dispatchAlert({
              cooldownKey: `GAP:${gapKey}`,
              severity: gap.severity === 'critical' ? 'CRITICAL' : 'WARNING',
              type: 'CONTINUITY_GAP',
              cameraId: cam.cameraId,
              cameraName: cam.nombre,
              message: `Hueco de grabación detectado en "${cam.nombre}" (${gap.startLabel} - ${gap.endLabel}, duración: ${gap.durationSec}s). SLA actual del día: ${cam.slaPercent}%.`,
              details: gap,
            });
          }
        }
      }
    } catch (err) {
      this.logger.error(`Error en monitor/auditor DVR: ${(err as Error).message}`);
    } finally {
      this.isAuditCronRunning = false;
    }
  }
}
