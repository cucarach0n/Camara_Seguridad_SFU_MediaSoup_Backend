import {
  BadRequestException,
  Injectable,
  Logger,
  OnModuleDestroy,
} from '@nestjs/common';
import { InjectRepository } from '@nestjs/typeorm';
import { Repository } from 'typeorm';
import * as crypto from 'crypto';
import * as fs from 'fs';
import { TelegramSuscripcion } from './entities/telegram-suscripcion.entity';
import { Usuario } from '../usuarios/entities/usuario.entity';
import { Transmision } from '../transmisiones/entities/transmision.entity';
import { DeteccionIa } from '../detecciones/entities/deteccion-ia.entity';
import { LogsService } from '../logs/logs.service';
import { GeminiEnrichedEvent } from '../gemini/gemini.service';
import { resolveRecordingPath } from '../recording/storage-path.util';
import {
  drawBoundingBoxesOnJpeg,
  escapeTelegramHtml,
  isCameraMutedForSubscription,
  parseMutedCamerasMap,
  translateDetectionLabel,
} from './telegram-bbox.util';

export interface IncomingTelegramAiDetection {
  deteccionId: number;
  userId: number;
  cameraId: string;
  cameraName: string;
  label: string;
  category: string;
  confidence: number;
  count: number;
  bboxes: Array<[number, number, number, number]>;
  snapshotRuta: string | null;
  geminiEnabled: boolean;
  detectedAt: string;
}

export interface ResolvedTelegramUser {
  userId: number;
  rol: 'ADMIN' | 'USER';
  username: string;
  isLinkedDbUser: boolean;
  subscription?: TelegramSuscripcion;
}

interface PendingGeminiAlert {
  timer: NodeJS.Timeout;
  params: IncomingTelegramAiDetection;
  recipients: Array<{
    key: string;
    userId: number;
    chatId: string;
    dibujarBbox: boolean;
    cooldownSeg: number;
    confianzaMin: number;
  }>;
}

export type SnapshotResolverFn = (
  cameraId: string,
  preferCache?: boolean,
) => Promise<{ buffer: Buffer; source: string } | null>;

const VALID_ALERT_CATS = new Set(['persona', 'animal', 'vehiculo', 'otro']);

@Injectable()
export class TelegramService implements OnModuleDestroy {
  private readonly logger = new Logger(TelegramService.name);

  private readonly pendingGeminiAlerts = new Map<number, PendingGeminiAlert>();
  private readonly cooldownMap = new Map<string, number>();
  private readonly sendQueue: Array<() => Promise<void>> = [];
  private isDrainingQueue = false;
  private botUsernameCache: string | null | undefined = undefined;
  private snapshotResolver?: SnapshotResolverFn;

  private readonly GEMINI_WAIT_MS = Math.max(2000, Number(process.env.TELEGRAM_GEMINI_WAIT_MS || 6000));

  constructor(
    @InjectRepository(TelegramSuscripcion)
    private readonly suscRepo: Repository<TelegramSuscripcion>,
    @InjectRepository(Usuario)
    private readonly usuariosRepo: Repository<Usuario>,
    @InjectRepository(Transmision)
    private readonly transmisionesRepo: Repository<Transmision>,
    @InjectRepository(DeteccionIa)
    private readonly deteccionesRepo: Repository<DeteccionIa>,
    private readonly logsService: LogsService,
  ) {}

  setSnapshotResolver(fn: SnapshotResolverFn) {
    this.snapshotResolver = fn;
  }

  getBotToken(): string {
    return (process.env.TELEGRAM_BOT_TOKEN || '').trim();
  }

  getDefaultChatId(): string {
    return (process.env.TELEGRAM_CHAT_ID || '').trim();
  }

  getAllowedEnvChatIds(): Set<string> {
    const raw = (process.env.TELEGRAM_ALLOWED_CHAT_IDS || '').trim();
    const set = new Set<string>();
    const def = this.getDefaultChatId();
    if (def) set.add(def);
    if (raw) {
      for (const part of raw.split(',')) {
        const clean = part.trim();
        if (clean) set.add(clean);
      }
    }
    return set;
  }

  getFrontendUrl(): string {
    return (process.env.FRONTEND_URL || '').trim().replace(/\/+$/, '');
  }

  isConfigured(): boolean {
    return Boolean(this.getBotToken());
  }

  async getBotUsername(): Promise<string | null> {
    if (!this.isConfigured()) return null;
    if (this.botUsernameCache !== undefined) return this.botUsernameCache;
    try {
      const res = await this.callApi<{ username?: string }>('getMe', {});
      this.botUsernameCache = res?.username || null;
      return this.botUsernameCache;
    } catch {
      return null;
    }
  }

  // ==================== TRANSPORTE BOT API (COLA + RETRY 429) ====================

  private enqueue<T>(task: () => Promise<T>): Promise<T> {
    return new Promise<T>((resolve, reject) => {
      this.sendQueue.push(async () => {
        try {
          resolve(await task());
        } catch (err) {
          reject(err);
        }
      });
      void this.drainQueue();
    });
  }

  private async drainQueue() {
    if (this.isDrainingQueue) return;
    this.isDrainingQueue = true;
    try {
      while (this.sendQueue.length > 0) {
        const fn = this.sendQueue.shift();
        if (fn) {
          await fn();
          // Pequeña cadencia para evitar burst limits de Telegram
          if (this.sendQueue.length > 0) {
            await new Promise((r) => setTimeout(r, 80));
          }
        }
      }
    } finally {
      this.isDrainingQueue = false;
    }
  }

  async callApi<T = any>(
    method: string,
    body: Record<string, any> | FormData,
    timeoutMs = 15000,
    signal?: AbortSignal,
  ): Promise<T | null> {
    const token = this.getBotToken();
    if (!token) return null;

    const url = `https://api.telegram.org/bot${token}/${method}`;
    const isForm = body instanceof FormData;

    for (let attempt = 0; attempt < 2; attempt++) {
      const controller = new AbortController();
      const onExternalAbort = () => controller.abort();
      if (signal) {
        if (signal.aborted) return null;
        signal.addEventListener('abort', onExternalAbort, { once: true });
      }
      const timer = setTimeout(() => controller.abort(), timeoutMs);

      try {
        const res = await fetch(url, {
          method: 'POST',
          headers: isForm ? undefined : { 'Content-Type': 'application/json' },
          body: isForm ? body : JSON.stringify(body),
          signal: controller.signal,
        });
        clearTimeout(timer);
        if (signal) signal.removeEventListener('abort', onExternalAbort);

        const data: any = await res.json().catch(() => null);
        if (res.status === 429 && attempt === 0) {
          const retryAfter = Math.min(10, Math.max(1, Number(data?.parameters?.retry_after || 2)));
          await new Promise((r) => setTimeout(r, retryAfter * 1000));
          continue;
        }
        if (!res.ok || data?.ok === false) {
          const desc = data?.description || `HTTP ${res.status}`;
          this.logger.debug(`Telegram ${method} respondió error: ${desc}`);
          return null;
        }
        return (data?.result ?? null) as T;
      } catch (err) {
        clearTimeout(timer);
        if (signal) signal.removeEventListener('abort', onExternalAbort);
        if (signal?.aborted) return null;
        if (attempt === 0) {
          await new Promise((r) => setTimeout(r, 400));
          continue;
        }
        this.logger.warn(`Error en Telegram ${method}: ${(err as Error).message}`);
        return null;
      }
    }
    return null;
  }

  async sendMessage(
    chatId: string | number,
    htmlText: string,
    options?: { replyMarkup?: Record<string, any>; disableWebPagePreview?: boolean },
  ): Promise<boolean> {
    if (!this.isConfigured() || !chatId) return false;
    const result = await this.enqueue(() =>
      this.callApi('sendMessage', {
        chat_id: String(chatId),
        text: htmlText.length > 4000 ? htmlText.slice(0, 3990) + '...' : htmlText,
        parse_mode: 'HTML',
        disable_web_page_preview: options?.disableWebPagePreview ?? true,
        ...(options?.replyMarkup ? { reply_markup: options.replyMarkup } : {}),
      }),
    );
    return result !== null;
  }

  async sendPhoto(
    chatId: string | number,
    jpegBuffer: Buffer,
    captionHtml?: string,
    options?: { replyMarkup?: Record<string, any>; filename?: string },
  ): Promise<boolean> {
    if (!this.isConfigured() || !chatId || !jpegBuffer || jpegBuffer.length === 0) return false;
    const result = await this.enqueue(() => {
      const form = new FormData();
      form.append('chat_id', String(chatId));
      form.append(
        'photo',
        new Blob([new Uint8Array(jpegBuffer)], { type: 'image/jpeg' }),
        options?.filename || 'captura.jpg',
      );
      if (captionHtml) {
        form.append('caption', captionHtml.slice(0, 1020));
        form.append('parse_mode', 'HTML');
      }
      if (options?.replyMarkup) {
        form.append('reply_markup', JSON.stringify(options.replyMarkup));
      }
      return this.callApi('sendPhoto', form, 20000);
    });
    return result !== null;
  }

  async sendVideo(
    chatId: string | number,
    mp4Buffer: Buffer,
    captionHtml?: string,
    options?: { replyMarkup?: Record<string, any>; filename?: string; durationSec?: number },
  ): Promise<boolean> {
    if (!this.isConfigured() || !chatId || !mp4Buffer || mp4Buffer.length === 0) return false;
    const result = await this.enqueue(() => {
      const form = new FormData();
      form.append('chat_id', String(chatId));
      form.append(
        'video',
        new Blob([new Uint8Array(mp4Buffer)], { type: 'video/mp4' }),
        options?.filename || 'clip.mp4',
      );
      form.append('supports_streaming', 'true');
      if (options?.durationSec) {
        form.append('duration', String(Math.round(options.durationSec)));
      }
      if (captionHtml) {
        form.append('caption', captionHtml.slice(0, 1020));
        form.append('parse_mode', 'HTML');
      }
      if (options?.replyMarkup) {
        form.append('reply_markup', JSON.stringify(options.replyMarkup));
      }
      return this.callApi('sendVideo', form, 45000);
    });
    return result !== null;
  }

  async sendMediaGroup(
    chatId: string | number,
    items: Array<{ buffer: Buffer; captionHtml?: string }>,
  ): Promise<boolean> {
    if (!this.isConfigured() || !chatId || items.length === 0) return false;
    if (items.length === 1) {
      return this.sendPhoto(chatId, items[0].buffer, items[0].captionHtml);
    }

    // Telegram permite máx 10 fotos por álbum
    const batch = items.slice(0, 10);
    const result = await this.enqueue(() => {
      const form = new FormData();
      form.append('chat_id', String(chatId));
      const media = batch.map((item, idx) => {
        const attachName = `photo${idx}`;
        form.append(
          attachName,
          new Blob([new Uint8Array(item.buffer)], { type: 'image/jpeg' }),
          `captura_${idx}.jpg`,
        );
        return {
          type: 'photo',
          media: `attach://${attachName}`,
          ...(item.captionHtml
            ? { caption: item.captionHtml.slice(0, 1020), parse_mode: 'HTML' }
            : {}),
        };
      });
      form.append('media', JSON.stringify(media));
      return this.callApi('sendMediaGroup', form, 30000);
    });
    return result !== null;
  }

  async sendChatAction(
    chatId: string | number,
    action: 'typing' | 'upload_photo' | 'upload_video',
  ): Promise<void> {
    if (!this.isConfigured() || !chatId) return;
    await this.callApi('sendChatAction', { chat_id: String(chatId), action }, 5000);
  }

  async answerCallbackQuery(
    callbackQueryId: string,
    text?: string,
    showAlert = false,
  ): Promise<void> {
    if (!this.isConfigured() || !callbackQueryId) return;
    await this.callApi(
      'answerCallbackQuery',
      {
        callback_query_id: callbackQueryId,
        ...(text ? { text: text.slice(0, 190) } : {}),
        show_alert: showAlert,
      },
      6000,
    );
  }

  // ==================== ALERTAS DE INFRAESTRUCTURA (DvrAuditService) ====================

  async sendSystemAlert(
    severity: 'INFO' | 'WARNING' | 'CRITICAL',
    type: string,
    message: string,
    cameraName?: string,
    ownerUserId?: number,
  ): Promise<boolean> {
    if (!this.isConfigured()) return false;

    const targetChats = new Set<string>();
    const defChat = this.getDefaultChatId();
    if (defChat) targetChats.add(defChat);

    if (ownerUserId && ownerUserId > 0) {
      const ownerSusc = await this.suscRepo.findOne({ where: { user_id: ownerUserId } }).catch(() => null);
      if (ownerSusc?.chat_id && Number(ownerSusc.habilitado) === 1) {
        targetChats.add(ownerSusc.chat_id);
      }
    }

    if (targetChats.size === 0) return false;

    const icon = severity === 'CRITICAL' ? '🚨' : severity === 'WARNING' ? '⚠️' : 'ℹ️';
    const lines = [
      `${icon} <b>[DVR ${severity}] ${escapeTelegramHtml(type)}</b>`,
      cameraName ? `📹 Cámara: <b>${escapeTelegramHtml(cameraName)}</b>` : null,
      escapeTelegramHtml(message),
      `🕒 ${new Date().toLocaleString('es-PE')}`,
    ].filter(Boolean);
    const html = lines.join('\n');

    let anySent = false;
    for (const chatId of targetChats) {
      const ok = await this.sendMessage(chatId, html);
      if (ok) anySent = true;
    }
    return anySent;
  }

  // ==================== PIPELINE ALERTAS IA (ESPERA A GEMINI + BBOX) ====================

  private parseCategories(raw?: string | null): Set<string> {
    const out = new Set<string>();
    const src = raw && raw.trim() ? raw : 'persona';
    for (const part of src.split(',')) {
      const clean = part.trim().toLowerCase();
      if (VALID_ALERT_CATS.has(clean)) out.add(clean);
    }
    if (out.size === 0) out.add('persona');
    return out;
  }

  private buildAlertReplyMarkup(cameraId: string) {
    const row1: any[] = [
      { text: '📸 Nueva captura', callback_data: `snap:${cameraId}` },
      { text: '🔇 Silenciar 15m', callback_data: `mute:${cameraId}:15` },
    ];
    const rows: any[][] = [row1];
    const front = this.getFrontendUrl();
    if (front) {
      rows.push([{ text: '🔗 Abrir Galería IA', url: `${front}/galeria` }]);
    }
    return { inline_keyboard: rows };
  }

  private readSnapshotFromDisk(snapshotRuta: string | null): Buffer | null {
    if (!snapshotRuta) return null;
    try {
      const abs = resolveRecordingPath(snapshotRuta);
      if (fs.existsSync(abs)) {
        return fs.readFileSync(abs);
      }
    } catch {}
    return null;
  }

  private isInCooldown(key: string, cooldownSec: number, nowMs = Date.now()): boolean {
    const last = this.cooldownMap.get(key) || 0;
    return nowMs - last < Math.max(10, cooldownSec) * 1000;
  }

  private markCooldown(key: string, nowMs = Date.now()) {
    this.cooldownMap.set(key, nowMs);
  }

  private async dispatchDetectionPhoto(
    recipient: {
      key: string;
      chatId: string;
      dibujarBbox: boolean;
      cooldownSeg: number;
    },
    params: IncomingTelegramAiDetection,
    enriched?: GeminiEnrichedEvent,
  ) {
    const now = Date.now();
    const isHighRisk = enriched?.riesgo === 'alto' || enriched?.riesgo === 'critico';
    if (!isHighRisk && this.isInCooldown(recipient.key, recipient.cooldownSeg, now)) {
      return;
    }

    const rawBuf = this.readSnapshotFromDisk(params.snapshotRuta);
    const labelEs = translateDetectionLabel(params.label);
    const pct = Math.round((Number(params.confidence) || 0) * 100);
    const countTxt = params.count > 1 ? ` ×${params.count}` : '';
    const hora = new Date(params.detectedAt || Date.now()).toLocaleTimeString('es-PE', {
      hour: '2-digit',
      minute: '2-digit',
      second: '2-digit',
    });

    const riskBadgeMap: Record<string, string> = {
      bajo: '🟢 Riesgo BAJO',
      medio: '🟡 Riesgo MEDIO',
      alto: '🟠 Riesgo ALTO',
      critico: '🔴 Riesgo CRÍTICO',
    };

    const captionLines: string[] = [];
    if (enriched) {
      captionLines.push(`${riskBadgeMap[enriched.riesgo] || '🚨 Detección IA'} · <b>${escapeTelegramHtml(params.cameraName)}</b>`);
      captionLines.push(`🔎 <b>${escapeTelegramHtml(labelEs)}${countTxt}</b> (${pct}%) · 🕒 ${hora}`);
      if (enriched.resumen) {
        captionLines.push(`🤖 ${escapeTelegramHtml(enriched.resumen)}`);
      }
    } else {
      captionLines.push(`🚨 <b>${escapeTelegramHtml(labelEs)}${countTxt}</b> detectado (${pct}%)`);
      captionLines.push(`📹 Cámara: <b>${escapeTelegramHtml(params.cameraName)}</b> · 🕒 ${hora}`);
    }

    const caption = captionLines.join('\n');
    const replyMarkup = this.buildAlertReplyMarkup(params.cameraId);

    if (rawBuf) {
      const processedBuf = await drawBoundingBoxesOnJpeg(rawBuf, params.bboxes || [], {
        category: params.category,
        label: params.label,
        confidence: params.confidence,
        drawBoxes: recipient.dibujarBbox,
        maxWidth: 1280,
      });
      const ok = await this.sendPhoto(recipient.chatId, processedBuf, caption, { replyMarkup });
      if (ok) this.markCooldown(recipient.key, now);
    } else {
      const ok = await this.sendMessage(recipient.chatId, caption, { replyMarkup });
      if (ok) this.markCooldown(recipient.key, now);
    }
  }

  async handleIncomingAiDetection(params: IncomingTelegramAiDetection) {
    if (!this.isConfigured()) return;

    try {
      const now = Date.now();
      const immediateRecipients: Array<{
        key: string;
        userId: number;
        chatId: string;
        dibujarBbox: boolean;
        cooldownSeg: number;
        confianzaMin: number;
      }> = [];
      const waitGeminiRecipients: typeof immediateRecipients = [];

      // 1. Buscar suscripción del dueño de la cámara
      const ownerSusc = await this.suscRepo.findOne({ where: { user_id: params.userId } });
      if (ownerSusc && ownerSusc.chat_id && Number(ownerSusc.habilitado) === 1) {
        const cats = this.parseCategories(ownerSusc.categorias);
        const minConf = Number(ownerSusc.confianza_min ?? 0.6);
        const cooldownSeg = Math.max(10, Number(ownerSusc.cooldown_seg || 45));
        const muted = isCameraMutedForSubscription(ownerSusc, params.cameraId, now);

        if (cats.has(params.category) && !muted) {
          const item = {
            key: `u${ownerSusc.user_id}:c${params.cameraId}:${params.category}`,
            userId: ownerSusc.user_id,
            chatId: ownerSusc.chat_id,
            dibujarBbox: Number(ownerSusc.dibujar_bbox) === 1,
            cooldownSeg,
            confianzaMin: minConf,
          };

          if (Number(ownerSusc.esperar_gemini) === 1 && params.geminiEnabled && params.snapshotRuta) {
            waitGeminiRecipients.push(item);
          } else if (params.confidence >= minConf) {
            immediateRecipients.push(item);
          }
        }
      } else {
        // 2. Fallback global .env si el dueño aún no ha vinculado su cuenta
        const defChat = this.getDefaultChatId();
        if (defChat) {
          const envCats = this.parseCategories(process.env.TELEGRAM_ALERT_CATEGORIES || 'persona');
          const envMinConf = Math.max(0.25, Math.min(0.95, Number(process.env.TELEGRAM_ALERT_MIN_CONFIDENCE || 0.6)));
          const envCooldown = Math.max(10, Number(process.env.TELEGRAM_ALERT_COOLDOWN_SEC || 45));
          const envWaitGemini = (process.env.TELEGRAM_ALERT_WAIT_GEMINI ?? 'true').toLowerCase() !== 'false';
          const envDrawBbox = (process.env.TELEGRAM_DRAW_BBOX ?? 'true').toLowerCase() !== 'false';

          if (envCats.has(params.category)) {
            const item = {
              key: `env:c${params.cameraId}:${params.category}`,
              userId: params.userId,
              chatId: defChat,
              dibujarBbox: envDrawBbox,
              cooldownSeg: envCooldown,
              confianzaMin: envMinConf,
            };
            if (envWaitGemini && params.geminiEnabled && params.snapshotRuta) {
              waitGeminiRecipients.push(item);
            } else if (params.confidence >= envMinConf) {
              immediateRecipients.push(item);
            }
          }
        }
      }

      for (const r of immediateRecipients) {
        await this.dispatchDetectionPhoto(r, params);
      }

      if (waitGeminiRecipients.length > 0 && params.deteccionId) {
        const prev = this.pendingGeminiAlerts.get(params.deteccionId);
        if (prev) clearTimeout(prev.timer);

        const timer = setTimeout(() => {
          const pending = this.pendingGeminiAlerts.get(params.deteccionId);
          if (!pending) return;
          this.pendingGeminiAlerts.delete(params.deteccionId);

          // Timeout sin veredicto de Gemini: enviar fallback solo para personas o confianza suficiente
          for (const r of pending.recipients) {
            if (pending.params.category === 'persona' || pending.params.confidence >= r.confianzaMin) {
              void this.dispatchDetectionPhoto(r, pending.params);
            }
          }
        }, this.GEMINI_WAIT_MS);

        this.pendingGeminiAlerts.set(params.deteccionId, {
          timer,
          params,
          recipients: waitGeminiRecipients,
        });
      }
    } catch (err) {
      this.logger.warn(`Error despachando alerta IA a Telegram: ${(err as Error).message}`);
    }
  }

  async handleGeminiEnriched(enriched: GeminiEnrichedEvent) {
    const pending = this.pendingGeminiAlerts.get(Number(enriched.deteccionId));
    if (!pending) return;

    clearTimeout(pending.timer);
    this.pendingGeminiAlerts.delete(Number(enriched.deteccionId));

    // Filtro inteligente anti-falsas alarmas
    if (enriched.falsaAlarma) {
      this.logger.debug(
        `Alerta Telegram suprimida por filtro Gemini (falsa alarma, det #${enriched.deteccionId}, cam ${enriched.cameraId}).`,
      );
      return;
    }

    for (const r of pending.recipients) {
      // Permitir pasar riesgo alto/crítico aunque la confianza YOLO estuviera ligeramente por debajo
      const isHighRisk = enriched.riesgo === 'alto' || enriched.riesgo === 'critico';
      if (isHighRisk || pending.params.confidence >= r.confianzaMin) {
        await this.dispatchDetectionPhoto(r, pending.params, enriched);
      }
    }
  }

  async handleOnvifMotion(params: {
    userId: number;
    cameraId: string;
    cameraName: string;
    timestamp?: string;
  }) {
    if (!this.isConfigured()) return;
    try {
      const ownerSusc = await this.suscRepo.findOne({ where: { user_id: params.userId } });
      if (
        !ownerSusc ||
        !ownerSusc.chat_id ||
        Number(ownerSusc.habilitado) !== 1 ||
        Number(ownerSusc.alertar_movimiento_onvif) !== 1
      ) {
        return;
      }

      const now = Date.now();
      if (isCameraMutedForSubscription(ownerSusc, params.cameraId, now)) return;

      const key = `u${ownerSusc.user_id}:c${params.cameraId}:motion`;
      const cooldownSeg = Math.max(15, Number(ownerSusc.cooldown_seg || 45));
      if (this.isInCooldown(key, cooldownSeg, now)) return;

      const hora = new Date(params.timestamp || now).toLocaleTimeString('es-PE', {
        hour: '2-digit',
        minute: '2-digit',
        second: '2-digit',
      });
      const caption = `🏃 <b>Movimiento ONVIF</b>\n📹 Cámara: <b>${escapeTelegramHtml(params.cameraName)}</b> · 🕒 ${hora}`;
      const replyMarkup = this.buildAlertReplyMarkup(params.cameraId);

      const snap = this.snapshotResolver
        ? await this.snapshotResolver(params.cameraId, true).catch(() => null)
        : null;

      let sent = false;
      if (snap?.buffer) {
        sent = await this.sendPhoto(ownerSusc.chat_id, snap.buffer, caption, { replyMarkup });
      } else {
        sent = await this.sendMessage(ownerSusc.chat_id, caption, { replyMarkup });
      }
      if (sent) this.markCooldown(key, now);
    } catch (err) {
      this.logger.warn(`Error enviando movimiento ONVIF a Telegram: ${(err as Error).message}`);
    }
  }

  // ==================== VINCULACIÓN MULTIUSUARIO Y PREFERENCIAS WEB ====================

  async getOrCreateSubscription(userId: number): Promise<TelegramSuscripcion> {
    let susc = await this.suscRepo.findOne({ where: { user_id: userId } });
    if (!susc) {
      susc = this.suscRepo.create({
        user_id: userId,
        habilitado: 1,
        categorias: 'persona',
        alertar_movimiento_onvif: 0,
        esperar_gemini: 1,
        dibujar_bbox: 1,
        confianza_min: 0.6,
        cooldown_seg: 45,
      });
      susc = await this.suscRepo.save(susc);
    }
    return susc;
  }

  private maskChatId(chatId?: string | null): string | null {
    if (!chatId) return null;
    const s = String(chatId);
    if (s.length <= 4) return '••••';
    return '••••' + s.slice(-4);
  }

  async getMyConfig(userId: number, rol: string) {
    const [susc, botUsername, cameras] = await Promise.all([
      this.getOrCreateSubscription(userId),
      this.getBotUsername(),
      this.transmisionesRepo.find({
        where:
          rol === 'ADMIN'
            ? { tipo_origen: 'RTSP', eliminada: 0 }
            : { tipo_origen: 'RTSP', eliminada: 0, user_id: userId },
        order: { nombre: 'ASC' },
      }),
    ]);

    const hasValidCode =
      susc.link_code &&
      susc.link_code_expires_at &&
      new Date(susc.link_code_expires_at).getTime() > Date.now();

    const mutedMap = parseMutedCamerasMap(susc.camaras_silenciadas_json);
    const categories = Array.from(this.parseCategories(susc.categorias));

    return {
      botConfigured: this.isConfigured(),
      botUsername,
      linked: Boolean(susc.chat_id),
      chatIdMasked: this.maskChatId(susc.chat_id),
      telegramUsername: susc.telegram_username,
      telegramFirstName: susc.telegram_first_name,
      vinculadoEn: susc.vinculado_en,
      habilitado: Number(susc.habilitado) === 1,
      categorias: categories,
      alertarMovimientoOnvif: Number(susc.alertar_movimiento_onvif) === 1,
      esperarGemini: Number(susc.esperar_gemini) === 1,
      dibujarBbox: Number(susc.dibujar_bbox) === 1,
      confianzaMin: Number(susc.confianza_min ?? 0.6),
      cooldownSeg: Number(susc.cooldown_seg || 45),
      silenciadoHasta: susc.silenciado_hasta,
      camarasSilenciadas: mutedMap,
      linkCode: hasValidCode ? susc.link_code : null,
      linkCodeExpiresAt: hasValidCode ? susc.link_code_expires_at : null,
      cameras: cameras.map((c) => ({
        id: c.id,
        nombre: c.nombre,
        muted: isCameraMutedForSubscription({ camaras_silenciadas_json: susc.camaras_silenciadas_json }, String(c.id)),
      })),
    };
  }

  async generateLinkCode(userId: number) {
    const susc = await this.getOrCreateSubscription(userId);
    const code = String(crypto.randomInt(100000, 999999));
    const expiresAt = new Date(Date.now() + 5 * 60 * 1000);
    susc.link_code = code;
    susc.link_code_expires_at = expiresAt;
    await this.suscRepo.save(susc);
    const botUsername = await this.getBotUsername();
    return {
      code,
      command: `/vincular ${code}`,
      expiresAt,
      botUsername,
    };
  }

  async linkChatByCode(
    rawCode: string,
    chatId: string,
    username?: string | null,
    firstName?: string | null,
  ): Promise<{ success: boolean; message: string; user?: Usuario }> {
    const code = String(rawCode || '').trim();
    if (!/^\d{6}$/.test(code)) {
      return { success: false, message: 'Formato inválido. Usa <code>/vincular 123456</code> con el código de 6 dígitos.' };
    }

    const susc = await this.suscRepo.findOne({
      where: { link_code: code },
      relations: { usuario: true },
    });
    if (!susc || !susc.link_code_expires_at || new Date(susc.link_code_expires_at).getTime() <= Date.now()) {
      return {
        success: false,
        message: 'Código inválido o expirado. Genera uno nuevo desde el panel web (icono Telegram).',
      };
    }

    // Desvincular este chat_id si estaba asociado previamente a otro usuario
    const conflict = await this.suscRepo.findOne({ where: { chat_id: String(chatId) } });
    if (conflict && conflict.id !== susc.id) {
      conflict.chat_id = null;
      conflict.telegram_username = null;
      conflict.telegram_first_name = null;
      conflict.vinculado_en = null;
      await this.suscRepo.save(conflict);
    }

    susc.chat_id = String(chatId);
    susc.telegram_username = username || null;
    susc.telegram_first_name = firstName || null;
    susc.vinculado_en = new Date();
    susc.link_code = null;
    susc.link_code_expires_at = null;
    susc.habilitado = 1;
    await this.suscRepo.save(susc);

    await this.logsService
      .info('TELEGRAM', `Usuario "${susc.usuario?.username || susc.user_id}" vinculó chat Telegram (${this.maskChatId(chatId)})`)
      .catch(() => {});

    return {
      success: true,
      message: `Cuenta <b>${escapeTelegramHtml(susc.usuario?.username || `#${susc.user_id}`)}</b> vinculada correctamente.`,
      user: susc.usuario,
    };
  }

  async updateMyConfig(
    userId: number,
    dto: {
      habilitado?: boolean;
      categorias?: string[] | string;
      alertarMovimientoOnvif?: boolean;
      esperarGemini?: boolean;
      dibujarBbox?: boolean;
      confianzaMin?: number;
      cooldownSeg?: number;
      camarasSilenciadas?: Record<string, boolean | string>;
      limpiarSilencioGlobal?: boolean;
    },
  ) {
    const susc = await this.getOrCreateSubscription(userId);

    if (typeof dto.habilitado === 'boolean') {
      susc.habilitado = dto.habilitado ? 1 : 0;
    }
    if (dto.categorias !== undefined) {
      const arr = Array.isArray(dto.categorias) ? dto.categorias : String(dto.categorias).split(',');
      const valid = Array.from(new Set(arr.map((c) => String(c).trim().toLowerCase()).filter((c) => VALID_ALERT_CATS.has(c))));
      susc.categorias = valid.length > 0 ? valid.join(',') : 'persona';
    }
    if (typeof dto.alertarMovimientoOnvif === 'boolean') {
      susc.alertar_movimiento_onvif = dto.alertarMovimientoOnvif ? 1 : 0;
    }
    if (typeof dto.esperarGemini === 'boolean') {
      susc.esperar_gemini = dto.esperarGemini ? 1 : 0;
    }
    if (typeof dto.dibujarBbox === 'boolean') {
      susc.dibujar_bbox = dto.dibujarBbox ? 1 : 0;
    }
    if (dto.confianzaMin !== undefined) {
      const val = Number(dto.confianzaMin);
      if (Number.isFinite(val)) {
        susc.confianza_min = Number(Math.max(0.25, Math.min(0.95, val)).toFixed(2));
      }
    }
    if (dto.cooldownSeg !== undefined) {
      const val = Math.round(Number(dto.cooldownSeg));
      if (Number.isFinite(val)) {
        susc.cooldown_seg = Math.max(10, Math.min(600, val));
      }
    }
    if (dto.camarasSilenciadas && typeof dto.camarasSilenciadas === 'object') {
      const clean: Record<string, true | string> = {};
      for (const [camId, val] of Object.entries(dto.camarasSilenciadas)) {
        if (val === true) clean[String(camId)] = true;
        else if (typeof val === 'string' && !Number.isNaN(Date.parse(val))) clean[String(camId)] = val;
      }
      susc.camaras_silenciadas_json = Object.keys(clean).length > 0 ? JSON.stringify(clean) : null;
    }
    if (dto.limpiarSilencioGlobal) {
      susc.silenciado_hasta = null;
    }

    await this.suscRepo.save(susc);
    const user = await this.usuariosRepo.findOne({ where: { id: userId } });
    return this.getMyConfig(userId, user?.rol || 'USER');
  }

  async unlinkUser(userId: number) {
    const susc = await this.getOrCreateSubscription(userId);
    susc.chat_id = null;
    susc.telegram_username = null;
    susc.telegram_first_name = null;
    susc.vinculado_en = null;
    susc.link_code = null;
    susc.link_code_expires_at = null;
    await this.suscRepo.save(susc);
    return { success: true };
  }

  async sendTestToUser(userId: number) {
    const susc = await this.suscRepo.findOne({ where: { user_id: userId } });
    if (!susc?.chat_id) {
      throw new BadRequestException('Tu cuenta aún no está vinculada a ningún chat de Telegram.');
    }
    const ok = await this.sendMessage(
      susc.chat_id,
      `✅ <b>Prueba de alerta exitosa</b>\nTu cuenta está vinculada correctamente y lista para recibir alertas IA.\n🕒 ${new Date().toLocaleString('es-PE')}`,
    );
    return { success: ok, sent: ok };
  }

  async muteCameraTemporary(userId: number, cameraId: string, minutes: number | 'off') {
    const susc = await this.getOrCreateSubscription(userId);
    const map = parseMutedCamerasMap(susc.camaras_silenciadas_json);
    if (minutes === 'off') {
      delete map[String(cameraId)];
    } else {
      map[String(cameraId)] = new Date(Date.now() + minutes * 60 * 1000).toISOString();
    }
    susc.camaras_silenciadas_json = Object.keys(map).length > 0 ? JSON.stringify(map) : null;
    await this.suscRepo.save(susc);
  }

  async setGlobalMute(userId: number, minutes: number | 'off') {
    const susc = await this.getOrCreateSubscription(userId);
    susc.silenciado_hasta = minutes === 'off' ? null : new Date(Date.now() + minutes * 60 * 1000);
    await this.suscRepo.save(susc);
  }

  async resolveUserByChatId(chatId: string): Promise<ResolvedTelegramUser | null> {
    const cleanId = String(chatId);
    const linked = await this.suscRepo.findOne({
      where: { chat_id: cleanId },
      relations: { usuario: true },
    });
    if (linked?.usuario && Number(linked.usuario.activo) === 1) {
      return {
        userId: linked.usuario.id,
        rol: linked.usuario.rol,
        username: linked.usuario.username,
        isLinkedDbUser: true,
        subscription: linked,
      };
    }

    // Respaldo global .env (TELEGRAM_CHAT_ID / TELEGRAM_ALLOWED_CHAT_IDS) -> ADMIN
    if (this.getAllowedEnvChatIds().has(cleanId)) {
      const admin = await this.usuariosRepo.findOne({ where: { rol: 'ADMIN', activo: 1 } });
      if (admin) {
        return {
          userId: admin.id,
          rol: 'ADMIN',
          username: admin.username,
          isLinkedDbUser: false,
        };
      }
    }

    return null;
  }

  onModuleDestroy() {
    for (const pending of this.pendingGeminiAlerts.values()) {
      clearTimeout(pending.timer);
    }
    this.pendingGeminiAlerts.clear();
  }
}
