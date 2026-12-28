import { Injectable, Logger, OnModuleDestroy, OnModuleInit } from '@nestjs/common';
import { InjectRepository } from '@nestjs/typeorm';
import { Repository } from 'typeorm';
import * as crypto from 'crypto';
import { TelegramService, ResolvedTelegramUser } from './telegram.service';
import { SignalingGateway } from '../signaling/signaling.gateway';
import { TransmisionesService } from '../transmisiones/transmisiones.service';
import { RecordingService } from '../recording/recording.service';
import { DvrAuditService } from '../recording/dvr-audit.service';
import { GeminiService } from '../gemini/gemini.service';
import { MetricasService } from '../metricas/metricas.service';
import { LogsService } from '../logs/logs.service';
import { DeteccionIa } from '../detecciones/entities/deteccion-ia.entity';
import { Transmision } from '../transmisiones/entities/transmision.entity';
import {
  escapeTelegramHtml,
  markdownToTelegramHtml,
  parseMuteDurationMinutes,
  parseTelegramCommand,
  translateDetectionLabel,
} from './telegram-bbox.util';

interface CachedSnapshot {
  buffer: Buffer;
  cameraId: string;
  cameraName: string;
  userId: number;
  expiresAt: number;
}

@Injectable()
export class TelegramBotService implements OnModuleInit, OnModuleDestroy {
  private readonly logger = new Logger(TelegramBotService.name);
  private pollingActive = false;
  private pollAbort: AbortController | null = null;
  private pollOffset = 0;

  // Rate limit de capturas por cámara (máx 1 / 3s) y caché temporal para botón "Analizar con Gemini"
  private lastSnapAtByCam = new Map<string, number>();
  private recentSnaps = new Map<string, CachedSnapshot>();
  private linkAttemptsByChat = new Map<string, number[]>();

  private readonly SNAP_COOLDOWN_MS = 3000;
  private readonly SNAP_CACHE_TTL_MS = 10 * 60 * 1000;

  constructor(
    private readonly telegramService: TelegramService,
    private readonly signalingGateway: SignalingGateway,
    private readonly transmisionesService: TransmisionesService,
    private readonly recordingService: RecordingService,
    private readonly dvrAuditService: DvrAuditService,
    private readonly geminiService: GeminiService,
    private readonly metricasService: MetricasService,
    private readonly logsService: LogsService,
    @InjectRepository(DeteccionIa)
    private readonly deteccionesRepo: Repository<DeteccionIa>,
  ) {}

  onModuleInit() {
    // Registrar resolvedor de snapshot para alertas de movimiento ONVIF sin dependencia circular
    this.telegramService.setSnapshotResolver(async (cameraId, preferCache = true) => {
      try {
        const cam = await this.transmisionesService.findById(Number(cameraId));
        return await this.captureCameraSnapshot(cam, preferCache);
      } catch {
        return null;
      }
    });

    const enabled = (process.env.TELEGRAM_BOT_ENABLED ?? 'true').toLowerCase().trim() !== 'false';
    const mode = (process.env.TELEGRAM_MODE || 'polling').toLowerCase().trim();
    if (!this.telegramService.isConfigured() || !enabled || mode !== 'polling') {
      return;
    }

    this.pollingActive = true;
    void this.registerBotCommands();
    void this.startPollingLoop();
  }

  onModuleDestroy() {
    this.pollingActive = false;
    if (this.pollAbort) {
      this.pollAbort.abort();
      this.pollAbort = null;
    }
  }

  private async registerBotCommands() {
    await this.telegramService.callApi('setMyCommands', {
      commands: [
        { command: 'captura', description: 'Tomar captura en vivo de una cámara' },
        { command: 'camaras', description: 'Listar cámaras y su estado' },
        { command: 'estado', description: 'Estado de gateways, disco y DVR' },
        { command: 'ultimos', description: 'Últimas detecciones IA' },
        { command: 'resumen', description: 'Resumen ejecutivo IA del día' },
        { command: 'prediccion', description: 'Pronóstico de picos para mañana' },
        { command: 'ptz', description: 'Controlar cámara PTZ y presets' },
        { command: 'clip', description: 'Grabar y enviar clip corto MP4' },
        { command: 'preguntar', description: 'Preguntar al asistente IA' },
        { command: 'silenciar', description: 'Silenciar alertas (15m / 1h / off)' },
        { command: 'vincular', description: 'Vincular cuenta web con código' },
        { command: 'ayuda', description: 'Ver ayuda y menú' },
      ],
    });
  }

  private async startPollingLoop() {
    this.logger.log('Iniciando receptor Telegram Long Polling...');
    try {
      // Drenar updates acumulados mientras el backend estuvo apagado
      const backlog = await this.telegramService.callApi<any[]>(
        'getUpdates',
        { offset: -1, limit: 1, timeout: 0 },
        8000,
      );
      if (Array.isArray(backlog) && backlog.length > 0) {
        this.pollOffset = Number(backlog[backlog.length - 1].update_id) + 1;
      }
    } catch {}

    while (this.pollingActive) {
      const controller = new AbortController();
      this.pollAbort = controller;
      try {
        const updates = await this.telegramService.callApi<any[]>(
          'getUpdates',
          {
            offset: this.pollOffset,
            timeout: 25,
            allowed_updates: ['message', 'callback_query'],
          },
          35000,
          controller.signal,
        );

        if (!this.pollingActive) break;
        if (Array.isArray(updates) && updates.length > 0) {
          for (const upd of updates) {
            this.pollOffset = Math.max(this.pollOffset, Number(upd.update_id) + 1);
            void this.processUpdate(upd).catch((err) => {
              this.logger.warn(`Error procesando update Telegram: ${(err as Error).message}`);
            });
          }
        }
      } catch {
        if (!this.pollingActive) break;
        await new Promise((r) => setTimeout(r, 3000));
      } finally {
        if (this.pollAbort === controller) {
          this.pollAbort = null;
        }
      }
    }
  }

  private async processUpdate(upd: any) {
    if (upd.callback_query) {
      await this.handleCallbackQuery(upd.callback_query);
      return;
    }
    if (upd.message?.text) {
      await this.handleTextMessage(upd.message);
    }
  }

  private getMainMenuMarkup() {
    return {
      inline_keyboard: [
        [
          { text: '📸 Captura', callback_data: 'menu:captura' },
          { text: '📹 Cámaras', callback_data: 'menu:camaras' },
          { text: '📊 Estado', callback_data: 'menu:estado' },
        ],
        [
          { text: '🕒 Últimos', callback_data: 'menu:ultimos' },
          { text: '📈 Predicción', callback_data: 'menu:prediccion' },
          { text: '📝 Resumen IA', callback_data: 'menu:resumen' },
        ],
      ],
    };
  }

  private async getAuthorizedCameras(user: ResolvedTelegramUser): Promise<Transmision[]> {
    const list = await this.transmisionesService.getList(user.userId, user.rol);
    return list.filter((t) => t.tipo_origen === 'RTSP' && Number(t.eliminada) === 0);
  }

  private matchCameraByQuery(cams: Transmision[], query: string): Transmision | null {
    const clean = query.trim().toLowerCase();
    if (!clean) return null;
    const byId = cams.find((c) => String(c.id) === clean);
    if (byId) return byId;
    const exact = cams.find((c) => c.nombre.toLowerCase() === clean);
    if (exact) return exact;
    return cams.find((c) => c.nombre.toLowerCase().includes(clean)) || null;
  }

  private saveSnapCache(buf: Buffer, cam: Transmision, userId: number): string {
    const now = Date.now();
    if (this.recentSnaps.size > 50) {
      for (const [k, v] of this.recentSnaps.entries()) {
        if (v.expiresAt <= now) this.recentSnaps.delete(k);
      }
      if (this.recentSnaps.size > 50) {
        const firstKey = this.recentSnaps.keys().next().value;
        if (firstKey) this.recentSnaps.delete(firstKey);
      }
    }
    const token = crypto.randomBytes(5).toString('hex');
    this.recentSnaps.set(token, {
      buffer: buf,
      cameraId: String(cam.id),
      cameraName: cam.nombre,
      userId,
      expiresAt: now + this.SNAP_CACHE_TTL_MS,
    });
    return token;
  }

  // ==================== CASCADA UNIVERSAL /captura (4 NIVELES) Y /clip ====================

  async captureCameraSnapshot(
    cam: Transmision,
    preferCache = true,
  ): Promise<{ buffer: Buffer; source: string } | null> {
    const camIdStr = String(cam.id);
    const gwId = cam.gateway?.identificador;
    const connectedGws = this.signalingGateway.getConnectedGatewayIds();
    const gwConnected = Boolean(gwId && connectedGws.has(gwId));

    // Nivel 1: Frame reciente en caché IA del Gateway (<2.5s)
    if (preferCache && gwConnected && Number(cam.ia_habilitada) === 1 && gwId) {
      try {
        const res = await this.signalingGateway.emitToGatewayWithAck<{
          success: boolean;
          data?: { base64?: string };
        }>(
          gwId,
          'gateway-capture-snapshot',
          { cameraId: camIdStr, preferCache: true, cacheOnly: true },
          2500,
        );
        if (res?.success && res.data?.base64) {
          return { buffer: Buffer.from(res.data.base64, 'base64'), source: 'Cache IA' };
        }
      } catch {}
    }

    // Nivel 2: Snapshot HTTP ONVIF
    if (gwConnected && Number(cam.onvif_habilitado) === 1 && gwId && cam.onvif_host) {
      try {
        const ctx = await this.transmisionesService.getAuthorizedOnvifContext(cam.id, 0, 'ADMIN');
        const res = await this.signalingGateway.emitToGatewayWithAck<{
          success: boolean;
          data?: { base64?: string };
        }>(ctx.gatewayIdentificador, 'onvif-snapshot', { config: ctx.config }, 8000);
        if (res?.success && res.data?.base64) {
          return { buffer: Buffer.from(res.data.base64, 'base64'), source: 'ONVIF' };
        }
      } catch {}
    }

    // Nivel 3: FFmpeg 1-frame en Gateway (compatible con MediaMTX vía resolveRtspInputUrl)
    if (gwConnected && cam.url_rtsp && gwId) {
      try {
        const res = await this.signalingGateway.emitToGatewayWithAck<{
          success: boolean;
          data?: { base64?: string };
        }>(
          gwId,
          'gateway-capture-snapshot',
          { cameraId: camIdStr, rtspUrl: cam.url_rtsp, preferCache: false },
          10000,
        );
        if (res?.success && res.data?.base64) {
          return { buffer: Buffer.from(res.data.base64, 'base64'), source: 'RTSP' };
        }
      } catch {}
    }

    // Nivel 4: Fallback Cloud DVR (último frame del segmento MP4 activo)
    const dvrBuf = await this.recordingService.extractLatestDvrFrame(camIdStr, 6000);
    if (dvrBuf) {
      return { buffer: dvrBuf, source: 'DVR Cloud' };
    }

    return null;
  }

  private async captureCameraClip(
    cam: Transmision,
    durationSec = 8,
  ): Promise<{ buffer: Buffer; source: string } | null> {
    const camIdStr = String(cam.id);
    const gwId = cam.gateway?.identificador;
    const connectedGws = this.signalingGateway.getConnectedGatewayIds();
    const gwConnected = Boolean(gwId && connectedGws.has(gwId));

    if (gwConnected && cam.url_rtsp && gwId) {
      try {
        const res = await this.signalingGateway.emitToGatewayWithAck<{
          success: boolean;
          data?: { base64?: string };
        }>(
          gwId,
          'gateway-capture-clip',
          { cameraId: camIdStr, rtspUrl: cam.url_rtsp, durationSec },
          26000,
        );
        if (res?.success && res.data?.base64) {
          return { buffer: Buffer.from(res.data.base64, 'base64'), source: 'RTSP Live' };
        }
      } catch {}
    }

    const dvrBuf = await this.recordingService.extractLatestDvrClip(camIdStr, durationSec, 15000);
    if (dvrBuf) {
      return { buffer: dvrBuf, source: 'DVR Cloud' };
    }
    return null;
  }

  // ==================== HANDLERS DE MENSAJES Y CALLBACKS ====================

  private async handleTextMessage(msg: any) {
    const chatId = String(msg.chat?.id || '');
    if (!chatId) return;

    const parsed = parseTelegramCommand(msg.text);
    if (!parsed) return;

    // /vincular permitido antes de autorización con rate limit estricto
    if (parsed.command === '/vincular') {
      const now = Date.now();
      const recent = (this.linkAttemptsByChat.get(chatId) || []).filter((t) => now - t < 5 * 60 * 1000);
      if (recent.length >= 8) {
        await this.telegramService.sendMessage(chatId, '⏳ Demasiados intentos. Espera unos minutos antes de reintentar.');
        return;
      }
      recent.push(now);
      this.linkAttemptsByChat.set(chatId, recent);

      const res = await this.telegramService.linkChatByCode(
        parsed.args,
        chatId,
        msg.from?.username || null,
        msg.from?.first_name || null,
      );
      await this.telegramService.sendMessage(
        chatId,
        res.success ? `✅ ${res.message}\n\nUsa el menú rápido o /ayuda:` : `❌ ${res.message}`,
        res.success ? { replyMarkup: this.getMainMenuMarkup() } : undefined,
      );
      return;
    }

    const user = await this.telegramService.resolveUserByChatId(chatId);
    if (!user) {
      await this.logsService
        .warning('TELEGRAM', `Comando no autorizado (${parsed.command}) desde chat_id=${chatId}`)
        .catch(() => {});
      await this.telegramService.sendMessage(
        chatId,
        '🔒 Este chat no está vinculado a ninguna cuenta.\nAbre la web, pulsa el icono de <b>Telegram</b>, genera tu código y envía:\n<code>/vincular 123456</code>',
      );
      return;
    }

    switch (parsed.command) {
      case '/start':
      case '/ayuda':
      case '/help':
        await this.cmdHelp(chatId, user);
        break;
      case '/captura':
      case '/foto':
      case '/snap':
        await this.cmdCaptura(chatId, user, parsed.args);
        break;
      case '/camaras':
        await this.cmdCamaras(chatId, user);
        break;
      case '/estado':
        await this.cmdEstado(chatId, user);
        break;
      case '/silenciar':
        await this.cmdSilenciar(chatId, user, parsed.args);
        break;
      case '/ultimos':
        await this.cmdUltimos(chatId, user, parsed.args);
        break;
      case '/resumen':
        await this.cmdResumen(chatId, user, parsed.args);
        break;
      case '/prediccion':
        await this.cmdPrediccion(chatId, user);
        break;
      case '/ptz':
        await this.cmdPtz(chatId, user, parsed.args);
        break;
      case '/clip':
        await this.cmdClip(chatId, user, parsed.args);
        break;
      case '/preguntar':
        await this.cmdPreguntar(chatId, user, parsed.args);
        break;
      default:
        await this.telegramService.sendMessage(
          chatId,
          `Comando no reconocido: <code>${escapeTelegramHtml(parsed.command)}</code>. Usa /ayuda para ver los disponibles.`,
        );
    }
  }

  private async handleCallbackQuery(cb: any) {
    const cbId = String(cb.id || '');
    const chatId = String(cb.message?.chat?.id || cb.from?.id || '');
    const data = String(cb.data || '');
    if (!chatId || !data) return;

    const user = await this.telegramService.resolveUserByChatId(chatId);
    if (!user) {
      await this.telegramService.answerCallbackQuery(cbId, 'Chat no autorizado. Usa /vincular.', true);
      return;
    }

    if (data.startsWith('menu:')) {
      await this.telegramService.answerCallbackQuery(cbId);
      const action = data.slice(5);
      if (action === 'captura') await this.cmdCaptura(chatId, user, '');
      else if (action === 'camaras') await this.cmdCamaras(chatId, user);
      else if (action === 'estado') await this.cmdEstado(chatId, user);
      else if (action === 'ultimos') await this.cmdUltimos(chatId, user, '');
      else if (action === 'prediccion') await this.cmdPrediccion(chatId, user);
      else if (action === 'resumen') await this.cmdResumen(chatId, user, '');
      return;
    }

    if (data === 'snap_all') {
      await this.telegramService.answerCallbackQuery(cbId, 'Capturando todas las cámaras...');
      await this.cmdCaptura(chatId, user, 'todas');
      return;
    }

    if (data.startsWith('snap:')) {
      const camId = data.slice(5);
      await this.telegramService.answerCallbackQuery(cbId, 'Tomando captura...');
      await this.cmdCaptura(chatId, user, camId, false);
      return;
    }

    if (data.startsWith('clip:')) {
      const camId = data.slice(5);
      await this.telegramService.answerCallbackQuery(cbId, 'Grabando clip de 8s...');
      await this.cmdClip(chatId, user, camId);
      return;
    }

    if (data.startsWith('mute:')) {
      const [, camId, minStr] = data.split(':');
      const mins = parseInt(minStr || '15', 10) || 15;
      await this.telegramService.muteCameraTemporary(user.userId, camId, mins);
      await this.telegramService.answerCallbackQuery(cbId, `Cámara silenciada por ${mins} min`);
      await this.telegramService.sendMessage(
        chatId,
        `🔇 Alertas pausadas por <b>${mins} minutos</b> para la cámara #${escapeTelegramHtml(camId)}.\nUsa <code>/silenciar off ${escapeTelegramHtml(camId)}</code> para reactivar.`,
      );
      return;
    }

    if (data.startsWith('ai_snap:')) {
      const token = data.slice(8);
      const cached = this.recentSnaps.get(token);
      if (!cached || cached.expiresAt <= Date.now()) {
        await this.telegramService.answerCallbackQuery(cbId, 'La captura expiró. Toma una nueva foto.', true);
        return;
      }
      if (user.rol !== 'ADMIN' && cached.userId !== user.userId) {
        await this.telegramService.answerCallbackQuery(cbId, 'Sin permiso sobre esta captura.', true);
        return;
      }
      await this.telegramService.answerCallbackQuery(cbId, 'Analizando con Gemini...');
      await this.telegramService.sendChatAction(chatId, 'typing');
      try {
        const res = await this.geminiService.analizarSnapshotEnVivo(cached.buffer, cached.cameraName, user.userId);
        const riskIcon =
          res.riesgo === 'critico' ? '🔴' : res.riesgo === 'alto' ? '🟠' : res.riesgo === 'medio' ? '🟡' : '🟢';
        await this.telegramService.sendMessage(
          chatId,
          `${riskIcon} <b>Análisis Gemini · ${escapeTelegramHtml(cached.cameraName)}</b>\n` +
            `<b>Riesgo:</b> ${res.riesgo.toUpperCase()} · <b>Personas:</b> ${res.personasDetectadas}\n\n` +
            `${escapeTelegramHtml(res.resumen)}` +
            (res.detalle ? `\n<i>${escapeTelegramHtml(res.detalle)}</i>` : '') +
            `\n\n<code>${res.modelo} · S/ ${res.costoPen.toFixed(4)}</code>`,
        );
      } catch (err) {
        await this.telegramService.sendMessage(chatId, `⚠️ Error Gemini: ${escapeTelegramHtml((err as Error).message)}`);
      }
      return;
    }

    if (data.startsWith('ptz_open:')) {
      const camId = data.slice(9);
      await this.telegramService.answerCallbackQuery(cbId);
      await this.cmdPtz(chatId, user, camId);
      return;
    }

    if (data.startsWith('ptz:')) {
      const [, camId, action, extra] = data.split(':');
      await this.handlePtzCallback(cbId, chatId, user, camId, action, extra);
      return;
    }

    await this.telegramService.answerCallbackQuery(cbId);
  }

  // ==================== IMPLEMENTACIÓN DE COMANDOS ====================

  private async cmdHelp(chatId: string, user: ResolvedTelegramUser) {
    const lines = [
      `👋 Hola <b>${escapeTelegramHtml(user.username)}</b> (${user.rol})`,
      `<b>Centro de Control NVR · Comandos disponibles</b>`,
      '',
      `📸 <code>/captura [cámara|todas]</code> — Foto en vivo ahora mismo`,
      `📹 <code>/camaras</code> — Ver cámaras y estado`,
      `📊 <code>/estado</code> — Gateways, disco, Drive y cuota IA`,
      `🕒 <code>/ultimos [N]</code> — Últimas detecciones IA`,
      `📝 <code>/resumen [YYYY-MM-DD]</code> — Resumen ejecutivo Gemini`,
      `📈 <code>/prediccion</code> — Pico de actividad estimado mañana`,
      `🧭 <code>/ptz [cámara]</code> — Controles PTZ + presets + foto`,
      `🎬 <code>/clip [cámara]</code> — Video corto MP4 (8 s)`,
      `💬 <code>/preguntar &lt;texto&gt;</code> — Chat IA de seguridad`,
      `🔇 <code>/silenciar [15m|1h|off] [cámara]</code> — Pausar alertas`,
    ];
    await this.telegramService.sendMessage(chatId, lines.join('\n'), {
      replyMarkup: this.getMainMenuMarkup(),
    });
  }

  private async cmdCamaras(chatId: string, user: ResolvedTelegramUser) {
    const cams = await this.getAuthorizedCameras(user);
    if (cams.length === 0) {
      await this.telegramService.sendMessage(chatId, 'No tienes cámaras RTSP registradas.');
      return;
    }

    const lines = [`📹 <b>Tus cámaras (${cams.length})</b>\n`];
    const buttons: any[][] = [];
    for (const c of cams) {
      const live = this.signalingGateway.getCameraLiveStatus(String(c.id));
      const badge = live.isStreamActive ? '🟢 EN VIVO' : live.isOnline ? '🔵 ONLINE' : '⚪ OFFLINE';
      const flags = [
        Number(c.grabacion_activa) === 1 ? 'DVR' : null,
        Number(c.ia_habilitada) === 1 ? 'IA' : null,
        Number(c.soporta_ptz) === 1 ? 'PTZ' : null,
      ]
        .filter(Boolean)
        .join(' · ');
      lines.push(`• <b>${escapeTelegramHtml(c.nombre)}</b> (#${c.id}) — ${badge}${flags ? ` [${flags}]` : ''}`);
      const row: any[] = [{ text: `📸 ${c.nombre.slice(0, 18)}`, callback_data: `snap:${c.id}` }];
      if (Number(c.soporta_ptz) === 1) {
        row.push({ text: '🧭 PTZ', callback_data: `ptz_open:${c.id}` });
      }
      buttons.push(row);
    }
    if (cams.length > 1) {
      buttons.push([{ text: '📷 Capturar todas', callback_data: 'snap_all' }]);
    }

    await this.telegramService.sendMessage(chatId, lines.join('\n'), {
      replyMarkup: { inline_keyboard: buttons },
    });
  }

  private async cmdEstado(chatId: string, user: ResolvedTelegramUser) {
    await this.telegramService.sendChatAction(chatId, 'typing');
    const [overview, gemini] = await Promise.all([
      this.dvrAuditService.getLiveOverview(user.userId, user.rol).catch(() => null),
      this.geminiService.obtenerUsoMensual().catch(() => null),
    ]);

    const lines = ['📊 <b>Estado del Sistema NVR</b>\n'];
    const gwCount = this.signalingGateway.getConnectedGatewayIds().size;
    lines.push(`🌐 Gateways conectados: <b>${gwCount}</b>`);
    if (overview) {
      lines.push(
        `⏺ Grabando DVR: <b>${overview.summary?.dvrHealthyCount ?? 0}/${overview.summary?.dvrExpectedCount ?? 0}</b> cámaras · SLA hoy <b>${Number(overview.summary?.globalSlaPercent ?? 100).toFixed(1)}%</b>`,
      );
      if (overview.disk) {
        lines.push(`💾 Disco libre: <b>${overview.disk.freeGB} GB</b> (${overview.disk.usedPercent}% usado · ${overview.disk.status})`);
      }
      if (overview.drive) {
        lines.push(`☁️ Pendientes Drive: <b>${overview.drive.pendingCount}</b> (${overview.drive.status})`);
      }
    }
    if (gemini) {
      lines.push(
        `🤖 Gemini mes: <b>S/ ${gemini.monthPen.toFixed(2)} / S/ ${gemini.monthlyBudgetPen.toFixed(0)}</b> (${gemini.monthCalls} llamadas)`,
      );
    }

    await this.telegramService.sendMessage(chatId, lines.join('\n'), {
      replyMarkup: this.getMainMenuMarkup(),
    });
  }

  private async cmdCaptura(chatId: string, user: ResolvedTelegramUser, args: string, preferCache = true) {
    const cams = await this.getAuthorizedCameras(user);
    if (cams.length === 0) {
      await this.telegramService.sendMessage(chatId, 'No tienes cámaras RTSP registradas.');
      return;
    }

    const q = (args || '').trim().toLowerCase();
    if (!q && cams.length > 1) {
      const rows: any[][] = cams.map((c) => [{ text: `📸 ${c.nombre}`, callback_data: `snap:${c.id}` }]);
      rows.push([{ text: '📷 Capturar todas', callback_data: 'snap_all' }]);
      await this.telegramService.sendMessage(chatId, 'Selecciona la cámara para capturar ahora:', {
        replyMarkup: { inline_keyboard: rows },
      });
      return;
    }

    if (q === 'todas' || q === 'all') {
      await this.telegramService.sendChatAction(chatId, 'upload_photo');
      const results: Array<{ buffer: Buffer; captionHtml: string }> = [];
      const queue = [...cams];
      const workers = Array.from({ length: Math.min(3, queue.length) }, async () => {
        while (queue.length > 0) {
          const cam = queue.shift();
          if (!cam) break;
          const snap = await this.captureCameraSnapshot(cam, preferCache);
          if (snap) {
            const hora = new Date().toLocaleTimeString('es-PE', { hour: '2-digit', minute: '2-digit', second: '2-digit' });
            results.push({
              buffer: snap.buffer,
              captionHtml: `📹 <b>${escapeTelegramHtml(cam.nombre)}</b> · ${hora} (${snap.source})`,
            });
          }
        }
      });
      await Promise.all(workers);

      if (results.length === 0) {
        await this.telegramService.sendMessage(chatId, '⚠️ No se pudo obtener captura de ninguna cámara.');
        return;
      }
      await this.telegramService.sendMediaGroup(chatId, results);
      return;
    }

    const target = !q ? cams[0] : this.matchCameraByQuery(cams, q);
    if (!target) {
      await this.telegramService.sendMessage(
        chatId,
        `No encontré una cámara que coincida con "<b>${escapeTelegramHtml(args)}</b>". Usa /camaras para ver la lista.`,
      );
      return;
    }

    // Rate-limit por cámara (máx 1 / 3s)
    const key = String(target.id);
    const lastAt = this.lastSnapAtByCam.get(key) || 0;
    const now = Date.now();
    if (now - lastAt < this.SNAP_COOLDOWN_MS) {
      await this.telegramService.sendMessage(chatId, '⏳ Espera 3 segundos antes de pedir otra captura de esta cámara.');
      return;
    }
    this.lastSnapAtByCam.set(key, now);

    await this.telegramService.sendChatAction(chatId, 'upload_photo');
    const snap = await this.captureCameraSnapshot(target, preferCache);
    if (!snap) {
      await this.telegramService.sendMessage(
        chatId,
        `⚠️ No se pudo capturar imagen de <b>${escapeTelegramHtml(target.nombre)}</b> (gateway offline, cámara inaccesible o sin DVR activo).`,
      );
      return;
    }

    const snapToken = this.saveSnapCache(snap.buffer, target, user.userId);
    const live = this.signalingGateway.getCameraLiveStatus(String(target.id));
    const hora = new Date().toLocaleString('es-PE');
    const statusLabel = live.isStreamActive ? 'EN VIVO' : live.isOnline ? 'ONLINE' : 'OFFLINE';
    const caption = `📸 <b>${escapeTelegramHtml(target.nombre)}</b>\n🕒 ${hora}\n📡 Fuente: <code>${snap.source}</code> · Estado: <b>${statusLabel}</b>`;

    const row1: any[] = [
      { text: '🔄 Otra captura', callback_data: `snap:${target.id}` },
      { text: '🤖 Analizar Gemini', callback_data: `ai_snap:${snapToken}` },
    ];
    const row2: any[] = [{ text: '🎬 Clip 8s', callback_data: `clip:${target.id}` }];
    if (Number(target.soporta_ptz) === 1) {
      row2.push({ text: '🧭 PTZ', callback_data: `ptz_open:${target.id}` });
    }

    await this.telegramService.sendPhoto(chatId, snap.buffer, caption, {
      replyMarkup: { inline_keyboard: [row1, row2] },
    });
  }

  private async cmdSilenciar(chatId: string, user: ResolvedTelegramUser, args: string) {
    const parts = args.trim().split(/\s+/).filter(Boolean);
    const dur = parseMuteDurationMinutes(parts[0] || '15m');
    if (dur === null) {
      await this.telegramService.sendMessage(
        chatId,
        'Uso: <code>/silenciar [15m|1h|off] [cámara]</code>\nEjemplo: <code>/silenciar 30m puerta</code> o <code>/silenciar off</code>',
      );
      return;
    }

    const camQuery = parts.slice(1).join(' ');
    if (camQuery) {
      const cams = await this.getAuthorizedCameras(user);
      const target = this.matchCameraByQuery(cams, camQuery);
      if (!target) {
        await this.telegramService.sendMessage(chatId, `No encontré la cámara "<b>${escapeTelegramHtml(camQuery)}</b>".`);
        return;
      }
      await this.telegramService.muteCameraTemporary(user.userId, String(target.id), dur);
      const txt =
        dur === 'off'
          ? `🔔 Alertas reactivadas para <b>${escapeTelegramHtml(target.nombre)}</b>.`
          : `🔇 Alertas silenciadas por <b>${dur} min</b> para <b>${escapeTelegramHtml(target.nombre)}</b>.`;
      await this.telegramService.sendMessage(chatId, txt);
      return;
    }

    await this.telegramService.setGlobalMute(user.userId, dur);
    const txt =
      dur === 'off'
        ? '🔔 Alertas globales de Telegram reactivadas.'
        : `🔇 Todas tus alertas de Telegram fueron silenciadas por <b>${dur} min</b>.`;
    await this.telegramService.sendMessage(chatId, txt);
  }

  private async cmdUltimos(chatId: string, user: ResolvedTelegramUser, args: string) {
    const count = Math.max(1, Math.min(10, parseInt(args || '5', 10) || 5));
    const qb = this.deteccionesRepo
      .createQueryBuilder('d')
      .leftJoinAndSelect('d.transmision', 't')
      .where('(d.gemini_falsa_alarma IS NULL OR d.gemini_falsa_alarma = 0)')
      .orderBy('d.detectado_en', 'DESC')
      .take(count);
    if (user.rol !== 'ADMIN') {
      qb.andWhere('d.user_id = :uid', { uid: user.userId });
    }
    const rows = await qb.getMany();
    if (rows.length === 0) {
      await this.telegramService.sendMessage(chatId, 'No hay detecciones recientes registradas.');
      return;
    }

    const lines = [`🕒 <b>Últimas ${rows.length} detecciones IA</b>\n`];
    for (const r of rows) {
      const hora = new Date(r.detectado_en).toLocaleString('es-PE', {
        day: '2-digit',
        month: '2-digit',
        hour: '2-digit',
        minute: '2-digit',
      });
      const cam = r.transmision?.nombre || r.camara_nombre || `Cámara #${r.transmision_id || '?'}`;
      const label = translateDetectionLabel(r.clase);
      const pct = Math.round(Number(r.confianza) * 100);
      const desc = r.gemini_resumen ? `\n   <i>${escapeTelegramHtml(r.gemini_resumen)}</i>` : '';
      lines.push(`• <b>${escapeTelegramHtml(label)}</b> (${pct}%) · ${escapeTelegramHtml(cam)} · ${hora}${desc}`);
    }

    await this.telegramService.sendMessage(chatId, lines.join('\n'), {
      replyMarkup: this.getMainMenuMarkup(),
    });
  }

  private async cmdResumen(chatId: string, user: ResolvedTelegramUser, args: string) {
    await this.telegramService.sendChatAction(chatId, 'typing');
    const cleanDate = /^\d{4}-\d{2}-\d{2}$/.test(args.trim()) ? args.trim() : undefined;
    try {
      const res = await this.geminiService.generarResumenDiario(cleanDate, user.userId, user.rol);
      const body = markdownToTelegramHtml(res.resumen);
      const footer = res.modelo ? `\n\n<code>${res.modelo} · S/ ${Number(res.costo_pen || 0).toFixed(4)}</code>` : '';
      await this.telegramService.sendMessage(chatId, `📝 <b>Resumen IA · ${res.fecha}</b>\n\n${body}${footer}`);
    } catch (err) {
      await this.telegramService.sendMessage(chatId, `⚠️ No se pudo generar el resumen: ${escapeTelegramHtml((err as Error).message)}`);
    }
  }

  private async cmdPrediccion(chatId: string, user: ResolvedTelegramUser) {
    await this.telegramService.sendChatAction(chatId, 'typing');
    try {
      const pred = await this.metricasService.getPrediccion(user.userId, user.rol, { excludeFalseAlarms: true });
      if (pred.confidence === 'insuficiente') {
        await this.telegramService.sendMessage(
          chatId,
          `📈 <b>Predicción para mañana (${pred.targetDayName})</b>\n\nHistorial insuficiente (${pred.historyDaysCount} días; se requieren al menos 3).`,
        );
        return;
      }

      const lines = [
        `📈 <b>Pronóstico · Mañana ${pred.targetDayName} (${pred.targetDate})</b>`,
        `🎯 Confianza: <b>${pred.confidence.toUpperCase()}</b> (${pred.historyDaysCount} días analizados)`,
        `🔢 Total estimado: <b>~${pred.totalExpectedTomorrow}</b> eventos`,
      ];
      if (pred.peakWindow) {
        lines.push(`🔥 Ventana pico: <b>${pred.peakWindow.label}</b> (~${pred.peakWindow.lowTotal}–${pred.peakWindow.highTotal} ev)`);
      }
      if (pred.quietWindow) {
        lines.push(`🌙 Más tranquilo: <b>${pred.quietWindow.label}</b>`);
      }
      if (pred.cameraForecast?.length > 0) {
        const top = pred.cameraForecast[0];
        lines.push(`📹 Cámara principal: <b>${escapeTelegramHtml(top.nombre)}</b> (~${top.totalExpectedTomorrow} ev)`);
      }
      if (pred.todayAnomalies?.length > 0) {
        lines.push(`\n⚠️ <b>Anomalías hoy:</b>`);
        for (const a of pred.todayAnomalies.slice(0, 3)) {
          lines.push(`• ${a.label}: <b>${a.actual}</b> ev vs ${a.expected} esp. (+${a.ratioPercent}%)`);
        }
      }
      await this.telegramService.sendMessage(chatId, lines.join('\n'));
    } catch (err) {
      await this.telegramService.sendMessage(chatId, `⚠️ Error obteniendo predicción: ${escapeTelegramHtml((err as Error).message)}`);
    }
  }

  private async cmdClip(chatId: string, user: ResolvedTelegramUser, args: string) {
    const cams = await this.getAuthorizedCameras(user);
    if (cams.length === 0) {
      await this.telegramService.sendMessage(chatId, 'No tienes cámaras RTSP registradas.');
      return;
    }

    const q = args.trim();
    if (!q && cams.length > 1) {
      const rows = cams.map((c) => [{ text: `🎬 Clip 8s · ${c.nombre}`, callback_data: `clip:${c.id}` }]);
      await this.telegramService.sendMessage(chatId, 'Selecciona la cámara para grabar un clip corto (8 s):', {
        replyMarkup: { inline_keyboard: rows },
      });
      return;
    }

    const target = !q ? cams[0] : this.matchCameraByQuery(cams, q);
    if (!target) {
      await this.telegramService.sendMessage(chatId, `No encontré la cámara "<b>${escapeTelegramHtml(q)}</b>".`);
      return;
    }

    await this.telegramService.sendChatAction(chatId, 'upload_video');
    const clip = await this.captureCameraClip(target, 8);
    if (!clip) {
      await this.telegramService.sendMessage(
        chatId,
        `⚠️ No se pudo grabar el clip de <b>${escapeTelegramHtml(target.nombre)}</b>.`,
      );
      return;
    }

    const hora = new Date().toLocaleString('es-PE');
    await this.telegramService.sendVideo(
      chatId,
      clip.buffer,
      `🎬 <b>${escapeTelegramHtml(target.nombre)}</b> · 8 s\n🕒 ${hora} · Fuente: <code>${clip.source}</code>`,
      {
        durationSec: 8,
        replyMarkup: {
          inline_keyboard: [[{ text: '📸 Foto actual', callback_data: `snap:${target.id}` }]],
        },
      },
    );
  }

  private async cmdPreguntar(chatId: string, user: ResolvedTelegramUser, args: string) {
    const question = args.trim();
    if (!question) {
      await this.telegramService.sendMessage(
        chatId,
        'Uso: <code>/preguntar ¿Hubo personas hoy en la puerta?</code>',
      );
      return;
    }
    await this.telegramService.sendChatAction(chatId, 'typing');
    try {
      const res = await this.geminiService.chatSeguridad(user.userId, user.rol, { message: question });
      const answerHtml = markdownToTelegramHtml(res.reply || 'Sin respuesta.');
      await this.telegramService.sendMessage(chatId, `🤖 ${answerHtml}`);
    } catch (err) {
      await this.telegramService.sendMessage(chatId, `⚠️ Error IA: ${escapeTelegramHtml((err as Error).message)}`);
    }
  }

  private async buildPtzKeyboard(cam: Transmision) {
    const id = String(cam.id);
    const rows: any[][] = [
      [{ text: '⬆️ Arriba', callback_data: `ptz:${id}:up` }],
      [
        { text: '⬅️ Izq', callback_data: `ptz:${id}:left` },
        { text: '🏠 Home', callback_data: `ptz:${id}:home` },
        { text: '➡️ Der', callback_data: `ptz:${id}:right` },
      ],
      [{ text: '⬇️ Abajo', callback_data: `ptz:${id}:down` }],
      [
        { text: '🔍 Zoom +', callback_data: `ptz:${id}:zin` },
        { text: '🔎 Zoom -', callback_data: `ptz:${id}:zout` },
        { text: '📸 Foto', callback_data: `snap:${id}` },
      ],
    ];

    try {
      const ctx = await this.transmisionesService.getAuthorizedOnvifContext(cam.id, 0, 'ADMIN');
      const res = await this.signalingGateway.emitToGatewayWithAck<{
        success: boolean;
        data?: Array<{ token: string; name: string }>;
      }>(ctx.gatewayIdentificador, 'onvif-ptz-presets', { config: ctx.config }, 4000);
      if (res?.success && Array.isArray(res.data) && res.data.length > 0) {
        const presetButtons = res.data.slice(0, 4).map((p) => ({
          text: `📍 ${p.name.slice(0, 12)}`,
          callback_data: `ptz:${id}:preset:${p.token.slice(0, 20)}`,
        }));
        rows.push(presetButtons.slice(0, 2));
        if (presetButtons.length > 2) rows.push(presetButtons.slice(2, 4));
      }
    } catch {}

    return { inline_keyboard: rows };
  }

  private async cmdPtz(chatId: string, user: ResolvedTelegramUser, args: string) {
    const cams = (await this.getAuthorizedCameras(user)).filter((c) => Number(c.soporta_ptz) === 1);
    if (cams.length === 0) {
      await this.telegramService.sendMessage(chatId, 'No tienes cámaras con soporte PTZ habilitado.');
      return;
    }

    const q = args.trim();
    if (!q && cams.length > 1) {
      const rows = cams.map((c) => [{ text: `🧭 ${c.nombre}`, callback_data: `ptz_open:${c.id}` }]);
      await this.telegramService.sendMessage(chatId, 'Selecciona la cámara PTZ que deseas mover:', {
        replyMarkup: { inline_keyboard: rows },
      });
      return;
    }

    const target = !q ? cams[0] : this.matchCameraByQuery(cams, q);
    if (!target) {
      await this.telegramService.sendMessage(chatId, `No encontré cámara PTZ para "<b>${escapeTelegramHtml(q)}</b>".`);
      return;
    }

    const markup = await this.buildPtzKeyboard(target);
    const snap = await this.captureCameraSnapshot(target, true);
    const caption = `🧭 <b>Control PTZ · ${escapeTelegramHtml(target.nombre)}</b>\nPulsa un botón para mover y recibir captura actualizada.`;
    if (snap) {
      await this.telegramService.sendPhoto(chatId, snap.buffer, caption, { replyMarkup: markup });
    } else {
      await this.telegramService.sendMessage(chatId, caption, { replyMarkup: markup });
    }
  }

  private async handlePtzCallback(
    cbId: string,
    chatId: string,
    user: ResolvedTelegramUser,
    camId: string,
    action: string,
    extra?: string,
  ) {
    try {
      const cam = await this.transmisionesService.findById(Number(camId));
      if (user.rol !== 'ADMIN' && cam.user_id !== user.userId) {
        await this.telegramService.answerCallbackQuery(cbId, 'Sin permiso sobre esta cámara.', true);
        return;
      }

      const ctx = await this.transmisionesService.getAuthorizedOnvifContext(cam.id, user.userId, user.rol);
      await this.telegramService.answerCallbackQuery(cbId, `PTZ: ${action}...`);

      const dirs: Record<string, { x: number; y: number; zoom: number }> = {
        up: { x: 0, y: 0.55, zoom: 0 },
        down: { x: 0, y: -0.55, zoom: 0 },
        left: { x: -0.55, y: 0, zoom: 0 },
        right: { x: 0.55, y: 0, zoom: 0 },
        zin: { x: 0, y: 0, zoom: 0.55 },
        zout: { x: 0, y: 0, zoom: -0.55 },
      };

      if (action === 'home') {
        await this.signalingGateway.emitToGatewayWithAck(
          ctx.gatewayIdentificador,
          'onvif-ptz-home',
          { config: ctx.config },
          6000,
        );
        await new Promise((r) => setTimeout(r, 900));
      } else if (action === 'preset' && extra) {
        await this.signalingGateway.emitToGatewayWithAck(
          ctx.gatewayIdentificador,
          'onvif-ptz-goto',
          { config: ctx.config, presetToken: extra },
          6000,
        );
        await new Promise((r) => setTimeout(r, 900));
      } else if (dirs[action]) {
        const vec = dirs[action];
        await this.signalingGateway.emitToGatewayWithAck(
          ctx.gatewayIdentificador,
          'onvif-ptz-move',
          { config: ctx.config, ...vec },
          5000,
        );
        await new Promise((r) => setTimeout(r, 650));
        await this.signalingGateway
          .emitToGatewayWithAck(ctx.gatewayIdentificador, 'onvif-ptz-stop', { config: ctx.config }, 4000)
          .catch(() => {});
        await new Promise((r) => setTimeout(r, 450));
      }

      const markup = await this.buildPtzKeyboard(cam);
      const snap = await this.captureCameraSnapshot(cam, false);
      if (snap) {
        await this.telegramService.sendPhoto(
          chatId,
          snap.buffer,
          `🧭 <b>${escapeTelegramHtml(cam.nombre)}</b> · Acción: <code>${escapeTelegramHtml(action)}</code>`,
          { replyMarkup: markup },
        );
      }
    } catch (err) {
      await this.telegramService.sendMessage(chatId, `⚠️ Error PTZ: ${escapeTelegramHtml((err as Error).message)}`);
    }
  }
}
