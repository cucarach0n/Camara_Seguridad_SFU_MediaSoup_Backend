import {
  Injectable,
  Logger,
  ForbiddenException,
  NotFoundException,
  BadRequestException,
  ServiceUnavailableException,
} from '@nestjs/common';
import { InjectRepository } from '@nestjs/typeorm';
import { Repository } from 'typeorm';
import { GoogleGenAI, Type, FunctionDeclaration, ThinkingLevel } from '@google/genai';
import sharp from 'sharp';
import * as fs from 'fs';
import { DeteccionIa, CategoriaDeteccion, GeminiRiesgo } from '../detecciones/entities/deteccion-ia.entity';
import { Transmision } from '../transmisiones/entities/transmision.entity';
import { GeminiUsoLog, GeminiUsoTipo } from './entities/gemini-uso-log.entity';
import { GoogleDriveService } from '../google-drive/google-drive.service';
import { LogsService } from '../logs/logs.service';
import { extractDriveFileId, resolveRecordingPath } from '../recording/storage-path.util';

export interface GeminiChatMessage {
  role: 'user' | 'model';
  text: string;
}

export interface GeminiChatRequest {
  message: string;
  history?: GeminiChatMessage[];
  fechaContexto?: string;
  deteccionId?: number;
}

export interface GeminiEnrichedEvent {
  deteccionId: number;
  cameraId: string;
  userId: number;
  categoria: CategoriaDeteccion;
  clase: string;
  detectadoEn: string;
  confianza: number;
  cantidad: number;
  falsaAlarma: boolean;
  riesgo: GeminiRiesgo;
  resumen: string;
  detalle: string;
  etiquetas: string[];
  modelo: string;
}

interface AutoQueueItem {
  deteccionId: number;
  cameraId: string;
  userId: number;
}

@Injectable()
export class GeminiService {
  private readonly logger = new Logger(GeminiService.name);
  private ai: GoogleGenAI | null = null;

  private readonly enabled: boolean;
  private readonly modelAuto: string;
  private readonly modelDeep: string;
  private readonly autoImageMaxWidth: number;
  private readonly monthlyBudgetPen: number;
  private readonly planLimitPen: number;
  private readonly usdToPen: number;
  private readonly maxDailyCalls: number;
  private readonly cooldownMs: number;

  // Cooldown por cámara para análisis automático y cola acotada en memoria
  private lastAutoCallByCamera = new Map<string, number>();
  private autoQueue: AutoQueueItem[] = [];
  private activeAutoWorkers = 0;
  private readonly MAX_AUTO_CONCURRENCY = 2;
  private readonly MAX_AUTO_QUEUE = 20;

  // Rate limit por usuario para chat (máx 30 consultas/hora)
  private chatTimestampsByUser = new Map<number, number[]>();
  private budgetAlertMonthSent = new Set<string>();
  private lastAutoErrorLogAt = 0;

  public onDetectionEnriched?: (payload: GeminiEnrichedEvent) => void;

  constructor(
    @InjectRepository(DeteccionIa)
    private deteccionesRepo: Repository<DeteccionIa>,
    @InjectRepository(Transmision)
    private transmisionesRepo: Repository<Transmision>,
    @InjectRepository(GeminiUsoLog)
    private usoRepo: Repository<GeminiUsoLog>,
    private googleDriveService: GoogleDriveService,
    private logsService: LogsService,
  ) {
    const apiKey = (process.env.GEMINI_API_KEY || '').trim();
    const rawEnabled = (process.env.GEMINI_ENABLED ?? 'true').toLowerCase().trim();
    this.enabled = Boolean(apiKey) && rawEnabled !== 'false' && rawEnabled !== '0';

    this.modelAuto = (process.env.GEMINI_MODEL_AUTO || 'gemini-3.5-flash-lite').trim();
    this.modelDeep = (process.env.GEMINI_MODEL_DEEP || 'gemini-3.5-flash').trim();
    this.autoImageMaxWidth = Math.max(384, Math.min(1280, Number(process.env.GEMINI_AUTO_IMAGE_MAX_WIDTH || 768)));
    this.monthlyBudgetPen = Math.max(1, Number(process.env.GEMINI_MONTHLY_BUDGET_PEN || 60));
    this.planLimitPen = Math.max(this.monthlyBudgetPen, Number(process.env.GEMINI_PLAN_LIMIT_PEN || 68.77));
    this.usdToPen = Math.max(1, Number(process.env.GEMINI_USD_TO_PEN || 3.75));
    this.maxDailyCalls = Math.max(10, Number(process.env.GEMINI_MAX_DAILY_CALLS || 400));
    this.cooldownMs = Math.max(5, Number(process.env.GEMINI_COOLDOWN_SEC || 30)) * 1000;

    if (this.enabled) {
      this.ai = new GoogleGenAI({ apiKey });
      this.logger.log(
        `Gemini API inicializada (auto=${this.modelAuto}, deep=${this.modelDeep}, tope=S/ ${this.monthlyBudgetPen.toFixed(2)}/mes, maxDia=${this.maxDailyCalls})`,
      );
    } else {
      this.logger.warn('Gemini API inactiva (falta GEMINI_API_KEY o GEMINI_ENABLED=false).');
    }
  }

  isConfigured(): boolean {
    return this.enabled && this.ai !== null;
  }

  /**
   * Tarifas oficiales aproximadas por 1 millón de tokens (familia Gemini 3.5 Paid Tier).
   */
  private getModelRatesPerMillion(model: string): { inputUsd: number; outputUsd: number } {
    const lower = model.toLowerCase();
    if (lower.includes('flash-lite')) {
      return { inputUsd: 0.3, outputUsd: 2.5 };
    }
    if (lower.includes('pro')) {
      return { inputUsd: 1.25, outputUsd: 10.0 };
    }
    // gemini-3.5-flash y similares
    return { inputUsd: 0.5, outputUsd: 3.0 };
  }

  private calculateCost(model: string, tokensIn: number, tokensOut: number): { costoUsd: number; costoPen: number } {
    const rates = this.getModelRatesPerMillion(model);
    const costoUsd = (tokensIn * rates.inputUsd + tokensOut * rates.outputUsd) / 1_000_000;
    const costoPen = costoUsd * this.usdToPen;
    return {
      costoUsd: Number(costoUsd.toFixed(6)),
      costoPen: Number(costoPen.toFixed(4)),
    };
  }

  private getCurrentMonthBounds(): { monthStart: Date; dayStart: Date; monthKey: string } {
    const now = new Date();
    const monthStart = new Date(now.getFullYear(), now.getMonth(), 1, 0, 0, 0, 0);
    const dayStart = new Date(now.getFullYear(), now.getMonth(), now.getDate(), 0, 0, 0, 0);
    const monthKey = `${now.getFullYear()}-${String(now.getMonth() + 1).padStart(2, '0')}`;
    return { monthStart, dayStart, monthKey };
  }

  private async getCurrentSpendStats() {
    const { monthStart, dayStart, monthKey } = this.getCurrentMonthBounds();

    const monthAgg = await this.usoRepo
      .createQueryBuilder('u')
      .select('COALESCE(SUM(u.costo_pen), 0)', 'monthPen')
      .addSelect('COALESCE(SUM(u.costo_usd), 0)', 'monthUsd')
      .addSelect('COALESCE(SUM(u.tokens_entrada), 0)', 'tokensIn')
      .addSelect('COALESCE(SUM(u.tokens_salida), 0)', 'tokensOut')
      .addSelect('COUNT(u.id)', 'monthCalls')
      .where('u.creado_en >= :monthStart', { monthStart })
      .getRawOne();

    const dayAgg = await this.usoRepo
      .createQueryBuilder('u')
      .select('COUNT(u.id)', 'todayCalls')
      .where('u.creado_en >= :dayStart', { dayStart })
      .getRawOne();

    return {
      monthKey,
      monthPen: Number(monthAgg?.monthPen || 0),
      monthUsd: Number(monthAgg?.monthUsd || 0),
      tokensIn: Number(monthAgg?.tokensIn || 0),
      tokensOut: Number(monthAgg?.tokensOut || 0),
      monthCalls: Number(monthAgg?.monthCalls || 0),
      todayCalls: Number(dayAgg?.todayCalls || 0),
    };
  }

  private async checkBudgetGuard(tipo: GeminiUsoTipo): Promise<{ allowed: boolean; reason?: string }> {
    if (!this.isConfigured()) {
      return { allowed: false, reason: 'Gemini API no está habilitada o falta GEMINI_API_KEY en el servidor.' };
    }

    const stats = await this.getCurrentSpendStats();

    if (stats.monthPen >= this.monthlyBudgetPen * 0.8 && !this.budgetAlertMonthSent.has(`${stats.monthKey}:80`)) {
      this.budgetAlertMonthSent.add(`${stats.monthKey}:80`);
      this.logsService
        .warning(
          'Gemini',
          `Consumo mensual de Gemini alcanzó el 80% del tope preventivo (S/ ${stats.monthPen.toFixed(2)} / S/ ${this.monthlyBudgetPen.toFixed(2)}).`,
        )
        .catch(() => {});
    }

    if (stats.monthPen >= this.monthlyBudgetPen) {
      if (!this.budgetAlertMonthSent.has(`${stats.monthKey}:100`)) {
        this.budgetAlertMonthSent.add(`${stats.monthKey}:100`);
        this.logsService
          .warning(
            'Gemini',
            `Tope mensual preventivo de Gemini alcanzado (S/ ${stats.monthPen.toFixed(2)} / S/ ${this.monthlyBudgetPen.toFixed(2)}). Llamadas pausadas automáticamente hasta el próximo mes.`,
          )
          .catch(() => {});
      }
      return {
        allowed: false,
        reason: `Se alcanzó el tope preventivo mensual de S/ ${this.monthlyBudgetPen.toFixed(2)} (consumido: S/ ${stats.monthPen.toFixed(2)}).`,
      };
    }

    if (tipo === 'auto_evento' && stats.todayCalls >= this.maxDailyCalls) {
      return {
        allowed: false,
        reason: `Se alcanzó el límite diario preventivo de ${this.maxDailyCalls} llamadas automáticas.`,
      };
    }

    return { allowed: true };
  }

  private async logUsage(params: {
    userId: number | null;
    deteccionId: number | null;
    tipo: GeminiUsoTipo;
    modelo: string;
    tokensIn: number;
    tokensOut: number;
    latenciaMs: number;
  }) {
    const { costoUsd, costoPen } = this.calculateCost(params.modelo, params.tokensIn, params.tokensOut);
    const entry = this.usoRepo.create({
      user_id: params.userId,
      deteccion_id: params.deteccionId,
      tipo: params.tipo,
      modelo: params.modelo,
      tokens_entrada: params.tokensIn,
      tokens_salida: params.tokensOut,
      costo_usd: costoUsd,
      costo_pen: costoPen,
      latencia_ms: params.latenciaMs,
    });
    await this.usoRepo.save(entry);
    return { costoUsd, costoPen };
  }

  private async readDetectionImageBuffer(det: DeteccionIa, maxWidth?: number): Promise<Buffer> {
    let rawBuf: Buffer | null = null;

    if (det.snapshot_ruta) {
      try {
        const localPath = resolveRecordingPath(det.snapshot_ruta);
        if (fs.existsSync(localPath)) {
          rawBuf = fs.readFileSync(localPath);
        }
      } catch {
        rawBuf = null;
      }
    }

    if (!rawBuf) {
      const driveFileId = det.drive_file_id || extractDriveFileId(det.url_drive);
      if (driveFileId && this.googleDriveService.isEnabled()) {
        const driveRes = await this.googleDriveService.getFileStream(driveFileId);
        rawBuf = await new Promise<Buffer>((resolve, reject) => {
          const chunks: Buffer[] = [];
          driveRes.data.on('data', (chunk: Buffer) => chunks.push(Buffer.isBuffer(chunk) ? chunk : Buffer.from(chunk)));
          driveRes.data.on('end', () => resolve(Buffer.concat(chunks)));
          driveRes.data.on('error', reject);
        });
      }
    }

    if (!rawBuf || rawBuf.length === 0) {
      throw new NotFoundException('No se encontró la imagen local ni en Google Drive para esta detección.');
    }

    if (maxWidth && maxWidth > 0) {
      return sharp(rawBuf)
        .resize({ width: maxWidth, withoutEnlargement: true })
        .jpeg({ quality: 82 })
        .toBuffer();
    }

    return rawBuf;
  }

  /**
   * Encola análisis automático asíncrono con gemini-3.5-flash-lite (imagen 768px = 1 tile).
   * Nunca bloquea Socket.IO ni el flujo de detección YOLO.
   */
  enqueueAutoAnalysis(deteccionId: number, cameraId: string, userId: number) {
    if (!this.isConfigured()) return;

    const now = Date.now();
    const lastTs = this.lastAutoCallByCamera.get(cameraId) || 0;
    if (now - lastTs < this.cooldownMs) {
      this.deteccionesRepo.update(deteccionId, { gemini_estado: 'omitido' }).catch(() => {});
      return;
    }

    if (this.autoQueue.length >= this.MAX_AUTO_QUEUE) {
      this.deteccionesRepo.update(deteccionId, { gemini_estado: 'omitido' }).catch(() => {});
      return;
    }

    this.lastAutoCallByCamera.set(cameraId, now);
    this.deteccionesRepo.update(deteccionId, { gemini_estado: 'pendiente' }).catch(() => {});
    this.autoQueue.push({ deteccionId, cameraId, userId });
    this.drainAutoQueue();
  }

  private drainAutoQueue() {
    while (this.activeAutoWorkers < this.MAX_AUTO_CONCURRENCY && this.autoQueue.length > 0) {
      const job = this.autoQueue.shift()!;
      this.activeAutoWorkers++;
      this.processAutoJob(job)
        .catch((err) => this.logger.warn(`Error en cola auto Gemini #${job.deteccionId}: ${(err as Error).message}`))
        .finally(() => {
          this.activeAutoWorkers--;
          this.drainAutoQueue();
        });
    }
  }

  private async processAutoJob(job: AutoQueueItem) {
    const guard = await this.checkBudgetGuard('auto_evento');
    if (!guard.allowed) {
      await this.deteccionesRepo.update(job.deteccionId, { gemini_estado: 'omitido' });
      return;
    }

    const det = await this.deteccionesRepo.findOne({
      where: { id: job.deteccionId },
      relations: { transmision: true },
    });
    if (!det) return;

    try {
      const result = await this.executeVisionAnalysis(det, 'auto_evento', this.modelAuto, this.autoImageMaxWidth);
      this.onDetectionEnriched?.({
        deteccionId: Number(det.id),
        cameraId: job.cameraId,
        userId: job.userId,
        categoria: det.categoria,
        clase: det.clase,
        detectadoEn:
          det.detectado_en instanceof Date
            ? det.detectado_en.toISOString()
            : new Date(det.detectado_en).toISOString(),
        confianza: Number(det.confianza),
        cantidad: Number(det.cantidad || 1),
        falsaAlarma: result.falsaAlarma,
        riesgo: result.riesgo,
        resumen: result.resumen,
        detalle: result.detalle,
        etiquetas: result.etiquetas,
        modelo: this.modelAuto,
      });
    } catch (err) {
      const errMsg = (err as Error).message || String(err);
      this.logger.warn(`Gemini auto falló para detección #${job.deteccionId}: ${errMsg}`);
      await this.deteccionesRepo.update(job.deteccionId, { gemini_estado: 'error' });

      const now = Date.now();
      if (now - this.lastAutoErrorLogAt >= 60_000) {
        this.lastAutoErrorLogAt = now;
        this.logsService
          .error(
            'Gemini',
            `Gemini auto falló para detección #${job.deteccionId} (${this.modelAuto}): ${errMsg.slice(0, 260)}`,
            job.cameraId,
            {
              deteccionId: job.deteccionId,
              modelo: this.modelAuto,
              error: errMsg.slice(0, 1000),
            },
          )
          .catch(() => {});
      }
    }
  }

  private async executeVisionAnalysis(
    det: DeteccionIa,
    tipo: 'auto_evento' | 'analisis_profundo',
    modelo: string,
    maxWidth?: number,
  ) {
    const start = Date.now();
    const imgBuf = await this.readDetectionImageBuffer(det, maxWidth);
    const camName = det.transmision?.nombre || det.camara_nombre || `Cámara #${det.transmision_id || '?'}`;
    const hora = new Date(det.detectado_en).toLocaleString('es-PE');

    const prompt =
      tipo === 'analisis_profundo'
        ? `Eres un analista experto en videovigilancia y seguridad residencial/comercial.
Se capturó esta imagen en la cámara "${camName}" el ${hora}. El detector local YOLO indicó: clase="${det.clase}" (categoría="${det.categoria}", confianza=${Math.round(Number(det.confianza) * 100)}%, cantidad=${det.cantidad}).
Analiza cuidadosamente la escena en HD y responde estrictamente en JSON:
- es_falsa_alarma: true si NO hay realmente una persona/animal/vehículo relevante (ej. planta, sombra, reflejo, insecto o cartel confundido por YOLO).
- nivel_riesgo: "bajo" (actividad normal/rutinaria o falsa alarma), "medio" (persona desconocida observando accesos, merodeo o presencia nocturna inusual), "alto" (comportamiento sospechoso claro cerca de cerraduras/ventanas/rejas o intrusión aparente), "critico" (forzamiento, escalamiento, arma o peligro inminente).
- resumen: 1 a 2 frases claras y directas en español describiendo exactamente qué ocurre.
- detalle: descripción rica en español (vestimenta, colores, objetos que porta, dirección, iluminación, placa si fuera legible y justificación del nivel de riesgo).
- etiquetas: 3 a 6 palabras clave cortas en español en minúsculas para búsqueda (ej. ["persona","puerta","mochila","noche"]).`
        : `Eres un asistente de videovigilancia. Cámara: "${camName}", fecha/hora: ${hora}. YOLO detectó "${det.clase}" (${Math.round(Number(det.confianza) * 100)}%, x${det.cantidad}).
Evalúa la imagen y responde estrictamente en JSON en español:
- es_falsa_alarma: true si YOLO se confundió con plantas, sombras, reflejos u objetos estáticos sin presencia real del objeto reportado.
- nivel_riesgo: "bajo", "medio", "alto" o "critico".
- resumen: 1 frase concreta en español (máx 180 caracteres) sobre lo que se observa.
- detalle: breve descripción complementaria (vestimenta, acción, objetos visibles).
- etiquetas: 3 a 5 palabras clave cortas en minúsculas para búsqueda.`;

    const response = await this.ai!.models.generateContent({
      model: modelo,
      contents: [
        { text: prompt },
        {
          inlineData: {
            data: imgBuf.toString('base64'),
            mimeType: 'image/jpeg',
          },
        },
      ],
      config: {
        temperature: 0.2,
        maxOutputTokens: tipo === 'analisis_profundo' ? 500 : 280,
        thinkingConfig: { thinkingLevel: ThinkingLevel.MINIMAL },
        responseMimeType: 'application/json',
        responseSchema: {
          type: Type.OBJECT,
          properties: {
            es_falsa_alarma: { type: Type.BOOLEAN },
            nivel_riesgo: { type: Type.STRING, enum: ['bajo', 'medio', 'alto', 'critico'] },
            resumen: { type: Type.STRING },
            detalle: { type: Type.STRING },
            etiquetas: { type: Type.ARRAY, items: { type: Type.STRING } },
          },
          required: ['es_falsa_alarma', 'nivel_riesgo', 'resumen', 'detalle', 'etiquetas'],
        },
      },
    });

    const latenciaMs = Date.now() - start;
    const tokensIn = Number(response.usageMetadata?.promptTokenCount || 0);
    const tokensOut = Number(response.usageMetadata?.candidatesTokenCount || 0);

    let parsed: any = {};
    try {
      parsed = JSON.parse(response.text || '{}');
    } catch {
      parsed = {
        es_falsa_alarma: false,
        nivel_riesgo: 'bajo',
        resumen: (response.text || 'Análisis completado').slice(0, 480),
        detalle: '',
        etiquetas: [],
      };
    }

    const falsaAlarma = Boolean(parsed.es_falsa_alarma);
    const riesgo: GeminiRiesgo = ['bajo', 'medio', 'alto', 'critico'].includes(parsed.nivel_riesgo)
      ? parsed.nivel_riesgo
      : 'bajo';
    const resumen = String(parsed.resumen || '').trim().slice(0, 500);
    const detalle = String(parsed.detalle || '').trim();
    const etiquetasArr = Array.isArray(parsed.etiquetas)
      ? parsed.etiquetas.map((e: any) => String(e).trim().toLowerCase()).filter(Boolean).slice(0, 8)
      : [];
    const etiquetasCsv = etiquetasArr.join(', ').slice(0, 300);

    await this.deteccionesRepo.update(det.id, {
      gemini_estado: 'procesado',
      gemini_falsa_alarma: falsaAlarma ? 1 : 0,
      gemini_riesgo: riesgo,
      gemini_resumen: resumen || null,
      gemini_detalle: detalle || null,
      gemini_etiquetas: etiquetasCsv || null,
      gemini_modelo: modelo,
    });

    const cost = await this.logUsage({
      userId: det.user_id,
      deteccionId: Number(det.id),
      tipo,
      modelo,
      tokensIn,
      tokensOut,
      latenciaMs,
    });

    return {
      falsaAlarma,
      riesgo,
      resumen,
      detalle,
      etiquetas: etiquetasArr,
      modelo,
      tokensIn,
      tokensOut,
      latenciaMs,
      ...cost,
    };
  }

  /**
   * Análisis profundo bajo demanda en HD 1280x720 usando gemini-3.5-flash.
   */
  async analizarDeteccionProfundo(deteccionId: number, userId: number, rol: string) {
    const guard = await this.checkBudgetGuard('analisis_profundo');
    if (!guard.allowed) {
      throw new ServiceUnavailableException(guard.reason);
    }

    const det = await this.deteccionesRepo.findOne({
      where: { id: deteccionId },
      relations: { transmision: true },
    });
    if (!det) throw new NotFoundException(`Detección #${deteccionId} no encontrada`);
    if (rol !== 'ADMIN' && det.user_id !== userId) {
      throw new ForbiddenException('No tienes permiso para analizar esta detección');
    }

    const result = await this.executeVisionAnalysis(det, 'analisis_profundo', this.modelDeep, undefined);
    return {
      id: Number(det.id),
      gemini_estado: 'procesado',
      gemini_falsa_alarma: result.falsaAlarma,
      gemini_riesgo: result.riesgo,
      gemini_resumen: result.resumen,
      gemini_detalle: result.detalle,
      gemini_etiquetas: result.etiquetas,
      gemini_modelo: result.modelo,
      costo_pen: result.costoPen,
      tokens_in: result.tokensIn,
      tokens_out: result.tokensOut,
      latencia_ms: result.latenciaMs,
    };
  }

  /**
   * Genera un resumen ejecutivo en español de la actividad de seguridad del día indicado.
   */
  async generarResumenDiario(fecha: string | undefined, userId: number, rol: string) {
    const guard = await this.checkBudgetGuard('resumen_diario');
    if (!guard.allowed) {
      throw new ServiceUnavailableException(guard.reason);
    }

    const today = new Date();
    const targetDate =
      fecha && /^\d{4}-\d{2}-\d{2}$/.test(fecha)
        ? fecha
        : `${today.getFullYear()}-${String(today.getMonth() + 1).padStart(2, '0')}-${String(today.getDate()).padStart(2, '0')}`;

    const qb = this.deteccionesRepo
      .createQueryBuilder('d')
      .leftJoinAndSelect('d.transmision', 't')
      .where('d.detectado_en >= :inicio AND d.detectado_en <= :fin', {
        inicio: `${targetDate} 00:00:00`,
        fin: `${targetDate} 23:59:59`,
      })
      .orderBy('d.detectado_en', 'ASC')
      .take(250);

    if (rol !== 'ADMIN') {
      qb.andWhere('d.user_id = :userId', { userId });
    }

    const rows = await qb.getMany();
    const total = rows.length;
    const falsasAlarmas = rows.filter((r) => Number(r.gemini_falsa_alarma) === 1).length;
    const relevantes = rows.filter((r) => Number(r.gemini_falsa_alarma) !== 1);

    const byCat: Record<string, number> = { persona: 0, animal: 0, vehiculo: 0, otro: 0 };
    const byRiesgo: Record<string, number> = { bajo: 0, medio: 0, alto: 0, critico: 0 };
    const byCam: Record<string, number> = {};

    for (const r of relevantes) {
      byCat[r.categoria] = (byCat[r.categoria] || 0) + 1;
      if (r.gemini_riesgo) byRiesgo[r.gemini_riesgo] = (byRiesgo[r.gemini_riesgo] || 0) + 1;
      const cam = r.transmision?.nombre || r.camara_nombre || `Cámara #${r.transmision_id || '?'}`;
      byCam[cam] = (byCam[cam] || 0) + 1;
    }

    if (total === 0) {
      return {
        fecha: targetDate,
        resumen: `No se registraron detecciones IA durante el día ${targetDate}. Toda la jornada transcurrió sin eventos.`,
        stats: { total: 0, relevantes: 0, falsasAlarmas: 0, byCat, byRiesgo, byCam },
        costo_pen: 0,
        modelo: null,
      };
    }

    const lines = relevantes.slice(0, 180).map((r) => {
      const hora = new Date(r.detectado_en).toLocaleTimeString('es-PE', { hour: '2-digit', minute: '2-digit', second: '2-digit' });
      const cam = r.transmision?.nombre || r.camara_nombre || `Cámara #${r.transmision_id || '?'}`;
      const riesgo = r.gemini_riesgo ? `riesgo:${r.gemini_riesgo}` : 'sin_riesgo_ia';
      const desc = r.gemini_resumen ? ` -> ${r.gemini_resumen}` : '';
      return `- [ID:${r.id} | ${hora} | ${cam} | ${r.clase} ${Math.round(Number(r.confianza) * 100)}% | ${riesgo}]${desc}`;
    });

    const prompt = `Eres un jefe de seguridad redactando el resumen diario de videovigilancia para el ${targetDate}.
Estadísticas del día:
- Total detecciones YOLO: ${total} (relevantes: ${relevantes.length}, falsas alarmas descartadas: ${falsasAlarmas})
- Por categoría: personas=${byCat.persona}, animales=${byCat.animal}, vehículos=${byCat.vehiculo}, otros=${byCat.otro}
- Por riesgo IA: crítico=${byRiesgo.critico}, alto=${byRiesgo.alto}, medio=${byRiesgo.medio}, bajo=${byRiesgo.bajo}
- Por cámara: ${Object.entries(byCam).map(([k, v]) => `${k}: ${v}`).join(', ')}

Cronología de eventos relevantes:
${lines.join('\n')}

Redacta en español un informe ejecutivo conciso (máximo 250 palabras) con:
1. Panorama general de la jornada.
2. Eventos destacados o alertas de riesgo medio/alto/crítico (citando hora exacta y cámara).
3. Horarios pico de actividad y recomendaciones breves si hubiera algo inusual.
Usa viñetas claras y no inventes eventos que no estén en la lista.`;

    const start = Date.now();
    const response = await this.ai!.models.generateContent({
      model: this.modelDeep,
      contents: prompt,
      config: {
        temperature: 0.3,
        maxOutputTokens: 700,
        thinkingConfig: { thinkingLevel: ThinkingLevel.MINIMAL },
      },
    });

    const latenciaMs = Date.now() - start;
    const tokensIn = Number(response.usageMetadata?.promptTokenCount || 0);
    const tokensOut = Number(response.usageMetadata?.candidatesTokenCount || 0);

    const cost = await this.logUsage({
      userId,
      deteccionId: null,
      tipo: 'resumen_diario',
      modelo: this.modelDeep,
      tokensIn,
      tokensOut,
      latenciaMs,
    });

    return {
      fecha: targetDate,
      resumen: (response.text || '').trim(),
      stats: { total, relevantes: relevantes.length, falsasAlarmas, byCat, byRiesgo, byCam },
      costo_pen: cost.costoPen,
      tokens_in: tokensIn,
      tokens_out: tokensOut,
      modelo: this.modelDeep,
    };
  }

  /**
   * Chat IA de Seguridad con Function Calling sobre MySQL (aislado por userId/rol).
   */
  async chatSeguridad(userId: number, rol: string, body: GeminiChatRequest) {
    const message = String(body?.message || '').trim();
    if (!message) {
      throw new BadRequestException('El mensaje no puede estar vacío');
    }

    const guard = await this.checkBudgetGuard('chat_consulta');
    if (!guard.allowed) {
      throw new ServiceUnavailableException(guard.reason);
    }

    // Rate limit por usuario: máx 30 preguntas por hora
    const now = Date.now();
    const oneHourAgo = now - 60 * 60 * 1000;
    const recentTs = (this.chatTimestampsByUser.get(userId) || []).filter((t) => t > oneHourAgo);
    if (recentTs.length >= 30) {
      throw new BadRequestException('Has alcanzado el límite temporal de 30 consultas de chat por hora.');
    }
    recentTs.push(now);
    this.chatTimestampsByUser.set(userId, recentTs);

    const today = new Date();
    const todayStr = `${today.getFullYear()}-${String(today.getMonth() + 1).padStart(2, '0')}-${String(today.getDate()).padStart(2, '0')}`;

    const tools: FunctionDeclaration[] = [
      {
        name: 'consultar_detecciones',
        description:
          'Busca detecciones IA reales en la base de datos por rango de fechas, cámara, categoría, nivel de riesgo o palabra clave en la descripción.',
        parameters: {
          type: Type.OBJECT,
          properties: {
            desde: { type: Type.STRING, description: 'Fecha inicio YYYY-MM-DD (opcional)' },
            hasta: { type: Type.STRING, description: 'Fecha fin YYYY-MM-DD (opcional)' },
            camara: { type: Type.STRING, description: 'Nombre parcial de la cámara (opcional)' },
            categoria: { type: Type.STRING, enum: ['persona', 'animal', 'vehiculo', 'otro'] },
            riesgo: { type: Type.STRING, enum: ['bajo', 'medio', 'alto', 'critico'] },
            texto: { type: Type.STRING, description: 'Palabra clave a buscar en resumen, detalle o etiquetas' },
            incluirFalsasAlarmas: { type: Type.BOOLEAN, description: 'False por defecto para excluir falsas alarmas' },
            limite: { type: Type.INTEGER, description: 'Máximo de registros (1 a 100, por defecto 50)' },
          },
        },
      },
      {
        name: 'estadisticas_actividad',
        description:
          'Obtiene conteos exactos agrupados por cámara, categoría y nivel de riesgo para un rango de fechas.',
        parameters: {
          type: Type.OBJECT,
          properties: {
            desde: { type: Type.STRING, description: 'Fecha inicio YYYY-MM-DD' },
            hasta: { type: Type.STRING, description: 'Fecha fin YYYY-MM-DD' },
          },
          required: ['desde', 'hasta'],
        },
      },
      {
        name: 'listar_camaras',
        description: 'Lista las cámaras disponibles del usuario (incluyendo cámaras eliminadas que conservan historial).',
        parameters: { type: Type.OBJECT, properties: {} },
      },
    ];

    const referencedMap = new Map<number, any>();

    const executeTool = async (name: string, args: Record<string, any>) => {
      if (name === 'listar_camaras') {
        const camQb = this.transmisionesRepo
          .createQueryBuilder('t')
          .select(['t.id', 't.nombre', 't.eliminada', 't.ia_habilitada', 't.gemini_habilitado']);
        if (rol !== 'ADMIN') camQb.where('t.user_id = :userId', { userId });
        const cams = await camQb.getMany();
        return {
          camaras: cams.map((c) => ({
            id: c.id,
            nombre: c.nombre,
            eliminada: Number(c.eliminada) === 1,
            iaHabilitada: Number(c.ia_habilitada) === 1,
            geminiHabilitado: Number(c.gemini_habilitado) === 1,
          })),
        };
      }

      if (name === 'estadisticas_actividad') {
        const desde = /^\d{4}-\d{2}-\d{2}$/.test(String(args.desde || '')) ? String(args.desde) : todayStr;
        const hasta = /^\d{4}-\d{2}-\d{2}$/.test(String(args.hasta || '')) ? String(args.hasta) : desde;

        const qb = this.deteccionesRepo
          .createQueryBuilder('d')
          .leftJoinAndSelect('d.transmision', 't')
          .where('d.detectado_en >= :inicio AND d.detectado_en <= :fin', {
            inicio: `${desde} 00:00:00`,
            fin: `${hasta} 23:59:59`,
          });
        if (rol !== 'ADMIN') qb.andWhere('d.user_id = :userId', { userId });

        const rows = await qb.getMany();
        const porCategoria: Record<string, number> = {};
        const porRiesgo: Record<string, number> = {};
        const porCamara: Record<string, number> = {};
        let falsas = 0;

        for (const r of rows) {
          if (Number(r.gemini_falsa_alarma) === 1) {
            falsas++;
            continue;
          }
          porCategoria[r.categoria] = (porCategoria[r.categoria] || 0) + 1;
          const riskKey = r.gemini_riesgo || 'sin_analizar';
          porRiesgo[riskKey] = (porRiesgo[riskKey] || 0) + 1;
          const cam = r.transmision?.nombre || r.camara_nombre || `Cámara #${r.transmision_id || '?'}`;
          porCamara[cam] = (porCamara[cam] || 0) + 1;
        }

        return {
          rango: { desde, hasta },
          totalEventos: rows.length,
          eventosRelevantes: rows.length - falsas,
          falsasAlarmas: falsas,
          porCategoria,
          porRiesgo,
          porCamara,
        };
      }

      if (name === 'consultar_detecciones') {
        const desde = /^\d{4}-\d{2}-\d{2}$/.test(String(args.desde || '')) ? String(args.desde) : undefined;
        const hasta = /^\d{4}-\d{2}-\d{2}$/.test(String(args.hasta || '')) ? String(args.hasta) : desde;
        const limite = Math.min(100, Math.max(1, Number(args.limite) || 50));

        const qb = this.deteccionesRepo
          .createQueryBuilder('d')
          .leftJoinAndSelect('d.transmision', 't')
          .orderBy('d.detectado_en', 'DESC')
          .take(limite);

        if (rol !== 'ADMIN') qb.andWhere('d.user_id = :userId', { userId });
        if (desde) qb.andWhere('d.detectado_en >= :desde', { desde: `${desde} 00:00:00` });
        if (hasta) qb.andWhere('d.detectado_en <= :hasta', { hasta: `${hasta} 23:59:59` });
        if (args.categoria && ['persona', 'animal', 'vehiculo', 'otro'].includes(args.categoria)) {
          qb.andWhere('d.categoria = :cat', { cat: args.categoria });
        }
        if (args.riesgo && ['bajo', 'medio', 'alto', 'critico'].includes(args.riesgo)) {
          qb.andWhere('d.gemini_riesgo = :riesgo', { riesgo: args.riesgo });
        }
        if (args.camara) {
          qb.andWhere('(t.nombre LIKE :cam OR d.camara_nombre LIKE :cam)', { cam: `%${String(args.camara).trim()}%` });
        }
        if (args.texto) {
          qb.andWhere(
            '(d.gemini_resumen LIKE :q OR d.gemini_detalle LIKE :q OR d.gemini_etiquetas LIKE :q OR d.clase LIKE :q)',
            { q: `%${String(args.texto).trim()}%` },
          );
        }
        if (!args.incluirFalsasAlarmas) {
          qb.andWhere('(d.gemini_falsa_alarma IS NULL OR d.gemini_falsa_alarma = 0)');
        }

        const rows = await qb.getMany();
        const eventos = rows.map((r) => {
          const camNombre = r.transmision?.nombre || r.camara_nombre || `Cámara #${r.transmision_id || '?'}`;
          const item = {
            id: Number(r.id),
            fechaHora: new Date(r.detectado_en).toLocaleString('es-PE'),
            camara: camNombre,
            clase: r.clase,
            categoria: r.categoria,
            confianza: Math.round(Number(r.confianza) * 100),
            cantidad: r.cantidad,
            riesgo: r.gemini_riesgo || null,
            falsaAlarma: Number(r.gemini_falsa_alarma) === 1,
            resumen: r.gemini_resumen || null,
            etiquetas: r.gemini_etiquetas || null,
            grabacionId: r.grabacion_id,
            segundoOffset: r.segundo_offset,
            tieneImagen: Boolean(r.snapshot_ruta || r.url_drive || r.drive_file_id),
          };
          referencedMap.set(item.id, item);
          return item;
        });

        return { totalDevueltos: eventos.length, eventos };
      }

      return { error: `Herramienta desconocida: ${name}` };
    };

    const systemInstruction = `Eres el Asistente IA de Seguridad del sistema de cámaras de videovigilancia.
Hoy es ${todayStr} (zona horaria America/Lima).${body.fechaContexto ? ` El usuario está visualizando la fecha ${body.fechaContexto}.` : ''}
Reglas estrictas:
- Responde siempre en español, de forma clara, precisa y concisa.
- Usa las herramientas disponibles (consultar_detecciones, estadisticas_actividad, listar_camaras) para basar tus respuestas ÚNICAMENTE en datos reales de la base de datos. Nunca inventes eventos ni horarios.
- Cuando cites un evento concreto, incluye su ID entre corchetes (ej. [#452]), hora exacta y cámara.
- Si el usuario pregunta por el resumen del día o alertas, prioriza los eventos de riesgo crítico/alto/medio.`;

    const trimmedHistory = Array.isArray(body.history) ? body.history.slice(-10) : [];
    const contents: any[] = trimmedHistory
      .filter((m) => m && (m.role === 'user' || m.role === 'model') && typeof m.text === 'string' && m.text.trim())
      .map((m) => ({
        role: m.role,
        parts: [{ text: m.text.trim().slice(0, 2000) }],
      }));

    // Armar el turno actual del usuario (con imagen puntual opcional si viene desde el Lightbox)
    const userParts: any[] = [{ text: message.slice(0, 2000) }];
    let attachedDetId: number | null = null;
    if (body.deteccionId) {
      const det = await this.deteccionesRepo.findOne({
        where: { id: body.deteccionId },
        relations: { transmision: true },
      });
      if (det && (rol === 'ADMIN' || det.user_id === userId)) {
        try {
          const imgBuf = await this.readDetectionImageBuffer(det, this.autoImageMaxWidth);
          attachedDetId = Number(det.id);
          const cam = det.transmision?.nombre || det.camara_nombre || `Cámara #${det.transmision_id || '?'}`;
          userParts.unshift({
            text: `[Contexto de foto adjunta: Detección #${det.id}, cámara "${cam}", ${new Date(det.detectado_en).toLocaleString('es-PE')}, YOLO=${det.clase} ${Math.round(Number(det.confianza) * 100)}%]`,
          });
          userParts.push({
            inlineData: {
              data: imgBuf.toString('base64'),
              mimeType: 'image/jpeg',
            },
          });
          referencedMap.set(Number(det.id), {
            id: Number(det.id),
            fechaHora: new Date(det.detectado_en).toLocaleString('es-PE'),
            camara: cam,
            clase: det.clase,
            categoria: det.categoria,
            confianza: Math.round(Number(det.confianza) * 100),
            cantidad: det.cantidad,
            riesgo: det.gemini_riesgo || null,
            falsaAlarma: Number(det.gemini_falsa_alarma) === 1,
            resumen: det.gemini_resumen || null,
            grabacionId: det.grabacion_id,
            segundoOffset: det.segundo_offset,
            tieneImagen: true,
          });
        } catch (err) {
          this.logger.warn(`No se pudo adjuntar imagen #${body.deteccionId} al chat: ${(err as Error).message}`);
        }
      }
    }

    contents.push({ role: 'user', parts: userParts });

    const start = Date.now();
    let totalTokensIn = 0;
    let totalTokensOut = 0;
    let finalText = '';

    // Máximo 2 rondas de Function Calling + respuesta final
    for (let round = 0; round < 3; round++) {
      const response = await this.ai!.models.generateContent({
        model: this.modelDeep,
        contents,
        config: {
          systemInstruction,
          temperature: 0.3,
          maxOutputTokens: 800,
          thinkingConfig: { thinkingLevel: ThinkingLevel.MINIMAL },
          tools: [{ functionDeclarations: tools }],
        },
      });

      totalTokensIn += Number(response.usageMetadata?.promptTokenCount || 0);
      totalTokensOut += Number(response.usageMetadata?.candidatesTokenCount || 0);

      const functionCalls = response.functionCalls;
      if (!functionCalls || functionCalls.length === 0 || round === 2) {
        finalText = (response.text || '').trim();
        break;
      }

      const modelContent = response.candidates?.[0]?.content;
      if (modelContent) {
        contents.push(modelContent);
      }

      const toolResponseParts: any[] = [];
      for (const call of functionCalls) {
        const toolName = call.name || '';
        const toolArgs = (call.args || {}) as Record<string, any>;
        let toolResult: any;
        try {
          toolResult = await executeTool(toolName, toolArgs);
        } catch (err) {
          toolResult = { error: (err as Error).message };
        }
        toolResponseParts.push({
          functionResponse: {
            name: toolName,
            response: toolResult,
          },
        });
      }

      contents.push({ role: 'user', parts: toolResponseParts });
    }

    const latenciaMs = Date.now() - start;
    const cost = await this.logUsage({
      userId,
      deteccionId: attachedDetId,
      tipo: 'chat_consulta',
      modelo: this.modelDeep,
      tokensIn: totalTokensIn,
      tokensOut: totalTokensOut,
      latenciaMs,
    });

    // Priorizar tarjetas citadas explícitamente (#ID) en la respuesta; si no citó ninguna, devolver hasta 6 más relevantes
    const citedIds = new Set<number>();
    const idRegex = /#(\d+)/g;
    let match: RegExpExecArray | null;
    while ((match = idRegex.exec(finalText)) !== null) {
      citedIds.add(Number(match[1]));
    }

    let references: any[] = [];
    if (citedIds.size > 0) {
      for (const id of citedIds) {
        const item = referencedMap.get(id);
        if (item) references.push(item);
      }
    }
    if (references.length === 0 && referencedMap.size > 0) {
      references = Array.from(referencedMap.values()).slice(0, 6);
    } else {
      references = references.slice(0, 8);
    }

    return {
      reply: finalText || 'No pude generar una respuesta para esta consulta.',
      references,
      modelo: this.modelDeep,
      costo_pen: cost.costoPen,
      tokens_in: totalTokensIn,
      tokens_out: totalTokensOut,
      latencia_ms: latenciaMs,
    };
  }

  /**
   * Estadísticas de consumo mensual para el medidor de cuota en Frontend / Admin.
   */
  async obtenerUsoMensual() {
    const stats = await this.getCurrentSpendStats();
    const { monthStart } = this.getCurrentMonthBounds();

    const byTypeRaw = await this.usoRepo
      .createQueryBuilder('u')
      .select('u.tipo', 'tipo')
      .addSelect('COUNT(u.id)', 'llamadas')
      .addSelect('COALESCE(SUM(u.costo_pen), 0)', 'costoPen')
      .where('u.creado_en >= :monthStart', { monthStart })
      .groupBy('u.tipo')
      .getRawMany();

    const byType: Record<string, { llamadas: number; costoPen: number }> = {};
    for (const row of byTypeRaw) {
      byType[row.tipo] = {
        llamadas: Number(row.llamadas || 0),
        costoPen: Number(Number(row.costoPen || 0).toFixed(4)),
      };
    }

    return {
      configured: this.isConfigured(),
      monthKey: stats.monthKey,
      monthPen: Number(stats.monthPen.toFixed(4)),
      monthUsd: Number(stats.monthUsd.toFixed(6)),
      monthlyBudgetPen: this.monthlyBudgetPen,
      planLimitPen: this.planLimitPen,
      usdToPen: this.usdToPen,
      percentOfBudget: Number(Math.min(100, (stats.monthPen / this.monthlyBudgetPen) * 100).toFixed(1)),
      percentOfPlan: Number(Math.min(100, (stats.monthPen / this.planLimitPen) * 100).toFixed(1)),
      budgetExceeded: stats.monthPen >= this.monthlyBudgetPen,
      todayCalls: stats.todayCalls,
      maxDailyCalls: this.maxDailyCalls,
      monthCalls: stats.monthCalls,
      totalTokensIn: stats.tokensIn,
      totalTokensOut: stats.tokensOut,
      modelAuto: this.modelAuto,
      modelDeep: this.modelDeep,
      byType,
    };
  }

  /**
   * Fase 3 de Métricas: interpreta un resumen agregado JSON de actividad y predicción
   * con bajo consumo de tokens (~450 tokens) respetando el tope mensual PEN.
   */
  async interpretarMetricas(payload: Record<string, any>, userId: number) {
    const guard = await this.checkBudgetGuard('resumen_diario');
    if (!guard.allowed) {
      throw new ServiceUnavailableException(guard.reason);
    }

    const prompt = `Eres un analista de seguridad y operaciones de un sistema NVR con cámaras IP e IA.
Analiza el siguiente resumen estadístico y pronóstico para mañana (formato JSON):
${JSON.stringify(payload)}

Redacta en español un informe ejecutivo breve y accionable (máximo 230 palabras) usando viñetas Markdown claras:
1. **Patrón de actividad observado:** tendencia general, hora pico histórica y comportamiento semanal.
2. **Pronóstico para mañana:** franja pico esperada, volumen estimado y nivel de confianza del modelo.
3. **Anomalías y calibración recomendada:** comenta anomalías del día si existen, y menciona cámaras con alta tasa de falsas alarmas o alto consumo de almacenamiento/IA si aplica.
4. **Recomendaciones operativas concretas** (1 a 3 acciones prácticas).
No inventes cifras que no estén en el JSON.`;

    const start = Date.now();
    const response = await this.ai!.models.generateContent({
      model: this.modelDeep,
      contents: prompt,
      config: {
        temperature: 0.3,
        maxOutputTokens: 650,
        thinkingConfig: { thinkingLevel: ThinkingLevel.MINIMAL },
      },
    });

    const latenciaMs = Date.now() - start;
    const tokensIn = Number(response.usageMetadata?.promptTokenCount || 0);
    const tokensOut = Number(response.usageMetadata?.candidatesTokenCount || 0);

    const cost = await this.logUsage({
      userId,
      deteccionId: null,
      tipo: 'resumen_diario',
      modelo: this.modelDeep,
      tokensIn,
      tokensOut,
      latenciaMs,
    });

    return {
      interpretacion: (response.text || '').trim() || 'No se pudo generar la interpretación.',
      modelo: this.modelDeep,
      costo_pen: Number(cost.costoPen.toFixed(4)),
      tokens_in: tokensIn,
      tokens_out: tokensOut,
      latencia_ms: latenciaMs,
    };
  }

  /**
   * Analiza bajo demanda un snapshot JPEG en vivo (por ejemplo desde Telegram /captura).
   */
  async analizarSnapshotEnVivo(jpegBuffer: Buffer, cameraName: string, userId: number) {
    const guard = await this.checkBudgetGuard('analisis_profundo');
    if (!guard.allowed) {
      throw new ServiceUnavailableException(guard.reason);
    }

    const optimized = await sharp(jpegBuffer)
      .resize({ width: 1024, withoutEnlargement: true })
      .jpeg({ quality: 82 })
      .toBuffer();

    const prompt = `Eres un analista de seguridad de videovigilancia. Describe brevemente lo que ves en esta captura en vivo de la cámara "${cameraName}".
Responde en español únicamente en formato JSON válido con las claves:
- "resumen": frase corta y clara (máx. 140 caracteres)
- "detalle": descripción breve de personas, vehículos, objetos relevantes o actividad inusual (máx. 300 caracteres)
- "riesgo": uno de "bajo", "medio", "alto" o "critico"
- "personasDetectadas": entero con la cantidad aproximada de personas visibles`;

    const start = Date.now();
    const response = await this.ai!.models.generateContent({
      model: this.modelDeep,
      contents: [
        {
          role: 'user',
          parts: [
            { text: prompt },
            { inlineData: { mimeType: 'image/jpeg', data: optimized.toString('base64') } },
          ],
        },
      ],
      config: {
        temperature: 0.2,
        maxOutputTokens: 350,
        responseMimeType: 'application/json',
        thinkingConfig: { thinkingLevel: ThinkingLevel.MINIMAL },
      },
    });

    const latenciaMs = Date.now() - start;
    const tokensIn = Number(response.usageMetadata?.promptTokenCount || 0);
    const tokensOut = Number(response.usageMetadata?.candidatesTokenCount || 0);

    const cost = await this.logUsage({
      userId,
      deteccionId: null,
      tipo: 'analisis_profundo',
      modelo: this.modelDeep,
      tokensIn,
      tokensOut,
      latenciaMs,
    });

    let parsed: any = {};
    try {
      parsed = JSON.parse((response.text || '{}').trim());
    } catch {
      parsed = {
        resumen: (response.text || '').trim().slice(0, 140) || 'Análisis completado',
        detalle: '',
        riesgo: 'bajo',
        personasDetectadas: 0,
      };
    }

    const validRisks = new Set(['bajo', 'medio', 'alto', 'critico']);
    const riesgo = validRisks.has(parsed.riesgo) ? parsed.riesgo : 'bajo';

    return {
      resumen: String(parsed.resumen || 'Sin observaciones relevantes').trim(),
      detalle: String(parsed.detalle || '').trim(),
      riesgo,
      personasDetectadas: Math.max(0, Number(parsed.personasDetectadas) || 0),
      modelo: this.modelDeep,
      costoPen: Number(cost.costoPen.toFixed(4)),
    };
  }
}
