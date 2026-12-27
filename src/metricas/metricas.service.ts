import { Injectable, Logger } from '@nestjs/common';
import { Cron } from '@nestjs/schedule';
import { InjectRepository } from '@nestjs/typeorm';
import { Repository } from 'typeorm';
import { DeteccionIa } from '../detecciones/entities/deteccion-ia.entity';
import { Grabacion } from '../grabaciones/entities/grabacion.entity';
import { Transmision } from '../transmisiones/entities/transmision.entity';
import { GeminiUsoLog } from '../gemini/entities/gemini-uso-log.entity';
import { PostprocesoJob } from '../postproceso/entities/postproceso-job.entity';
import { Usuario } from '../usuarios/entities/usuario.entity';
import { GeminiService } from '../gemini/gemini.service';
import { DvrAuditService } from '../recording/dvr-audit.service';
import {
  addDaysToDateStr,
  computeNextDayForecast,
  DailyHourlyObservation,
  ForecastResult,
  formatHourLabel,
  formatLocalDateStr,
} from './prediction.util';

export interface MetricasFilterParams {
  days?: number;
  transmisionId?: number;
  categoria?: string;
  excludeFalseAlarms?: boolean;
  filterUserId?: number;
}

interface CacheEntry<T> {
  data: T;
  expiresAt: number;
}

const VALID_CATEGORIES = new Set(['persona', 'animal', 'vehiculo', 'otro']);
const WEEKDAY_LABELS_MON_FIRST = ['Lun', 'Mar', 'Mié', 'Jue', 'Vie', 'Sáb', 'Dom'];

@Injectable()
export class MetricasService {
  private readonly logger = new Logger(MetricasService.name);
  private readonly CACHE_TTL_MS = 60 * 1000;
  private cache = new Map<string, CacheEntry<any>>();

  constructor(
    @InjectRepository(DeteccionIa)
    private readonly deteccionesRepo: Repository<DeteccionIa>,
    @InjectRepository(Grabacion)
    private readonly grabacionesRepo: Repository<Grabacion>,
    @InjectRepository(Transmision)
    private readonly transmisionesRepo: Repository<Transmision>,
    @InjectRepository(GeminiUsoLog)
    private readonly geminiUsoRepo: Repository<GeminiUsoLog>,
    @InjectRepository(PostprocesoJob)
    private readonly postprocesoRepo: Repository<PostprocesoJob>,
    @InjectRepository(Usuario)
    private readonly usuariosRepo: Repository<Usuario>,
    private readonly geminiService: GeminiService,
    private readonly dvrAuditService: DvrAuditService,
  ) {}

  private getCached<T>(key: string): T | null {
    const entry = this.cache.get(key);
    if (!entry) return null;
    if (entry.expiresAt <= Date.now()) {
      this.cache.delete(key);
      return null;
    }
    return entry.data as T;
  }

  private setCached<T>(key: string, data: T): T {
    if (this.cache.size > 200) {
      const now = Date.now();
      for (const [k, v] of this.cache.entries()) {
        if (v.expiresAt <= now) this.cache.delete(k);
      }
      if (this.cache.size > 200) {
        const firstKey = this.cache.keys().next().value;
        if (firstKey) this.cache.delete(firstKey);
      }
    }
    this.cache.set(key, { data, expiresAt: Date.now() + this.CACHE_TTL_MS });
    return data;
  }

  private resolveTargetUserId(reqUserId: number, rol: string, filterUserId?: number): number | null {
    if (rol !== 'ADMIN') return reqUserId;
    if (filterUserId && Number.isFinite(filterUserId) && filterUserId > 0) return filterUserId;
    return null;
  }

  private sanitizeDays(days?: number): number {
    const allowed = [7, 14, 30, 60];
    if (days && allowed.includes(days)) return days;
    return 30;
  }

  private sanitizeCategoria(cat?: string): string | null {
    if (!cat) return null;
    const clean = cat.trim().toLowerCase();
    return VALID_CATEGORIES.has(clean) ? clean : null;
  }

  /**
   * Resumen analítico completo (KPIs, perfil horario, heatmap 7x24, tendencia diaria,
   * ranking de cámaras con calibración, riesgo, etiquetas, almacenamiento y gasto IA).
   */
  async getResumen(reqUserId: number, rol: string, params: MetricasFilterParams = {}) {
    const days = this.sanitizeDays(params.days);
    const targetUserId = this.resolveTargetUserId(reqUserId, rol, params.filterUserId);
    const transmisionId =
      params.transmisionId && Number.isFinite(params.transmisionId) && params.transmisionId > 0
        ? params.transmisionId
        : null;
    const categoria = this.sanitizeCategoria(params.categoria);
    const excludeFalseAlarms = params.excludeFalseAlarms !== false;

    const cacheKey = `resumen:${targetUserId ?? 'all'}:${days}:${transmisionId ?? 'all'}:${categoria ?? 'all'}:${excludeFalseAlarms ? 1 : 0}`;
    const cached = this.getCached<any>(cacheKey);
    if (cached) return cached;

    const now = new Date();
    const todayStr = formatLocalDateStr(now);
    const startDateStr = addDaysToDateStr(todayStr, -(days - 1));
    const prevEndDateStr = addDaysToDateStr(startDateStr, -1);
    const prevStartDateStr = addDaysToDateStr(prevEndDateStr, -(days - 1));

    const startBound = `${startDateStr} 00:00:00`;
    const endBound = `${todayStr} 23:59:59`;
    const prevStartBound = `${prevStartDateStr} 00:00:00`;
    const prevEndBound = `${prevEndDateStr} 23:59:59`;

    const applyCommonDetFilters = (qb: any, includeCategory = true, includeFalseFilter = true) => {
      if (targetUserId !== null) {
        qb.andWhere('d.user_id = :userId', { userId: targetUserId });
      }
      if (transmisionId !== null) {
        qb.andWhere('d.transmision_id = :transmisionId', { transmisionId });
      }
      if (includeCategory && categoria) {
        qb.andWhere('d.categoria = :categoria', { categoria });
      }
      if (includeFalseFilter && excludeFalseAlarms) {
        qb.andWhere('(d.gemini_falsa_alarma IS NULL OR d.gemini_falsa_alarma = 0)');
      }
      return qb;
    };

    // 1. Consulta principal agregada por fecha, hora y categoría
    const dailyHourlyQb = this.deteccionesRepo
      .createQueryBuilder('d')
      .select("DATE_FORMAT(d.detectado_en, '%Y-%m-%d')", 'fecha')
      .addSelect('HOUR(d.detectado_en)', 'hora')
      .addSelect('DAYOFWEEK(d.detectado_en)', 'dow') // 1=Dom..7=Sab
      .addSelect('d.categoria', 'categoria')
      .addSelect('COUNT(d.id)', 'eventos')
      .addSelect('COALESCE(SUM(d.cantidad), 0)', 'objetos')
      .where('d.detectado_en >= :startBound AND d.detectado_en <= :endBound', { startBound, endBound });
    applyCommonDetFilters(dailyHourlyQb, true, true);
    dailyHourlyQb.groupBy('fecha').addGroupBy('hora').addGroupBy('dow').addGroupBy('d.categoria');

    // 2. Total periodo anterior (para delta %)
    const prevTotalQb = this.deteccionesRepo
      .createQueryBuilder('d')
      .select('COUNT(d.id)', 'eventos')
      .where('d.detectado_en >= :prevStartBound AND d.detectado_en <= :prevEndBound', {
        prevStartBound,
        prevEndBound,
      });
    applyCommonDetFilters(prevTotalQb, true, true);

    // 3. Calidad IA (falsas alarmas + riesgo sin filtrar falsas para poder medir la tasa real)
    const qualityQb = this.deteccionesRepo
      .createQueryBuilder('d')
      .select('COUNT(d.id)', 'totalBruto')
      .addSelect('SUM(CASE WHEN d.gemini_falsa_alarma = 1 THEN 1 ELSE 0 END)', 'falsasAlarmas')
      .addSelect('SUM(CASE WHEN d.gemini_falsa_alarma IS NOT NULL THEN 1 ELSE 0 END)', 'evaluadasGemini')
      .addSelect("SUM(CASE WHEN d.gemini_riesgo = 'bajo' AND (d.gemini_falsa_alarma IS NULL OR d.gemini_falsa_alarma = 0) THEN 1 ELSE 0 END)", 'riesgoBajo')
      .addSelect("SUM(CASE WHEN d.gemini_riesgo = 'medio' AND (d.gemini_falsa_alarma IS NULL OR d.gemini_falsa_alarma = 0) THEN 1 ELSE 0 END)", 'riesgoMedio')
      .addSelect("SUM(CASE WHEN d.gemini_riesgo = 'alto' AND (d.gemini_falsa_alarma IS NULL OR d.gemini_falsa_alarma = 0) THEN 1 ELSE 0 END)", 'riesgoAlto')
      .addSelect("SUM(CASE WHEN d.gemini_riesgo = 'critico' AND (d.gemini_falsa_alarma IS NULL OR d.gemini_falsa_alarma = 0) THEN 1 ELSE 0 END)", 'riesgoCritico')
      .where('d.detectado_en >= :startBound AND d.detectado_en <= :endBound', { startBound, endBound });
    applyCommonDetFilters(qualityQb, true, false);

    // 4. Ranking por cámara (eventos, hora pico, falsas alarmas)
    const camHourlyQb = this.deteccionesRepo
      .createQueryBuilder('d')
      .leftJoin('d.transmision', 't')
      .select('d.transmision_id', 'transmisionId')
      .addSelect("COALESCE(t.nombre, d.camara_nombre, 'Cámara eliminada')", 'camaraNombre')
      .addSelect('COALESCE(t.eliminada, 0)', 'eliminada')
      .addSelect('t.ia_confianza_min', 'confianzaMin')
      .addSelect('HOUR(d.detectado_en)', 'hora')
      .addSelect('d.categoria', 'categoria')
      .addSelect('COUNT(d.id)', 'totalBruto')
      .addSelect('SUM(CASE WHEN d.gemini_falsa_alarma = 1 THEN 1 ELSE 0 END)', 'falsas')
      .addSelect('SUM(CASE WHEN d.gemini_falsa_alarma IS NOT NULL THEN 1 ELSE 0 END)', 'evaluadas')
      .addSelect('SUM(CASE WHEN d.gemini_falsa_alarma IS NULL OR d.gemini_falsa_alarma = 0 THEN 1 ELSE 0 END)', 'reales')
      .where('d.detectado_en >= :startBound AND d.detectado_en <= :endBound', { startBound, endBound });
    applyCommonDetFilters(camHourlyQb, true, false);
    camHourlyQb
      .groupBy('d.transmision_id')
      .addGroupBy('camaraNombre')
      .addGroupBy('eliminada')
      .addGroupBy('t.ia_confianza_min')
      .addGroupBy('hora')
      .addGroupBy('d.categoria');

    // 5. Etiquetas Gemini frecuentes
    const tagsQb = this.deteccionesRepo
      .createQueryBuilder('d')
      .select('d.gemini_etiquetas', 'etiquetas')
      .where('d.detectado_en >= :startBound AND d.detectado_en <= :endBound', { startBound, endBound })
      .andWhere("d.gemini_etiquetas IS NOT NULL AND d.gemini_etiquetas != ''");
    applyCommonDetFilters(tagsQb, true, true);
    tagsQb.take(1500);

    // 6. Almacenamiento y cobertura DVR en grabaciones
    const storageQb = this.grabacionesRepo
      .createQueryBuilder('g')
      .select('g.transmision_id', 'transmisionId')
      .addSelect('COUNT(g.id)', 'clips')
      .addSelect('COALESCE(SUM(g.tamanio_bytes), 0)', 'bytes')
      .addSelect('COALESCE(SUM(g.duracion_segundos), 0)', 'segundos')
      .addSelect('SUM(CASE WHEN g.subido_drive = 1 THEN 1 ELSE 0 END)', 'enDrive')
      .where('g.creado_en >= :startBound AND g.creado_en <= :endBound', { startBound, endBound });
    if (targetUserId !== null) storageQb.andWhere('g.user_id = :userId', { userId: targetUserId });
    if (transmisionId !== null) storageQb.andWhere('g.transmision_id = :transmisionId', { transmisionId });
    storageQb.groupBy('g.transmision_id');

    const coverageHoursQb = this.grabacionesRepo
      .createQueryBuilder('g')
      .select("DATE_FORMAT(g.creado_en, '%Y-%m-%d')", 'fecha')
      .addSelect('HOUR(g.creado_en)', 'hora')
      .where('g.creado_en >= :startBound AND g.creado_en <= :endBound', { startBound, endBound });
    if (targetUserId !== null) coverageHoursQb.andWhere('g.user_id = :userId', { userId: targetUserId });
    if (transmisionId !== null) coverageHoursQb.andWhere('g.transmision_id = :transmisionId', { transmisionId });
    coverageHoursQb.groupBy('fecha').addGroupBy('hora');

    // 7. Lista de cámaras disponibles para selector
    const camsListQb = this.transmisionesRepo
      .createQueryBuilder('t')
      .select(['t.id', 't.nombre', 't.eliminada', 't.user_id'])
      .where("t.tipo_origen = 'RTSP'")
      .orderBy('t.eliminada', 'ASC')
      .addOrderBy('t.nombre', 'ASC');
    if (targetUserId !== null) camsListQb.andWhere('t.user_id = :userId', { userId: targetUserId });

    // 8. Lista de usuarios (solo para ADMIN)
    const usersPromise =
      rol === 'ADMIN'
        ? this.usuariosRepo.find({ select: { id: true, username: true, rol: true }, order: { username: 'ASC' } })
        : Promise.resolve([]);

    // 9. Postproceso jobs del periodo
    const postQb = this.postprocesoRepo
      .createQueryBuilder('p')
      .innerJoin('p.grabacion', 'g')
      .select('p.estado', 'estado')
      .addSelect('COUNT(p.id)', 'cantidad')
      .addSelect('COALESCE(SUM(p.detecciones_creadas), 0)', 'creadas')
      .where('g.creado_en >= :startBound AND g.creado_en <= :endBound', { startBound, endBound });
    if (targetUserId !== null) postQb.andWhere('g.user_id = :userId', { userId: targetUserId });
    if (transmisionId !== null) postQb.andWhere('g.transmision_id = :transmisionId', { transmisionId });
    postQb.groupBy('p.estado');

    const [
      dailyHourlyRows,
      prevTotalRow,
      qualityRow,
      camHourlyRows,
      tagRows,
      storageRows,
      coverageRows,
      camerasList,
      usersList,
      postRows,
      geminiUsage,
    ] = await Promise.all([
      dailyHourlyQb.getRawMany(),
      prevTotalQb.getRawOne(),
      qualityQb.getRawOne(),
      camHourlyQb.getRawMany(),
      tagsQb.getRawMany(),
      storageQb.getRawMany(),
      coverageHoursQb.getRawMany(),
      camsListQb.getMany(),
      usersPromise,
      postQb.getRawMany(),
      this.geminiService.obtenerUsoMensual().catch(() => null),
    ]);

    // Procesar perfil horario (24h), heatmap (7x24) y tendencia diaria
    const hourlyTotals = Array.from({ length: 24 }, (_, hour) => ({
      hour,
      label: formatHourLabel(hour),
      total: 0,
      avgPerDay: 0,
      persona: 0,
      animal: 0,
      vehiculo: 0,
      otro: 0,
    }));

    // Heatmap: 7 filas (0=Lun..6=Dom) x 24 columnas
    const heatmapGrid = Array.from({ length: 7 }, () => Array<number>(24).fill(0));
    const heatmapDayOccurrences = Array<number>(7).fill(0);
    for (let i = 0; i < days; i++) {
      const ds = addDaysToDateStr(startDateStr, i);
      const [y, m, d] = ds.split('-').map(Number);
      const jsDow = new Date(y, m - 1, d, 12).getDay(); // 0=Dom..6=Sab
      const monFirstIdx = (jsDow + 6) % 7;
      heatmapDayOccurrences[monFirstIdx]++;
    }

    const dailyMap = new Map<
      string,
      { date: string; total: number; persona: number; animal: number; vehiculo: number; otro: number }
    >();
    for (let i = 0; i < days; i++) {
      const ds = addDaysToDateStr(startDateStr, i);
      dailyMap.set(ds, { date: ds, total: 0, persona: 0, animal: 0, vehiculo: 0, otro: 0 });
    }

    let totalEvents = 0;
    let totalObjects = 0;
    const categoryTotals: Record<string, number> = { persona: 0, animal: 0, vehiculo: 0, otro: 0 };

    for (const row of dailyHourlyRows) {
      const fecha = String(row.fecha);
      const hora = Number(row.hora);
      const mysqlDow = Number(row.dow); // 1=Dom..7=Sab
      const monFirstIdx = (mysqlDow + 5) % 7; // 0=Lun..6=Dom
      const cat = VALID_CATEGORIES.has(row.categoria) ? row.categoria : 'otro';
      const ev = Number(row.eventos || 0);
      const obj = Number(row.objetos || 0);

      totalEvents += ev;
      totalObjects += obj;
      categoryTotals[cat] = (categoryTotals[cat] || 0) + ev;

      if (hora >= 0 && hora < 24) {
        hourlyTotals[hora].total += ev;
        hourlyTotals[hora][cat] += ev;
        if (monFirstIdx >= 0 && monFirstIdx < 7) {
          heatmapGrid[monFirstIdx][hora] += ev;
        }
      }

      const dEntry = dailyMap.get(fecha);
      if (dEntry) {
        dEntry.total += ev;
        dEntry[cat] += ev;
      }
    }

    let peakHourObj: { hour: number; label: string; total: number; avgPerDay: number; dominantCategory: string | null } | null =
      null;

    for (const h of hourlyTotals) {
      h.avgPerDay = Number((h.total / days).toFixed(2));
      if (!peakHourObj || h.total > peakHourObj.total) {
        const cats: Array<[string, number]> = [
          ['persona', h.persona],
          ['vehiculo', h.vehiculo],
          ['animal', h.animal],
          ['otro', h.otro],
        ];
        cats.sort((a, b) => b[1] - a[1]);
        peakHourObj = {
          hour: h.hour,
          label: `${formatHourLabel(h.hour)} – ${formatHourLabel(h.hour + 1)}`,
          total: h.total,
          avgPerDay: h.avgPerDay,
          dominantCategory: cats[0][1] > 0 ? cats[0][0] : null,
        };
      }
    }
    if (peakHourObj && peakHourObj.total === 0) peakHourObj = null;

    // Heatmap normalizado con promedio por día de semana y máximo global
    let heatmapMax = 0;
    const heatmap = WEEKDAY_LABELS_MON_FIRST.map((dayLabel, dayIdx) => {
      const occ = Math.max(1, heatmapDayOccurrences[dayIdx]);
      const cells = heatmapGrid[dayIdx].map((total, hour) => {
        const avg = Number((total / occ).toFixed(2));
        if (total > heatmapMax) heatmapMax = total;
        return { hour, label: formatHourLabel(hour), total, avg };
      });
      return { dayIdx, dayLabel, cells };
    });

    // Tendencia diaria + media móvil 7 días
    const dailySeries = [...dailyMap.values()];
    const dailyTrend = dailySeries.map((item, idx) => {
      const winStart = Math.max(0, idx - 6);
      const slice = dailySeries.slice(winStart, idx + 1);
      const ma7 = Number((slice.reduce((acc, s) => acc + s.total, 0) / slice.length).toFixed(1));
      return { ...item, ma7 };
    });

    // Delta vs periodo anterior
    const prevTotal = Number(prevTotalRow?.eventos || 0);
    const deltaPercent =
      prevTotal > 0 ? Math.round(((totalEvents - prevTotal) / prevTotal) * 100) : totalEvents > 0 ? 100 : 0;

    // Calidad y riesgo
    const falsasAlarmas = Number(qualityRow?.falsasAlarmas || 0);
    const evaluadasGemini = Number(qualityRow?.evaluadasGemini || 0);
    const falseAlarmRate =
      evaluadasGemini > 0 ? Number(((falsasAlarmas / evaluadasGemini) * 100).toFixed(1)) : 0;
    const riskDistribution = {
      bajo: Number(qualityRow?.riesgoBajo || 0),
      medio: Number(qualityRow?.riesgoMedio || 0),
      alto: Number(qualityRow?.riesgoAlto || 0),
      critico: Number(qualityRow?.riesgoCritico || 0),
    };
    const highRiskCount = riskDistribution.alto + riskDistribution.critico;

    // Almacenamiento por cámara
    const storageByCam = new Map<number, { clips: number; bytes: number; segundos: number; enDrive: number }>();
    let totalBytes = 0;
    let totalRecordedSec = 0;
    let totalClips = 0;
    let totalDriveClips = 0;
    for (const s of storageRows) {
      const tid = Number(s.transmisionId || 0);
      const entry = {
        clips: Number(s.clips || 0),
        bytes: Number(s.bytes || 0),
        segundos: Number(s.segundos || 0),
        enDrive: Number(s.enDrive || 0),
      };
      totalBytes += entry.bytes;
      totalRecordedSec += entry.segundos;
      totalClips += entry.clips;
      totalDriveClips += entry.enDrive;
      if (tid > 0) storageByCam.set(tid, entry);
    }

    const totalGB = Number((totalBytes / 1024 / 1024 / 1024).toFixed(2));
    const avgGbPerDay = Number((totalGB / days).toFixed(2));
    const projectedGbMonth = Number((avgGbPerDay * 30).toFixed(1));
    const totalPossibleHours = Math.max(1, (days - 1) * 24 + (now.getHours() + 1));
    const coveredHoursCount = coverageRows.length;
    const coveragePercent = Number(Math.min(100, (coveredHoursCount / totalPossibleHours) * 100).toFixed(1));

    // Ranking por cámara + recomendaciones de calibración
    const camMap = new Map<
      string,
      {
        transmisionId: number | null;
        nombre: string;
        eliminada: boolean;
        confianzaMin: number | null;
        eventosReales: number;
        totalBruto: number;
        falsas: number;
        evaluadas: number;
        byHour: number[];
        byCat: Record<string, number>;
      }
    >();

    for (const row of camHourlyRows) {
      const tid = row.transmisionId != null ? Number(row.transmisionId) : null;
      const key = tid != null ? `cam_${tid}` : `name_${row.camaraNombre}`;
      let entry = camMap.get(key);
      if (!entry) {
        entry = {
          transmisionId: tid,
          nombre: String(row.camaraNombre || 'Cámara'),
          eliminada: Number(row.eliminada) === 1,
          confianzaMin: row.confianzaMin != null ? Number(row.confianzaMin) : null,
          eventosReales: 0,
          totalBruto: 0,
          falsas: 0,
          evaluadas: 0,
          byHour: Array(24).fill(0),
          byCat: { persona: 0, animal: 0, vehiculo: 0, otro: 0 },
        };
        camMap.set(key, entry);
      }
      const evForCount = excludeFalseAlarms ? Number(row.reales || 0) : Number(row.totalBruto || 0);
      entry.eventosReales += evForCount;
      entry.totalBruto += Number(row.totalBruto || 0);
      entry.falsas += Number(row.falsas || 0);
      entry.evaluadas += Number(row.evaluadas || 0);
      const h = Number(row.hora);
      if (h >= 0 && h < 24) entry.byHour[h] += evForCount;
      const cat = VALID_CATEGORIES.has(row.categoria) ? row.categoria : 'otro';
      entry.byCat[cat] += evForCount;
    }

    const cameraRanking = [...camMap.values()]
      .map((c) => {
        let bestH = 0;
        let bestHVal = 0;
        for (let h = 0; h < 24; h++) {
          if (c.byHour[h] > bestHVal) {
            bestHVal = c.byHour[h];
            bestH = h;
          }
        }
        const domCat = Object.entries(c.byCat).sort((a, b) => b[1] - a[1])[0];
        const faRate = c.evaluadas > 0 ? Number(((c.falsas / c.evaluadas) * 100).toFixed(1)) : 0;
        const st = c.transmisionId ? storageByCam.get(c.transmisionId) : null;
        const gb = st ? Number((st.bytes / 1024 / 1024 / 1024).toFixed(2)) : 0;

        let calibrationTip: string | null = null;
        if (!c.eliminada && c.evaluadas >= 10 && faRate >= 35) {
          const curConf = c.confianzaMin ?? 0.5;
          const suggested = Math.min(0.85, Number((curConf + 0.1).toFixed(2)));
          calibrationTip = `Alta tasa de falsas alarmas (${faRate}%). Considera subir confianza mínima de ${Math.round(curConf * 100)}% a ${Math.round(suggested * 100)}%.`;
        }

        return {
          transmisionId: c.transmisionId,
          nombre: c.nombre,
          eliminada: c.eliminada,
          eventos: c.eventosReales,
          peakHour: bestHVal > 0 ? `${formatHourLabel(bestH)} – ${formatHourLabel(bestH + 1)}` : null,
          dominantCategory: domCat && domCat[1] > 0 ? domCat[0] : null,
          falseAlarmRate: faRate,
          evaluatedGemini: c.evaluadas,
          storageGB: gb,
          clips: st?.clips || 0,
          calibrationTip,
        };
      })
      .sort((a, b) => b.eventos - a.eventos);

    // Top etiquetas Gemini
    const tagCounts = new Map<string, number>();
    for (const r of tagRows) {
      const raw = String(r.etiquetas || '');
      let parsed: string[] = [];
      if (raw.startsWith('[')) {
        try {
          const arr = JSON.parse(raw);
          if (Array.isArray(arr)) parsed = arr.map(String);
        } catch {
          parsed = raw.split(',');
        }
      } else {
        parsed = raw.split(',');
      }
      for (const t of parsed) {
        const clean = t.trim().toLowerCase().replace(/^#/, '');
        if (clean.length >= 2) {
          tagCounts.set(clean, (tagCounts.get(clean) || 0) + 1);
        }
      }
    }
    const topTags = [...tagCounts.entries()]
      .sort((a, b) => b[1] - a[1])
      .slice(0, 12)
      .map(([tag, count]) => ({ tag, count }));

    // Proyección de consumo Gemini del mes actual
    const dayOfMonth = Math.max(1, now.getDate());
    const daysInMonth = new Date(now.getFullYear(), now.getMonth() + 1, 0).getDate();
    const geminiProjection = geminiUsage
      ? {
          configured: geminiUsage.configured,
          monthPen: geminiUsage.monthPen,
          monthlyBudgetPen: geminiUsage.monthlyBudgetPen,
          percentOfBudget: geminiUsage.percentOfBudget,
          projectedMonthPen: Number(((geminiUsage.monthPen / dayOfMonth) * daysInMonth).toFixed(2)),
          monthCalls: geminiUsage.monthCalls,
        }
      : null;

    // Resumen de postproceso
    const postprocesoSummary = { completado: 0, procesando: 0, pendiente: 0, error: 0, deteccionesCreadas: 0 };
    for (const pr of postRows) {
      if (pr.estado in postprocesoSummary) {
        postprocesoSummary[pr.estado] = Number(pr.cantidad || 0);
      }
      postprocesoSummary.deteccionesCreadas += Number(pr.creadas || 0);
    }

    const result = {
      period: { days, startDate: startDateStr, endDate: todayStr },
      kpis: {
        totalEvents,
        totalObjects,
        prevTotalEvents: prevTotal,
        deltaPercent,
        avgEventsPerDay: Number((totalEvents / days).toFixed(1)),
        peakHour: peakHourObj,
        highRiskCount,
        falseAlarmRate,
        falsasAlarmas,
        evaluadasGemini,
        totalGB,
        avgGbPerDay,
        projectedGbMonth,
        totalClips,
        drivePercent: totalClips > 0 ? Math.round((totalDriveClips / totalClips) * 100) : 0,
        recordedHours: Number((totalRecordedSec / 3600).toFixed(1)),
        coveragePercent,
      },
      categoryTotals,
      hourlyProfile: hourlyTotals,
      heatmap: { max: heatmapMax, rows: heatmap },
      dailyTrend,
      cameraRanking,
      riskDistribution,
      topTags,
      storageAndAi: {
        totalGB,
        avgGbPerDay,
        projectedGbMonth,
        totalClips,
        coveragePercent,
        gemini: geminiProjection,
        postproceso: postprocesoSummary,
      },
      cameras: camerasList.map((c) => ({ id: c.id, nombre: c.nombre, eliminada: Number(c.eliminada) === 1 })),
      users: usersList.map((u) => ({ id: u.id, username: u.username, rol: u.rol })),
      telegramConfigured: this.dvrAuditService.isTelegramConfigured(),
    };

    return this.setCached(cacheKey, result);
  }

  /**
   * Predicción horaria para mañana (EWMA estacional sobre los últimos 56 días con corrección de cobertura DVR)
   * + anomalías en curso de hoy + pronóstico desglosado por cámara.
   */
  async getPrediccion(reqUserId: number, rol: string, params: MetricasFilterParams = {}) {
    const targetUserId = this.resolveTargetUserId(reqUserId, rol, params.filterUserId);
    const transmisionId =
      params.transmisionId && Number.isFinite(params.transmisionId) && params.transmisionId > 0
        ? params.transmisionId
        : null;
    const categoria = this.sanitizeCategoria(params.categoria);
    const excludeFalseAlarms = params.excludeFalseAlarms !== false;

    const cacheKey = `pred:${targetUserId ?? 'all'}:${transmisionId ?? 'all'}:${categoria ?? 'all'}:${excludeFalseAlarms ? 1 : 0}`;
    const cached = this.getCached<any>(cacheKey);
    if (cached) return cached;

    const WINDOW_DAYS = 56;
    const now = new Date();
    const todayStr = formatLocalDateStr(now);
    const currentHour = now.getHours();
    const windowStartStr = addDaysToDateStr(todayStr, -WINDOW_DAYS);
    const startBound = `${windowStartStr} 00:00:00`;
    const endBound = `${todayStr} 23:59:59`;

    // Observaciones por fecha, hora, categoría y cámara
    const obsQb = this.deteccionesRepo
      .createQueryBuilder('d')
      .leftJoin('d.transmision', 't')
      .select("DATE_FORMAT(d.detectado_en, '%Y-%m-%d')", 'fecha')
      .addSelect('HOUR(d.detectado_en)', 'hora')
      .addSelect('d.categoria', 'categoria')
      .addSelect('d.transmision_id', 'transmisionId')
      .addSelect("COALESCE(t.nombre, d.camara_nombre, 'Cámara')", 'camaraNombre')
      .addSelect('COUNT(d.id)', 'eventos')
      .where('d.detectado_en >= :startBound AND d.detectado_en <= :endBound', { startBound, endBound });

    if (targetUserId !== null) obsQb.andWhere('d.user_id = :userId', { userId: targetUserId });
    if (transmisionId !== null) obsQb.andWhere('d.transmision_id = :transmisionId', { transmisionId });
    if (categoria) obsQb.andWhere('d.categoria = :categoria', { categoria });
    if (excludeFalseAlarms) {
      obsQb.andWhere('(d.gemini_falsa_alarma IS NULL OR d.gemini_falsa_alarma = 0)');
    }
    obsQb
      .groupBy('fecha')
      .addGroupBy('hora')
      .addGroupBy('d.categoria')
      .addGroupBy('d.transmision_id')
      .addGroupBy('camaraNombre');

    // Cobertura DVR por fecha y hora (y por cámara para predicción individual)
    const covQb = this.grabacionesRepo
      .createQueryBuilder('g')
      .select("DATE_FORMAT(g.creado_en, '%Y-%m-%d')", 'fecha')
      .addSelect('HOUR(g.creado_en)', 'hora')
      .addSelect('g.transmision_id', 'transmisionId')
      .where('g.creado_en >= :startBound AND g.creado_en <= :endBound', { startBound, endBound });
    if (targetUserId !== null) covQb.andWhere('g.user_id = :userId', { userId: targetUserId });
    if (transmisionId !== null) covQb.andWhere('g.transmision_id = :transmisionId', { transmisionId });
    covQb.groupBy('fecha').addGroupBy('hora').addGroupBy('g.transmision_id');

    const [obsRows, covRows] = await Promise.all([obsQb.getRawMany(), covQb.getRawMany()]);

    // Consolidar observaciones globales eligiendo categoría dominante por (fecha, hora)
    const globalBucket = new Map<string, { dateStr: string; hour: number; total: number; cats: Map<string, number> }>();
    const perCamBuckets = new Map<
      number,
      { nombre: string; totalHist: number; buckets: Map<string, { dateStr: string; hour: number; total: number; cats: Map<string, number> }> }
    >();

    for (const r of obsRows) {
      const dateStr = String(r.fecha);
      const hour = Number(r.hora);
      const count = Number(r.eventos || 0);
      const cat = VALID_CATEGORIES.has(r.categoria) ? r.categoria : 'otro';
      const key = `${dateStr}|${hour}`;

      let gb = globalBucket.get(key);
      if (!gb) {
        gb = { dateStr, hour, total: 0, cats: new Map() };
        globalBucket.set(key, gb);
      }
      gb.total += count;
      gb.cats.set(cat, (gb.cats.get(cat) || 0) + count);

      if (r.transmisionId != null) {
        const tid = Number(r.transmisionId);
        let cb = perCamBuckets.get(tid);
        if (!cb) {
          cb = { nombre: String(r.camaraNombre || `Cámara #${tid}`), totalHist: 0, buckets: new Map() };
          perCamBuckets.set(tid, cb);
        }
        cb.totalHist += count;
        let chb = cb.buckets.get(key);
        if (!chb) {
          chb = { dateStr, hour, total: 0, cats: new Map() };
          cb.buckets.set(key, chb);
        }
        chb.total += count;
        chb.cats.set(cat, (chb.cats.get(cat) || 0) + count);
      }
    }

    const toObservations = (
      map: Map<string, { dateStr: string; hour: number; total: number; cats: Map<string, number> }>,
    ): DailyHourlyObservation[] => {
      const list: DailyHourlyObservation[] = [];
      for (const b of map.values()) {
        let domCat: string | null = null;
        let domVal = 0;
        for (const [c, v] of b.cats.entries()) {
          if (v > domVal) {
            domVal = v;
            domCat = c;
          }
        }
        list.push({ dateStr: b.dateStr, hour: b.hour, count: b.total, dominantCategory: domCat });
      }
      return list;
    };

    const globalCoverageKeys = new Set<string>();
    const camCoverageKeys = new Map<number, Set<string>>();
    for (const c of covRows) {
      const key = `${c.fecha}|${Number(c.hora)}`;
      globalCoverageKeys.add(key);
      if (c.transmisionId != null) {
        const tid = Number(c.transmisionId);
        let set = camCoverageKeys.get(tid);
        if (!set) {
          set = new Set<string>();
          camCoverageKeys.set(tid, set);
        }
        set.add(key);
      }
    }

    const forecast: ForecastResult = computeNextDayForecast({
      observations: toObservations(globalBucket),
      coverageKeys: globalCoverageKeys,
      todayDateStr: todayStr,
      currentHour,
      windowDays: WINDOW_DAYS,
    });

    // Pronóstico por cámara (top 6 cámaras más activas)
    const topCams = [...perCamBuckets.entries()]
      .sort((a, b) => b[1].totalHist - a[1].totalHist)
      .slice(0, 6);

    const cameraForecast = topCams
      .map(([tid, info]) => {
        const cf = computeNextDayForecast({
          observations: toObservations(info.buckets),
          coverageKeys: camCoverageKeys.get(tid),
          todayDateStr: todayStr,
          currentHour,
          windowDays: WINDOW_DAYS,
        });
        return {
          transmisionId: tid,
          nombre: info.nombre,
          confidence: cf.confidence,
          totalExpectedTomorrow: cf.totalExpectedTomorrow,
          peakHour: cf.peakHour,
          peakWindow: cf.peakWindow,
        };
      })
      .sort((a, b) => b.totalExpectedTomorrow - a.totalExpectedTomorrow);

    const result = {
      ...forecast,
      todayDate: todayStr,
      currentHour,
      cameraForecast,
    };

    return this.setCached(cacheKey, result);
  }

  /**
   * Fase 3: Interpretación ejecutiva bajo demanda con Gemini a partir del resumen agregado.
   */
  async interpretarConGemini(reqUserId: number, rol: string, params: MetricasFilterParams = {}) {
    const [resumen, prediccion] = await Promise.all([
      this.getResumen(reqUserId, rol, params),
      this.getPrediccion(reqUserId, rol, params),
    ]);

    const compactPayload = {
      periodo: resumen.period,
      kpis: resumen.kpis,
      categorias: resumen.categoryTotals,
      riesgo: resumen.riskDistribution,
      topEtiquetas: resumen.topTags.slice(0, 8),
      rankingCamaras: resumen.cameraRanking.slice(0, 6).map((c: any) => ({
        nombre: c.nombre,
        eventos: c.eventos,
        horaPico: c.peakHour,
        falsasAlarmasPct: c.falseAlarmRate,
        storageGB: c.storageGB,
        tip: c.calibrationTip,
      })),
      prediccionManana: {
        fecha: prediccion.targetDate,
        dia: prediccion.targetDayName,
        confianza: prediccion.confidence,
        diasHistorial: prediccion.historyDaysCount,
        totalEsperado: prediccion.totalExpectedTomorrow,
        horaPico: prediccion.peakHour,
        ventanaPico: prediccion.peakWindow,
        ventanaTranquila: prediccion.quietWindow,
        porCamara: prediccion.cameraForecast.slice(0, 5),
      },
      anomaliasHoy: prediccion.todayAnomalies.slice(0, 5),
      proyeccionGemini: resumen.storageAndAi.gemini,
    };

    return this.geminiService.interpretarMetricas(compactPayload, reqUserId);
  }

  /**
   * Fase 3: Enviar resumen predictivo para mañana por Telegram vía DvrAuditService.
   */
  async enviarBriefingPredictivoTelegram(ownerUserId?: number, bypassCooldown = false) {
    const prediccion = await this.getPrediccion(ownerUserId || 0, 'ADMIN', { excludeFalseAlarms: true });
    if (prediccion.confidence === 'insuficiente') {
      return {
        sentTelegram: false,
        skipped: true,
        reason: `Historial insuficiente (${prediccion.historyDaysCount} días; se requieren al menos 3).`,
      };
    }

    const peakWinTxt = prediccion.peakWindow
      ? `${prediccion.peakWindow.label} (~${prediccion.peakWindow.lowTotal}–${prediccion.peakWindow.highTotal} eventos)`
      : 'Sin pico relevante';
    const peakHourTxt = prediccion.peakHour
      ? `${prediccion.peakHour.label} (~${prediccion.peakHour.expected} eventos)`
      : 'N/A';
    const topCam = prediccion.cameraForecast[0];
    const camTxt = topCam
      ? ` Cámara principal: ${topCam.nombre} (~${topCam.totalExpectedTomorrow} eventos).`
      : '';

    const message = `Pronóstico de actividad para mañana ${prediccion.targetDayName} (${prediccion.targetDate}): total estimado ~${prediccion.totalExpectedTomorrow} eventos (confianza ${prediccion.confidence}). Ventana pico: ${peakWinTxt}. Hora pico: ${peakHourTxt}.${camTxt}`;

    const res = await this.dvrAuditService.dispatchAlert({
      cooldownKey: `METRICS_BRIEFING:${prediccion.targetDate}`,
      severity: 'INFO',
      type: 'PREDICTIVE_DAILY_BRIEFING',
      ownerUserId,
      message,
      details: {
        targetDate: prediccion.targetDate,
        confidence: prediccion.confidence,
        totalExpectedTomorrow: prediccion.totalExpectedTomorrow,
        peakWindow: prediccion.peakWindow,
      },
      bypassCooldown,
    });

    return {
      sentTelegram: res.sentTelegram,
      skipped: false,
      telegramConfigured: this.dvrAuditService.isTelegramConfigured(),
      message,
    };
  }

  /**
   * Cron nocturno (21:00): envía resumen predictivo del día siguiente si está habilitado en .env.
   */
  @Cron('0 21 * * *')
  async handleNightlyForecastBriefingCron() {
    const enabled = (process.env.METRICS_TELEGRAM_BRIEFING_ENABLED || 'false').toLowerCase() === 'true';
    if (!enabled || !this.dvrAuditService.isTelegramConfigured()) return;

    try {
      const res = await this.enviarBriefingPredictivoTelegram(undefined, false);
      if (res.sentTelegram) {
        this.logger.log('Resumen predictivo nocturno enviado a Telegram.');
      }
    } catch (err) {
      this.logger.warn(`Error en cron de resumen predictivo: ${(err as Error).message}`);
    }
  }

  /**
   * Cron horario (minuto 15): vigila anomalías severas en la última hora completada.
   */
  @Cron('15 * * * *')
  async handleHourlyAnomalyCheckCron() {
    const enabled = (process.env.METRICS_ANOMALY_ALERTS_ENABLED || 'false').toLowerCase() === 'true';
    if (!enabled || !this.dvrAuditService.isTelegramConfigured()) return;

    try {
      const now = new Date();
      const targetHour = now.getHours() - 1;
      if (targetHour < 0) return;

      const prediccion = await this.getPrediccion(0, 'ADMIN', { excludeFalseAlarms: true });
      if (prediccion.confidence === 'insuficiente') return;

      const severe = prediccion.todayAnomalies.find(
        (a: any) => a.hour === targetHour && a.severity === 'severe',
      );
      if (!severe) return;

      await this.dvrAuditService.dispatchAlert({
        cooldownKey: `METRICS_ANOMALY:${prediccion.todayDate}:${targetHour}`,
        severity: 'WARNING',
        type: 'ACTIVITY_ANOMALY_DETECTED',
        message: `Pico anómalo detectado hoy en la franja ${severe.label}: ${severe.actual} eventos reales frente a ${severe.expected} esperados (+${severe.ratioPercent}%, z=${severe.zScore}).`,
        details: severe,
      });
    } catch (err) {
      this.logger.warn(`Error en cron de anomalías horarias: ${(err as Error).message}`);
    }
  }
}
