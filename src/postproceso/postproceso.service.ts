import { Injectable, Logger, NotFoundException, BadRequestException } from '@nestjs/common';
import { Cron, CronExpression } from '@nestjs/schedule';
import { InjectRepository } from '@nestjs/typeorm';
import { Repository } from 'typeorm';
import * as fs from 'fs';
import { PostprocesoJob } from './entities/postproceso-job.entity';
import { Grabacion } from '../grabaciones/entities/grabacion.entity';
import { DeteccionIa } from '../detecciones/entities/deteccion-ia.entity';
import {
  DeteccionesService,
  PostprocesoDetectionInput,
} from '../detecciones/detecciones.service';
import { LogsService } from '../logs/logs.service';
import {
  buildCameraDateRelativeDir,
  extractDriveFileId,
  resolveRecordingPath,
} from '../recording/storage-path.util';

export interface ClaimJobsDto {
  workerId?: string;
  pipeline?: string;
  modeloVersion?: string;
  limit?: number;
  fecha?: string;
  desde?: string;
  hasta?: string;
  transmisionId?: number;
  soloSubidosDrive?: boolean;
  leaseMinutes?: number;
  order?: 'ASC' | 'DESC';
}

export interface HeartbeatDto {
  workerId?: string;
  progresoPct?: number;
  framesProcesados?: number;
  leaseMinutes?: number;
}

export interface SubmitResultsDto {
  workerId?: string;
  modeloDetector?: string;
  modeloSemantico?: string;
  modeloVersion?: string;
  estrategiaFusion?: 'merge' | 'replace' | 'append';
  sobrescribirSemantico?: boolean;
  finalizar?: boolean;
  resumenClip?: string | null;
  metricas?: {
    gpu?: string;
    cuantizacion?: string;
    fpsEfectivo?: number;
    framesProcesados?: number;
    episodiosAnalizados?: number;
    duracionMs?: number;
  };
  detecciones?: PostprocesoDetectionInput[];
}

export interface FailJobDto {
  workerId?: string;
  errorMsg?: string;
  reintentable?: boolean;
}

export interface RequeueJobsDto {
  pipeline?: string;
  fecha?: string;
  transmisionId?: number;
  grabacionId?: number;
  soloErrores?: boolean;
}

@Injectable()
export class PostprocesoService {
  private readonly logger = new Logger(PostprocesoService.name);
  private readonly MAX_ATTEMPTS = 3;
  private readonly DEFAULT_PIPELINE = 'qwen25vl_3b';
  private readonly DEFAULT_CLASSES = [
    'person',
    'dog',
    'cat',
    'car',
    'motorcycle',
    'bus',
    'truck',
    'bicycle',
  ];

  constructor(
    @InjectRepository(PostprocesoJob)
    private jobsRepo: Repository<PostprocesoJob>,
    @InjectRepository(Grabacion)
    private grabacionesRepo: Repository<Grabacion>,
    @InjectRepository(DeteccionIa)
    private deteccionesRepo: Repository<DeteccionIa>,
    private deteccionesService: DeteccionesService,
    private logsService: LogsService,
  ) {}

  /**
   * Libera automáticamente jobs cuyo worker de Colab se desconectó sin finalizar (lease vencido).
   */
  @Cron(CronExpression.EVERY_5_MINUTES)
  async releaseExpiredLeases(): Promise<{ requeued: number; failed: number }> {
    const now = new Date();
    const expired = await this.jobsRepo
      .createQueryBuilder('pj')
      .where("pj.estado = 'procesando'")
      .andWhere('pj.locked_until IS NOT NULL')
      .andWhere('pj.locked_until < :now', { now })
      .getMany();

    if (expired.length === 0) return { requeued: 0, failed: 0 };

    let requeued = 0;
    let failed = 0;

    for (const job of expired) {
      if (Number(job.intentos) < this.MAX_ATTEMPTS) {
        await this.jobsRepo.update(job.id, {
          estado: 'pendiente',
          locked_until: null,
          worker_id: null,
          error_msg: 'Lease expirado; re-encolado automáticamente',
        });
        requeued++;
      } else {
        await this.jobsRepo.update(job.id, {
          estado: 'error',
          locked_until: null,
          finalizado_en: now,
          error_msg: `Lease expirado tras ${job.intentos} intentos (worker desconectado)`,
        });
        failed++;
      }
    }

    if (requeued > 0 || failed > 0) {
      this.logger.warn(
        `Leases vencidos procesados: ${requeued} re-encolado(s), ${failed} marcado(s) como error.`,
      );
    }
    return { requeued, failed };
  }

  private buildDriveRelativePath(grab: Grabacion): string {
    const cleanRelDir = String(grab.ruta_archivo || '')
      .replace(/\\/g, '/')
      .replace(/^\/+|\/+$/g, '');
    const segments = cleanRelDir.split('/').filter(Boolean);

    if (segments.length >= 2) {
      return `${cleanRelDir}/${grab.nombre_archivo}`;
    }

    const effectiveDate = grab.creado_en ? new Date(grab.creado_en) : new Date();
    const fallbackDir = buildCameraDateRelativeDir(
      grab.usuario?.username,
      grab.user_id,
      grab.transmision?.nombre || grab.camara_nombre,
      grab.transmision_id,
      effectiveDate,
    );
    return `${fallbackDir}/${grab.nombre_archivo}`;
  }

  private parseCameraClasses(raw: string | null | undefined): string[] {
    if (!raw || !raw.trim()) return [...this.DEFAULT_CLASSES];
    const parsed = raw
      .split(',')
      .map((s) => s.trim().toLowerCase())
      .filter(Boolean);
    return parsed.length > 0 ? parsed : [...this.DEFAULT_CLASSES];
  }

  private async getExistingDetectionsSummary(grab: Grabacion) {
    const baseMs = grab.creado_en ? new Date(grab.creado_en).getTime() : Date.now();
    const durSec = Math.max(1, Number(grab.duracion_segundos) || 900);
    const windowStart = new Date(baseMs - 2000);
    const windowEnd = new Date(baseMs + (durSec + 5) * 1000);

    const qb = this.deteccionesRepo
      .createQueryBuilder('d')
      .select([
        'd.id',
        'd.clase',
        'd.categoria',
        'd.confianza',
        'd.segundo_offset',
        'd.detectado_en',
        'd.origen',
        'd.gemini_estado',
        'd.gemini_resumen',
      ])
      .where('d.grabacion_id = :grabId', { grabId: grab.id });

    if (grab.transmision_id) {
      qb.orWhere(
        '(d.grabacion_id IS NULL AND d.transmision_id = :tId AND d.detectado_en >= :wStart AND d.detectado_en <= :wEnd)',
        { tId: grab.transmision_id, wStart: windowStart, wEnd: windowEnd },
      );
    }

    const rows = await qb.orderBy('d.detectado_en', 'ASC').getMany();

    return rows.map((r) => {
      const offset =
        r.segundo_offset !== null && r.segundo_offset !== undefined
          ? Number(r.segundo_offset)
          : Math.max(0, Math.round((new Date(r.detectado_en).getTime() - baseMs) / 1000));
      return {
        id: Number(r.id),
        clase: r.clase,
        categoria: r.categoria,
        segundoOffset: offset,
        confianza: Number(r.confianza),
        origen: r.origen || 'gateway_rt',
        tieneResumenSemantico: r.gemini_estado === 'procesado' && Boolean(r.gemini_resumen?.trim()),
      };
    });
  }

  /**
   * Reclama atómicamente de 1 a 5 grabaciones pendientes para un worker de Colab.
   */
  async claimJobs(dto: ClaimJobsDto = {}) {
    await this.releaseExpiredLeases();

    const pipeline = String(dto.pipeline || this.DEFAULT_PIPELINE).trim().slice(0, 64) || this.DEFAULT_PIPELINE;
    const workerId = String(dto.workerId || 'colab-worker').trim().slice(0, 100);
    const modeloVersion = dto.modeloVersion ? String(dto.modeloVersion).trim().slice(0, 100) : 'Qwen2.5-VL-3B-Instruct';
    const limit = Math.min(5, Math.max(1, Number(dto.limit) || 1));
    const leaseMinutes = Math.min(60, Math.max(5, Number(dto.leaseMinutes) || 20));
    const soloSubidosDrive = dto.soloSubidosDrive !== false;
    const order = dto.order === 'ASC' ? 'ASC' : 'DESC';

    const qb = this.grabacionesRepo
      .createQueryBuilder('g')
      .leftJoinAndSelect('g.transmision', 't')
      .leftJoinAndSelect('g.usuario', 'u')
      .leftJoin(
        PostprocesoJob,
        'pj',
        'pj.grabacion_id = g.id AND pj.pipeline = :pipeline',
        { pipeline },
      )
      .where('(pj.id IS NULL OR (pj.estado = :pendiente AND pj.intentos < :maxAttempts))', {
        pendiente: 'pendiente',
        maxAttempts: this.MAX_ATTEMPTS,
      })
      .andWhere('(g.tamanio_bytes IS NULL OR g.tamanio_bytes >= 1024)')
      .orderBy('g.creado_en', order)
      .take(limit * 3); // margen ante competencia entre workers

    if (soloSubidosDrive) {
      qb.andWhere('g.subido_drive = 1');
    }

    if (dto.fecha && /^\d{4}-\d{2}-\d{2}$/.test(dto.fecha)) {
      qb.andWhere('g.creado_en >= :inicio AND g.creado_en <= :fin', {
        inicio: `${dto.fecha} 00:00:00`,
        fin: `${dto.fecha} 23:59:59`,
      });
    } else {
      if (dto.desde && /^\d{4}-\d{2}-\d{2}$/.test(dto.desde)) {
        qb.andWhere('g.creado_en >= :desde', { desde: `${dto.desde} 00:00:00` });
      }
      if (dto.hasta && /^\d{4}-\d{2}-\d{2}$/.test(dto.hasta)) {
        qb.andWhere('g.creado_en <= :hasta', { hasta: `${dto.hasta} 23:59:59` });
      }
    }

    if (dto.transmisionId) {
      qb.andWhere('g.transmision_id = :tId', { tId: Number(dto.transmisionId) });
    }

    const candidates = await qb.getMany();
    const claimed: Array<Record<string, any>> = [];
    const now = new Date();
    const leaseExpiresAt = new Date(now.getTime() + leaseMinutes * 60 * 1000);

    for (const grab of candidates) {
      if (claimed.length >= limit) break;

      let job = await this.jobsRepo.findOne({
        where: { grabacion_id: grab.id, pipeline },
      });

      if (!job) {
        try {
          const created = this.jobsRepo.create({
            grabacion_id: grab.id,
            pipeline,
            modelo_version: modeloVersion,
            estado: 'procesando',
            worker_id: workerId,
            intentos: 1,
            progreso_pct: 0,
            locked_until: leaseExpiresAt,
            iniciado_en: now,
            error_msg: null,
          });
          job = await this.jobsRepo.save(created);
        } catch {
          // Otro worker reclamó exactamente el mismo (grabacion_id, pipeline) simultáneamente
          continue;
        }
      } else {
        if (job.estado !== 'pendiente' || Number(job.intentos) >= this.MAX_ATTEMPTS) {
          continue;
        }
        const updateRes = await this.jobsRepo
          .createQueryBuilder()
          .update(PostprocesoJob)
          .set({
            estado: 'procesando',
            worker_id: workerId,
            modelo_version: modeloVersion,
            intentos: () => 'intentos + 1',
            progreso_pct: 0,
            locked_until: leaseExpiresAt,
            iniciado_en: now,
            error_msg: null,
          })
          .where('id = :id AND estado = :pendiente', { id: job.id, pendiente: 'pendiente' })
          .execute();

        if (!updateRes.affected) {
          continue;
        }
        job = (await this.jobsRepo.findOne({ where: { id: job.id } })) || job;
      }

      const driveFileId = extractDriveFileId(grab.url_drive);
      const driveRelativePath = this.buildDriveRelativePath(grab);
      const deteccionesExistentes = await this.getExistingDetectionsSummary(grab);
      const cameraClasses = this.parseCameraClasses(grab.transmision?.ia_clases);
      const confianzaMin = grab.transmision?.ia_confianza_min
        ? Number(grab.transmision.ia_confianza_min)
        : 0.45;

      claimed.push({
        jobId: Number(job.id),
        pipeline: job.pipeline,
        intento: Number(job.intentos),
        grabacionId: Number(grab.id),
        transmisionId: grab.transmision_id ? Number(grab.transmision_id) : null,
        userId: Number(grab.user_id),
        camaraNombre: grab.transmision?.nombre || grab.camara_nombre || 'Transmisión Web',
        creadoEn: grab.creado_en,
        duracionSegundos: grab.duracion_segundos ? Number(grab.duracion_segundos) : null,
        tamanioBytes: grab.tamanio_bytes ? Number(grab.tamanio_bytes) : null,
        video: {
          nombreArchivo: grab.nombre_archivo,
          subidoDrive: Number(grab.subido_drive) === 1,
          driveFileId,
          driveUrl: grab.url_drive || null,
          driveRelativePath,
          downloadPath: `/api/postproceso/videos/${grab.id}/download`,
        },
        deteccionesExistentes,
        config: {
          clases: cameraClasses,
          confianzaMin,
          fpsMuestreo: 2,
          estrategiaFusion: 'merge',
        },
        leaseExpiresAt: leaseExpiresAt.toISOString(),
      });
    }

    return {
      pipeline,
      count: claimed.length,
      jobs: claimed,
    };
  }

  async heartbeat(jobId: number, dto: HeartbeatDto = {}) {
    const job = await this.jobsRepo.findOne({ where: { id: jobId } });
    if (!job) throw new NotFoundException(`Job ${jobId} no encontrado`);

    if (job.estado !== 'procesando') {
      return {
        jobId: Number(job.id),
        estado: job.estado,
        renewed: false,
      };
    }

    const leaseMinutes = Math.min(60, Math.max(5, Number(dto.leaseMinutes) || 20));
    const leaseExpiresAt = new Date(Date.now() + leaseMinutes * 60 * 1000);
    const patch: Partial<PostprocesoJob> = {
      locked_until: leaseExpiresAt,
    };

    if (dto.progresoPct !== undefined && dto.progresoPct !== null) {
      patch.progreso_pct = Math.min(99, Math.max(0, Math.round(Number(dto.progresoPct))));
    }
    if (dto.framesProcesados !== undefined && dto.framesProcesados !== null) {
      patch.frames_procesados = Math.max(0, Math.round(Number(dto.framesProcesados)));
    }

    await this.jobsRepo.update(job.id, patch);

    return {
      jobId: Number(job.id),
      estado: job.estado,
      renewed: true,
      leaseExpiresAt: leaseExpiresAt.toISOString(),
    };
  }

  async submitResults(jobId: number, dto: SubmitResultsDto = {}) {
    const job = await this.jobsRepo.findOne({ where: { id: jobId } });
    if (!job) throw new NotFoundException(`Job ${jobId} no encontrado`);

    if (job.estado === 'completado') {
      return {
        jobId: Number(job.id),
        grabacionId: Number(job.grabacion_id),
        jobEstado: job.estado,
        idempotent: true,
        creadas: Number(job.detecciones_creadas),
        fusionadas: Number(job.detecciones_fusionadas),
        omitidas: 0,
      };
    }

    const estrategia = ['merge', 'replace', 'append'].includes(String(dto.estrategiaFusion))
      ? (dto.estrategiaFusion as 'merge' | 'replace' | 'append')
      : 'merge';

    const detecciones = Array.isArray(dto.detecciones) ? dto.detecciones : [];
    const finalizar = dto.finalizar !== false;
    const isFirstChunk = Number(job.detecciones_creadas) === 0 && Number(job.detecciones_fusionadas) === 0;

    const batchRes = await this.deteccionesService.registrarLoteDesdePostproceso(detecciones, {
      jobId: Number(job.id),
      grabacionId: Number(job.grabacion_id),
      modeloDetector: dto.modeloDetector || 'yolo11m+bytetrack',
      modeloSemantico: dto.modeloSemantico || 'Qwen2.5-VL-3B-Instruct',
      estrategiaFusion: estrategia,
      sobrescribirSemantico: Boolean(dto.sobrescribirSemantico),
      reemplazarPrevias: isFirstChunk,
    });

    const totalCreadas = Number(job.detecciones_creadas || 0) + batchRes.creadas;
    const totalFusionadas = Number(job.detecciones_fusionadas || 0) + batchRes.fusionadas;
    const now = new Date();

    const updatePatch: Partial<PostprocesoJob> = {
      detecciones_creadas: totalCreadas,
      detecciones_fusionadas: totalFusionadas,
      error_msg: null,
    };

    const resolvedModelVersion =
      dto.modeloVersion ||
      (dto.modeloDetector && dto.modeloSemantico
        ? `${dto.modeloDetector} + ${dto.modeloSemantico}`
        : dto.modeloSemantico || job.modelo_version);

    if (resolvedModelVersion) {
      updatePatch.modelo_version = String(resolvedModelVersion).slice(0, 100);
    }
    if (dto.metricas?.framesProcesados !== undefined) {
      updatePatch.frames_procesados = Math.max(0, Math.round(Number(dto.metricas.framesProcesados)));
    }
    if (dto.metricas?.duracionMs !== undefined) {
      updatePatch.duracion_ms = Math.max(0, Math.round(Number(dto.metricas.duracionMs)));
    }
    if (dto.resumenClip !== undefined && dto.resumenClip !== null) {
      updatePatch.resumen_clip = String(dto.resumenClip).trim() || null;
    }

    if (finalizar) {
      updatePatch.estado = 'completado';
      updatePatch.progreso_pct = 100;
      updatePatch.locked_until = null;
      updatePatch.finalizado_en = now;
    } else {
      updatePatch.locked_until = new Date(now.getTime() + 20 * 60 * 1000);
    }

    await this.jobsRepo.update(job.id, updatePatch);

    if (finalizar) {
      await this.logsService
        .info(
          'POSTPROCESO',
          `Colab (${job.worker_id || 'worker'}) completó grabación #${job.grabacion_id} [${job.pipeline}]: +${totalCreadas} nuevas, ${totalFusionadas} fusionadas (${updatePatch.duracion_ms ? Math.round(updatePatch.duracion_ms / 1000) + 's' : 'N/A'})`,
          String(job.grabacion_id),
        )
        .catch(() => {});
    }

    return {
      jobId: Number(job.id),
      grabacionId: Number(job.grabacion_id),
      jobEstado: finalizar ? 'completado' : 'procesando',
      creadas: batchRes.creadas,
      fusionadas: batchRes.fusionadas,
      omitidas: batchRes.omitidas,
      totalCreadas,
      totalFusionadas,
    };
  }

  async markFailed(jobId: number, dto: FailJobDto = {}) {
    const job = await this.jobsRepo.findOne({ where: { id: jobId } });
    if (!job) throw new NotFoundException(`Job ${jobId} no encontrado`);

    const errMsg = String(dto.errorMsg || 'Error no especificado en worker').slice(0, 500);
    const reintentable = dto.reintentable !== false;
    const canRetry = reintentable && Number(job.intentos) < this.MAX_ATTEMPTS;
    const now = new Date();

    await this.jobsRepo.update(job.id, {
      estado: canRetry ? 'pendiente' : 'error',
      locked_until: null,
      error_msg: errMsg,
      finalizado_en: canRetry ? null : now,
    });

    await this.logsService
      .warning(
        'POSTPROCESO',
        `Fallo en job #${job.id} (grabación #${job.grabacion_id}, intento ${job.intentos}/${this.MAX_ATTEMPTS}, reintentar=${canRetry}): ${errMsg}`,
        String(job.grabacion_id),
      )
      .catch(() => {});

    return {
      jobId: Number(job.id),
      estado: canRetry ? 'pendiente' : 'error',
      intentos: Number(job.intentos),
      reintentable: canRetry,
    };
  }

  async getVideoDownloadTarget(grabacionId: number) {
    const grab = await this.grabacionesRepo.findOne({
      where: { id: grabacionId },
      select: {
        id: true,
        nombre_archivo: true,
        ruta_archivo: true,
        url_drive: true,
        tamanio_bytes: true,
      },
    });
    if (!grab) throw new NotFoundException(`Grabación ${grabacionId} no encontrada`);

    let localPath: string | null = null;
    if (grab.ruta_archivo && grab.nombre_archivo) {
      try {
        const candidate = resolveRecordingPath(grab.ruta_archivo, grab.nombre_archivo);
        const st = await fs.promises.stat(candidate).catch(() => null);
        if (st && st.isFile()) {
          localPath = candidate;
        }
      } catch {
        localPath = null;
      }
    }

    return {
      grabacionId: Number(grab.id),
      fileName: grab.nombre_archivo,
      tamanioBytes: grab.tamanio_bytes ? Number(grab.tamanio_bytes) : null,
      localPath,
      driveFileId: extractDriveFileId(grab.url_drive),
    };
  }

  async getStats(pipeline?: string) {
    const targetPipeline = (pipeline || this.DEFAULT_PIPELINE).trim();

    const [totalGrabaciones, totalEnDrive, estadoRows, sinJobRow] = await Promise.all([
      this.grabacionesRepo.count(),
      this.grabacionesRepo.count({ where: { subido_drive: 1 } }),
      this.jobsRepo
        .createQueryBuilder('pj')
        .select('pj.estado', 'estado')
        .addSelect('COUNT(*)', 'cantidad')
        .addSelect('COALESCE(SUM(pj.detecciones_creadas), 0)', 'creadas')
        .addSelect('COALESCE(SUM(pj.detecciones_fusionadas), 0)', 'fusionadas')
        .where('pj.pipeline = :pipeline', { pipeline: targetPipeline })
        .groupBy('pj.estado')
        .getRawMany<{ estado: string; cantidad: string; creadas: string; fusionadas: string }>(),
      this.grabacionesRepo
        .createQueryBuilder('g')
        .leftJoin(PostprocesoJob, 'pj', 'pj.grabacion_id = g.id AND pj.pipeline = :pipeline', {
          pipeline: targetPipeline,
        })
        .select('COUNT(*)', 'pendientesSinJob')
        .where('pj.id IS NULL')
        .andWhere('g.subido_drive = 1')
        .getRawOne<{ pendientesSinJob: string }>(),
    ]);

    const byEstado: Record<string, number> = {
      pendiente: 0,
      procesando: 0,
      completado: 0,
      error: 0,
    };
    let totalDetCreadas = 0;
    let totalDetFusionadas = 0;

    for (const r of estadoRows) {
      byEstado[r.estado] = Number(r.cantidad) || 0;
      totalDetCreadas += Number(r.creadas) || 0;
      totalDetFusionadas += Number(r.fusionadas) || 0;
    }

    const pendientesSinJob = Number(sinJobRow?.pendientesSinJob || 0);

    return {
      pipeline: targetPipeline,
      totalGrabaciones,
      totalEnDrive,
      pendientesPorProcesar: pendientesSinJob + byEstado.pendiente,
      enProceso: byEstado.procesando,
      completados: byEstado.completado,
      errores: byEstado.error,
      deteccionesCreadas: totalDetCreadas,
      deteccionesFusionadas: totalDetFusionadas,
    };
  }

  async requeueJobs(dto: RequeueJobsDto = {}) {
    const pipeline = String(dto.pipeline || this.DEFAULT_PIPELINE).trim().slice(0, 64);

    if (!dto.grabacionId && !dto.fecha && !dto.transmisionId && !dto.soloErrores) {
      throw new BadRequestException(
        'Especifica al menos un filtro: grabacionId, fecha (YYYY-MM-DD), transmisionId o soloErrores=true',
      );
    }

    const qb = this.jobsRepo
      .createQueryBuilder('pj')
      .innerJoin(Grabacion, 'g', 'g.id = pj.grabacion_id')
      .select('pj.id', 'id')
      .where('pj.pipeline = :pipeline', { pipeline });

    if (dto.grabacionId) {
      qb.andWhere('pj.grabacion_id = :grabId', { grabId: Number(dto.grabacionId) });
    }
    if (dto.transmisionId) {
      qb.andWhere('g.transmision_id = :tId', { tId: Number(dto.transmisionId) });
    }
    if (dto.fecha && /^\d{4}-\d{2}-\d{2}$/.test(dto.fecha)) {
      qb.andWhere('g.creado_en >= :inicio AND g.creado_en <= :fin', {
        inicio: `${dto.fecha} 00:00:00`,
        fin: `${dto.fecha} 23:59:59`,
      });
    }
    if (dto.soloErrores) {
      qb.andWhere("pj.estado = 'error'");
    }

    const rows = await qb.getRawMany<{ id: string }>();
    const ids = rows.map((r) => Number(r.id)).filter((id) => !isNaN(id));

    if (ids.length === 0) {
      return { pipeline, requeued: 0 };
    }

    await this.jobsRepo
      .createQueryBuilder()
      .update(PostprocesoJob)
      .set({
        estado: 'pendiente',
        intentos: 0,
        progreso_pct: 0,
        locked_until: null,
        worker_id: null,
        error_msg: null,
        finalizado_en: null,
      })
      .whereInIds(ids)
      .execute();

    return { pipeline, requeued: ids.length };
  }
}
