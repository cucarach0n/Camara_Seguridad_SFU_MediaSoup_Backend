import { Injectable, Logger, ForbiddenException, NotFoundException } from '@nestjs/common';
import { InjectRepository } from '@nestjs/typeorm';
import { Repository } from 'typeorm';
import * as fs from 'fs';
import * as path from 'path';
import { DeteccionIa, CategoriaDeteccion } from './entities/deteccion-ia.entity';
import { Grabacion } from '../grabaciones/entities/grabacion.entity';

export interface IncomingAiDetectionPayload {
  eventKey: string;
  isUpdate: boolean;
  cameraId: string;
  label: string;
  category: CategoriaDeteccion;
  confidence: number;
  count: number;
  bboxes: Array<[number, number, number, number]>;
  detectedAt: string;
  endedAt?: string;
  snapshotBase64?: string;
}

@Injectable()
export class DeteccionesService {
  private readonly logger = new Logger(DeteccionesService.name);
  private readonly snapshotsBaseDir = path.join(__dirname, '..', '..', 'recordings', 'snapshots');

  // Mapa temporal para actualizar el mismo episodio en BD cuando llega isUpdate=true
  private activeEventIds = new Map<string, { id: number; ts: number }>();

  constructor(
    @InjectRepository(DeteccionIa)
    private repo: Repository<DeteccionIa>,
    @InjectRepository(Grabacion)
    private grabacionesRepo: Repository<Grabacion>,
  ) {}

  private saveSnapshot(cameraId: string, label: string, detectedAt: Date, base64?: string): string | null {
    if (!base64) return null;
    try {
      const dateStr = `${detectedAt.getFullYear()}-${String(detectedAt.getMonth() + 1).padStart(2, '0')}-${String(detectedAt.getDate()).padStart(2, '0')}`;
      const dirPath = path.join(this.snapshotsBaseDir, dateStr);
      if (!fs.existsSync(dirPath)) {
        fs.mkdirSync(dirPath, { recursive: true });
      }
      const safeLabel = label.replace(/[^a-z0-9_-]/gi, '').slice(0, 24) || 'obj';
      const fileName = `det_${cameraId}_${detectedAt.getTime()}_${safeLabel}.jpg`;
      const fullPath = path.join(dirPath, fileName);
      fs.writeFileSync(fullPath, Buffer.from(base64, 'base64'));
      return `snapshots/${dateStr}/${fileName}`;
    } catch (err) {
      this.logger.warn(`No se pudo guardar snapshot IA: ${(err as Error).message}`);
      return null;
    }
  }

  private pruneOldEventKeys() {
    const cutoff = Date.now() - 10 * 60 * 1000;
    for (const [k, v] of this.activeEventIds.entries()) {
      if (v.ts < cutoff) this.activeEventIds.delete(k);
    }
  }

  async registrarOActualizarDesdeGateway(
    userId: number,
    transmisionId: number,
    payload: IncomingAiDetectionPayload,
  ): Promise<DeteccionIa> {
    this.pruneOldEventKeys();

    const detectedAt = payload.detectedAt ? new Date(payload.detectedAt) : new Date();
    const endedAt = payload.endedAt ? new Date(payload.endedAt) : detectedAt;
    const bboxJson = Array.isArray(payload.bboxes) ? JSON.stringify(payload.bboxes) : null;
    const categoria: CategoriaDeteccion = ['persona', 'animal', 'vehiculo', 'otro'].includes(payload.category)
      ? payload.category
      : 'otro';

    const cached = payload.eventKey ? this.activeEventIds.get(payload.eventKey) : undefined;
    if (cached && payload.isUpdate) {
      const existing = await this.repo.findOne({ where: { id: cached.id } });
      if (existing) {
        existing.fin_en = endedAt;
        existing.confianza = Math.max(Number(existing.confianza), Number(payload.confidence || 0));
        existing.cantidad = Math.max(Number(existing.cantidad), Number(payload.count || 1));
        if (bboxJson) existing.bbox_json = bboxJson;
        if (payload.snapshotBase64 && !existing.snapshot_ruta) {
          existing.snapshot_ruta = this.saveSnapshot(String(transmisionId), payload.label, detectedAt, payload.snapshotBase64);
        }
        this.activeEventIds.delete(payload.eventKey);
        return this.repo.save(existing);
      }
    }

    const snapshotRuta = this.saveSnapshot(String(transmisionId), payload.label, detectedAt, payload.snapshotBase64);
    const entity = this.repo.create({
      user_id: userId,
      transmision_id: transmisionId,
      grabacion_id: null,
      clase: String(payload.label || 'unknown').slice(0, 50),
      categoria,
      confianza: Number((payload.confidence || 0).toFixed(3)),
      cantidad: Math.max(1, Math.round(Number(payload.count) || 1)),
      bbox_json: bboxJson,
      snapshot_ruta: snapshotRuta,
      detectado_en: detectedAt,
      fin_en: endedAt,
      segundo_offset: null,
    });

    const saved = await this.repo.save(entity);
    if (payload.eventKey && !payload.isUpdate) {
      this.activeEventIds.set(payload.eventKey, { id: Number(saved.id), ts: Date.now() });
    }
    return saved;
  }

  /**
   * Vincula detecciones ocurridas durante el intervalo de una grabación MP4 recién registrada.
   */
  async vincularConGrabacion(
    transmisionId: number,
    grabacionId: number,
    inicioGrabacion: Date,
    duracionSegundos: number,
  ): Promise<number> {
    if (!transmisionId || !grabacionId || !inicioGrabacion) return 0;
    const dur = Math.max(1, duracionSegundos || 900);
    const finGrabacion = new Date(inicioGrabacion.getTime() + (dur + 2) * 1000);

    try {
      const result: any = await this.repo.manager.query(
        `UPDATE detecciones_ia
         SET grabacion_id = ?,
             segundo_offset = GREATEST(0, TIMESTAMPDIFF(SECOND, ?, detectado_en))
         WHERE transmision_id = ?
           AND grabacion_id IS NULL
           AND detectado_en >= ?
           AND detectado_en <= ?`,
        [grabacionId, inicioGrabacion, transmisionId, inicioGrabacion, finGrabacion],
      );
      const affected = Number(result?.affectedRows || 0);
      if (affected > 0) {
        this.logger.log(`Vinculadas ${affected} detecciones IA con grabación #${grabacionId} (cámara ${transmisionId})`);
      }
      return affected;
    } catch (err) {
      this.logger.warn(`Error vinculando detecciones con grabación #${grabacionId}: ${(err as Error).message}`);
      return 0;
    }
  }

  private serializeDeteccion(d: DeteccionIa) {
    let bboxes: Array<[number, number, number, number]> = [];
    if (d.bbox_json) {
      try {
        const parsed = JSON.parse(d.bbox_json);
        if (Array.isArray(parsed)) bboxes = parsed;
      } catch {
        bboxes = [];
      }
    }
    return {
      id: Number(d.id),
      user_id: d.user_id,
      transmision_id: d.transmision_id,
      transmision_nombre: d.transmision?.nombre || null,
      grabacion_id: d.grabacion_id,
      clase: d.clase,
      categoria: d.categoria,
      confianza: Number(d.confianza),
      cantidad: d.cantidad,
      bboxes,
      snapshot_ruta: d.snapshot_ruta,
      detectado_en: d.detectado_en,
      fin_en: d.fin_en,
      segundo_offset: d.segundo_offset,
    };
  }

  async listar(
    userId: number,
    rol: string,
    filtros: { fecha?: string; transmisionId?: number; categoria?: string; clase?: string; limit?: number },
  ) {
    const qb = this.repo
      .createQueryBuilder('d')
      .leftJoinAndSelect('d.transmision', 't')
      .orderBy('d.detectado_en', 'ASC');

    if (rol !== 'ADMIN') {
      qb.andWhere('d.user_id = :userId', { userId });
    }

    if (filtros.fecha && /^\d{4}-\d{2}-\d{2}$/.test(filtros.fecha)) {
      qb.andWhere('d.detectado_en >= :inicio AND d.detectado_en <= :fin', {
        inicio: `${filtros.fecha} 00:00:00`,
        fin: `${filtros.fecha} 23:59:59`,
      });
    }

    if (filtros.transmisionId) {
      qb.andWhere('d.transmision_id = :tId', { tId: filtros.transmisionId });
    }

    if (filtros.categoria && ['persona', 'animal', 'vehiculo', 'otro'].includes(filtros.categoria)) {
      qb.andWhere('d.categoria = :cat', { cat: filtros.categoria });
    }

    if (filtros.clase) {
      qb.andWhere('d.clase = :clase', { clase: filtros.clase });
    }

    const limit = Math.min(1000, Math.max(1, Number(filtros.limit) || 500));
    qb.take(limit);

    const rows = await qb.getMany();
    return rows.map((r) => this.serializeDeteccion(r));
  }

  async listarPorGrabacion(grabacionId: number, userId: number, rol: string) {
    const grab = await this.grabacionesRepo.findOne({ where: { id: grabacionId } });
    if (!grab) throw new NotFoundException(`Grabación ${grabacionId} no encontrada`);
    if (rol !== 'ADMIN' && grab.user_id !== userId) {
      throw new ForbiddenException('No tienes permiso sobre esta grabación');
    }

    const qb = this.repo
      .createQueryBuilder('d')
      .leftJoinAndSelect('d.transmision', 't')
      .where('d.grabacion_id = :grabacionId', { grabacionId })
      .orderBy('d.detectado_en', 'ASC');

    let rows = await qb.getMany();

    // Respaldo por ventana temporal si alguna detección cayó en el tramo antes de vincularse
    if (rows.length === 0 && grab.transmision_id && grab.creado_en) {
      const start = new Date(grab.creado_en);
      const dur = Math.max(1, grab.duracion_segundos || 900);
      const end = new Date(start.getTime() + (dur + 2) * 1000);
      rows = await this.repo
        .createQueryBuilder('d')
        .leftJoinAndSelect('d.transmision', 't')
        .where('d.transmision_id = :tId', { tId: grab.transmision_id })
        .andWhere('d.detectado_en >= :start AND d.detectado_en <= :end', { start, end })
        .orderBy('d.detectado_en', 'ASC')
        .getMany();

      for (const r of rows) {
        if (r.segundo_offset === null || r.segundo_offset === undefined) {
          r.segundo_offset = Math.max(0, Math.floor((new Date(r.detectado_en).getTime() - start.getTime()) / 1000));
        }
      }
    }

    return rows.map((r) => this.serializeDeteccion(r));
  }
}
