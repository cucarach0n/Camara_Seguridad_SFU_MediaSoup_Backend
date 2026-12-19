import { Injectable, NotFoundException } from '@nestjs/common';
import { InjectRepository } from '@nestjs/typeorm';
import { Repository } from 'typeorm';
import { Grabacion } from './entities/grabacion.entity';
import { GoogleDriveService } from '../google-drive/google-drive.service';
import { extractDriveFileId, resolveRecordingPath } from '../recording/storage-path.util';
import * as fs from 'fs';

@Injectable()
export class GrabacionesService {
  constructor(
    @InjectRepository(Grabacion)
    private repo: Repository<Grabacion>,
    private googleDriveService: GoogleDriveService
  ) { }

  async registrarInicio(data: {
    user_id: number;
    transmision_id: number | null;
    camara_nombre?: string | null;
    nombre_archivo: string;
    ruta_archivo: string;
    creado_en?: Date;
  }): Promise<Grabacion> {
    const grabacion = this.repo.create(data);
    return this.repo.save(grabacion);
  }

  async finalizar(id: number, tamanio_bytes: number, duracion_segundos: number, nombre_archivo?: string) {
    const updateData: any = { tamanio_bytes, duracion_segundos };
    if (nombre_archivo) updateData.nombre_archivo = nombre_archivo;
    await this.repo.update(id, updateData);
  }

  async marcarSubidaDrive(id: number, url_drive: string) {
    await this.repo.update(id, { subido_drive: 1, url_drive });
  }

  async marcarSubidaDrivePorNombre(nombre_archivo: string, url_drive: string) {
    await this.repo.update({ nombre_archivo }, { subido_drive: 1, url_drive });
  }

  async findByFileName(nombre_archivo: string): Promise<Grabacion | null> {
    return this.repo.findOne({ where: { nombre_archivo }, order: { id: 'DESC' } });
  }

  /**
   * Devuelve estadísticas de cola pendiente de Google Drive (últimas 72h) para monitoreo y alertas tempranas.
   */
  async getDriveQueueHealth(): Promise<{ pendingCount: number; oldestPendingMinutes: number }> {
    const minDate = new Date(Date.now() - 72 * 60 * 60 * 1000);
    const row = await this.repo
      .createQueryBuilder('g')
      .select('COUNT(*)', 'cnt')
      .addSelect('MIN(g.creado_en)', 'oldest')
      .where('g.subido_drive = 0')
      .andWhere('g.creado_en >= :minDate', { minDate })
      .getRawOne<{ cnt: string; oldest: string | null }>();

    const pendingCount = Number(row?.cnt || 0);
    let oldestPendingMinutes = 0;
    if (pendingCount > 0 && row?.oldest) {
      const oldestMs = new Date(row.oldest).getTime();
      if (!isNaN(oldestMs)) {
        oldestPendingMinutes = Math.max(0, Math.floor((Date.now() - oldestMs) / 60000));
      }
    }
    return { pendingCount, oldestPendingMinutes };
  }

  /**
   * Obtiene todas las grabaciones de una fecha específica (YYYY-MM-DD) para auditoría de continuidad/SLA.
   */
  async getRecordingsForAuditDay(fecha: string, transmisionId?: number): Promise<Grabacion[]> {
    const qb = this.repo
      .createQueryBuilder('g')
      .select([
        'g.id',
        'g.user_id',
        'g.transmision_id',
        'g.camara_nombre',
        'g.nombre_archivo',
        'g.duracion_segundos',
        'g.tamanio_bytes',
        'g.subido_drive',
        'g.creado_en',
      ])
      .where('g.creado_en >= :inicio AND g.creado_en <= :fin', {
        inicio: `${fecha} 00:00:00`,
        fin: `${fecha} 23:59:59`,
      })
      .orderBy('g.creado_en', 'ASC');

    if (transmisionId) {
      qb.andWhere('g.transmision_id = :transmisionId', { transmisionId });
    }
    return qb.getMany();
  }

  /**
   * Verifica si un video local ya cuenta con respaldo confirmado en Google Drive (subido_drive = 1)
   * antes de permitir que DvrCleanerService lo elimine del disco local.
   */
  async isVideoSafeToPurge(nombre_archivo: string): Promise<{ safe: boolean; reason: string }> {
    const grab = await this.repo.findOne({
      where: { nombre_archivo },
      order: { id: 'DESC' },
      select: { id: true, subido_drive: true, url_drive: true },
    });

    if (!grab) {
      return { safe: false, reason: 'not_indexed_yet' };
    }
    if (Number(grab.subido_drive) === 1) {
      return { safe: true, reason: 'backed_up_drive' };
    }
    return { safe: false, reason: 'pending_drive_upload' };
  }

  /**
   * Devuelve el conjunto de nombres de archivo que ya están respaldados en Google Drive (subido_drive = 1),
   * útil para priorizar purgas de emergencia sin consultas N+1.
   */
  async getUploadedVideoNames(fileNames: string[]): Promise<Set<string>> {
    const uploaded = new Set<string>();
    if (fileNames.length === 0) return uploaded;

    const CHUNK = 200;
    for (let i = 0; i < fileNames.length; i += CHUNK) {
      const slice = fileNames.slice(i, i + CHUNK);
      const rows = await this.repo
        .createQueryBuilder('g')
        .select('g.nombre_archivo', 'nombre_archivo')
        .where('g.subido_drive = 1')
        .andWhere('g.nombre_archivo IN (:...names)', { names: slice })
        .getRawMany<{ nombre_archivo: string }>();

      for (const r of rows) {
        if (r.nombre_archivo) uploaded.add(r.nombre_archivo);
      }
    }
    return uploaded;
  }

  async getPendientesSubidaDrive(limit = 15, excludeIds: number[] = [], minDate?: Date): Promise<Grabacion[]> {
    const query = this.repo.createQueryBuilder('g')
      .leftJoinAndSelect('g.usuario', 'u')
      .leftJoinAndSelect('g.transmision', 't')
      .where('g.subido_drive = 0');

    if (minDate) {
      query.andWhere('g.creado_en >= :minDate', { minDate });
    }

    if (excludeIds.length > 0) {
      query.andWhere('g.id NOT IN (:...excludeIds)', { excludeIds });
    }

    return query
      .orderBy('g.creado_en', 'DESC')
      .take(limit)
      .getMany();
  }

  private createLightweightListQuery(userId: number, rol: string) {
    const query = this.repo.createQueryBuilder('g')
      .leftJoin('g.transmision', 't')
      .select([
        'g.id',
        'g.user_id',
        'g.transmision_id',
        'g.camara_nombre',
        'g.nombre_archivo',
        'g.duracion_segundos',
        'g.tamanio_bytes',
        'g.subido_drive',
        'g.url_drive',
        'g.creado_en',
        't.id',
        't.nombre',
        't.eliminada',
      ])
      .orderBy('g.creado_en', 'DESC');

    if (rol !== 'ADMIN') {
      query.where('g.user_id = :userId', { userId });
    }
    return query;
  }

  async getList(userId: number, rol: string, fecha?: string): Promise<Grabacion[]> {
    const query = this.createLightweightListQuery(userId, rol);

    if (fecha && /^\d{4}-\d{2}-\d{2}$/.test(fecha)) {
      query.andWhere('g.creado_en >= :inicio AND g.creado_en <= :fin', {
        inicio: `${fecha} 00:00:00`,
        fin: `${fecha} 23:59:59`,
      });
    }

    const rows = await query.getMany();

    // Adjuntar estado de postprocesamiento IA en una sola consulta rápida (sin costo N+1)
    if (rows.length > 0 && rows.length <= 500) {
      try {
        const ids = rows.map((r) => Number(r.id)).filter((id) => !isNaN(id));
        if (ids.length > 0) {
          const placeholders = ids.map(() => '?').join(',');
          const jobs: Array<{
            grabacion_id: number;
            estado: string;
            resumen_clip: string | null;
            modelo_version: string | null;
            detecciones_creadas: number;
            detecciones_fusionadas: number;
          }> = await this.repo.manager.query(
            `SELECT grabacion_id, estado, resumen_clip, modelo_version, detecciones_creadas, detecciones_fusionadas
             FROM postproceso_jobs
             WHERE pipeline = ? AND grabacion_id IN (${placeholders})`,
            ['qwen25vl_3b', ...ids],
          );

          const jobByGrabId = new Map<number, any>();
          for (const j of jobs) {
            jobByGrabId.set(Number(j.grabacion_id), {
              estado: j.estado,
              resumen_clip: j.resumen_clip || null,
              modelo_version: j.modelo_version || null,
              detecciones_creadas: Number(j.detecciones_creadas) || 0,
              detecciones_fusionadas: Number(j.detecciones_fusionadas) || 0,
            });
          }

          for (const r of rows) {
            (r as any).postproceso = jobByGrabId.get(Number(r.id)) || null;
          }
        }
      } catch {
        // No romper el listado de grabaciones si la consulta opcional de postproceso falla
      }
    }

    return rows;
  }

  async getCalendarSummary(
    userId: number,
    rol: string,
    mes?: string,
    includeLatest = false,
  ): Promise<{
    latestDate: string | null;
    month: string | null;
    days: Array<{ fecha: string; clipsCount: number; sourcesCount: number }>;
    recordings?: Grabacion[];
  }> {
    const latestQb = this.repo.createQueryBuilder('g')
      .select("DATE_FORMAT(MAX(g.creado_en), '%Y-%m-%d')", 'latestDate');

    if (rol !== 'ADMIN') {
      latestQb.where('g.user_id = :userId', { userId });
    }

    const latestRow = await latestQb.getRawOne<{ latestDate: string | null }>();
    const latestDate = latestRow?.latestDate || null;

    if (!latestDate) {
      return {
        latestDate: null,
        month: mes && /^\d{4}-\d{2}$/.test(mes) ? mes : null,
        days: [],
        ...(includeLatest ? { recordings: [] } : {}),
      };
    }

    const targetMonth = mes && /^\d{4}-\d{2}$/.test(mes) ? mes : latestDate.slice(0, 7);
    const [yearNum, monthNum] = targetMonth.split('-').map(Number);
    const monthStart = `${targetMonth}-01 00:00:00`;
    const nextYear = monthNum === 12 ? yearNum + 1 : yearNum;
    const nextMonth = monthNum === 12 ? 1 : monthNum + 1;
    const nextMonthStart = `${nextYear}-${String(nextMonth).padStart(2, '0')}-01 00:00:00`;

    const daysQb = this.repo.createQueryBuilder('g')
      .select("DATE_FORMAT(g.creado_en, '%Y-%m-%d')", 'fecha')
      .addSelect('COUNT(*)', 'clipsCount')
      .addSelect(
        "COUNT(DISTINCT COALESCE(CONCAT('cam_', g.transmision_id), CONCAT('web_', g.user_id)))",
        'sourcesCount',
      )
      .where('g.creado_en >= :monthStart AND g.creado_en < :nextMonthStart', {
        monthStart,
        nextMonthStart,
      })
      .groupBy("DATE_FORMAT(g.creado_en, '%Y-%m-%d')")
      .orderBy('fecha', 'DESC');

    if (rol !== 'ADMIN') {
      daysQb.andWhere('g.user_id = :userId', { userId });
    }

    const [rawDays, latestRecordings] = await Promise.all([
      daysQb.getRawMany<{ fecha: string; clipsCount: string; sourcesCount: string }>(),
      includeLatest ? this.getList(userId, rol, latestDate) : Promise.resolve(undefined),
    ]);

    const days = rawDays
      .filter((r) => Boolean(r.fecha))
      .map((r) => ({
        fecha: r.fecha,
        clipsCount: Number(r.clipsCount) || 0,
        sourcesCount: Number(r.sourcesCount) || 0,
      }));

    return {
      latestDate,
      month: targetMonth,
      days,
      ...(includeLatest ? { recordings: latestRecordings || [] } : {}),
    };
  }

  async getById(id: number, userId: number, rol: string): Promise<Grabacion> {
    const query = this.repo.createQueryBuilder('g')
      .leftJoin('g.transmision', 't')
      .select([
        'g.id',
        'g.user_id',
        'g.transmision_id',
        'g.camara_nombre',
        'g.nombre_archivo',
        'g.ruta_archivo',
        'g.duracion_segundos',
        'g.tamanio_bytes',
        'g.subido_drive',
        'g.url_drive',
        'g.creado_en',
        't.id',
        't.nombre',
        't.eliminada',
      ])
      .where('g.id = :id', { id });

    if (rol !== 'ADMIN') {
      query.andWhere('g.user_id = :userId', { userId });
    }

    const grabacion = await query.getOne();
    if (!grabacion) throw new NotFoundException('Grabación no encontrada o sin permisos');
    return grabacion;
  }

  async delete(id: number, userId: number, rol: string): Promise<void> {
    const grabacion = await this.getById(id, userId, rol);

    // Borrar de disco si existe (usando ruta centralizada compatible con estructura nueva y legada)
    if (grabacion.ruta_archivo && grabacion.nombre_archivo) {
      try {
        const filePath = resolveRecordingPath(grabacion.ruta_archivo, grabacion.nombre_archivo);
        if (fs.existsSync(filePath)) {
          fs.unlinkSync(filePath);
        }
        for (const suffix of ['.processed', '.uploaded']) {
          const markerPath = `${filePath}${suffix}`;
          if (fs.existsSync(markerPath)) {
            fs.unlinkSync(markerPath);
          }
        }
      } catch {
        // Ignorar si la ruta ya no existe o es inválida
      }
    }

    // Borrar de Google Drive si fue subido
    if (grabacion.subido_drive && grabacion.url_drive) {
      const fileId = extractDriveFileId(grabacion.url_drive);
      if (fileId) {
        await this.googleDriveService.deleteFile(fileId);
      }
    }

    await this.repo.remove(grabacion);
  }
}
