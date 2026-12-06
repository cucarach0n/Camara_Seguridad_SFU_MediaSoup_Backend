import { Injectable, Logger, ForbiddenException, NotFoundException } from '@nestjs/common';
import { InjectRepository } from '@nestjs/typeorm';
import { Repository } from 'typeorm';
import * as fs from 'fs';
import * as path from 'path';
import { DeteccionIa, CategoriaDeteccion } from './entities/deteccion-ia.entity';
import { Grabacion } from '../grabaciones/entities/grabacion.entity';
import { Transmision } from '../transmisiones/entities/transmision.entity';
import { Usuario } from '../usuarios/entities/usuario.entity';
import { GoogleDriveService } from '../google-drive/google-drive.service';
import {
  buildCameraFolder,
  buildImagesRelativeDir,
  buildUserFolder,
  extractDriveFileId,
  formatDateFolder,
  resolveRecordingPath,
} from '../recording/storage-path.util';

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
  snapshotBuffer?: Buffer | Uint8Array | ArrayBuffer | { type?: string; data?: number[] };
  snapshotBase64?: string;
}

export interface DetectionCameraContext {
  username?: string | null;
  cameraName?: string | null;
}

@Injectable()
export class DeteccionesService {
  private readonly logger = new Logger(DeteccionesService.name);

  // Mapa temporal para actualizar el mismo episodio en BD cuando llega isUpdate=true
  private activeEventIds = new Map<string, { id: number; ts: number }>();

  constructor(
    @InjectRepository(DeteccionIa)
    private repo: Repository<DeteccionIa>,
    @InjectRepository(Grabacion)
    private grabacionesRepo: Repository<Grabacion>,
    @InjectRepository(Transmision)
    private transmisionesRepo: Repository<Transmision>,
    @InjectRepository(Usuario)
    private usuariosRepo: Repository<Usuario>,
    private googleDriveService: GoogleDriveService,
  ) {}

  private extractSnapshotBytes(payload: IncomingAiDetectionPayload): Buffer | null {
    const raw = payload.snapshotBuffer;
    if (raw) {
      if (Buffer.isBuffer(raw)) return raw.length > 0 ? raw : null;
      if (raw instanceof Uint8Array) return raw.byteLength > 0 ? Buffer.from(raw) : null;
      if (raw instanceof ArrayBuffer) return raw.byteLength > 0 ? Buffer.from(raw) : null;
      if (typeof raw === 'object' && Array.isArray((raw as any).data)) {
        const buf = Buffer.from((raw as any).data);
        return buf.length > 0 ? buf : null;
      }
    }
    if (payload.snapshotBase64) {
      try {
        const buf = Buffer.from(payload.snapshotBase64, 'base64');
        return buf.length > 0 ? buf : null;
      } catch {
        return null;
      }
    }
    return null;
  }

  private formatTimestampForFile(d: Date): string {
    const yyyy = d.getFullYear();
    const mm = String(d.getMonth() + 1).padStart(2, '0');
    const dd = String(d.getDate()).padStart(2, '0');
    const hh = String(d.getHours()).padStart(2, '0');
    const mi = String(d.getMinutes()).padStart(2, '0');
    const ss = String(d.getSeconds()).padStart(2, '0');
    const ms = String(d.getMilliseconds()).padStart(3, '0');
    return `${yyyy}${mm}${dd}_${hh}${mi}${ss}_${ms}`;
  }

  private saveSnapshotBuffer(
    userId: number,
    transmisionId: number,
    username: string | null | undefined,
    cameraName: string | null | undefined,
    label: string,
    detectedAt: Date,
    buf: Buffer | null,
    overwriteRelativePath?: string | null,
  ): { relPath: string; sizeBytes: number } | null {
    if (!buf || buf.length === 0) return null;
    try {
      if (overwriteRelativePath) {
        const fullExisting = resolveRecordingPath(overwriteRelativePath);
        const dirExisting = path.dirname(fullExisting);
        if (!fs.existsSync(dirExisting)) {
          fs.mkdirSync(dirExisting, { recursive: true });
        }
        fs.writeFileSync(fullExisting, buf);
        return { relPath: overwriteRelativePath.replace(/\\/g, '/'), sizeBytes: buf.length };
      }

      const relDir = buildImagesRelativeDir(username, userId, cameraName, transmisionId, detectedAt);
      const absDir = resolveRecordingPath(relDir);
      if (!fs.existsSync(absDir)) {
        fs.mkdirSync(absDir, { recursive: true });
      }
      const safeLabel = label.replace(/[^a-z0-9_-]/gi, '').slice(0, 24) || 'obj';
      const fileName = `det_${transmisionId}_${this.formatTimestampForFile(detectedAt)}_${safeLabel}.jpg`;
      const fullPath = path.join(absDir, fileName);
      fs.writeFileSync(fullPath, buf);
      return {
        relPath: `${relDir}/${fileName}`,
        sizeBytes: buf.length,
      };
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
    context?: DetectionCameraContext,
  ): Promise<DeteccionIa> {
    this.pruneOldEventKeys();

    let username = context?.username || null;
    let cameraName = context?.cameraName || null;

    if (!username) {
      const user = await this.usuariosRepo.findOne({ where: { id: userId } });
      username = user?.username || null;
    }
    if (!cameraName && transmisionId) {
      const trans = await this.transmisionesRepo.findOne({ where: { id: transmisionId } });
      cameraName = trans?.nombre || null;
    }

    const detectedAt = payload.detectedAt ? new Date(payload.detectedAt) : new Date();
    const endedAt = payload.endedAt ? new Date(payload.endedAt) : detectedAt;
    const bboxJson = Array.isArray(payload.bboxes) ? JSON.stringify(payload.bboxes) : null;
    const categoria: CategoriaDeteccion = ['persona', 'animal', 'vehiculo', 'otro'].includes(payload.category)
      ? payload.category
      : 'otro';
    const snapshotBytes = this.extractSnapshotBytes(payload);

    const cached = payload.eventKey ? this.activeEventIds.get(payload.eventKey) : undefined;
    if (cached && payload.isUpdate) {
      const existing = await this.repo.findOne({ where: { id: cached.id } });
      if (existing) {
        const prevConf = Number(existing.confianza);
        const newConf = Number(payload.confidence || 0);
        existing.fin_en = endedAt;
        existing.confianza = Math.max(prevConf, newConf);
        existing.cantidad = Math.max(Number(existing.cantidad), Number(payload.count || 1));
        if (bboxJson) existing.bbox_json = bboxJson;
        if (cameraName && !existing.camara_nombre) existing.camara_nombre = cameraName;

        // Si aún no tenía imagen o llegó un fotograma con mejor confianza antes de subir a Drive, actualizar archivo local
        if (snapshotBytes && (!existing.snapshot_ruta || (Number(existing.subido_drive) === 0 && newConf > prevConf))) {
          const savedSnap = this.saveSnapshotBuffer(
            userId,
            transmisionId,
            username,
            cameraName || existing.camara_nombre,
            payload.label,
            detectedAt,
            snapshotBytes,
            existing.snapshot_ruta,
          );
          if (savedSnap) {
            existing.snapshot_ruta = savedSnap.relPath;
            existing.tamanio_bytes = savedSnap.sizeBytes;
          }
        }

        this.activeEventIds.delete(payload.eventKey);
        return this.repo.save(existing);
      }
    }

    const savedSnap = this.saveSnapshotBuffer(
      userId,
      transmisionId,
      username,
      cameraName,
      payload.label,
      detectedAt,
      snapshotBytes,
    );

    const entity = this.repo.create({
      user_id: userId,
      transmision_id: transmisionId,
      camara_nombre: cameraName ? cameraName.slice(0, 100) : null,
      grabacion_id: null,
      clase: String(payload.label || 'unknown').slice(0, 50),
      categoria,
      confianza: Number((payload.confidence || 0).toFixed(3)),
      cantidad: Math.max(1, Math.round(Number(payload.count) || 1)),
      bbox_json: bboxJson,
      snapshot_ruta: savedSnap?.relPath || null,
      subido_drive: 0,
      url_drive: null,
      drive_file_id: null,
      tamanio_bytes: savedSnap?.sizeBytes ?? null,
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
   * Sube a Google Drive las imágenes de detecciones pendientes (subido_drive = 0)
   * siguiendo la jerarquía <usuario>_id_<userId>/<camara>_id_<camaraId>/imagenes/.
   */
  async uploadPendingSnapshots(limit = 50): Promise<number> {
    if (!this.googleDriveService.isEnabled()) return 0;

    const pending = await this.repo
      .createQueryBuilder('d')
      .leftJoinAndSelect('d.usuario', 'u')
      .leftJoinAndSelect('d.transmision', 't')
      .where('d.subido_drive = 0')
      .andWhere('d.snapshot_ruta IS NOT NULL')
      .orderBy('d.detectado_en', 'ASC')
      .take(limit)
      .getMany();

    let uploaded = 0;

    for (const det of pending) {
      if (!det.snapshot_ruta) continue;

      let localPath: string;
      try {
        localPath = resolveRecordingPath(det.snapshot_ruta);
      } catch {
        continue;
      }

      if (!fs.existsSync(localPath)) {
        continue;
      }

      try {
        const userFolder = buildUserFolder(det.usuario?.username, det.user_id);
        const camName = det.transmision?.nombre || det.camara_nombre;
        const camFolder = buildCameraFolder(camName, det.transmision_id);
        const dateFolder = formatDateFolder(det.detectado_en);
        const fileName = path.basename(localPath);

        const fileId = await this.googleDriveService.uploadFileToPath(
          localPath,
          fileName,
          [userFolder, camFolder, dateFolder, 'imagenes'],
          'image/jpeg',
        );

        if (fileId) {
          const stat = fs.statSync(localPath);
          await this.repo.update(det.id, {
            subido_drive: 1,
            drive_file_id: fileId,
            url_drive: `https://drive.google.com/file/d/${fileId}/view`,
            tamanio_bytes: det.tamanio_bytes || stat.size,
          });
          uploaded++;
        }
      } catch (err) {
        this.logger.warn(`Error subiendo imagen IA #${det.id} a Drive: ${(err as Error).message}`);
      }
    }

    if (uploaded > 0) {
      this.logger.log(`Subidas ${uploaded} imagen(es) de detecciones IA a Google Drive.`);
    }
    return uploaded;
  }

  /**
   * Indica al DvrCleanerService si una imagen local antigua (> 7 días) puede purgarse con seguridad.
   * Solo retorna true si ya fue respaldada en Google Drive (subido_drive = 1) o si no existe registro en BD.
   */
  async isSnapshotSafeToPurge(relativePath: string): Promise<boolean> {
    const normalized = relativePath.replace(/\\/g, '/').replace(/^\/+/, '');
    const row = await this.repo.findOne({
      where: { snapshot_ruta: normalized },
      select: { id: true, subido_drive: true },
    });
    if (!row) return true; // archivo huérfano sin fila en BD
    return Number(row.subido_drive) === 1;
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
    const camNombre = d.transmision?.nombre || d.camara_nombre || null;
    const camEliminada = d.transmision ? Number(d.transmision.eliminada) === 1 : !d.transmision_id;

    return {
      id: Number(d.id),
      user_id: d.user_id,
      username: d.usuario?.username || null,
      transmision_id: d.transmision_id,
      transmision_nombre: camNombre,
      camara_eliminada: camEliminada,
      grabacion_id: d.grabacion_id,
      clase: d.clase,
      categoria: d.categoria,
      confianza: Number(d.confianza),
      cantidad: d.cantidad,
      bboxes,
      snapshot_ruta: d.snapshot_ruta,
      tiene_imagen: Boolean(d.snapshot_ruta || d.url_drive || d.drive_file_id),
      subido_drive: Number(d.subido_drive) === 1,
      url_drive: d.url_drive,
      tamanio_bytes: d.tamanio_bytes,
      gemini_estado: d.gemini_estado,
      gemini_falsa_alarma: d.gemini_falsa_alarma === null || d.gemini_falsa_alarma === undefined
        ? null
        : Number(d.gemini_falsa_alarma) === 1,
      gemini_riesgo: d.gemini_riesgo,
      gemini_resumen: d.gemini_resumen,
      gemini_detalle: d.gemini_detalle,
      gemini_etiquetas: d.gemini_etiquetas
        ? d.gemini_etiquetas.split(',').map((s) => s.trim()).filter(Boolean)
        : [],
      gemini_modelo: d.gemini_modelo,
      detectado_en: d.detectado_en,
      fin_en: d.fin_en,
      segundo_offset: d.segundo_offset,
    };
  }

  private serializeTimelineDeteccion(d: DeteccionIa) {
    const camNombre = d.transmision?.nombre || d.camara_nombre || null;
    const camEliminada = d.transmision ? Number(d.transmision.eliminada) === 1 : !d.transmision_id;

    return {
      id: Number(d.id),
      transmision_id: d.transmision_id,
      transmision_nombre: camNombre,
      camara_eliminada: camEliminada,
      grabacion_id: d.grabacion_id,
      clase: d.clase,
      categoria: d.categoria,
      confianza: Number(d.confianza),
      snapshot_ruta: d.snapshot_ruta,
      tiene_imagen: Boolean(d.snapshot_ruta || d.url_drive || d.drive_file_id),
      gemini_falsa_alarma: d.gemini_falsa_alarma === null || d.gemini_falsa_alarma === undefined
        ? null
        : Number(d.gemini_falsa_alarma) === 1,
      gemini_riesgo: d.gemini_riesgo,
      gemini_resumen: d.gemini_resumen,
      detectado_en: d.detectado_en,
      segundo_offset: d.segundo_offset,
    };
  }

  async listar(
    userId: number,
    rol: string,
    filtros: {
      fecha?: string;
      transmisionId?: number;
      categoria?: string;
      clase?: string;
      riesgo?: string;
      q?: string;
      ocultarFalsas?: boolean;
      soloConGemini?: boolean;
      order?: 'ASC' | 'DESC';
      limit?: number;
      fields?: 'timeline' | 'full';
    },
  ) {
    const isTimeline = filtros.fields === 'timeline';
    const qb = this.repo
      .createQueryBuilder('d')
      .leftJoin('d.transmision', 't')
      .orderBy('d.detectado_en', filtros.order === 'DESC' ? 'DESC' : 'ASC');

    if (isTimeline) {
      qb.select([
        'd.id',
        'd.transmision_id',
        'd.camara_nombre',
        'd.grabacion_id',
        'd.clase',
        'd.categoria',
        'd.confianza',
        'd.snapshot_ruta',
        'd.subido_drive',
        'd.url_drive',
        'd.drive_file_id',
        'd.gemini_falsa_alarma',
        'd.gemini_riesgo',
        'd.gemini_resumen',
        'd.detectado_en',
        'd.segundo_offset',
        't.id',
        't.nombre',
        't.eliminada',
      ]);
    } else {
      qb.leftJoin('d.usuario', 'u').select([
        'd.id',
        'd.user_id',
        'd.transmision_id',
        'd.camara_nombre',
        'd.grabacion_id',
        'd.clase',
        'd.categoria',
        'd.confianza',
        'd.cantidad',
        'd.bbox_json',
        'd.snapshot_ruta',
        'd.subido_drive',
        'd.url_drive',
        'd.drive_file_id',
        'd.tamanio_bytes',
        'd.gemini_estado',
        'd.gemini_falsa_alarma',
        'd.gemini_riesgo',
        'd.gemini_resumen',
        'd.gemini_detalle',
        'd.gemini_etiquetas',
        'd.gemini_modelo',
        'd.detectado_en',
        'd.fin_en',
        'd.segundo_offset',
        't.id',
        't.nombre',
        't.eliminada',
        'u.id',
        'u.username',
      ]);
    }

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

    if (filtros.riesgo && ['bajo', 'medio', 'alto', 'critico'].includes(filtros.riesgo)) {
      qb.andWhere('d.gemini_riesgo = :riesgo', { riesgo: filtros.riesgo });
    }

    if (filtros.ocultarFalsas) {
      qb.andWhere('(d.gemini_falsa_alarma IS NULL OR d.gemini_falsa_alarma = 0)');
    }

    if (filtros.soloConGemini) {
      qb.andWhere("d.gemini_estado = 'procesado'");
      qb.andWhere('d.gemini_resumen IS NOT NULL');
      qb.andWhere("TRIM(d.gemini_resumen) <> ''");
    }

    if (filtros.q && filtros.q.trim()) {
      const term = `%${filtros.q.trim()}%`;
      qb.andWhere(
        '(d.gemini_resumen LIKE :q OR d.gemini_detalle LIKE :q OR d.gemini_etiquetas LIKE :q OR d.clase LIKE :q OR t.nombre LIKE :q OR d.camara_nombre LIKE :q)',
        { q: term },
      );
    }

    const limit = Math.min(1000, Math.max(1, Number(filtros.limit) || 500));
    qb.take(limit);

    const rows = await qb.getMany();
    return isTimeline
      ? rows.map((r) => this.serializeTimelineDeteccion(r))
      : rows.map((r) => this.serializeDeteccion(r));
  }

  async listarGaleria(
    userId: number,
    rol: string,
    filtros: {
      fecha?: string;
      desde?: string;
      hasta?: string;
      transmisionId?: number;
      categoria?: string;
      clase?: string;
      riesgo?: string;
      q?: string;
      ocultarFalsas?: boolean;
      filterUserId?: number;
      page?: number;
      limit?: number;
    },
  ) {
    const page = Math.max(1, Number(filtros.page) || 1);
    const limit = Math.min(100, Math.max(1, Number(filtros.limit) || 36));
    const offset = (page - 1) * limit;

    const qb = this.repo
      .createQueryBuilder('d')
      .leftJoinAndSelect('d.transmision', 't')
      .leftJoinAndSelect('d.usuario', 'u')
      .where('(d.snapshot_ruta IS NOT NULL OR d.subido_drive = 1)')
      .orderBy('d.detectado_en', 'DESC');

    if (rol !== 'ADMIN') {
      qb.andWhere('d.user_id = :userId', { userId });
    } else if (filtros.filterUserId) {
      qb.andWhere('d.user_id = :filterUserId', { filterUserId: filtros.filterUserId });
    }

    if (filtros.fecha && /^\d{4}-\d{2}-\d{2}$/.test(filtros.fecha)) {
      qb.andWhere('d.detectado_en >= :inicio AND d.detectado_en <= :fin', {
        inicio: `${filtros.fecha} 00:00:00`,
        fin: `${filtros.fecha} 23:59:59`,
      });
    } else {
      if (filtros.desde && /^\d{4}-\d{2}-\d{2}$/.test(filtros.desde)) {
        qb.andWhere('d.detectado_en >= :desde', { desde: `${filtros.desde} 00:00:00` });
      }
      if (filtros.hasta && /^\d{4}-\d{2}-\d{2}$/.test(filtros.hasta)) {
        qb.andWhere('d.detectado_en <= :hasta', { hasta: `${filtros.hasta} 23:59:59` });
      }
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

    if (filtros.riesgo && ['bajo', 'medio', 'alto', 'critico'].includes(filtros.riesgo)) {
      qb.andWhere('d.gemini_riesgo = :riesgo', { riesgo: filtros.riesgo });
    }

    if (filtros.ocultarFalsas) {
      qb.andWhere('(d.gemini_falsa_alarma IS NULL OR d.gemini_falsa_alarma = 0)');
    }

    if (filtros.q && filtros.q.trim()) {
      const term = `%${filtros.q.trim()}%`;
      qb.andWhere(
        '(d.gemini_resumen LIKE :q OR d.gemini_detalle LIKE :q OR d.gemini_etiquetas LIKE :q OR d.clase LIKE :q OR t.nombre LIKE :q OR d.camara_nombre LIKE :q)',
        { q: term },
      );
    }

    const [rows, total] = await qb.skip(offset).take(limit).getManyAndCount();

    // Catálogo de cámaras visibles (incluyendo eliminadas que tengan detecciones)
    const camQb = this.transmisionesRepo
      .createQueryBuilder('t')
      .select(['t.id', 't.nombre', 't.eliminada', 't.user_id'])
      .orderBy('t.eliminada', 'ASC')
      .addOrderBy('t.nombre', 'ASC');

    if (rol !== 'ADMIN') {
      camQb.where('t.user_id = :userId', { userId });
    }
    const allCams = await camQb.getMany();

    let users: Array<{ id: number; username: string }> = [];
    if (rol === 'ADMIN') {
      const userRows = await this.usuariosRepo.find({
        select: { id: true, username: true },
        order: { username: 'ASC' },
      });
      users = userRows.map((u) => ({ id: u.id, username: u.username }));
    }

    return {
      items: rows.map((r) => this.serializeDeteccion(r)),
      total,
      page,
      limit,
      totalPages: Math.max(1, Math.ceil(total / limit)),
      cameras: allCams.map((c) => ({
        id: c.id,
        nombre: c.nombre,
        eliminada: Number(c.eliminada) === 1,
        user_id: c.user_id,
      })),
      users,
    };
  }

  async listarPorGrabacion(grabacionId: number, userId: number, rol: string) {
    const grab = await this.grabacionesRepo.findOne({
      where: { id: grabacionId },
      select: {
        id: true,
        user_id: true,
        transmision_id: true,
        creado_en: true,
        duracion_segundos: true,
      },
    });
    if (!grab) throw new NotFoundException(`Grabación ${grabacionId} no encontrada`);
    if (rol !== 'ADMIN' && grab.user_id !== userId) {
      throw new ForbiddenException('No tienes permiso sobre esta grabación');
    }

    const selectFields = [
      'd.id',
      'd.transmision_id',
      'd.camara_nombre',
      'd.grabacion_id',
      'd.clase',
      'd.categoria',
      'd.confianza',
      'd.snapshot_ruta',
      'd.subido_drive',
      'd.url_drive',
      'd.drive_file_id',
      'd.gemini_falsa_alarma',
      'd.gemini_riesgo',
      'd.gemini_resumen',
      'd.detectado_en',
      'd.segundo_offset',
      't.id',
      't.nombre',
      't.eliminada',
    ];

    const qb = this.repo
      .createQueryBuilder('d')
      .leftJoin('d.transmision', 't')
      .select(selectFields)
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
        .leftJoin('d.transmision', 't')
        .select(selectFields)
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

    return rows.map((r) => this.serializeTimelineDeteccion(r));
  }

  async obtenerImagenAutorizada(id: number, userId: number, rol: string) {
    const det = await this.repo.findOne({
      where: { id },
      select: {
        id: true,
        user_id: true,
        snapshot_ruta: true,
        drive_file_id: true,
        url_drive: true,
      },
    });
    if (!det) throw new NotFoundException(`Detección ${id} no encontrada`);
    if (rol !== 'ADMIN' && det.user_id !== userId) {
      throw new ForbiddenException('No tienes permiso sobre esta imagen');
    }

    let localPath: string | null = null;
    if (det.snapshot_ruta) {
      try {
        const candidate = resolveRecordingPath(det.snapshot_ruta);
        const st = await fs.promises.stat(candidate).catch(() => null);
        if (st && st.isFile()) {
          localPath = candidate;
        }
      } catch {
        localPath = null;
      }
    }

    const driveFileId = det.drive_file_id || extractDriveFileId(det.url_drive);
    const fileName = det.snapshot_ruta ? path.basename(det.snapshot_ruta) : `deteccion_${det.id}.jpg`;

    return { det, localPath, driveFileId, fileName };
  }

  async eliminar(id: number, userId: number, rol: string): Promise<void> {
    const det = await this.repo.findOne({ where: { id } });
    if (!det) throw new NotFoundException(`Detección ${id} no encontrada`);
    if (rol !== 'ADMIN' && det.user_id !== userId) {
      throw new ForbiddenException('No tienes permiso para eliminar esta detección');
    }

    // 1. Borrar imagen local si existe
    if (det.snapshot_ruta) {
      try {
        const fullPath = resolveRecordingPath(det.snapshot_ruta);
        if (fs.existsSync(fullPath)) {
          fs.unlinkSync(fullPath);
        }
      } catch (err) {
        this.logger.warn(`No se pudo borrar imagen local de detección #${id}: ${(err as Error).message}`);
      }
    }

    // 2. Borrar de Google Drive si fue respaldada
    const driveFileId = det.drive_file_id || extractDriveFileId(det.url_drive);
    if (driveFileId) {
      await this.googleDriveService.deleteFile(driveFileId);
    }

    // 3. Borrar registro en BD
    await this.repo.remove(det);
  }
}
