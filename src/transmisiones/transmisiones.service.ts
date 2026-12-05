import { Injectable, Logger, NotFoundException, ForbiddenException, BadRequestException, OnModuleInit } from '@nestjs/common';
import { InjectRepository } from '@nestjs/typeorm';
import { Repository } from 'typeorm';
import { IsString, IsNotEmpty, IsEnum, IsOptional, IsNumber, IsBoolean, IsIn, Min, Max } from 'class-validator';
import { Transmision } from './entities/transmision.entity';

export const ALLOWED_VIDEO_RESOLUTIONS = [0, 480, 720, 1080, 1440] as const;
export const ALLOWED_VIDEO_PRESETS = ['ultrafast', 'superfast', 'veryfast'] as const;

export interface VideoQualityConfig {
  resolution: number;
  fps: number;
  bitrateKbps: number;
  preset: string;
}

export interface AiDetectionConfig {
  enabled: boolean;
  classes: string[];
  minConfidence: number;
  fps: number;
  geminiEnabled: boolean;
}

export class CreateTransmisionDto {
  @IsEnum(['NAVEGADOR', 'RTSP']) tipo_origen: 'NAVEGADOR' | 'RTSP';
  @IsString() @IsNotEmpty() nombre: string;
  @IsString() @IsOptional() url_rtsp?: string;
  @IsNumber() @IsOptional() gateway_id?: number;
  @IsOptional() onvif_habilitado?: number | boolean;
  @IsString() @IsOptional() onvif_host?: string;
  @IsNumber() @IsOptional() onvif_puerto?: number;
  @IsString() @IsOptional() onvif_usuario?: string;
  @IsString() @IsOptional() onvif_password?: string;
  @IsString() @IsOptional() onvif_profile_token?: string;
  @IsOptional() soporta_ptz?: number | boolean;
  @IsString() @IsOptional() fabricante?: string;
  @IsString() @IsOptional() modelo?: string;
  @IsNumber() @IsIn(ALLOWED_VIDEO_RESOLUTIONS) @IsOptional() video_resolucion?: number;
  @IsNumber() @Min(10) @Max(30) @IsOptional() video_fps?: number;
  @IsNumber() @Min(500) @Max(6000) @IsOptional() video_bitrate_kbps?: number;
  @IsString() @IsIn(ALLOWED_VIDEO_PRESETS) @IsOptional() video_preset?: string;
}

export class UpdateCalidadDto {
  @IsNumber() @IsIn(ALLOWED_VIDEO_RESOLUTIONS) video_resolucion: number;
  @IsNumber() @Min(10) @Max(30) video_fps: number;
  @IsNumber() @Min(500) @Max(6000) video_bitrate_kbps: number;
  @IsString() @IsIn(ALLOWED_VIDEO_PRESETS) video_preset: string;
}

export class UpdateIaDto {
  @IsOptional() ia_habilitada?: number | boolean;
  @IsString() @IsOptional() ia_clases?: string;
  @IsNumber() @Min(0.25) @Max(0.95) @IsOptional() ia_confianza_min?: number;
  @IsNumber() @Min(1) @Max(3) @IsOptional() ia_fps?: number;
  @IsOptional() gemini_habilitado?: number | boolean;
}

@Injectable()
export class TransmisionesService implements OnModuleInit {
  private readonly logger = new Logger(TransmisionesService.name);

  public onBeforeCameraDeleted?: (cameraId: string) => Promise<void> | void;
  public onAfterCameraDeleted?: (cameraId: string) => Promise<void> | void;

  constructor(
    @InjectRepository(Transmision)
    private repo: Repository<Transmision>,
  ) {}

  async onModuleInit() {
    await this.ensureOnvifColumns();
  }

  private async ensureOnvifColumns() {
    const columnDefs: Array<{ name: string; ddl: string }> = [
      { name: 'onvif_habilitado', ddl: 'TINYINT DEFAULT 0' },
      { name: 'onvif_host', ddl: 'VARCHAR(150) NULL' },
      { name: 'onvif_puerto', ddl: 'INT NULL' },
      { name: 'onvif_usuario', ddl: 'VARCHAR(100) NULL' },
      { name: 'onvif_password', ddl: 'VARCHAR(255) NULL' },
      { name: 'onvif_profile_token', ddl: 'VARCHAR(100) NULL' },
      { name: 'soporta_ptz', ddl: 'TINYINT DEFAULT 0' },
      { name: 'fabricante', ddl: 'VARCHAR(100) NULL' },
      { name: 'modelo', ddl: 'VARCHAR(100) NULL' },
      { name: 'video_resolucion', ddl: 'INT NOT NULL DEFAULT 1080' },
      { name: 'video_fps', ddl: 'INT NOT NULL DEFAULT 20' },
      { name: 'video_bitrate_kbps', ddl: 'INT NOT NULL DEFAULT 2500' },
      { name: 'video_preset', ddl: "VARCHAR(20) NOT NULL DEFAULT 'veryfast'" },
    ];

    try {
      const existing: Array<{ Field: string }> = await this.repo.manager.query('SHOW COLUMNS FROM transmisiones');
      const existingNames = new Set(existing.map((c) => c.Field));
      const missing = columnDefs.filter((c) => !existingNames.has(c.name));

      if (missing.length > 0) {
        const alterSql = `ALTER TABLE transmisiones ${missing.map((c) => `ADD COLUMN ${c.name} ${c.ddl}`).join(', ')}`;
        await this.repo.manager.query(alterSql);
        this.logger.log(`Columnas ONVIF añadidas automáticamente a transmisiones: ${missing.map((c) => c.name).join(', ')}`);
      }
    } catch (err) {
      this.logger.warn(
        `No se pudo verificar/migrar columnas ONVIF en transmisiones (${(err as Error).message}). Si aún no existen, ejecute backend/migrations/01_add_onvif_columns.sql`,
      );
    }
  }

  private sanitizeVideoConfig(input: {
    video_resolucion?: number;
    video_fps?: number;
    video_bitrate_kbps?: number;
    video_preset?: string;
  }): {
    video_resolucion: number;
    video_fps: number;
    video_bitrate_kbps: number;
    video_preset: string;
  } {
    const rawRes = Number(input.video_resolucion);
    const video_resolucion = (ALLOWED_VIDEO_RESOLUTIONS as readonly number[]).includes(rawRes) ? rawRes : 1080;

    const rawFps = Math.round(Number(input.video_fps) || 20);
    const video_fps = Math.max(10, Math.min(30, rawFps));

    const rawBitrate = Math.round(Number(input.video_bitrate_kbps) || 2500);
    const video_bitrate_kbps = Math.max(500, Math.min(6000, rawBitrate));

    const rawPreset = String(input.video_preset || 'veryfast');
    const video_preset = (ALLOWED_VIDEO_PRESETS as readonly string[]).includes(rawPreset) ? rawPreset : 'veryfast';

    return { video_resolucion, video_fps, video_bitrate_kbps, video_preset };
  }

  extractVideoConfig(t: Transmision): VideoQualityConfig {
    return {
      resolution: t.video_resolucion ?? 1080,
      fps: t.video_fps ?? 20,
      bitrateKbps: t.video_bitrate_kbps ?? 2500,
      preset: t.video_preset || 'veryfast',
    };
  }

  private sanitizeAiConfig(input: {
    ia_habilitada?: number | boolean;
    ia_clases?: string;
    ia_confianza_min?: number;
    ia_fps?: number;
    gemini_habilitado?: number | boolean;
  }): {
    ia_habilitada: number;
    ia_clases: string;
    ia_confianza_min: number;
    ia_fps: number;
    gemini_habilitado: number;
  } {
    const ia_habilitada = input.ia_habilitada === true || Number(input.ia_habilitada) === 1 ? 1 : 0;
    const rawClasses = String(input.ia_clases ?? 'person,dog,cat,car')
      .split(',')
      .map((s) => s.trim().toLowerCase())
      .filter((s) => /^[a-z ]+$/.test(s));
    const uniqueClasses = Array.from(new Set(rawClasses));
    const ia_clases = (uniqueClasses.length > 0 ? uniqueClasses : ['person', 'dog', 'cat', 'car']).join(',').slice(0, 255);
    const rawConf = Number(input.ia_confianza_min ?? 0.5);
    const ia_confianza_min = Number(Math.max(0.25, Math.min(0.95, isNaN(rawConf) ? 0.5 : rawConf)).toFixed(2));
    const rawFps = Math.round(Number(input.ia_fps) || 1);
    const ia_fps = Math.max(1, Math.min(3, rawFps));
    const gemini_habilitado = input.gemini_habilitado === true || Number(input.gemini_habilitado) === 1 ? 1 : 0;

    return { ia_habilitada, ia_clases, ia_confianza_min, ia_fps, gemini_habilitado };
  }

  extractAiConfig(t: Transmision): AiDetectionConfig {
    const classes = String(t.ia_clases || 'person,dog,cat,car')
      .split(',')
      .map((s) => s.trim().toLowerCase())
      .filter(Boolean);
    return {
      enabled: Number(t.ia_habilitada) === 1,
      classes: classes.length > 0 ? classes : ['person', 'dog', 'cat', 'car'],
      minConfidence: Number(t.ia_confianza_min ?? 0.5),
      fps: Number(t.ia_fps ?? 1),
      geminiEnabled: Number(t.gemini_habilitado) === 1,
    };
  }

  async registrar(dto: CreateTransmisionDto, userId: number): Promise<Transmision> {
    const quality = this.sanitizeVideoConfig(dto);
    const t = this.repo.create({
      user_id: userId,
      tipo_origen: dto.tipo_origen,
      nombre: dto.nombre,
      url_rtsp: dto.url_rtsp ?? null,
      gateway_id: dto.gateway_id ?? null,
      activa: 0,
      grabacion_activa: 0,
      onvif_habilitado: dto.onvif_habilitado ? 1 : 0,
      onvif_host: dto.onvif_host ?? null,
      onvif_puerto: dto.onvif_puerto ?? null,
      onvif_usuario: dto.onvif_usuario ?? null,
      onvif_password: dto.onvif_password ?? null,
      onvif_profile_token: dto.onvif_profile_token ?? null,
      soporta_ptz: dto.soporta_ptz ? 1 : 0,
      fabricante: dto.fabricante ?? null,
      modelo: dto.modelo ?? null,
      ...quality,
    });
    return this.repo.save(t);
  }

  async actualizarCalidad(
    id: number,
    userId: number,
    rol: string,
    dto: UpdateCalidadDto,
  ): Promise<Transmision> {
    const t = await this.findById(id);
    if (rol !== 'ADMIN' && t.user_id !== userId) {
      throw new ForbiddenException('No tienes permiso sobre esta transmisión');
    }
    const quality = this.sanitizeVideoConfig(dto);
    await this.repo.update(id, quality);
    return this.findById(id);
  }

  async actualizarIa(
    id: number,
    userId: number,
    rol: string,
    dto: UpdateIaDto,
  ): Promise<Transmision> {
    const t = await this.findById(id);
    if (rol !== 'ADMIN' && t.user_id !== userId) {
      throw new ForbiddenException('No tienes permiso sobre esta transmisión');
    }
    const ai = this.sanitizeAiConfig({
      ia_habilitada: dto.ia_habilitada ?? t.ia_habilitada,
      ia_clases: dto.ia_clases ?? t.ia_clases,
      ia_confianza_min: dto.ia_confianza_min ?? Number(t.ia_confianza_min),
      ia_fps: dto.ia_fps ?? t.ia_fps,
      gemini_habilitado: dto.gemini_habilitado ?? t.gemini_habilitado,
    });
    await this.repo.update(id, ai);
    return this.findById(id);
  }

  async getList(userId: number, rol: string, includeDeleted = false): Promise<Transmision[]> {
    const query = this.repo.createQueryBuilder('t')
      .leftJoinAndSelect('t.usuario', 'u')
      .leftJoinAndSelect('t.gateway', 'g')
      .orderBy('t.creado_en', 'DESC');

    if (!includeDeleted) {
      query.andWhere('t.eliminada = 0');
    }

    if (rol !== 'ADMIN') {
      query.andWhere('t.user_id = :userId', { userId });
    }
    return query.getMany();
  }

  async findById(id: number, includeDeleted = false): Promise<Transmision> {
    const t = await this.repo.findOne({
      where: { id },
      relations: { gateway: true, usuario: true },
    });
    if (!t || (!includeDeleted && Number(t.eliminada) === 1)) {
      throw new NotFoundException(`Transmisión ${id} no encontrada`);
    }
    return t;
  }

  async actualizarProductorId(id: number, producerId: string | null) {
    await this.repo.update(id, { productor_id: producerId });
  }

  async marcarActiva(id: number, activa: number) {
    await this.repo.update(id, { activa });
  }

  async toggleGrabacion(id: number, userId: number, rol: string): Promise<{ grabacion_activa: number }> {
    const t = await this.findById(id);
    if (rol !== 'ADMIN' && t.user_id !== userId) {
      throw new ForbiddenException('No tienes permiso sobre esta transmisión');
    }
    const nuevoEstado = t.grabacion_activa === 1 ? 0 : 1;
    await this.repo.update(id, { grabacion_activa: nuevoEstado });
    return { grabacion_activa: nuevoEstado };
  }

  async setGrabacion(id: number, userId: number, rol: string, estado: number): Promise<void> {
    const t = await this.findById(id);
    if (rol !== 'ADMIN' && t.user_id !== userId) {
      throw new ForbiddenException('No tienes permiso sobre esta transmisión');
    }
    await this.repo.update(id, { grabacion_activa: estado });
  }

  async eliminar(id: number, userId: number, rol: string): Promise<void> {
    const t = await this.findById(id);
    if (rol !== 'ADMIN' && t.user_id !== userId) {
      throw new ForbiddenException('No tienes permiso sobre esta transmisión');
    }

    // 1. Detener stream RTSP, FFmpeg en el gateway y grabación DVR activa antes de ocultar la cámara
    if (this.onBeforeCameraDeleted) {
      try {
        await this.onBeforeCameraDeleted(String(id));
      } catch (err) {
        this.logger.warn(`Error deteniendo stream previo a soft-delete de cámara ${id}: ${(err as Error).message}`);
      }
    }

    // 2. Eliminación lógica (soft delete) para preservar videos, detecciones IA, galería y estructura Drive
    await this.repo.update(id, {
      eliminada: 1,
      eliminada_en: new Date(),
      activa: 0,
      grabacion_activa: 0,
      ia_habilitada: 0,
      productor_id: null,
    });

    // 3. Notificar a los clientes conectados para actualizar el muro en vivo
    if (this.onAfterCameraDeleted) {
      try {
        await this.onAfterCameraDeleted(String(id));
      } catch (err) {
        this.logger.warn(`Error notificando eliminación de cámara ${id}: ${(err as Error).message}`);
      }
    }
  }

  async findByCameraId(cameraId: string, includeDeleted = false): Promise<Transmision | null> {
    const numericId = Number(cameraId);
    if (!Number.isFinite(numericId)) return null;
    const t = await this.repo.findOne({
      where: { id: numericId },
      relations: { gateway: true, usuario: true },
    });
    if (!t) return null;
    if (!includeDeleted && Number(t.eliminada) === 1) return null;
    return t;
  }

  /**
   * Verifica propiedad y devuelve el contexto ONVIF autorizado para enviar comandos al Gateway.
   */
  async getAuthorizedOnvifContext(cameraId: number, userId: number, rol: string) {
    const t = await this.findById(cameraId);
    if (rol !== 'ADMIN' && t.user_id !== userId) {
      throw new ForbiddenException('No tienes permiso sobre esta transmisión');
    }
    if (t.onvif_habilitado !== 1 || !t.onvif_host) {
      throw new BadRequestException('Esta cámara no tiene ONVIF habilitado');
    }
    if (!t.gateway) {
      throw new BadRequestException('Esta cámara no tiene un Gateway local asignado');
    }

    return {
      transmision: t,
      gatewayIdentificador: t.gateway.identificador,
      config: {
        cameraId: String(t.id),
        host: t.onvif_host,
        port: t.onvif_puerto || 80,
        username: t.onvif_usuario || undefined,
        password: t.onvif_password || undefined,
        profileToken: t.onvif_profile_token || undefined,
      },
    };
  }
}
