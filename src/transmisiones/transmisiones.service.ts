import { Injectable, Logger, NotFoundException, ForbiddenException, BadRequestException, OnModuleInit } from '@nestjs/common';
import { InjectRepository } from '@nestjs/typeorm';
import { Repository } from 'typeorm';
import { IsString, IsNotEmpty, IsEnum, IsOptional, IsNumber, IsBoolean } from 'class-validator';
import { Transmision } from './entities/transmision.entity';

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
}

@Injectable()
export class TransmisionesService implements OnModuleInit {
  private readonly logger = new Logger(TransmisionesService.name);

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

  async registrar(dto: CreateTransmisionDto, userId: number): Promise<Transmision> {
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
    });
    return this.repo.save(t);
  }

  async getList(userId: number, rol: string): Promise<Transmision[]> {
    const query = this.repo.createQueryBuilder('t')
      .leftJoinAndSelect('t.usuario', 'u')
      .leftJoinAndSelect('t.gateway', 'g')
      .orderBy('t.creado_en', 'DESC');

    if (rol !== 'ADMIN') {
      query.where('t.user_id = :userId', { userId });
    }
    return query.getMany();
  }

  async findById(id: number): Promise<Transmision> {
    const t = await this.repo.findOne({ where: { id }, relations: { gateway: true } });
    if (!t) throw new NotFoundException(`Transmisión ${id} no encontrada`);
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
    await this.repo.delete(id);
  }

  async findByCameraId(cameraId: string): Promise<Transmision | null> {
    // cameraId en el signaling gateway puede ser el nombre o un identificador
    return this.repo.findOne({ where: { id: +cameraId }, relations: { gateway: true } });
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
