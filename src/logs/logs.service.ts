import { Injectable, Logger } from '@nestjs/common';
import { InjectRepository } from '@nestjs/typeorm';
import { Repository } from 'typeorm';
import { Log, LogType } from './entities/log.entity';

@Injectable()
export class LogsService {
  private readonly logger = new Logger(LogsService.name);

  constructor(
    @InjectRepository(Log)
    private logsRepository: Repository<Log>,
  ) {}

  async log(tipo: LogType, origen: string, mensaje: string, camara_id?: string, detalles?: any) {
    try {
      const logEntry = this.logsRepository.create({
        tipo,
        origen,
        camara_id: camara_id || null,
        mensaje,
        detalles: detalles ? JSON.stringify(detalles) : null,
      });
      await this.logsRepository.save(logEntry);
    } catch (error) {
      this.logger.error(`Error al guardar log en base de datos: ${error.message}`);
    }
  }

  async info(origen: string, mensaje: string, camara_id?: string, detalles?: any) {
    await this.log(LogType.INFO, origen, mensaje, camara_id, detalles);
    this.logger.log(`[${origen}] ${mensaje}`);
  }

  async warning(origen: string, mensaje: string, camara_id?: string, detalles?: any) {
    await this.log(LogType.WARNING, origen, mensaje, camara_id, detalles);
    this.logger.warn(`[${origen}] ${mensaje}`);
  }

  async error(origen: string, mensaje: string, camara_id?: string, detalles?: any) {
    await this.log(LogType.ERROR, origen, mensaje, camara_id, detalles);
    this.logger.error(`[${origen}] ${mensaje}`);
  }
}
