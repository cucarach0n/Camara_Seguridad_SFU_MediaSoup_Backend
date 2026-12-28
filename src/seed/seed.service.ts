import { Injectable, OnApplicationBootstrap, Logger } from '@nestjs/common';
import { InjectRepository } from '@nestjs/typeorm';
import { Repository } from 'typeorm';
import * as bcrypt from 'bcryptjs';
import { Usuario } from '../usuarios/entities/usuario.entity';

@Injectable()
export class SeedService implements OnApplicationBootstrap {
  private readonly logger = new Logger(SeedService.name);

  constructor(
    @InjectRepository(Usuario)
    private usuariosRepo: Repository<Usuario>,
  ) {}

  async onApplicationBootstrap() {
    await this.seedAdmin();
    await this.ensurePerformanceIndexes();
    await this.ensureTelegramTable();
  }

  private async ensureTelegramTable() {
    try {
      await this.usuariosRepo.manager.query(`
        CREATE TABLE IF NOT EXISTS telegram_suscripciones (
          id INT AUTO_INCREMENT PRIMARY KEY,
          user_id INT NOT NULL UNIQUE,
          chat_id VARCHAR(64) NULL UNIQUE,
          telegram_username VARCHAR(100) NULL,
          telegram_first_name VARCHAR(100) NULL,
          habilitado TINYINT(1) NOT NULL DEFAULT 1,
          categorias VARCHAR(120) NOT NULL DEFAULT 'persona',
          alertar_movimiento_onvif TINYINT(1) NOT NULL DEFAULT 0,
          esperar_gemini TINYINT(1) NOT NULL DEFAULT 1,
          dibujar_bbox TINYINT(1) NOT NULL DEFAULT 1,
          confianza_min DECIMAL(3,2) NOT NULL DEFAULT 0.60,
          cooldown_seg INT NOT NULL DEFAULT 45,
          camaras_silenciadas_json TEXT NULL,
          silenciado_hasta DATETIME NULL,
          link_code VARCHAR(12) NULL,
          link_code_expires_at DATETIME NULL,
          vinculado_en DATETIME NULL,
          actualizado_en DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
          CONSTRAINT fk_tg_susc_user FOREIGN KEY (user_id) REFERENCES usuarios(id) ON DELETE CASCADE
        ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4
      `);
      this.logger.log('Tabla telegram_suscripciones verificada/creada.');
    } catch (err) {
      this.logger.warn(
        `No se pudo verificar/crear tabla telegram_suscripciones: ${(err as Error).message}`,
      );
    }
  }

  private async ensurePerformanceIndexes() {
    const specs: Array<{ table: string; name: string; columns: string }> = [
      { table: 'grabaciones', name: 'idx_grabaciones_user_creado', columns: '(user_id, creado_en)' },
      { table: 'grabaciones', name: 'idx_grabaciones_creado', columns: '(creado_en)' },
      { table: 'detecciones_ia', name: 'idx_detecciones_user_fecha', columns: '(user_id, detectado_en)' },
      { table: 'detecciones_ia', name: 'idx_detecciones_fecha', columns: '(detectado_en)' },
      { table: 'detecciones_ia', name: 'idx_detecciones_grabacion', columns: '(grabacion_id, detectado_en)' },
      { table: 'detecciones_ia', name: 'idx_detecciones_trans_fecha', columns: '(transmision_id, detectado_en)' },
    ];

    for (const spec of specs) {
      try {
        const existing: Array<{ cnt: number }> = await this.usuariosRepo.manager.query(
          `SELECT COUNT(1) AS cnt
           FROM information_schema.statistics
           WHERE table_schema = DATABASE()
             AND table_name = ?
             AND index_name = ?`,
          [spec.table, spec.name],
        );
        if (Number(existing?.[0]?.cnt || 0) === 0) {
          await this.usuariosRepo.manager.query(
            `CREATE INDEX ${spec.name} ON ${spec.table} ${spec.columns}`,
          );
          this.logger.log(`Índice de rendimiento creado: ${spec.table}.${spec.name}`);
        }
      } catch (err) {
        this.logger.warn(
          `No se pudo verificar/crear índice ${spec.table}.${spec.name}: ${(err as Error).message}`,
        );
      }
    }
  }

  private async seedAdmin() {
    const adminUsername = process.env.ADMIN_USERNAME || 'admin';
    const adminPassword = process.env.ADMIN_PASSWORD || 'Admin123!';

    const existing = await this.usuariosRepo.findOne({
      where: { rol: 'ADMIN' },
    });

    if (existing) {
      this.logger.log(`Usuario ADMIN ya existe: '${existing.username}'. Seed omitido.`);
      return;
    }

    const password_hash = await bcrypt.hash(adminPassword, 10);
    const admin = this.usuariosRepo.create({
      username: adminUsername,
      password_hash,
      rol: 'ADMIN',
      activo: 1,
    });
    await this.usuariosRepo.save(admin);
    this.logger.log(`✅ Usuario ADMIN creado: '${adminUsername}'. Cambia la contraseña en producción.`);
  }
}
