import { Entity, PrimaryGeneratedColumn, Column, ManyToOne, JoinColumn } from 'typeorm';
import { Usuario } from '../../usuarios/entities/usuario.entity';

@Entity('telegram_suscripciones')
export class TelegramSuscripcion {
  @PrimaryGeneratedColumn()
  id: number;

  @Column({ type: 'int', unique: true })
  user_id: number;

  @ManyToOne(() => Usuario, { onDelete: 'CASCADE' })
  @JoinColumn({ name: 'user_id' })
  usuario: Usuario;

  @Column({ type: 'varchar', length: 64, nullable: true, unique: true })
  chat_id: string | null;

  @Column({ type: 'varchar', length: 100, nullable: true })
  telegram_username: string | null;

  @Column({ type: 'varchar', length: 100, nullable: true })
  telegram_first_name: string | null;

  @Column({ type: 'tinyint', default: 1 })
  habilitado: number;

  @Column({ type: 'varchar', length: 120, default: 'persona' })
  categorias: string;

  @Column({ type: 'tinyint', default: 0 })
  alertar_movimiento_onvif: number;

  @Column({ type: 'tinyint', default: 1 })
  esperar_gemini: number;

  @Column({ type: 'tinyint', default: 1 })
  dibujar_bbox: number;

  @Column({ type: 'decimal', precision: 3, scale: 2, default: 0.6 })
  confianza_min: number;

  @Column({ type: 'int', default: 45 })
  cooldown_seg: number;

  @Column({ type: 'text', nullable: true })
  camaras_silenciadas_json: string | null;

  @Column({ type: 'datetime', nullable: true })
  silenciado_hasta: Date | null;

  @Column({ type: 'varchar', length: 12, nullable: true })
  link_code: string | null;

  @Column({ type: 'datetime', nullable: true })
  link_code_expires_at: Date | null;

  @Column({ type: 'datetime', nullable: true })
  vinculado_en: Date | null;

  @Column({ type: 'datetime', default: () => 'CURRENT_TIMESTAMP' })
  actualizado_en: Date;
}
