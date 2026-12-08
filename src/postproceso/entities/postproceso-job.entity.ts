import { Entity, PrimaryGeneratedColumn, Column, ManyToOne, JoinColumn } from 'typeorm';
import { Grabacion } from '../../grabaciones/entities/grabacion.entity';

export type PostprocesoEstado = 'pendiente' | 'procesando' | 'completado' | 'error';

@Entity('postproceso_jobs')
export class PostprocesoJob {
  @PrimaryGeneratedColumn({ type: 'bigint' })
  id: number;

  @Column({ type: 'int' })
  grabacion_id: number;

  @ManyToOne(() => Grabacion, { onDelete: 'CASCADE' })
  @JoinColumn({ name: 'grabacion_id' })
  grabacion: Grabacion;

  @Column({ type: 'varchar', length: 64, default: 'qwen25vl_3b' })
  pipeline: string;

  @Column({ type: 'varchar', length: 100, nullable: true })
  modelo_version: string | null;

  @Column({
    type: 'enum',
    enum: ['pendiente', 'procesando', 'completado', 'error'],
    default: 'pendiente',
  })
  estado: PostprocesoEstado;

  @Column({ type: 'varchar', length: 100, nullable: true })
  worker_id: string | null;

  @Column({ type: 'tinyint', default: 0 })
  intentos: number;

  @Column({ type: 'tinyint', default: 0 })
  progreso_pct: number;

  @Column({ type: 'datetime', nullable: true })
  locked_until: Date | null;

  @Column({ type: 'int', nullable: true })
  frames_procesados: number | null;

  @Column({ type: 'int', default: 0 })
  detecciones_creadas: number;

  @Column({ type: 'int', default: 0 })
  detecciones_fusionadas: number;

  @Column({ type: 'int', nullable: true })
  duracion_ms: number | null;

  @Column({ type: 'text', nullable: true })
  resumen_clip: string | null;

  @Column({ type: 'varchar', length: 500, nullable: true })
  error_msg: string | null;

  @Column({ type: 'datetime', nullable: true })
  iniciado_en: Date | null;

  @Column({ type: 'datetime', nullable: true })
  finalizado_en: Date | null;

  @Column({ type: 'datetime', default: () => 'CURRENT_TIMESTAMP' })
  creado_en: Date;

  @Column({ type: 'datetime', default: () => 'CURRENT_TIMESTAMP' })
  actualizado_en: Date;
}
