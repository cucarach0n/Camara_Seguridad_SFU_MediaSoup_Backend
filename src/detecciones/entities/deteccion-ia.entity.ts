import { Entity, PrimaryGeneratedColumn, Column, ManyToOne, JoinColumn } from 'typeorm';
import { Usuario } from '../../usuarios/entities/usuario.entity';
import { Transmision } from '../../transmisiones/entities/transmision.entity';
import { Grabacion } from '../../grabaciones/entities/grabacion.entity';

export type CategoriaDeteccion = 'persona' | 'animal' | 'vehiculo' | 'otro';
export type OrigenDeteccion = 'gateway_rt' | 'colab_post' | 'fusionado';
export type GeminiEstado = 'pendiente' | 'procesado' | 'omitido' | 'error';
export type GeminiRiesgo = 'bajo' | 'medio' | 'alto' | 'critico';

@Entity('detecciones_ia')
export class DeteccionIa {
  @PrimaryGeneratedColumn({ type: 'bigint' })
  id: number;

  @Column()
  user_id: number;

  @ManyToOne(() => Usuario, { onDelete: 'CASCADE' })
  @JoinColumn({ name: 'user_id' })
  usuario: Usuario;

  @Column({ nullable: true })
  transmision_id: number | null;

  @ManyToOne(() => Transmision, { onDelete: 'SET NULL', nullable: true })
  @JoinColumn({ name: 'transmision_id' })
  transmision: Transmision | null;

  @Column({ type: 'varchar', length: 100, nullable: true })
  camara_nombre: string | null;

  @Column({ nullable: true })
  grabacion_id: number | null;

  @ManyToOne(() => Grabacion, { onDelete: 'SET NULL', nullable: true })
  @JoinColumn({ name: 'grabacion_id' })
  grabacion: Grabacion | null;

  @Column({ type: 'enum', enum: ['gateway_rt', 'colab_post', 'fusionado'], default: 'gateway_rt' })
  origen: OrigenDeteccion;

  @Column({ type: 'bigint', nullable: true })
  postproceso_job_id: number | null;

  @Column({ type: 'varchar', length: 80, nullable: true })
  modelo_detector: string | null;

  @Column({ type: 'varchar', length: 64, nullable: true })
  track_id: string | null;

  @Column({ type: 'varchar', length: 50 })
  clase: string;

  @Column({ type: 'enum', enum: ['persona', 'animal', 'vehiculo', 'otro'], default: 'otro' })
  categoria: CategoriaDeteccion;

  @Column({ type: 'decimal', precision: 4, scale: 3 })
  confianza: number;

  @Column({ type: 'int', default: 1 })
  cantidad: number;

  @Column({ type: 'text', nullable: true })
  bbox_json: string | null;

  @Column({ type: 'text', nullable: true })
  metadata_json: string | null;

  @Column({ type: 'varchar', length: 500, nullable: true })
  snapshot_ruta: string | null;

  @Column({ type: 'tinyint', default: 0 })
  subido_drive: number;

  @Column({ type: 'varchar', length: 500, nullable: true })
  url_drive: string | null;

  @Column({ type: 'varchar', length: 128, nullable: true })
  drive_file_id: string | null;

  @Column({ type: 'int', nullable: true })
  tamanio_bytes: number | null;

  @Column({
    type: 'enum',
    enum: ['pendiente', 'procesado', 'omitido', 'error'],
    nullable: true,
    default: null,
  })
  gemini_estado: GeminiEstado | null;

  @Column({ type: 'tinyint', nullable: true, default: null })
  gemini_falsa_alarma: number | null;

  @Column({
    type: 'enum',
    enum: ['bajo', 'medio', 'alto', 'critico'],
    nullable: true,
    default: null,
  })
  gemini_riesgo: GeminiRiesgo | null;

  @Column({ type: 'varchar', length: 500, nullable: true })
  gemini_resumen: string | null;

  @Column({ type: 'text', nullable: true })
  gemini_detalle: string | null;

  @Column({ type: 'varchar', length: 300, nullable: true })
  gemini_etiquetas: string | null;

  @Column({ type: 'varchar', length: 60, nullable: true })
  gemini_modelo: string | null;

  @Column({ type: 'datetime' })
  detectado_en: Date;

  @Column({ type: 'datetime', nullable: true })
  fin_en: Date | null;

  @Column({ type: 'int', nullable: true })
  segundo_offset: number | null;

  @Column({ type: 'datetime', default: () => 'CURRENT_TIMESTAMP' })
  creado_en: Date;
}
