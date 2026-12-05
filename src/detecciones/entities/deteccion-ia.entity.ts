import { Entity, PrimaryGeneratedColumn, Column, ManyToOne, JoinColumn } from 'typeorm';
import { Usuario } from '../../usuarios/entities/usuario.entity';
import { Transmision } from '../../transmisiones/entities/transmision.entity';
import { Grabacion } from '../../grabaciones/entities/grabacion.entity';

export type CategoriaDeteccion = 'persona' | 'animal' | 'vehiculo' | 'otro';

@Entity('detecciones_ia')
export class DeteccionIa {
  @PrimaryGeneratedColumn({ type: 'bigint' })
  id: number;

  @Column()
  user_id: number;

  @ManyToOne(() => Usuario, { onDelete: 'CASCADE' })
  @JoinColumn({ name: 'user_id' })
  usuario: Usuario;

  @Column()
  transmision_id: number;

  @ManyToOne(() => Transmision, { onDelete: 'CASCADE' })
  @JoinColumn({ name: 'transmision_id' })
  transmision: Transmision;

  @Column({ nullable: true })
  grabacion_id: number | null;

  @ManyToOne(() => Grabacion, { onDelete: 'SET NULL', nullable: true })
  @JoinColumn({ name: 'grabacion_id' })
  grabacion: Grabacion | null;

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

  @Column({ type: 'varchar', length: 500, nullable: true })
  snapshot_ruta: string | null;

  @Column({ type: 'datetime' })
  detectado_en: Date;

  @Column({ type: 'datetime', nullable: true })
  fin_en: Date | null;

  @Column({ type: 'int', nullable: true })
  segundo_offset: number | null;

  @Column({ type: 'datetime', default: () => 'CURRENT_TIMESTAMP' })
  creado_en: Date;
}
