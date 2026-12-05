import { Entity, PrimaryGeneratedColumn, Column, ManyToOne, JoinColumn } from 'typeorm';
import { Usuario } from '../../usuarios/entities/usuario.entity';
import { DeteccionIa } from '../../detecciones/entities/deteccion-ia.entity';

export type GeminiUsoTipo = 'auto_evento' | 'analisis_profundo' | 'resumen_diario' | 'chat_consulta';

@Entity('gemini_uso_log')
export class GeminiUsoLog {
  @PrimaryGeneratedColumn({ type: 'bigint' })
  id: number;

  @Column({ nullable: true })
  user_id: number | null;

  @ManyToOne(() => Usuario, { onDelete: 'SET NULL', nullable: true })
  @JoinColumn({ name: 'user_id' })
  usuario: Usuario | null;

  @Column({ type: 'bigint', nullable: true })
  deteccion_id: number | null;

  @ManyToOne(() => DeteccionIa, { onDelete: 'SET NULL', nullable: true })
  @JoinColumn({ name: 'deteccion_id' })
  deteccion: DeteccionIa | null;

  @Column({
    type: 'enum',
    enum: ['auto_evento', 'analisis_profundo', 'resumen_diario', 'chat_consulta'],
  })
  tipo: GeminiUsoTipo;

  @Column({ type: 'varchar', length: 60 })
  modelo: string;

  @Column({ type: 'int', default: 0 })
  tokens_entrada: number;

  @Column({ type: 'int', default: 0 })
  tokens_salida: number;

  @Column({ type: 'decimal', precision: 10, scale: 6, default: 0 })
  costo_usd: number;

  @Column({ type: 'decimal', precision: 10, scale: 4, default: 0 })
  costo_pen: number;

  @Column({ type: 'int', nullable: true })
  latencia_ms: number | null;

  @Column({ type: 'datetime', default: () => 'CURRENT_TIMESTAMP' })
  creado_en: Date;
}
