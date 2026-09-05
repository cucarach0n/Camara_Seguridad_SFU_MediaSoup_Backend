import { Entity, Column, PrimaryGeneratedColumn, CreateDateColumn } from 'typeorm';

export enum LogType {
  INFO = 'INFO',
  WARNING = 'WARNING',
  ERROR = 'ERROR',
}

@Entity('logs')
export class Log {
  @PrimaryGeneratedColumn()
  id: number;

  @Column({
    type: 'enum',
    enum: LogType,
    default: LogType.INFO,
  })
  tipo: LogType;

  @Column({ type: 'varchar', length: 50 })
  origen: string;

  @Column({ type: 'varchar', length: 50, nullable: true })
  camara_id: string | null;

  @Column({ type: 'text' })
  mensaje: string;

  @Column({ type: 'text', nullable: true })
  detalles: string | null;

  @CreateDateColumn()
  creado_en: Date;
}
