import { Entity, PrimaryGeneratedColumn, Column, ManyToOne, JoinColumn, CreateDateColumn } from 'typeorm';
import { Usuario } from '../../usuarios/entities/usuario.entity';
import { Gateway } from '../../gateways-db/entities/gateway.entity';

@Entity('transmisiones')
export class Transmision {
  @PrimaryGeneratedColumn()
  id: number;

  @Column()
  user_id: number;

  @ManyToOne(() => Usuario, { onDelete: 'CASCADE' })
  @JoinColumn({ name: 'user_id' })
  usuario: Usuario;

  @Column({ nullable: true })
  gateway_id: number | null;

  @ManyToOne(() => Gateway, { onDelete: 'SET NULL', nullable: true })
  @JoinColumn({ name: 'gateway_id' })
  gateway: Gateway | null;

  @Column({ type: 'enum', enum: ['NAVEGADOR', 'RTSP'] })
  tipo_origen: 'NAVEGADOR' | 'RTSP';

  @Column({ type: 'varchar', length: 100 })
  nombre: string;

  @Column({ type: 'varchar', length: 500, nullable: true })
  url_rtsp: string | null;

  @Column({ type: 'varchar', length: 100, nullable: true })
  productor_id: string | null;

  @Column({ type: 'tinyint', default: 0 })
  activa: number;

  @Column({ type: 'tinyint', default: 0 })
  grabacion_activa: number;

  @Column({ type: 'tinyint', default: 0 })
  onvif_habilitado: number;

  @Column({ type: 'varchar', length: 150, nullable: true })
  onvif_host: string | null;

  @Column({ type: 'int', nullable: true })
  onvif_puerto: number | null;

  @Column({ type: 'varchar', length: 100, nullable: true })
  onvif_usuario: string | null;

  @Column({ type: 'varchar', length: 255, nullable: true })
  onvif_password: string | null;

  @Column({ type: 'varchar', length: 100, nullable: true })
  onvif_profile_token: string | null;

  @Column({ type: 'tinyint', default: 0 })
  soporta_ptz: number;

  @Column({ type: 'varchar', length: 100, nullable: true })
  fabricante: string | null;

  @Column({ type: 'varchar', length: 100, nullable: true })
  modelo: string | null;

  @Column({ type: 'int', default: 1080 })
  video_resolucion: number;

  @Column({ type: 'int', default: 20 })
  video_fps: number;

  @Column({ type: 'int', default: 2500 })
  video_bitrate_kbps: number;

  @Column({ type: 'varchar', length: 20, default: 'veryfast' })
  video_preset: string;

  @Column({ type: 'tinyint', default: 0 })
  ia_habilitada: number;

  @Column({ type: 'varchar', length: 255, default: 'person,dog,cat,car' })
  ia_clases: string;

  @Column({ type: 'decimal', precision: 3, scale: 2, default: 0.5 })
  ia_confianza_min: number;

  @Column({ type: 'tinyint', default: 1 })
  ia_fps: number;

  @Column({ type: 'tinyint', default: 0 })
  gemini_habilitado: number;

  @Column({ type: 'tinyint', default: 0 })
  eliminada: number;

  @Column({ type: 'datetime', nullable: true })
  eliminada_en: Date | null;

  @CreateDateColumn()
  creado_en: Date;
}
