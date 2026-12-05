import { Module } from '@nestjs/common';
import { TypeOrmModule } from '@nestjs/typeorm';
import { DeteccionIa } from './entities/deteccion-ia.entity';
import { Grabacion } from '../grabaciones/entities/grabacion.entity';
import { DeteccionesService } from './detecciones.service';
import { DeteccionesController } from './detecciones.controller';

@Module({
  imports: [TypeOrmModule.forFeature([DeteccionIa, Grabacion])],
  controllers: [DeteccionesController],
  providers: [DeteccionesService],
  exports: [DeteccionesService],
})
export class DeteccionesModule {}
