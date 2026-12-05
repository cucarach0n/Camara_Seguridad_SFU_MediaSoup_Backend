import { Module } from '@nestjs/common';
import { TypeOrmModule } from '@nestjs/typeorm';
import { DeteccionIa } from './entities/deteccion-ia.entity';
import { Grabacion } from '../grabaciones/entities/grabacion.entity';
import { Transmision } from '../transmisiones/entities/transmision.entity';
import { Usuario } from '../usuarios/entities/usuario.entity';
import { GoogleDriveModule } from '../google-drive/google-drive.module';
import { DeteccionesService } from './detecciones.service';
import { DeteccionesController } from './detecciones.controller';

@Module({
  imports: [
    TypeOrmModule.forFeature([DeteccionIa, Grabacion, Transmision, Usuario]),
    GoogleDriveModule,
  ],
  controllers: [DeteccionesController],
  providers: [DeteccionesService],
  exports: [DeteccionesService],
})
export class DeteccionesModule {}
