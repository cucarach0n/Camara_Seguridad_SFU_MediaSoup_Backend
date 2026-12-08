import { Module } from '@nestjs/common';
import { TypeOrmModule } from '@nestjs/typeorm';
import { PostprocesoJob } from './entities/postproceso-job.entity';
import { Grabacion } from '../grabaciones/entities/grabacion.entity';
import { DeteccionIa } from '../detecciones/entities/deteccion-ia.entity';
import { DeteccionesModule } from '../detecciones/detecciones.module';
import { GoogleDriveModule } from '../google-drive/google-drive.module';
import { LogsModule } from '../logs/logs.module';
import { WorkerAuthGuard } from './guards/worker-auth.guard';
import { PostprocesoService } from './postproceso.service';
import { PostprocesoController } from './postproceso.controller';

@Module({
  imports: [
    TypeOrmModule.forFeature([PostprocesoJob, Grabacion, DeteccionIa]),
    DeteccionesModule,
    GoogleDriveModule,
    LogsModule,
  ],
  controllers: [PostprocesoController],
  providers: [PostprocesoService, WorkerAuthGuard],
  exports: [PostprocesoService],
})
export class PostprocesoModule {}
