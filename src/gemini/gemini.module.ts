import { Module } from '@nestjs/common';
import { TypeOrmModule } from '@nestjs/typeorm';
import { DeteccionIa } from '../detecciones/entities/deteccion-ia.entity';
import { Transmision } from '../transmisiones/entities/transmision.entity';
import { GeminiUsoLog } from './entities/gemini-uso-log.entity';
import { GoogleDriveModule } from '../google-drive/google-drive.module';
import { LogsModule } from '../logs/logs.module';
import { GeminiService } from './gemini.service';
import { GeminiController } from './gemini.controller';

@Module({
  imports: [
    TypeOrmModule.forFeature([DeteccionIa, Transmision, GeminiUsoLog]),
    GoogleDriveModule,
    LogsModule,
  ],
  controllers: [GeminiController],
  providers: [GeminiService],
  exports: [GeminiService],
})
export class GeminiModule {}
