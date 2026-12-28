import { Module } from '@nestjs/common';
import { ScheduleModule } from '@nestjs/schedule';
import { ConfigModule } from '@nestjs/config';
import { TypeOrmModule } from '@nestjs/typeorm';
import { ServeStaticModule } from '@nestjs/serve-static';
import { join } from 'path';

// Infraestructura existente
import { AppController } from './app.controller';
import { AppService } from './app.service';
import { MediasoupService } from './mediasoup/mediasoup.service';
import { SignalingGateway } from './signaling/signaling.gateway';
import { OnvifController } from './signaling/onvif.controller';
import { RecordingService } from './recording/recording.service';
import { DvrCleanerService } from './recording/dvr-cleaner.service';
import { GoogleDriveModule } from './google-drive/google-drive.module';
import { DvrUploaderService } from './recording/dvr-uploader.service';
import { EdgeUploadService } from './recording/edge-upload.service';
import { EdgeUploadController } from './recording/edge-upload.controller';
import { DvrAuditService } from './recording/dvr-audit.service';
import { DvrHealthController } from './recording/dvr-health.controller';
import { MetricasService } from './metricas/metricas.service';
import { MetricasController } from './metricas/metricas.controller';
import { TelegramService } from './telegram/telegram.service';
import { TelegramBotService } from './telegram/telegram-bot.service';
import { TelegramController } from './telegram/telegram.controller';

// Nueva capa: entidades TypeORM
import { Usuario } from './usuarios/entities/usuario.entity';
import { Gateway } from './gateways-db/entities/gateway.entity';
import { Transmision } from './transmisiones/entities/transmision.entity';
import { Grabacion } from './grabaciones/entities/grabacion.entity';
import { Log } from './logs/entities/log.entity';
import { DeteccionIa } from './detecciones/entities/deteccion-ia.entity';
import { GeminiUsoLog } from './gemini/entities/gemini-uso-log.entity';
import { PostprocesoJob } from './postproceso/entities/postproceso-job.entity';
import { TelegramSuscripcion } from './telegram/entities/telegram-suscripcion.entity';

// Nueva capa: módulos de autenticación y gobernanza
import { AuthModule } from './auth/auth.module';
import { UsuariosModule } from './usuarios/usuarios.module';
import { TransmisionesModule } from './transmisiones/transmisiones.module';
import { GatewaysDbModule } from './gateways-db/gateways-db.module';
import { GrabacionesModule } from './grabaciones/grabaciones.module';
import { LogsModule } from './logs/logs.module';
import { DeteccionesModule } from './detecciones/detecciones.module';
import { GeminiModule } from './gemini/gemini.module';
import { PostprocesoModule } from './postproceso/postproceso.module';
import { SeedService } from './seed/seed.service';

@Module({
  imports: [
    // Configuración global de variables de entorno
    ConfigModule.forRoot({ isGlobal: true }),

    // Scheduler para tareas DVR periódicas
    ScheduleModule.forRoot(),

    // Servir grabaciones estáticas en la ruta /videos
    ServeStaticModule.forRoot({
      rootPath: join(__dirname, '..', 'recordings'),
      serveRoot: '/videos',
    }),

    // Base de datos MySQL con TypeORM
    TypeOrmModule.forRoot({
      type: 'mysql',
      host: process.env.DB_HOST || 'localhost',
      port: +(process.env.DB_PORT || 3306),
      username: process.env.DB_USER || 'root',
      password: process.env.DB_PASS || '',
      database: process.env.DB_NAME || 'SCSSOPORGRAM',
      entities: [Usuario, Gateway, Transmision, Grabacion, Log, DeteccionIa, GeminiUsoLog, PostprocesoJob, TelegramSuscripcion],
      synchronize: false,
      timezone: 'local',
      extra: {
        connectionLimit: +(process.env.DB_POOL_LIMIT || 25),
      },
    }),

    // Repositorios del SeedService, DvrAuditService, MetricasService y Telegram
    TypeOrmModule.forFeature([Usuario, Log, DeteccionIa, Grabacion, Transmision, GeminiUsoLog, PostprocesoJob, TelegramSuscripcion]),

    // Módulos de auth y usuarios
    AuthModule,
    UsuariosModule,

    // Módulos de Phase 2
    TransmisionesModule,
    GatewaysDbModule,
    GrabacionesModule,
    GoogleDriveModule,
    LogsModule,
    DeteccionesModule,
    GeminiModule,
    PostprocesoModule,
  ],
  controllers: [AppController, OnvifController, EdgeUploadController, DvrHealthController, MetricasController, TelegramController],
  providers: [
    AppService,
    MediasoupService,
    RecordingService,
    SignalingGateway,
    DvrCleanerService,
    DvrUploaderService,
    EdgeUploadService,
    DvrAuditService,
    MetricasService,
    TelegramService,
    TelegramBotService,
    SeedService,      // ← crea el admin inicial al arrancar
  ],
})
export class AppModule { }
