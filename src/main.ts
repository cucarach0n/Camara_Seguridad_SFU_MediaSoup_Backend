import { NestFactory } from '@nestjs/core';
import { AppModule } from './app.module';
import { NestExpressApplication } from '@nestjs/platform-express';
import * as dotenv from 'dotenv';
import * as zlib from 'zlib';
import * as express from 'express';
import type { Request, Response, NextFunction } from 'express';
import { join } from 'path';

dotenv.config();

// Forzar zona horaria local en Linux/macOS (en Windows los binarios MinGW de FFmpeg no reconocen IANA 'America/Lima' y caen a UTC)
if (process.platform !== 'win32') {
  process.env.TZ = process.env.TZ || 'America/Lima';
}

async function bootstrap() {
  const app = await NestFactory.create<NestExpressApplication>(AppModule);

  // Permitir lotes de postprocesamiento (Colab) con snapshots Base64 de hasta 15 MB
  app.use(express.json({ limit: '15mb' }));
  app.use(express.urlencoded({ limit: '15mb', extended: true }));

  // Compresión gzip ligera para respuestas JSON (>= 1 KB) sin interferir con streams binarios (video/imagen)
  app.use((req: Request, res: Response, next: NextFunction) => {
    const acceptEncoding = String(req.headers['accept-encoding'] || '');
    if (!acceptEncoding.includes('gzip')) {
      return next();
    }

    const originalJson = res.json.bind(res);
    res.json = ((body: any) => {
      try {
        const rawBuf = Buffer.from(JSON.stringify(body), 'utf8');
        if (rawBuf.length < 1024 || res.headersSent) {
          return originalJson(body);
        }
        zlib.gzip(rawBuf, (err, compressed) => {
          if (res.headersSent) return;
          if (err || compressed.length >= rawBuf.length) {
            res.setHeader('Content-Type', 'application/json; charset=utf-8');
            res.setHeader('Content-Length', String(rawBuf.length));
            res.end(rawBuf);
            return;
          }
          res.setHeader('Content-Type', 'application/json; charset=utf-8');
          res.setHeader('Content-Encoding', 'gzip');
          res.vary('Accept-Encoding');
          res.setHeader('Content-Length', String(compressed.length));
          res.end(compressed);
        });
        return res;
      } catch {
        return originalJson(body);
      }
    }) as any;

    next();
  });
  
  // Agregar prefijo global para todas las rutas del API (soluciona colisión con Frontend)
  app.setGlobalPrefix('api');
  
  app.enableCors({ origin: '*' });

  app.useStaticAssets(join(__dirname, '..', 'recordings'), {
    prefix: '/recordings/',
  });

  app.enableShutdownHooks();

  const port = process.env.PORT || 3000;
  await app.listen(port);
  console.log(`Backend Mediasoup is running on port ${port}`);
}
bootstrap();
