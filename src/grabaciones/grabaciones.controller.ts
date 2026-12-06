import { Controller, Get, Delete, Param, Query, Request, UseGuards, ParseIntPipe, Res, HttpStatus } from '@nestjs/common';
import { GrabacionesService } from './grabaciones.service';
import { JwtAuthGuard } from '../auth/guards/jwt-auth.guard';
import * as fs from 'fs';
import type { Response } from 'express';
import { GoogleDriveService } from '../google-drive/google-drive.service';
import { resolveRecordingPath } from '../recording/storage-path.util';

@Controller('grabaciones')
@UseGuards(JwtAuthGuard)
export class GrabacionesController {
  private readonly STREAM_CHUNK_BYTES = 4 * 1024 * 1024; // 4 MB para rangos abiertos (bytes=start-)
  private readonly CACHE_TTL_MS = 60 * 1000;
  private recordCache = new Map<string, { record: any; expiresAt: number }>();

  constructor(
    private service: GrabacionesService,
    private driveService: GoogleDriveService
  ) { }

  private async getCachedRecord(id: number, userId: number, rol: string) {
    const key = `${id}:${userId}:${rol}`;
    const cached = this.recordCache.get(key);
    const now = Date.now();
    if (cached && cached.expiresAt > now) {
      return cached.record;
    }
    const record = await this.service.getById(id, userId, rol);
    if (this.recordCache.size > 300) {
      for (const [k, v] of this.recordCache.entries()) {
        if (v.expiresAt <= now) this.recordCache.delete(k);
      }
    }
    this.recordCache.set(key, { record, expiresAt: now + this.CACHE_TTL_MS });
    return record;
  }

  private invalidateRecordCache(id: number) {
    const prefix = `${id}:`;
    for (const k of this.recordCache.keys()) {
      if (k.startsWith(prefix)) this.recordCache.delete(k);
    }
  }

  @Get()
  listar(@Request() req, @Query('fecha') fecha?: string) {
    return this.service.getList(req.user.id, req.user.rol, fecha);
  }

  @Get('calendario')
  calendario(
    @Request() req,
    @Query('mes') mes?: string,
    @Query('includeLatest') includeLatest?: string,
  ) {
    const withLatest = includeLatest === '1' || includeLatest === 'true';
    return this.service.getCalendarSummary(req.user.id, req.user.rol, mes, withLatest);
  }

  @Get(':id')
  obtenerUno(@Param('id', ParseIntPipe) id: number, @Request() req) {
    return this.service.getById(id, req.user.id, req.user.rol);
  }

  @Delete(':id')
  async eliminar(@Param('id', ParseIntPipe) id: number, @Request() req) {
    await this.service.delete(id, req.user.id, req.user.rol);
    this.invalidateRecordCache(id);
    return { success: true, message: 'Grabación eliminada correctamente' };
  }

  @Get('stream/:id')
  async streamVideo(@Param('id', ParseIntPipe) id: number, @Request() req, @Res() res: Response) {
    try {
      const record = await this.getCachedRecord(id, req.user.id, req.user.rol);

      const localPath = resolveRecordingPath(record.ruta_archivo, record.nombre_archivo);
      const localStat = await fs.promises.stat(localPath).catch(() => null);

      if (localStat && localStat.isFile()) {
        // Stream local file con rangos acotados y liberación segura de stream
        const fileSize = localStat.size;
        const range = req.headers.range;
        const contentType = record.nombre_archivo.endsWith('.webm') ? 'video/webm' : 'video/mp4';

        if (range) {
          const parts = range.replace(/bytes=/, '').split('-');
          const start = parseInt(parts[0], 10);
          if (isNaN(start) || start < 0 || start >= fileSize) {
            res.writeHead(416, { 'Content-Range': `bytes */${fileSize}` });
            res.end();
            return;
          }
          const requestedEnd = parts[1] ? parseInt(parts[1], 10) : Math.min(start + this.STREAM_CHUNK_BYTES - 1, fileSize - 1);
          const end = Math.min(isNaN(requestedEnd) ? fileSize - 1 : requestedEnd, fileSize - 1);
          const chunksize = (end - start) + 1;
          const file = fs.createReadStream(localPath, { start, end });
          const head = {
            'Content-Range': `bytes ${start}-${end}/${fileSize}`,
            'Accept-Ranges': 'bytes',
            'Content-Length': chunksize,
            'Content-Type': contentType,
            'Cache-Control': 'private, max-age=3600',
          };
          res.writeHead(206, head);
          file.pipe(res);

          file.on('error', () => {
            if (!res.headersSent) res.status(500).end();
            else res.end();
          });
          req.on('close', () => {
            if (!file.destroyed) file.destroy();
          });
        } else {
          const file = fs.createReadStream(localPath);
          const head = {
            'Content-Length': fileSize,
            'Accept-Ranges': 'bytes',
            'Content-Type': contentType,
            'Cache-Control': 'private, max-age=3600',
          };
          res.writeHead(200, head);
          file.pipe(res);
          req.on('close', () => {
            if (!file.destroyed) file.destroy();
          });
        }
      } else if (record.url_drive) {
        // Extract fileId from Drive URL: https://drive.google.com/file/d/FILE_ID/view
        const match = record.url_drive.match(/\/d\/([a-zA-Z0-9_-]+)\//);
        if (match && match[1]) {
          const fileId = match[1];
          let effectiveRange = req.headers.range;
          // Acotar rangos abiertos hacia Google Drive para evitar descargar archivos completos en sondeos iniciales
          if (effectiveRange && /^bytes=\d+-\s*$/.test(effectiveRange) && record.tamanio_bytes) {
            const start = parseInt(effectiveRange.replace(/bytes=/, '').replace('-', ''), 10);
            const total = Number(record.tamanio_bytes);
            if (!isNaN(start) && total > start) {
              const cappedEnd = Math.min(start + this.STREAM_CHUNK_BYTES - 1, total - 1);
              effectiveRange = `bytes=${start}-${cappedEnd}`;
            }
          }
          const driveRes = await this.driveService.getFileStream(fileId, effectiveRange);

          const head: any = {
            'Accept-Ranges': 'bytes',
            'Cache-Control': 'private, max-age=3600',
          };
          
          const driveHeaders: any = driveRes.headers || {};
          let driveContentType;
          
          if (typeof driveHeaders.forEach === 'function') {
            driveHeaders.forEach((v, k) => {
              const lowK = k.toLowerCase();
              if (lowK === 'content-length' || lowK === 'content-range' || lowK === 'content-type') {
                head[lowK] = v;
                if (lowK === 'content-type') driveContentType = v;
              }
            });
          } else {
            for (const [k, v] of Object.entries(driveHeaders)) {
              const lowK = k.toLowerCase();
              if (lowK === 'content-length' || lowK === 'content-range' || lowK === 'content-type') {
                head[lowK] = v;
                if (lowK === 'content-type') driveContentType = v;
              }
            }
          }
          
          // Interceptar Content-Type genérico
          if (!driveContentType || driveContentType === 'application/octet-stream') {
            head['content-type'] = record.nombre_archivo.endsWith('.webm') ? 'video/webm' : 'video/mp4';
          }
          
          res.writeHead(driveRes.status, head);
          driveRes.data.pipe(res);

          driveRes.data.on('error', (err) => {
            console.error('[DriveStream] Stream error:', err);
          });

          // 3. Evitamos que el servidor colapse si el usuario cierra el video o adelanta
          req.on('close', () => {
            if (!driveRes.data.destroyed) {
              driveRes.data.destroy();
            }
          });
        } else {
          res.status(HttpStatus.NOT_FOUND).send('Drive URL inválida');
        }
      } else {
        res.status(HttpStatus.NOT_FOUND).send('Video no encontrado');
      }
    } catch (e) {
      res.status(HttpStatus.INTERNAL_SERVER_ERROR).send(e.message);
    }
  }
}
