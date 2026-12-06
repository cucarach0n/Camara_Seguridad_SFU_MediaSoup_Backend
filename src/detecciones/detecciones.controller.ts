import {
  Controller,
  Get,
  Delete,
  Param,
  Query,
  Request,
  Res,
  UseGuards,
  ParseIntPipe,
  HttpStatus,
} from '@nestjs/common';
import * as fs from 'fs';
import sharp from 'sharp';
import type { Response } from 'express';
import { JwtAuthGuard } from '../auth/guards/jwt-auth.guard';
import { GoogleDriveService } from '../google-drive/google-drive.service';
import { DeteccionesService } from './detecciones.service';

interface CachedImageMeta {
  localPath: string | null;
  driveFileId: string | null;
  fileName: string;
  expiresAt: number;
}

@Controller('detecciones')
@UseGuards(JwtAuthGuard)
export class DeteccionesController {
  private readonly META_CACHE_TTL_MS = 5 * 60 * 1000;
  private readonly MAX_META_CACHE = 500;
  private readonly MAX_THUMB_CACHE = 300;
  private readonly THUMB_WIDTH = 160;
  private readonly MAX_DRIVE_THUMB_BYTES = 6 * 1024 * 1024;

  private imageMetaCache = new Map<string, CachedImageMeta>();
  private thumbCache = new Map<number, Buffer>();

  constructor(
    private readonly service: DeteccionesService,
    private readonly driveService: GoogleDriveService,
  ) {}

  private async getCachedImageMeta(id: number, userId: number, rol: string) {
    const key = `${id}:${userId}:${rol}`;
    const now = Date.now();
    const cached = this.imageMetaCache.get(key);
    if (cached && cached.expiresAt > now) {
      return cached;
    }

    const meta = await this.service.obtenerImagenAutorizada(id, userId, rol);
    if (this.imageMetaCache.size >= this.MAX_META_CACHE) {
      for (const [k, v] of this.imageMetaCache.entries()) {
        if (v.expiresAt <= now) this.imageMetaCache.delete(k);
      }
      if (this.imageMetaCache.size >= this.MAX_META_CACHE) {
        const oldestKey = this.imageMetaCache.keys().next().value;
        if (oldestKey) this.imageMetaCache.delete(oldestKey);
      }
    }

    const entry: CachedImageMeta = {
      localPath: meta.localPath,
      driveFileId: meta.driveFileId,
      fileName: meta.fileName,
      expiresAt: now + this.META_CACHE_TTL_MS,
    };
    this.imageMetaCache.set(key, entry);
    return entry;
  }

  private getThumbFromCache(id: number): Buffer | undefined {
    const buf = this.thumbCache.get(id);
    if (buf) {
      // Refrescar orden LRU
      this.thumbCache.delete(id);
      this.thumbCache.set(id, buf);
    }
    return buf;
  }

  private setThumbCache(id: number, buf: Buffer) {
    if (this.thumbCache.has(id)) {
      this.thumbCache.delete(id);
    } else if (this.thumbCache.size >= this.MAX_THUMB_CACHE) {
      const oldestId = this.thumbCache.keys().next().value;
      if (oldestId !== undefined) this.thumbCache.delete(oldestId);
    }
    this.thumbCache.set(id, buf);
  }

  private invalidateImageCache(id: number) {
    this.thumbCache.delete(id);
    const prefix = `${id}:`;
    for (const k of this.imageMetaCache.keys()) {
      if (k.startsWith(prefix)) this.imageMetaCache.delete(k);
    }
  }

  private readStreamToBuffer(stream: NodeJS.ReadableStream, maxBytes: number): Promise<Buffer> {
    return new Promise((resolve, reject) => {
      const chunks: Buffer[] = [];
      let total = 0;
      stream.on('data', (chunk: Buffer | Uint8Array) => {
        const buf = Buffer.isBuffer(chunk) ? chunk : Buffer.from(chunk);
        total += buf.length;
        if (total > maxBytes) {
          if (typeof (stream as any).destroy === 'function') (stream as any).destroy();
          reject(new Error('Imagen demasiado grande para miniatura'));
          return;
        }
        chunks.push(buf);
      });
      stream.on('end', () => resolve(Buffer.concat(chunks, total)));
      stream.on('error', reject);
    });
  }

  @Get()
  listar(
    @Request() req,
    @Query('fecha') fecha?: string,
    @Query('transmisionId') transmisionId?: string,
    @Query('categoria') categoria?: string,
    @Query('clase') clase?: string,
    @Query('riesgo') riesgo?: string,
    @Query('q') q?: string,
    @Query('ocultarFalsas') ocultarFalsas?: string,
    @Query('soloConGemini') soloConGemini?: string,
    @Query('order') order?: string,
    @Query('limit') limit?: string,
    @Query('fields') fields?: string,
  ) {
    return this.service.listar(req.user.id, req.user.rol, {
      fecha,
      transmisionId: transmisionId ? parseInt(transmisionId, 10) : undefined,
      categoria,
      clase,
      riesgo,
      q,
      ocultarFalsas: ocultarFalsas === 'true' || ocultarFalsas === '1',
      soloConGemini: soloConGemini === 'true' || soloConGemini === '1',
      order: order?.toLowerCase() === 'desc' ? 'DESC' : 'ASC',
      limit: limit ? parseInt(limit, 10) : undefined,
      fields: fields === 'timeline' ? 'timeline' : 'full',
    });
  }

  @Get('galeria')
  listarGaleria(
    @Request() req,
    @Query('fecha') fecha?: string,
    @Query('desde') desde?: string,
    @Query('hasta') hasta?: string,
    @Query('transmisionId') transmisionId?: string,
    @Query('categoria') categoria?: string,
    @Query('clase') clase?: string,
    @Query('riesgo') riesgo?: string,
    @Query('q') q?: string,
    @Query('ocultarFalsas') ocultarFalsas?: string,
    @Query('userId') filterUserId?: string,
    @Query('page') page?: string,
    @Query('limit') limit?: string,
  ) {
    return this.service.listarGaleria(req.user.id, req.user.rol, {
      fecha,
      desde,
      hasta,
      transmisionId: transmisionId ? parseInt(transmisionId, 10) : undefined,
      categoria,
      clase,
      riesgo,
      q,
      ocultarFalsas: ocultarFalsas === 'true' || ocultarFalsas === '1',
      filterUserId: filterUserId ? parseInt(filterUserId, 10) : undefined,
      page: page ? parseInt(page, 10) : undefined,
      limit: limit ? parseInt(limit, 10) : undefined,
    });
  }

  @Get('grabacion/:grabacionId')
  listarPorGrabacion(
    @Param('grabacionId', ParseIntPipe) grabacionId: number,
    @Request() req,
  ) {
    return this.service.listarPorGrabacion(grabacionId, req.user.id, req.user.rol);
  }

  @Get('imagen/:id')
  async streamImagen(
    @Param('id', ParseIntPipe) id: number,
    @Query('thumb') thumb: string | undefined,
    @Request() req,
    @Res() res: Response,
  ) {
    try {
      const meta = await this.getCachedImageMeta(id, req.user.id, req.user.rol);
      const wantsThumb = thumb === '1' || thumb === 'true';

      if (wantsThumb) {
        const cachedThumb = this.getThumbFromCache(id);
        if (cachedThumb) {
          res.writeHead(HttpStatus.OK, {
            'Content-Type': 'image/jpeg',
            'Content-Length': cachedThumb.length,
            'Content-Disposition': `inline; filename="thumb_${meta.fileName}"`,
            'Cache-Control': 'private, max-age=86400',
          });
          res.end(cachedThumb);
          return;
        }
      }

      let localPath = meta.localPath;
      let localStat = localPath ? await fs.promises.stat(localPath).catch(() => null) : null;
      if (localPath && (!localStat || !localStat.isFile())) {
        // El archivo local fue purgado mientras estaba en caché; invalidar y reconsultar
        this.invalidateImageCache(id);
        const fresh = await this.getCachedImageMeta(id, req.user.id, req.user.rol);
        localPath = fresh.localPath;
        localStat = localPath ? await fs.promises.stat(localPath).catch(() => null) : null;
        meta.driveFileId = fresh.driveFileId;
      }

      if (localPath && localStat && localStat.isFile()) {
        if (wantsThumb) {
          try {
            const thumbBuf = await sharp(localPath)
              .resize({ width: this.THUMB_WIDTH, withoutEnlargement: true })
              .jpeg({ quality: 70, mozjpeg: false })
              .toBuffer();
            this.setThumbCache(id, thumbBuf);
            res.writeHead(HttpStatus.OK, {
              'Content-Type': 'image/jpeg',
              'Content-Length': thumbBuf.length,
              'Content-Disposition': `inline; filename="thumb_${meta.fileName}"`,
              'Cache-Control': 'private, max-age=86400',
            });
            res.end(thumbBuf);
            return;
          } catch {
            // Fallback a imagen original si sharp falla con algún JPEG atípico
          }
        }

        res.writeHead(HttpStatus.OK, {
          'Content-Type': 'image/jpeg',
          'Content-Length': localStat.size,
          'Content-Disposition': `inline; filename="${meta.fileName}"`,
          'Cache-Control': 'private, max-age=86400',
        });
        const stream = fs.createReadStream(localPath);
        stream.pipe(res);
        stream.on('error', () => {
          if (!res.headersSent) res.status(HttpStatus.INTERNAL_SERVER_ERROR).end();
          else res.end();
        });
        req.on('close', () => {
          if (!stream.destroyed) stream.destroy();
        });
        return;
      }

      if (meta.driveFileId) {
        const driveRes = await this.driveService.getFileStream(meta.driveFileId);

        if (wantsThumb) {
          try {
            const rawBuf = await this.readStreamToBuffer(driveRes.data, this.MAX_DRIVE_THUMB_BYTES);
            const thumbBuf = await sharp(rawBuf)
              .resize({ width: this.THUMB_WIDTH, withoutEnlargement: true })
              .jpeg({ quality: 70, mozjpeg: false })
              .toBuffer();
            this.setThumbCache(id, thumbBuf);
            res.writeHead(HttpStatus.OK, {
              'Content-Type': 'image/jpeg',
              'Content-Length': thumbBuf.length,
              'Content-Disposition': `inline; filename="thumb_${meta.fileName}"`,
              'Cache-Control': 'private, max-age=86400',
            });
            res.end(thumbBuf);
            return;
          } catch {
            if (!res.headersSent) {
              res.status(HttpStatus.BAD_GATEWAY).send('Error generando miniatura desde Drive');
            }
            return;
          }
        }

        const head: Record<string, any> = {
          'Content-Type': 'image/jpeg',
          'Content-Disposition': `inline; filename="${meta.fileName}"`,
          'Cache-Control': 'private, max-age=86400',
        };
        const driveHeaders: any = driveRes.headers || {};
        if (typeof driveHeaders.forEach === 'function') {
          driveHeaders.forEach((v: any, k: string) => {
            if (k.toLowerCase() === 'content-length') head['Content-Length'] = v;
          });
        } else if (driveHeaders['content-length']) {
          head['Content-Length'] = driveHeaders['content-length'];
        }

        res.writeHead(driveRes.status || HttpStatus.OK, head);
        driveRes.data.pipe(res);
        driveRes.data.on('error', () => {
          if (!res.headersSent) res.status(HttpStatus.BAD_GATEWAY).end();
          else res.end();
        });
        req.on('close', () => {
          if (!driveRes.data.destroyed) driveRes.data.destroy();
        });
        return;
      }

      res.status(HttpStatus.NOT_FOUND).send('Imagen de detección no encontrada');
    } catch (err: any) {
      const status = err?.getStatus ? err.getStatus() : HttpStatus.INTERNAL_SERVER_ERROR;
      if (!res.headersSent) {
        res.status(status).send(err?.message || 'Error sirviendo imagen');
      }
    }
  }

  @Delete(':id')
  async eliminar(@Param('id', ParseIntPipe) id: number, @Request() req) {
    await this.service.eliminar(id, req.user.id, req.user.rol);
    this.invalidateImageCache(id);
    return { success: true, message: 'Imagen de detección eliminada correctamente' };
  }
}
