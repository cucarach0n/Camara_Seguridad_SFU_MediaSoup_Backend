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
import type { Response } from 'express';
import { JwtAuthGuard } from '../auth/guards/jwt-auth.guard';
import { GoogleDriveService } from '../google-drive/google-drive.service';
import { DeteccionesService } from './detecciones.service';

@Controller('detecciones')
@UseGuards(JwtAuthGuard)
export class DeteccionesController {
  constructor(
    private readonly service: DeteccionesService,
    private readonly driveService: GoogleDriveService,
  ) {}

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
    @Request() req,
    @Res() res: Response,
  ) {
    try {
      const { localPath, driveFileId, fileName } = await this.service.obtenerImagenAutorizada(
        id,
        req.user.id,
        req.user.rol,
      );

      if (localPath) {
        const stat = fs.statSync(localPath);
        res.writeHead(HttpStatus.OK, {
          'Content-Type': 'image/jpeg',
          'Content-Length': stat.size,
          'Content-Disposition': `inline; filename="${fileName}"`,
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

      if (driveFileId) {
        const driveRes = await this.driveService.getFileStream(driveFileId);
        const head: Record<string, any> = {
          'Content-Type': 'image/jpeg',
          'Content-Disposition': `inline; filename="${fileName}"`,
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
    return { success: true, message: 'Imagen de detección eliminada correctamente' };
  }
}
