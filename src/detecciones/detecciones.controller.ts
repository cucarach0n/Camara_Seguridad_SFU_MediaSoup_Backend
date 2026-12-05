import { Controller, Get, Param, Query, Request, UseGuards, ParseIntPipe } from '@nestjs/common';
import { JwtAuthGuard } from '../auth/guards/jwt-auth.guard';
import { DeteccionesService } from './detecciones.service';

@Controller('detecciones')
@UseGuards(JwtAuthGuard)
export class DeteccionesController {
  constructor(private readonly service: DeteccionesService) {}

  @Get()
  listar(
    @Request() req,
    @Query('fecha') fecha?: string,
    @Query('transmisionId') transmisionId?: string,
    @Query('categoria') categoria?: string,
    @Query('clase') clase?: string,
    @Query('limit') limit?: string,
  ) {
    return this.service.listar(req.user.id, req.user.rol, {
      fecha,
      transmisionId: transmisionId ? parseInt(transmisionId, 10) : undefined,
      categoria,
      clase,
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
}
