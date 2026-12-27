import { Body, Controller, Get, Post, Query, Request, UseGuards } from '@nestjs/common';
import { JwtAuthGuard } from '../auth/guards/jwt-auth.guard';
import { RolesGuard } from '../auth/guards/roles.guard';
import { Roles } from '../auth/decorators/roles.decorator';
import { MetricasFilterParams, MetricasService } from './metricas.service';

@Controller('metricas')
@UseGuards(JwtAuthGuard, RolesGuard)
export class MetricasController {
  constructor(private readonly metricasService: MetricasService) {}

  private parseFilters(query: Record<string, any>): MetricasFilterParams {
    const days = query.days ? parseInt(String(query.days), 10) : undefined;
    const transmisionId = query.transmisionId ? parseInt(String(query.transmisionId), 10) : undefined;
    const filterUserId = query.userId ? parseInt(String(query.userId), 10) : undefined;
    const excludeFalseAlarms =
      query.excludeFalseAlarms === undefined
        ? true
        : !(query.excludeFalseAlarms === 'false' || query.excludeFalseAlarms === '0' || query.excludeFalseAlarms === false);

    return {
      days: days && !isNaN(days) ? days : undefined,
      transmisionId: transmisionId && !isNaN(transmisionId) ? transmisionId : undefined,
      categoria: typeof query.categoria === 'string' ? query.categoria : undefined,
      excludeFalseAlarms,
      filterUserId: filterUserId && !isNaN(filterUserId) ? filterUserId : undefined,
    };
  }

  @Get('resumen')
  getResumen(@Request() req, @Query() query: Record<string, any>) {
    return this.metricasService.getResumen(req.user.id, req.user.rol, this.parseFilters(query));
  }

  @Get('prediccion')
  getPrediccion(@Request() req, @Query() query: Record<string, any>) {
    return this.metricasService.getPrediccion(req.user.id, req.user.rol, this.parseFilters(query));
  }

  @Post('interpretar-ia')
  interpretarConGemini(@Request() req, @Body() body: Record<string, any>) {
    return this.metricasService.interpretarConGemini(
      req.user.id,
      req.user.rol,
      this.parseFilters(body || {}),
    );
  }

  @Post('enviar-briefing')
  @Roles('ADMIN')
  enviarBriefing(@Request() req) {
    return this.metricasService.enviarBriefingPredictivoTelegram(req.user.id, true);
  }
}
