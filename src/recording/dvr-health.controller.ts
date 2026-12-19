import {
  BadRequestException,
  Controller,
  Get,
  Param,
  Post,
  Query,
  Request,
  UseGuards,
} from '@nestjs/common';
import { JwtAuthGuard } from '../auth/guards/jwt-auth.guard';
import { RolesGuard } from '../auth/guards/roles.guard';
import { Roles } from '../auth/decorators/roles.decorator';
import { DvrAuditService } from './dvr-audit.service';
import { RecordingService } from './recording.service';

@Controller('dvr-health')
@UseGuards(JwtAuthGuard, RolesGuard)
export class DvrHealthController {
  constructor(
    private readonly dvrAuditService: DvrAuditService,
    private readonly recordingService: RecordingService,
  ) {}

  @Get('overview')
  async getOverview(@Request() req) {
    return this.dvrAuditService.getLiveOverview(req.user.id, req.user.rol);
  }

  @Get('continuity')
  async getContinuity(
    @Request() req,
    @Query('fecha') fecha?: string,
    @Query('transmisionId') transmisionIdRaw?: string,
  ) {
    const transmisionId = transmisionIdRaw ? parseInt(transmisionIdRaw, 10) : undefined;
    return this.dvrAuditService.getContinuityReport(
      fecha || '',
      req.user.id,
      req.user.rol,
      transmisionId && !isNaN(transmisionId) ? transmisionId : undefined,
    );
  }

  @Post('rotate/:cameraId')
  @Roles('ADMIN')
  async forceRotate(@Param('cameraId') cameraId: string) {
    const streamerId = cameraId.startsWith('rtsp-') ? cameraId : `rtsp-${cameraId}`;
    if (!this.recordingService.isRecordingActive(streamerId)) {
      throw new BadRequestException(`No hay una grabación DVR activa para ${streamerId}`);
    }
    const ok = await this.recordingService.rotateRecording(
      streamerId,
      'relevo manual solicitado desde Salud DVR',
    );
    return {
      success: ok,
      streamerId,
      message: ok
        ? `Relevo solapado (Make-Before-Break) completado sin cortes para ${streamerId}`
        : `Relevo cancelado (rollback automático); la sesión original de ${streamerId} sigue grabando.`,
    };
  }

  @Post('test-alert')
  @Roles('ADMIN')
  async sendTestAlert(@Request() req) {
    const res = await this.dvrAuditService.dispatchAlert({
      cooldownKey: 'MANUAL_TEST',
      severity: 'INFO',
      type: 'TEST_ALERT',
      ownerUserId: req.user.id,
      message: `Alerta de prueba disparada por ${req.user.username} desde el panel Salud DVR.`,
      bypassCooldown: true,
    });
    return {
      success: true,
      telegramConfigured: this.dvrAuditService.isTelegramConfigured(),
      sentTelegram: res.sentTelegram,
    };
  }
}
