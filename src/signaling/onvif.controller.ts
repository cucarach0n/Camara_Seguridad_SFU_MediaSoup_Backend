import {
  Controller,
  Post,
  Get,
  Delete,
  Body,
  Param,
  Request,
  UseGuards,
  ParseIntPipe,
  NotFoundException,
  ForbiddenException,
  BadGatewayException,
  BadRequestException,
} from '@nestjs/common';
import { JwtAuthGuard } from '../auth/guards/jwt-auth.guard';
import { GatewaysDbService } from '../gateways-db/gateways-db.service';
import { TransmisionesService } from '../transmisiones/transmisiones.service';
import { SignalingGateway } from './signaling.gateway';

@Controller('onvif')
@UseGuards(JwtAuthGuard)
export class OnvifController {
  constructor(
    private readonly gatewaysDbService: GatewaysDbService,
    private readonly transmisionesService: TransmisionesService,
    private readonly signalingGateway: SignalingGateway,
  ) {}

  private async resolveAuthorizedGateway(gatewayId: number, userId: number, rol: string) {
    if (!gatewayId) {
      throw new BadRequestException('Debe especificar gateway_id');
    }
    const gw = await this.gatewaysDbService.findById(Number(gatewayId));
    if (!gw) {
      throw new NotFoundException(`Gateway ${gatewayId} no encontrado`);
    }
    if (rol !== 'ADMIN' && gw.user_id !== userId) {
      throw new ForbiddenException('Sin permiso sobre este gateway');
    }
    return gw;
  }

  private async dispatchCameraCommand<T = any>(
    cameraId: number,
    user: { id: number; rol: string },
    event: string,
    extraPayload: Record<string, unknown> = {},
    timeoutMs = 10000,
  ): Promise<T> {
    const ctx = await this.transmisionesService.getAuthorizedOnvifContext(cameraId, user.id, user.rol);
    try {
      const res = await this.signalingGateway.emitToGatewayWithAck<{
        success: boolean;
        data?: T;
        error?: string;
      }>(ctx.gatewayIdentificador, event, { config: ctx.config, ...extraPayload }, timeoutMs);

      if (!res?.success) {
        throw new Error(res?.error || `Error ejecutando ${event}`);
      }
      return res.data as T;
    } catch (err) {
      throw new BadGatewayException((err as Error).message);
    }
  }

  @Post('discover')
  async discover(@Body() body: { gateway_id: number; timeoutMs?: number }, @Request() req) {
    const gw = await this.resolveAuthorizedGateway(body.gateway_id, req.user.id, req.user.rol);

    try {
      const res = await this.signalingGateway.emitToGatewayWithAck<{
        success: boolean;
        cameras?: any[];
        error?: string;
      }>(gw.identificador, 'onvif-discover', { timeoutMs: body.timeoutMs || 3500 }, 10000);

      if (!res?.success) {
        throw new Error(res?.error || 'El gateway no pudo completar el escaneo ONVIF');
      }
      return { cameras: res.cameras || [] };
    } catch (err) {
      throw new BadGatewayException((err as Error).message);
    }
  }

  @Post('inspect')
  async inspect(
    @Body()
    body: {
      gateway_id: number;
      host: string;
      port?: number;
      username?: string;
      password?: string;
    },
    @Request() req,
  ) {
    if (!body?.host) {
      throw new BadRequestException('Debe proporcionar la IP o host de la cámara');
    }
    const gw = await this.resolveAuthorizedGateway(body.gateway_id, req.user.id, req.user.rol);

    try {
      const res = await this.signalingGateway.emitToGatewayWithAck<{
        success: boolean;
        data?: any;
        error?: string;
      }>(
        gw.identificador,
        'onvif-inspect',
        {
          host: body.host,
          port: body.port ? Number(body.port) : 80,
          username: body.username,
          password: body.password,
        },
        15000,
      );

      if (!res?.success) {
        throw new Error(res?.error || 'No se pudo inspeccionar la cámara ONVIF');
      }
      return res.data;
    } catch (err) {
      throw new BadGatewayException((err as Error).message);
    }
  }

  // ==================== FASE 2: CONTROL PTZ Y PRESETS ====================

  @Post('cameras/:id/ptz/move')
  ptzMove(
    @Param('id', ParseIntPipe) id: number,
    @Body() body: { x?: number; y?: number; zoom?: number },
    @Request() req,
  ) {
    return this.dispatchCameraCommand(id, req.user, 'onvif-ptz-move', {
      x: body.x ?? 0,
      y: body.y ?? 0,
      zoom: body.zoom ?? 0,
    });
  }

  @Post('cameras/:id/ptz/stop')
  ptzStop(@Param('id', ParseIntPipe) id: number, @Request() req) {
    return this.dispatchCameraCommand(id, req.user, 'onvif-ptz-stop');
  }

  @Get('cameras/:id/ptz/presets')
  getPresets(@Param('id', ParseIntPipe) id: number, @Request() req) {
    return this.dispatchCameraCommand(id, req.user, 'onvif-ptz-presets');
  }

  @Post('cameras/:id/ptz/presets')
  setPreset(
    @Param('id', ParseIntPipe) id: number,
    @Body() body: { presetName: string },
    @Request() req,
  ) {
    if (!body?.presetName?.trim()) {
      throw new BadRequestException('Debe indicar un nombre para el preset');
    }
    return this.dispatchCameraCommand(id, req.user, 'onvif-ptz-set-preset', {
      presetName: body.presetName.trim(),
    });
  }

  @Post('cameras/:id/ptz/presets/:token/goto')
  gotoPreset(
    @Param('id', ParseIntPipe) id: number,
    @Param('token') token: string,
    @Request() req,
  ) {
    return this.dispatchCameraCommand(id, req.user, 'onvif-ptz-goto', { presetToken: token });
  }

  @Delete('cameras/:id/ptz/presets/:token')
  removePreset(
    @Param('id', ParseIntPipe) id: number,
    @Param('token') token: string,
    @Request() req,
  ) {
    return this.dispatchCameraCommand(id, req.user, 'onvif-ptz-remove-preset', { presetToken: token });
  }

  @Post('cameras/:id/ptz/home')
  gotoHome(@Param('id', ParseIntPipe) id: number, @Request() req) {
    return this.dispatchCameraCommand(id, req.user, 'onvif-ptz-home');
  }

  // ==================== FASE 3: SNAPSHOT, SYNC HORA, REBOOT Y EVENTOS ====================

  @Post('cameras/:id/snapshot')
  snapshot(@Param('id', ParseIntPipe) id: number, @Request() req) {
    return this.dispatchCameraCommand(id, req.user, 'onvif-snapshot', {}, 12000);
  }

  @Post('cameras/:id/sync-time')
  syncTime(@Param('id', ParseIntPipe) id: number, @Request() req) {
    return this.dispatchCameraCommand(id, req.user, 'onvif-sync-time');
  }

  @Post('cameras/:id/reboot')
  reboot(@Param('id', ParseIntPipe) id: number, @Request() req) {
    return this.dispatchCameraCommand(id, req.user, 'onvif-reboot');
  }

  @Post('cameras/:id/motion-events')
  toggleMotionEvents(
    @Param('id', ParseIntPipe) id: number,
    @Body() body: { enable: boolean },
    @Request() req,
  ) {
    return this.dispatchCameraCommand(id, req.user, 'onvif-motion-toggle', {
      enable: Boolean(body?.enable),
    });
  }
}
