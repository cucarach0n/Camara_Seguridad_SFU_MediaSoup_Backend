import { Body, Controller, Get, Patch, Post, Request, UseGuards } from '@nestjs/common';
import { JwtAuthGuard } from '../auth/guards/jwt-auth.guard';
import { TelegramService } from './telegram.service';

@Controller('telegram')
@UseGuards(JwtAuthGuard)
export class TelegramController {
  constructor(private readonly telegramService: TelegramService) {}

  @Get('mi-config')
  getMyConfig(@Request() req) {
    return this.telegramService.getMyConfig(req.user.id, req.user.rol);
  }

  @Post('generar-codigo')
  generateLinkCode(@Request() req) {
    return this.telegramService.generateLinkCode(req.user.id);
  }

  @Patch('mi-config')
  updateMyConfig(@Request() req, @Body() body: Record<string, any>) {
    return this.telegramService.updateMyConfig(req.user.id, body || {});
  }

  @Post('desvincular')
  unlink(@Request() req) {
    return this.telegramService.unlinkUser(req.user.id);
  }

  @Post('probar')
  sendTest(@Request() req) {
    return this.telegramService.sendTestToUser(req.user.id);
  }
}
