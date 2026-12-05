import {
  Controller,
  Get,
  Post,
  Param,
  Query,
  Body,
  Request,
  UseGuards,
  ParseIntPipe,
} from '@nestjs/common';
import { JwtAuthGuard } from '../auth/guards/jwt-auth.guard';
import { GeminiService } from './gemini.service';
import type { GeminiChatRequest } from './gemini.service';

@Controller('gemini')
@UseGuards(JwtAuthGuard)
export class GeminiController {
  constructor(private readonly geminiService: GeminiService) {}

  @Get('uso')
  obtenerUso() {
    return this.geminiService.obtenerUsoMensual();
  }

  @Post('analizar/:deteccionId')
  analizarProfundo(
    @Param('deteccionId', ParseIntPipe) deteccionId: number,
    @Request() req,
  ) {
    return this.geminiService.analizarDeteccionProfundo(deteccionId, req.user.id, req.user.rol);
  }

  @Post('resumen-diario')
  resumenDiario(
    @Query('fecha') fecha: string | undefined,
    @Request() req,
  ) {
    return this.geminiService.generarResumenDiario(fecha, req.user.id, req.user.rol);
  }

  @Post('chat')
  chat(
    @Body() body: GeminiChatRequest,
    @Request() req,
  ) {
    return this.geminiService.chatSeguridad(req.user.id, req.user.rol, body);
  }
}
