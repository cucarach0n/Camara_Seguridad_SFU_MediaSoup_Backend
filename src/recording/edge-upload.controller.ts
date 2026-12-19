import {
  BadRequestException,
  Body,
  Controller,
  Headers,
  Param,
  ParseIntPipe,
  Post,
  Put,
  Req,
} from '@nestjs/common';
import type { Request } from 'express';
import * as fs from 'fs';
import { EdgeUploadService } from './edge-upload.service';

@Controller('grabaciones/edge-upload')
export class EdgeUploadController {
  private readonly MAX_CHUNK_BYTES = 12 * 1024 * 1024; // 12 MB límite de seguridad por bloque

  constructor(private readonly edgeUploadService: EdgeUploadService) {}

  @Post('init')
  async init(
    @Headers('authorization') authHeader: string | undefined,
    @Body()
    body: {
      fileName: string;
      cameraId: string;
      transmisionId: number;
      userId: number;
      totalSize: number;
      totalChunks: number;
      sha256: string;
      existingUploadId?: string;
    },
  ) {
    const gw = this.edgeUploadService.verifyGatewayToken(authHeader);
    return this.edgeUploadService.initUpload(gw, body);
  }

  @Put(':uploadId/chunk/:chunkIndex')
  async uploadChunk(
    @Headers('authorization') authHeader: string | undefined,
    @Param('uploadId') uploadId: string,
    @Param('chunkIndex', ParseIntPipe) chunkIndex: number,
    @Req() req: Request,
  ) {
    const gw = this.edgeUploadService.verifyGatewayToken(authHeader);
    const chunkPath = this.edgeUploadService.getChunkTargetPath(gw, uploadId, chunkIndex);
    const tmpPath = `${chunkPath}.writing`;

    let received = 0;
    await new Promise<void>((resolve, reject) => {
      const ws = fs.createWriteStream(tmpPath);
      let aborted = false;

      req.on('data', (chunk: Buffer) => {
        received += chunk.length;
        if (received > this.MAX_CHUNK_BYTES && !aborted) {
          aborted = true;
          ws.destroy();
          try { fs.unlinkSync(tmpPath); } catch {}
          reject(new BadRequestException('Bloque supera el tamaño máximo permitido (12 MB)'));
        }
      });

      req.on('error', (err) => {
        ws.destroy();
        try { fs.unlinkSync(tmpPath); } catch {}
        reject(err);
      });

      ws.on('error', (err) => {
        try { fs.unlinkSync(tmpPath); } catch {}
        reject(err);
      });

      ws.on('finish', () => {
        if (!aborted) resolve();
      });

      req.pipe(ws);
    });

    fs.renameSync(tmpPath, chunkPath);
    return { success: true, chunkIndex, bytes: received };
  }

  @Post(':uploadId/complete')
  async complete(
    @Headers('authorization') authHeader: string | undefined,
    @Param('uploadId') uploadId: string,
    @Body() body?: { sha256?: string },
  ) {
    const gw = this.edgeUploadService.verifyGatewayToken(authHeader);
    return this.edgeUploadService.completeUpload(gw, uploadId, body?.sha256);
  }
}
