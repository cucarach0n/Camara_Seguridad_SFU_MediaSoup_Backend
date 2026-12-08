import {
  Controller,
  Post,
  Get,
  Body,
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
import { WorkerAuthGuard } from './guards/worker-auth.guard';
import { JwtAuthGuard } from '../auth/guards/jwt-auth.guard';
import { RolesGuard } from '../auth/guards/roles.guard';
import { Roles } from '../auth/decorators/roles.decorator';
import { GoogleDriveService } from '../google-drive/google-drive.service';
import {
  PostprocesoService,
  type ClaimJobsDto,
  type HeartbeatDto,
  type SubmitResultsDto,
  type FailJobDto,
  type RequeueJobsDto,
} from './postproceso.service';

@Controller('postproceso')
export class PostprocesoController {
  constructor(
    private readonly service: PostprocesoService,
    private readonly driveService: GoogleDriveService,
  ) {}

  @Post('jobs/claim')
  @UseGuards(WorkerAuthGuard)
  claimJobs(@Body() body: ClaimJobsDto) {
    return this.service.claimJobs(body || {});
  }

  @Post('jobs/:jobId/heartbeat')
  @UseGuards(WorkerAuthGuard)
  heartbeat(@Param('jobId', ParseIntPipe) jobId: number, @Body() body: HeartbeatDto) {
    return this.service.heartbeat(jobId, body || {});
  }

  @Post('jobs/:jobId/results')
  @UseGuards(WorkerAuthGuard)
  submitResults(@Param('jobId', ParseIntPipe) jobId: number, @Body() body: SubmitResultsDto) {
    return this.service.submitResults(jobId, body || {});
  }

  @Post('jobs/:jobId/fail')
  @UseGuards(WorkerAuthGuard)
  failJob(@Param('jobId', ParseIntPipe) jobId: number, @Body() body: FailJobDto) {
    return this.service.markFailed(jobId, body || {});
  }

  @Get('videos/:grabacionId/download')
  @UseGuards(WorkerAuthGuard)
  async downloadVideo(
    @Param('grabacionId', ParseIntPipe) grabacionId: number,
    @Request() req,
    @Res() res: Response,
  ) {
    try {
      const target = await this.service.getVideoDownloadTarget(grabacionId);
      const contentType = target.fileName.endsWith('.webm') ? 'video/webm' : 'video/mp4';

      if (target.localPath) {
        const stat = await fs.promises.stat(target.localPath);
        res.writeHead(HttpStatus.OK, {
          'Content-Type': contentType,
          'Content-Length': stat.size,
          'Content-Disposition': `attachment; filename="${target.fileName}"`,
        });
        const stream = fs.createReadStream(target.localPath);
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

      if (target.driveFileId) {
        const driveRes = await this.driveService.getFileStream(target.driveFileId);
        const head: Record<string, any> = {
          'Content-Type': contentType,
          'Content-Disposition': `attachment; filename="${target.fileName}"`,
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

      res.status(HttpStatus.NOT_FOUND).send('Video no disponible en disco local ni en Google Drive');
    } catch (err: any) {
      const status = err?.getStatus ? err.getStatus() : HttpStatus.INTERNAL_SERVER_ERROR;
      if (!res.headersSent) {
        res.status(status).send(err?.message || 'Error descargando video');
      }
    }
  }

  @Get('stats')
  @UseGuards(JwtAuthGuard, RolesGuard)
  @Roles('ADMIN')
  getStats(@Query('pipeline') pipeline?: string) {
    return this.service.getStats(pipeline);
  }

  @Post('jobs/requeue')
  @UseGuards(JwtAuthGuard, RolesGuard)
  @Roles('ADMIN')
  requeueJobs(@Body() body: RequeueJobsDto) {
    return this.service.requeueJobs(body || {});
  }
}
