import { Injectable, Logger } from '@nestjs/common';
import { Cron, CronExpression } from '@nestjs/schedule';
import * as fs from 'fs';
import * as path from 'path';
import { DeteccionesService } from '../detecciones/detecciones.service';
import { getRecordingsRoot } from './storage-path.util';

@Injectable()
export class DvrCleanerService {
  private readonly logger = new Logger(DvrCleanerService.name);
  private readonly recordingsDir = getRecordingsRoot();
  private readonly MAX_VIDEO_DAYS = 1;
  private readonly MAX_IMAGE_DAYS = 7;
  private readonly CRITICAL_SPACE_BYTES = 5 * 1024 * 1024 * 1024; // 5 GB

  constructor(private readonly deteccionesService: DeteccionesService) {}

  // Se ejecuta todos los días a las 2:00 AM
  @Cron(CronExpression.EVERY_DAY_AT_2AM)
  async handleCron() {
    this.logger.log('Iniciando limpieza del DVR (videos > 24h e imágenes respaldadas en Drive > 7 días)...');

    if (!fs.existsSync(this.recordingsDir)) {
      return;
    }

    const now = Date.now();
    const maxVideoAgeMs = this.MAX_VIDEO_DAYS * 24 * 60 * 60 * 1000;
    const maxImageAgeMs = this.MAX_IMAGE_DAYS * 24 * 60 * 60 * 1000;

    await this.cleanDirectoryRecursive(this.recordingsDir, now, maxVideoAgeMs, maxImageAgeMs, false);

    this.logger.log('Limpieza del DVR finalizada.');
  }

  private async cleanDirectoryRecursive(
    currentDir: string,
    now: number,
    maxVideoAgeMs: number,
    maxImageAgeMs: number,
    inImagesFolder: boolean,
  ): Promise<void> {
    let entries: fs.Dirent[];
    try {
      entries = fs.readdirSync(currentDir, { withFileTypes: true });
    } catch {
      return;
    }

    for (const entry of entries) {
      const fullPath = path.join(currentDir, entry.name);
      if (entry.isDirectory()) {
        const isImgDir = inImagesFolder || entry.name === 'imagenes' || entry.name === 'snapshots';
        await this.cleanDirectoryRecursive(fullPath, now, maxVideoAgeMs, maxImageAgeMs, isImgDir);

        // Si "imagenes" quedó vacía dentro de una carpeta diaria YYYY-MM-DD antigua (> MAX_IMAGE_DAYS + 1 día),
        // eliminarla para permitir que la carpeta diaria padre también pueda limpiarse cuando quede vacía.
        const parentName = path.basename(currentDir);
        if (entry.name === 'imagenes' && /^\d{4}-\d{2}-\d{2}$/.test(parentName)) {
          try {
            const remainingImgs = fs.readdirSync(fullPath);
            if (remainingImgs.length === 0) {
              const parentDate = new Date(parentName).getTime();
              if (!isNaN(parentDate) && now - parentDate > maxImageAgeMs + 24 * 60 * 60 * 1000) {
                fs.rmdirSync(fullPath);
                this.logger.log(`Borrando subcarpeta vacía de imágenes antiguas: ${fullPath}`);
              }
            }
          } catch {}
        }

        // Eliminar carpetas diarias YYYY-MM-DD (nuevas o legadas) si quedaron vacías y tienen > 2 días
        if (/^\d{4}-\d{2}-\d{2}$/.test(entry.name)) {
          try {
            const remaining = fs.readdirSync(fullPath);
            if (remaining.length === 0) {
              const dirDate = new Date(entry.name).getTime();
              if (!isNaN(dirDate) && now - dirDate > maxVideoAgeMs * 2) {
                fs.rmdirSync(fullPath);
                this.logger.log(`Borrando directorio diario vacío y antiguo: ${fullPath}`);
              }
            }
          } catch {}
        }
        continue;
      }

      if (!entry.isFile()) continue;

      let stat: fs.Stats;
      try {
        stat = fs.statSync(fullPath);
      } catch {
        continue;
      }

      const ageMs = now - stat.mtimeMs;
      const lower = entry.name.toLowerCase();

      if (inImagesFolder || lower.endsWith('.jpg') || lower.endsWith('.jpeg') || lower.endsWith('.png')) {
        // Retención local de imágenes por 7 días; purgar solo si ya fueron respaldadas en Google Drive
        if (ageMs > maxImageAgeMs) {
          const relPath = path.relative(this.recordingsDir, fullPath).replace(/\\/g, '/');
          try {
            const safeToPurge = await this.deteccionesService.isSnapshotSafeToPurge(relPath);
            if (safeToPurge) {
              fs.unlinkSync(fullPath);
              this.logger.log(`Borrada imagen local respaldada en Drive (> ${this.MAX_IMAGE_DAYS}d): ${relPath}`);
            }
          } catch (e) {
            this.logger.warn(`Error verificando/purgando imagen ${relPath}: ${(e as Error).message}`);
          }
        }
        continue;
      }

      // Videos (.mp4, .webm, .mkv) y marcadores (.processed, .uploaded)
      if (ageMs > maxVideoAgeMs) {
        try {
          fs.unlinkSync(fullPath);
          this.logger.log(`Borrando archivo antiguo del DVR: ${fullPath}`);
        } catch (e) {
          this.logger.error(`Error borrando ${fullPath}`, e);
        }
      }
    }
  }

  // Monitoreo de espacio en disco continuo (cada minuto)
  @Cron(CronExpression.EVERY_MINUTE)
  checkDiskSpace() {
    if (!fs.existsSync(this.recordingsDir)) return;

    try {
      const stats = fs.statfsSync(this.recordingsDir);
      const freeSpace = stats.bavail * stats.bsize;

      if (freeSpace < this.CRITICAL_SPACE_BYTES) {
        this.logger.warn(
          `¡ESPACIO CRÍTICO! Solo quedan ${Math.round(freeSpace / 1024 / 1024)} MB. Eliminando los 2 videos más antiguos.`,
        );
        this.emergencyCleanup(2);
      }
    } catch (e) {
      this.logger.error('Error comprobando espacio en disco:', e);
    }
  }

  private collectAllVideos(currentDir: string, acc: Array<{ path: string; mtimeMs: number }>) {
    let entries: fs.Dirent[];
    try {
      entries = fs.readdirSync(currentDir, { withFileTypes: true });
    } catch {
      return;
    }

    for (const entry of entries) {
      const fullPath = path.join(currentDir, entry.name);
      if (entry.isDirectory()) {
        if (entry.name === 'imagenes' || entry.name === 'snapshots') continue;
        this.collectAllVideos(fullPath, acc);
      } else if (entry.isFile() && (entry.name.endsWith('.mp4') || entry.name.endsWith('.webm') || entry.name.endsWith('.mkv'))) {
        try {
          acc.push({ path: fullPath, mtimeMs: fs.statSync(fullPath).mtimeMs });
        } catch {}
      }
    }
  }

  private emergencyCleanup(count: number) {
    const allFiles: Array<{ path: string; mtimeMs: number }> = [];
    this.collectAllVideos(this.recordingsDir, allFiles);

    allFiles.sort((a, b) => a.mtimeMs - b.mtimeMs);

    for (let i = 0; i < count && i < allFiles.length; i++) {
      try {
        this.logger.warn(`Borrando archivo antiguo de emergencia para liberar espacio: ${allFiles[i].path}`);
        fs.unlinkSync(allFiles[i].path);
        for (const suffix of ['.processed', '.uploaded']) {
          const markerPath = `${allFiles[i].path}${suffix}`;
          if (fs.existsSync(markerPath)) {
            fs.unlinkSync(markerPath);
          }
        }
      } catch (e) {
        this.logger.error(`Error al borrar de emergencia ${allFiles[i].path}`, e);
      }
    }
  }
}
