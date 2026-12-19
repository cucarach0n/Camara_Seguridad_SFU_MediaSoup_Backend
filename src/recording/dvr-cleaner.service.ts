import { forwardRef, Inject, Injectable, Logger } from '@nestjs/common';
import { Cron, CronExpression } from '@nestjs/schedule';
import * as fs from 'fs';
import * as path from 'path';
import { DeteccionesService } from '../detecciones/detecciones.service';
import { GrabacionesService } from '../grabaciones/grabaciones.service';
import { GoogleDriveService } from '../google-drive/google-drive.service';
import { RecordingService } from './recording.service';
import { getRecordingsRoot } from './storage-path.util';

@Injectable()
export class DvrCleanerService {
  private readonly logger = new Logger(DvrCleanerService.name);
  private readonly recordingsDir = getRecordingsRoot();
  private readonly MAX_VIDEO_DAYS = 1;
  private readonly MAX_UNBACKED_VIDEO_DAYS = Math.max(
    1,
    Number(process.env.DVR_MAX_UNBACKED_VIDEO_DAYS || 3), // Retener hasta 72h si Drive falla
  );
  private readonly MAX_IMAGE_DAYS = 7;
  private readonly CRITICAL_SPACE_BYTES = 5 * 1024 * 1024 * 1024; // 5 GB
  private readonly EXTREME_CRITICAL_SPACE_BYTES = 1.5 * 1024 * 1024 * 1024; // 1.5 GB (último recurso)
  private isCheckingDisk = false;

  constructor(
    private readonly deteccionesService: DeteccionesService,
    private readonly grabacionesService: GrabacionesService,
    private readonly googleDriveService: GoogleDriveService,
    @Inject(forwardRef(() => RecordingService))
    private readonly recordingService: RecordingService,
  ) {}

  private isVideoFileName(fileName: string): boolean {
    const lower = fileName.toLowerCase();
    return (
      !lower.endsWith('.faststart.mp4') &&
      (lower.endsWith('.mp4') || lower.endsWith('.webm') || lower.endsWith('.mkv'))
    );
  }

  private removeVideoWithMarkers(filePath: string) {
    fs.unlinkSync(filePath);
    for (const suffix of ['.processed', '.uploaded']) {
      const markerPath = `${filePath}${suffix}`;
      if (fs.existsSync(markerPath)) {
        try {
          fs.unlinkSync(markerPath);
        } catch {}
      }
    }
  }

  // Se ejecuta todos los días a las 2:00 AM
  @Cron(CronExpression.EVERY_DAY_AT_2AM)
  async handleCron() {
    this.logger.log(
      `Iniciando limpieza segura del DVR (videos respaldados > ${this.MAX_VIDEO_DAYS}d, retención máx. sin Drive=${this.MAX_UNBACKED_VIDEO_DAYS}d, imágenes > ${this.MAX_IMAGE_DAYS}d)...`,
    );

    if (!fs.existsSync(this.recordingsDir)) {
      return;
    }

    const now = Date.now();
    const maxVideoAgeMs = this.MAX_VIDEO_DAYS * 24 * 60 * 60 * 1000;
    const maxUnbackedAgeMs = this.MAX_UNBACKED_VIDEO_DAYS * 24 * 60 * 60 * 1000;
    const maxImageAgeMs = this.MAX_IMAGE_DAYS * 24 * 60 * 60 * 1000;
    const protectedFiles = this.recordingService.getProtectedFilePaths();
    const driveEnabled = this.googleDriveService.isEnabled();

    await this.cleanDirectoryRecursive(
      this.recordingsDir,
      now,
      maxVideoAgeMs,
      maxUnbackedAgeMs,
      maxImageAgeMs,
      false,
      protectedFiles,
      driveEnabled,
    );

    this.logger.log('Limpieza segura del DVR finalizada.');
  }

  private async cleanDirectoryRecursive(
    currentDir: string,
    now: number,
    maxVideoAgeMs: number,
    maxUnbackedAgeMs: number,
    maxImageAgeMs: number,
    inImagesFolder: boolean,
    protectedFiles: Set<string>,
    driveEnabled: boolean,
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
        if (entry.name.startsWith('.')) continue;
        const isImgDir = inImagesFolder || entry.name === 'imagenes' || entry.name === 'snapshots';
        await this.cleanDirectoryRecursive(
          fullPath,
          now,
          maxVideoAgeMs,
          maxUnbackedAgeMs,
          maxImageAgeMs,
          isImgDir,
          protectedFiles,
          driveEnabled,
        );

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

      // Jamás tocar archivos actualmente abiertos por FFmpeg o en remux temporal
      if (protectedFiles.has(path.resolve(fullPath)) || entry.name.endsWith('.faststart.mp4')) {
        continue;
      }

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

      // Marcadores huérfanos (.processed / .uploaded sin su video padre)
      if (lower.endsWith('.processed') || lower.endsWith('.uploaded')) {
        const parentVideo = fullPath.replace(/\.(processed|uploaded)$/i, '');
        if (!fs.existsSync(parentVideo) && ageMs > maxVideoAgeMs) {
          try {
            fs.unlinkSync(fullPath);
          } catch {}
        }
        continue;
      }

      // Videos (.mp4, .webm, .mkv): verificar respaldo en Drive antes de borrar
      if (this.isVideoFileName(entry.name) && ageMs > maxVideoAgeMs) {
        if (driveEnabled) {
          try {
            const check = await this.grabacionesService.isVideoSafeToPurge(entry.name);
            if (!check.safe) {
              if (ageMs <= maxUnbackedAgeMs) {
                this.logger.warn(
                  `Reteniendo video local > ${this.MAX_VIDEO_DAYS}d porque aún no está respaldado en Drive (${check.reason}): ${entry.name}`,
                );
                continue;
              }
              this.logger.warn(
                `Purgando video sin respaldo en Drive tras superar retención máxima (${this.MAX_UNBACKED_VIDEO_DAYS}d, motivo=${check.reason}): ${entry.name}`,
              );
            }
          } catch (e) {
            this.logger.warn(
              `No se pudo verificar estado en Drive para ${entry.name} (${(e as Error).message}); omitiendo borrado por seguridad.`,
            );
            continue;
          }
        }

        try {
          this.removeVideoWithMarkers(fullPath);
          this.logger.log(`Borrando video antiguo del DVR: ${fullPath}`);
        } catch (e) {
          this.logger.error(`Error borrando ${fullPath}`, e);
        }
      }
    }
  }

  // Monitoreo de espacio en disco continuo (cada minuto)
  @Cron(CronExpression.EVERY_MINUTE)
  async checkDiskSpace() {
    if (this.isCheckingDisk || !fs.existsSync(this.recordingsDir)) return;
    this.isCheckingDisk = true;

    try {
      const stats = fs.statfsSync(this.recordingsDir);
      const freeSpace = stats.bavail * stats.bsize;

      if (freeSpace < this.CRITICAL_SPACE_BYTES) {
        const allowUnbackedFallback = freeSpace < this.EXTREME_CRITICAL_SPACE_BYTES;
        this.logger.warn(
          `¡ESPACIO CRÍTICO! Solo quedan ${Math.round(freeSpace / 1024 / 1024)} MB. Ejecutando limpieza de emergencia priorizando videos ya respaldados en Drive...`,
        );
        await this.emergencyCleanup(2, allowUnbackedFallback);
      }
    } catch (e) {
      this.logger.error('Error comprobando espacio en disco:', e);
    } finally {
      this.isCheckingDisk = false;
    }
  }

  private collectAllVideos(
    currentDir: string,
    acc: Array<{ path: string; fileName: string; mtimeMs: number }>,
    protectedFiles: Set<string>,
    now: number,
  ) {
    let entries: fs.Dirent[];
    try {
      entries = fs.readdirSync(currentDir, { withFileTypes: true });
    } catch {
      return;
    }

    for (const entry of entries) {
      const fullPath = path.join(currentDir, entry.name);
      if (entry.isDirectory()) {
        if (entry.name.startsWith('.') || entry.name === 'imagenes' || entry.name === 'snapshots') continue;
        this.collectAllVideos(fullPath, acc, protectedFiles, now);
      } else if (entry.isFile() && this.isVideoFileName(entry.name)) {
        if (protectedFiles.has(path.resolve(fullPath))) continue;
        try {
          const st = fs.statSync(fullPath);
          // No tocar videos modificados en los últimos 2 minutos (posible grabación/remux reciente)
          if (now - st.mtimeMs < 120_000) continue;
          acc.push({ path: fullPath, fileName: entry.name, mtimeMs: st.mtimeMs });
        } catch {}
      }
    }
  }

  private async emergencyCleanup(count: number, allowUnbackedFallback: boolean) {
    const now = Date.now();
    const protectedFiles = this.recordingService.getProtectedFilePaths();
    const allFiles: Array<{ path: string; fileName: string; mtimeMs: number }> = [];
    this.collectAllVideos(this.recordingsDir, allFiles, protectedFiles, now);

    if (allFiles.length === 0) return;
    allFiles.sort((a, b) => a.mtimeMs - b.mtimeMs);

    const driveEnabled = this.googleDriveService.isEnabled();
    let uploadedNames = new Set<string>();
    if (driveEnabled) {
      try {
        uploadedNames = await this.grabacionesService.getUploadedVideoNames(allFiles.map((f) => f.fileName));
      } catch (e) {
        this.logger.error(`Error consultando videos respaldados en BD durante purga de emergencia: ${(e as Error).message}`);
      }
    }

    // Pasada 1: borrar primero los videos más antiguos que YA están respaldados en Drive (o todos si Drive está desactivado)
    const backedUpCandidates = driveEnabled
      ? allFiles.filter((f) => uploadedNames.has(f.fileName))
      : allFiles;
    const unbackedCandidates = driveEnabled
      ? allFiles.filter((f) => !uploadedNames.has(f.fileName))
      : [];

    let deleted = 0;
    for (const item of backedUpCandidates) {
      if (deleted >= count) break;
      try {
        this.logger.warn(`Borrando video respaldado más antiguo para liberar espacio: ${item.path}`);
        this.removeVideoWithMarkers(item.path);
        deleted++;
      } catch (e) {
        this.logger.error(`Error al borrar de emergencia ${item.path}`, e);
      }
    }

    // Pasada 2 (último recurso extremo < 1.5 GB): solo si no hubo suficientes videos respaldados
    if (deleted < count && unbackedCandidates.length > 0) {
      if (!allowUnbackedFallback) {
        this.logger.warn(
          `Purga de emergencia: se omitió el borrado de ${unbackedCandidates.length} video(s) aún pendientes de subir a Google Drive (espacio libre >= 1.5 GB).`,
        );
        return;
      }

      for (const item of unbackedCandidates) {
        if (deleted >= count) break;
        try {
          this.logger.error(
            `¡EMERGENCIA EXTREMA DE DISCO (<1.5 GB)! Eliminando video SIN respaldo en Drive para evitar caída del servidor: ${item.path}`,
          );
          this.removeVideoWithMarkers(item.path);
          deleted++;
        } catch (e) {
          this.logger.error(`Error al borrar de emergencia extrema ${item.path}`, e);
        }
      }
    }
  }
}
