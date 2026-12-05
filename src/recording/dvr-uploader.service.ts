import { Injectable, Logger } from '@nestjs/common';
import { Cron, CronExpression } from '@nestjs/schedule';
import { GoogleDriveService } from '../google-drive/google-drive.service';
import { GrabacionesService } from '../grabaciones/grabaciones.service';
import { DeteccionesService } from '../detecciones/detecciones.service';
import * as fs from 'fs';
import * as path from 'path';
import { execFile } from 'child_process';
const ffmpeg = require('fluent-ffmpeg');

@Injectable()
export class DvrUploaderService {
  private readonly logger = new Logger(DvrUploaderService.name);
  private readonly recordingsDir = path.join(__dirname, '..', '..', 'recordings');
  private isProcessing = false;

  constructor(
    private googleDriveService: GoogleDriveService,
    private grabacionesService: GrabacionesService,
    private deteccionesService: DeteccionesService,
  ) {}

  /**
   * Consolida un MP4 fragmentado (frag_keyframe+empty_moov) en un MP4 estándar con
   * átomo moov al inicio (+faststart) sin recodificar (-c copy). Esto evita que el
   * navegador haga cientos de peticiones HTTP 206 secuenciales en producción / Drive.
   */
  private remuxToFaststart(filePath: string): Promise<boolean> {
    return new Promise((resolve) => {
      if (!filePath.endsWith('.mp4')) return resolve(false);

      const tmpPath = filePath.replace(/\.mp4$/i, '.faststart.mp4');
      const args = [
        '-y',
        '-i', filePath,
        '-c', 'copy',
        '-movflags', '+faststart',
        tmpPath,
      ];

      execFile('ffmpeg', args, { timeout: 120000 }, (err) => {
        if (err) {
          this.logger.warn(`No se pudo remuxear a +faststart (${path.basename(filePath)}): ${err.message}`);
          try { if (fs.existsSync(tmpPath)) fs.unlinkSync(tmpPath); } catch {}
          return resolve(false);
        }

        try {
          const tmpStat = fs.statSync(tmpPath);
          if (tmpStat.size < 1024) {
            fs.unlinkSync(tmpPath);
            return resolve(false);
          }

          try {
            fs.renameSync(tmpPath, filePath);
          } catch {
            // En Windows renameSync puede fallar si el destino existe; reemplazar de forma segura
            fs.unlinkSync(filePath);
            fs.renameSync(tmpPath, filePath);
          }
          this.logger.log(`Remux +faststart completado para ${path.basename(filePath)} (${Math.round(tmpStat.size / 1024 / 1024)} MB)`);
          resolve(true);
        } catch (fsErr) {
          this.logger.warn(`Error reemplazando archivo remuxeado ${path.basename(filePath)}: ${(fsErr as Error).message}`);
          try { if (fs.existsSync(tmpPath)) fs.unlinkSync(tmpPath); } catch {}
          resolve(false);
        }
      });
    });
  }

  private getVideoDuration(filePath: string): Promise<number> {
    return new Promise((resolve) => {
      ffmpeg.ffprobe(filePath, (err, metadata) => {
        if (err || !metadata || !metadata.format || !metadata.format.duration) {
          return resolve(0);
        }
        resolve(Math.floor(metadata.format.duration));
      });
    });
  }

  // Se ejecuta cada 5 minutos
  @Cron(CronExpression.EVERY_5_MINUTES)
  async handleCron() {
    await this.processFiles(true);
  }

  async processAllImmediate() {
    this.logger.debug('Procesamiento inmediato invocado (bypass cooling time)...');
    await this.processFiles(false);
  }

  private async processFiles(useCoolingTime: boolean) {
    if (!fs.existsSync(this.recordingsDir)) return;
    if (this.isProcessing) {
      this.logger.debug('Procesamiento DVR ya en curso; omitiendo ejecución solapada.');
      return;
    }

    this.isProcessing = true;
    try {
      this.logger.debug('Buscando nuevos fragmentos de video para subir a Google Drive...');
      const now = Date.now();
      // Tiempo de "enfriamiento" de 2 minutos para asegurar que FFmpeg ya soltó el archivo
      const MIN_AGE_MS = useCoolingTime ? 2 * 60 * 1000 : 0;

      const directories = fs.readdirSync(this.recordingsDir);

      for (const dir of directories) {
        if (dir === 'snapshots') continue;
        const dirPath = path.join(this.recordingsDir, dir);
        if (!fs.statSync(dirPath).isDirectory()) continue;

        const files = fs.readdirSync(dirPath);

        // Filtrar solo mp4, webm y mkv (ignorando temporales .faststart.mp4)
        const videoFiles = files.filter(
          (f) => !f.endsWith('.faststart.mp4') && (f.endsWith('.mp4') || f.endsWith('.webm') || f.endsWith('.mkv')),
        );

        for (const file of videoFiles) {
          const filePath = path.join(dirPath, file);
          const markerPath = `${filePath}.processed`;

          // Si ya está procesado y registrado en DB, lo ignoramos
          if (fs.existsSync(markerPath)) continue;

          // Soporte temporal para marcadores antiguos
          if (fs.existsSync(`${filePath}.uploaded`)) {
            fs.renameSync(`${filePath}.uploaded`, markerPath);
            continue;
          }

          let stat = fs.statSync(filePath);
          const ageMs = now - stat.mtimeMs;

          // Si el archivo se modificó hace menos de 2 minutos, probablemente FFmpeg aún lo está escribiendo
          if (ageMs < MIN_AGE_MS) continue;

          // Consolidar fMP4 -> MP4 +faststart antes de medir tamaño, registrar en BD y subir a Drive
          if (file.endsWith('.mp4')) {
            await this.remuxToFaststart(filePath);
            stat = fs.statSync(filePath);
          }

          // El formato es: rec__streamerId__transmisionId__userId__fecha_hora.mp4
          let transmisionId: number | null = null;
          let userId: number | null = null;
          let duracion_segundos = 0;
          let startDate: Date | undefined;
          const parts = file.split('__');
          if (parts.length >= 5) {
            transmisionId = parts[2] !== 'NA' ? parseInt(parts[2], 10) : null;
            userId = parts[3] !== 'NA' ? parseInt(parts[3], 10) : null;

            try {
              const dateStr = parts[4].replace('.mp4', '').replace('.webm', '').replace('.mkv', '');
              if (dateStr.length >= 15) { // ej: 20260627_110335
                const year = parseInt(dateStr.substring(0, 4), 10);
                const month = parseInt(dateStr.substring(4, 6), 10) - 1;
                const day = parseInt(dateStr.substring(6, 8), 10);
                const hour = parseInt(dateStr.substring(9, 11), 10);
                const min = parseInt(dateStr.substring(11, 13), 10);
                const sec = parseInt(dateStr.substring(13, 15), 10);

                startDate = new Date(year, month, day, hour, min, sec);
                const duracion_matematica = Math.floor((stat.mtimeMs - startDate.getTime()) / 1000);
                const duracion_real = await this.getVideoDuration(filePath);

                duracion_segundos = duracion_real > 0 ? duracion_real : Math.max(0, duracion_matematica);
              }
            } catch (err) {
              this.logger.warn(`No se pudo extraer la fecha de inicio del archivo: ${file}`);
            }
          }

          // Crear el registro en la Base de Datos ya que el archivo está listo
          let grabacionId: number | null = null;
          let realDirName = dir;
          if (startDate) {
            realDirName = `${startDate.getFullYear()}-${String(startDate.getMonth() + 1).padStart(2, '0')}-${String(startDate.getDate()).padStart(2, '0')}`;
          }

          if (userId) {
            try {
              const g = await this.grabacionesService.registrarInicio({
                user_id: userId,
                transmision_id: transmisionId,
                nombre_archivo: file,
                ruta_archivo: realDirName,
                creado_en: startDate,
              });
              grabacionId = g.id;

              // Inmediatamente finalizarlo con su tamaño y duración
              await this.grabacionesService.finalizar(grabacionId, stat.size, duracion_segundos, file);

              // Vincular detecciones IA registradas durante el intervalo de este segmento MP4
              if (transmisionId && startDate) {
                await this.deteccionesService.vincularConGrabacion(
                  transmisionId,
                  grabacionId,
                  startDate,
                  duracion_segundos,
                );
              }

              // Crear el marcador para no volver a procesarlo NUNCA MÁS (independiente de si Drive funciona o no)
              fs.writeFileSync(markerPath, '');
              this.logger.log(`Video registrado en BD y marcado como procesado: ${file}`);
            } catch (dbErr) {
              this.logger.error(`Error registrando el fragmento ${file} en BD:`, dbErr);
              // No creamos el marcador para que se intente registrar en el siguiente ciclo
              continue;
            }
          }

          // Proceder a subir (opcional, si Drive está configurado)
          const fileId = await this.googleDriveService.uploadFile(filePath, file, userId ? userId.toString() : 'NA', realDirName);

          if (fileId && grabacionId) {
            try {
              const urlDrive = `https://drive.google.com/file/d/${fileId}/view`;
              await this.grabacionesService.marcarSubidaDrive(grabacionId, urlDrive);
              this.logger.log(`Base de datos actualizada con URL de Drive para ID: ${grabacionId}`);
            } catch (dbErr) {
              this.logger.error(`Error actualizando base de datos tras subida de ${file}:`, dbErr);
            }
          }
        }
      }
    } finally {
      this.isProcessing = false;
    }
  }
}
