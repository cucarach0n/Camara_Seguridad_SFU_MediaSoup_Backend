import { Injectable, Logger, forwardRef, Inject } from '@nestjs/common';
import { Cron, CronExpression } from '@nestjs/schedule';
import { InjectRepository } from '@nestjs/typeorm';
import { Repository } from 'typeorm';
import { GoogleDriveService } from '../google-drive/google-drive.service';
import { GrabacionesService } from '../grabaciones/grabaciones.service';
import { DeteccionesService } from '../detecciones/detecciones.service';
import { TransmisionesService } from '../transmisiones/transmisiones.service';
import { RecordingService } from './recording.service';
import { Usuario } from '../usuarios/entities/usuario.entity';
import {
  buildCameraFolder,
  buildUserFolder,
  getRecordingsRoot,
} from './storage-path.util';
import * as fs from 'fs';
import * as path from 'path';
import { execFile } from 'child_process';
const ffmpeg = require('fluent-ffmpeg');

@Injectable()
export class DvrUploaderService {
  private readonly logger = new Logger(DvrUploaderService.name);
  private readonly recordingsDir = getRecordingsRoot();
  private isProcessing = false;
  private pendingImmediateStreamers: Set<string> = new Set();

  constructor(
    private googleDriveService: GoogleDriveService,
    private grabacionesService: GrabacionesService,
    private deteccionesService: DeteccionesService,
    private transmisionesService: TransmisionesService,
    @Inject(forwardRef(() => RecordingService))
    private recordingService: RecordingService,
    @InjectRepository(Usuario)
    private usuariosRepo: Repository<Usuario>,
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

  /**
   * Recorre recursivamente recordings/ recolectando videos (.mp4, .webm, .mkv)
   * dentro de la nueva estructura <usuario>_id_<id>/<camara>_id_<id>/ y de carpetas legadas YYYY-MM-DD/.
   * Omite directorios de imágenes ('imagenes' y 'snapshots').
   */
  private collectVideoFiles(currentDir: string, acc: Array<{ filePath: string; fileName: string; relDir: string }>) {
    let entries: fs.Dirent[];
    try {
      entries = fs.readdirSync(currentDir, { withFileTypes: true });
    } catch {
      return;
    }

    for (const entry of entries) {
      const fullPath = path.join(currentDir, entry.name);
      if (entry.isDirectory()) {
        if (entry.name === 'snapshots' || entry.name === 'imagenes') continue;
        this.collectVideoFiles(fullPath, acc);
      } else if (entry.isFile()) {
        const name = entry.name;
        if (
          !name.endsWith('.faststart.mp4') &&
          (name.endsWith('.mp4') || name.endsWith('.webm') || name.endsWith('.mkv'))
        ) {
          const relDir = path.relative(this.recordingsDir, currentDir).replace(/\\/g, '/');
          acc.push({ filePath: fullPath, fileName: name, relDir });
        }
      }
    }
  }

  // Se ejecuta cada 5 minutos
  @Cron(CronExpression.EVERY_5_MINUTES)
  async handleCron() {
    await this.processFiles(true);
  }

  /**
   * Procesa inmediatamente los fragmentos cerrados de un streamer específico (sin enfriamiento),
   * sin tocar jamás los archivos activos de otras cámaras que siguen grabando.
   */
  async processAllImmediate(targetStreamerId?: string) {
    if (targetStreamerId) {
      this.logger.debug(`Procesamiento inmediato invocado solo para streamer ${targetStreamerId}...`);
      await this.processFiles(false, targetStreamerId);
    } else {
      this.logger.debug('Procesamiento inmediato global invocado (respetando grabaciones activas)...');
      await this.processFiles(true);
    }
  }

  private extractStreamerId(fileName: string): string | null {
    const parts = fileName.split('__');
    return parts.length >= 5 && parts[1] ? parts[1] : null;
  }

  private async processFiles(useCoolingTime: boolean, targetStreamerId?: string) {
    if (!fs.existsSync(this.recordingsDir)) return;
    if (this.isProcessing) {
      if (targetStreamerId) {
        this.pendingImmediateStreamers.add(targetStreamerId);
      }
      this.logger.debug('Procesamiento DVR ya en curso; omitiendo ejecución solapada.');
      return;
    }

    this.isProcessing = true;
    try {
      this.logger.debug('Buscando nuevos fragmentos de video e imágenes IA para subir a Google Drive...');
      const now = Date.now();
      const DEFAULT_COOLING_MS = 2 * 60 * 1000;

      const videoEntries: Array<{ filePath: string; fileName: string; relDir: string }> = [];
      this.collectVideoFiles(this.recordingsDir, videoEntries);

      // Identificar el archivo más reciente de cada streamer actualmente grabando para NO tocarlo nunca
      const activeStreamers = this.recordingService.getActiveStreamerIds();
      const newestFilePerActiveStreamer = new Map<string, { filePath: string; mtimeMs: number; fileName: string }>();

      for (const entry of videoEntries) {
        const sid = this.extractStreamerId(entry.fileName);
        if (!sid || !activeStreamers.has(sid)) continue;
        try {
          const st = fs.statSync(entry.filePath);
          const prev = newestFilePerActiveStreamer.get(sid);
          if (!prev || st.mtimeMs > prev.mtimeMs || (st.mtimeMs === prev.mtimeMs && entry.fileName > prev.fileName)) {
            newestFilePerActiveStreamer.set(sid, { filePath: entry.filePath, mtimeMs: st.mtimeMs, fileName: entry.fileName });
          }
        } catch {
          // archivo puede haber sido eliminado
        }
      }

      for (const { filePath, fileName: file, relDir } of videoEntries) {
        const markerPath = `${filePath}.processed`;

        // Si ya está procesado y registrado en DB, lo ignoramos
        if (fs.existsSync(markerPath)) continue;

        // Soporte temporal para marcadores antiguos
        if (fs.existsSync(`${filePath}.uploaded`)) {
          fs.renameSync(`${filePath}.uploaded`, markerPath);
          continue;
        }

        const fileStreamerId = this.extractStreamerId(file);

        // Si fue invocado para un streamer específico que acaba de detenerse, NO tocar archivos de otras cámaras
        if (targetStreamerId && fileStreamerId !== targetStreamerId) {
          continue;
        }

        // Protección crítica: NUNCA remuxear ni reemplazar el segmento actual de un streamer que está grabando en vivo
        if (fileStreamerId && this.recordingService.isRecordingActive(fileStreamerId)) {
          const activeNewest = newestFilePerActiveStreamer.get(fileStreamerId);
          if (activeNewest && activeNewest.filePath === filePath) {
            this.logger.debug(`Omitiendo segmento actualmente en grabación activa: ${file}`);
            continue;
          }
        }

        let stat: fs.Stats;
        try {
          stat = fs.statSync(filePath);
        } catch {
          continue;
        }
        const originalMtimeMs = stat.mtimeMs;
        const ageMs = now - originalMtimeMs;

        // Solo omitir tiempo de enfriamiento si coincide con targetStreamerId Y ese streamer ya no está grabando
        const canBypassCooling =
          !useCoolingTime &&
          Boolean(targetStreamerId) &&
          fileStreamerId === targetStreamerId &&
          !this.recordingService.isRecordingActive(targetStreamerId);

        const minAgeMs = canBypassCooling ? 0 : DEFAULT_COOLING_MS;

        // Si el archivo se modificó recientemente, esperar a que FFmpeg termine de cerrarlo
        if (ageMs < minAgeMs) continue;

        // Descartar archivos vacíos o truncados sin datos útiles (< 1KB)
        if (stat.size < 1024) {
          this.logger.warn(`Archivo de grabación vacío o corrupto (${stat.size} bytes), descartando: ${file}`);
          try {
            fs.writeFileSync(markerPath, '');
          } catch {}
          continue;
        }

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
              const duracion_matematica = Math.floor((originalMtimeMs - startDate.getTime()) / 1000);
              const duracion_real = await this.getVideoDuration(filePath);

              duracion_segundos = duracion_real > 0 ? duracion_real : Math.max(0, duracion_matematica);
            }
          } catch {
            this.logger.warn(`No se pudo extraer la fecha de inicio del archivo: ${file}`);
          }
        }

        // Resolver metadatos de usuario y cámara (incluyendo cámaras eliminadas lógicamente)
        let username: string | null = null;
        let cameraName: string | null = null;

        if (transmisionId) {
          try {
            const trans = await this.transmisionesService.findById(transmisionId, true);
            cameraName = trans.nombre || null;
            username = trans.usuario?.username || null;
            if (!userId && trans.user_id) userId = trans.user_id;
          } catch {
            // Cámara borrada físicamente en el pasado; se usará el nombre de carpeta si está disponible
          }
        }

        if (!username && userId) {
          const user = await this.usuariosRepo.findOne({ where: { id: userId } });
          username = user?.username || null;
        }

        // Guardar ruta relativa real en disco (corrige además el bug de cruce de medianoche)
        const storedRelDir = relDir || (startDate
          ? `${startDate.getFullYear()}-${String(startDate.getMonth() + 1).padStart(2, '0')}-${String(startDate.getDate()).padStart(2, '0')}`
          : '');

        let grabacionId: number | null = null;
        if (userId) {
          try {
            const g = await this.grabacionesService.registrarInicio({
              user_id: userId,
              transmision_id: transmisionId,
              camara_nombre: cameraName,
              nombre_archivo: file,
              ruta_archivo: storedRelDir,
              creado_en: startDate,
            });
            grabacionId = g.id;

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

            // Crear el marcador para no volver a procesarlo (independiente de si Drive está activo)
            fs.writeFileSync(markerPath, '');
            this.logger.log(`Video registrado en BD y marcado como procesado: ${storedRelDir}/${file}`);
          } catch (dbErr) {
            this.logger.error(`Error registrando el fragmento ${file} en BD:`, dbErr);
            continue;
          }
        }

        // Subir a Google Drive respetando exactamente la jerarquía <usuario>_id_<userId>/<camara>_id_<camaraId>/
        if (this.googleDriveService.isEnabled()) {
          const driveSegments = userId
            ? [buildUserFolder(username, userId), buildCameraFolder(cameraName, transmisionId)]
            : storedRelDir.split('/').filter(Boolean);

          const fileId = await this.googleDriveService.uploadFileToPath(filePath, file, driveSegments);

          if (fileId && grabacionId) {
            try {
              const urlDrive = `https://drive.google.com/file/d/${fileId}/view`;
              await this.grabacionesService.marcarSubidaDrive(grabacionId, urlDrive);
              this.logger.log(`Base de datos actualizada con URL de Drive para grabación ID: ${grabacionId}`);
            } catch (dbErr) {
              this.logger.error(`Error actualizando base de datos tras subida de ${file}:`, dbErr);
            }
          }
        }
      }

      // Segundo paso: subir a Google Drive las imágenes de detecciones IA pendientes
      await this.deteccionesService.uploadPendingSnapshots(50);
    } finally {
      this.isProcessing = false;
      if (this.pendingImmediateStreamers.size > 0) {
        const nextStreamer = this.pendingImmediateStreamers.values().next().value;
        this.pendingImmediateStreamers.delete(nextStreamer);
        setImmediate(() => {
          this.processFiles(false, nextStreamer).catch((e) =>
            this.logger.error(`Error procesando streamer pendiente ${nextStreamer}: ${e.message}`),
          );
        });
      }
    }
  }
}
