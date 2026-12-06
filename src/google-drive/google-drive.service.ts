import { Injectable, Logger } from '@nestjs/common';
import { google, drive_v3 } from 'googleapis';
import * as fs from 'fs';

@Injectable()
export class GoogleDriveService {
  private readonly logger = new Logger(GoogleDriveService.name);
  private drive: drive_v3.Drive | null = null;

  // Caché de IDs de carpeta en Drive (clave: `${parentId}::${folderName}`) y deduplicación concurrente
  private folderCache = new Map<string, string>();
  private inFlightFolders = new Map<string, Promise<string | null>>();

  constructor() {
    this.initDrive();
  }

  private initDrive() {
    try {
      const clientId = process.env.GOOGLE_CLIENT_ID;
      const clientSecret = process.env.GOOGLE_CLIENT_SECRET;
      const refreshToken = process.env.GOOGLE_REFRESH_TOKEN;

      if (!clientId || !clientSecret || !refreshToken) {
        this.logger.warn('Faltan credenciales OAuth2 de Google Drive en el .env. La subida estará deshabilitada.');
        return;
      }

      const oauth2Client = new google.auth.OAuth2(
        clientId,
        clientSecret,
        'https://developers.google.com/oauthplayground',
      );

      oauth2Client.setCredentials({
        refresh_token: refreshToken,
      });

      this.drive = google.drive({ version: 'v3', auth: oauth2Client });
      this.logger.log('Google Drive API inicializada correctamente.');
    } catch (error) {
      this.logger.error('Error inicializando Google Drive:', error);
    }
  }

  isEnabled(): boolean {
    return Boolean(this.drive && process.env.GOOGLE_DRIVE_FOLDER_ID);
  }

  private escapeDriveQueryValue(value: string): string {
    return value.replace(/\\/g, '\\\\').replace(/'/g, "\\'");
  }

  private detectMimeType(fileName: string): string {
    const lower = fileName.toLowerCase();
    if (lower.endsWith('.jpg') || lower.endsWith('.jpeg')) return 'image/jpeg';
    if (lower.endsWith('.png')) return 'image/png';
    if (lower.endsWith('.webp')) return 'image/webp';
    if (lower.endsWith('.webm')) return 'video/webm';
    if (lower.endsWith('.mkv')) return 'video/x-matroska';
    return 'video/mp4';
  }

  async getOrCreateFolder(folderName: string, parentId: string): Promise<string | null> {
    if (!this.drive) return null;

    const cleanName = folderName.trim();
    if (!cleanName) return parentId;

    const cacheKey = `${parentId}::${cleanName}`;
    const cached = this.folderCache.get(cacheKey);
    if (cached) return cached;

    const existingPromise = this.inFlightFolders.get(cacheKey);
    if (existingPromise) return existingPromise;

    const promise = (async (): Promise<string | null> => {
      try {
        const escaped = this.escapeDriveQueryValue(cleanName);
        const res = await this.drive!.files.list({
          q: `mimeType='application/vnd.google-apps.folder' and name='${escaped}' and '${parentId}' in parents and trashed=false`,
          fields: 'files(id, name)',
          spaces: 'drive',
          pageSize: 5,
        });

        if (res.data.files && res.data.files.length > 0 && res.data.files[0].id) {
          const foundId = res.data.files[0].id;
          this.folderCache.set(cacheKey, foundId);
          return foundId;
        }

        // Si el segmento sigue el patrón "<nombre>_id_<num>", reutilizar carpeta existente con el mismo sufijo _id_<num>
        // para evitar duplicados si el usuario o la cámara fue renombrado.
        const idSuffixMatch = cleanName.match(/(_id_\d+)$/);
        if (idSuffixMatch) {
          const suffix = idSuffixMatch[1];
          const escapedSuffix = this.escapeDriveQueryValue(suffix);
          const suffixRes = await this.drive!.files.list({
            q: `mimeType='application/vnd.google-apps.folder' and name contains '${escapedSuffix}' and '${parentId}' in parents and trashed=false`,
            fields: 'files(id, name)',
            spaces: 'drive',
            pageSize: 20,
          });
          const matchedFolder = (suffixRes.data.files || []).find(
            (f) => f.id && typeof f.name === 'string' && f.name.endsWith(suffix),
          );
          if (matchedFolder?.id) {
            this.folderCache.set(cacheKey, matchedFolder.id);
            return matchedFolder.id;
          }
        }

        const createRes = await this.drive!.files.create({
          requestBody: {
            name: cleanName,
            mimeType: 'application/vnd.google-apps.folder',
            parents: [parentId],
          },
          fields: 'id',
        });

        const createdId = createRes.data.id || null;
        if (createdId) {
          if (this.folderCache.size > 500) {
            this.folderCache.clear();
          }
          this.folderCache.set(cacheKey, createdId);
        }
        return createdId;
      } catch (e) {
        this.logger.error(`Error buscando/creando carpeta ${cleanName}: ${(e as Error).message}`);
        return null;
      } finally {
        this.inFlightFolders.delete(cacheKey);
      }
    })();

    this.inFlightFolders.set(cacheKey, promise);
    return promise;
  }

  /**
   * Garantiza una ruta jerárquica completa dentro de GOOGLE_DRIVE_FOLDER_ID.
   * Ej.: ['admin_id_1', 'camara_puerta_1_id_1', 'imagenes']
   */
  async ensureFolderPath(segments: string[], rootFolderId?: string): Promise<string | null> {
    if (!this.drive) return null;
    const baseFolderId = rootFolderId || process.env.GOOGLE_DRIVE_FOLDER_ID;
    if (!baseFolderId) return null;

    let currentParentId = baseFolderId;
    for (const seg of segments) {
      if (!seg) continue;
      const nextId = await this.getOrCreateFolder(seg, currentParentId);
      if (!nextId) return null;
      currentParentId = nextId;
    }
    return currentParentId;
  }

  /**
   * Sube cualquier archivo (video o imagen) dentro de la jerarquía de carpetas indicada.
   */
  async uploadFileToPath(
    filePath: string,
    fileName: string,
    folderSegments: string[],
    mimeType?: string,
  ): Promise<string | null> {
    if (!this.drive) {
      this.logger.warn('Drive no está inicializado; omitiendo subida.');
      return null;
    }

    const baseFolderId = process.env.GOOGLE_DRIVE_FOLDER_ID;
    if (!baseFolderId) {
      this.logger.error('GOOGLE_DRIVE_FOLDER_ID no está definido en el .env');
      return null;
    }

    try {
      const targetFolderId = (await this.ensureFolderPath(folderSegments, baseFolderId)) || baseFolderId;
      const fileMimeType = mimeType || this.detectMimeType(fileName);

      this.logger.log(
        `Subiendo a Google Drive: ${fileName} -> /${folderSegments.join('/')} (folderId=${targetFolderId})...`,
      );

      const res = await this.drive.files.create({
        requestBody: {
          name: fileName,
          parents: [targetFolderId],
          mimeType: fileMimeType,
        },
        media: {
          mimeType: fileMimeType,
          body: fs.createReadStream(filePath),
        },
        fields: 'id',
      });

      this.logger.log(`Subida completada (${fileMimeType}). File ID: ${res.data.id}`);
      return res.data.id || null;
    } catch (error) {
      this.logger.error(`Error subiendo el archivo ${fileName} a Google Drive:`, error);
      // Limpiar caché de carpetas por si un folderId fue borrado manualmente en Drive
      this.folderCache.clear();
      return null;
    }
  }

  /**
   * Wrapper retrocompatible para llamadas legadas (userId + fecha).
   */
  async uploadFile(
    filePath: string,
    fileName: string,
    userIdStr: string = 'NA',
    dateStr: string = '',
  ): Promise<string | null> {
    const segments: string[] = [];
    if (userIdStr && userIdStr !== 'NA') segments.push(`usuario_id_${userIdStr}`);
    if (dateStr) segments.push(dateStr);
    return this.uploadFileToPath(filePath, fileName, segments);
  }

  async deleteFile(fileId: string): Promise<boolean> {
    if (!this.drive) {
      this.logger.warn('Drive no está inicializado.');
      return false;
    }

    try {
      this.logger.log(`Eliminando archivo de Google Drive. File ID: ${fileId}...`);
      await this.drive.files.delete({ fileId });
      this.logger.log(`Archivo eliminado de Google Drive. File ID: ${fileId}`);
      return true;
    } catch (error) {
      this.logger.error(`Error eliminando el archivo ${fileId} de Google Drive:`, error);
      return false;
    }
  }

  async getFileStream(fileId: string, range?: string) {
    if (!this.drive) throw new Error('Drive no está inicializado');

    const headers: Record<string, string> = {};
    if (range) {
      headers['Range'] = range;
    }

    return this.drive.files.get(
      {
        fileId,
        alt: 'media',
      },
      {
        responseType: 'stream',
        headers,
      },
    );
  }
}
