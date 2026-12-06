import * as path from 'path';

/**
 * Raíz única y centralizada para todas las grabaciones e imágenes locales del backend.
 * Este archivo vive en backend/src/recording -> compilado en backend/dist/recording,
 * por lo que '../..' siempre apunta a backend/recordings.
 */
export function getRecordingsRoot(): string {
  return path.resolve(__dirname, '..', '..', 'recordings');
}

/**
 * Normaliza un nombre arbitrario (ej. "Cámara Puerta 1") a un segmento seguro
 * multiplataforma y compatible con Google Drive (ej. "camara_puerta_1").
 */
export function slugifySegment(raw: string | null | undefined, fallback = 'sin_nombre'): string {
  const clean = String(raw || '')
    .normalize('NFD')
    .replace(/[\u0300-\u036f]/g, '')
    .toLowerCase()
    .replace(/[^a-z0-9]+/g, '_')
    .replace(/^_+|_+$/g, '')
    .slice(0, 60);
  return clean || fallback;
}

/**
 * Carpeta de nivel 1 (Usuario): "<username>_id_<userId>", ej. "admin_id_1".
 */
export function buildUserFolder(username: string | null | undefined, userId: number): string {
  return `${slugifySegment(username, 'usuario')}_id_${userId}`;
}

/**
 * Carpeta de nivel 2 (Cámara): "<nombre_camara>_id_<camaraId>", ej. "camara_puerta_1_id_1".
 * Si no existe transmisionId (ej. webcam antigua sin registro), retorna "transmision_web_id_0".
 */
export function buildCameraFolder(
  cameraName: string | null | undefined,
  transmisionId: number | null | undefined,
): string {
  if (!transmisionId) {
    return 'transmision_web_id_0';
  }
  return `${slugifySegment(cameraName, 'camara')}_id_${transmisionId}`;
}

/**
 * Formatea una fecha local como carpeta diaria "YYYY-MM-DD", ej. "2026-12-05".
 */
export function formatDateFolder(date?: Date | string | number | null): string {
  const d = date ? new Date(date) : new Date();
  const valid = isNaN(d.getTime()) ? new Date() : d;
  return `${valid.getFullYear()}-${String(valid.getMonth() + 1).padStart(2, '0')}-${String(valid.getDate()).padStart(2, '0')}`;
}

/**
 * Ruta relativa (con '/' estilo POSIX para BD) base de una cámara (donde FFmpeg escribe el segmento abierto):
 * "<username>_id_<userId>/<nombre_camara>_id_<camaraId>"
 */
export function buildCameraRelativeDir(
  username: string | null | undefined,
  userId: number,
  cameraName: string | null | undefined,
  transmisionId: number | null | undefined,
): string {
  return `${buildUserFolder(username, userId)}/${buildCameraFolder(cameraName, transmisionId)}`;
}

/**
 * Ruta relativa (con '/' estilo POSIX para BD) diaria donde se consolidan los videos de una cámara:
 * "<username>_id_<userId>/<nombre_camara>_id_<camaraId>/<YYYY-MM-DD>"
 */
export function buildCameraDateRelativeDir(
  username: string | null | undefined,
  userId: number,
  cameraName: string | null | undefined,
  transmisionId: number | null | undefined,
  date?: Date | string | number | null,
): string {
  return `${buildCameraRelativeDir(username, userId, cameraName, transmisionId)}/${formatDateFolder(date)}`;
}

/**
 * Ruta relativa (con '/' estilo POSIX para BD) donde se guardan las imágenes IA del día de una cámara:
 * "<username>_id_<userId>/<nombre_camara>_id_<camaraId>/<YYYY-MM-DD>/imagenes"
 */
export function buildImagesRelativeDir(
  username: string | null | undefined,
  userId: number,
  cameraName: string | null | undefined,
  transmisionId: number | null | undefined,
  date?: Date | string | number | null,
): string {
  return `${buildCameraDateRelativeDir(username, userId, cameraName, transmisionId, date)}/imagenes`;
}

/**
 * Divide una ruta relativa (POSIX o Windows) en segmentos limpios para Google Drive o fs.
 */
export function splitRelativePathSegments(relPath: string | null | undefined): string[] {
  return String(relPath || '')
    .replace(/\\/g, '/')
    .split('/')
    .map((s) => s.trim())
    .filter((s) => s.length > 0 && s !== '.' && s !== '..');
}

/**
 * Resuelve una ruta absoluta dentro de recordings/ garantizando que nunca salga de la raíz.
 */
export function resolveRecordingPath(...relativeParts: string[]): string {
  const root = getRecordingsRoot();
  const normalizedSegments = relativeParts.flatMap((part) => splitRelativePathSegments(part));
  const resolved = path.resolve(root, ...normalizedSegments);
  if (resolved !== root && !resolved.startsWith(root + path.sep)) {
    throw new Error('Ruta de archivo fuera del directorio permitido de grabaciones');
  }
  return resolved;
}

/**
 * Extrae el fileId desde una URL de Google Drive o un fileId directo.
 */
export function extractDriveFileId(urlOrId: string | null | undefined): string | null {
  if (!urlOrId) return null;
  const trimmed = urlOrId.trim();
  const match = trimmed.match(/\/d\/([a-zA-Z0-9_-]+)/);
  if (match && match[1]) return match[1];
  if (/^[a-zA-Z0-9_-]{15,}$/.test(trimmed)) return trimmed;
  return null;
}
