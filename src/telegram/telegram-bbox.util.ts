import sharp from 'sharp';

export const TELEGRAM_CATEGORY_COLORS: Record<string, string> = {
  persona: '#14b8a6',
  animal: '#f59e0b',
  vehiculo: '#a855f7',
  otro: '#a1a1aa',
};

export const TELEGRAM_LABEL_ES: Record<string, string> = {
  person: 'Persona',
  dog: 'Perro',
  cat: 'Gato',
  bird: 'Ave',
  horse: 'Caballo',
  cow: 'Vaca',
  sheep: 'Oveja',
  car: 'Auto',
  motorcycle: 'Moto',
  bus: 'Autobús',
  truck: 'Camión',
  bicycle: 'Bicicleta',
  backpack: 'Mochila',
};

export function translateDetectionLabel(label?: string | null): string {
  if (!label) return 'Objeto';
  return TELEGRAM_LABEL_ES[label.toLowerCase()] || label;
}

export function escapeXml(str: string): string {
  return String(str)
    .replace(/&/g, '&amp;')
    .replace(/</g, '&lt;')
    .replace(/>/g, '&gt;')
    .replace(/"/g, '&quot;')
    .replace(/'/g, '&apos;');
}

export function escapeTelegramHtml(str: string): string {
  return String(str)
    .replace(/&/g, '&amp;')
    .replace(/</g, '&lt;')
    .replace(/>/g, '&gt;');
}

export function markdownToTelegramHtml(md: string): string {
  let text = escapeTelegramHtml(String(md || '').trim());
  // **bold** -> <b>bold</b>
  text = text.replace(/\*\*([^*]+)\*\*/g, '<b>$1</b>');
  // *italic* -> <i>italic</i>
  text = text.replace(/(^|\s)\*([^*\n]+)\*(?=\s|$|[.,;:!?])/g, '$1<i>$2</i>');
  // `code` -> <code>code</code>
  text = text.replace(/`([^`\n]+)`/g, '<code>$1</code>');
  // Headings ### Title -> <b>Title</b>
  text = text.replace(/^#{1,4}\s+(.+)$/gm, '<b>$1</b>');
  // Limitar tamaño al máximo seguro de Telegram sendMessage (4096)
  if (text.length > 3900) {
    text = text.slice(0, 3890) + '...';
  }
  return text;
}

/**
 * Redimensiona un JPEG a máx. `maxWidth` px y compone un overlay SVG vectorizado
 * con los contornos (bboxes normalizados [nx, ny, nw, nh]) y etiqueta de confianza.
 */
export async function drawBoundingBoxesOnJpeg(
  jpegBuffer: Buffer,
  bboxes: Array<[number, number, number, number]>,
  options?: {
    category?: string;
    label?: string;
    confidence?: number;
    maxWidth?: number;
    drawBoxes?: boolean;
  },
): Promise<Buffer> {
  if (!jpegBuffer || jpegBuffer.length < 100) return jpegBuffer;
  const maxWidth = Math.max(320, Math.min(1920, options?.maxWidth ?? 1280));
  const shouldDraw = options?.drawBoxes !== false && Array.isArray(bboxes) && bboxes.length > 0;

  try {
    const basePipeline = sharp(jpegBuffer).resize({
      width: maxWidth,
      withoutEnlargement: true,
    });

    if (!shouldDraw) {
      return await basePipeline.jpeg({ quality: 82 }).toBuffer();
    }

    const resizedBuf = await basePipeline.jpeg({ quality: 90 }).toBuffer();
    const meta = await sharp(resizedBuf).metadata();
    const imgW = meta.width || 0;
    const imgH = meta.height || 0;
    if (!imgW || !imgH) {
      return resizedBuf;
    }

    const stroke = TELEGRAM_CATEGORY_COLORS[options?.category || 'otro'] || TELEGRAM_CATEGORY_COLORS.otro;
    const labelTextBase = translateDetectionLabel(options?.label);
    const pctText =
      options?.confidence !== undefined && Number.isFinite(options.confidence)
        ? ` ${Math.round(Number(options.confidence) * 100)}%`
        : '';
    const fullLabel = `${labelTextBase}${pctText}`;
    const strokeWidth = Math.max(2, Math.round(imgW / 320));
    const fontSize = Math.max(12, Math.round(imgW / 54));
    const pillPadX = Math.round(fontSize * 0.5);
    const pillH = Math.round(fontSize * 1.45);
    const estPillW = Math.max(48, Math.round(fullLabel.length * fontSize * 0.58 + pillPadX * 2));

    const svgShapes: string[] = [];
    for (const box of bboxes) {
      if (!Array.isArray(box) || box.length < 4) continue;
      const [nx, ny, nw, nh] = box.map(Number);
      if (![nx, ny, nw, nh].every(Number.isFinite) || nw <= 0 || nh <= 0) continue;

      const x = Math.max(1, Math.min(imgW - 2, Math.round(nx * imgW)));
      const y = Math.max(1, Math.min(imgH - 2, Math.round(ny * imgH)));
      const w = Math.max(4, Math.min(imgW - x - 1, Math.round(nw * imgW)));
      const h = Math.max(4, Math.min(imgH - y - 1, Math.round(nh * imgH)));

      svgShapes.push(
        `<rect x="${x}" y="${y}" width="${w}" height="${h}" fill="none" stroke="rgba(0,0,0,0.65)" stroke-width="${strokeWidth + 2}" rx="4" />`,
        `<rect x="${x}" y="${y}" width="${w}" height="${h}" fill="none" stroke="${stroke}" stroke-width="${strokeWidth}" rx="4" />`,
      );

      const pillX = Math.max(2, Math.min(imgW - estPillW - 2, x));
      const pillY = y >= pillH + 4 ? y - pillH - 2 : Math.min(imgH - pillH - 2, y + 4);
      svgShapes.push(
        `<rect x="${pillX}" y="${pillY}" width="${estPillW}" height="${pillH}" fill="rgba(9,9,11,0.82)" stroke="${stroke}" stroke-width="1.5" rx="4" />`,
        `<text x="${pillX + pillPadX}" y="${pillY + Math.round(pillH * 0.72)}" font-family="DejaVu Sans, Arial, sans-serif" font-size="${fontSize}" font-weight="bold" fill="${stroke}">${escapeXml(fullLabel)}</text>`,
      );
    }

    if (svgShapes.length === 0) {
      return await sharp(resizedBuf).jpeg({ quality: 82 }).toBuffer();
    }

    const svg = `<svg width="${imgW}" height="${imgH}" viewBox="0 0 ${imgW} ${imgH}" xmlns="http://www.w3.org/2000/svg">${svgShapes.join('')}</svg>`;
    return await sharp(resizedBuf)
      .composite([{ input: Buffer.from(svg), top: 0, left: 0 }])
      .jpeg({ quality: 82 })
      .toBuffer();
  } catch {
    return jpegBuffer;
  }
}

export function parseMutedCamerasMap(raw?: string | null): Record<string, true | string> {
  if (!raw || typeof raw !== 'string') return {};
  try {
    const parsed = JSON.parse(raw);
    if (!parsed || typeof parsed !== 'object' || Array.isArray(parsed)) return {};
    const clean: Record<string, true | string> = {};
    for (const [k, v] of Object.entries(parsed)) {
      if (v === true) {
        clean[String(k)] = true;
      } else if (typeof v === 'string' && !Number.isNaN(Date.parse(v))) {
        clean[String(k)] = v;
      }
    }
    return clean;
  } catch {
    return {};
  }
}

export function isCameraMutedForSubscription(
  susc: {
    silenciado_hasta?: Date | string | null;
    camaras_silenciadas_json?: string | null;
  },
  cameraId: string,
  nowMs = Date.now(),
): boolean {
  if (susc.silenciado_hasta) {
    const untilMs = new Date(susc.silenciado_hasta).getTime();
    if (!Number.isNaN(untilMs) && untilMs > nowMs) {
      return true;
    }
  }

  const map = parseMutedCamerasMap(susc.camaras_silenciadas_json);
  const camEntry = map[String(cameraId)];
  if (camEntry === true) return true;
  if (typeof camEntry === 'string') {
    const untilMs = Date.parse(camEntry);
    if (!Number.isNaN(untilMs) && untilMs > nowMs) {
      return true;
    }
  }
  return false;
}

export function parseTelegramCommand(text?: string | null): { command: string; args: string } | null {
  if (!text || typeof text !== 'string') return null;
  const trimmed = text.trim();
  if (!trimmed.startsWith('/')) return null;

  const firstSpace = trimmed.search(/\s/);
  const head = firstSpace === -1 ? trimmed : trimmed.slice(0, firstSpace);
  const args = firstSpace === -1 ? '' : trimmed.slice(firstSpace).trim();

  // Remover sufijo @NombreBot en grupos
  const withoutAt = head.split('@')[0];
  const command = withoutAt.toLowerCase();
  if (!/^\/[a-z0-9_]+$/.test(command)) return null;
  return { command, args };
}

export function parseMuteDurationMinutes(token?: string | null): number | 'off' | null {
  if (!token || typeof token !== 'string') return null;
  const clean = token.trim().toLowerCase();
  if (clean === 'off' || clean === '0' || clean === 'no' || clean === 'activar') {
    return 'off';
  }
  const mMatch = clean.match(/^(\d{1,4})m(?:in)?$/);
  if (mMatch) {
    const mins = parseInt(mMatch[1], 10);
    return mins > 0 && mins <= 1440 ? mins : null;
  }
  const hMatch = clean.match(/^(\d{1,2})h$/);
  if (hMatch) {
    const mins = parseInt(hMatch[1], 10) * 60;
    return mins > 0 && mins <= 1440 ? mins : null;
  }
  const plainMatch = clean.match(/^(\d{1,4})$/);
  if (plainMatch) {
    const mins = parseInt(plainMatch[1], 10);
    return mins > 0 && mins <= 1440 ? mins : null;
  }
  return null;
}
