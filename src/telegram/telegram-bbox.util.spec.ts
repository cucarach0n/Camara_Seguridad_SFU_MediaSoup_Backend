import sharp from 'sharp';
import {
  drawBoundingBoxesOnJpeg,
  isCameraMutedForSubscription,
  parseMuteDurationMinutes,
  parseTelegramCommand,
} from './telegram-bbox.util';

describe('telegram-bbox.util', () => {
  describe('parseTelegramCommand', () => {
    it('parsea comandos simples, con argumentos y con sufijo @Bot', () => {
      expect(parseTelegramCommand('/captura puerta 1')).toEqual({
        command: '/captura',
        args: 'puerta 1',
      });
      expect(parseTelegramCommand('/ptz@MyCamBot 2')).toEqual({
        command: '/ptz',
        args: '2',
      });
      expect(parseTelegramCommand('/ESTADO')).toEqual({
        command: '/estado',
        args: '',
      });
    });

    it('ignora mensajes que no son comandos', () => {
      expect(parseTelegramCommand('hola bot')).toBeNull();
      expect(parseTelegramCommand('')).toBeNull();
      expect(parseTelegramCommand(null)).toBeNull();
    });
  });

  describe('parseMuteDurationMinutes', () => {
    it('interpreta minutos, horas y off', () => {
      expect(parseMuteDurationMinutes('15m')).toBe(15);
      expect(parseMuteDurationMinutes('1h')).toBe(60);
      expect(parseMuteDurationMinutes('2h')).toBe(120);
      expect(parseMuteDurationMinutes('30')).toBe(30);
      expect(parseMuteDurationMinutes('off')).toBe('off');
      expect(parseMuteDurationMinutes('0')).toBe('off');
      expect(parseMuteDurationMinutes('abc')).toBeNull();
    });
  });

  describe('isCameraMutedForSubscription', () => {
    const now = Date.parse('2026-12-27T12:00:00.000Z');

    it('evalúa silencio global activo y expirado', () => {
      expect(
        isCameraMutedForSubscription({ silenciado_hasta: '2026-12-27T12:15:00.000Z' }, '1', now),
      ).toBe(true);
      expect(
        isCameraMutedForSubscription({ silenciado_hasta: '2026-12-27T11:55:00.000Z' }, '1', now),
      ).toBe(false);
    });

    it('evalúa silencio permanente y temporal por cámara', () => {
      const json = JSON.stringify({
        '10': true,
        '11': '2026-12-27T12:10:00.000Z',
        '12': '2026-12-27T11:00:00.000Z',
      });
      expect(isCameraMutedForSubscription({ camaras_silenciadas_json: json }, '10', now)).toBe(true);
      expect(isCameraMutedForSubscription({ camaras_silenciadas_json: json }, '11', now)).toBe(true);
      expect(isCameraMutedForSubscription({ camaras_silenciadas_json: json }, '12', now)).toBe(false);
      expect(isCameraMutedForSubscription({ camaras_silenciadas_json: json }, '13', now)).toBe(false);
    });
  });

  describe('drawBoundingBoxesOnJpeg', () => {
    it('compone recuadros SVG sobre un JPEG real y retorna JPEG válido', async () => {
      const sample = await sharp({
        create: { width: 100, height: 80, channels: 3, background: { r: 20, g: 30, b: 40 } },
      })
        .jpeg()
        .toBuffer();

      const out = await drawBoundingBoxesOnJpeg(sample, [[0.1, 0.2, 0.4, 0.5]], {
        category: 'persona',
        label: 'person',
        confidence: 0.91,
        drawBoxes: true,
      });

      expect(Buffer.isBuffer(out)).toBe(true);
      expect(out.length).toBeGreaterThan(100);
      expect(out[0]).toBe(0xff);
      expect(out[1]).toBe(0xd8);
    }, 25000);
  });
});
