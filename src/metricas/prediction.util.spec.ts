import {
  computeNextDayForecast,
  addDaysToDateStr,
  DailyHourlyObservation,
} from './prediction.util';

describe('prediction.util - Motor Predictivo EWMA Estacional', () => {
  const today = '2026-12-27'; // Domingo -> Mañana 2026-12-28 (Lunes)

  it('retorna confianza insuficiente con menos de 3 días de historial', () => {
    const obs: DailyHourlyObservation[] = [
      { dateStr: '2026-12-26', hour: 18, count: 10, dominantCategory: 'persona' },
      { dateStr: '2026-12-25', hour: 18, count: 8, dominantCategory: 'persona' },
    ];

    const res = computeNextDayForecast({
      observations: obs,
      todayDateStr: today,
      currentHour: 16,
    });

    expect(res.confidence).toBe('insuficiente');
    expect(res.historyDaysCount).toBe(2);
    expect(res.peakHour).toBeNull();
    expect(res.hourlyForecast).toHaveLength(24);
  });

  it('detecta correctamente la hora pico y ventana pico con estacionalidad semanal (confianza alta)', () => {
    const obs: DailyHourlyObservation[] = [];
    // 28 días de historial: lunes con pico fuerte a las 18:00-19:00, resto de días moderados a las 10:00
    for (let age = 1; age <= 28; age++) {
      const dateStr = addDaysToDateStr(today, -age);
      const [y, m, d] = dateStr.split('-').map(Number);
      const dow = new Date(y, m - 1, d, 12).getDay();

      if (dow === 1) {
        // Lunes (mismo día que mañana)
        obs.push({ dateStr, hour: 18, count: 20, dominantCategory: 'persona' });
        obs.push({ dateStr, hour: 19, count: 16, dominantCategory: 'persona' });
        obs.push({ dateStr, hour: 10, count: 2, dominantCategory: 'vehiculo' });
      } else {
        obs.push({ dateStr, hour: 18, count: 6, dominantCategory: 'persona' });
        obs.push({ dateStr, hour: 10, count: 4, dominantCategory: 'vehiculo' });
      }
    }

    const res = computeNextDayForecast({
      observations: obs,
      todayDateStr: today,
      currentHour: 16,
    });

    expect(res.targetDate).toBe('2026-12-28');
    expect(res.targetDayName).toBe('Lunes');
    expect(res.confidence).toBe('alta');
    expect(res.sameWeekdaySamples).toBe(4);
    expect(res.peakHour?.hour).toBe(18);
    expect(res.peakHour?.dominantCategory).toBe('persona');
    expect(res.peakWindow?.startHour).toBe(18);
    expect(res.totalExpectedTomorrow).toBeGreaterThan(15);
  });

  it('no sesga a la baja horas sin cobertura DVR (cámara apagada)', () => {
    const obs: DailyHourlyObservation[] = [];
    const coverageKeys = new Set<string>();

    // 10 días: 5 días grabados con 12 eventos a las 14:00, y 5 días SIN grabación a las 14:00
    for (let age = 1; age <= 10; age++) {
      const dateStr = addDaysToDateStr(today, -age);
      // Todos los días tienen cobertura a las 09:00
      coverageKeys.add(`${dateStr}|9`);
      obs.push({ dateStr, hour: 9, count: 2, dominantCategory: 'persona' });

      if (age <= 5) {
        coverageKeys.add(`${dateStr}|14`);
        obs.push({ dateStr, hour: 14, count: 12, dominantCategory: 'persona' });
      }
      // Para age 6..10, NO agregamos coverageKeys a las 14 -> falta de grabación
    }

    const withCoverage = computeNextDayForecast({
      observations: obs,
      coverageKeys,
      todayDateStr: today,
      currentHour: 16,
    });

    const withoutCoverage = computeNextDayForecast({
      observations: obs,
      todayDateStr: today,
      currentHour: 16,
    });

    const expWith = withCoverage.hourlyForecast[14].expected;
    const expWithout = withoutCoverage.hourlyForecast[14].expected;
    expect(expWith).toBeGreaterThan(expWithout);
    expect(expWith).toBeGreaterThan(7.5);
  });

  it('detecta anomalías severas en el día en curso', () => {
    const obs: DailyHourlyObservation[] = [];
    for (let age = 1; age <= 14; age++) {
      const dateStr = addDaysToDateStr(today, -age);
      obs.push({ dateStr, hour: 15, count: 2, dominantCategory: 'persona' });
      obs.push({ dateStr, hour: 10, count: 5, dominantCategory: 'persona' });
    }
    // Hoy a las 15:00 hay un pico anómalo de 22 eventos vs ~2 esperados
    obs.push({ dateStr: today, hour: 15, count: 22, dominantCategory: 'persona' });
    // Hoy a las 10:00 es normal (5 eventos)
    obs.push({ dateStr: today, hour: 10, count: 5, dominantCategory: 'persona' });

    const res = computeNextDayForecast({
      observations: obs,
      todayDateStr: today,
      currentHour: 16,
    });

    expect(res.todayAnomalies.length).toBeGreaterThanOrEqual(1);
    const anomaly15 = res.todayAnomalies.find((a) => a.hour === 15);
    expect(anomaly15).toBeDefined();
    expect(anomaly15?.severity).toBe('severe');
    expect(anomaly15?.actual).toBe(22);
    expect(res.todayAnomalies.find((a) => a.hour === 10)).toBeUndefined();
  });
});
