export type PredictionConfidence = 'insuficiente' | 'baja' | 'media' | 'alta';

export interface DailyHourlyObservation {
  dateStr: string; // YYYY-MM-DD
  hour: number; // 0..23
  count: number;
  dominantCategory?: string | null;
}

export interface HourlyForecastPoint {
  hour: number;
  label: string;
  expected: number;
  low: number;
  high: number;
  baseline: number;
  dominantCategory: string | null;
}

export interface AnomalyItem {
  hour: number;
  label: string;
  actual: number;
  expected: number;
  zScore: number;
  ratioPercent: number;
  severity: 'moderate' | 'severe';
}

export interface ForecastResult {
  targetDate: string;
  targetDayOfWeek: number;
  targetDayName: string;
  confidence: PredictionConfidence;
  historyDaysCount: number;
  sameWeekdaySamples: number;
  totalExpectedTomorrow: number;
  peakHour: {
    hour: number;
    label: string;
    expected: number;
    low: number;
    high: number;
    dominantCategory: string | null;
  } | null;
  peakWindow: {
    startHour: number;
    endHour: number;
    label: string;
    expectedTotal: number;
    lowTotal: number;
    highTotal: number;
  } | null;
  quietWindow: {
    startHour: number;
    endHour: number;
    label: string;
    expectedTotal: number;
  } | null;
  hourlyForecast: HourlyForecastPoint[];
  todayAnomalies: AnomalyItem[];
}

const DAY_NAMES_ES = [
  'Domingo',
  'Lunes',
  'Martes',
  'Miércoles',
  'Jueves',
  'Viernes',
  'Sábado',
];

const HALF_LIFE_DAYS = 14;
const DECAY_LAMBDA = Math.LN2 / HALF_LIFE_DAYS;

export function formatHourLabel(hour: number): string {
  const h = ((hour % 24) + 24) % 24;
  return `${String(h).padStart(2, '0')}:00`;
}

export function parseLocalDateStr(dateStr: string): Date {
  const [y, m, d] = dateStr.split('-').map(Number);
  return new Date(y, (m || 1) - 1, d || 1, 12, 0, 0, 0);
}

export function formatLocalDateStr(date: Date): string {
  const y = date.getFullYear();
  const m = String(date.getMonth() + 1).padStart(2, '0');
  const d = String(date.getDate()).padStart(2, '0');
  return `${y}-${m}-${d}`;
}

export function addDaysToDateStr(dateStr: string, deltaDays: number): string {
  const dt = parseLocalDateStr(dateStr);
  dt.setDate(dt.getDate() + deltaDays);
  return formatLocalDateStr(dt);
}

function isWeekend(dayOfWeek: number): boolean {
  return dayOfWeek === 0 || dayOfWeek === 6;
}

function computePercentile(sortedAsc: number[], p: number): number {
  if (sortedAsc.length === 0) return 0;
  if (sortedAsc.length === 1) return sortedAsc[0];
  const idx = (sortedAsc.length - 1) * p;
  const lo = Math.floor(idx);
  const hi = Math.ceil(idx);
  const weight = idx - lo;
  return sortedAsc[lo] * (1 - weight) + sortedAsc[hi] * weight;
}

function round1(val: number): number {
  return Math.round(val * 10) / 10;
}

interface DayProfile {
  dateStr: string;
  dayOfWeek: number;
  ageDays: number;
  hours: Array<number | null>; // null = sin cobertura DVR en esa hora
  categories: Array<string | null>;
}

/**
 * Calcula pronóstico horario 0..23 para un día objetivo usando EWMA estacional
 * (decaimiento temporal + afinidad de día de semana) con corrección de cobertura y P95 winsorizing.
 */
function estimateHourlyDistribution(
  profiles: DayProfile[],
  targetDayOfWeek: number,
): {
  expected: number[];
  std: number[];
  baseline: number[];
  dominantCategory: Array<string | null>;
} {
  const targetIsWeekend = isWeekend(targetDayOfWeek);

  // Calcular tope P95 por hora para amortiguar outliers puntuales
  const caps: number[] = Array(24).fill(Infinity);
  for (let h = 0; h < 24; h++) {
    const validVals = profiles
      .map((p) => p.hours[h])
      .filter((v): v is number => v !== null)
      .sort((a, b) => a - b);
    if (validVals.length >= 6) {
      const p95 = computePercentile(validVals, 0.95);
      caps[h] = Math.max(3, p95);
    }
  }

  const rawExpected = Array<number>(24).fill(0);
  const rawStd = Array<number>(24).fill(0);
  const baseline = Array<number>(24).fill(0);
  const dominantCategory: Array<string | null> = Array(24).fill(null);

  const sameWeekdayProfiles = profiles.filter((p) => p.dayOfWeek === targetDayOfWeek);
  const baselinePool = sameWeekdayProfiles.length >= 2 ? sameWeekdayProfiles : profiles;

  for (let h = 0; h < 24; h++) {
    let wSum = 0;
    let wySum = 0;
    const catWeights = new Map<string, number>();
    const samples: Array<{ w: number; y: number }> = [];

    for (const p of profiles) {
      const rawVal = p.hours[h];
      if (rawVal === null) continue;
      const y = Math.min(rawVal, caps[h]);

      const affinity =
        p.dayOfWeek === targetDayOfWeek
          ? 1.0
          : isWeekend(p.dayOfWeek) === targetIsWeekend
            ? 0.45
            : 0.15;

      const decay = Math.exp(-DECAY_LAMBDA * Math.max(0, p.ageDays));
      const w = decay * affinity;

      wSum += w;
      wySum += w * y;
      samples.push({ w, y });

      if (y > 0 && p.categories[h]) {
        const cat = p.categories[h]!;
        catWeights.set(cat, (catWeights.get(cat) || 0) + w * y);
      }
    }

    const mean = wSum > 0 ? wySum / wSum : 0;
    rawExpected[h] = mean;

    if (wSum > 0 && samples.length > 1) {
      let varNum = 0;
      for (const s of samples) {
        const diff = s.y - mean;
        varNum += s.w * diff * diff;
      }
      rawStd[h] = Math.sqrt(varNum / wSum);
    } else {
      rawStd[h] = Math.sqrt(Math.max(0, mean));
    }

    // Categoría dominante en esta hora
    let bestCat: string | null = null;
    let bestScore = 0;
    for (const [cat, score] of catWeights.entries()) {
      if (score > bestScore) {
        bestScore = score;
        bestCat = cat;
      }
    }
    dominantCategory[h] = bestCat;

    // Línea base simple (promedio sin decaimiento)
    const baseVals = baselinePool
      .map((p) => p.hours[h])
      .filter((v): v is number => v !== null);
    baseline[h] =
      baseVals.length > 0
        ? baseVals.reduce((acc, v) => acc + v, 0) / baseVals.length
        : 0;
  }

  // Suavizado circular [0.15, 0.70, 0.15] para tolerar corrimientos de ±30 min
  const expected = Array<number>(24).fill(0);
  const std = Array<number>(24).fill(0);
  for (let h = 0; h < 24; h++) {
    const prev = (h + 23) % 24;
    const next = (h + 1) % 24;
    expected[h] = 0.15 * rawExpected[prev] + 0.7 * rawExpected[h] + 0.15 * rawExpected[next];
    std[h] = 0.15 * rawStd[prev] + 0.7 * rawStd[h] + 0.15 * rawStd[next];
  }

  return { expected, std, baseline, dominantCategory };
}

export function computeNextDayForecast(params: {
  observations: DailyHourlyObservation[];
  coverageKeys?: Set<string>;
  todayDateStr: string;
  currentHour: number;
  windowDays?: number;
}): ForecastResult {
  const {
    observations,
    coverageKeys,
    todayDateStr,
    currentHour,
    windowDays = 56,
  } = params;

  const targetDate = addDaysToDateStr(todayDateStr, 1);
  const targetDt = parseLocalDateStr(targetDate);
  const targetDayOfWeek = targetDt.getDay();
  const targetDayName = DAY_NAMES_ES[targetDayOfWeek] || 'Mañana';

  const todayDt = parseLocalDateStr(todayDateStr);
  const todayDayOfWeek = todayDt.getDay();

  // Indexar observaciones por fecha|hora
  const obsMap = new Map<string, { count: number; dominantCategory: string | null }>();
  const datesWithObs = new Set<string>();
  const todayHourlyActual = Array<number>(24).fill(0);

  for (const obs of observations) {
    if (!obs?.dateStr || obs.hour < 0 || obs.hour > 23) continue;
    const count = Math.max(0, Number(obs.count) || 0);
    if (obs.dateStr === todayDateStr) {
      todayHourlyActual[obs.hour] += count;
      continue;
    }
    const key = `${obs.dateStr}|${obs.hour}`;
    const prev = obsMap.get(key);
    if (prev) {
      prev.count += count;
      if (!prev.dominantCategory && obs.dominantCategory) {
        prev.dominantCategory = obs.dominantCategory;
      }
    } else {
      obsMap.set(key, { count, dominantCategory: obs.dominantCategory || null });
    }
    if (count > 0) datesWithObs.add(obs.dateStr);
  }

  const hasCoverageInfo = Boolean(coverageKeys && coverageKeys.size > 0);
  const datesWithCoverage = new Set<string>();
  if (hasCoverageInfo && coverageKeys) {
    for (const k of coverageKeys) {
      const datePart = k.split('|')[0];
      if (datePart && datePart < todayDateStr) {
        datesWithCoverage.add(datePart);
      }
    }
  }

  // Construir perfiles históricos en los últimos `windowDays` días anteriores a hoy
  const profiles: DayProfile[] = [];
  for (let age = 1; age <= windowDays; age++) {
    const dateStr = addDaysToDateStr(todayDateStr, -age);
    const hasDataForDay = datesWithObs.has(dateStr) || datesWithCoverage.has(dateStr);
    if (!hasDataForDay) continue;

    const dt = parseLocalDateStr(dateStr);
    const hours: Array<number | null> = Array(24).fill(0);
    const categories: Array<string | null> = Array(24).fill(null);

    for (let h = 0; h < 24; h++) {
      const key = `${dateStr}|${h}`;
      const entry = obsMap.get(key);
      if (entry && entry.count > 0) {
        hours[h] = entry.count;
        categories[h] = entry.dominantCategory;
      } else if (hasCoverageInfo && !coverageKeys!.has(key)) {
        // Sin cobertura DVR registrada en esta hora -> evitar sesgo de "0 falso"
        hours[h] = null;
      } else {
        hours[h] = 0;
      }
    }

    profiles.push({
      dateStr,
      dayOfWeek: dt.getDay(),
      ageDays: age,
      hours,
      categories,
    });
  }

  const historyDaysCount = profiles.length;
  const sameWeekdaySamples = profiles.filter((p) => p.dayOfWeek === targetDayOfWeek).length;

  let confidence: PredictionConfidence = 'insuficiente';
  if (historyDaysCount >= 21 && sameWeekdaySamples >= 3) {
    confidence = 'alta';
  } else if (historyDaysCount >= 7) {
    confidence = 'media';
  } else if (historyDaysCount >= 3) {
    confidence = 'baja';
  }

  if (confidence === 'insuficiente') {
    return {
      targetDate,
      targetDayOfWeek,
      targetDayName,
      confidence,
      historyDaysCount,
      sameWeekdaySamples,
      totalExpectedTomorrow: 0,
      peakHour: null,
      peakWindow: null,
      quietWindow: null,
      hourlyForecast: Array.from({ length: 24 }, (_, hour) => ({
        hour,
        label: formatHourLabel(hour),
        expected: 0,
        low: 0,
        high: 0,
        baseline: 0,
        dominantCategory: null,
      })),
      todayAnomalies: [],
    };
  }

  // Pronóstico para mañana (targetDayOfWeek)
  const tomorrowDist = estimateHourlyDistribution(profiles, targetDayOfWeek);

  const hourlyForecast: HourlyForecastPoint[] = Array.from({ length: 24 }, (_, hour) => {
    const exp = round1(Math.max(0, tomorrowDist.expected[hour]));
    const spread = tomorrowDist.std[hour] * 0.8;
    const low = round1(Math.max(0, exp - spread));
    const high = round1(Math.max(exp, exp + spread));
    return {
      hour,
      label: formatHourLabel(hour),
      expected: exp,
      low,
      high,
      baseline: round1(Math.max(0, tomorrowDist.baseline[hour])),
      dominantCategory: tomorrowDist.dominantCategory[hour],
    };
  });

  const totalExpectedTomorrow = Math.round(
    hourlyForecast.reduce((acc, p) => acc + p.expected, 0),
  );

  // Hora pico puntual
  let peakPoint = hourlyForecast[0];
  for (const p of hourlyForecast) {
    if (p.expected > peakPoint.expected) {
      peakPoint = p;
    }
  }
  const peakHour =
    peakPoint && peakPoint.expected > 0
      ? {
          hour: peakPoint.hour,
          label: `${formatHourLabel(peakPoint.hour)} – ${formatHourLabel(peakPoint.hour + 1)}`,
          expected: peakPoint.expected,
          low: peakPoint.low,
          high: peakPoint.high,
          dominantCategory: peakPoint.dominantCategory,
        }
      : null;

  // Mejor ventana continua de 2 horas
  let bestWinStart = 0;
  let bestWinSum = -1;
  let bestWinLow = 0;
  let bestWinHigh = 0;
  for (let h = 0; h < 24; h++) {
    const next = (h + 1) % 24;
    const sum = hourlyForecast[h].expected + hourlyForecast[next].expected;
    if (sum > bestWinSum) {
      bestWinSum = sum;
      bestWinStart = h;
      bestWinLow = hourlyForecast[h].low + hourlyForecast[next].low;
      bestWinHigh = hourlyForecast[h].high + hourlyForecast[next].high;
    }
  }
  const peakWindow =
    bestWinSum > 0
      ? {
          startHour: bestWinStart,
          endHour: (bestWinStart + 2) % 24,
          label: `${formatHourLabel(bestWinStart)} – ${formatHourLabel(bestWinStart + 2)}`,
          expectedTotal: Math.round(bestWinSum),
          lowTotal: Math.floor(bestWinLow),
          highTotal: Math.ceil(bestWinHigh),
        }
      : null;

  // Ventana más tranquila de 3 horas consecutivas
  let quietStart = 0;
  let quietMin = Infinity;
  for (let h = 0; h < 24; h++) {
    const sum =
      hourlyForecast[h].expected +
      hourlyForecast[(h + 1) % 24].expected +
      hourlyForecast[(h + 2) % 24].expected;
    if (sum < quietMin) {
      quietMin = sum;
      quietStart = h;
    }
  }
  const quietWindow = {
    startHour: quietStart,
    endHour: (quietStart + 3) % 24,
    label: `${formatHourLabel(quietStart)} – ${formatHourLabel(quietStart + 3)}`,
    expectedTotal: round1(quietMin),
  };

  // Detección de anomalías en horas transcurridas de HOY
  const todayDist = estimateHourlyDistribution(profiles, todayDayOfWeek);
  const todayAnomalies: AnomalyItem[] = [];
  const maxHour = Math.max(0, Math.min(23, Math.floor(currentHour)));

  for (let h = 0; h <= maxHour; h++) {
    const actual = todayHourlyActual[h];
    if (actual < 3) continue;
    const expected = round1(Math.max(0, todayDist.expected[h]));
    const denom = Math.max(todayDist.std[h], 1.5);
    const zScore = round1((actual - expected) / denom);
    if (zScore >= 2.0) {
      const ratioPercent = expected > 0 ? Math.round(((actual - expected) / expected) * 100) : actual * 100;
      todayAnomalies.push({
        hour: h,
        label: `${formatHourLabel(h)} – ${formatHourLabel(h + 1)}`,
        actual,
        expected,
        zScore,
        ratioPercent,
        severity: zScore >= 3.0 && actual >= 6 ? 'severe' : 'moderate',
      });
    }
  }

  todayAnomalies.sort((a, b) => b.zScore - a.zScore);

  return {
    targetDate,
    targetDayOfWeek,
    targetDayName,
    confidence,
    historyDaysCount,
    sameWeekdaySamples,
    totalExpectedTomorrow,
    peakHour,
    peakWindow,
    quietWindow,
    hourlyForecast,
    todayAnomalies,
  };
}
