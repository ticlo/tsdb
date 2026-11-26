import type {IntervalString, IntervalUnit, RollupTier, StandardInterval, TimestampInput} from './types.ts';

export const STANDARD_INTERVALS: readonly StandardInterval[] = [
  '15s',
  '30s',
  '1m',
  '5m',
  '10m',
  '15m',
  '30m',
  '1h',
  '3h',
  '6h',
  '12h',
  '1d',
  '1w',
  '2w',
  '1n',
  '3n',
  '6n',
  '1y',
];

const UNIT_APPROX_MS: Record<IntervalUnit, number> = {
  s: 1_000,
  m: 60_000,
  h: 3_600_000,
  d: 86_400_000,
  w: 7 * 86_400_000,
  n: 30 * 86_400_000,
  y: 365 * 86_400_000,
};

const STANDARD_INTERVAL_APPROX_MS: readonly number[] = [
  15_000,
  30_000,
  60_000,
  300_000,
  600_000,
  900_000,
  1_800_000,
  3_600_000,
  10_800_000,
  21_600_000,
  43_200_000,
  86_400_000,
  7 * 86_400_000,
  14 * 86_400_000,
  30 * 86_400_000,
  90 * 86_400_000,
  180 * 86_400_000,
  365 * 86_400_000,
];

export const TIER_STEP_MS: Record<RollupTier, number> = {
  '15s': 15_000,
  '5m': 300_000,
  '1h': 3_600_000,
  '1d': 86_400_000,
};

export interface ParsedInterval {
  raw: IntervalString;
  count: number;
  unit: IntervalUnit;
  fixedMs?: number;
  approxMs: number;
}

const intervalRegex = /^([1-9]\d*)(s|m|h|d|w|n|y)$/;
const parsedIntervalCache = new Map<string, ParsedInterval>();

export function toEpochMs(input: TimestampInput): number {
  if (typeof input === 'number') {
    if (!Number.isFinite(input)) throw new Error(`Invalid timestamp: ${input}`);
    return Math.trunc(input);
  }
  if (input instanceof Date) {
    const ms = input.getTime();
    if (!Number.isFinite(ms)) throw new Error('Invalid Date timestamp');
    return Math.trunc(ms);
  }
  if (input && typeof input.toMillis === 'function') {
    const ms = input.toMillis();
    if (!Number.isFinite(ms)) throw new Error('Invalid DateTime timestamp');
    return Math.trunc(ms);
  }
  throw new Error('Unsupported timestamp input');
}

export function parseInterval(interval: string): ParsedInterval {
  let parsed = parsedIntervalCache.get(interval);
  if (parsed) return parsed;
  const match = intervalRegex.exec(interval);
  if (!match) {
    throw new Error(`Invalid interval: ${interval}`);
  }
  const count = Number(match[1]);
  const unit = match[2] as IntervalUnit;
  const approxMs = count * UNIT_APPROX_MS[unit];
  const fixedMs = unit === 's' || unit === 'm' ? approxMs : undefined;
  parsed = {
    raw: interval as IntervalString,
    count,
    unit,
    fixedMs,
    approxMs,
  };
  parsedIntervalCache.set(interval, parsed);
  return parsed;
}

export function selectAutoInterval(startMs: number, endMs: number, minPoints = 64): StandardInterval {
  const spanMs = Math.max(1, endMs - startMs + 1);
  for (let i = STANDARD_INTERVALS.length - 1; i >= 0; --i) {
    if (spanMs / STANDARD_INTERVAL_APPROX_MS[i] > minPoints) {
      return STANDARD_INTERVALS[i];
    }
  }
  return STANDARD_INTERVALS[0];
}

export function canTierServeInterval(tier: RollupTier, interval: ParsedInterval): boolean {
  const {unit, count} = interval;
  switch (tier) {
    case '15s':
      return (unit === 's' && count % 15 === 0) || unit === 'm' || unit === 'h';
    case '5m':
      return (unit === 'm' && count % 5 === 0) || unit === 'h';
    case '1h':
      return unit === 'h' || unit === 'd' || unit === 'w' || unit === 'n' || unit === 'y';
    case '1d':
      return unit === 'd' || unit === 'w' || unit === 'n' || unit === 'y';
  }
}

interface LocalDateParts {
  year: number;
  month: number;
  day: number;
  hour: number;
  minute: number;
  second: number;
}

function ymdToEpochDay(year: number, month: number, day: number): number {
  return Math.floor(Date.UTC(year, month - 1, day) / 86_400_000);
}

function epochDayToYmd(dayOrd: number): {year: number; month: number; day: number} {
  const d = new Date(dayOrd * 86_400_000);
  return {
    year: d.getUTCFullYear(),
    month: d.getUTCMonth() + 1,
    day: d.getUTCDate(),
  };
}

export class ServerCalendar {
  readonly timezone: string;
  readonly weekStartsOn: 0 | 1;
  private readonly isUtc: boolean;
  private readonly formatter: Intl.DateTimeFormat | null;
  private readonly hourAnchorMs: number;
  private readonly dayMidnightCache = new Map<number, number>();
  private readonly monthStartCache = new Map<number, number>();

  // Single-entry hot caches for sequential writes/reads in the same day/hour.
  private cachedDayOrd = 0;
  private cachedDayStart = 0;
  private cachedDayEnd = -1;

  constructor(timezone?: string, weekStartsOn: 0 | 1 = 1) {
    this.timezone = timezone || Intl.DateTimeFormat().resolvedOptions().timeZone || 'UTC';
    this.weekStartsOn = weekStartsOn;
    this.isUtc = this.timezone === 'UTC' || this.timezone === 'Etc/UTC' || this.timezone === 'GMT';
    this.formatter = this.isUtc
      ? null
      : new Intl.DateTimeFormat('en-CA', {
          timeZone: this.timezone,
          year: 'numeric',
          month: '2-digit',
          day: '2-digit',
          hour: '2-digit',
          minute: '2-digit',
          second: '2-digit',
          hourCycle: 'h23',
        });
    this.hourAnchorMs = this.isUtc ? 0 : this.computeHourStart(0);
  }

  private getLocalParts(tsMs: number): LocalDateParts {
    const parts = this.formatter!.formatToParts(tsMs);
    let year = 0;
    let month = 0;
    let day = 0;
    let hour = 0;
    let minute = 0;
    let second = 0;
    for (let i = 0; i < parts.length; ++i) {
      const part = parts[i];
      switch (part.type) {
        case 'year':
          year = Number(part.value);
          break;
        case 'month':
          month = Number(part.value);
          break;
        case 'day':
          day = Number(part.value);
          break;
        case 'hour':
          hour = Number(part.value);
          break;
        case 'minute':
          minute = Number(part.value);
          break;
        case 'second':
          second = Number(part.value);
          break;
      }
    }
    return {year, month, day, hour, minute, second};
  }

  private computeHourStart(tsMs: number): number {
    const subSec = ((tsMs % 1000) + 1000) % 1000;
    const secStart = tsMs - subSec;
    const p = this.getLocalParts(secStart);
    let candidate = secStart - (p.minute * 60 + p.second) * 1000;
    const p2 = this.getLocalParts(candidate);
    if (p2.minute !== 0 || p2.second !== 0) {
      // Half-hour / unusual DST fallback: align to exact minute boundary.
      candidate -= (p2.minute * 60 + p2.second) * 1000;
    }
    return candidate;
  }

  floorHourMs(tsMs: number): number {
    if (this.isUtc) {
      return Math.floor(tsMs / 3_600_000) * 3_600_000;
    }
    return this.hourAnchorMs + Math.floor((tsMs - this.hourAnchorMs) / 3_600_000) * 3_600_000;
  }

  localDayOrdinal(tsMs: number): number {
    if (this.isUtc) {
      return Math.floor(tsMs / 86_400_000);
    }
    if (tsMs >= this.cachedDayStart && tsMs < this.cachedDayEnd) {
      return this.cachedDayOrd;
    }
    const p = this.getLocalParts(tsMs);
    const dayOrd = ymdToEpochDay(p.year, p.month, p.day);
    const start = this.dayOrdinalToUtcMs(dayOrd);
    const end = this.dayOrdinalToUtcMs(dayOrd + 1);
    this.cachedDayOrd = dayOrd;
    this.cachedDayStart = start;
    this.cachedDayEnd = end;
    return dayOrd;
  }

  dayOrdinalToUtcMs(dayOrd: number): number {
    if (this.isUtc) {
      return dayOrd * 86_400_000;
    }
    const cached = this.dayMidnightCache.get(dayOrd);
    if (cached !== undefined) return cached;

    let guess = dayOrd * 86_400_000;
    for (let iter = 0; iter < 4; ++iter) {
      const p = this.getLocalParts(guess);
      const curOrd = ymdToEpochDay(p.year, p.month, p.day);
      const todMs = ((p.hour * 60 + p.minute) * 60 + p.second) * 1000;
      if (curOrd === dayOrd && todMs === 0) {
        break;
      }
      if (curOrd === dayOrd && todMs > 0) {
        const before = guess - todMs;
        const pb = this.getLocalParts(before);
        if (ymdToEpochDay(pb.year, pb.month, pb.day) < dayOrd) {
          // DST midnight skip (00:00 jumps directly to 01:00): scan exact boundary at minute/hour resolution.
          let lo = before;
          let hi = guess;
          while (hi - lo > 60_000) {
            const mid = Math.floor((lo + hi) / 2);
            const pm = this.getLocalParts(mid);
            if (ymdToEpochDay(pm.year, pm.month, pm.day) >= dayOrd) hi = mid;
            else lo = mid;
          }
          guess = Math.floor(hi / 60_000) * 60_000;
          break;
        }
        guess = before;
      } else {
        guess += (dayOrd - curOrd) * 86_400_000 - todMs;
      }
    }
    const subSec = ((guess % 1000) + 1000) % 1000;
    guess -= subSec;
    this.dayMidnightCache.set(dayOrd, guess);
    return guess;
  }

  monthIndexToUtcMs(monthIdx: number): number {
    if (this.isUtc) {
      const year = Math.floor(monthIdx / 12);
      const month = ((monthIdx % 12) + 12) % 12;
      return Date.UTC(year, month, 1);
    }
    const cached = this.monthStartCache.get(monthIdx);
    if (cached !== undefined) return cached;
    const year = Math.floor(monthIdx / 12);
    const month = (((monthIdx % 12) + 12) % 12) + 1;
    const dayOrd = ymdToEpochDay(year, month, 1);
    const ms = this.dayOrdinalToUtcMs(dayOrd);
    this.monthStartCache.set(monthIdx, ms);
    return ms;
  }

  private localMonthIndex(tsMs: number): number {
    if (this.isUtc) {
      const d = new Date(tsMs);
      return d.getUTCFullYear() * 12 + d.getUTCMonth();
    }
    const dayOrd = this.localDayOrdinal(tsMs);
    const {year, month} = epochDayToYmd(dayOrd);
    return year * 12 + (month - 1);
  }

  tierToSlotId(tier: RollupTier, tsMs: number): number {
    switch (tier) {
      case '15s':
        return Math.floor(tsMs / 15_000);
      case '5m':
        return Math.floor(tsMs / 300_000);
      case '1h':
        return this.isUtc ? Math.floor(tsMs / 3_600_000) : Math.floor((tsMs - this.hourAnchorMs) / 3_600_000);
      case '1d':
        return this.localDayOrdinal(tsMs);
    }
  }

  tierSlotToUtcMs(tier: RollupTier, slotId: number): number {
    switch (tier) {
      case '15s':
        return slotId * 15_000;
      case '5m':
        return slotId * 300_000;
      case '1h':
        return this.isUtc ? slotId * 3_600_000 : this.hourAnchorMs + slotId * 3_600_000;
      case '1d':
        return this.dayOrdinalToUtcMs(slotId);
    }
  }

  floorInterval(tsMs: number, interval: ParsedInterval): number {
    const {unit, count, fixedMs} = interval;
    if (fixedMs !== undefined) {
      return Math.floor(tsMs / fixedMs) * fixedMs;
    }
    switch (unit) {
      case 'h': {
        if (count === 1) {
          return this.floorHourMs(tsMs);
        }
        if (this.isUtc) {
          const step = count * 3_600_000;
          return Math.floor(tsMs / step) * step;
        }
        const dayOrd = this.localDayOrdinal(tsMs);
        const dayStart = this.dayOrdinalToUtcMs(dayOrd);
        const p = this.getLocalParts(this.floorHourMs(tsMs));
        const bucketHour = Math.floor(p.hour / count) * count;
        if (bucketHour === 0) {
          return dayStart;
        }
        // Step from dayStart until local hour reaches bucketHour (handles DST days accurately).
        let cursor = dayStart + bucketHour * 3_600_000;
        if (cursor > tsMs) {
          cursor -= 3_600_000;
        }
        const pCursor = this.getLocalParts(cursor);
        if (pCursor.hour > bucketHour) {
          const prev = cursor - 3_600_000;
          if (prev >= dayStart && this.getLocalParts(prev).hour >= bucketHour) {
            cursor = prev;
          }
        } else if (pCursor.hour < bucketHour) {
          cursor += 3_600_000;
        }
        // If fall-back DST repeated the bucketHour, land on the first occurrence.
        if (cursor - 3_600_000 >= dayStart && this.getLocalParts(cursor - 3_600_000).hour === bucketHour) {
          cursor -= 3_600_000;
        }
        return cursor;
      }
      case 'd': {
        const dayOrd = this.localDayOrdinal(tsMs);
        const alignedOrd = count === 1 ? dayOrd : Math.floor(dayOrd / count) * count;
        return this.dayOrdinalToUtcMs(alignedOrd);
      }
      case 'w': {
        const dayOrd = this.localDayOrdinal(tsMs);
        // 1970-01-01 was Thursday (dow = 4).
        const weekAnchor = this.weekStartsOn === 1 ? 4 : 3;
        const weekDay = (((dayOrd + weekAnchor) % 7) + 7) % 7;
        const weekStartOrd = dayOrd - weekDay;
        const weekIndex = Math.floor((weekStartOrd + weekAnchor) / 7);
        const alignedWeekIndex = count === 1 ? weekIndex : Math.floor(weekIndex / count) * count;
        const alignedOrd = alignedWeekIndex * 7 - weekAnchor;
        return this.dayOrdinalToUtcMs(alignedOrd);
      }
      case 'n': {
        const monthIdx = this.localMonthIndex(tsMs);
        const alignedIdx = count === 1 ? monthIdx : Math.floor(monthIdx / count) * count;
        return this.monthIndexToUtcMs(alignedIdx);
      }
      case 'y': {
        const monthIdx = this.localMonthIndex(tsMs);
        const year = Math.floor(monthIdx / 12);
        const alignedYear = count === 1 ? year : Math.floor(year / count) * count;
        return this.monthIndexToUtcMs(alignedYear * 12);
      }
      default:
        return Math.floor(tsMs / interval.approxMs) * interval.approxMs;
    }
  }

  nextInterval(bucketStartMs: number, interval: ParsedInterval): number {
    const {unit, count, fixedMs} = interval;
    if (fixedMs !== undefined) {
      return bucketStartMs + fixedMs;
    }
    switch (unit) {
      case 'h': {
        if (count === 1) {
          return bucketStartMs + 3_600_000;
        }
        if (this.isUtc) {
          return bucketStartMs + count * 3_600_000;
        }
        const dayOrd = this.localDayOrdinal(bucketStartMs);
        const nextDayStart = this.dayOrdinalToUtcMs(dayOrd + 1);
        const p = this.getLocalParts(bucketStartMs);
        const targetHour = Math.floor(p.hour / count) * count + count;
        if (targetHour >= 24) {
          return nextDayStart;
        }
        let next = bucketStartMs + count * 3_600_000;
        if (next >= nextDayStart) return nextDayStart;
        const pn = this.getLocalParts(next);
        if (pn.hour > targetHour) {
          // Spring forward skipped an hour -> step back 1h to targetHour (or stay if targetHour was skipped).
          const prev = next - 3_600_000;
          if (this.getLocalParts(prev).hour === targetHour) next = prev;
        } else if (pn.hour < targetHour) {
          // Fall back repeated an hour -> step forward 1h.
          const ahead = next + 3_600_000;
          if (ahead < nextDayStart && this.getLocalParts(ahead).hour === targetHour) next = ahead;
        }
        return next;
      }
      case 'd': {
        const dayOrd = this.localDayOrdinal(bucketStartMs);
        return this.dayOrdinalToUtcMs(dayOrd + count);
      }
      case 'w': {
        const dayOrd = this.localDayOrdinal(bucketStartMs);
        return this.dayOrdinalToUtcMs(dayOrd + count * 7);
      }
      case 'n': {
        const monthIdx = this.localMonthIndex(bucketStartMs);
        return this.monthIndexToUtcMs(monthIdx + count);
      }
      case 'y': {
        const monthIdx = this.localMonthIndex(bucketStartMs);
        const year = Math.floor(monthIdx / 12);
        return this.monthIndexToUtcMs((year + count) * 12);
      }
      default:
        return bucketStartMs + interval.approxMs;
    }
  }

  ceilInterval(tsMs: number, interval: ParsedInterval): number {
    const floored = this.floorInterval(tsMs, interval);
    return floored === tsMs ? floored : this.nextInterval(floored, interval);
  }
}
