import assert from 'node:assert/strict';
import {describe, it} from 'node:test';
import {parseInterval, selectAutoInterval, ServerCalendar, STANDARD_INTERVALS, toEpochMs} from '../src/index.ts';

describe('time and calendar', () => {
  it('parses all standard intervals and custom intervals', () => {
    assert.equal(STANDARD_INTERVALS.length, 18);
    for (const iv of STANDARD_INTERVALS) {
      const parsed = parseInterval(iv);
      assert.equal(parsed.raw, iv);
      assert.ok(parsed.count > 0);
    }
    const custom = parseInterval('2d');
    assert.equal(custom.count, 2);
    assert.equal(custom.unit, 'd');
    assert.equal(custom.fixedMs, undefined);

    assert.throws(() => parseInterval('0s'));
    assert.throws(() => parseInterval('-5m'));
    assert.throws(() => parseInterval('1x'));
  });

  it('converts number, Date, and DateTime-like objects to epoch ms', () => {
    const ms = Date.UTC(2026, 5, 1, 12, 34, 56, 789);
    assert.equal(toEpochMs(ms), ms);
    assert.equal(toEpochMs(new Date(ms)), ms);
    assert.equal(toEpochMs({toMillis: () => ms}), ms);
  });

  it('selects auto intervals yielding more than 64 buckets', () => {
    const t0 = Date.UTC(2026, 0, 1, 0, 0, 0, 0);
    // 1h range ending at :59:59.999 -> 30s (120 buckets > 64)
    assert.equal(selectAutoInterval(t0, t0 + 3_600_000 - 1), '30s');
    // 1d range ending at 23:59:59.999 -> 15m (96 buckets > 64)
    assert.equal(selectAutoInterval(t0, t0 + 86_400_000 - 1), '15m');
    // 7d range -> 1h (168 buckets > 64)
    assert.equal(selectAutoInterval(t0, t0 + 7 * 86_400_000 - 1), '1h');
    // 1y range -> 1d (365 buckets > 64)
    assert.equal(selectAutoInterval(t0, t0 + 365 * 86_400_000 - 1), '1d');
    // Very short range -> falls back to 15s
    assert.equal(selectAutoInterval(t0, t0 + 60_000 - 1), '15s');
  });

  it('handles DST transitions (23h spring-forward and 25h fall-back) in America/Los_Angeles', () => {
    const cal = new ServerCalendar('America/Los_Angeles', 1);
    const iv1d = parseInterval('1d');
    const iv3h = parseInterval('3h');

    // Spring-forward: 2026-03-08 02:00 PST jumps to 03:00 PDT -> 23h day.
    const mar8Midnight = Date.parse('2026-03-08T08:00:00.000Z'); // 00:00 PST
    const mar9Midnight = Date.parse('2026-03-09T07:00:00.000Z'); // 00:00 PDT
    assert.equal(cal.floorInterval(mar8Midnight + 5 * 3_600_000, iv1d), mar8Midnight);
    assert.equal(cal.nextInterval(mar8Midnight, iv1d), mar9Midnight);
    assert.equal((mar9Midnight - mar8Midnight) / 3_600_000, 23);

    // Fall-back: 2026-11-01 02:00 PDT falls back to 01:00 PST -> 25h day.
    const nov1Midnight = Date.parse('2026-11-01T07:00:00.000Z'); // 00:00 PDT
    const nov2Midnight = Date.parse('2026-11-02T08:00:00.000Z'); // 00:00 PST
    assert.equal(cal.floorInterval(nov1Midnight + 10 * 3_600_000, iv1d), nov1Midnight);
    assert.equal(cal.nextInterval(nov1Midnight, iv1d), nov2Midnight);
    assert.equal((nov2Midnight - nov1Midnight) / 3_600_000, 25);

    // 3h buckets across 25h fall-back day should sum back to nov2Midnight cleanly.
    const b0 = nov1Midnight;
    const b1 = cal.nextInterval(b0, iv3h); // 00:00..03:00 (4h span on fall-back day)
    assert.equal(b1, nov1Midnight + 4 * 3_600_000);
    let cursor = b0;
    for (let i = 0; i < 8; ++i) cursor = cal.nextInterval(cursor, iv3h);
    assert.equal(cursor, nov2Midnight);
  });

  it('aligns half-hour timezone (Asia/Kolkata UTC+5:30) 1h and 1d grids to local clock', () => {
    const cal = new ServerCalendar('Asia/Kolkata', 1);
    // 2026-06-01 00:00:00.000 IST == 2026-05-31 18:30:00.000 UTC
    const istMidnight = Date.parse('2026-05-31T18:30:00.000Z');
    const ist1am = Date.parse('2026-05-31T19:30:00.000Z');
    assert.equal(cal.floorInterval(istMidnight + 123_456, parseInterval('1d')), istMidnight);
    assert.equal(cal.floorInterval(ist1am + 45_000, parseInterval('1h')), ist1am);
    assert.equal(cal.tierToSlotId('1d', istMidnight + 86_399_999), cal.tierToSlotId('1d', istMidnight));
    assert.equal(cal.tierToSlotId('1h', ist1am + 3_599_999), cal.tierToSlotId('1h', ist1am));
  });
});
