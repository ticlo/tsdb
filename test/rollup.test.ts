import assert from 'node:assert/strict';
import {describe, it} from 'node:test';
import {MemoryBackend, Tsdb, type RollupType} from '../src/index.ts';

describe('rollup semantics', () => {
  it('computes all 11 rollups, steady empty intervals, and final end-boundary timestamps', async () => {
    const db = await Tsdb.open({
      backend: new MemoryBackend(),
      timezone: 'UTC',
      flushIntervalMs: 0,
    });
    await db.createSeries('temp', {
      kind: 'number',
      raw: true,
      rollup15s: true,
      rollup5m: true,
      rollup1h: true,
      rollup1d: true,
    });

    const t0 = Date.UTC(2026, 0, 1, 0, 0, 0, 0);
    // Hour 0 (00:00..00:59:59.999): 10, 20, 30
    db.write('temp', t0 + 10_000, 10);
    db.write('temp', t0 + 600_000, 20);
    db.write('temp', t0 + 1_800_000, 30);
    // Hour 1 (01:00..01:59:59.999): steady (no writes!)
    // Hour 2 (02:00..02:59:59.999): 40, 25
    db.write('temp', t0 + 2 * 3_600_000 + 300_000, 40);
    db.write('temp', t0 + 2 * 3_600_000 + 900_000, 25);

    const endMs = t0 + 3 * 3_600_000 - 1; // 02:59:59.999

    const expected: Record<RollupType, number[]> = {
      count: [3, 0, 2],
      sum: [60, Number.NaN, 65],
      avg: [20, Number.NaN, 32.5],
      min: [10, Number.NaN, 25],
      max: [30, Number.NaN, 40],
      initial: [10, 30, 30],
      final: [30, 30, 25],
      first: [10, Number.NaN, 40],
      delta: [20, 0, -5],
      and: [10, Number.NaN, 25],
      or: [30, Number.NaN, 40],
    };

    for (const [rollup, expVals] of Object.entries(expected) as Array<[RollupType, number[]]>) {
      const res = await db.queryNumeric('temp', {start: t0, end: endMs, interval: '1h', rollup});
      assert.equal(res.points.length, 3, `length for ${rollup}`);
      for (let i = 0; i < 3; ++i) {
        if (Number.isNaN(expVals[i])) {
          assert.ok(Number.isNaN(res.points[i].value), `${rollup}[${i}] should be NaN`);
        } else {
          assert.equal(res.points[i].value, expVals[i], `${rollup}[${i}]`);
        }
        // Rule #4: final uses next interval start; all others use bucket start.
        const expectedTs = rollup === 'final' ? t0 + (i + 1) * 3_600_000 : t0 + i * 3_600_000;
        assert.equal(res.points[i].ts, expectedTs, `${rollup}[${i}].ts`);
      }
    }

    // Also verify inclusive end 01:59:59.999 with final returns 02:00:00.000.
    const final2h = await db.queryNumeric('temp', {
      start: t0,
      end: t0 + 2 * 3_600_000 - 1,
      interval: '1h',
      rollup: 'final',
    });
    assert.deepEqual(final2h.points, [
      {ts: t0 + 3_600_000, value: 30},
      {ts: t0 + 2 * 3_600_000, value: 30},
    ]);

    // Upward merge from 15s -> 1m and from 1h -> 3h must match raw aggregation.
    const merged3h = await db.queryNumeric('temp', {start: t0, end: endMs, interval: '3h', rollup: 'delta'});
    assert.deepEqual(merged3h.points, [{ts: t0, value: 15}]);

    await db.close();
  });

  it('handles boolean and/or rollups via 0/1 storage', async () => {
    const db = await Tsdb.open({backend: new MemoryBackend(), timezone: 'UTC', flushIntervalMs: 0});
    await db.createSeries('flag', {kind: 'boolean'});
    const t0 = Date.UTC(2026, 0, 1, 0, 0, 0, 0);

    db.write('flag', t0 + 1_000, true);
    db.write('flag', t0 + 2_000, true);
    db.write('flag', t0 + 3_600_000 + 1_000, true);
    db.write('flag', t0 + 3_600_000 + 2_000, false);

    const endMs = t0 + 2 * 3_600_000 - 1;
    const andRes = await db.queryNumeric('flag', {start: t0, end: endMs, interval: '1h', rollup: 'and'});
    const orRes = await db.queryNumeric('flag', {start: t0, end: endMs, interval: '1h', rollup: 'or'});
    assert.deepEqual(
      andRes.points.map((p) => p.value),
      [1, 0]
    );
    assert.deepEqual(
      orRes.points.map((p) => p.value),
      [1, 1]
    );
    await db.close();
  });

  it('uses current value as initial after data interruption instead of carrying old final across gap', async () => {
    const db = await Tsdb.open({backend: new MemoryBackend(), timezone: 'UTC', flushIntervalMs: 0});
    await db.createSeries('meter', {kind: 'number', raw: true, rollup15s: true, rollup5m: true, rollup1h: true});

    const t0 = Date.UTC(2026, 0, 1, 0, 0, 0, 0);
    // Hour 0: 100 -> 120
    db.write('meter', t0 + 10_000, 100);
    db.write('meter', t0 + 60_000, 120);
    // Interruption during Hour 1!
    db.markInterruption('meter', t0 + 3_600_000);
    // Hour 2: resumes with 500 -> 515
    db.write('meter', t0 + 2 * 3_600_000 + 10_000, 500);
    db.write('meter', t0 + 2 * 3_600_000 + 60_000, 515);

    const endMs = t0 + 3 * 3_600_000 - 1;
    const initialRes = await db.queryNumeric('meter', {start: t0, end: endMs, interval: '1h', rollup: 'initial'});
    const deltaRes = await db.queryNumeric('meter', {start: t0, end: endMs, interval: '1h', rollup: 'delta'});

    assert.equal(initialRes.points[0].value, 100);
    assert.ok(Number.isNaN(initialRes.points[1].value));
    assert.equal(initialRes.points[2].value, 500); // Rule #2: current value, NOT 120!

    assert.equal(deltaRes.points[0].value, 20);
    assert.ok(Number.isNaN(deltaRes.points[1].value));
    assert.equal(deltaRes.points[2].value, 15);

    // Same interruption check on raw-computed 1m interval when 15s is off:
    await db.createSeries('meterNo15s', {kind: 'number', raw: true, rollup15s: false, rollup5m: false, rollup1h: true});
    db.write('meterNo15s', t0 + 10_000, 100);
    db.markInterruption('meterNo15s', t0 + 60_000);
    db.write('meterNo15s', t0 + 180_000, 500);
    const minInit = await db.queryNumeric('meterNo15s', {
      start: t0,
      end: t0 + 240_000 - 1,
      interval: '1m',
      rollup: 'initial',
    });
    assert.equal(minInit.points[0].value, 100);
    assert.ok(Number.isNaN(minInit.points[1].value));
    assert.ok(Number.isNaN(minInit.points[2].value));
    assert.equal(minInit.points[3].value, 500);

    await db.close();
  });
});
