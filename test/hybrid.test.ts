import assert from 'node:assert/strict';
import {describe, it} from 'node:test';
import {MemoryBackend, Tsdb} from '../src/index.ts';

describe('fallback, hybrid memory cache, and live subscription', () => {
  it('falls back to closest disk tier when requested interval is unavailable and stitches memory cache for recent data', async () => {
    const db = await Tsdb.open({backend: new MemoryBackend(), timezone: 'UTC', flushIntervalMs: 0});
    await db.createSeries('sensor', {
      kind: 'number',
      raw: false,
      rollup15s: false,
      rollup5m: false,
      rollup1h: true,
      rollup1d: true,
      memoryCache: {enabled: true, maxEntries: 100, maxAgeMs: 10 * 60_000},
    });

    const t0 = Date.UTC(2026, 0, 1, 0, 0, 0, 0);
    // Write 3 hours of data; memory cache (maxAge 10m) will only retain the last 10 minutes.
    db.write('sensor', t0 + 60_000, 10); // 00:01
    db.write('sensor', t0 + 3_600_000 + 60_000, 20); // 01:01

    // Recent minutes inside hour 2 (02:50..02:54):
    const h2 = t0 + 2 * 3_600_000;
    db.write('sensor', h2 + 50 * 60_000 + 5_000, 30); // 02:50:05
    db.write('sensor', h2 + 51 * 60_000 + 5_000, 40); // 02:51:05
    db.write('sensor', h2 + 52 * 60_000 + 5_000, 50); // 02:52:05
    db.write('sensor', h2 + 53 * 60_000 + 5_000, 60); // 02:53:05
    await db.flush();

    // 1. Old range outside memory cache with 1m requested -> falls back to 1h.
    const oldFallback = await db.queryNumeric('sensor', {
      start: t0,
      end: t0 + 2 * 3_600_000 - 1,
      interval: '1m',
      rollup: 'avg',
    });
    assert.equal(oldFallback.fallbackInterval, '1h');
    assert.deepEqual(oldFallback.points, [
      {ts: t0, value: 10},
      {ts: t0 + 3_600_000, value: 20},
    ]);

    // 2. Recent window fully inside memory cache at 1m -> exact 1m points without fallback.
    const recent1m = await db.queryNumeric('sensor', {
      start: h2 + 51 * 60_000,
      end: h2 + 54 * 60_000 - 1,
      interval: '1m',
      rollup: 'avg',
    });
    assert.equal(recent1m.fallbackInterval, undefined);
    assert.deepEqual(recent1m.points, [
      {ts: h2 + 51 * 60_000, value: 40},
      {ts: h2 + 52 * 60_000, value: 50},
      {ts: h2 + 53 * 60_000, value: 60},
    ]);

    // 3. Spanning range (00:00..02:53:59.999) at 1m -> stitches 1h old buckets + 1m memory buckets!
    const hybrid = await db.queryNumeric('sensor', {
      start: t0,
      end: h2 + 54 * 60_000 - 1,
      interval: '1m',
      rollup: 'final',
    });
    assert.equal(hybrid.fallbackInterval, '1h');
    assert.ok(hybrid.hybridSplitTs !== undefined);
    // Timestamps must remain strictly increasing across the splice boundary.
    for (let i = 1; i < hybrid.points.length; ++i) {
      assert.ok(hybrid.points[i].ts > hybrid.points[i - 1].ts);
    }
    assert.equal(hybrid.points.at(-1)?.value, 60);

    // 4. Raw query (`interval: null`) on recent window served from memory cache even when raw=false on disk!
    const recentRaw = await db.queryNumeric('sensor', {
      start: h2 + 51 * 60_000,
      end: h2 + 54 * 60_000 - 1,
      interval: null,
    });
    assert.deepEqual(recentRaw.points, [
      {ts: h2 + 51 * 60_000 + 5_000, value: 40},
      {ts: h2 + 52 * 60_000 + 5_000, value: 50},
      {ts: h2 + 53 * 60_000 + 5_000, value: 60},
    ]);

    await db.close();
  });

  it('notifies subscribers synchronously on write', async () => {
    const db = await Tsdb.open({backend: new MemoryBackend(), timezone: 'UTC', flushIntervalMs: 0});
    await db.createSeries('live', {kind: 'boolean'});
    const received: Array<{ts: number; value: unknown}> = [];
    const unsub = db.subscribe('live', (ts, value) => received.push({ts, value}));
    db.write('live', 1000, true);
    db.write('live', 2000, false);
    unsub();
    db.write('live', 3000, true);
    assert.deepEqual(received, [
      {ts: 1000, value: true},
      {ts: 2000, value: false},
    ]);
    await db.close();
  });
});
