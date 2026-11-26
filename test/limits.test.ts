import assert from 'node:assert/strict';
import fs from 'node:fs/promises';
import os from 'node:os';
import path from 'node:path';
import {afterEach, describe, it} from 'node:test';
import {Tsdb, type ValueCodec} from '../src/index.ts';

describe('Global byte size limits and whole-chunk eviction', () => {
  const tempDirs: string[] = [];

  async function makeTempDir(): Promise<string> {
    const dir = await fs.mkdtemp(path.join(os.tmpdir(), 'ticlo-tsdb-limits-'));
    tempDirs.push(dir);
    return dir;
  }

  afterEach(async () => {
    while (tempDirs.length > 0) {
      const dir = tempDirs.pop()!;
      await fs.rm(dir, {recursive: true, force: true});
    }
  });

  it('rejects invalid trimTargetRatio', async () => {
    const dir = await makeTempDir();
    await assert.rejects(
      Tsdb.open({dir, flushIntervalMs: 0, storageLimits: {rawNumericMaxBytes: 1024, trimTargetRatio: 1}})
    );
    await assert.rejects(
      Tsdb.open({dir, flushIntervalMs: 0, storageLimits: {rawNumericMaxBytes: 1024, trimTargetRatio: 0}})
    );
  });

  it('enforces rawNumericMaxBytes via whole-chunk eviction and aligns start times across unequal & dormant series', async () => {
    const dir = await makeTempDir();
    // Chunk size: 32B header + 16*16B = 288B max per chunk; maxBytes: 4000B -> target ~2800B (70%).
    const db1 = await Tsdb.open({
      dir,
      timezone: 'UTC',
      flushIntervalMs: 0,
      chunkSize: {rawNumericChunkBytes: 288},
      storageLimits: {rawNumericMaxBytes: 4000, trimTargetRatio: 0.7},
    });

    await db1.createSeries('fast', {kind: 'number', raw: true, rollup1h: false, rollup1d: false});
    await db1.createSeries('slow', {kind: 'number', raw: true, rollup1h: false, rollup1d: false});
    await db1.createSeries('dormant', {kind: 'number', raw: true, rollup1h: false, rollup1d: false});

    const t0 = Date.UTC(2026, 0, 1, 0, 0, 0, 0);

    // Dormant writes only near t0 (stops early).
    for (let i = 0; i < 16; ++i) {
      db1.write('dormant', t0 + i * 1_000, i);
    }

    // Fast writes every 1s, Slow writes every 4s over 400s.
    for (let s = 0; s < 400; ++s) {
      const ts = t0 + s * 1_000;
      db1.write('fast', ts, s);
      if (s % 4 === 0) {
        db1.write('slow', ts, s);
      }
    }

    // Flush intermediate batch so we can snapshot disk chunk sizes before final eviction check.
    await db1.flush();

    const usageAfter = db1.getStorageUsage();
    assert.ok(usageAfter.rawNumericBytes <= 4000, `Expected <= 4000, got ${usageAfter.rawNumericBytes}`);
    assert.ok(usageAfter.rawNumericBytes >= 2000, `Expected >= 2000, got ${usageAfter.rawNumericBytes}`);

    // Dormant series stopped at t0+15s which is older than surviving aligned window -> its chunk was evicted.
    const dormantRes = await db1.queryNumeric('dormant', {start: t0, end: t0 + 500_000, interval: null});
    assert.equal(dormantRes.points.length, 0);

    // Fast and slow surviving start times should be roughly aligned (well within 1 slow chunk span).
    const fastRes = await db1.queryNumeric('fast', {start: t0, end: t0 + 500_000, interval: null});
    const slowRes = await db1.queryNumeric('slow', {start: t0, end: t0 + 500_000, interval: null});
    assert.ok(fastRes.points.length > 0 && slowRes.points.length > 0);
    const startDiffMs = Math.abs(fastRes.points[0].ts - slowRes.points[0].ts);
    assert.ok(startDiffMs <= 80_000, `Expected aligned starts within 80s, got ${startDiffMs}ms`);
    assert.equal(fastRes.points.at(-1)?.ts, t0 + 399_000);
    assert.equal(slowRes.points.at(-1)?.ts, t0 + 396_000);

    // Verify whole-chunk-only storage files on disk (surviving sealed chunks are exact full chunk size 288B).
    const fastDir = path.join(dir, 'series', db1.getSeriesMeta('fast')!.dirKey);
    const fastFiles = (await fs.readdir(fastDir)).filter((f) => /^raw_\d+\.bin$/.test(f)).sort();
    assert.ok(fastFiles.length >= 2);
    for (const file of fastFiles.slice(0, -1)) {
      const stat = await fs.stat(path.join(fastDir, file));
      assert.equal(stat.size, 288, `Surviving sealed chunk ${file} should remain unsplit (288B)`);
    }

    await db1.close();

    // Reopen and verify persisted usage and query results match.
    const db2 = await Tsdb.open({
      dir,
      timezone: 'UTC',
      flushIntervalMs: 0,
      chunkSize: {rawNumericChunkBytes: 288},
      storageLimits: {rawNumericMaxBytes: 4000, trimTargetRatio: 0.7},
    });
    try {
      assert.equal(db2.getStorageUsage().rawNumericBytes, usageAfter.rawNumericBytes);
      const fastReopened = await db2.queryNumeric('fast', {start: t0, end: t0 + 500_000, interval: null});
      assert.deepEqual(fastReopened.points, fastRes.points);
    } finally {
      await db2.close();
    }
  });

  it('enforces rawValueMaxBytes across value series and persists accurately', async () => {
    const dir = await makeTempDir();
    const codec: ValueCodec = {stringify: JSON.stringify, parse: JSON.parse};

    const db1 = await Tsdb.open({
      dir,
      timezone: 'UTC',
      flushIntervalMs: 0,
      valueCodec: codec,
      chunkSize: {rawValueChunkBytes: 300},
      storageLimits: {rawValueMaxBytes: 3000, trimTargetRatio: 0.7},
    });

    await db1.createSeries('logsA', {kind: 'value'});
    await db1.createSeries('logsB', {kind: 'value'});

    const t0 = Date.UTC(2026, 1, 1, 0, 0, 0, 0);
    for (let i = 0; i < 120; ++i) {
      db1.write('logsA', t0 + i * 1_000, `msg-${String(i).padStart(4, '0')}-payload-data`);
      if (i % 2 === 0) {
        db1.write('logsB', t0 + i * 1_000, {idx: i, tag: 'audit-event'});
      }
      if (i % 10 === 9) {
        await db1.flush();
      }
    }

    const usage = db1.getStorageUsage();
    assert.ok(usage.rawValueBytes <= 3000, `Expected <= 3000, got ${usage.rawValueBytes}`);
    assert.ok(usage.rawValueBytes > 0);

    const aAsc = await db1.queryValues('logsA', {start: t0, end: t0 + 200_000, order: 'asc'});
    const bDesc = await db1.queryValues('logsB', {start: t0, end: t0 + 200_000, order: 'desc'});
    assert.ok(aAsc.points.length > 0 && bDesc.points.length > 0);
    assert.equal(aAsc.points.at(-1)?.ts, t0 + 119_000);
    assert.deepEqual(bDesc.points[0], {ts: t0 + 118_000, value: {idx: 118, tag: 'audit-event'}});
    assert.ok(Math.abs(aAsc.points[0].ts - bDesc.points.at(-1)!.ts) <= 30_000);

    await db1.close();

    const db2 = await Tsdb.open({
      dir,
      timezone: 'UTC',
      flushIntervalMs: 0,
      valueCodec: codec,
      chunkSize: {rawValueChunkBytes: 300},
      storageLimits: {rawValueMaxBytes: 3000, trimTargetRatio: 0.7},
    });
    try {
      assert.equal(db2.getStorageUsage().rawValueBytes, usage.rawValueBytes);
      const aReopen = await db2.queryValues('logsA', {start: t0, end: t0 + 200_000, order: 'asc'});
      assert.deepEqual(aReopen.points, aAsc.points);
    } finally {
      await db2.close();
    }
  });

  it('allocates rollupMaxBytes equally across tiers so coarser tiers retain older history', async () => {
    const dir = await makeTempDir();
    // 10 slots/chunk => 64 + 10*56 = 624B per full chunk.
    // rollupMaxBytes = 5000B => target 3500B => ~875B fair share per tier when all 4 populated.
    const db = await Tsdb.open({
      dir,
      timezone: 'UTC',
      flushIntervalMs: 0,
      chunkSize: {rollupChunkSlots: 10},
      storageLimits: {rollupMaxBytes: 5000, trimTargetRatio: 0.7},
    });

    await db.createSeries('metric', {
      kind: 'number',
      raw: false,
      rollup15s: true,
      rollup5m: true,
      rollup1h: true,
      rollup1d: true,
    });

    // Write one sample every 15m across 35 days so 1d creates 4 chunks (35 slots),
    // 1h creates many chunks, 5m & 15s cap synthetic gap fill at MAX_SYNTHETIC_GAP_SLOTS or advance slots cleanly.
    // To avoid excessive synthetic slot generation on 15s across 35d, step cleanly every 15s for 60 hours (~14,400 pts)?
    // Faster & simpler for 15s/5m/1h/1d: markInterruption every 1 day so all 4 tiers get populated across 30 days cleanly!
    const t0 = Date.UTC(2026, 0, 1, 0, 0, 0, 0);
    for (let day = 0; day < 30; ++day) {
      const dayBase = t0 + day * 86_400_000;
      db.markInterruption('metric', dayBase);
      // 3 hours * 4 slots/hr -> fills 3 hourly slots, multiple 5m/15s slots, 1 daily slot.
      for (let h = 0; h < 2; ++h) {
        for (let m = 0; m < 12; ++m) {
          db.write('metric', dayBase + h * 3_600_000 + m * 300_000, day * 100 + h * 10 + m);
        }
      }
      await db.flush();
    }

    const usage = db.getStorageUsage();
    assert.ok(usage.rollupBytes <= 5000, `Expected total rollup <= 5000B, got ${usage.rollupBytes}`);

    // Because each populated tier aims for an equal byte budget, 1d retains much older history than 1h/5m/15s.
    const qStart = t0;
    const qEnd = t0 + 30 * 86_400_000 - 1;
    const d1 = await db.queryNumeric('metric', {start: qStart, end: qEnd, interval: '1d', rollup: 'max'});
    const h1 = await db.queryNumeric('metric', {start: qStart, end: qEnd, interval: '1h', rollup: 'max'});
    const m5 = await db.queryNumeric('metric', {start: qStart, end: qEnd, interval: '5m', rollup: 'max'});
    const s15 = await db.queryNumeric('metric', {start: qStart, end: qEnd, interval: '15s', rollup: 'max'});

    assert.ok(d1.points[0].ts <= h1.points[0].ts, '1d should start no later than 1h');
    assert.ok(h1.points[0].ts < m5.points[0].ts, '1h should keep older history than 5m');
    assert.ok(m5.points[0].ts <= s15.points[0].ts, '5m should start no later than 15s');

    // Rollup tier sizes should all stay near or below the equal-tier share once trimmed.
    for (const tier of ['15s', '5m', '1h', '1d'] as const) {
      assert.ok(usage.rollupTierBytes[tier] <= 1800, `${tier} used ${usage.rollupTierBytes[tier]}B`);
    }

    // Querying 15s over a historical day retained by 1d/1h but evicted from 15s should seamlessly fall back to a coarser surviving tier.
    const histStart = d1.points[0].ts;
    assert.ok(histStart < s15.points[0].ts);
    const oldRes = await db.queryNumeric('metric', {
      start: histStart,
      end: histStart + 86_400_000 - 1,
      interval: '15s',
      rollup: 'avg',
    });
    assert.ok(oldRes.points.length > 0);
    assert.ok(oldRes.fallbackInterval !== undefined);

    await db.close();
  });

  it('allows smaller rollup tiers to borrow unused budget (water-filling) and falls back cleanly on tight limits', async () => {
    const dir = await makeTempDir();
    // Very tight rawNumericMaxBytes (50B) smaller than a single active chunk (min 48B header + records):
    // must protect the active tail chunk and back off cleanly without error or spinning.
    const db = await Tsdb.open({
      dir,
      timezone: 'UTC',
      flushIntervalMs: 0,
      chunkSize: {rawNumericChunkBytes: 288, rollupChunkSlots: 10},
      storageLimits: {
        rawNumericMaxBytes: 100,
        rollupMaxBytes: 3000,
        trimTargetRatio: 0.7,
      },
    });

    await db.createSeries('a', {kind: 'number', raw: true, rollup15s: true, rollup1h: true, rollup1d: true});
    const t0 = Date.UTC(2026, 3, 1, 0, 0, 0, 0);
    for (let i = 0; i < 40; ++i) {
      db.write('a', t0 + i * 15_000, i);
      if (i % 10 === 9) await db.flush();
    }

    // Tail chunk is protected so at least the latest points remain readable.
    const raw = await db.queryNumeric('a', {start: t0, end: t0 + 1_000_000, interval: null});
    assert.ok(raw.points.length > 0);
    assert.equal(raw.points.at(-1)?.value, 39);

    // Water-filling: only 1 chunk exists in 1h and 1d (small), so 15s can keep up to remaining budget (< 3000 total).
    const usage = db.getStorageUsage();
    assert.ok(usage.rollupBytes <= 3000);
    assert.ok(usage.rollupTierBytes['15s'] > usage.rollupTierBytes['1d']);

    // Deleting series subtracts its usage back to zero.
    await db.deleteSeries('a');
    assert.deepEqual(db.getStorageUsage(), {
      rawNumericBytes: 0,
      rawValueBytes: 0,
      rollupBytes: 0,
      rollupTierBytes: {'15s': 0, '5m': 0, '1h': 0, '1d': 0},
    });

    await db.close();
  });
});
