import fs from 'node:fs/promises';
import os from 'node:os';
import path from 'node:path';
import {performance} from 'node:perf_hooks';
import {MemoryBackend, Tsdb} from '../src/index.ts';

async function main() {
  const tempDir = await fs.mkdtemp(path.join(os.tmpdir(), 'ticlo-tsdb-bench-'));
  try {
    // 1. Write throughput & flush benchmark (200,000 samples across all 5 tiers: raw + 15s + 5m + 1h + 1d)
    const db = await Tsdb.open({dir: tempDir, timezone: 'UTC', flushIntervalMs: 0});
    await db.createSeries('bench.all', {
      kind: 'number',
      raw: true,
      rollup15s: true,
      rollup5m: true,
      rollup1h: true,
      rollup1d: true,
    });

    const t0 = Date.UTC(2026, 0, 1, 0, 0, 0, 0);
    const writeCount = 200_000;
    const stepMs = 500; // 100,000 seconds (~27.7 hours)

    const wStart = performance.now();
    for (let i = 0; i < writeCount; ++i) {
      db.writeNumeric('bench.all', t0 + i * stepMs, (i % 100) + 0.5);
    }
    const wMs = performance.now() - wStart;

    const fStart = performance.now();
    await db.flush();
    const fMs = performance.now() - fStart;

    // 2. Raw query: 100,000 points
    const rawStart = performance.now();
    const rawRes = await db.queryNumericColumns('bench.all', {
      start: t0,
      end: t0 + 100_000 * stepMs - 1,
      interval: null,
    });
    const rawMs = performance.now() - rawStart;

    // 3. 1-year 1h dense query (8,760 buckets)
    await db.createSeries('bench.year', {
      kind: 'number',
      raw: false,
      rollup15s: false,
      rollup5m: false,
      rollup1h: true,
      rollup1d: true,
    });
    const yearHours = 8_760;
    for (let h = 0; h < yearHours; ++h) {
      db.writeNumeric('bench.year', t0 + h * 3_600_000 + 1_000, h % 500);
    }
    await db.flush();

    // Warm one read, then average 20 iterations.
    await db.queryNumericColumns('bench.year', {
      start: t0,
      end: t0 + yearHours * 3_600_000 - 1,
      interval: '1h',
      rollup: 'avg',
    });

    const y1hStart = performance.now();
    let y1hLen = 0;
    for (let k = 0; k < 20; ++k) {
      const r = await db.queryNumericColumns('bench.year', {
        start: t0,
        end: t0 + yearHours * 3_600_000 - 1,
        interval: '1h',
        rollup: k % 2 === 0 ? 'delta' : 'final',
      });
      y1hLen = r.length;
    }
    const y1hMs = (performance.now() - y1hStart) / 20;

    // 4. Hybrid query (1h disk + 15s memory cache)
    const hStart = performance.now();
    const hybridRes = await db.queryNumericColumns('bench.year', {
      start: t0,
      end: t0 + yearHours * 3_600_000 - 1,
      interval: '15s',
      rollup: 'avg',
    });
    const hMs = performance.now() - hStart;

    // 5. Pure MemoryBackend write benchmark
    const memDb = await Tsdb.open({backend: new MemoryBackend(), timezone: 'UTC', flushIntervalMs: 0});
    await memDb.createSeries('mem', {kind: 'number', raw: true, rollup1h: true, rollup1d: true});
    const mwStart = performance.now();
    for (let i = 0; i < writeCount; ++i) {
      memDb.writeNumeric('mem', t0 + i * 1_000, i * 0.1);
    }
    const mwMs = performance.now() - mwStart;

    console.log(
      JSON.stringify(
        {
          write200kAllTiersMs: Number(wMs.toFixed(2)),
          writesPerSec: Math.round((writeCount / wMs) * 1000),
          flush200kMs: Number(fMs.toFixed(2)),
          query100kRawMs: Number(rawMs.toFixed(2)),
          query100kRawLen: rawRes.length,
          query1Year1hAvgMs: Number(y1hMs.toFixed(3)),
          query1Year1hBuckets: y1hLen,
          queryHybrid15sMs: Number(hMs.toFixed(2)),
          queryHybridLen: hybridRes.length,
          memory200kWriteMs: Number(mwMs.toFixed(2)),
        },
        null,
        2
      )
    );

    await memDb.close();
    await db.close();
  } finally {
    await fs.rm(tempDir, {recursive: true, force: true});
  }
}

await main();
