import assert from 'node:assert/strict';
import fs from 'node:fs/promises';
import os from 'node:os';
import path from 'node:path';
import {afterEach, describe, it} from 'node:test';
import {
  Tsdb,
  type EncodedValueRecord,
  type NumericRawStore,
  type RollupTier,
  type RollupTierStore,
  type SeriesMeta,
  type TsdbStore,
  type ValueCodec,
  type ValueRawStore,
} from '../src/index.ts';

describe('ValueCodec and custom TsdbStore', () => {
  const tempDirs: string[] = [];

  async function makeTempDir(): Promise<string> {
    const dir = await fs.mkdtemp(path.join(os.tmpdir(), 'ticlo-tsdb-codec-'));
    tempDirs.push(dir);
    return dir;
  }

  afterEach(async () => {
    while (tempDirs.length > 0) {
      const dir = tempDirs.pop()!;
      await fs.rm(dir, {recursive: true, force: true});
    }
  });

  it('stores strings as raw UTF-8 bypassing ValueCodec and encodes non-strings via external JsonEsc-style codec', async () => {
    const dir = await makeTempDir();
    let stringifyCalls = 0;
    let parseCalls = 0;

    // Simulate a JsonEsc-style codec that tags BigInt and Date values with \b prefixes.
    const codec: ValueCodec = {
      stringify(value: unknown): string {
        stringifyCalls++;
        return JSON.stringify(value, function (_key, v) {
          const raw = _key ? (this as Record<string, unknown>)[_key] : value;
          if (typeof raw === 'bigint') return `\bBig:${raw.toString()}`;
          if (raw instanceof Date) return `\bDate:${raw.toISOString()}`;
          return v;
        });
      },
      parse(text: string): unknown {
        parseCalls++;
        return JSON.parse(text, (_key, v) => {
          if (typeof v === 'string') {
            if (v.startsWith('\bBig:')) return BigInt(v.slice(5));
            if (v.startsWith('\bDate:')) return new Date(v.slice(6));
          }
          return v;
        });
      },
    };

    const t0 = Date.UTC(2026, 4, 1, 0, 0, 0, 0);
    const db1 = await Tsdb.open({dir, timezone: 'UTC', flushIntervalMs: 0, valueCodec: codec});
    await db1.createSeries('mixed', {kind: 'value'});

    // Strings (including one starting with \b that would confuse an unflagged JsonEsc decoder!)
    db1.write('mixed', t0 + 100, '\bBig:not-a-bigint');
    db1.write('mixed', t0 + 200, 'line1\n"quoted"\t🚀');
    await db1.flush();
    assert.equal(stringifyCalls, 0);

    // Non-string values (objects with custom types, null, undefined)
    db1.write('mixed', t0 + 300, {id: 42n, at: new Date(t0)});
    db1.write('mixed', t0 + 400, null);
    db1.write('mixed', t0 + 500, undefined);
    await db1.close();
    assert.equal(stringifyCalls, 2); // object + null (undefined uses flag, no payload)

    const db2 = await Tsdb.open({dir, timezone: 'UTC', flushIntervalMs: 0, valueCodec: codec});
    try {
      const strOnly = await db2.queryValues('mixed', {start: t0, end: t0 + 250});
      assert.equal(parseCalls, 0);
      assert.deepEqual(strOnly.points, [
        {ts: t0 + 100, value: '\bBig:not-a-bigint'},
        {ts: t0 + 200, value: 'line1\n"quoted"\t🚀'},
      ]);

      const all = await db2.queryValues('mixed', {start: t0, end: t0 + 600});
      assert.equal(parseCalls, 2); // object + null only
      assert.equal(all.points.length, 5);
      assert.deepEqual(all.points[0], {ts: t0 + 100, value: '\bBig:not-a-bigint'});
      assert.deepEqual(all.points[1], {ts: t0 + 200, value: 'line1\n"quoted"\t🚀'});
      assert.deepEqual(all.points[2], {ts: t0 + 300, value: {id: 42n, at: new Date(t0)}});
      assert.deepEqual(all.points[3], {ts: t0 + 400, value: null});
      assert.deepEqual(all.points[4], {ts: t0 + 500, value: undefined});
    } finally {
      await db2.close();
    }
  });

  it('supports an external row-based TsdbStore (SQL-agnostic abstraction)', async () => {
    class MockRowStore implements TsdbStore {
      catalog: unknown = null;
      rollupRows = new Map<string, Map<number, Float64Array>>();
      rawRows = new Map<string, Array<{ts: number; val: number}>>();
      valueRows = new Map<string, EncodedValueRecord[]>();

      async open(): Promise<void> {}
      async readCatalog<T>(): Promise<T | null> {
        return this.catalog as T | null;
      }
      async writeCatalog(catalog: unknown): Promise<void> {
        this.catalog = structuredClone(catalog);
      }
      async openNumericRaw(meta: SeriesMeta): Promise<NumericRawStore> {
        let rows = this.rawRows.get(meta.id);
        if (!rows) {
          rows = [];
          this.rawRows.set(meta.id, rows);
        }
        return {
          get recordCount() {
            return rows.length;
          },
          async open() {},
          async appendBatch(interleaved, count) {
            for (let i = 0; i < count; ++i) {
              rows.push({ts: interleaved[i * 2], val: interleaved[i * 2 + 1]});
            }
          },
          async readRange(startMs, endMs, limit, stripNaN = true) {
            const matched: Array<{ts: number; val: number}> = [];
            for (const r of rows) {
              if (r.ts >= startMs && r.ts <= endMs && (!stripNaN || !Number.isNaN(r.val))) {
                matched.push(r);
              }
            }
            let truncated = false;
            if (limit !== undefined && limit >= 0 && matched.length > limit) {
              matched.length = limit;
              truncated = true;
            }
            const timestamps = new Float64Array(matched.length);
            const values = new Float64Array(matched.length);
            for (let i = 0; i < matched.length; ++i) {
              timestamps[i] = matched[i].ts;
              values[i] = matched[i].val;
            }
            return {timestamps, values, length: matched.length, truncated};
          },
          async readLastBefore(tsMs, inclusive = false) {
            for (let i = rows.length - 1; i >= 0; --i) {
              const r = rows[i];
              if (inclusive ? r.ts <= tsMs : r.ts < tsMs) {
                return {ts: r.ts, value: r.val};
              }
            }
            return null;
          },
          async compact() {},
          async close() {},
        };
      }
      async openRollupTier(meta: SeriesMeta, tier: RollupTier): Promise<RollupTierStore> {
        const key = `${meta.id}:${tier}`;
        let table = this.rollupRows.get(key);
        if (!table) {
          table = new Map<number, Float64Array>();
          this.rollupRows.set(key, table);
        }
        const getBounds = () => {
          let min = Number.POSITIVE_INFINITY;
          let max = Number.NEGATIVE_INFINITY;
          for (const slotId of table.keys()) {
            if (slotId < min) min = slotId;
            if (slotId > max) max = slotId;
          }
          return {min, max};
        };
        return {
          get hasData() {
            return table.size > 0;
          },
          get baseSlotId() {
            return table.size === 0 ? 0 : getBounds().min;
          },
          get slotCount() {
            if (table.size === 0) return 0;
            const b = getBounds();
            return b.max - b.min + 1;
          },
          get endSlotId() {
            return table.size === 0 ? 0 : getBounds().max + 1;
          },
          async open() {},
          async readLastSlot() {
            if (table.size === 0) return null;
            const lastId = getBounds().max;
            return {slotId: lastId, data: table.get(lastId)!.slice()};
          },
          async writeSlots(startSlotId, data, numSlots) {
            for (let i = 0; i < numSlots; ++i) {
              table.set(startSlotId + i, data.slice(i * 7, (i + 1) * 7));
            }
          },
          async readSlotRange(fromSlotId, toSlotIdInclusive) {
            if (table.size === 0) return {firstSlotId: 0, data: new Float64Array(0), count: 0};
            const b = getBounds();
            const start = Math.max(fromSlotId, b.min);
            const end = Math.min(toSlotIdInclusive, b.max);
            const count = end - start + 1;
            if (count <= 0) return {firstSlotId: 0, data: new Float64Array(0), count: 0};
            const out = new Float64Array(count * 7);
            out.fill(Number.NaN);
            for (let i = 0; i < count; ++i) {
              const row = table.get(start + i);
              if (row) out.set(row, i * 7);
              else out[i * 7] = 0;
            }
            return {firstSlotId: start, data: out, count};
          },
          async compact() {},
          async close() {},
        };
      }
      async openValueRaw(meta: SeriesMeta): Promise<ValueRawStore> {
        let rows = this.valueRows.get(meta.id);
        if (!rows) {
          rows = [];
          this.valueRows.set(meta.id, rows);
        }
        return {
          get recordCount() {
            return rows.length;
          },
          async open() {},
          async appendBatch(entries) {
            rows.push(...entries);
          },
          async readRange(startMs, endMs, limit, order = 'asc') {
            let matched = rows.filter((r) => r.ts >= startMs && r.ts <= endMs);
            if (order === 'desc') matched = matched.slice().reverse();
            let truncated = false;
            if (limit !== undefined && limit >= 0 && matched.length > limit) {
              matched = matched.slice(0, limit);
              truncated = true;
            }
            return {records: matched, truncated};
          },
          async close() {},
        };
      }
      async deleteSeriesData(meta: SeriesMeta): Promise<void> {
        this.rawRows.delete(meta.id);
        this.valueRows.delete(meta.id);
        for (const tier of ['15s', '5m', '1h', '1d'] as const) {
          this.rollupRows.delete(`${meta.id}:${tier}`);
        }
      }
    }

    const store = new MockRowStore();
    const t0 = Date.UTC(2026, 0, 1, 0, 0, 0, 0);
    const db1 = await Tsdb.open({store, timezone: 'UTC', flushIntervalMs: 0});
    await db1.createSeries('energy', {kind: 'number', raw: true, rollup1h: true, rollup1d: true});
    await db1.createSeries('audit', {kind: 'value'});

    db1.write('energy', t0 + 1_000, 100);
    db1.write('energy', t0 + 3_600_000 + 1_000, 130);
    db1.write('audit', t0 + 1_000, 'login');
    db1.write('audit', t0 + 2_000, {actor: 'admin'});
    await db1.close();

    const db2 = await Tsdb.open({store, timezone: 'UTC', flushIntervalMs: 0});
    try {
      const delta = await db2.queryNumeric('energy', {
        start: t0,
        end: t0 + 2 * 3_600_000 - 1,
        interval: '1h',
        rollup: 'delta',
      });
      assert.deepEqual(
        delta.points.map((p) => p.value),
        [0, 30]
      );

      const vals = await db2.queryValues('audit', {start: t0, end: t0 + 5_000});
      assert.deepEqual(vals.points, [
        {ts: t0 + 1_000, value: 'login'},
        {ts: t0 + 2_000, value: {actor: 'admin'}},
      ]);
    } finally {
      await db2.close();
    }
  });
});
