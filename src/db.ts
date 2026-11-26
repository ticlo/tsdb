import {NodeFileBackend} from './backend.ts';
import {computeTierTargets, type EvictionCandidate, planChunkEviction, resolveChunkSizes} from './retention.ts';
import {normalizeSeriesConfig, NumericSeries, ValueSeries} from './series.ts';
import {FileTsdbStore, type TsdbStore} from './store.ts';
import {ServerCalendar, toEpochMs} from './time.ts';
import type {
  NumericColumnResult,
  NumericQueryOptions,
  NumericQueryResult,
  RollupTier,
  SeriesConfig,
  SeriesMeta,
  StorageUsageStats,
  TimestampInput,
  TsdbOptions,
  ValueCodec,
  ValueQueryOptions,
  ValueQueryResult,
} from './types.ts';

interface CatalogFile {
  version: 1;
  timezone: string;
  weekStartsOn: 0 | 1;
  nextSeq: number;
  series: Record<string, SeriesMeta>;
}

interface AccountedNumericBytes {
  'raw': number;
  '15s': number;
  '5m': number;
  '1h': number;
  '1d': number;
}

const ROLLUP_TIERS: readonly RollupTier[] = ['15s', '5m', '1h', '1d'];

const defaultCodec: ValueCodec = {
  stringify: JSON.stringify,
  parse: JSON.parse,
};

function makeDirKey(seq: number, id: string): string {
  const safe = id.replace(/[^a-zA-Z0-9_-]/g, '_').slice(0, 32) || 's';
  return `${seq}_${safe}`;
}

export class Tsdb {
  readonly calendar: ServerCalendar;
  private readonly store: TsdbStore;
  private readonly valueCodec: ValueCodec;
  private readonly options: TsdbOptions;
  private readonly numericSeries = new Map<string, NumericSeries>();
  private readonly valueSeries = new Map<string, ValueSeries>();
  private readonly accountedNumeric = new Map<string, AccountedNumericBytes>();
  private readonly accountedValue = new Map<string, number>();
  private readonly catalog: CatalogFile;
  private readonly trimTargetRatio: number;

  private rawNumericBytes = 0;
  private rawValueBytes = 0;
  private readonly rollupTierBytes: Record<RollupTier, number> = {
    '15s': 0,
    '5m': 0,
    '1h': 0,
    '1d': 0,
  };
  private nextRawNumericThreshold: number;
  private nextRawValueThreshold: number;
  private nextRollupThreshold: number;
  private lastLimitCheckAtMs = 0;
  private enforceChain: Promise<StorageUsageStats> = Promise.resolve({
    rawNumericBytes: 0,
    rawValueBytes: 0,
    rollupBytes: 0,
    rollupTierBytes: {'15s': 0, '5m': 0, '1h': 0, '1d': 0},
  });

  private flushTimer: ReturnType<typeof setInterval> | null = null;
  private closed = false;

  private constructor(store: TsdbStore, options: TsdbOptions, catalog: CatalogFile, trimTargetRatio: number) {
    this.store = store;
    this.valueCodec = options.valueCodec ?? defaultCodec;
    this.options = options;
    this.catalog = catalog;
    this.calendar = new ServerCalendar(catalog.timezone, catalog.weekStartsOn);
    this.trimTargetRatio = trimTargetRatio;
    this.nextRawNumericThreshold = options.storageLimits?.rawNumericMaxBytes ?? Number.POSITIVE_INFINITY;
    this.nextRawValueThreshold = options.storageLimits?.rawValueMaxBytes ?? Number.POSITIVE_INFINITY;
    this.nextRollupThreshold = options.storageLimits?.rollupMaxBytes ?? Number.POSITIVE_INFINITY;
  }

  static async open(options: TsdbOptions): Promise<Tsdb> {
    const trimTargetRatio = options.storageLimits?.trimTargetRatio ?? 0.7;
    if (!(trimTargetRatio > 0 && trimTargetRatio < 1)) {
      throw new Error(`Invalid storageLimits.trimTargetRatio: ${trimTargetRatio} (must be between 0 and 1 exclusive)`);
    }

    const resolvedChunkSize = resolveChunkSizes(options.chunkSize, options.storageLimits);
    const store =
      options.store ??
      (options.backend
        ? new FileTsdbStore(options.backend, resolvedChunkSize)
        : options.dir
          ? new FileTsdbStore(new NodeFileBackend(options.dir), resolvedChunkSize)
          : null);
    if (!store) {
      throw new Error('Tsdb.open requires `dir`, `backend`, or `store`');
    }
    await store.open();

    let catalog = await store.readCatalog<CatalogFile>();
    if (!catalog) {
      const cal = new ServerCalendar(options.timezone, options.weekStartsOn ?? 1);
      catalog = {
        version: 1,
        timezone: cal.timezone,
        weekStartsOn: cal.weekStartsOn,
        nextSeq: 1,
        series: {},
      };
      await store.writeCatalog(catalog);
    }

    const db = new Tsdb(store, options, catalog, trimTargetRatio);
    for (const meta of Object.values(catalog.series)) {
      await db.loadSeriesInstance(meta);
    }

    const intervalMs = options.flushIntervalMs ?? 1000;
    if (intervalMs > 0) {
      db.flushTimer = setInterval(() => {
        void db.flush();
      }, intervalMs);
      db.flushTimer.unref?.();
    }
    return db;
  }

  private async loadSeriesInstance(meta: SeriesMeta): Promise<NumericSeries | ValueSeries> {
    if (meta.config.kind === 'value') {
      const s = new ValueSeries(meta, this.store, this.calendar, this.valueCodec);
      await s.open();
      this.valueSeries.set(meta.id, s);
      this.syncValueSeriesBytes(s);
      return s;
    }
    const s = new NumericSeries(meta, this.store, this.calendar);
    await s.open();
    this.numericSeries.set(meta.id, s);
    this.syncNumericSeriesBytes(s);
    return s;
  }

  private syncNumericSeriesBytes(num: NumericSeries): void {
    let prev = this.accountedNumeric.get(num.meta.id);
    if (!prev) {
      prev = {'raw': 0, '15s': 0, '5m': 0, '1h': 0, '1d': 0};
      this.accountedNumeric.set(num.meta.id, prev);
    }
    const curRaw = num.getRawByteSize();
    if (curRaw !== prev.raw) {
      this.rawNumericBytes += curRaw - prev.raw;
      prev.raw = curRaw;
    }
    for (let i = 0; i < ROLLUP_TIERS.length; ++i) {
      const tier = ROLLUP_TIERS[i];
      const curTier = num.getRollupByteSize(tier);
      if (curTier !== prev[tier]) {
        this.rollupTierBytes[tier] += curTier - prev[tier];
        prev[tier] = curTier;
      }
    }
  }

  private syncValueSeriesBytes(val: ValueSeries): void {
    const prev = this.accountedValue.get(val.meta.id) ?? 0;
    const cur = val.getByteSize();
    if (cur !== prev) {
      this.rawValueBytes += cur - prev;
      this.accountedValue.set(val.meta.id, cur);
    }
  }

  private getTotalRollupBytes(): number {
    return (
      this.rollupTierBytes['15s'] + this.rollupTierBytes['5m'] + this.rollupTierBytes['1h'] + this.rollupTierBytes['1d']
    );
  }

  getStorageUsage(): StorageUsageStats {
    const rollupTierBytes: Record<RollupTier, number> = {
      '15s': this.rollupTierBytes['15s'],
      '5m': this.rollupTierBytes['5m'],
      '1h': this.rollupTierBytes['1h'],
      '1d': this.rollupTierBytes['1d'],
    };
    return {
      rawNumericBytes: this.rawNumericBytes,
      rawValueBytes: this.rawValueBytes,
      rollupBytes: rollupTierBytes['15s'] + rollupTierBytes['5m'] + rollupTierBytes['1h'] + rollupTierBytes['1d'],
      rollupTierBytes,
    };
  }

  async createSeries(id: string, config: SeriesConfig): Promise<SeriesMeta> {
    if (this.closed) throw new Error('Tsdb is closed');
    const existing = this.catalog.series[id];
    if (existing) {
      if (existing.config.kind !== config.kind) {
        throw new Error(`Series "${id}" already exists with kind "${existing.config.kind}"`);
      }
      return existing;
    }
    const normalized = normalizeSeriesConfig(config, this.options.defaultSeriesConfig);
    const meta: SeriesMeta = {
      id,
      dirKey: makeDirKey(this.catalog.nextSeq++, id),
      config: normalized,
    };
    this.catalog.series[id] = meta;
    await this.loadSeriesInstance(meta);
    await this.store.writeCatalog(this.catalog);
    return meta;
  }

  ensureSeries(id: string, config: SeriesConfig): Promise<SeriesMeta> {
    const existing = this.catalog.series[id];
    if (existing) {
      if (existing.config.kind !== config.kind) {
        return Promise.reject(new Error(`Series "${id}" already exists with kind "${existing.config.kind}"`));
      }
      return Promise.resolve(existing);
    }
    return this.createSeries(id, config);
  }

  hasSeries(id: string): boolean {
    return Object.hasOwn(this.catalog.series, id);
  }

  getSeriesMeta(id: string): SeriesMeta | undefined {
    return this.catalog.series[id];
  }

  listSeries(): SeriesMeta[] {
    return Object.values(this.catalog.series);
  }

  async deleteSeries(id: string): Promise<void> {
    const meta = this.catalog.series[id];
    if (!meta) return;
    const num = this.numericSeries.get(id);
    if (num) {
      await num.close();
      const prev = this.accountedNumeric.get(id);
      if (prev) {
        this.rawNumericBytes -= prev.raw;
        for (let i = 0; i < ROLLUP_TIERS.length; ++i) {
          const tier = ROLLUP_TIERS[i];
          this.rollupTierBytes[tier] -= prev[tier];
        }
        this.accountedNumeric.delete(id);
      }
      this.numericSeries.delete(id);
    }
    const val = this.valueSeries.get(id);
    if (val) {
      await val.close();
      const prev = this.accountedValue.get(id) ?? 0;
      this.rawValueBytes -= prev;
      this.accountedValue.delete(id);
      this.valueSeries.delete(id);
    }
    delete this.catalog.series[id];
    await this.store.writeCatalog(this.catalog);
    await this.store.deleteSeriesData(meta);
  }

  write(id: string, ts: TimestampInput, value: unknown): void {
    const tsMs = toEpochMs(ts);
    const num = this.numericSeries.get(id);
    if (num) {
      if (typeof value !== 'number' && typeof value !== 'boolean') {
        throw new Error(`Numeric series "${id}" requires number or boolean value`);
      }
      num.write(tsMs, value);
      return;
    }
    const val = this.valueSeries.get(id);
    if (val) {
      val.write(tsMs, value);
      return;
    }
    throw new Error(`Unknown series: ${id}`);
  }

  writeNumeric(id: string, ts: TimestampInput, value: number | boolean): void {
    const num = this.numericSeries.get(id);
    if (!num) {
      throw new Error(`Unknown numeric series: ${id}`);
    }
    num.write(toEpochMs(ts), value);
  }

  writeBatch(id: string, entries: ReadonlyArray<{ts: TimestampInput; value: unknown}>): void {
    const num = this.numericSeries.get(id);
    if (num) {
      for (let i = 0; i < entries.length; ++i) {
        const {ts, value} = entries[i];
        num.write(toEpochMs(ts), value as number | boolean);
      }
      return;
    }
    const val = this.valueSeries.get(id);
    if (val) {
      for (let i = 0; i < entries.length; ++i) {
        const {ts, value} = entries[i];
        val.write(toEpochMs(ts), value);
      }
      return;
    }
    throw new Error(`Unknown series: ${id}`);
  }

  markInterruption(id: string, ts?: TimestampInput): void {
    const num = this.numericSeries.get(id);
    if (!num) {
      throw new Error(`Unknown numeric series: ${id}`);
    }
    num.markInterruption(ts !== undefined ? toEpochMs(ts) : undefined);
  }

  queryNumericColumns(id: string, options: NumericQueryOptions): Promise<NumericColumnResult> {
    const num = this.numericSeries.get(id);
    if (!num) {
      return Promise.reject(new Error(`Unknown numeric series: ${id}`));
    }
    return num.queryColumns(options);
  }

  queryNumeric(id: string, options: NumericQueryOptions): Promise<NumericQueryResult> {
    const num = this.numericSeries.get(id);
    if (!num) {
      return Promise.reject(new Error(`Unknown numeric series: ${id}`));
    }
    return num.query(options);
  }

  queryValues(id: string, options: ValueQueryOptions): Promise<ValueQueryResult> {
    const val = this.valueSeries.get(id);
    if (!val) {
      return Promise.reject(new Error(`Unknown value series: ${id}`));
    }
    return val.query(options);
  }

  subscribe(id: string, listener: (ts: number, value: unknown) => void): () => void {
    const num = this.numericSeries.get(id);
    if (num) return num.subscribe(listener);
    const val = this.valueSeries.get(id);
    if (val) return val.subscribe(listener);
    throw new Error(`Unknown series: ${id}`);
  }

  private async flushDirtySeries(): Promise<void> {
    const tasks: Promise<void>[] = [];
    for (const num of this.numericSeries.values()) {
      if (num.hasDirtyData) {
        tasks.push(
          num.flush().then(() => {
            this.syncNumericSeriesBytes(num);
          })
        );
      }
    }
    for (const val of this.valueSeries.values()) {
      if (val.hasDirtyData) {
        tasks.push(
          val.flush().then(() => {
            this.syncValueSeriesBytes(val);
          })
        );
      }
    }
    if (tasks.length > 0) {
      await Promise.all(tasks);
    }
  }

  private needsLimitCheck(): boolean {
    const limits = this.options.storageLimits;
    if (!limits) return false;
    return (
      (limits.rawNumericMaxBytes !== undefined && this.rawNumericBytes > this.nextRawNumericThreshold) ||
      (limits.rawValueMaxBytes !== undefined && this.rawValueBytes > this.nextRawValueThreshold) ||
      (limits.rollupMaxBytes !== undefined && this.getTotalRollupBytes() > this.nextRollupThreshold)
    );
  }

  private async maybeEnforceStorageLimits(): Promise<void> {
    if (!this.needsLimitCheck()) return;
    const checkInterval = this.options.storageLimits?.checkIntervalMs ?? 0;
    if (checkInterval > 0 && Date.now() - this.lastLimitCheckAtMs < checkInterval) {
      return;
    }
    await this.scheduleEnforce(false);
  }

  private scheduleEnforce(force: boolean): Promise<StorageUsageStats> {
    this.enforceChain = this.enforceChain.then(() => this.runEnforceStorageLimits(force));
    return this.enforceChain;
  }

  private async runEnforceStorageLimits(force: boolean): Promise<StorageUsageStats> {
    const limits = this.options.storageLimits;
    if (!limits) return this.getStorageUsage();
    this.lastLimitCheckAtMs = Date.now();

    if (
      limits.rawNumericMaxBytes !== undefined &&
      this.rawNumericBytes > (force ? limits.rawNumericMaxBytes : this.nextRawNumericThreshold)
    ) {
      const target = Math.floor(limits.rawNumericMaxBytes * this.trimTargetRatio);
      const candidates: EvictionCandidate<NumericSeries>[] = [];
      for (const num of this.numericSeries.values()) {
        const chunks = num.listRawChunks();
        for (let i = 0; i < chunks.length; ++i) {
          const c = chunks[i];
          candidates.push({
            owner: num,
            id: c.id,
            minKey: c.minKey,
            maxKey: c.maxKey,
            byteSize: c.byteSize,
            isLastChunkOfOwner: i === chunks.length - 1,
          });
        }
      }
      const drops = planChunkEviction(candidates, this.rawNumericBytes, target);
      if (drops.size > 0) {
        const tasks: Promise<void>[] = [];
        for (const [num, ids] of drops) {
          tasks.push(
            num.dropRawChunks(ids).then(() => {
              this.syncNumericSeriesBytes(num);
            })
          );
        }
        await Promise.all(tasks);
      }
      this.nextRawNumericThreshold =
        this.rawNumericBytes > limits.rawNumericMaxBytes
          ? this.rawNumericBytes + Math.max(4096, Math.floor(limits.rawNumericMaxBytes * 0.1))
          : limits.rawNumericMaxBytes;
    }

    if (
      limits.rawValueMaxBytes !== undefined &&
      this.rawValueBytes > (force ? limits.rawValueMaxBytes : this.nextRawValueThreshold)
    ) {
      const target = Math.floor(limits.rawValueMaxBytes * this.trimTargetRatio);
      const candidates: EvictionCandidate<ValueSeries>[] = [];
      for (const val of this.valueSeries.values()) {
        const chunks = val.listChunks();
        for (let i = 0; i < chunks.length; ++i) {
          const c = chunks[i];
          candidates.push({
            owner: val,
            id: c.id,
            minKey: c.minKey,
            maxKey: c.maxKey,
            byteSize: c.byteSize,
            isLastChunkOfOwner: i === chunks.length - 1,
          });
        }
      }
      const drops = planChunkEviction(candidates, this.rawValueBytes, target);
      if (drops.size > 0) {
        const tasks: Promise<void>[] = [];
        for (const [val, ids] of drops) {
          tasks.push(
            val.dropChunks(ids).then(() => {
              this.syncValueSeriesBytes(val);
            })
          );
        }
        await Promise.all(tasks);
      }
      this.nextRawValueThreshold =
        this.rawValueBytes > limits.rawValueMaxBytes
          ? this.rawValueBytes + Math.max(4096, Math.floor(limits.rawValueMaxBytes * 0.1))
          : limits.rawValueMaxBytes;
    }

    if (
      limits.rollupMaxBytes !== undefined &&
      this.getTotalRollupBytes() > (force ? limits.rollupMaxBytes : this.nextRollupThreshold)
    ) {
      const targetTotal = Math.floor(limits.rollupMaxBytes * this.trimTargetRatio);
      const tierTargets = computeTierTargets(this.rollupTierBytes, targetTotal);
      for (let ti = 0; ti < ROLLUP_TIERS.length; ++ti) {
        const tier = ROLLUP_TIERS[ti];
        const curTierBytes = this.rollupTierBytes[tier];
        if (curTierBytes <= tierTargets[tier]) continue;

        const candidates: EvictionCandidate<NumericSeries>[] = [];
        for (const num of this.numericSeries.values()) {
          const chunks = num.listRollupChunks(tier);
          for (let i = 0; i < chunks.length; ++i) {
            const c = chunks[i];
            candidates.push({
              owner: num,
              id: c.id,
              minKey: c.minKey,
              maxKey: c.maxKey,
              byteSize: c.byteSize,
              isLastChunkOfOwner: i === chunks.length - 1,
            });
          }
        }
        const drops = planChunkEviction(candidates, curTierBytes, tierTargets[tier]);
        if (drops.size > 0) {
          const tasks: Promise<void>[] = [];
          for (const [num, ids] of drops) {
            tasks.push(
              num.dropRollupChunks(tier, ids).then(() => {
                this.syncNumericSeriesBytes(num);
              })
            );
          }
          await Promise.all(tasks);
        }
      }
      const afterTotal = this.getTotalRollupBytes();
      this.nextRollupThreshold =
        afterTotal > limits.rollupMaxBytes
          ? afterTotal + Math.max(4096, Math.floor(limits.rollupMaxBytes * 0.1))
          : limits.rollupMaxBytes;
    }

    return this.getStorageUsage();
  }

  async enforceStorageLimits(force = true): Promise<StorageUsageStats> {
    await this.flushDirtySeries();
    return this.scheduleEnforce(force);
  }

  async flush(): Promise<void> {
    await this.flushDirtySeries();
    await this.maybeEnforceStorageLimits();
  }

  async close(): Promise<void> {
    if (this.closed) return;
    if (this.flushTimer) {
      clearInterval(this.flushTimer);
      this.flushTimer = null;
    }
    if (this.options.storageLimits) {
      await this.flush();
      await this.enforceChain;
    }
    const closes: Promise<void>[] = [];
    for (const num of this.numericSeries.values()) closes.push(num.close());
    for (const val of this.valueSeries.values()) closes.push(val.close());
    await Promise.all(closes);
    await this.store.close?.();
    this.closed = true;
  }
}
