import {MemoryRingCache} from './memoryCache.ts';
import {
  ROLLUP_SLOT_BYTES,
  ROLLUP_SLOT_FLOATS,
  SLOT_COUNT,
  SLOT_FINAL,
  SLOT_FIRST,
  SLOT_INITIAL,
  SLOT_MAX,
  SLOT_MIN,
  SLOT_SUM,
} from './rollupFile.ts';
import type {NumericRawStore, RollupTierStore, TsdbStore, ValueRawStore} from './store.ts';
import {
  canTierServeInterval,
  parseInterval,
  selectAutoInterval,
  ServerCalendar,
  TIER_STEP_MS,
  toEpochMs,
  type ParsedInterval,
} from './time.ts';
import type {
  EncodedValueRecord,
  IntervalString,
  NormalizedMemoryCacheConfig,
  NormalizedRawConfig,
  NormalizedSeriesConfig,
  NormalizedTierConfig,
  NumericColumnResult,
  NumericQueryOptions,
  NumericQueryResult,
  RollupTier,
  RollupType,
  SeriesConfig,
  SeriesMeta,
  StorageChunkInfo,
  TierOption,
  ValueCodec,
  ValuePoint,
  ValueQueryOptions,
  ValueQueryResult,
} from './types.ts';

const ROLLUP_TIERS_FINEST_TO_COARSEST: readonly RollupTier[] = ['15s', '5m', '1h', '1d'];
const ROLLUP_TIERS_COARSEST_TO_FINEST: readonly RollupTier[] = ['1d', '1h', '5m', '15s'];
const MAX_SYNTHETIC_GAP_SLOTS = 65_536;

function normalizeTier(option: TierOption | undefined, defaultEnabled: boolean): NormalizedTierConfig {
  if (option === undefined) return {enabled: defaultEnabled};
  if (typeof option === 'boolean') return {enabled: option};
  return {enabled: Boolean(option.enabled), retentionMs: option.retentionMs};
}

function normalizeRaw(option: SeriesConfig['raw'], defaultEnabled: boolean): NormalizedRawConfig {
  if (option === undefined) return {enabled: defaultEnabled};
  if (typeof option === 'boolean') return {enabled: option};
  return {enabled: Boolean(option.enabled), retentionMs: option.retentionMs, maxRecords: option.maxRecords};
}

function normalizeMemoryCache(option: SeriesConfig['memoryCache'], isNumeric: boolean): NormalizedMemoryCacheConfig {
  if (!isNumeric) return {enabled: false, maxEntries: 0};
  if (option === undefined) return {enabled: true, maxEntries: 1024, maxAgeMs: 10 * 60_000};
  if (typeof option === 'boolean') return {enabled: option, maxEntries: 1024, maxAgeMs: 10 * 60_000};
  return {
    enabled: Boolean(option.enabled),
    maxEntries: Math.max(1, option.maxEntries ?? 1024),
    maxAgeMs: option.maxAgeMs ?? 10 * 60_000,
  };
}

export function normalizeSeriesConfig(
  config: SeriesConfig,
  defaults?: Partial<Omit<SeriesConfig, 'kind'>>
): NormalizedSeriesConfig {
  const isNumeric = config.kind !== 'value';
  return {
    kind: config.kind,
    raw: isNumeric
      ? normalizeRaw(config.raw ?? defaults?.raw, true)
      : {
          enabled: true,
          retentionMs: typeof config.raw === 'object' ? config.raw.retentionMs : undefined,
          maxRecords: typeof config.raw === 'object' ? config.raw.maxRecords : undefined,
        },
    rollup15s: isNumeric ? normalizeTier(config.rollup15s ?? defaults?.rollup15s, false) : {enabled: false},
    rollup5m: isNumeric ? normalizeTier(config.rollup5m ?? defaults?.rollup5m, false) : {enabled: false},
    rollup1h: isNumeric ? normalizeTier(config.rollup1h ?? defaults?.rollup1h, true) : {enabled: false},
    rollup1d: isNumeric ? normalizeTier(config.rollup1d ?? defaults?.rollup1d, true) : {enabled: false},
    memoryCache: normalizeMemoryCache(config.memoryCache ?? defaults?.memoryCache, isNumeric),
  };
}

interface TierRuntimeState {
  tier: RollupTier;
  file: RollupTierStore;
  retentionMs?: number;
  // Active open slot accumulated in scalar fields for zero-allocation hot writes.
  openSlotId: number;
  openCount: number;
  openSum: number;
  openMin: number;
  openMax: number;
  openInitial: number;
  openFirst: number;
  openFinal: number;
  // Unflushed closed slots buffered contiguously.
  dirtyStartSlotId: number;
  dirtyCount: number;
  dirtyData: Float64Array;
  // Track last slot committed on disk (used on reopen to allow resuming same slot without bridging downtime).
  diskEndSlotId: number;
  lastWriteWasReopenSlot: boolean;
}

function createTierState(tier: RollupTier, retentionMs?: number): TierRuntimeState {
  return {
    tier,
    file: null as unknown as RollupTierStore,
    retentionMs,
    openSlotId: Number.NaN,
    openCount: 0,
    openSum: Number.NaN,
    openMin: Number.NaN,
    openMax: Number.NaN,
    openInitial: Number.NaN,
    openFirst: Number.NaN,
    openFinal: Number.NaN,
    dirtyStartSlotId: Number.NaN,
    dirtyCount: 0,
    dirtyData: new Float64Array(new ArrayBuffer(64 * ROLLUP_SLOT_BYTES)),
    diskEndSlotId: Number.NaN,
    lastWriteWasReopenSlot: false,
  };
}

function appendDirtySlot(
  state: TierRuntimeState,
  slotId: number,
  count: number,
  sum: number,
  min: number,
  max: number,
  initial: number,
  first: number,
  finalVal: number
): void {
  if (state.dirtyCount === 0) {
    state.dirtyStartSlotId = slotId;
  }
  const neededFloats = (state.dirtyCount + 1) * ROLLUP_SLOT_FLOATS;
  if (neededFloats > state.dirtyData.length) {
    const nextCapFloats = Math.max(neededFloats, state.dirtyData.length * 2);
    const nextBuf = new Float64Array(new ArrayBuffer(nextCapFloats * 8));
    nextBuf.set(state.dirtyData.subarray(0, state.dirtyCount * ROLLUP_SLOT_FLOATS));
    state.dirtyData = nextBuf;
  }
  const base = state.dirtyCount * ROLLUP_SLOT_FLOATS;
  state.dirtyData[base + SLOT_COUNT] = count;
  state.dirtyData[base + SLOT_SUM] = sum;
  state.dirtyData[base + SLOT_MIN] = min;
  state.dirtyData[base + SLOT_MAX] = max;
  state.dirtyData[base + SLOT_INITIAL] = initial;
  state.dirtyData[base + SLOT_FIRST] = first;
  state.dirtyData[base + SLOT_FINAL] = finalVal;
  state.dirtyCount++;
}

function writeOpenSlotToBuffer(state: TierRuntimeState, target: Float64Array, floatOffset: number): void {
  target[floatOffset + SLOT_COUNT] = state.openCount;
  target[floatOffset + SLOT_SUM] = state.openSum;
  target[floatOffset + SLOT_MIN] = state.openMin;
  target[floatOffset + SLOT_MAX] = state.openMax;
  target[floatOffset + SLOT_INITIAL] = state.openInitial;
  target[floatOffset + SLOT_FIRST] = state.openFirst;
  target[floatOffset + SLOT_FINAL] = state.openFinal;
}

function extractRollupValue(
  rollup: RollupType,
  hasActive: boolean,
  count: number,
  sum: number,
  min: number,
  max: number,
  initial: number,
  first: number,
  finalVal: number
): number {
  switch (rollup) {
    case 'count':
      return hasActive ? count : 0;
    case 'sum':
      return count > 0 ? sum : Number.NaN;
    case 'avg':
      return count > 0 ? sum / count : Number.NaN;
    case 'min':
    case 'and':
      return count > 0 ? min : Number.NaN;
    case 'max':
    case 'or':
      return count > 0 ? max : Number.NaN;
    case 'initial':
      return hasActive ? initial : Number.NaN;
    case 'final':
      return hasActive ? finalVal : Number.NaN;
    case 'first':
      return count > 0 ? first : Number.NaN;
    case 'delta':
      return hasActive ? finalVal - initial : Number.NaN;
  }
}

export class NumericSeries {
  readonly meta: SeriesMeta;
  private readonly store: TsdbStore;
  private readonly calendar: ServerCalendar;
  private rawFile: NumericRawStore | null = null;
  private readonly tiers: Partial<Record<RollupTier, TierRuntimeState>> = {};
  private readonly activeTiers: TierRuntimeState[] = [];
  private readonly memoryCache: MemoryRingCache | null;

  private pendingRaw = new Float64Array(new ArrayBuffer(256 * 16));
  private pendingRawCount = 0;

  private continuous = false;
  private lastTs = Number.NaN;
  private lastValue = Number.NaN;
  private flushChain: Promise<void> = Promise.resolve();
  private dirty = false;
  private closed = false;
  private readonly listeners = new Set<(ts: number, value: number | boolean) => void>();

  constructor(meta: SeriesMeta, store: TsdbStore, calendar: ServerCalendar) {
    this.meta = meta;
    this.store = store;
    this.calendar = calendar;
    const cfg = meta.config;

    this.memoryCache = cfg.memoryCache.enabled
      ? new MemoryRingCache(cfg.memoryCache.maxEntries, cfg.memoryCache.maxAgeMs)
      : null;

    const tierConfigs: Array<[RollupTier, NormalizedTierConfig]> = [
      ['15s', cfg.rollup15s],
      ['5m', cfg.rollup5m],
      ['1h', cfg.rollup1h],
      ['1d', cfg.rollup1d],
    ];
    for (const [tier, tcfg] of tierConfigs) {
      if (tcfg.enabled) {
        const state = createTierState(tier, tcfg.retentionMs);
        this.tiers[tier] = state;
        this.activeTiers.push(state);
      }
    }
  }

  get hasDirtyData(): boolean {
    return this.dirty;
  }

  getRawByteSize(): number {
    return this.rawFile?.byteSize ?? 0;
  }

  getRollupByteSize(tier: RollupTier): number {
    return this.tiers[tier]?.file.byteSize ?? 0;
  }

  getActiveRollupTiers(): RollupTier[] {
    return this.activeTiers.map((s) => s.tier);
  }

  listRawChunks(): ReadonlyArray<StorageChunkInfo> {
    return this.rawFile?.listChunks?.() ?? [];
  }

  listRollupChunks(tier: RollupTier): ReadonlyArray<StorageChunkInfo> {
    return this.tiers[tier]?.file.listChunks?.() ?? [];
  }

  dropRawChunks(chunkIds: ReadonlyArray<number>): Promise<void> {
    if (!this.rawFile?.dropChunks || chunkIds.length === 0) return Promise.resolve();
    this.flushChain = this.flushChain.then(() => this.rawFile!.dropChunks!(chunkIds));
    return this.flushChain;
  }

  dropRollupChunks(tier: RollupTier, chunkIds: ReadonlyArray<number>): Promise<void> {
    const state = this.tiers[tier];
    if (!state?.file.dropChunks || chunkIds.length === 0) return Promise.resolve();
    this.flushChain = this.flushChain.then(async () => {
      await state.file.dropChunks!(chunkIds);
      state.diskEndSlotId = state.file.hasData ? state.file.endSlotId : Number.NaN;
      if (!state.file.hasData || (!Number.isNaN(state.openSlotId) && state.openSlotId < state.file.baseSlotId)) {
        state.openSlotId = Number.NaN;
        state.openCount = 0;
        state.openSum = Number.NaN;
        state.openMin = Number.NaN;
        state.openMax = Number.NaN;
        state.openInitial = Number.NaN;
        state.openFirst = Number.NaN;
        state.openFinal = Number.NaN;
        state.lastWriteWasReopenSlot = false;
      }
      let anyHasOpen = false;
      for (let i = 0; i < this.activeTiers.length; ++i) {
        if (!Number.isNaN(this.activeTiers[i].openSlotId)) {
          anyHasOpen = true;
          break;
        }
      }
      if (!anyHasOpen && (!this.rawFile || this.rawFile.recordCount === 0)) {
        this.continuous = false;
      }
    });
    return this.flushChain;
  }

  async open(): Promise<void> {
    if (this.meta.config.raw.enabled) {
      this.rawFile = await this.store.openNumericRaw(this.meta);
    }
    for (let i = 0; i < this.activeTiers.length; ++i) {
      const state = this.activeTiers[i];
      state.file = await this.store.openRollupTier(this.meta, state.tier);
      if (state.file.hasData) {
        state.diskEndSlotId = state.file.endSlotId;
        const last = await state.file.readLastSlot();
        if (last) {
          const d = last.data;
          state.openSlotId = last.slotId;
          state.openCount = d[SLOT_COUNT];
          state.openSum = d[SLOT_SUM];
          state.openMin = d[SLOT_MIN];
          state.openMax = d[SLOT_MAX];
          state.openInitial = d[SLOT_INITIAL];
          state.openFirst = d[SLOT_FIRST];
          state.openFinal = d[SLOT_FINAL];
          state.lastWriteWasReopenSlot = true;
        }
      }
    }
    // Reopened process treats downtime until next write as a data interruption (continuous = false).
    this.continuous = false;
  }

  subscribe(listener: (ts: number, value: number | boolean) => void): () => void {
    this.listeners.add(listener);
    return () => {
      this.listeners.delete(listener);
    };
  }

  write(tsMs: number, input: number | boolean): void {
    if (this.closed) throw new Error(`Series "${this.meta.id}" is closed`);
    const isBool = this.meta.config.kind === 'boolean';
    const val = typeof input === 'boolean' ? (input ? 1 : 0) : input;

    if (typeof val !== 'number' || Number.isNaN(val)) {
      this.markInterruption(tsMs);
      return;
    }

    if (!Number.isNaN(this.lastTs) && tsMs < this.lastTs) {
      throw new Error(`Out-of-order timestamp for series "${this.meta.id}": ${tsMs} < ${this.lastTs}`);
    }

    if (this.memoryCache) {
      this.memoryCache.push(tsMs, val);
    }

    if (this.rawFile) {
      if ((this.pendingRawCount + 1) * 2 > this.pendingRaw.length) {
        const next = new Float64Array(new ArrayBuffer(this.pendingRaw.length * 2 * 8));
        next.set(this.pendingRaw.subarray(0, this.pendingRawCount * 2));
        this.pendingRaw = next;
      }
      const pIdx = this.pendingRawCount * 2;
      this.pendingRaw[pIdx] = tsMs;
      this.pendingRaw[pIdx + 1] = val;
      this.pendingRawCount++;
      this.dirty = true;
    }

    for (let i = 0; i < this.activeTiers.length; ++i) {
      const state = this.activeTiers[i];
      const slotId = this.calendar.tierToSlotId(state.tier, tsMs);

      if (slotId === state.openSlotId) {
        if (state.openCount === 0) {
          if (Number.isNaN(state.openInitial)) {
            state.openInitial = val;
          }
          state.openCount = 1;
          state.openSum = val;
          state.openMin = val;
          state.openMax = val;
          state.openFirst = val;
          state.openFinal = val;
        } else {
          state.openCount++;
          state.openSum += val;
          if (val < state.openMin) state.openMin = val;
          if (val > state.openMax) state.openMax = val;
          state.openFinal = val;
        }
        state.lastWriteWasReopenSlot = false;
        this.dirty = true;
        continue;
      }

      // Crossing into a new slot.
      if (!Number.isNaN(state.openSlotId)) {
        if (slotId < state.openSlotId) {
          throw new Error(`Out-of-order rollup slot for series "${this.meta.id}": ${slotId} < ${state.openSlotId}`);
        }
        if (!state.lastWriteWasReopenSlot) {
          // Close current active openSlot into dirty buffer.
          appendDirtySlot(
            state,
            state.openSlotId,
            state.openCount,
            state.openSum,
            state.openMin,
            state.openMax,
            state.openInitial,
            state.openFirst,
            state.openFinal
          );
          if (this.continuous) {
            const prevFinal = state.openFinal;
            const gapSlots = slotId - state.openSlotId - 1;
            const fillStart =
              gapSlots > MAX_SYNTHETIC_GAP_SLOTS ? slotId - MAX_SYNTHETIC_GAP_SLOTS : state.openSlotId + 1;
            for (let s = fillStart; s < slotId; ++s) {
              appendDirtySlot(state, s, 0, Number.NaN, Number.NaN, Number.NaN, prevFinal, Number.NaN, prevFinal);
            }
          }
        }
        state.lastWriteWasReopenSlot = false;
      }

      // Rule #2: if continuous, initial carries from previous final; if interrupted/fresh, initial = current val.
      const initial = this.continuous ? this.lastValue : val;
      state.openSlotId = slotId;
      state.openCount = 1;
      state.openSum = val;
      state.openMin = val;
      state.openMax = val;
      state.openInitial = initial;
      state.openFirst = val;
      state.openFinal = val;
      this.dirty = true;
    }

    this.continuous = true;
    this.lastTs = tsMs;
    this.lastValue = val;

    if (this.listeners.size > 0) {
      const emitted = isBool ? val !== 0 : val;
      for (const listener of this.listeners) {
        listener(tsMs, emitted);
      }
    }
  }

  markInterruption(tsMs?: number): void {
    this.continuous = false;
    this.lastValue = Number.NaN;
    if (this.memoryCache && tsMs !== undefined) {
      this.memoryCache.markGap(tsMs);
    }
    if (this.rawFile && tsMs !== undefined) {
      if ((this.pendingRawCount + 1) * 2 > this.pendingRaw.length) {
        const next = new Float64Array(new ArrayBuffer(this.pendingRaw.length * 2 * 8));
        next.set(this.pendingRaw.subarray(0, this.pendingRawCount * 2));
        this.pendingRaw = next;
      }
      const pIdx = this.pendingRawCount * 2;
      this.pendingRaw[pIdx] = tsMs;
      this.pendingRaw[pIdx + 1] = Number.NaN;
      this.pendingRawCount++;
      this.dirty = true;
    }
    if (tsMs !== undefined && (Number.isNaN(this.lastTs) || tsMs > this.lastTs)) {
      this.lastTs = tsMs;
    }
  }

  flush(): Promise<void> {
    this.flushChain = this.flushChain.then(() => this.flushInternal());
    return this.flushChain;
  }

  private async flushInternal(): Promise<void> {
    if (!this.dirty) return;
    this.dirty = false;

    if (this.rawFile && this.pendingRawCount > 0) {
      const count = this.pendingRawCount;
      const batch = this.pendingRaw.subarray(0, count * 2);
      // Copy slice before async write so concurrent writes can safely append into pendingRaw.
      const copy = new Float64Array(new ArrayBuffer(count * 16));
      copy.set(batch);
      this.pendingRawCount = 0;
      await this.rawFile.appendBatch(copy, count);

      const rawCfg = this.meta.config.raw;
      const minTsKeep =
        rawCfg.retentionMs !== undefined && !Number.isNaN(this.lastTs) ? this.lastTs - rawCfg.retentionMs : undefined;
      if (
        (rawCfg.maxRecords !== undefined && this.rawFile.recordCount > Math.ceil(rawCfg.maxRecords * 1.25)) ||
        (minTsKeep !== undefined && this.rawFile.recordCount > 256)
      ) {
        await this.rawFile.compact(minTsKeep, rawCfg.maxRecords);
      }
    }

    for (let i = 0; i < this.activeTiers.length; ++i) {
      const state = this.activeTiers[i];
      const hasOpen = !Number.isNaN(state.openSlotId) && !state.lastWriteWasReopenSlot;
      const dirtyCount = state.dirtyCount;
      if (dirtyCount > 0 || hasOpen) {
        if (dirtyCount > 0 && hasOpen && state.openSlotId === state.dirtyStartSlotId + dirtyCount) {
          // Write dirty slots + openSlot together in one contiguous write, keeping openSlot live in memory.
          const total = dirtyCount + 1;
          const buf = new Float64Array(new ArrayBuffer(total * ROLLUP_SLOT_BYTES));
          buf.set(state.dirtyData.subarray(0, dirtyCount * ROLLUP_SLOT_FLOATS));
          writeOpenSlotToBuffer(state, buf, dirtyCount * ROLLUP_SLOT_FLOATS);
          const startId = state.dirtyStartSlotId;
          state.dirtyCount = 0;
          state.dirtyStartSlotId = Number.NaN;
          await state.file.writeSlots(startId, buf, total);
        } else {
          if (dirtyCount > 0) {
            const buf = new Float64Array(new ArrayBuffer(dirtyCount * ROLLUP_SLOT_BYTES));
            buf.set(state.dirtyData.subarray(0, dirtyCount * ROLLUP_SLOT_FLOATS));
            const startId = state.dirtyStartSlotId;
            state.dirtyCount = 0;
            state.dirtyStartSlotId = Number.NaN;
            await state.file.writeSlots(startId, buf, dirtyCount);
          }
          if (hasOpen) {
            const openBuf = new Float64Array(new ArrayBuffer(ROLLUP_SLOT_BYTES));
            writeOpenSlotToBuffer(state, openBuf, 0);
            await state.file.writeSlots(state.openSlotId, openBuf, 1);
          }
        }
        state.diskEndSlotId = state.file.endSlotId;
      }

      if (state.retentionMs !== undefined && state.file.hasData && !Number.isNaN(this.lastTs)) {
        const minSlotId = this.calendar.tierToSlotId(state.tier, this.lastTs - state.retentionMs);
        const maxSlots = Math.max(1, Math.ceil(state.retentionMs / TIER_STEP_MS[state.tier]));
        if (state.file.baseSlotId < minSlotId && minSlotId - state.file.baseSlotId > Math.ceil(maxSlots * 0.25)) {
          await state.file.compact(minSlotId);
        }
      }
    }
  }

  private getTierMinSlotId(state: TierRuntimeState): number {
    let minSlot = state.file.hasData ? state.file.baseSlotId : Number.POSITIVE_INFINITY;
    if (state.dirtyCount > 0 && state.dirtyStartSlotId < minSlot) {
      minSlot = state.dirtyStartSlotId;
    }
    if (!Number.isNaN(state.openSlotId) && state.openSlotId < minSlot) {
      minSlot = state.openSlotId;
    }
    return minSlot;
  }

  private getTierMaxSlotId(state: TierRuntimeState): number {
    let maxSlot = state.file.hasData ? state.file.endSlotId - 1 : Number.NEGATIVE_INFINITY;
    if (state.dirtyCount > 0) {
      const dirtyEnd = state.dirtyStartSlotId + state.dirtyCount - 1;
      if (dirtyEnd > maxSlot) maxSlot = dirtyEnd;
    }
    if (!Number.isNaN(state.openSlotId) && state.openSlotId > maxSlot) {
      maxSlot = state.openSlotId;
    }
    return maxSlot;
  }

  private async readTierSlots(
    state: TierRuntimeState,
    fromSlotId: number,
    toSlotIdInclusive: number
  ): Promise<{firstSlotId: number; data: Float64Array; count: number}> {
    const minSlot = this.getTierMinSlotId(state);
    const maxSlot = this.getTierMaxSlotId(state);
    if (!Number.isFinite(minSlot) || !Number.isFinite(maxSlot) || toSlotIdInclusive < minSlot || fromSlotId > maxSlot) {
      return {firstSlotId: 0, data: new Float64Array(0), count: 0};
    }

    const startId = Math.max(fromSlotId, minSlot);
    const endId = Math.min(toSlotIdInclusive, maxSlot);
    const count = endId - startId + 1;
    if (count <= 0) {
      return {firstSlotId: 0, data: new Float64Array(0), count: 0};
    }

    const out = new Float64Array(new ArrayBuffer(count * ROLLUP_SLOT_BYTES));
    out.fill(Number.NaN);
    for (let i = 0; i < count; ++i) {
      out[i * ROLLUP_SLOT_FLOATS + SLOT_COUNT] = 0;
    }

    if (state.file.hasData && startId < state.file.endSlotId && endId >= state.file.baseSlotId) {
      const diskRes = await state.file.readSlotRange(startId, endId);
      if (diskRes.count > 0) {
        const offsetSlots = diskRes.firstSlotId - startId;
        out.set(diskRes.data.subarray(0, diskRes.count * ROLLUP_SLOT_FLOATS), offsetSlots * ROLLUP_SLOT_FLOATS);
      }
    }

    if (state.dirtyCount > 0) {
      const dirtyEnd = state.dirtyStartSlotId + state.dirtyCount - 1;
      const ovStart = Math.max(startId, state.dirtyStartSlotId);
      const ovEnd = Math.min(endId, dirtyEnd);
      if (ovEnd >= ovStart) {
        const srcOffset = (ovStart - state.dirtyStartSlotId) * ROLLUP_SLOT_FLOATS;
        const dstOffset = (ovStart - startId) * ROLLUP_SLOT_FLOATS;
        const len = (ovEnd - ovStart + 1) * ROLLUP_SLOT_FLOATS;
        out.set(state.dirtyData.subarray(srcOffset, srcOffset + len), dstOffset);
      }
    }

    if (!Number.isNaN(state.openSlotId) && state.openSlotId >= startId && state.openSlotId <= endId) {
      const dstOffset = (state.openSlotId - startId) * ROLLUP_SLOT_FLOATS;
      writeOpenSlotToBuffer(state, out, dstOffset);
    }

    return {firstSlotId: startId, data: out, count};
  }

  private selectFallbackTier(startMs: number, endMs: number): TierRuntimeState | null {
    let partialMatch: TierRuntimeState | null = null;
    for (let i = 0; i < ROLLUP_TIERS_FINEST_TO_COARSEST.length; ++i) {
      const tier = ROLLUP_TIERS_FINEST_TO_COARSEST[i];
      const state = this.tiers[tier];
      if (!state) continue;
      const minSlot = this.getTierMinSlotId(state);
      if (!Number.isFinite(minSlot)) {
        if (!partialMatch) partialMatch = state;
        continue;
      }
      const minCoveredTs = this.calendar.tierSlotToUtcMs(tier, minSlot);
      if (minCoveredTs <= startMs) {
        return state;
      }
      if (minCoveredTs <= endMs && !partialMatch) {
        partialMatch = state;
      }
    }
    return partialMatch ?? this.getFinestEnabledTier();
  }

  private getFinestEnabledTier(): TierRuntimeState | null {
    for (let i = 0; i < ROLLUP_TIERS_FINEST_TO_COARSEST.length; ++i) {
      const state = this.tiers[ROLLUP_TIERS_FINEST_TO_COARSEST[i]];
      if (state) return state;
    }
    return null;
  }

  private selectServingTier(parsed: ParsedInterval, startMs: number, endMs: number): TierRuntimeState | null {
    let partialMatch: TierRuntimeState | null = null;
    for (let i = 0; i < ROLLUP_TIERS_COARSEST_TO_FINEST.length; ++i) {
      const tier = ROLLUP_TIERS_COARSEST_TO_FINEST[i];
      const state = this.tiers[tier];
      if (!state || !canTierServeInterval(tier, parsed)) continue;
      const minSlot = this.getTierMinSlotId(state);
      if (!Number.isFinite(minSlot)) {
        if (!partialMatch) partialMatch = state;
        continue;
      }
      const minCoveredTs = this.calendar.tierSlotToUtcMs(tier, minSlot);
      if (minCoveredTs <= startMs) {
        return state;
      }
      if (minCoveredTs <= endMs && !partialMatch) {
        partialMatch = state;
      }
    }
    return partialMatch;
  }

  private async readMergedRaw(
    startMs: number,
    endMs: number,
    limit?: number,
    stripNaN = true
  ): Promise<{timestamps: Float64Array; values: Float64Array; length: number; truncated: boolean}> {
    const disk = this.rawFile
      ? await this.rawFile.readRange(startMs, endMs, limit, stripNaN)
      : {timestamps: new Float64Array(0), values: new Float64Array(0), length: 0, truncated: false};

    if (disk.truncated || this.pendingRawCount === 0) {
      return disk;
    }

    // Collect matching pending raw entries.
    const pendStartIdx = lowerBoundInterleaved(this.pendingRaw, this.pendingRawCount, startMs);
    const pendEndIdx = upperBoundInterleaved(this.pendingRaw, this.pendingRawCount, endMs);
    const pendRawCount = Math.max(0, pendEndIdx - pendStartIdx);
    if (pendRawCount === 0) return disk;

    let pendValid = 0;
    if (stripNaN) {
      for (let i = pendStartIdx; i < pendEndIdx; ++i) {
        if (!Number.isNaN(this.pendingRaw[i * 2 + 1])) pendValid++;
      }
    } else {
      pendValid = pendRawCount;
    }
    if (pendValid === 0) return disk;

    let total = disk.length + pendValid;
    let truncated = false;
    if (limit !== undefined && limit >= 0 && total > limit) {
      total = limit;
      truncated = true;
    }

    const timestamps = new Float64Array(total);
    const values = new Float64Array(total);
    const diskTake = Math.min(disk.length, total);
    if (diskTake > 0) {
      timestamps.set(disk.timestamps.subarray(0, diskTake), 0);
      values.set(disk.values.subarray(0, diskTake), 0);
    }
    let pos = diskTake;
    for (let i = pendStartIdx; i < pendEndIdx && pos < total; ++i) {
      const v = this.pendingRaw[i * 2 + 1];
      if (!stripNaN || !Number.isNaN(v)) {
        timestamps[pos] = this.pendingRaw[i * 2];
        values[pos] = v;
        pos++;
      }
    }
    return {timestamps, values, length: pos, truncated};
  }

  private aggregateRawIntoBuckets(
    timestamps: Float64Array,
    values: Float64Array,
    length: number,
    initialPrior: number,
    startMs: number,
    endMs: number,
    interval: ParsedInterval,
    rollup: RollupType
  ): {timestamps: Float64Array; values: Float64Array; length: number} {
    if (length === 0 && Number.isNaN(initialPrior)) {
      return {timestamps: new Float64Array(0), values: new Float64Array(0), length: 0};
    }

    const startBucket = this.calendar.floorInterval(startMs, interval);
    const endBucket = this.calendar.floorInterval(endMs, interval);

    // Pre-collect bucket start timestamps to size typed output arrays once.
    const bucketStarts: number[] = [];
    const bucketEnds: number[] = [];
    for (let b = startBucket; b <= endBucket;) {
      const nextB = this.calendar.nextInterval(b, interval);
      bucketStarts.push(b);
      bucketEnds.push(nextB);
      b = nextB;
    }

    const numBuckets = bucketStarts.length;
    const outTs = new Float64Array(numBuckets);
    const outVal = new Float64Array(numBuckets);

    let recIdx = 0;
    let carriedVal = initialPrior;
    let firstValidIdx = -1;
    let lastValidIdx = -1;

    for (let bi = 0; bi < numBuckets; ++bi) {
      const bStart = bucketStarts[bi];
      const bEnd = bucketEnds[bi];

      let count = 0;
      let sum = 0;
      let min = Number.POSITIVE_INFINITY;
      let max = Number.NEGATIVE_INFINITY;
      let first = Number.NaN;
      let finalVal = carriedVal;
      let initial = carriedVal;
      let hasActive = !Number.isNaN(carriedVal);

      while (recIdx < length && timestamps[recIdx] < bEnd) {
        const recTs = timestamps[recIdx];
        const v = values[recIdx];
        recIdx++;
        if (Number.isNaN(v)) {
          // Explicit interruption marker.
          carriedVal = Number.NaN;
          if (count === 0 && recTs === bStart) {
            hasActive = false;
            initial = Number.NaN;
            finalVal = Number.NaN;
          }
          continue;
        }
        if (!hasActive) {
          initial = v;
          hasActive = true;
        }
        if (count === 0) {
          sum = v;
          min = v;
          max = v;
          first = v;
        } else {
          sum += v;
          if (v < min) min = v;
          if (v > max) max = v;
        }
        count++;
        finalVal = v;
        carriedVal = v;
      }

      const v = extractRollupValue(rollup, hasActive, count, sum, min, max, initial, first, finalVal);
      outTs[bi] = rollup === 'final' ? bEnd : bStart;
      outVal[bi] = v;

      if (hasActive || count > 0) {
        if (firstValidIdx < 0) firstValidIdx = bi;
        lastValidIdx = bi;
      }
    }

    if (firstValidIdx < 0) {
      return {timestamps: new Float64Array(0), values: new Float64Array(0), length: 0};
    }
    if (firstValidIdx === 0 && lastValidIdx === numBuckets - 1) {
      return {timestamps: outTs, values: outVal, length: numBuckets};
    }
    const trimmedLen = lastValidIdx - firstValidIdx + 1;
    return {
      timestamps: outTs.slice(firstValidIdx, lastValidIdx + 1),
      values: outVal.slice(firstValidIdx, lastValidIdx + 1),
      length: trimmedLen,
    };
  }

  private async queryTierAsBuckets(
    state: TierRuntimeState,
    startMs: number,
    endMs: number,
    targetInterval: ParsedInterval,
    rollup: RollupType,
    clampFinalTo?: number
  ): Promise<{timestamps: Float64Array; values: Float64Array; length: number}> {
    const startBucket = this.calendar.floorInterval(startMs, targetInterval);
    const endBucket = this.calendar.floorInterval(endMs, targetInterval);
    const endNext = this.calendar.nextInterval(endBucket, targetInterval);

    const fromSlotId = this.calendar.tierToSlotId(state.tier, startBucket);
    const toSlotId = this.calendar.tierToSlotId(state.tier, endNext - 1);
    const slotsRes = await this.readTierSlots(state, fromSlotId, toSlotId);
    if (slotsRes.count === 0) {
      return {timestamps: new Float64Array(0), values: new Float64Array(0), length: 0};
    }

    const firstCoveredTs = this.calendar.tierSlotToUtcMs(state.tier, slotsRes.firstSlotId);
    const lastCoveredTs = this.calendar.tierSlotToUtcMs(state.tier, slotsRes.firstSlotId + slotsRes.count - 1);
    const clampedStartBucket = Math.max(startBucket, this.calendar.floorInterval(firstCoveredTs, targetInterval));
    const clampedEndBucket = Math.min(endBucket, this.calendar.floorInterval(lastCoveredTs, targetInterval));
    if (clampedEndBucket < clampedStartBucket) {
      return {timestamps: new Float64Array(0), values: new Float64Array(0), length: 0};
    }

    const bucketStarts: number[] = [];
    const bucketEnds: number[] = [];
    for (let b = clampedStartBucket; b <= clampedEndBucket;) {
      const nextB = this.calendar.nextInterval(b, targetInterval);
      bucketStarts.push(b);
      bucketEnds.push(nextB);
      b = nextB;
    }

    const numBuckets = bucketStarts.length;
    const outTs = new Float64Array(numBuckets);
    const outVal = new Float64Array(numBuckets);

    const sData = slotsRes.data;
    const sFirst = slotsRes.firstSlotId;
    const sEnd = sFirst + slotsRes.count;

    for (let bi = 0; bi < numBuckets; ++bi) {
      const bStart = bucketStarts[bi];
      const bEnd = bucketEnds[bi];
      const slotFrom = Math.max(sFirst, this.calendar.tierToSlotId(state.tier, bStart));
      const slotTo = Math.min(sEnd - 1, this.calendar.tierToSlotId(state.tier, bEnd - 1));

      let hasActive = false;
      let count = 0;
      let sum = 0;
      let min = Number.POSITIVE_INFINITY;
      let max = Number.NEGATIVE_INFINITY;
      let initial = Number.NaN;
      let first = Number.NaN;
      let finalVal = Number.NaN;

      for (let sid = slotFrom; sid <= slotTo; ++sid) {
        const base = (sid - sFirst) * ROLLUP_SLOT_FLOATS;
        const sc = sData[base + SLOT_COUNT];
        const sInit = sData[base + SLOT_INITIAL];
        const sFinal = sData[base + SLOT_FINAL];

        if (sc === 0 && Number.isNaN(sInit)) {
          // Interruption slot.
          continue;
        }
        if (!hasActive) {
          initial = sInit;
          hasActive = true;
        }
        finalVal = sFinal;
        if (sc > 0) {
          const sSum = sData[base + SLOT_SUM];
          const sMin = sData[base + SLOT_MIN];
          const sMax = sData[base + SLOT_MAX];
          const sFirstVal = sData[base + SLOT_FIRST];
          if (count === 0) {
            sum = sSum;
            min = sMin;
            max = sMax;
            first = sFirstVal;
          } else {
            sum += sSum;
            if (sMin < min) min = sMin;
            if (sMax > max) max = sMax;
          }
          count += sc;
        }
      }

      const rawTs = rollup === 'final' ? bEnd : bStart;
      outTs[bi] = rollup === 'final' && clampFinalTo !== undefined && rawTs > clampFinalTo ? clampFinalTo : rawTs;
      outVal[bi] = extractRollupValue(rollup, hasActive, count, sum, min, max, initial, first, finalVal);
    }

    return {timestamps: outTs, values: outVal, length: numBuckets};
  }

  async queryColumns(options: NumericQueryOptions): Promise<NumericColumnResult> {
    const startMs = toEpochMs(options.start);
    const endMs = toEpochMs(options.end);
    const timezone = this.calendar.timezone;
    const rollup: RollupType = options.rollup ?? 'avg';
    const useMemoryCache = options.useMemoryCache !== false && this.memoryCache !== null;

    if (endMs < startMs) {
      return {
        timestamps: new Float64Array(0),
        values: new Float64Array(0),
        length: 0,
        interval: options.interval ?? null,
        truncated: false,
        timezone,
      };
    }

    // 1. Raw query mode (`interval === null`).
    if (options.interval === null) {
      if (this.rawFile) {
        const res = await this.readMergedRaw(startMs, endMs, options.limit);
        return {
          timestamps: res.timestamps,
          values: res.values,
          length: res.length,
          interval: null,
          truncated: res.truncated,
          timezone,
        };
      }

      // Raw disabled: serve from memoryCache (or fallback to finest dense tier + memoryCache hybrid).
      const memOldest = useMemoryCache ? this.memoryCache!.getOldestTs() : Number.NaN;
      if (useMemoryCache && !Number.isNaN(memOldest) && memOldest <= startMs) {
        const mem = this.memoryCache!.copyRange(startMs, endMs);
        const filtered = stripNaNMarkers(mem.timestamps, mem.values, mem.length, options.limit);
        return {
          timestamps: filtered.timestamps,
          values: filtered.values,
          length: filtered.length,
          interval: null,
          truncated: filtered.truncated,
          timezone,
        };
      }

      const finest = this.selectFallbackTier(startMs, endMs);
      if (!finest) {
        return {
          timestamps: new Float64Array(0),
          values: new Float64Array(0),
          length: 0,
          interval: null,
          truncated: false,
          timezone,
        };
      }

      const fallbackParsed = parseInterval(finest.tier);
      if (useMemoryCache && !Number.isNaN(memOldest) && memOldest <= endMs) {
        const splitTs = memOldest;
        const diskPart =
          splitTs > startMs
            ? await this.queryTierAsBuckets(finest, startMs, splitTs - 1, fallbackParsed, rollup, splitTs)
            : {timestamps: new Float64Array(0), values: new Float64Array(0), length: 0};
        const mem = this.memoryCache!.copyRange(splitTs, endMs);
        const memPart = stripNaNMarkers(mem.timestamps, mem.values, mem.length, undefined);
        const combined = concatColumns(diskPart, memPart, options.limit);
        return {
          timestamps: combined.timestamps,
          values: combined.values,
          length: combined.length,
          interval: null,
          fallbackInterval: finest.tier,
          hybridSplitTs: splitTs,
          truncated: combined.truncated,
          timezone,
        };
      }

      const fallbackRes = await this.queryTierAsBuckets(finest, startMs, endMs, fallbackParsed, rollup);
      const capped = applyLimitColumns(fallbackRes, options.limit);
      return {
        timestamps: capped.timestamps,
        values: capped.values,
        length: capped.length,
        interval: null,
        fallbackInterval: finest.tier,
        truncated: capped.truncated,
        timezone,
      };
    }

    // 2. Rollup query mode (`interval === undefined` -> auto, or explicit interval).
    const resolvedInterval: IntervalString =
      options.interval === undefined ? selectAutoInterval(startMs, endMs) : options.interval;
    const parsedInterval = parseInterval(resolvedInterval);

    const servingTier = this.selectServingTier(parsedInterval, startMs, endMs);
    if (servingTier) {
      const res = await this.queryTierAsBuckets(servingTier, startMs, endMs, parsedInterval, rollup);
      return {
        timestamps: res.timestamps,
        values: res.values,
        length: res.length,
        interval: resolvedInterval,
        truncated: false,
        timezone,
      };
    }

    // No dense tier divides targetInterval -> compute from raw if available.
    if (this.rawFile) {
      const rawData = await this.readMergedRaw(startMs, endMs, undefined, false);
      let priorVal = Number.NaN;
      if (this.tiers['1h']) {
        const hourSlot = this.calendar.tierToSlotId('1h', startMs);
        const hourStart = this.calendar.tierSlotToUtcMs('1h', hourSlot);
        const beforeInHour =
          startMs > hourStart ? await this.readMergedRaw(hourStart, startMs - 1, undefined, false) : null;
        if (beforeInHour && beforeInHour.length > 0) {
          priorVal = beforeInHour.values[beforeInHour.length - 1];
        } else {
          const prevHourRes = await this.readTierSlots(this.tiers['1h'], hourSlot - 1, hourSlot - 1);
          if (prevHourRes.count > 0) {
            priorVal = prevHourRes.data[SLOT_FINAL];
          }
        }
      } else {
        const priorRec = await this.rawFile.readLastBefore(startMs, false);
        if (priorRec) priorVal = priorRec.value;
      }
      const res = this.aggregateRawIntoBuckets(
        rawData.timestamps,
        rawData.values,
        rawData.length,
        priorVal,
        startMs,
        endMs,
        parsedInterval,
        rollup
      );
      return {
        timestamps: res.timestamps,
        values: res.values,
        length: res.length,
        interval: resolvedInterval,
        truncated: false,
        timezone,
      };
    }

    // Rule #6: raw is disabled and no dense tier divides targetInterval -> fallback + optional memory hybrid.
    const finest = this.selectFallbackTier(startMs, endMs);
    if (!finest) {
      return {
        timestamps: new Float64Array(0),
        values: new Float64Array(0),
        length: 0,
        interval: resolvedInterval,
        truncated: false,
        timezone,
      };
    }

    const memOldest = useMemoryCache ? this.memoryCache!.getOldestTs() : Number.NaN;
    const memNewest = useMemoryCache ? this.memoryCache!.getNewestTs() : Number.NaN;
    if (useMemoryCache && !Number.isNaN(memOldest) && memNewest >= startMs && memOldest <= endMs) {
      if (memOldest <= startMs) {
        const mem = this.memoryCache!.copyRange(startMs, endMs);
        const res = this.aggregateRawIntoBuckets(
          mem.timestamps,
          mem.values,
          mem.length,
          mem.priorValue,
          startMs,
          endMs,
          parsedInterval,
          rollup
        );
        return {
          timestamps: res.timestamps,
          values: res.values,
          length: res.length,
          interval: resolvedInterval,
          truncated: false,
          timezone,
        };
      }

      const splitTs = this.calendar.ceilInterval(memOldest, parsedInterval);
      if (splitTs <= endMs) {
        const fallbackParsed = parseInterval(finest.tier);
        const diskPart =
          splitTs > startMs
            ? await this.queryTierAsBuckets(finest, startMs, splitTs - 1, fallbackParsed, rollup, splitTs)
            : {timestamps: new Float64Array(0), values: new Float64Array(0), length: 0};
        const mem = this.memoryCache!.copyRange(splitTs, endMs);
        const memBuckets = this.aggregateRawIntoBuckets(
          mem.timestamps,
          mem.values,
          mem.length,
          mem.priorValue,
          splitTs,
          endMs,
          parsedInterval,
          rollup
        );
        const combined = concatColumns(diskPart, memBuckets);
        return {
          timestamps: combined.timestamps,
          values: combined.values,
          length: combined.length,
          interval: resolvedInterval,
          fallbackInterval: finest.tier,
          hybridSplitTs: splitTs,
          truncated: false,
          timezone,
        };
      }
    }

    const fallbackParsed = parseInterval(finest.tier);
    const fallbackRes = await this.queryTierAsBuckets(finest, startMs, endMs, fallbackParsed, rollup);
    return {
      timestamps: fallbackRes.timestamps,
      values: fallbackRes.values,
      length: fallbackRes.length,
      interval: resolvedInterval,
      fallbackInterval: finest.tier,
      truncated: false,
      timezone,
    };
  }

  async query(options: NumericQueryOptions): Promise<NumericQueryResult> {
    const cols = await this.queryColumns(options);
    const points = new Array(cols.length);
    for (let i = 0; i < cols.length; ++i) {
      points[i] = {ts: cols.timestamps[i], value: cols.values[i]};
    }
    return {
      points,
      interval: cols.interval,
      fallbackInterval: cols.fallbackInterval,
      hybridSplitTs: cols.hybridSplitTs,
      truncated: cols.truncated,
      timezone: cols.timezone,
    };
  }

  async close(): Promise<void> {
    await this.flush();
    this.closed = true;
    if (this.rawFile) await this.rawFile.close();
    for (let i = 0; i < this.activeTiers.length; ++i) {
      await this.activeTiers[i].file.close();
    }
  }
}

export class ValueSeries {
  readonly meta: SeriesMeta;
  private readonly store: TsdbStore;
  private readonly calendar: ServerCalendar;
  private readonly codec: ValueCodec;
  private file: ValueRawStore | null = null;
  private pending: ValuePoint[] = [];
  private lastTs = Number.NaN;
  private flushChain: Promise<void> = Promise.resolve();
  private closed = false;
  private readonly listeners = new Set<(ts: number, value: unknown) => void>();

  constructor(meta: SeriesMeta, store: TsdbStore, calendar: ServerCalendar, codec: ValueCodec) {
    this.meta = meta;
    this.store = store;
    this.calendar = calendar;
    this.codec = codec;
  }

  get hasDirtyData(): boolean {
    return this.pending.length > 0;
  }

  getByteSize(): number {
    return this.file?.byteSize ?? 0;
  }

  listChunks(): ReadonlyArray<StorageChunkInfo> {
    return this.file?.listChunks?.() ?? [];
  }

  dropChunks(chunkIds: ReadonlyArray<number>): Promise<void> {
    if (!this.file?.dropChunks || chunkIds.length === 0) return Promise.resolve();
    this.flushChain = this.flushChain.then(() => this.file!.dropChunks!(chunkIds));
    return this.flushChain;
  }

  async open(): Promise<void> {
    this.file = await this.store.openValueRaw(this.meta);
  }

  subscribe(listener: (ts: number, value: unknown) => void): () => void {
    this.listeners.add(listener);
    return () => {
      this.listeners.delete(listener);
    };
  }

  write(tsMs: number, value: unknown): void {
    if (this.closed) throw new Error(`Series "${this.meta.id}" is closed`);
    if (!Number.isNaN(this.lastTs) && tsMs < this.lastTs) {
      throw new Error(`Out-of-order timestamp for series "${this.meta.id}": ${tsMs} < ${this.lastTs}`);
    }
    this.lastTs = tsMs;
    this.pending.push({ts: tsMs, value});
    for (const listener of this.listeners) {
      listener(tsMs, value);
    }
  }

  flush(): Promise<void> {
    this.flushChain = this.flushChain.then(() => this.flushInternal());
    return this.flushChain;
  }

  private async flushInternal(): Promise<void> {
    if (this.pending.length === 0) return;
    const batch = this.pending;
    this.pending = [];
    const records: EncodedValueRecord[] = new Array(batch.length);
    for (let i = 0; i < batch.length; ++i) {
      const {ts, value} = batch[i];
      if (typeof value === 'string') {
        records[i] = {ts, isString: true, payload: value};
      } else if (value === undefined) {
        records[i] = {ts, isString: false, payload: null};
      } else {
        records[i] = {ts, isString: false, payload: this.codec.stringify(value)};
      }
    }
    await this.file!.appendBatch(records);
  }

  private decodeRecords(records: EncodedValueRecord[]): ValuePoint[] {
    const out: ValuePoint[] = new Array(records.length);
    for (let i = 0; i < records.length; ++i) {
      const rec = records[i];
      let value: unknown;
      if (rec.isString) {
        value = rec.payload ?? '';
      } else if (rec.payload === null) {
        value = undefined;
      } else {
        value = this.codec.parse(rec.payload);
      }
      out[i] = {ts: rec.ts, value};
    }
    return out;
  }

  async query(options: ValueQueryOptions): Promise<ValueQueryResult> {
    const startMs = toEpochMs(options.start);
    const endMs = toEpochMs(options.end);
    const order = options.order ?? 'asc';
    const timezone = this.calendar.timezone;
    if (endMs < startMs) {
      return {points: [], truncated: false, timezone};
    }

    const pendingMatches: ValuePoint[] = [];
    for (let i = 0; i < this.pending.length; ++i) {
      const item = this.pending[i];
      if (item.ts >= startMs && item.ts <= endMs) {
        pendingMatches.push(item);
      }
    }

    if (order === 'desc') {
      pendingMatches.reverse();
      if (options.limit !== undefined && options.limit >= 0 && pendingMatches.length >= options.limit) {
        return {
          points: pendingMatches.slice(0, options.limit),
          truncated: pendingMatches.length > options.limit || this.file!.recordCount > 0,
          timezone,
        };
      }
      const remainingLimit =
        options.limit !== undefined && options.limit >= 0 ? options.limit - pendingMatches.length : undefined;
      const diskRes = await this.file!.readRange(startMs, endMs, remainingLimit, 'desc');
      return {
        points: pendingMatches.concat(this.decodeRecords(diskRes.records)),
        truncated: diskRes.truncated,
        timezone,
      };
    }

    const diskRes = await this.file!.readRange(startMs, endMs, options.limit, 'asc');
    const diskPoints = this.decodeRecords(diskRes.records);
    if (diskRes.truncated || pendingMatches.length === 0) {
      return {points: diskPoints, truncated: diskRes.truncated, timezone};
    }

    const combined = diskPoints.concat(pendingMatches);
    let truncated = false;
    if (options.limit !== undefined && options.limit >= 0 && combined.length > options.limit) {
      combined.length = options.limit;
      truncated = true;
    }
    return {points: combined, truncated, timezone};
  }

  async close(): Promise<void> {
    await this.flush();
    this.closed = true;
    if (this.file) {
      await this.file.close();
    }
  }
}

function lowerBoundInterleaved(pairs: Float64Array, count: number, tsMs: number): number {
  let lo = 0;
  let hi = count;
  while (lo < hi) {
    const mid = (lo + hi) >>> 1;
    if (pairs[mid * 2] < tsMs) lo = mid + 1;
    else hi = mid;
  }
  return lo;
}

function upperBoundInterleaved(pairs: Float64Array, count: number, tsMs: number): number {
  let lo = 0;
  let hi = count;
  while (lo < hi) {
    const mid = (lo + hi) >>> 1;
    if (pairs[mid * 2] <= tsMs) lo = mid + 1;
    else hi = mid;
  }
  return lo;
}

function stripNaNMarkers(
  timestamps: Float64Array,
  values: Float64Array,
  length: number,
  limit?: number
): {timestamps: Float64Array; values: Float64Array; length: number; truncated: boolean} {
  let valid = 0;
  for (let i = 0; i < length; ++i) {
    if (!Number.isNaN(values[i])) valid++;
  }
  let truncated = false;
  let outLen = valid;
  if (limit !== undefined && limit >= 0 && outLen > limit) {
    outLen = limit;
    truncated = true;
  }
  const outTs = new Float64Array(outLen);
  const outVal = new Float64Array(outLen);
  let pos = 0;
  for (let i = 0; i < length && pos < outLen; ++i) {
    if (!Number.isNaN(values[i])) {
      outTs[pos] = timestamps[i];
      outVal[pos] = values[i];
      pos++;
    }
  }
  return {timestamps: outTs, values: outVal, length: outLen, truncated};
}

function applyLimitColumns(
  cols: {timestamps: Float64Array; values: Float64Array; length: number},
  limit?: number
): {timestamps: Float64Array; values: Float64Array; length: number; truncated: boolean} {
  if (limit !== undefined && limit >= 0 && cols.length > limit) {
    return {
      timestamps: cols.timestamps.slice(0, limit),
      values: cols.values.slice(0, limit),
      length: limit,
      truncated: true,
    };
  }
  return {...cols, truncated: false};
}

function concatColumns(
  a: {timestamps: Float64Array; values: Float64Array; length: number},
  b: {timestamps: Float64Array; values: Float64Array; length: number},
  limit?: number
): {timestamps: Float64Array; values: Float64Array; length: number; truncated: boolean} {
  let total = a.length + b.length;
  let truncated = false;
  if (limit !== undefined && limit >= 0 && total > limit) {
    total = limit;
    truncated = true;
  }
  const timestamps = new Float64Array(total);
  const values = new Float64Array(total);
  const takeA = Math.min(a.length, total);
  if (takeA > 0) {
    timestamps.set(a.timestamps.subarray(0, takeA), 0);
    values.set(a.values.subarray(0, takeA), 0);
  }
  const takeB = total - takeA;
  if (takeB > 0) {
    timestamps.set(b.timestamps.subarray(0, takeB), takeA);
    values.set(b.values.subarray(0, takeB), takeA);
  }
  return {timestamps, values, length: total, truncated};
}
