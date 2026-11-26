import type {StorageBackend} from './backend.ts';
import {NumericRawFile, ValueRawFile} from './rawFile.ts';
import {resolveChunkSizes} from './retention.ts';
import {RollupFile} from './rollupFile.ts';
import type {ChunkSizeOptions, EncodedValueRecord, RollupTier, SeriesMeta, StorageChunkInfo} from './types.ts';

export interface RollupTierStore {
  readonly hasData: boolean;
  readonly baseSlotId: number;
  readonly slotCount: number;
  readonly endSlotId: number;
  readonly byteSize?: number;
  open(): Promise<void>;
  readLastSlot(): Promise<{slotId: number; data: Float64Array} | null>;
  writeSlots(startSlotId: number, data: Float64Array, numSlots: number): Promise<void>;
  readSlotRange(
    fromSlotId: number,
    toSlotIdInclusive: number
  ): Promise<{firstSlotId: number; data: Float64Array; count: number}>;
  compact(keepFromSlotId: number): Promise<void>;
  listChunks?(): ReadonlyArray<StorageChunkInfo>;
  dropChunks?(chunkIds: ReadonlyArray<number>): Promise<void>;
  close(): Promise<void>;
}

export interface NumericRawStore {
  readonly recordCount: number;
  readonly byteSize?: number;
  open(): Promise<void>;
  appendBatch(interleaved: Float64Array, count: number): Promise<void>;
  readRange(
    startMs: number,
    endMs: number,
    limit?: number,
    stripNaN?: boolean
  ): Promise<{timestamps: Float64Array; values: Float64Array; length: number; truncated: boolean}>;
  readLastBefore(tsMs: number, inclusive?: boolean): Promise<{ts: number; value: number} | null>;
  compact(minTsKeep?: number, maxRecords?: number): Promise<void>;
  listChunks?(): ReadonlyArray<StorageChunkInfo>;
  dropChunks?(chunkIds: ReadonlyArray<number>): Promise<void>;
  close(): Promise<void>;
}

export interface ValueRawStore {
  readonly recordCount: number;
  readonly byteSize?: number;
  open(): Promise<void>;
  appendBatch(entries: ReadonlyArray<EncodedValueRecord>): Promise<void>;
  readRange(
    startMs: number,
    endMs: number,
    limit?: number,
    order?: 'asc' | 'desc'
  ): Promise<{records: EncodedValueRecord[]; truncated: boolean}>;
  compact?(minTsKeep?: number, maxRecords?: number): Promise<void>;
  listChunks?(): ReadonlyArray<StorageChunkInfo>;
  dropChunks?(chunkIds: ReadonlyArray<number>): Promise<void>;
  close(): Promise<void>;
}

export interface TsdbStore {
  open(): Promise<void>;
  readCatalog<T>(): Promise<T | null>;
  writeCatalog(catalog: unknown): Promise<void>;
  openNumericRaw(meta: SeriesMeta): Promise<NumericRawStore>;
  openRollupTier(meta: SeriesMeta, tier: RollupTier): Promise<RollupTierStore>;
  openValueRaw(meta: SeriesMeta): Promise<ValueRawStore>;
  deleteSeriesData(meta: SeriesMeta): Promise<void>;
  close?(): Promise<void>;
}

const CATALOG_PATH = 'catalog.json';

export class FileTsdbStore implements TsdbStore {
  private readonly backend: StorageBackend;
  private readonly chunkSize: Required<ChunkSizeOptions>;

  constructor(backend: StorageBackend, chunkSize?: ChunkSizeOptions) {
    this.backend = backend;
    this.chunkSize = resolveChunkSizes(chunkSize);
  }

  async open(): Promise<void> {
    await this.backend.ensureDir('');
  }

  readCatalog<T>(): Promise<T | null> {
    return this.backend.readJson<T>(CATALOG_PATH);
  }

  writeCatalog(catalog: unknown): Promise<void> {
    return this.backend.writeJsonAtomic(CATALOG_PATH, catalog);
  }

  async openNumericRaw(meta: SeriesMeta): Promise<NumericRawStore> {
    await this.backend.ensureDir(`series/${meta.dirKey}`);
    const file = new NumericRawFile(this.backend, `series/${meta.dirKey}/raw`, this.chunkSize.rawNumericChunkBytes);
    await file.open();
    return file;
  }

  async openRollupTier(meta: SeriesMeta, tier: RollupTier): Promise<RollupTierStore> {
    await this.backend.ensureDir(`series/${meta.dirKey}`);
    const file = new RollupFile(
      this.backend,
      `series/${meta.dirKey}/rollup_${tier}`,
      tier,
      this.chunkSize.rollupChunkSlots
    );
    await file.open();
    return file;
  }

  async openValueRaw(meta: SeriesMeta): Promise<ValueRawStore> {
    await this.backend.ensureDir(`series/${meta.dirKey}`);
    const file = new ValueRawFile(this.backend, `series/${meta.dirKey}/val`, this.chunkSize.rawValueChunkBytes);
    await file.open();
    return file;
  }

  deleteSeriesData(meta: SeriesMeta): Promise<void> {
    return this.backend.removeDir(`series/${meta.dirKey}`);
  }
}
