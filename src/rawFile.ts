import type {StorageBackend, StorageHandle} from './backend.ts';
import type {NumericRawStore, ValueRawStore} from './store.ts';
import type {EncodedValueRecord, StorageChunkInfo} from './types.ts';

const RAW_HEADER_BYTES = 32;
const RAW_RECORD_BYTES = 16; // [ts: f64, val: f64]
const RAW_MAGIC = 0x57524e54; // 'TNRW'
const RAW_VERSION = 1;

const VAL_CHUNK_HEADER_BYTES = 32; // [magic: u32, version: u32, recordCount: f64, minTs: f64, maxTs: f64]
const VAL_MAGIC = 0x4c564e54; // 'TNVL'
const VAL_VERSION = 2;
const VAL_RECORD_HEADER_BYTES = 16; // [ts: f64, len: u32, flags: u32]
const VALUE_FLAG_ENCODED = 0;
const VALUE_FLAG_STRING = 1;
const VALUE_FLAG_UNDEFINED = 2;

const IS_LITTLE_ENDIAN = (() => {
  const buf = new ArrayBuffer(4);
  new Uint32Array(buf)[0] = 0x01020304;
  return new Uint8Array(buf)[0] === 0x04;
})();

const textEncoder = new TextEncoder();
const textDecoder = new TextDecoder();

interface ChunkMeta {
  id: number;
  recordCount: number;
  minTs: number;
  maxTs: number;
  byteSize: number;
}

interface NumericRawManifest {
  version: 1;
  nextChunkId: number;
  chunks: ChunkMeta[];
}

interface ValueRawManifest {
  version: 2;
  targetChunkBytes: number;
  nextChunkId: number;
  chunks: ChunkMeta[];
}

export class NumericRawFile implements NumericRawStore {
  private readonly backend: StorageBackend;
  private readonly relPrefix: string;
  private readonly maxRecordsPerChunk: number;

  private chunks: ChunkMeta[] = [];
  private nextChunkId = 1;
  private activeHandle: StorageHandle | null = null;
  private activeChunkId = -1;
  private activeDirtyForManifest = false;
  private _recordCount = 0;
  private _byteSize = 0;
  private opened = false;

  private readonly headerBuf = new ArrayBuffer(RAW_HEADER_BYTES);
  private readonly headerU8 = new Uint8Array(this.headerBuf);
  private readonly headerView = new DataView(this.headerBuf);

  constructor(backend: StorageBackend, relPrefix: string, chunkBytes = 65_536) {
    this.backend = backend;
    this.relPrefix = relPrefix;
    this.maxRecordsPerChunk = Math.max(1, Math.floor((chunkBytes - RAW_HEADER_BYTES) / RAW_RECORD_BYTES));
  }

  get recordCount(): number {
    return this._recordCount;
  }

  get byteSize(): number {
    return this._byteSize;
  }

  private get manifestPath(): string {
    return `${this.relPrefix}.manifest.json`;
  }

  private chunkPath(id: number): string {
    return `${this.relPrefix}_${id}.bin`;
  }

  async open(): Promise<void> {
    if (this.opened) return;
    const manifest = await this.backend.readJson<NumericRawManifest>(this.manifestPath);
    if (manifest) {
      if (manifest.version !== RAW_VERSION) {
        throw new Error(`Incompatible numeric raw manifest: ${this.manifestPath}`);
      }
      this.nextChunkId = Math.max(1, manifest.nextChunkId);
      this.chunks = manifest.chunks.map((c) => ({...c}));

      // Reconcile only the active (last) chunk from disk for crash safety.
      const last = this.chunks[this.chunks.length - 1];
      if (last) {
        const handle = await this.backend.open(this.chunkPath(last.id));
        const size = await handle.size();
        if (size >= RAW_HEADER_BYTES) {
          const readBytes = await handle.read(this.headerU8, 0, RAW_HEADER_BYTES, 0);
          if (
            readBytes < RAW_HEADER_BYTES ||
            this.headerView.getUint32(0, true) !== RAW_MAGIC ||
            this.headerView.getUint32(4, true) !== RAW_VERSION
          ) {
            throw new Error(`Corrupt raw file header: ${this.chunkPath(last.id)}`);
          }
          const hdrCount = this.headerView.getFloat64(8, true);
          const maxFromSize = Math.floor((size - RAW_HEADER_BYTES) / RAW_RECORD_BYTES);
          const reconciledCount = Math.min(hdrCount, maxFromSize);
          if (reconciledCount > 0) {
            if (reconciledCount === hdrCount) {
              last.minTs = this.headerView.getFloat64(16, true);
              last.maxTs = this.headerView.getFloat64(24, true);
            } else {
              const tmp = new ArrayBuffer(8);
              const dv = new DataView(tmp);
              await handle.read(new Uint8Array(tmp), 0, 8, RAW_HEADER_BYTES);
              last.minTs = dv.getFloat64(0, true);
              await handle.read(new Uint8Array(tmp), 0, 8, RAW_HEADER_BYTES + (reconciledCount - 1) * RAW_RECORD_BYTES);
              last.maxTs = dv.getFloat64(0, true);
            }
            last.recordCount = reconciledCount;
            last.byteSize = RAW_HEADER_BYTES + reconciledCount * RAW_RECORD_BYTES;
            this.activeHandle = handle;
            this.activeChunkId = last.id;
          } else {
            await handle.close();
            await this.backend.remove(this.chunkPath(last.id));
            this.chunks.pop();
          }
        } else {
          await handle.close();
          await this.backend.remove(this.chunkPath(last.id));
          this.chunks.pop();
        }
      }
    }

    this.recomputeTotals();
    this.activeDirtyForManifest = false;
    this.opened = true;
  }

  private recomputeTotals(): void {
    let totalRecs = 0;
    let totalBytes = 0;
    for (let i = 0; i < this.chunks.length; ++i) {
      totalRecs += this.chunks[i].recordCount;
      totalBytes += this.chunks[i].byteSize;
    }
    this._recordCount = totalRecs;
    this._byteSize = totalBytes;
  }

  private async writeManifest(): Promise<void> {
    const data: NumericRawManifest = {
      version: RAW_VERSION,
      nextChunkId: this.nextChunkId,
      chunks: this.chunks,
    };
    await this.backend.writeJsonAtomic(this.manifestPath, data);
    this.activeDirtyForManifest = false;
  }

  private async writeChunkHeader(handle: StorageHandle, chunk: ChunkMeta): Promise<void> {
    this.headerU8.fill(0);
    this.headerView.setUint32(0, RAW_MAGIC, true);
    this.headerView.setUint32(4, RAW_VERSION, true);
    this.headerView.setFloat64(8, chunk.recordCount, true);
    this.headerView.setFloat64(16, chunk.minTs, true);
    this.headerView.setFloat64(24, chunk.maxTs, true);
    await handle.write(this.headerU8, 0, RAW_HEADER_BYTES, 0);
  }

  private async writePairs(
    handle: StorageHandle,
    position: number,
    interleaved: Float64Array,
    recordOffset: number,
    count: number
  ): Promise<void> {
    const byteLen = count * RAW_RECORD_BYTES;
    if (IS_LITTLE_ENDIAN) {
      const bytes = new Uint8Array(
        interleaved.buffer,
        interleaved.byteOffset + recordOffset * RAW_RECORD_BYTES,
        byteLen
      );
      await handle.write(bytes, 0, byteLen, position);
      return;
    }
    const scratch = new ArrayBuffer(byteLen);
    const dv = new DataView(scratch);
    const baseFloat = recordOffset * 2;
    const totalFloats = count * 2;
    for (let i = 0; i < totalFloats; ++i) {
      dv.setFloat64(i * 8, interleaved[baseFloat + i], true);
    }
    await handle.write(new Uint8Array(scratch), 0, byteLen, position);
  }

  private async ensureActiveHandle(chunkId: number): Promise<StorageHandle> {
    if (this.activeHandle && this.activeChunkId === chunkId) {
      return this.activeHandle;
    }
    if (this.activeHandle) {
      await this.activeHandle.close();
      this.activeHandle = null;
      this.activeChunkId = -1;
    }
    this.activeHandle = await this.backend.open(this.chunkPath(chunkId));
    this.activeChunkId = chunkId;
    return this.activeHandle;
  }

  private async readChunkPairs(handle: StorageHandle, recordCount: number): Promise<Float64Array> {
    const byteLen = recordCount * RAW_RECORD_BYTES;
    const buf = new ArrayBuffer(byteLen);
    const bytesRead = await handle.read(new Uint8Array(buf), 0, byteLen, RAW_HEADER_BYTES);
    const actualRecords = Math.floor(bytesRead / RAW_RECORD_BYTES);
    if (IS_LITTLE_ENDIAN) {
      return new Float64Array(buf, 0, actualRecords * 2);
    }
    const dv = new DataView(buf);
    const pairs = new Float64Array(new ArrayBuffer(actualRecords * RAW_RECORD_BYTES));
    for (let i = 0; i < actualRecords * 2; ++i) {
      pairs[i] = dv.getFloat64(i * 8, true);
    }
    return pairs;
  }

  async appendBatch(interleaved: Float64Array, count: number): Promise<void> {
    if (count <= 0) return;
    if (!this.opened) await this.open();

    let offset = 0;
    let manifestDirty = false;

    while (offset < count) {
      const last = this.chunks[this.chunks.length - 1];
      const space = last ? this.maxRecordsPerChunk - last.recordCount : 0;

      if (space <= 0) {
        if (this.activeHandle) {
          await this.activeHandle.close();
          this.activeHandle = null;
          this.activeChunkId = -1;
        }
        const take = Math.min(count - offset, this.maxRecordsPerChunk);
        const newId = this.nextChunkId++;
        const handle = await this.backend.open(this.chunkPath(newId));
        this.activeHandle = handle;
        this.activeChunkId = newId;

        const chunk: ChunkMeta = {
          id: newId,
          recordCount: take,
          minTs: interleaved[offset * 2],
          maxTs: interleaved[(offset + take - 1) * 2],
          byteSize: RAW_HEADER_BYTES + take * RAW_RECORD_BYTES,
        };
        await this.writePairs(handle, RAW_HEADER_BYTES, interleaved, offset, take);
        await this.writeChunkHeader(handle, chunk);
        this.chunks.push(chunk);
        this._recordCount += take;
        this._byteSize += chunk.byteSize;
        offset += take;
        manifestDirty = true;
        this.activeDirtyForManifest = false;
      } else {
        const take = Math.min(count - offset, space);
        const handle = await this.ensureActiveHandle(last.id);
        const pos = RAW_HEADER_BYTES + last.recordCount * RAW_RECORD_BYTES;
        await this.writePairs(handle, pos, interleaved, offset, take);
        last.recordCount += take;
        last.maxTs = interleaved[(offset + take - 1) * 2];
        const addBytes = take * RAW_RECORD_BYTES;
        last.byteSize += addBytes;
        await this.writeChunkHeader(handle, last);
        this._recordCount += take;
        this._byteSize += addBytes;
        offset += take;
        this.activeDirtyForManifest = true;
      }
    }

    if (manifestDirty) {
      await this.writeManifest();
    }
  }

  private findFirstChunkAtOrAfter(startMs: number): number {
    let lo = 0;
    let hi = this.chunks.length - 1;
    let idx = this.chunks.length;
    while (lo <= hi) {
      const mid = (lo + hi) >>> 1;
      if (this.chunks[mid].maxTs >= startMs) {
        idx = mid;
        hi = mid - 1;
      } else {
        lo = mid + 1;
      }
    }
    return idx;
  }

  async readRange(
    startMs: number,
    endMs: number,
    limit?: number,
    stripNaN = true
  ): Promise<{timestamps: Float64Array; values: Float64Array; length: number; truncated: boolean}> {
    if (!this.opened) await this.open();
    if (
      this.chunks.length === 0 ||
      endMs < this.chunks[0].minTs ||
      startMs > this.chunks[this.chunks.length - 1].maxTs
    ) {
      return {timestamps: new Float64Array(0), values: new Float64Array(0), length: 0, truncated: false};
    }

    if (limit === 0) {
      const hasAny = await this.hasMatchingRecord(startMs, endMs, stripNaN);
      return {timestamps: new Float64Array(0), values: new Float64Array(0), length: 0, truncated: hasAny};
    }

    const startChunkIdx = this.findFirstChunkAtOrAfter(startMs);
    if (startChunkIdx >= this.chunks.length || this.chunks[startChunkIdx].minTs > endMs) {
      return {timestamps: new Float64Array(0), values: new Float64Array(0), length: 0, truncated: false};
    }

    const tsParts: number[] = [];
    const valParts: number[] = [];
    let truncated = false;
    const hasLimit = limit !== undefined && limit >= 0;

    for (let ci = startChunkIdx; ci < this.chunks.length; ++ci) {
      const chunk = this.chunks[ci];
      if (chunk.minTs > endMs) break;
      if (chunk.maxTs < startMs || chunk.recordCount === 0) continue;

      const isActive = chunk.id === this.activeChunkId && this.activeHandle !== null;
      const handle = isActive ? this.activeHandle! : await this.backend.open(this.chunkPath(chunk.id));
      let pairs: Float64Array;
      try {
        pairs = await this.readChunkPairs(handle, chunk.recordCount);
      } finally {
        if (!isActive) await handle.close();
      }

      const actualRecords = pairs.length >>> 1;
      const [firstIdx, lastIdx] = findBoundsInPairs(pairs, actualRecords, startMs, endMs);
      if (lastIdx < firstIdx) continue;

      for (let i = firstIdx; i <= lastIdx; ++i) {
        const v = pairs[i * 2 + 1];
        if (stripNaN && Number.isNaN(v)) continue;
        if (hasLimit && tsParts.length >= limit!) {
          truncated = true;
          break;
        }
        tsParts.push(pairs[i * 2]);
        valParts.push(v);
      }
      if (truncated) break;
    }

    const len = tsParts.length;
    return {
      timestamps: Float64Array.from(tsParts),
      values: Float64Array.from(valParts),
      length: len,
      truncated,
    };
  }

  private async hasMatchingRecord(startMs: number, endMs: number, stripNaN: boolean): Promise<boolean> {
    const startChunkIdx = this.findFirstChunkAtOrAfter(startMs);
    for (let ci = startChunkIdx; ci < this.chunks.length; ++ci) {
      const chunk = this.chunks[ci];
      if (chunk.minTs > endMs) break;
      if (chunk.maxTs < startMs || chunk.recordCount === 0) continue;

      const isActive = chunk.id === this.activeChunkId && this.activeHandle !== null;
      const handle = isActive ? this.activeHandle! : await this.backend.open(this.chunkPath(chunk.id));
      let pairs: Float64Array;
      try {
        pairs = await this.readChunkPairs(handle, chunk.recordCount);
      } finally {
        if (!isActive) await handle.close();
      }
      const actualRecords = pairs.length >>> 1;
      const [firstIdx, lastIdx] = findBoundsInPairs(pairs, actualRecords, startMs, endMs);
      for (let i = firstIdx; i <= lastIdx; ++i) {
        if (!stripNaN || !Number.isNaN(pairs[i * 2 + 1])) return true;
      }
    }
    return false;
  }

  async readLastBefore(tsMs: number, inclusive = false): Promise<{ts: number; value: number} | null> {
    if (!this.opened) await this.open();
    if (this.chunks.length === 0) return null;

    for (let ci = this.chunks.length - 1; ci >= 0; --ci) {
      const chunk = this.chunks[ci];
      if (chunk.recordCount === 0) continue;
      if (inclusive ? chunk.minTs > tsMs : chunk.minTs >= tsMs) continue;

      const isActive = chunk.id === this.activeChunkId && this.activeHandle !== null;
      const handle = isActive ? this.activeHandle! : await this.backend.open(this.chunkPath(chunk.id));
      let pairs: Float64Array;
      try {
        pairs = await this.readChunkPairs(handle, chunk.recordCount);
      } finally {
        if (!isActive) await handle.close();
      }
      const actualRecords = pairs.length >>> 1;
      for (let i = actualRecords - 1; i >= 0; --i) {
        const recTs = pairs[i * 2];
        if (inclusive ? recTs <= tsMs : recTs < tsMs) {
          return {ts: recTs, value: pairs[i * 2 + 1]};
        }
      }
    }
    return null;
  }

  listChunks(): ReadonlyArray<StorageChunkInfo> {
    return this.chunks.map((c) => ({
      id: c.id,
      minKey: c.minTs,
      maxKey: c.maxTs,
      byteSize: c.byteSize,
      count: c.recordCount,
    }));
  }

  async dropChunks(chunkIds: ReadonlyArray<number>): Promise<void> {
    if (!this.opened) await this.open();
    if (chunkIds.length === 0 || this.chunks.length === 0) return;

    const dropSet = new Set(chunkIds);
    const remaining: ChunkMeta[] = [];
    let droppedAny = false;

    for (let i = 0; i < this.chunks.length; ++i) {
      const c = this.chunks[i];
      if (dropSet.has(c.id)) {
        droppedAny = true;
        if (c.id === this.activeChunkId && this.activeHandle) {
          await this.activeHandle.close();
          this.activeHandle = null;
          this.activeChunkId = -1;
        }
        await this.backend.remove(this.chunkPath(c.id));
      } else {
        remaining.push(c);
      }
    }

    if (!droppedAny) return;
    this.chunks = remaining;
    this.recomputeTotals();
    await this.writeManifest();
  }

  async compact(minTsKeep?: number, maxRecords?: number): Promise<void> {
    if (!this.opened) await this.open();
    if (this._recordCount === 0) return;

    let dropForMax = maxRecords !== undefined && maxRecords >= 0 ? Math.max(0, this._recordCount - maxRecords) : 0;
    const wholeDrops: number[] = [];

    for (let i = 0; i < this.chunks.length; ++i) {
      const c = this.chunks[i];
      const expiredByTime = minTsKeep !== undefined && c.maxTs < minTsKeep;
      const expiredByMax = dropForMax >= c.recordCount;
      if (expiredByTime || expiredByMax) {
        wholeDrops.push(c.id);
        dropForMax = Math.max(0, dropForMax - c.recordCount);
      } else {
        break;
      }
    }
    if (wholeDrops.length > 0) {
      await this.dropChunks(wholeDrops);
    }

    if (this.chunks.length === 0) return;
    const head = this.chunks[0];
    let dropInHead = Math.min(head.recordCount, dropForMax);

    if (minTsKeep !== undefined && head.minTs < minTsKeep) {
      const isActive = head.id === this.activeChunkId && this.activeHandle !== null;
      const handle = isActive ? this.activeHandle! : await this.backend.open(this.chunkPath(head.id));
      let pairs: Float64Array;
      try {
        pairs = await this.readChunkPairs(handle, head.recordCount);
      } finally {
        if (!isActive) await handle.close();
      }
      const actualRecords = pairs.length >>> 1;
      let firstKeep = actualRecords;
      for (let i = 0; i < actualRecords; ++i) {
        if (pairs[i * 2] >= minTsKeep) {
          firstKeep = i;
          break;
        }
      }
      dropInHead = Math.max(dropInHead, firstKeep);
    }

    if (dropInHead <= 0) return;
    if (dropInHead >= head.recordCount) {
      await this.dropChunks([head.id]);
      return;
    }

    const isActive = head.id === this.activeChunkId && this.activeHandle !== null;
    const handle = isActive ? this.activeHandle! : await this.backend.open(this.chunkPath(head.id));
    try {
      const keepCount = head.recordCount - dropInHead;
      const keepBytes = keepCount * RAW_RECORD_BYTES;
      const buf = new Uint8Array(new ArrayBuffer(keepBytes));
      await handle.read(buf, 0, keepBytes, RAW_HEADER_BYTES + dropInHead * RAW_RECORD_BYTES);
      await handle.write(buf, 0, keepBytes, RAW_HEADER_BYTES);
      const firstDv = new DataView(buf.buffer, buf.byteOffset, 8);
      head.recordCount = keepCount;
      head.minTs = firstDv.getFloat64(0, true);
      head.byteSize = RAW_HEADER_BYTES + keepBytes;
      await this.writeChunkHeader(handle, head);
      await handle.truncate(head.byteSize);
    } finally {
      if (!isActive) await handle.close();
    }
    this.recomputeTotals();
    await this.writeManifest();
  }

  async close(): Promise<void> {
    if (this.activeDirtyForManifest) {
      await this.writeManifest();
    }
    if (this.activeHandle) {
      await this.activeHandle.close();
      this.activeHandle = null;
      this.activeChunkId = -1;
    }
  }
}

export class ValueRawFile implements ValueRawStore {
  private readonly backend: StorageBackend;
  private readonly relPrefix: string;
  private readonly targetChunkBytes: number;

  private chunks: ChunkMeta[] = [];
  private nextChunkId = 1;
  private activeHandle: StorageHandle | null = null;
  private activeChunkId = -1;
  private activeDirtyForManifest = false;
  private _recordCount = 0;
  private _byteSize = 0;
  private opened = false;

  private readonly headerBuf = new ArrayBuffer(VAL_CHUNK_HEADER_BYTES);
  private readonly headerU8 = new Uint8Array(this.headerBuf);
  private readonly headerView = new DataView(this.headerBuf);

  constructor(backend: StorageBackend, relPrefix: string, targetChunkBytes = 65_536) {
    this.backend = backend;
    this.relPrefix = relPrefix;
    this.targetChunkBytes = Math.max(128, Math.floor(targetChunkBytes));
  }

  get recordCount(): number {
    return this._recordCount;
  }

  get byteSize(): number {
    return this._byteSize;
  }

  private get manifestPath(): string {
    return `${this.relPrefix}.manifest.json`;
  }

  private chunkPath(id: number): string {
    return `${this.relPrefix}_${id}.bin`;
  }

  async open(): Promise<void> {
    if (this.opened) return;
    const manifest = await this.backend.readJson<ValueRawManifest>(this.manifestPath);
    if (manifest) {
      if (manifest.version !== VAL_VERSION) {
        throw new Error(`Incompatible value raw manifest: ${this.manifestPath}`);
      }
      this.nextChunkId = Math.max(1, manifest.nextChunkId);
      this.chunks = manifest.chunks.map((c) => ({...c}));

      // Reconcile only the active (last) chunk from disk for crash safety.
      const last = this.chunks[this.chunks.length - 1];
      if (last) {
        const handle = await this.backend.open(this.chunkPath(last.id));
        const size = await handle.size();
        if (size >= VAL_CHUNK_HEADER_BYTES) {
          const readBytes = await handle.read(this.headerU8, 0, VAL_CHUNK_HEADER_BYTES, 0);
          if (
            readBytes < VAL_CHUNK_HEADER_BYTES ||
            this.headerView.getUint32(0, true) !== VAL_MAGIC ||
            this.headerView.getUint32(4, true) !== VAL_VERSION
          ) {
            throw new Error(`Corrupt value chunk header: ${this.chunkPath(last.id)}`);
          }
          const bodyLen = size - VAL_CHUNK_HEADER_BYTES;
          const bodyBuf = new ArrayBuffer(bodyLen);
          await handle.read(new Uint8Array(bodyBuf), 0, bodyLen, VAL_CHUNK_HEADER_BYTES);
          const dv = new DataView(bodyBuf);

          let pos = 0;
          let count = 0;
          let minTs = Number.NaN;
          let maxTs = Number.NaN;
          while (pos + VAL_RECORD_HEADER_BYTES <= bodyLen) {
            const recTs = dv.getFloat64(pos, true);
            const payloadLen = dv.getUint32(pos + 8, true);
            if (pos + VAL_RECORD_HEADER_BYTES + payloadLen > bodyLen) break;
            if (count === 0) minTs = recTs;
            maxTs = recTs;
            count++;
            pos += VAL_RECORD_HEADER_BYTES + payloadLen;
          }

          if (count > 0) {
            const validByteSize = VAL_CHUNK_HEADER_BYTES + pos;
            last.recordCount = count;
            last.minTs = minTs;
            last.maxTs = maxTs;
            last.byteSize = validByteSize;
            if (validByteSize < size) {
              await handle.truncate(validByteSize);
              await this.writeChunkHeader(handle, last);
            }
            this.activeHandle = handle;
            this.activeChunkId = last.id;
          } else {
            await handle.close();
            await this.backend.remove(this.chunkPath(last.id));
            this.chunks.pop();
          }
        } else {
          await handle.close();
          await this.backend.remove(this.chunkPath(last.id));
          this.chunks.pop();
        }
      }
    }

    this.recomputeTotals();
    this.activeDirtyForManifest = false;
    this.opened = true;
  }

  private recomputeTotals(): void {
    let totalRecs = 0;
    let totalBytes = 0;
    for (let i = 0; i < this.chunks.length; ++i) {
      totalRecs += this.chunks[i].recordCount;
      totalBytes += this.chunks[i].byteSize;
    }
    this._recordCount = totalRecs;
    this._byteSize = totalBytes;
  }

  private async writeManifest(): Promise<void> {
    const data: ValueRawManifest = {
      version: VAL_VERSION,
      targetChunkBytes: this.targetChunkBytes,
      nextChunkId: this.nextChunkId,
      chunks: this.chunks,
    };
    await this.backend.writeJsonAtomic(this.manifestPath, data);
    this.activeDirtyForManifest = false;
  }

  private async writeChunkHeader(handle: StorageHandle, chunk: ChunkMeta): Promise<void> {
    this.headerU8.fill(0);
    this.headerView.setUint32(0, VAL_MAGIC, true);
    this.headerView.setUint32(4, VAL_VERSION, true);
    this.headerView.setFloat64(8, chunk.recordCount, true);
    this.headerView.setFloat64(16, chunk.minTs, true);
    this.headerView.setFloat64(24, chunk.maxTs, true);
    await handle.write(this.headerU8, 0, VAL_CHUNK_HEADER_BYTES, 0);
  }

  private async ensureActiveHandle(chunkId: number): Promise<StorageHandle> {
    if (this.activeHandle && this.activeChunkId === chunkId) {
      return this.activeHandle;
    }
    if (this.activeHandle) {
      await this.activeHandle.close();
      this.activeHandle = null;
      this.activeChunkId = -1;
    }
    this.activeHandle = await this.backend.open(this.chunkPath(chunkId));
    this.activeChunkId = chunkId;
    return this.activeHandle;
  }

  async appendBatch(entries: ReadonlyArray<EncodedValueRecord>): Promise<void> {
    if (entries.length === 0) return;
    if (!this.opened) await this.open();

    const encodedChunks: Array<Uint8Array | null> = new Array(entries.length);
    const flagsArr = new Uint8Array(entries.length);
    const recSizes = new Uint32Array(entries.length);
    for (let i = 0; i < entries.length; ++i) {
      const entry = entries[i];
      if (!entry.isString && entry.payload === null) {
        flagsArr[i] = VALUE_FLAG_UNDEFINED;
        encodedChunks[i] = null;
        recSizes[i] = VAL_RECORD_HEADER_BYTES;
      } else {
        flagsArr[i] = entry.isString ? VALUE_FLAG_STRING : VALUE_FLAG_ENCODED;
        const chunk = textEncoder.encode(entry.payload ?? '');
        encodedChunks[i] = chunk;
        recSizes[i] = VAL_RECORD_HEADER_BYTES + chunk.byteLength;
      }
    }

    let offset = 0;
    let manifestDirty = false;

    while (offset < entries.length) {
      const last = this.chunks[this.chunks.length - 1];
      const canAppendToLast = last !== undefined && last.byteSize < this.targetChunkBytes;

      let end = offset;
      let batchBytes = 0;
      const baseBytes = canAppendToLast ? last.byteSize : VAL_CHUNK_HEADER_BYTES;
      while (end < entries.length) {
        const nextBytes = batchBytes + recSizes[end];
        if (end > offset && baseBytes + nextBytes > this.targetChunkBytes) {
          break;
        }
        batchBytes = nextBytes;
        end++;
        if (baseBytes + batchBytes >= this.targetChunkBytes) {
          break;
        }
      }

      const dataBuf = new ArrayBuffer(batchBytes);
      const dataU8 = new Uint8Array(dataBuf);
      const dataDv = new DataView(dataBuf);
      let localPos = 0;
      for (let i = offset; i < end; ++i) {
        const payload = encodedChunks[i];
        const payloadLen = payload ? payload.byteLength : 0;
        dataDv.setFloat64(localPos, entries[i].ts, true);
        dataDv.setUint32(localPos + 8, payloadLen, true);
        dataDv.setUint32(localPos + 12, flagsArr[i], true);
        if (payload && payloadLen > 0) {
          dataU8.set(payload, localPos + VAL_RECORD_HEADER_BYTES);
        }
        localPos += VAL_RECORD_HEADER_BYTES + payloadLen;
      }

      const takeCount = end - offset;
      if (canAppendToLast) {
        const handle = await this.ensureActiveHandle(last.id);
        await handle.write(dataU8, 0, batchBytes, last.byteSize);
        last.recordCount += takeCount;
        last.maxTs = entries[end - 1].ts;
        last.byteSize += batchBytes;
        await this.writeChunkHeader(handle, last);
        this._recordCount += takeCount;
        this._byteSize += batchBytes;
        this.activeDirtyForManifest = true;
      } else {
        if (this.activeHandle) {
          await this.activeHandle.close();
          this.activeHandle = null;
          this.activeChunkId = -1;
        }
        const newId = this.nextChunkId++;
        const handle = await this.backend.open(this.chunkPath(newId));
        this.activeHandle = handle;
        this.activeChunkId = newId;

        const chunk: ChunkMeta = {
          id: newId,
          recordCount: takeCount,
          minTs: entries[offset].ts,
          maxTs: entries[end - 1].ts,
          byteSize: VAL_CHUNK_HEADER_BYTES + batchBytes,
        };
        await handle.write(dataU8, 0, batchBytes, VAL_CHUNK_HEADER_BYTES);
        await this.writeChunkHeader(handle, chunk);
        this.chunks.push(chunk);
        this._recordCount += takeCount;
        this._byteSize += chunk.byteSize;
        manifestDirty = true;
        this.activeDirtyForManifest = false;
      }

      offset = end;
    }

    if (manifestDirty) {
      await this.writeManifest();
    }
  }

  private findFirstChunkAtOrAfter(startMs: number): number {
    let lo = 0;
    let hi = this.chunks.length - 1;
    let idx = this.chunks.length;
    while (lo <= hi) {
      const mid = (lo + hi) >>> 1;
      if (this.chunks[mid].maxTs >= startMs) {
        idx = mid;
        hi = mid - 1;
      } else {
        lo = mid + 1;
      }
    }
    return idx;
  }

  private findLastChunkAtOrBefore(endMs: number): number {
    let lo = 0;
    let hi = this.chunks.length - 1;
    let idx = -1;
    while (lo <= hi) {
      const mid = (lo + hi) >>> 1;
      if (this.chunks[mid].minTs <= endMs) {
        idx = mid;
        lo = mid + 1;
      } else {
        hi = mid - 1;
      }
    }
    return idx;
  }

  private async readChunkBody(chunk: ChunkMeta): Promise<{u8: Uint8Array; dv: DataView; bodyLen: number}> {
    const bodyLen = Math.max(0, chunk.byteSize - VAL_CHUNK_HEADER_BYTES);
    const buf = new ArrayBuffer(bodyLen);
    const u8 = new Uint8Array(buf);
    if (bodyLen > 0) {
      const isActive = chunk.id === this.activeChunkId && this.activeHandle !== null;
      const handle = isActive ? this.activeHandle! : await this.backend.open(this.chunkPath(chunk.id));
      try {
        await handle.read(u8, 0, bodyLen, VAL_CHUNK_HEADER_BYTES);
      } finally {
        if (!isActive) await handle.close();
      }
    }
    return {u8, dv: new DataView(buf), bodyLen};
  }

  private decodeRecordAt(u8: Uint8Array, dv: DataView, pos: number): {rec: EncodedValueRecord; nextPos: number} {
    const recTs = dv.getFloat64(pos, true);
    const payloadLen = dv.getUint32(pos + 8, true);
    const flags = dv.getUint32(pos + 12, true);
    const nextPos = pos + VAL_RECORD_HEADER_BYTES + payloadLen;
    if (flags === VALUE_FLAG_UNDEFINED) {
      return {rec: {ts: recTs, isString: false, payload: null}, nextPos};
    }
    const text = payloadLen > 0 ? textDecoder.decode(u8.subarray(pos + VAL_RECORD_HEADER_BYTES, nextPos)) : '';
    return {
      rec: {
        ts: recTs,
        isString: flags === VALUE_FLAG_STRING,
        payload: text,
      },
      nextPos,
    };
  }

  async readRange(
    startMs: number,
    endMs: number,
    limit?: number,
    order: 'asc' | 'desc' = 'asc'
  ): Promise<{records: EncodedValueRecord[]; truncated: boolean}> {
    if (!this.opened) await this.open();
    if (this.chunks.length === 0) return {records: [], truncated: false};

    const firstChunkIdx = this.findFirstChunkAtOrAfter(startMs);
    const lastChunkIdx = this.findLastChunkAtOrBefore(endMs);
    if (firstChunkIdx > lastChunkIdx || firstChunkIdx >= this.chunks.length || lastChunkIdx < 0) {
      return {records: [], truncated: false};
    }

    const hasLimit = limit !== undefined && limit >= 0;
    const records: EncodedValueRecord[] = [];
    let truncated = false;

    if (order === 'asc') {
      for (let ci = firstChunkIdx; ci <= lastChunkIdx; ++ci) {
        const chunk = this.chunks[ci];
        const {u8, dv, bodyLen} = await this.readChunkBody(chunk);
        let pos = 0;
        while (pos + VAL_RECORD_HEADER_BYTES <= bodyLen) {
          const recTs = dv.getFloat64(pos, true);
          const payloadLen = dv.getUint32(pos + 8, true);
          if (recTs > endMs) break;
          if (recTs >= startMs) {
            if (hasLimit && records.length >= limit!) {
              truncated = true;
              break;
            }
            const decoded = this.decodeRecordAt(u8, dv, pos);
            records.push(decoded.rec);
            pos = decoded.nextPos;
          } else {
            pos += VAL_RECORD_HEADER_BYTES + payloadLen;
          }
        }
        if (truncated) break;
      }
      return {records, truncated};
    }

    // Descending order: walk chunks backwards and matching offsets backwards.
    for (let ci = lastChunkIdx; ci >= firstChunkIdx; --ci) {
      const chunk = this.chunks[ci];
      const {u8, dv, bodyLen} = await this.readChunkBody(chunk);
      const matchOffsets: number[] = [];
      let pos = 0;
      while (pos + VAL_RECORD_HEADER_BYTES <= bodyLen) {
        const recTs = dv.getFloat64(pos, true);
        const payloadLen = dv.getUint32(pos + 8, true);
        if (recTs > endMs) break;
        if (recTs >= startMs) {
          matchOffsets.push(pos);
        }
        pos += VAL_RECORD_HEADER_BYTES + payloadLen;
      }
      for (let mi = matchOffsets.length - 1; mi >= 0; --mi) {
        if (hasLimit && records.length >= limit!) {
          truncated = true;
          break;
        }
        records.push(this.decodeRecordAt(u8, dv, matchOffsets[mi]).rec);
      }
      if (truncated) break;
    }

    return {records, truncated};
  }

  listChunks(): ReadonlyArray<StorageChunkInfo> {
    return this.chunks.map((c) => ({
      id: c.id,
      minKey: c.minTs,
      maxKey: c.maxTs,
      byteSize: c.byteSize,
      count: c.recordCount,
    }));
  }

  async dropChunks(chunkIds: ReadonlyArray<number>): Promise<void> {
    if (!this.opened) await this.open();
    if (chunkIds.length === 0 || this.chunks.length === 0) return;

    const dropSet = new Set(chunkIds);
    const remaining: ChunkMeta[] = [];
    let droppedAny = false;

    for (let i = 0; i < this.chunks.length; ++i) {
      const c = this.chunks[i];
      if (dropSet.has(c.id)) {
        droppedAny = true;
        if (c.id === this.activeChunkId && this.activeHandle) {
          await this.activeHandle.close();
          this.activeHandle = null;
          this.activeChunkId = -1;
        }
        await this.backend.remove(this.chunkPath(c.id));
      } else {
        remaining.push(c);
      }
    }

    if (!droppedAny) return;
    this.chunks = remaining;
    this.recomputeTotals();
    await this.writeManifest();
  }

  async compact(minTsKeep?: number, maxRecords?: number): Promise<void> {
    if (!this.opened) await this.open();
    if (this._recordCount === 0) return;

    let dropForMax = maxRecords !== undefined && maxRecords >= 0 ? Math.max(0, this._recordCount - maxRecords) : 0;
    const wholeDrops: number[] = [];

    for (let i = 0; i < this.chunks.length; ++i) {
      const c = this.chunks[i];
      const expiredByTime = minTsKeep !== undefined && c.maxTs < minTsKeep;
      const expiredByMax = dropForMax >= c.recordCount;
      if (expiredByTime || expiredByMax) {
        wholeDrops.push(c.id);
        dropForMax = Math.max(0, dropForMax - c.recordCount);
      } else {
        break;
      }
    }
    if (wholeDrops.length > 0) {
      await this.dropChunks(wholeDrops);
    }

    if (this.chunks.length === 0) return;
    const head = this.chunks[0];
    if (dropForMax <= 0 && (minTsKeep === undefined || head.minTs >= minTsKeep)) {
      return;
    }

    const {u8, dv, bodyLen} = await this.readChunkBody(head);
    let pos = 0;
    let skipped = 0;
    let newMinTs = Number.NaN;
    while (pos + VAL_RECORD_HEADER_BYTES <= bodyLen) {
      const recTs = dv.getFloat64(pos, true);
      const payloadLen = dv.getUint32(pos + 8, true);
      const needDropMax = skipped < dropForMax;
      const needDropTs = minTsKeep !== undefined && recTs < minTsKeep;
      if (needDropMax || needDropTs) {
        skipped++;
        pos += VAL_RECORD_HEADER_BYTES + payloadLen;
      } else {
        newMinTs = recTs;
        break;
      }
    }

    if (skipped <= 0) return;
    const keepCount = head.recordCount - skipped;
    if (keepCount <= 0 || pos >= bodyLen) {
      await this.dropChunks([head.id]);
      return;
    }

    const keepBody = u8.subarray(pos, bodyLen);
    const isActive = head.id === this.activeChunkId && this.activeHandle !== null;
    const handle = isActive ? this.activeHandle! : await this.backend.open(this.chunkPath(head.id));
    try {
      await handle.write(keepBody, 0, keepBody.byteLength, VAL_CHUNK_HEADER_BYTES);
      head.recordCount = keepCount;
      head.minTs = newMinTs;
      head.byteSize = VAL_CHUNK_HEADER_BYTES + keepBody.byteLength;
      await this.writeChunkHeader(handle, head);
      await handle.truncate(head.byteSize);
    } finally {
      if (!isActive) await handle.close();
    }
    this.recomputeTotals();
    await this.writeManifest();
  }

  async close(): Promise<void> {
    if (this.activeDirtyForManifest) {
      await this.writeManifest();
    }
    if (this.activeHandle) {
      await this.activeHandle.close();
      this.activeHandle = null;
      this.activeChunkId = -1;
    }
  }
}

function findBoundsInPairs(
  pairs: Float64Array,
  actualRecords: number,
  startMs: number,
  endMs: number
): [number, number] {
  let lo = 0;
  let hi = actualRecords - 1;
  let firstIdx = actualRecords;
  while (lo <= hi) {
    const mid = (lo + hi) >>> 1;
    if (pairs[mid * 2] >= startMs) {
      firstIdx = mid;
      hi = mid - 1;
    } else {
      lo = mid + 1;
    }
  }
  if (firstIdx >= actualRecords || pairs[firstIdx * 2] > endMs) {
    return [0, -1];
  }

  lo = firstIdx;
  hi = actualRecords - 1;
  let lastIdx = firstIdx - 1;
  while (lo <= hi) {
    const mid = (lo + hi) >>> 1;
    if (pairs[mid * 2] <= endMs) {
      lastIdx = mid;
      lo = mid + 1;
    } else {
      hi = mid - 1;
    }
  }
  return [firstIdx, lastIdx];
}
