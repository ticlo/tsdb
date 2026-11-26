import type {StorageBackend, StorageHandle} from './backend.ts';
import type {NumericRawStore, ValueRawStore} from './store.ts';
import type {EncodedValueRecord} from './types.ts';

const RAW_HEADER_BYTES = 32;
const RAW_RECORD_BYTES = 16; // [ts: f64, val: f64]
const RAW_MAGIC = 0x57524e54; // 'TNRW'
const SPARSE_STRIDE = 256;

const VAL_IDX_HEADER_BYTES = 16;
const VAL_IDX_ENTRY_BYTES = 16; // [ts: f64, offset: f64]
const VAL_MAGIC = 0x4c564e54; // 'TNVL'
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

export class NumericRawFile implements NumericRawStore {
  private readonly backend: StorageBackend;
  private readonly relPath: string;
  private handle: StorageHandle | null = null;
  recordCount = 0;

  private sparseTs: number[] = [];
  private minTs = Number.NaN;
  private maxTs = Number.NaN;

  private readonly headerBuf = new ArrayBuffer(RAW_HEADER_BYTES);
  private readonly headerU8 = new Uint8Array(this.headerBuf);
  private readonly headerView = new DataView(this.headerBuf);

  constructor(backend: StorageBackend, relPath: string) {
    this.backend = backend;
    this.relPath = relPath;
  }

  async open(): Promise<void> {
    if (this.handle) return;
    this.handle = await this.backend.open(this.relPath);
    const size = await this.handle.size();
    if (size < RAW_HEADER_BYTES) {
      this.recordCount = 0;
      this.sparseTs = [];
      this.minTs = Number.NaN;
      this.maxTs = Number.NaN;
      await this.writeHeader();
      return;
    }
    const readBytes = await this.handle.read(this.headerU8, 0, RAW_HEADER_BYTES, 0);
    if (readBytes < RAW_HEADER_BYTES || this.headerView.getUint32(0, true) !== RAW_MAGIC) {
      throw new Error(`Corrupt raw file header: ${this.relPath}`);
    }
    this.recordCount = this.headerView.getFloat64(8, true);
    const maxFromSize = Math.floor((size - RAW_HEADER_BYTES) / RAW_RECORD_BYTES);
    if (this.recordCount > maxFromSize) {
      this.recordCount = maxFromSize;
    }
    await this.rebuildSparseIndex();
  }

  private async writeHeader(): Promise<void> {
    this.headerU8.fill(0);
    this.headerView.setUint32(0, RAW_MAGIC, true);
    this.headerView.setUint32(4, 1, true);
    this.headerView.setFloat64(8, this.recordCount, true);
    await this.handle!.write(this.headerU8, 0, RAW_HEADER_BYTES, 0);
  }

  private async rebuildSparseIndex(): Promise<void> {
    this.sparseTs = [];
    if (this.recordCount <= 0) {
      this.minTs = Number.NaN;
      this.maxTs = Number.NaN;
      return;
    }
    const tmp = new ArrayBuffer(16);
    const u8 = new Uint8Array(tmp);
    const dv = new DataView(tmp);
    for (let idx = 0; idx < this.recordCount; idx += SPARSE_STRIDE) {
      await this.handle!.read(u8, 0, 8, RAW_HEADER_BYTES + idx * RAW_RECORD_BYTES);
      this.sparseTs.push(dv.getFloat64(0, true));
    }
    this.minTs = this.sparseTs[0];
    await this.handle!.read(u8, 0, 8, RAW_HEADER_BYTES + (this.recordCount - 1) * RAW_RECORD_BYTES);
    this.maxTs = dv.getFloat64(0, true);
  }

  private findSparseBlockStart(tsMs: number): number {
    const arr = this.sparseTs;
    let lo = 0;
    let hi = arr.length - 1;
    let blockIdx = 0;
    while (lo <= hi) {
      const mid = (lo + hi) >>> 1;
      if (arr[mid] <= tsMs) {
        blockIdx = mid;
        lo = mid + 1;
      } else {
        hi = mid - 1;
      }
    }
    return blockIdx * SPARSE_STRIDE;
  }

  private findSparseBlockEnd(tsMs: number): number {
    const arr = this.sparseTs;
    let lo = 0;
    let hi = arr.length - 1;
    let blockIdx = arr.length;
    while (lo <= hi) {
      const mid = (lo + hi) >>> 1;
      if (arr[mid] > tsMs) {
        blockIdx = mid;
        hi = mid - 1;
      } else {
        lo = mid + 1;
      }
    }
    return Math.min(this.recordCount, blockIdx * SPARSE_STRIDE);
  }

  async appendBatch(interleaved: Float64Array, count: number): Promise<void> {
    if (count <= 0) return;
    if (!this.handle) await this.open();

    const startIdx = this.recordCount;
    for (let i = 0; i < count; ++i) {
      const idx = startIdx + i;
      if (idx % SPARSE_STRIDE === 0) {
        this.sparseTs.push(interleaved[i * 2]);
      }
    }
    if (startIdx === 0) {
      this.minTs = interleaved[0];
    }
    this.maxTs = interleaved[(count - 1) * 2];

    const byteLen = count * RAW_RECORD_BYTES;
    const pos = RAW_HEADER_BYTES + startIdx * RAW_RECORD_BYTES;
    if (IS_LITTLE_ENDIAN) {
      const bytes = new Uint8Array(interleaved.buffer, interleaved.byteOffset, byteLen);
      await this.handle!.write(bytes, 0, byteLen, pos);
    } else {
      const scratch = new ArrayBuffer(byteLen);
      const dv = new DataView(scratch);
      for (let i = 0; i < count * 2; ++i) {
        dv.setFloat64(i * 8, interleaved[i], true);
      }
      await this.handle!.write(new Uint8Array(scratch), 0, byteLen, pos);
    }
    this.recordCount = startIdx + count;
    await this.writeHeader();
  }

  async readRange(
    startMs: number,
    endMs: number,
    limit?: number,
    stripNaN = true
  ): Promise<{timestamps: Float64Array; values: Float64Array; length: number; truncated: boolean}> {
    if (!this.handle) await this.open();
    if (this.recordCount === 0 || endMs < this.minTs || startMs > this.maxTs) {
      return {timestamps: new Float64Array(0), values: new Float64Array(0), length: 0, truncated: false};
    }

    const approxStart = this.findSparseBlockStart(startMs);
    const approxEnd = this.findSparseBlockEnd(endMs);
    const readCount = approxEnd - approxStart;
    if (readCount <= 0) {
      return {timestamps: new Float64Array(0), values: new Float64Array(0), length: 0, truncated: false};
    }

    const byteLen = readCount * RAW_RECORD_BYTES;
    const buf = new ArrayBuffer(byteLen);
    const bytesRead = await this.handle!.read(
      new Uint8Array(buf),
      0,
      byteLen,
      RAW_HEADER_BYTES + approxStart * RAW_RECORD_BYTES
    );
    const actualRecords = Math.floor(bytesRead / RAW_RECORD_BYTES);
    let pairs: Float64Array;
    if (IS_LITTLE_ENDIAN) {
      pairs = new Float64Array(buf, 0, actualRecords * 2);
    } else {
      const dv = new DataView(buf);
      pairs = new Float64Array(new ArrayBuffer(actualRecords * RAW_RECORD_BYTES));
      for (let i = 0; i < actualRecords * 2; ++i) {
        pairs[i] = dv.getFloat64(i * 8, true);
      }
    }

    // Binary search exact first >= startMs and last <= endMs inside pairs.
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
      return {timestamps: new Float64Array(0), values: new Float64Array(0), length: 0, truncated: false};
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

    let len = lastIdx - firstIdx + 1;
    let truncated = false;
    if (!stripNaN) {
      if (limit !== undefined && limit >= 0 && len > limit) {
        len = limit;
        truncated = true;
      }
      const timestamps = new Float64Array(len);
      const values = new Float64Array(len);
      for (let i = 0; i < len; ++i) {
        const base = (firstIdx + i) * 2;
        timestamps[i] = pairs[base];
        values[i] = pairs[base + 1];
      }
      return {timestamps, values, length: len, truncated};
    }

    let validCount = 0;
    for (let i = firstIdx; i <= lastIdx; ++i) {
      if (!Number.isNaN(pairs[i * 2 + 1])) validCount++;
    }
    if (limit !== undefined && limit >= 0 && validCount > limit) {
      validCount = limit;
      truncated = true;
    }
    const timestamps = new Float64Array(validCount);
    const values = new Float64Array(validCount);
    let pos = 0;
    for (let i = firstIdx; i <= lastIdx && pos < validCount; ++i) {
      const v = pairs[i * 2 + 1];
      if (!Number.isNaN(v)) {
        timestamps[pos] = pairs[i * 2];
        values[pos] = v;
        pos++;
      }
    }
    return {timestamps, values, length: validCount, truncated};
  }

  async readLastBefore(tsMs: number, inclusive = false): Promise<{ts: number; value: number} | null> {
    if (!this.handle) await this.open();
    if (this.recordCount === 0) return null;
    const cmpLimit = inclusive ? tsMs : tsMs - 1;
    if (cmpLimit < this.minTs) return null;

    const approxStart = this.findSparseBlockStart(cmpLimit);
    const readCount = Math.min(SPARSE_STRIDE, this.recordCount - approxStart);
    if (readCount <= 0) return null;

    const byteLen = readCount * RAW_RECORD_BYTES;
    const buf = new ArrayBuffer(byteLen);
    await this.handle!.read(new Uint8Array(buf), 0, byteLen, RAW_HEADER_BYTES + approxStart * RAW_RECORD_BYTES);
    const dv = new DataView(buf);
    for (let i = readCount - 1; i >= 0; --i) {
      const recTs = dv.getFloat64(i * RAW_RECORD_BYTES, true);
      if (inclusive ? recTs <= tsMs : recTs < tsMs) {
        return {ts: recTs, value: dv.getFloat64(i * RAW_RECORD_BYTES + 8, true)};
      }
    }
    return null;
  }

  async compact(minTsKeep?: number, maxRecords?: number): Promise<void> {
    if (!this.handle) await this.open();
    if (this.recordCount === 0) return;

    let dropCount = 0;
    if (maxRecords !== undefined && maxRecords >= 0 && this.recordCount > maxRecords) {
      dropCount = Math.max(dropCount, this.recordCount - maxRecords);
    }
    if (minTsKeep !== undefined && this.minTs < minTsKeep) {
      const blockStart = this.findSparseBlockStart(minTsKeep);
      const readCount = Math.min(SPARSE_STRIDE, this.recordCount - blockStart);
      const byteLen = readCount * RAW_RECORD_BYTES;
      const buf = new ArrayBuffer(byteLen);
      await this.handle!.read(new Uint8Array(buf), 0, byteLen, RAW_HEADER_BYTES + blockStart * RAW_RECORD_BYTES);
      const dv = new DataView(buf);
      let firstKeep = blockStart + readCount;
      for (let i = 0; i < readCount; ++i) {
        if (dv.getFloat64(i * RAW_RECORD_BYTES, true) >= minTsKeep) {
          firstKeep = blockStart + i;
          break;
        }
      }
      dropCount = Math.max(dropCount, firstKeep);
    }
    if (dropCount <= 0) return;
    if (dropCount >= this.recordCount) {
      this.recordCount = 0;
      this.sparseTs = [];
      this.minTs = Number.NaN;
      this.maxTs = Number.NaN;
      await this.writeHeader();
      await this.handle!.truncate(RAW_HEADER_BYTES);
      return;
    }
    const keepCount = this.recordCount - dropCount;
    const keepBytes = keepCount * RAW_RECORD_BYTES;
    const buf = new Uint8Array(new ArrayBuffer(keepBytes));
    await this.handle!.read(buf, 0, keepBytes, RAW_HEADER_BYTES + dropCount * RAW_RECORD_BYTES);
    await this.handle!.write(buf, 0, keepBytes, RAW_HEADER_BYTES);
    this.recordCount = keepCount;
    await this.writeHeader();
    await this.handle!.truncate(RAW_HEADER_BYTES + keepBytes);
    await this.rebuildSparseIndex();
  }

  async close(): Promise<void> {
    if (this.handle) {
      await this.handle.close();
      this.handle = null;
    }
  }
}

export class ValueRawFile implements ValueRawStore {
  private readonly backend: StorageBackend;
  private readonly dataPath: string;
  private readonly idxPath: string;
  private dataHandle: StorageHandle | null = null;
  private idxHandle: StorageHandle | null = null;

  recordCount = 0;
  private dataBytes = 0;
  private idxTimestamps: number[] = [];
  private idxOffsets: number[] = [];

  constructor(backend: StorageBackend, dataPath: string, idxPath: string) {
    this.backend = backend;
    this.dataPath = dataPath;
    this.idxPath = idxPath;
  }

  async open(): Promise<void> {
    if (this.dataHandle && this.idxHandle) return;
    this.dataHandle = await this.backend.open(this.dataPath);
    this.idxHandle = await this.backend.open(this.idxPath);
    this.dataBytes = await this.dataHandle.size();
    const idxSize = await this.idxHandle.size();
    if (idxSize < VAL_IDX_HEADER_BYTES) {
      this.recordCount = 0;
      this.idxTimestamps = [];
      this.idxOffsets = [];
      await this.writeIdxHeader();
      return;
    }
    const headerBuf = new ArrayBuffer(VAL_IDX_HEADER_BYTES);
    const dv = new DataView(headerBuf);
    await this.idxHandle.read(new Uint8Array(headerBuf), 0, VAL_IDX_HEADER_BYTES, 0);
    if (dv.getUint32(0, true) !== VAL_MAGIC) {
      throw new Error(`Corrupt value index header: ${this.idxPath}`);
    }
    this.recordCount = Math.min(
      dv.getFloat64(8, true),
      Math.floor((idxSize - VAL_IDX_HEADER_BYTES) / VAL_IDX_ENTRY_BYTES)
    );
    this.idxTimestamps = new Array(this.recordCount);
    this.idxOffsets = new Array(this.recordCount);
    if (this.recordCount > 0) {
      const entriesLen = this.recordCount * VAL_IDX_ENTRY_BYTES;
      const entriesBuf = new ArrayBuffer(entriesLen);
      await this.idxHandle.read(new Uint8Array(entriesBuf), 0, entriesLen, VAL_IDX_HEADER_BYTES);
      const edv = new DataView(entriesBuf);
      for (let i = 0; i < this.recordCount; ++i) {
        this.idxTimestamps[i] = edv.getFloat64(i * VAL_IDX_ENTRY_BYTES, true);
        this.idxOffsets[i] = edv.getFloat64(i * VAL_IDX_ENTRY_BYTES + 8, true);
      }
    }
  }

  private async writeIdxHeader(): Promise<void> {
    const buf = new ArrayBuffer(VAL_IDX_HEADER_BYTES);
    const dv = new DataView(buf);
    dv.setUint32(0, VAL_MAGIC, true);
    dv.setUint32(4, 1, true);
    dv.setFloat64(8, this.recordCount, true);
    await this.idxHandle!.write(new Uint8Array(buf), 0, VAL_IDX_HEADER_BYTES, 0);
  }

  async appendBatch(entries: ReadonlyArray<EncodedValueRecord>): Promise<void> {
    if (entries.length === 0) return;
    if (!this.dataHandle || !this.idxHandle) await this.open();

    const encodedChunks: Array<Uint8Array | null> = new Array(entries.length);
    const flagsArr = new Uint8Array(entries.length);
    let totalDataBytes = 0;
    for (let i = 0; i < entries.length; ++i) {
      const entry = entries[i];
      if (!entry.isString && entry.payload === null) {
        flagsArr[i] = VALUE_FLAG_UNDEFINED;
        encodedChunks[i] = null;
        totalDataBytes += VAL_RECORD_HEADER_BYTES;
      } else {
        flagsArr[i] = entry.isString ? VALUE_FLAG_STRING : VALUE_FLAG_ENCODED;
        const chunk = textEncoder.encode(entry.payload ?? '');
        encodedChunks[i] = chunk;
        totalDataBytes += VAL_RECORD_HEADER_BYTES + chunk.byteLength;
      }
    }

    const dataBuf = new ArrayBuffer(totalDataBytes);
    const dataU8 = new Uint8Array(dataBuf);
    const dataDv = new DataView(dataBuf);

    const idxBuf = new ArrayBuffer(entries.length * VAL_IDX_ENTRY_BYTES);
    const idxDv = new DataView(idxBuf);

    let localPos = 0;
    const baseDataPos = this.dataBytes;
    for (let i = 0; i < entries.length; ++i) {
      const {ts} = entries[i];
      const payload = encodedChunks[i];
      const payloadLen = payload ? payload.byteLength : 0;
      const recordOffset = baseDataPos + localPos;
      dataDv.setFloat64(localPos, ts, true);
      dataDv.setUint32(localPos + 8, payloadLen, true);
      dataDv.setUint32(localPos + 12, flagsArr[i], true);
      if (payload && payloadLen > 0) {
        dataU8.set(payload, localPos + VAL_RECORD_HEADER_BYTES);
      }
      localPos += VAL_RECORD_HEADER_BYTES + payloadLen;

      idxDv.setFloat64(i * VAL_IDX_ENTRY_BYTES, ts, true);
      idxDv.setFloat64(i * VAL_IDX_ENTRY_BYTES + 8, recordOffset, true);
      this.idxTimestamps.push(ts);
      this.idxOffsets.push(recordOffset);
    }

    await this.dataHandle!.write(dataU8, 0, totalDataBytes, baseDataPos);
    await this.idxHandle!.write(
      new Uint8Array(idxBuf),
      0,
      entries.length * VAL_IDX_ENTRY_BYTES,
      VAL_IDX_HEADER_BYTES + this.recordCount * VAL_IDX_ENTRY_BYTES
    );

    this.dataBytes = baseDataPos + totalDataBytes;
    this.recordCount += entries.length;
    await this.writeIdxHeader();
  }

  async readRange(
    startMs: number,
    endMs: number,
    limit?: number,
    order: 'asc' | 'desc' = 'asc'
  ): Promise<{records: EncodedValueRecord[]; truncated: boolean}> {
    if (!this.dataHandle || !this.idxHandle) await this.open();
    if (this.recordCount === 0) return {records: [], truncated: false};

    const tsArr = this.idxTimestamps;
    let lo = 0;
    let hi = tsArr.length - 1;
    let firstIdx = tsArr.length;
    while (lo <= hi) {
      const mid = (lo + hi) >>> 1;
      if (tsArr[mid] >= startMs) {
        firstIdx = mid;
        hi = mid - 1;
      } else {
        lo = mid + 1;
      }
    }
    if (firstIdx >= tsArr.length || tsArr[firstIdx] > endMs) {
      return {records: [], truncated: false};
    }

    lo = firstIdx;
    hi = tsArr.length - 1;
    let lastIdx = firstIdx - 1;
    while (lo <= hi) {
      const mid = (lo + hi) >>> 1;
      if (tsArr[mid] <= endMs) {
        lastIdx = mid;
        lo = mid + 1;
      } else {
        hi = mid - 1;
      }
    }

    const total = lastIdx - firstIdx + 1;
    let truncated = false;
    let readStart = firstIdx;
    let readEnd = lastIdx;
    if (limit !== undefined && limit >= 0 && total > limit) {
      truncated = true;
      if (order === 'desc') {
        readStart = lastIdx - limit + 1;
      } else {
        readEnd = firstIdx + limit - 1;
      }
    }
    if (readEnd < readStart) return {records: [], truncated};

    const startByte = this.idxOffsets[readStart];
    const endByte = readEnd + 1 < this.recordCount ? this.idxOffsets[readEnd + 1] : this.dataBytes;
    const totalBytes = endByte - startByte;
    if (totalBytes <= 0) return {records: [], truncated};

    const buf = new ArrayBuffer(totalBytes);
    const u8 = new Uint8Array(buf);
    const dv = new DataView(buf);
    await this.dataHandle!.read(u8, 0, totalBytes, startByte);

    const records: EncodedValueRecord[] = new Array(readEnd - readStart + 1);
    let pos = 0;
    let outIdx = 0;
    while (pos < totalBytes && outIdx < records.length) {
      const recTs = dv.getFloat64(pos, true);
      const payloadLen = dv.getUint32(pos + 8, true);
      const flags = dv.getUint32(pos + 12, true);
      if (flags === VALUE_FLAG_UNDEFINED) {
        records[outIdx++] = {ts: recTs, isString: false, payload: null};
      } else {
        const text =
          payloadLen > 0
            ? textDecoder.decode(u8.subarray(pos + VAL_RECORD_HEADER_BYTES, pos + VAL_RECORD_HEADER_BYTES + payloadLen))
            : '';
        records[outIdx++] = {
          ts: recTs,
          isString: flags === VALUE_FLAG_STRING,
          payload: text,
        };
      }
      pos += VAL_RECORD_HEADER_BYTES + payloadLen;
    }
    if (outIdx < records.length) records.length = outIdx;
    if (order === 'desc') records.reverse();
    return {records, truncated};
  }

  async close(): Promise<void> {
    if (this.dataHandle) {
      await this.dataHandle.close();
      this.dataHandle = null;
    }
    if (this.idxHandle) {
      await this.idxHandle.close();
      this.idxHandle = null;
    }
  }
}
