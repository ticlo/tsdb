import fs from 'node:fs/promises';
import path from 'node:path';

export interface StorageHandle {
  read(buffer: Uint8Array, offset: number, length: number, position: number): Promise<number>;
  write(buffer: Uint8Array, offset: number, length: number, position: number): Promise<number>;
  size(): Promise<number>;
  truncate(length: number): Promise<void>;
  sync(): Promise<void>;
  close(): Promise<void>;
}

export interface StorageBackend {
  ensureDir(relPath: string): Promise<void>;
  open(relPath: string): Promise<StorageHandle>;
  readJson<T>(relPath: string): Promise<T | null>;
  writeJsonAtomic(relPath: string, data: unknown): Promise<void>;
  remove(relPath: string): Promise<void>;
  removeDir(relPath: string): Promise<void>;
  exists(relPath: string): Promise<boolean>;
}

class NodeFileHandle implements StorageHandle {
  private handle: fs.FileHandle;

  constructor(handle: fs.FileHandle) {
    this.handle = handle;
  }

  async read(buffer: Uint8Array, offset: number, length: number, position: number): Promise<number> {
    let total = 0;
    while (total < length) {
      const res = await this.handle.read(buffer, offset + total, length - total, position + total);
      if (res.bytesRead === 0) break;
      total += res.bytesRead;
    }
    return total;
  }

  async write(buffer: Uint8Array, offset: number, length: number, position: number): Promise<number> {
    let total = 0;
    while (total < length) {
      const res = await this.handle.write(buffer, offset + total, length - total, position + total);
      if (res.bytesWritten === 0) break;
      total += res.bytesWritten;
    }
    return total;
  }

  async size(): Promise<number> {
    const stat = await this.handle.stat();
    return stat.size;
  }

  async truncate(length: number): Promise<void> {
    await this.handle.truncate(length);
  }

  async sync(): Promise<void> {
    await this.handle.datasync();
  }

  async close(): Promise<void> {
    await this.handle.close();
  }
}

export class NodeFileBackend implements StorageBackend {
  private readonly rootDir: string;

  constructor(rootDir: string) {
    this.rootDir = path.resolve(rootDir);
  }

  private resolveSafe(relPath: string): string {
    const normalized = relPath ? path.resolve(this.rootDir, relPath) : this.rootDir;
    if (normalized !== this.rootDir && !normalized.startsWith(`${this.rootDir}${path.sep}`)) {
      throw new Error(`Invalid storage path: ${relPath}`);
    }
    return normalized;
  }

  async ensureDir(relPath: string): Promise<void> {
    await fs.mkdir(this.resolveSafe(relPath), {recursive: true});
  }

  async open(relPath: string): Promise<StorageHandle> {
    const fullPath = this.resolveSafe(relPath);
    await fs.mkdir(path.dirname(fullPath), {recursive: true});
    try {
      const handle = await fs.open(fullPath, 'r+');
      return new NodeFileHandle(handle);
    } catch (err: unknown) {
      if ((err as {code?: string})?.code === 'ENOENT') {
        const handle = await fs.open(fullPath, 'w+');
        return new NodeFileHandle(handle);
      }
      throw err;
    }
  }

  async readJson<T>(relPath: string): Promise<T | null> {
    try {
      const text = await fs.readFile(this.resolveSafe(relPath), 'utf8');
      return JSON.parse(text) as T;
    } catch (err: unknown) {
      if ((err as {code?: string})?.code === 'ENOENT') return null;
      throw err;
    }
  }

  async writeJsonAtomic(relPath: string, data: unknown): Promise<void> {
    const fullPath = this.resolveSafe(relPath);
    await fs.mkdir(path.dirname(fullPath), {recursive: true});
    const tmpPath = `${fullPath}.tmp-${process.pid}-${Math.random().toString(36).slice(2, 8)}`;
    await fs.writeFile(tmpPath, JSON.stringify(data), 'utf8');
    await fs.rename(tmpPath, fullPath);
  }

  async remove(relPath: string): Promise<void> {
    await fs.rm(this.resolveSafe(relPath), {force: true});
  }

  async removeDir(relPath: string): Promise<void> {
    await fs.rm(this.resolveSafe(relPath), {recursive: true, force: true});
  }

  async exists(relPath: string): Promise<boolean> {
    try {
      await fs.access(this.resolveSafe(relPath));
      return true;
    } catch {
      return false;
    }
  }
}

class MemoryFileBuffer {
  buf = new Uint8Array(0);
  len = 0;

  ensureCapacity(required: number) {
    if (required <= this.buf.byteLength) return;
    let nextCap = Math.max(256, this.buf.byteLength);
    while (nextCap < required) nextCap *= 2;
    const next = new Uint8Array(nextCap);
    if (this.len > 0) {
      next.set(this.buf.subarray(0, this.len));
    }
    this.buf = next;
  }
}

class MemoryFileHandle implements StorageHandle {
  private readonly file: MemoryFileBuffer;

  constructor(file: MemoryFileBuffer) {
    this.file = file;
  }

  async read(buffer: Uint8Array, offset: number, length: number, position: number): Promise<number> {
    if (position >= this.file.len || length <= 0) return 0;
    const available = Math.min(length, this.file.len - position);
    buffer.set(this.file.buf.subarray(position, position + available), offset);
    return available;
  }

  async write(buffer: Uint8Array, offset: number, length: number, position: number): Promise<number> {
    if (length <= 0) return 0;
    const end = position + length;
    this.file.ensureCapacity(end);
    this.file.buf.set(buffer.subarray(offset, offset + length), position);
    if (end > this.file.len) {
      this.file.len = end;
    }
    return length;
  }

  async size(): Promise<number> {
    return this.file.len;
  }

  async truncate(length: number): Promise<void> {
    if (length < this.file.len) {
      this.file.len = length;
    } else if (length > this.file.len) {
      this.file.ensureCapacity(length);
      this.file.buf.fill(0, this.file.len, length);
      this.file.len = length;
    }
  }

  async sync(): Promise<void> {}

  async close(): Promise<void> {}
}

export class MemoryBackend implements StorageBackend {
  private readonly files = new Map<string, MemoryFileBuffer>();
  private readonly jsons = new Map<string, string>();
  private readonly dirs = new Set<string>();

  async ensureDir(relPath: string): Promise<void> {
    this.dirs.add(relPath);
  }

  async open(relPath: string): Promise<StorageHandle> {
    let file = this.files.get(relPath);
    if (!file) {
      file = new MemoryFileBuffer();
      this.files.set(relPath, file);
    }
    return new MemoryFileHandle(file);
  }

  async readJson<T>(relPath: string): Promise<T | null> {
    const raw = this.jsons.get(relPath);
    if (raw === undefined) return null;
    return JSON.parse(raw) as T;
  }

  async writeJsonAtomic(relPath: string, data: unknown): Promise<void> {
    this.jsons.set(relPath, JSON.stringify(data));
  }

  async remove(relPath: string): Promise<void> {
    this.files.delete(relPath);
    this.jsons.delete(relPath);
  }

  async removeDir(relPath: string): Promise<void> {
    const prefix = relPath ? `${relPath}/` : '';
    for (const key of this.files.keys()) {
      if (key === relPath || key.startsWith(prefix)) this.files.delete(key);
    }
    for (const key of this.jsons.keys()) {
      if (key === relPath || key.startsWith(prefix)) this.jsons.delete(key);
    }
    for (const dir of this.dirs) {
      if (dir === relPath || dir.startsWith(prefix)) this.dirs.delete(dir);
    }
  }

  async exists(relPath: string): Promise<boolean> {
    return this.files.has(relPath) || this.jsons.has(relPath) || this.dirs.has(relPath);
  }
}
