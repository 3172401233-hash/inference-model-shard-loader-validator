import { createHash } from 'node:crypto';
import { MmapError, ISSUE_CODES } from './errors.js';

let fakeMmapSeq = 0;

/**
 * 生成确定性的权重字节：同一种子永远得到同一内容，便于摘要断言与复现。
 * 不访问 GPU、不依赖原生 mmap；只是用 Buffer 模拟一段可映射内存。
 */
export function makeWeightBytes(seed, size = 256) {
  const block = createHash('sha256').update(String(seed)).digest();
  const out = Buffer.alloc(size);
  for (let i = 0; i < size; i += 1) out[i] = block[i % block.length];
  return out;
}

function clipRanges(ranges, total) {
  const clipped = [];
  for (const range of ranges) {
    const offset = Math.max(0, Math.trunc(range.offset));
    const end = Math.min(total > 0 ? total : Number.MAX_SAFE_INTEGER, offset + Math.max(0, Math.trunc(range.length)));
    if (end > offset) clipped.push({ offset, length: end - offset, end });
  }
  clipped.sort((a, b) => a.offset - b.offset);
  return clipped;
}

function mergeRanges(ranges) {
  const merged = [];
  for (const range of ranges) {
    const last = merged[merged.length - 1];
    if (last && range.offset <= last.end) {
      last.end = Math.max(last.end, range.end);
      last.length = last.end - last.offset;
    } else {
      merged.push({ ...range });
    }
  }
  return merged;
}

/**
 * 计算 mmap 对 [0, expectedSize) 的覆盖情况。
 * 支持三种输入：
 *  - 真实/模拟 mmap 对象：{ id, size, closed, read?, close? }
 *  - 前缀部分映射：{ mappedBytes: 2048, size: 4096 }
 *  - 稀疏区间映射：{ ranges: [{ offset, length }], size: 4096 }
 */
export function getMmapCoverage(mmap, expectedSize) {
  const total = Math.max(0, Number(expectedSize ?? mmap?.size ?? mmap?.length ?? 0) || 0);
  if (!mmap || typeof mmap !== 'object') {
    return { available: false, closed: false, complete: false, mappedBytes: 0, coverage: total === 0 ? 1 : 0, total, ranges: [] };
  }
  if (mmap.closed === true) {
    return { available: true, closed: true, complete: false, mappedBytes: 0, coverage: 0, total, ranges: [] };
  }

  let rawRanges;
  if (Array.isArray(mmap.ranges) && mmap.ranges.length > 0) {
    rawRanges = mmap.ranges
      .map((range) => ({ offset: Number(range.offset ?? 0), length: Number(range.length ?? range.size ?? 0) }))
      .filter((range) => Number.isFinite(range.offset) && Number.isFinite(range.length) && range.length > 0);
  } else {
    const mapped = mmap.mappedBytes != null
      ? Number(mmap.mappedBytes)
      : mmap.mappedLength != null
        ? Number(mmap.mappedLength)
        : mmap.length != null
          ? Number(mmap.length)
          : total;
    const length = Number.isFinite(mapped) ? Math.max(0, mapped) : 0;
    rawRanges = [{ offset: 0, length }];
  }

  const clipped = clipRanges(rawRanges, total);
  const merged = mergeRanges(clipped);
  const mappedBytes = merged.reduce((sum, range) => sum + range.length, 0);
  let complete = total === 0 ? merged.length > 0 : false;
  if (total > 0 && merged.length > 0 && merged[0].offset === 0) {
    let cursor = 0;
    for (const range of merged) {
      if (range.offset > cursor) break;
      cursor = Math.max(cursor, range.end);
      if (cursor >= total) {
        complete = true;
        break;
      }
    }
  }

  return {
    available: true,
    closed: false,
    complete,
    mappedBytes,
    coverage: total > 0 ? Math.min(1, mappedBytes / total) : complete ? 1 : 0,
    total,
    ranges: merged.map(({ offset, length }) => ({ offset, length })),
  };
}

/** 对完整映射计算摘要；部分映射或元数据-only 描述返回 null（由完整性检查先行拦截）。 */
export function hashMmap(mmap, algorithm = 'sha256') {
  if (!mmap || typeof mmap !== 'object') return null;
  if (typeof mmap.digest === 'function') {
    try {
      return String(mmap.digest(algorithm));
    } catch (error) {
      if (error instanceof MmapError) return null;
      throw error;
    }
  }
  const coverage = getMmapCoverage(mmap);
  if (!coverage.complete) return null;
  const backing = mmap.buffer ?? mmap.bytes ?? mmap.content;
  if (backing && (Buffer.isBuffer(backing) || backing instanceof Uint8Array)) {
    return createHash(algorithm).update(backing).digest('hex');
  }
  if (typeof mmap.read === 'function') {
    return createHash(algorithm).update(mmap.read(0, coverage.total)).digest('hex');
  }
  return null;
}

/**
 * 测试/模拟用 mmap：背后是一块确定性 Buffer，可模拟前缀部分映射、稀疏区间、
 * 关闭与越界读取。生产环境可传入实现相同接口的真实 mmap 适配对象。
 */
export class FakeMmap {
  constructor(options = {}) {
    const { id, size, bytes, mappedBytes, ranges, closed = false, fill = 0 } = options;
    this.id = id ?? `fake-mmap-${++fakeMmapSeq}`;

    if (bytes != null) {
      this.buffer = Buffer.isBuffer(bytes) ? bytes : Buffer.from(bytes);
      this.size = Number(size ?? this.buffer.length);
      if (size != null && Number(size) !== this.buffer.length) {
        throw new MmapError(ISSUE_CODES.SIZE_MISMATCH,
          `mmap ${this.id} 的 size=${size} 与字节长度 ${this.buffer.length} 不一致`,
          { expected: Number(size), actual: this.buffer.length });
      }
    } else {
      this.size = Number(size ?? 0);
      this.buffer = Buffer.alloc(this.size, 0);
      if (typeof fill === 'function') {
        for (let i = 0; i < this.size; i += 1) this.buffer[i] = fill(i);
      } else if (fill) {
        this.buffer.fill(fill);
      }
    }

    this._explicitRanges = Array.isArray(ranges)
      ? ranges.map((range) => ({ offset: Number(range.offset ?? 0), length: Number(range.length ?? range.size ?? 0) }))
      : null;
    this._mappedBytes = mappedBytes == null ? null : Number(mappedBytes);
    this.closed = Boolean(closed);
  }

  get length() {
    return this.size;
  }

  get mappedBytes() {
    if (this._explicitRanges) return this._explicitRanges.reduce((sum, r) => sum + r.length, 0);
    return this._mappedBytes ?? this.size;
  }

  get ranges() {
    return this._explicitRanges ?? undefined;
  }

  coverage(expectedSize = this.size) {
    return getMmapCoverage(this, expectedSize);
  }

  isComplete(expectedSize = this.size) {
    return getMmapCoverage(this, expectedSize).complete;
  }

  read(offset, length) {
    if (this.closed) {
      throw new MmapError(ISSUE_CODES.MMAP_CLOSED, `mmap ${this.id} 已关闭，无法读取`);
    }
    const start = Number(offset);
    const end = start + Number(length);
    const coverage = getMmapCoverage(this, this.size);
    const inside = coverage.ranges.some((range) => start >= range.offset && end <= range.offset + range.length);
    if (!inside) {
      throw new MmapError(ISSUE_CODES.MMAP_READ_OUTSIDE_MAPPED_RANGE,
        `mmap ${this.id} 读取区间 [${start}, ${end}) 超出已映射范围`, { offset: start, length });
    }
    return Buffer.from(this.buffer.subarray(start, end));
  }

  digest(algorithm = 'sha256') {
    const coverage = getMmapCoverage(this, this.size);
    if (this.closed) {
      throw new MmapError(ISSUE_CODES.MMAP_CLOSED, `mmap ${this.id} 已关闭，无法计算摘要`);
    }
    if (!coverage.complete) {
      throw new MmapError(ISSUE_CODES.PARTIAL_MMAP,
        `mmap ${this.id} 仅映射 ${coverage.mappedBytes}/${this.size} 字节，不能计算完整摘要`);
    }
    return createHash(algorithm).update(this.buffer).digest('hex');
  }

  close() {
    this.closed = true;
    this.buffer = null;
  }
}
