import { createHash } from 'node:crypto';
import { InvalidScenarioError } from './errors.js';

export function toNumber(value, fallback = 0) {
  const n = Number(value);
  return Number.isFinite(n) ? n : fallback;
}

export function optionalNumber(value) {
  if (value == null || value === '') return null;
  const n = Number(value);
  return Number.isFinite(n) ? n : null;
}

export function toText(value) {
  return value == null ? null : String(value);
}

/** 稳定指纹：只依赖数据内容，不含时间/随机量，保证同一 scenario 多次分析结果一致。 */
export function stableFingerprint(value) {
  return createHash('sha256').update(JSON.stringify(value)).digest('hex').slice(0, 16);
}

/** 把指针/引用的多种写法归一为 { generationId, digest, shardId }。 */
export function parseRef(ref) {
  if (ref == null) return null;
  if (typeof ref === 'string' || typeof ref === 'number' || typeof ref === 'bigint') {
    return { generationId: String(ref), digest: null, shardId: null };
  }
  if (typeof ref === 'object') {
    return {
      generationId: toText(ref.generationId ?? ref.genId ?? ref.generation ?? ref.gen ?? ref.id),
      digest: toText(ref.digest ?? ref.hash ?? ref.checksum ?? ref.digestHex),
      shardId: toText(ref.shardId ?? ref.shard ?? ref.shardRef),
    };
  }
  return null;
}

function normalizeRecord(record, shardId, globalIndex, withinIndex) {
  const digest = toText(record.digest ?? record.hash ?? record.checksum ?? record.digestHex);
  const generationId = toText(record.generationId ?? record.genId ?? record.generation ?? record.gen)
    ?? (digest ? `${shardId}#${digest.slice(0, 16)}` : `${shardId}#gen-${globalIndex}`);
  return {
    generationId,
    shardId: toText(record.shardId ?? record.shard) ?? shardId,
    version: toText(record.version ?? record.modelVersion ?? record.revision),
    digest,
    expectedDigest: toText(record.expectedDigest ?? record.expectedHash ?? record.authoritativeDigest),
    size: optionalNumber(record.size ?? record.bytes ?? record.length ?? record.totalBytes),
    expectedSize: optionalNumber(record.expectedSize ?? record.expectedBytes),
    mmap: record.mmap ?? record.mapping ?? record.mmapView ?? record.mmapDescriptor ?? null,
    refCount: Math.max(0, Math.floor(toNumber(
      record.refCount ?? record.refs ?? record.references ?? record.refcount ?? record.holders ?? record.referenceCount,
      0,
    ))),
    reportedVerified: record.verified ?? record.validated ?? record.checksumVerified
      ?? (record.verifiedAt != null ? true : null),
    batchId: toText(record.batchId ?? record.cohortId ?? record.loadId ?? record.loadBatchId ?? record.epoch ?? record.groupId),
    sequence: toNumber(record.sequence ?? record.seq ?? record.order ?? record.index, globalIndex),
    quarantined: Boolean(record.quarantined ?? record.quarantine ?? record.isQuarantined),
    released: Boolean(record.released ?? record.isReleased ?? record.unmapped),
    pinned: Boolean(record.pinned ?? record.pinnedRef ?? record.pin),
    globalIndex,
    withinIndex,
    raw: record,
  };
}

function normalizeEvent(event, index) {
  if (typeof event === 'string') {
    return { id: null, seq: index + 1, index, type: 'rollback', shardId: null, from: null, to: parseRef(event), reason: null, at: null };
  }
  if (!event || typeof event !== 'object') return null;
  const target = event.target && typeof event.target === 'object' ? event.target : null;
  return {
    id: toText(event.id ?? event.eventId ?? event.event_id),
    seq: toNumber(event.seq ?? event.order ?? event.sequence ?? event.step, index + 1),
    index,
    type: toText(event.type ?? event.kind) ?? 'rollback',
    shardId: toText(event.shardId ?? event.shard ?? event.shardRef ?? target?.shardId),
    from: parseRef(event.from ?? event.fromGeneration ?? event.before ?? event.fromRef ?? event.previous),
    to: parseRef(event.to ?? event.toGeneration ?? event.after ?? event.toRef ?? event.next ?? target),
    reason: toText(event.reason ?? event.code ?? event.message ?? event.cause),
    at: event.at ?? event.timestamp ?? event.time ?? null,
  };
}

function normalizeHandles(handles) {
  const list = Array.isArray(handles) ? handles : [];
  return list.map((handle, index) => {
    const ref = parseRef(handle);
    if (ref && (ref.generationId || ref.digest)) {
      return {
        index,
        shardId: ref.shardId,
        generationId: ref.generationId,
        digest: ref.digest,
        raw: handle,
      };
    }
    return { index, shardId: toText(handle?.shardId), generationId: null, digest: null, raw: handle };
  });
}

function normalizeRequest(request, index) {
  if (typeof request === 'string') {
    return { id: `req-${index + 1}`, handles: [{ index: 0, shardId: request, generationId: null, digest: null, raw: request }] };
  }
  if (!request || typeof request !== 'object') return null;
  const handles = request.handles ?? request.shards ?? request.refs ?? request.generations ?? [];
  return {
    id: toText(request.id ?? request.requestId ?? request.request_id) ?? `req-${index + 1}`,
    handles: normalizeHandles(handles),
  };
}

/**
 * 把任务描述中的场景输入归一为内部结构。
 *
 * 支持两种 shards 形态：
 *  1. 扁平版本记录数组：每条记录是某 shard 的一个版本，字段含
 *     shardId/id、digest/hash、size/bytes、mmap/mapping、refCount/refs；
 *     currentPointer 以 shardId -> generationId|digest 指向当前指针。
 *  2. 分组形态：[{ shardId, current, versions: [ ...版本记录 ] }]。
 */
export function normalizeScenario(input = {}) {
  if (!input || typeof input !== 'object') {
    throw new InvalidScenarioError('场景输入必须是对象');
  }

  const manifestList = Array.isArray(input.manifest)
    ? input.manifest
    : Array.isArray(input.manifests) ? input.manifests : [];
  const manifestByShard = new Map();
  const manifestVersion = toText(input.manifestVersion ?? input.modelVersion ?? input.version);
  for (const entry of manifestList) {
    if (!entry || typeof entry !== 'object') continue;
    const shardId = toText(entry.shardId ?? entry.id ?? entry.shard);
    if (!shardId) continue;
    manifestByShard.set(shardId, {
      shardId,
      version: toText(entry.version ?? manifestVersion),
      digest: toText(entry.digest ?? entry.hash ?? entry.checksum),
      size: optionalNumber(entry.size ?? entry.bytes ?? entry.length),
    });
  }

  const records = [];
  const groupPointers = new Map();
  const rawShards = input.shards ?? input.shardRecords ?? input.records ?? input.shardVersions ?? [];
  let globalIndex = 0;

  const pushGroup = (item, shardId, nested) => {
    nested.forEach((record, withinIndex) => {
      records.push(normalizeRecord(record, shardId, globalIndex, withinIndex));
      globalIndex += 1;
    });
    const currentRef = parseRef(item.current ?? item.currentPointer ?? item.pointer ?? item.currentGeneration ?? item.active);
    if (currentRef) groupPointers.set(shardId, currentRef);
  };

  if (Array.isArray(rawShards)) {
    rawShards.forEach((item, groupIndex) => {
      if (!item || typeof item !== 'object') return;
      const nested = Array.isArray(item.versions) ? item.versions
        : Array.isArray(item.generations) ? item.generations
        : Array.isArray(item.revisions) ? item.revisions
        : null;
      const groupShardId = toText(item.shardId ?? item.shard)
        ?? (nested ? toText(item.id) : null)
        ?? `shard-${groupIndex}`;
      if (nested) {
        pushGroup(item, groupShardId, nested);
      } else {
        // 扁平形态下顶层 id 按题目语义视为 shard ID（版本身份由 digest/generationId 决定）。
        const shardId = toText(item.shardId ?? item.shard ?? item.id) ?? `shard-${groupIndex}`;
        records.push(normalizeRecord(item, shardId, globalIndex, 0));
        globalIndex += 1;
        const ownCurrent = parseRef(item.current ?? item.currentPointer ?? item.pointer);
        if (ownCurrent && (item.current != null || item.currentPointer != null || item.pointer != null)) {
          groupPointers.set(shardId, ownCurrent);
        }
      }
    });
  }

  const pointerByShard = new Map(groupPointers);
  const pointerInput = input.currentPointer ?? input.currentPointers ?? input.current ?? input.pointers ?? input.currentPtr ?? null;
  if (pointerInput && typeof pointerInput === 'object' && !Array.isArray(pointerInput)) {
    for (const [shardId, ref] of Object.entries(pointerInput)) {
      pointerByShard.set(shardId, parseRef(ref));
    }
  } else if (Array.isArray(pointerInput)) {
    for (const entry of pointerInput) {
      if (entry && typeof entry === 'object') {
        const shardId = toText(entry.shardId ?? entry.id);
        if (shardId) pointerByShard.set(shardId, parseRef(entry.current ?? entry.pointer ?? entry.generationId ?? entry.digest));
      }
    }
  }

  const rawEvents = input.rollbackEvents ?? input.rollbacks ?? input.rollback ?? input.rollbackEventsList ?? [];
  const events = (Array.isArray(rawEvents) ? rawEvents : [rawEvents])
    .map((event, index) => normalizeEvent(event, index))
    .filter(Boolean)
    .sort((a, b) => a.seq - b.seq || a.index - b.index);

  const rawRequests = input.requests ?? input.inflightRequests ?? input.inflight ?? input.activeRequests ?? [];
  const requests = (Array.isArray(rawRequests) ? rawRequests : [rawRequests])
    .map((request, index) => normalizeRequest(request, index))
    .filter(Boolean);

  const shardOrder = [...new Set(records.map((record) => record.shardId))];

  return {
    modelVersion: manifestVersion ?? toText(input.modelVersion ?? input.version),
    manifestByShard,
    records,
    pointerByShard,
    events,
    requests,
    shardOrder,
    frozen: Boolean(input.frozen ?? input.trafficFrozen ?? input.loaderFrozen),
    now: input.now ?? null,
  };
}

/** 在某个 shard 的版本列表中按 generationId / digest 解析引用。 */
export function matchGeneration(ref, generations) {
  if (!ref) return null;
  if (ref.generationId) {
    const byId = generations.find((gen) => gen.generationId === ref.generationId);
    if (byId) return { gen: byId, matchBy: 'generationId' };
    const byDigest = generations.find((gen) => gen.digest && gen.digest === ref.generationId);
    if (byDigest) return { gen: byDigest, matchBy: 'digest' };
  }
  if (ref.digest) {
    const byDigest = generations.find((gen) => gen.digest === ref.digest);
    if (byDigest) return { gen: byDigest, matchBy: 'digest' };
  }
  return null;
}
