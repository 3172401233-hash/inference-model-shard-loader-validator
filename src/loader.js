import { EventEmitter } from 'node:events';
import { createHash } from 'node:crypto';
import { assessGeneration, analyzeScenario } from './analyze.js';
import { FakeMmap } from './mmap.js';
import { matchGeneration, parseRef } from './normalize.js';
import {
  ShardLoaderError,
  ManifestCoherenceError,
  ObjectNotFoundError,
  ISSUE_CODES,
} from './errors.js';

export function sha256Hex(buffer) {
  return createHash('sha256').update(buffer).digest('hex');
}

function normalizeManifestEntry(entry) {
  return {
    shardId: String(entry.shardId ?? entry.id ?? entry.shard),
    version: entry.version == null ? null : String(entry.version),
    digest: String(entry.digest ?? entry.hash ?? entry.checksum),
    size: Number(entry.size ?? entry.bytes ?? entry.length),
  };
}

/**
 * 安全的 shard 加载器。
 *
 * 核心不变量：
 *  1. 每个 (shardId, digest) 对应一个不可变 Generation；覆盖同名对象只会产生新代际，
 *     绝不会原地改写已发布代际的字节或摘要。
 *  2. loadCandidate 只做校验与暂存，不碰 current；commitManifest 才在全部 shard
 *     都匹配权威清单时，于一个同步临界区内原子切换整个指针集合。
 *  3. acquire 返回带 release() 的句柄并增加引用计数；refCount>0 的映射不会被 reap。
 *  4. switchCurrentDirect 是事故中的旧行为（直接切指针），仅用于复现/分析，
 *     它不做跨 shard 一致性检查。
 */
export class ShardLoader extends EventEmitter {
  constructor(options = {}) {
    super();
    this.digestAlgorithm = options.digestAlgorithm ?? 'sha256';
    this.activeVersion = options.modelVersion ?? options.version ?? null;
    this.frozen = false;

    /** @type {Map<string, Map<string, {shardId:string,version:string|null,digest:string,size:number}>>} */
    this.manifestByVersion = new Map();

    /** @type {Map<string, any>} generationId -> record */
    this.records = new Map();
    this.recordOrder = [];

    /** @type {Map<string, string>} shardId -> generationId（current pointer） */
    this.current = new Map();

    this.handleEntries = new Map();
    this.handleSeq = 0;
    this.recordSeq = 0;
    this.loadedAtSeq = 0;

    this.rollbackEvents = [];
    this.directSwitches = [];
    this.inflightLoads = new Map();
  }

  declareManifest(version, entries) {
    const label = String(version);
    const map = new Map();
    for (const entry of entries) {
      const normalized = normalizeManifestEntry({ ...entry, version: entry.version ?? label });
      map.set(normalized.shardId, normalized);
    }
    this.manifestByVersion.set(label, map);
    if (!this.activeVersion) this.activeVersion = label;
    this.emit('manifest-declared', { version: label, shardCount: map.size });
    return map;
  }

  manifestFor(version = this.activeVersion) {
    return this.manifestByVersion.get(String(version)) ?? new Map();
  }

  recordsForShard(shardId) {
    return this.recordOrder
      .map((id) => this.records.get(id))
      .filter((record) => record && record.shardId === shardId);
  }

  evaluateRecord(record, version = record.version ?? this.activeVersion) {
    return assessGeneration(record, this.manifestFor(version));
  }

  /**
   * 并发加载一个候选版本：校验 mmap 完整性与摘要，结果暂存，不切换 current。
   * 相同 key 的并发调用合并为同一次校验（对象存储并发加载去重）。
   */
  async loadCandidate(spec) {
    const key = spec.key
      ?? `${spec.shardId}::${spec.version ?? this.activeVersion}::${spec.digest ?? 'nodigest'}`;
    if (this.inflightLoads.has(key)) return this.inflightLoads.get(key);

    const promise = this._loadCandidate(spec).finally(() => {
      this.inflightLoads.delete(key);
    });
    this.inflightLoads.set(key, promise);
    return promise;
  }

  async _loadCandidate(spec) {
    if (!spec || !spec.shardId) {
      throw new ShardLoaderError(ISSUE_CODES.INVALID_SCENARIO, 'loadCandidate 需要 shardId');
    }
    this.recordSeq += 1;
    this.loadedAtSeq += 1;
    const digest = spec.digest ?? null;
    const generationId = spec.generationId
      ?? (digest ? `${spec.shardId}#${String(digest).slice(0, 16)}` : `${spec.shardId}#gen-${this.recordSeq}`);

    const existing = this.records.get(generationId);
    if (existing) {
      const assessment = this.evaluateRecord(existing);
      this.emit('generation-loaded', { generationId, reused: true, status: assessment.integrity.status });
      return { record: existing, assessment, reused: true };
    }

    const record = {
      generationId,
      shardId: String(spec.shardId),
      version: spec.version ?? this.activeVersion ?? null,
      digest,
      expectedDigest: spec.expectedDigest ?? null,
      size: spec.size ?? spec.mmap?.size ?? spec.mmap?.length ?? null,
      mmap: spec.mmap ?? null,
      refCount: 0,
      reportedVerified: spec.verified ?? true,
      batchId: spec.batchId ?? null,
      sequence: spec.sequence ?? this.recordSeq,
      quarantined: false,
      released: false,
      state: 'staged',
      loadedAtSeq: this.loadedAtSeq,
    };

    const assessment = this.evaluateRecord(record);
    record.assessment = assessment;
    this.records.set(generationId, record);
    this.recordOrder.push(generationId);
    this.emit('generation-loaded', {
      generationId,
      shardId: record.shardId,
      status: assessment.integrity.status,
      loadable: assessment.loadability.loadable,
    });
    return { record, assessment, reused: false };
  }

  /**
   * 原子提交某个模型版本的全部 shard 指针。
   * 任一 shard 缺少匹配权威摘要且可加载的代际时，整个提交失败且 current 不变。
   */
  commitManifest(version = this.activeVersion, picks = null) {
    const label = String(version);
    const manifest = this.manifestByVersion.get(label);
    if (!manifest) {
      throw new ManifestCoherenceError(`未声明 manifest: ${label}`, { version: label });
    }

    const nextPointers = new Map();
    const problems = [];
    for (const [shardId, entry] of manifest) {
      const pickedId = picks?.[shardId];
      let candidate = pickedId ? this.records.get(pickedId) : null;
      if (!candidate) {
        const matches = this.recordsForShard(shardId)
          .filter((record) => record.digest === entry.digest)
          .map((record) => ({ record, assessment: this.evaluateRecord(record, label) }))
          .filter((item) => item.assessment.loadability.loadable
            && item.assessment.integrity.manifest.matched !== false)
          .sort((a, b) => b.record.loadedAtSeq - a.record.loadedAtSeq);
        candidate = matches[0]?.record ?? null;
      } else {
        const assessment = this.evaluateRecord(candidate, label);
        if (!assessment.loadability.loadable || assessment.integrity.manifest.matched === false) {
          problems.push({ shardId, generationId: candidate.generationId, status: assessment.integrity.status });
          continue;
        }
      }
      if (!candidate) {
        problems.push({ shardId, expectedDigest: entry.digest, reason: 'no-loadable-matching-generation' });
        continue;
      }
      nextPointers.set(shardId, candidate.generationId);
    }

    if (problems.length > 0 || nextPointers.size !== manifest.size) {
      throw new ManifestCoherenceError('清单一致性校验失败，拒绝切换 current 指针集合', {
        version: label,
        problems,
        committed: false,
      });
    }

    const switches = [];
    for (const [shardId, nextId] of nextPointers) {
      const fromId = this.current.get(shardId) ?? null;
      if (fromId === nextId) continue;
      const oldRecord = fromId ? this.records.get(fromId) : null;
      if (oldRecord && oldRecord.state === 'current') oldRecord.state = 'superseded';
      const nextRecord = this.records.get(nextId);
      nextRecord.state = 'current';
      this.current.set(shardId, nextId);
      switches.push({ shardId, from: fromId, to: nextId });
    }
    this.activeVersion = label;
    this.emit('commit', { version: label, switches, pointers: Object.fromEntries(this.current) });
    return { version: label, switches, pointers: Object.fromEntries(this.current) };
  }

  /**
   * 事故复现：加载器旧逻辑直接把某个 shard 的 current 切到新代际，
   * 不校验跨 shard 一致性、不检查引用。生产安全路径应使用 commitManifest。
   */
  switchCurrentDirect(shardId, ref) {
    const record = this.resolveRecord(shardId, ref);
    const from = this.current.get(shardId) ?? null;
    if (from && from !== record.generationId) {
      const oldRecord = this.records.get(from);
      if (oldRecord && oldRecord.state === 'current') oldRecord.state = 'superseded';
    }
    record.state = 'current';
    this.current.set(shardId, record.generationId);
    const event = {
      at: new Date().toISOString(),
      shardId,
      from,
      to: record.generationId,
      warning: ISSUE_CODES.UNSAFE_DIRECT_SWITCH,
    };
    this.directSwitches.push(event);
    this.emit('direct-switch', event);
    return event;
  }

  recordRollbackEvent(event) {
    const normalized = {
      seq: this.rollbackEvents.length + 1,
      type: 'rollback-request',
      ...event,
    };
    this.rollbackEvents.push(normalized);
    this.emit('rollback-event-recorded', normalized);
    return normalized;
  }

  /**
   * 带守卫的单 shard 回滚：目标必须存在且可加载，否则不改动指针并返回失败。
   */
  applyRollback(event) {
    const shardId = event.shardId;
    const target = this.resolveRecord(shardId, event.to ?? event.target);
    const assessment = this.evaluateRecord(target);
    if (!assessment.loadability.loadable) {
      const result = { applied: false, code: ISSUE_CODES.ROLLBACK_TARGET_UNLOADABLE, shardId, target: target.generationId, assessment };
      this.emit('rollback-rejected', result);
      return result;
    }
    const from = this.current.get(shardId) ?? null;
    if (from && from !== target.generationId) {
      const oldRecord = this.records.get(from);
      if (oldRecord && oldRecord.state === 'current') oldRecord.state = 'superseded';
    }
    target.state = 'current';
    this.current.set(shardId, target.generationId);
    const recorded = this.recordRollbackEvent({
      type: 'rollback-applied',
      shardId,
      from,
      to: target.generationId,
      reason: event.reason ?? null,
      applied: true,
    });
    this.emit('rollback', { shardId, from, to: target.generationId, event: recorded });
    return { applied: true, shardId, from, to: target.generationId, event: recorded };
  }

  resolveRecord(shardId, ref) {
    if (ref == null) {
      const currentId = this.current.get(shardId);
      if (currentId) return this.records.get(currentId);
      throw new ShardLoaderError('GENERATION_NOT_FOUND', `shard ${shardId} 没有可解析的版本`);
    }
    if (typeof ref === 'string') {
      if (this.records.has(ref)) return this.records.get(ref);
      const inShard = this.recordsForShard(shardId);
      const byId = inShard.find((record) => record.generationId === ref);
      if (byId) return byId;
      const byDigest = inShard.find((record) => record.digest === ref);
      if (byDigest) return byDigest;
      const globalDigest = [...this.records.values()].find((record) => record.digest === ref);
      if (globalDigest) return globalDigest;
      throw new ShardLoaderError('GENERATION_NOT_FOUND', `找不到 shard ${shardId} 的版本 ${ref}`);
    }
    const parsed = parseRef(ref);
    if (parsed.generationId && this.records.has(parsed.generationId)) {
      return this.records.get(parsed.generationId);
    }
    const inShard = this.recordsForShard(shardId ?? parsed.shardId);
    const matched = matchGeneration(parsed, inShard);
    if (matched) return matched.gen;
    throw new ShardLoaderError('GENERATION_NOT_FOUND', `找不到 shard ${shardId} 的版本引用`, { ref });
  }

  /** 获取当前指针（或指定版本）的句柄，引用计数 +1。 */
  acquire(ref = null) {
    let record = null;
    if (ref == null) {
      const firstCurrentId = [...this.current.values()][0];
      record = firstCurrentId ? this.records.get(firstCurrentId) ?? null : null;
    } else if (typeof ref === 'string') {
      if (this.records.has(ref)) {
        record = this.records.get(ref);
      } else if (this.current.has(ref)) {
        record = this.records.get(this.current.get(ref)) ?? null;
      } else {
        record = this.resolveRecord(null, ref);
      }
    } else {
      record = this.resolveRecord(ref.shardId ?? ref.shard ?? null, ref.generationId ?? ref.genId ?? ref.digest ?? ref);
    }
    if (!record) throw new ShardLoaderError('NO_CURRENT_POINTER', '没有可 acquire 的 current 版本');
    record.refCount += 1;
    const handleId = `handle-${++this.handleSeq}`;
    const handle = {
      id: handleId,
      shardId: record.shardId,
      generationId: record.generationId,
      digest: record.digest,
      released: false,
      refCount: () => record.refCount,
      read(offset, length) {
        if (typeof record.mmap?.read !== 'function') {
          throw new ShardLoaderError('MMAP_READ_UNAVAILABLE', `版本 ${record.generationId} 的 mmap 不支持 read`);
        }
        return record.mmap.read(offset, length);
      },
      release: () => this.releaseHandle(handleId),
    };
    this.handleEntries.set(handleId, { handle, record });
    this.emit('handle-acquired', { handleId, shardId: record.shardId, generationId: record.generationId, refCount: record.refCount });
    return handle;
  }

  releaseHandle(handleId) {
    const entry = this.handleEntries.get(handleId);
    if (!entry || entry.handle.released) return { released: false, handleId };
    entry.handle.released = true;
    entry.record.refCount = Math.max(0, entry.record.refCount - 1);
    this.emit('handle-released', { handleId, generationId: entry.record.generationId, refCount: entry.record.refCount });
    return { released: true, handleId, refCount: entry.record.refCount };
  }

  quarantineGeneration(generationId) {
    const record = this.records.get(generationId);
    if (!record) throw new ShardLoaderError('GENERATION_NOT_FOUND', `未知版本 ${generationId}`);
    record.state = 'quarantined';
    record.quarantined = true;
    this.emit('generation-quarantined', { generationId, shardId: record.shardId });
    return record;
  }

  releaseOne(record) {
    if (typeof record.mmap?.close === 'function' && !record.mmap.closed) {
      record.mmap.close();
    }
    record.state = 'released';
    record.released = true;
    this.emit('mapping-released', {
      mappingId: record.mmap?.id ?? `${record.generationId}#mmap`,
      shardId: record.shardId,
      generationId: record.generationId,
    });
    return { generationId: record.generationId, mappingId: record.mmap?.id ?? null };
  }

  /**
   * 回收所有 refCount=0、已离开 current 且处于 superseded/quarantined 的映射。
   * current 版本即使 refCount=0 也保留（指针仍可能被后续 acquire）。
   */
  reap(options = {}) {
    const includeStaged = Boolean(options.includeStaged);
    const candidates = this.recordOrder
      .map((id) => this.records.get(id))
      .filter((record) => record && !record.released)
      .filter((record) => record.refCount === 0)
      .filter((record) => this.current.get(record.shardId) !== record.generationId)
      .filter((record) => ['superseded', 'quarantined'].includes(record.state) || (includeStaged && record.state === 'staged'))
      .sort((a, b) => a.shardId.localeCompare(b.shardId) || a.sequence - b.sequence || a.loadedAtSeq - b.loadedAtSeq);
    return candidates.map((record) => this.releaseOne(record));
  }

  /** 导出当前状态为 analyzeScenario 的输入。 */
  snapshot() {
    const manifest = this.manifestFor(this.activeVersion);
    return {
      modelVersion: this.activeVersion,
      manifest: [...manifest.values()].map((entry) => ({ ...entry })),
      frozen: this.frozen,
      shards: this.recordOrder.map((id) => {
        const record = this.records.get(id);
        return {
          shardId: record.shardId,
          generationId: record.generationId,
          version: record.version,
          digest: record.digest,
          size: record.size,
          mmap: record.mmap,
          refCount: record.refCount,
          verified: record.reportedVerified,
          batchId: record.batchId,
          sequence: record.sequence,
          quarantined: record.state === 'quarantined',
          released: record.state === 'released',
        };
      }),
      currentPointer: Object.fromEntries(this.current),
      rollbackEvents: this.rollbackEvents,
    };
  }

  analyze() {
    return analyzeScenario(this.snapshot());
  }

  /**
   * 执行分析报告中的 recoveryOrder。fetch 用于 restore-shard 步骤：
   * 传入 `async ({ shardId, digest, size, version }) => ({ digest, size, mmap })`。
   * 引用未归零的释放步骤会被推迟而不是强制 unmap。
   */
  async recover(options = {}) {
    const { fetch: fetchObject = null, autoReap = true } = options;
    const before = this.analyze();
    const report = {
      steps: [],
      restored: [],
      quarantined: [],
      rolledBack: [],
      released: [],
      deferred: [],
      errors: [],
      verified: false,
      beforeSummary: before.summary,
      afterSummary: null,
      finalMixed: null,
      remainingResidual: [],
    };

    this.frozen = true;

    for (const step of before.recoveryOrder) {
      const result = { id: step.id, action: step.action, status: 'applied' };
      try {
        switch (step.action) {
          case 'freeze-traffic':
            this.frozen = true;
            break;

          case 'quarantine-generation': {
            const record = this.records.get(step.target.generationId);
            if (record && record.state !== 'released') {
              this.quarantineGeneration(record.generationId);
              report.quarantined.push(record.generationId);
            }
            break;
          }

          case 'restore-shard': {
            if (!fetchObject) {
              result.status = 'skipped';
              result.reason = 'no-fetcher-provided';
              break;
            }
            const payload = await fetchObject({
              shardId: step.target.shardId,
              digest: step.target.expectedDigest,
              size: step.target.expectedSize,
              version: this.activeVersion,
            });
            const mmap = payload?.mmap ?? payload?.mapping ?? payload;
            const loaded = await this.loadCandidate({
              shardId: step.target.shardId,
              version: this.activeVersion,
              digest: payload?.digest ?? step.target.expectedDigest,
              size: payload?.size ?? step.target.expectedSize,
              mmap,
              batchId: 'recovery-restore',
            });
            const restoredRecord = loaded.record;
            if (!loaded.assessment.loadability.loadable && mmap) {
              // 同一内容摘要的代际已存在但其映射是部分/关闭的：用新的完整映射替换（remap）。
              if (typeof restoredRecord.mmap?.close === 'function' && !restoredRecord.mmap.closed) {
                restoredRecord.mmap.close();
              }
              restoredRecord.mmap = mmap;
              restoredRecord.released = false;
              if (restoredRecord.state === 'released') restoredRecord.state = 'staged';
              const reassessed = this.evaluateRecord(restoredRecord);
              restoredRecord.assessment = reassessed;
              result.remapped = true;
              result.assessmentStatus = reassessed.integrity.status;
            }
            report.restored.push(restoredRecord.generationId);
            result.restoredGenerationId = restoredRecord.generationId;
            break;
          }

          case 'rollback-current-pointer': {
            result.blocked = [];
            for (const target of step.targets) {
              let record = this.records.get(target.toGenerationId)
                ?? this.resolveRecord(target.shardId, target.toGenerationId ?? target.toDigest);
              let assessment = this.evaluateRecord(record);
              if (!assessment.loadability.loadable) {
                const replacement = [...this.records.values()]
                  .filter((candidate) => candidate.shardId === target.shardId
                    && candidate.digest === target.expectedDigest)
                  .map((candidate) => ({ candidate, assessment: this.evaluateRecord(candidate) }))
                  .filter((item) => item.assessment.loadability.loadable)
                  .sort((a, b) => b.candidate.loadedAtSeq - a.candidate.loadedAtSeq)[0]?.candidate ?? null;
                if (replacement) {
                  if (record && record.generationId !== replacement.generationId && record.state !== 'released') {
                    record.state = 'superseded';
                  }
                  record = replacement;
                }
              }
              if (record && this.evaluateRecord(record).loadability.loadable) {
                const from = this.current.get(target.shardId) ?? null;
                if (from !== record.generationId) {
                  const oldRecord = from ? this.records.get(from) : null;
                  if (oldRecord && oldRecord.state === 'current') oldRecord.state = 'superseded';
                  record.state = 'current';
                  this.current.set(target.shardId, record.generationId);
                  this.rollbackEvents.push({
                    seq: this.rollbackEvents.length + 1,
                    type: 'rollback-applied',
                    shardId: target.shardId,
                    from,
                    to: record.generationId,
                    reason: 'recovery-plan',
                  });
                  this.emit('rollback', { shardId: target.shardId, from, to: record.generationId });
                  report.rolledBack.push({ shardId: target.shardId, from, to: record.generationId });
                }
              } else {
                result.status = 'blocked';
                result.blocked.push({ shardId: target.shardId, reason: 'no-loadable-rollback-target' });
                report.deferred.push({ stepId: step.id, shardId: target.shardId });
              }
            }
            break;
          }

          case 'verify-recovered-coherence': {
            const after = this.analyze();
            report.verified = !after.mixedWeights.mixed && after.summary.currentUnloadableCount === 0;
            report.afterSummary = after.summary;
            result.verified = report.verified;
            break;
          }

          case 'drain-references': {
            result.pending = step.target.mappings.map((mapping) => ({
              generationId: mapping.generationId,
              refCount: this.records.get(mapping.generationId)?.refCount ?? mapping.refCount,
            }));
            break;
          }

          case 'release-mapping': {
            const record = this.records.get(step.target.generationId);
            if (!record || record.state === 'released') {
              result.status = 'already-released';
              break;
            }
            if (record.refCount > 0 || this.current.get(record.shardId) === record.generationId) {
              result.status = 'deferred';
              result.refCount = record.refCount;
              report.deferred.push({ generationId: record.generationId, reason: 'references-held' });
            } else {
              const released = this.releaseOne(record);
              report.released.push(released.generationId);
            }
            break;
          }

          case 'resume-traffic':
            if (report.verified) this.frozen = false;
            else {
              result.status = 'held-frozen';
              report.deferred.push({ stepId: step.id, reason: 'verification-failed' });
            }
            break;

          default:
            result.status = 'unknown-action';
        }
      } catch (error) {
        result.status = 'error';
        result.error = error.message;
        report.errors.push({ stepId: step.id, message: error.message });
      }
      report.steps.push(result);
    }

    if (autoReap) {
      for (const item of this.reap()) {
        if (!report.released.includes(item.generationId)) report.released.push(item.generationId);
      }
    }

    const finalAnalysis = this.analyze();
    report.finalMixed = finalAnalysis.mixedWeights.mixed;
    report.remainingResidual = finalAnalysis.residualMappings.map((mapping) => ({
      mappingId: mapping.mappingId,
      shardId: mapping.shardId,
      generationId: mapping.generationId,
      refCount: mapping.refCount,
      reason: mapping.residualReason,
    }));
    report.finalSummary = finalAnalysis.summary;
    this.emit('recovery-complete', report);
    return report;
  }
}

/**
 * 极简模拟对象存储：同 key 的 put/overwrite 会替换内容（对应事故中
 * “同版本但不同摘要文件覆盖”）。纯内存、无网络、无 GPU。
 */
export function createObjectStore(initialFiles = {}) {
  const files = new Map();
  const keyOf = (version, shardId) => `${version}::${shardId}`;

  const toBuffer = (content) => {
    if (Buffer.isBuffer(content)) return content;
    if (content instanceof Uint8Array) return Buffer.from(content);
    if (typeof content === 'string') return Buffer.from(content);
    if (content?.content != null) return toBuffer(content.content);
    if (content?.data != null) return toBuffer(content.data);
    if (content?.bytes != null) return Buffer.from(content.bytes);
    return Buffer.alloc(0);
  };

  const normalizeFile = (file) => {
    const content = toBuffer(file);
    return {
      content,
      digest: file.digest ?? sha256Hex(content),
      size: Number(file.size ?? content.length),
    };
  };

  for (const [key, file] of Object.entries(initialFiles)) {
    files.set(key, normalizeFile(file));
  }

  return {
    key: keyOf,
    async get(version, shardId) {
      const file = files.get(keyOf(version, shardId));
      if (!file) throw new ObjectNotFoundError(`对象不存在: ${version}/${shardId}`, { version, shardId });
      return {
        shardId: String(shardId),
        version: String(version),
        digest: file.digest,
        size: file.size,
        mmap: new FakeMmap({ id: `mmap-obj-${version}-${shardId}`, bytes: file.content, size: file.size }),
      };
    },
    async put(version, shardId, content, options = {}) {
      const buffer = toBuffer(content);
      const file = {
        content: buffer,
        digest: options.digest ?? sha256Hex(buffer),
        size: options.size ?? buffer.length,
      };
      files.set(keyOf(version, shardId), file);
      return { shardId: String(shardId), version: String(version), digest: file.digest, size: file.size };
    },
    overwrite(version, shardId, content, options) {
      return this.put(version, shardId, content, options);
    },
    has(version, shardId) {
      return files.has(keyOf(version, shardId));
    },
    keys() {
      return [...files.keys()];
    },
    size() {
      return files.size;
    },
  };
}

/** 并发从对象存储拉取并通过加载器校验（不切换 current）。 */
export async function loadShardsFromStore(loader, store, version, shardIds, options = {}) {
  const settled = await Promise.all(shardIds.map(async (shardId) => {
    const spec = await store.get(version, shardId);
    const loaded = await loader.loadCandidate({
      ...spec,
      batchId: options.batchId ?? `load-${version}`,
      generationId: options.generationIds?.[shardId],
    });
    return { shardId, ...loaded };
  }));
  return settled;
}
