import { getMmapCoverage } from './mmap.js';
import { matchGeneration } from './normalize.js';

function refSummary(ref) {
  if (!ref) return null;
  return { generationId: ref.generationId ?? null, digest: ref.digest ?? null, shardId: ref.shardId ?? null };
}

/**
 * 根据分析结果生成确定性的恢复顺序。
 *
 * 阶段顺序（每一步都有前置条件与目标）：
 *   contain  冻结新请求、隔离当前指针指向的不可用版本
 *   repair   回滚目标不可加载（部分 mmap/关闭/缺失/摘要冲突）时，先重新拉取并完整映射
 *   rollback 原子地把 current 指针集合切回一致的基线权重集（按 rollback 事件意图）
 *   verify   重算完整性与一致性闸门
 *   drain    等待在途请求释放旧句柄（引用计数归零前不得 unmap）
 *   release  按确定性顺序释放旧 shard 映射
 *   resume   校验通过后恢复流量
 */
export function buildRecoveryPlan(state) {
  const {
    ctx,
    assessmentById,
    currentByShard,
    baselineByShard,
    driftedShards,
    mixedWeights,
  } = state;

  const steps = [];
  let uidCounter = 0;
  const add = (step) => {
    uidCounter += 1;
    const entry = {
      uid: `u${uidCounter}`,
      required: true,
      dependsOn: [],
      guard: null,
      effects: [],
      ...step,
    };
    steps.push(entry);
    return entry;
  };

  // ---- 回滚事件顺序（逐条校验目标可加载性） ----
  const rollbackOrder = ctx.events.map((event, index) => {
    const gens = event.shardId ? ctx.records.filter((record) => record.shardId === event.shardId) : ctx.records;
    const resolved = event.to ? matchGeneration(event.to, gens) : null;
    const assessment = resolved ? assessmentById.get(resolved.gen.generationId) : null;
    return {
      order: index + 1,
      eventId: event.id,
      seq: event.seq,
      type: event.type,
      shardId: event.shardId,
      from: refSummary(event.from),
      to: refSummary(event.to),
      resolvedGenerationId: resolved?.gen.generationId ?? null,
      targetStatus: assessment?.integrity.status ?? 'unresolved',
      targetLoadable: assessment?.loadability.loadable ?? false,
      reason: event.reason,
    };
  });

  // ---- 释放顺序：恢复后不再属于基线权重集的常驻映射 ----
  const baselineIds = new Set();
  for (const shardId of ctx.shardOrder) {
    const baseline = baselineByShard.get(shardId);
    if (baseline) baselineIds.add(baseline.generationId);
  }

  const releaseCandidates = ctx.records
    .filter((record) => {
      const coverage = getMmapCoverage(record.mmap, record.size ?? record.mmap?.size);
      return Boolean(record.mmap) && !coverage.closed && !baselineIds.has(record.generationId);
    })
    .sort((a, b) => {
      const refsA = a.refCount > 0 ? 1 : 0;
      const refsB = b.refCount > 0 ? 1 : 0;
      return refsA - refsB
        || a.shardId.localeCompare(b.shardId)
        || a.sequence - b.sequence
        || a.globalIndex - b.globalIndex;
    });

  const releaseOrder = releaseCandidates.map((record, index) => {
    const coverage = getMmapCoverage(record.mmap, record.size ?? record.mmap?.size);
    return {
      order: index + 1,
      mappingId: record.mmap?.id ?? `${record.generationId}#mmap`,
      shardId: record.shardId,
      generationId: record.generationId,
      digest: record.digest,
      refCount: record.refCount,
      complete: coverage.complete,
      releaseWhen: record.refCount > 0 ? 'after-reference-count-reaches-zero' : 'immediate-after-pointer-rollback',
    };
  });

  // ---- 1. 遏制：冻结 + 隔离 ----
  const unsafeCurrent = ctx.shardOrder
    .slice()
    .sort()
    .map((shardId) => ({ shardId, gen: currentByShard.get(shardId) ?? null }))
    .filter(({ gen }) => {
      const assessment = gen ? assessmentById.get(gen.generationId) : null;
      return Boolean(gen && assessment && !assessment.loadability.loadable);
    });

  const incident = Boolean(mixedWeights?.mixed) || unsafeCurrent.length > 0;
  let freezeStep = null;
  if (incident) {
    freezeStep = add({
      phase: 'contain',
      action: 'freeze-traffic',
      title: '冻结新推理请求',
      description: '将加载器置为 frozen，停止把 current 指针路由给新请求；已在途请求继续持有各自句柄。',
      target: { type: 'loader' },
      effects: ['loader.frozen = true', '不再 acquire 新的 current 句柄'],
    });
  }

  const quarantineSteps = [];
  for (const { shardId, gen } of unsafeCurrent) {
    const assessment = assessmentById.get(gen.generationId);
    const step = add({
      phase: 'contain',
      action: 'quarantine-generation',
      title: `隔离 shard ${shardId} 的不可用版本`,
      description: `current 指向的 ${gen.generationId} 状态为 ${assessment.integrity.status}，禁止继续服务。`,
      target: {
        type: 'generation',
        shardId,
        generationId: gen.generationId,
        digest: gen.digest,
        status: assessment.integrity.status,
        codes: assessment.integrity.issues.map((issue) => issue.code),
      },
      dependsOn: freezeStep ? [freezeStep.uid] : [],
      effects: [`generation ${gen.generationId} -> quarantined`],
    });
    quarantineSteps.push(step);
  }

  // ---- 2. 修复：回滚目标不可加载时，先恢复完整映射 ----
  const wantedDestinations = new Map();
  for (const shardId of driftedShards) {
    const baseline = baselineByShard.get(shardId);
    if (baseline) {
      wantedDestinations.set(shardId, {
        shardId,
        generationId: baseline.generationId,
        digest: baseline.digest,
        size: baseline.size,
        gen: baseline,
      });
    }
  }
  for (const event of ctx.events) {
    if (!event.shardId || !event.to) continue;
    const gens = ctx.records.filter((record) => record.shardId === event.shardId);
    const resolved = matchGeneration(event.to, gens);
    if (!wantedDestinations.has(event.shardId)) {
      wantedDestinations.set(event.shardId, {
        shardId: event.shardId,
        generationId: resolved?.gen.generationId ?? event.to.generationId ?? null,
        digest: resolved?.gen.digest ?? event.to.digest ?? null,
        size: resolved?.gen.size ?? null,
        gen: resolved?.gen ?? null,
      });
    }
  }

  const repairSteps = [];
  for (const destination of [...wantedDestinations.values()].sort((a, b) => a.shardId.localeCompare(b.shardId))) {
    const assessment = destination.gen ? assessmentById.get(destination.gen.generationId) : null;
    const loadable = assessment?.loadability.loadable ?? false;
    if (loadable) continue;
    const manifestEntry = ctx.manifestByShard.get(destination.shardId);
    const reasonCodes = assessment ? assessment.integrity.issues.map((issue) => issue.code) : ['ROLLBACK_TARGET_UNRESOLVED'];
    const step = add({
      phase: 'repair',
      action: 'restore-shard',
      title: `重新拉取并完整映射 shard ${destination.shardId} 的权威版本`,
      description: '回滚目标缺少完整 mmap 或摘要冲突：从对象存储可信副本重新下载，校验 size 与摘要，建立完整 mmap 后再进入指针回滚。',
      target: {
        type: 'shard-restore',
        shardId: destination.shardId,
        generationId: destination.generationId,
        expectedDigest: manifestEntry?.digest ?? destination.digest,
        expectedSize: manifestEntry?.size ?? destination.size,
        reasonCodes,
      },
      dependsOn: freezeStep ? [freezeStep.uid] : [],
      guard: { requiresCompleteMmap: true, requiresDigestMatch: true },
      effects: ['object-storage 源对象校正为权威摘要', '重建完整 mmap', '重新计算摘要并通过校验'],
    });
    repairSteps.push(step);
  }

  // ---- 3. 原子回滚 current 指针集合 ----
  let rollbackStep = null;
  if (driftedShards.length > 0) {
    const targets = driftedShards.slice().sort().map((shardId) => {
      const current = currentByShard.get(shardId);
      const baseline = baselineByShard.get(shardId);
      const assessment = baseline ? assessmentById.get(baseline.generationId) : null;
      const manifestEntry = ctx.manifestByShard.get(shardId);
      return {
        shardId,
        fromGenerationId: current?.generationId ?? null,
        fromDigest: current?.digest ?? null,
        toGenerationId: baseline?.generationId ?? null,
        toDigest: baseline?.digest ?? null,
        expectedDigest: manifestEntry?.digest ?? baseline?.digest ?? null,
        targetStatus: assessment?.integrity.status ?? 'missing',
        targetLoadable: assessment?.loadability.loadable ?? false,
      };
    });
    const allTargetsLoadable = targets.every((target) => target.targetLoadable);
    rollbackStep = add({
      phase: 'rollback',
      action: 'rollback-current-pointer',
      title: '原子切换 current 指针到一致基线集',
      description: '在同一个同步临界区内把所有漂移 shard 的 current 指针切回基线权重集，避免逐 shard 切换再次产生混合权重。',
      target: { type: 'pointer-set', atomic: true, targets },
      targets,
      dependsOn: [...quarantineSteps.map((step) => step.uid), ...repairSteps.map((step) => step.uid)],
      guard: {
        atomic: true,
        requireAllTargetsLoadable: allTargetsLoadable,
        blockedBy: allTargetsLoadable ? [] : repairSteps.map((step) => step.uid),
      },
      effects: targets.map((target) => `current[${target.shardId}] -> ${target.toGenerationId}`),
      sourceEventSeqs: ctx.events.map((event) => event.seq),
    });
  }

  // ---- 4. 一致性闸门 ----
  let verifyStep = null;
  if (rollbackStep || quarantineSteps.length > 0 || repairSteps.length > 0) {
    verifyStep = add({
      phase: 'verify',
      action: 'verify-recovered-coherence',
      title: '重算完整性与跨 shard 一致性闸门',
      description: '重新运行场景分析：所有 current 版本可加载、摘要匹配权威清单、mixedWeights.mixed 为 false 才允许恢复流量。',
      target: { type: 'analysis-gate' },
      dependsOn: rollbackStep ? [rollbackStep.uid] : [...repairSteps.map((step) => step.uid), ...quarantineSteps.map((step) => step.uid)],
      guard: {
        assert: ['mixedWeights.mixed === false', 'every current generation loadable', 'current digests match manifest'],
      },
      effects: ['生成恢复后分析快照'],
    });
  }

  // ---- 5. 排空在途引用 ----
  const heldReleases = releaseOrder.filter((item) => item.refCount > 0);
  let drainStep = null;
  if (heldReleases.length > 0) {
    drainStep = add({
      phase: 'drain',
      action: 'drain-references',
      title: '等待在途请求释放旧 shard 句柄',
      description: '引用计数未归零的映射仍被推理请求使用，保持 mmap 有效；句柄全部 release 后才能 unmap。',
      target: { type: 'reference-drain', mappings: heldReleases },
      dependsOn: verifyStep ? [verifyStep.uid] : rollbackStep ? [rollbackStep.uid] : [],
      guard: { requireRefCountZeroBeforeUnmap: true },
      effects: heldReleases.map((item) => `${item.mappingId} refCount ${item.refCount} -> 0`),
    });
  }

  // ---- 6. 按确定性顺序释放旧 shard ----
  const releaseSteps = [];
  releaseOrder.forEach((item) => {
    const step = add({
      phase: 'release',
      action: 'release-mapping',
      title: `释放旧 shard 映射 ${item.mappingId}`,
      description: item.refCount > 0
        ? `该映射仍有 ${item.refCount} 个引用，步骤在引用归零后执行 unmap/close。`
        : '引用计数为 0 且已不在 current 集合，立即 unmap/close 并移除残留映射。',
      target: {
        type: 'mapping-release',
        mappingId: item.mappingId,
        shardId: item.shardId,
        generationId: item.generationId,
        refCount: item.refCount,
        releaseWhen: item.releaseWhen,
      },
      dependsOn: [
        ...(verifyStep ? [verifyStep.uid] : []),
        ...(drainStep ? [drainStep.uid] : []),
      ],
      guard: { requireRefCountZero: true },
      effects: [`mmap ${item.mappingId} close()`, 'generation state -> released'],
    });
    releaseSteps.push(step);
  });

  // ---- 7. 恢复流量 ----
  if (incident && verifyStep) {
    const immediateReleaseUids = releaseSteps
      .filter((_, index) => releaseOrder[index].refCount === 0)
      .map((step) => step.uid);
    add({
      phase: 'resume',
      action: 'resume-traffic',
      title: '解除冻结并恢复推理流量',
      description: '一致性闸门通过后，加载器重新接受请求；新请求只会获取一致基线集的句柄。',
      target: { type: 'loader' },
      dependsOn: [verifyStep.uid, ...immediateReleaseUids],
      guard: { requiresVerificationPassed: true },
      effects: ['loader.frozen = false'],
    });
  }

  // 分配公开 order/id，并把内部 uid 依赖改写为公开 id。
  const uidToId = new Map();
  steps.forEach((step, index) => {
    step.order = index + 1;
    step.id = `step-${String(index + 1).padStart(2, '0')}-${step.action}`;
    uidToId.set(step.uid, step.id);
  });
  for (const step of steps) {
    step.dependsOn = step.dependsOn.map((uid) => uidToId.get(uid) ?? uid);
    if (step.guard && Array.isArray(step.guard.blockedBy)) {
      step.guard.blockedBy = step.guard.blockedBy.map((uid) => uidToId.get(uid) ?? uid);
    }
    delete step.uid;
  }

  const planStatus = incident
    ? (rollbackStep ? 'recovery' : 'containment-only')
    : releaseOrder.length > 0 ? 'cleanup' : 'healthy';

  return { steps, rollbackOrder, releaseOrder, planStatus };
}
