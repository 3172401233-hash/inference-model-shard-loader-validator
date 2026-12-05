import { getMmapCoverage, hashMmap } from './mmap.js';
import {
  normalizeScenario,
  matchGeneration,
  stableFingerprint,
  parseRef,
} from './normalize.js';
import { buildRecoveryPlan } from './recovery.js';
import { ISSUE_CODES } from './errors.js';

function short(value, length = 12) {
  if (!value) return null;
  return value.length <= length ? value : `${value.slice(0, length)}…`;
}

const STATUS_PRECEDENCE = [
  [ISSUE_CODES.MMAP_CLOSED, 'mapping-closed'],
  [ISSUE_CODES.MMAP_MISSING, 'mapping-unavailable'],
  [ISSUE_CODES.PARTIAL_MMAP, 'partial-mmap'],
  [ISSUE_CODES.SIZE_MISMATCH, 'size-mismatch'],
  [ISSUE_CODES.MANIFEST_SIZE_MISMATCH, 'size-mismatch'],
  [ISSUE_CODES.DIGEST_MISMATCH, 'digest-mismatch'],
  [ISSUE_CODES.SAME_VERSION_DIGEST_CONFLICT, 'digest-conflict'],
  [ISSUE_CODES.MANIFEST_DIGEST_CONFLICT, 'digest-conflict'],
  [ISSUE_CODES.QUARANTINED, 'quarantined'],
  [ISSUE_CODES.VALIDATION_NOT_COMPLETED, 'unverified'],
];

function deriveStatus(codes) {
  const codeSet = new Set(codes);
  for (const [code, status] of STATUS_PRECEDENCE) {
    if (codeSet.has(code)) return status;
  }
  return 'verified';
}

/**
 * 评估单个版本（一个 shard 的一次不可变内容代际）的完整性与可加载性。
 * 完整性分两层：
 *  - self：mmap 覆盖完整、size 一致、实算摘要与该版本声明摘要一致；
 *  - manifest：摘要/size 与权威清单（控制面 manifest）一致。
 * 事故中的“同版本不同摘要覆盖”是 self 完全正常但 manifest 冲突。
 */
export function assessGeneration(record, manifestByShard = new Map()) {
  const issues = [];
  const coverage = getMmapCoverage(record.mmap, record.size ?? record.mmap?.size);
  const mmapId = record.mmap?.id ?? null;

  if (!record.mmap || typeof record.mmap !== 'object') {
    issues.push({
      code: ISSUE_CODES.MMAP_MISSING,
      severity: 'critical',
      message: `shard ${record.shardId} 版本 ${record.generationId} 缺少 mmap 描述`,
    });
  } else if (coverage.closed) {
    issues.push({
      code: ISSUE_CODES.MMAP_CLOSED,
      severity: 'critical',
      message: `mmap ${mmapId} 已关闭，映射不可用`,
      mappingId: mmapId,
    });
  } else if (!coverage.complete) {
    issues.push({
      code: ISSUE_CODES.PARTIAL_MMAP,
      severity: 'major',
      message: `部分 mmap：仅映射 ${coverage.mappedBytes}/${coverage.total} 字节（覆盖率 ${(coverage.coverage * 100).toFixed(1)}%）`,
      mappingId: mmapId,
      mappedBytes: coverage.mappedBytes,
      totalBytes: coverage.total,
      coverage: Number(coverage.coverage.toFixed(4)),
    });
  }

  const mmapTotal = record.mmap && typeof record.mmap === 'object'
    ? (record.mmap.size ?? record.mmap.length ?? null)
    : null;
  if (record.size == null) {
    issues.push({
      code: ISSUE_CODES.SIZE_NOT_DECLARED,
      severity: 'minor',
      message: `shard ${record.shardId} 版本 ${record.generationId} 未声明 size`,
    });
  } else if (mmapTotal != null && Number(mmapTotal) !== record.size) {
    issues.push({
      code: ISSUE_CODES.SIZE_MISMATCH,
      severity: 'critical',
      message: `声明 size=${record.size} 与 mmap size=${Number(mmapTotal)} 不一致`,
      expectedSize: record.size,
      actualSize: Number(mmapTotal),
    });
  }

  const computedDigest = hashMmap(record.mmap);
  let selfDigestMatch = null;
  if (computedDigest && record.digest) {
    selfDigestMatch = computedDigest === record.digest;
    if (!selfDigestMatch) {
      issues.push({
        code: ISSUE_CODES.DIGEST_MISMATCH,
        severity: 'critical',
        message: `mmap 实算摘要 ${short(computedDigest)} 与声明摘要 ${short(record.digest)} 不一致（内容损坏或映射错误）`,
        expectedDigest: record.digest,
        actualDigest: computedDigest,
      });
    }
  }

  if (record.reportedVerified === false) {
    issues.push({
      code: ISSUE_CODES.VALIDATION_NOT_COMPLETED,
      severity: 'major',
      message: '该版本尚未完成摘要校验',
    });
  }
  if (record.quarantined) {
    issues.push({
      code: ISSUE_CODES.QUARANTINED,
      severity: 'major',
      message: '该版本已被隔离，禁止服务',
    });
  }

  const manifestEntry = manifestByShard.get(record.shardId);
  const expectedDigest = record.expectedDigest ?? manifestEntry?.digest ?? null;
  const expectedSize = record.expectedSize ?? manifestEntry?.size ?? null;
  let manifestMatched = null;

  if (manifestEntry || record.expectedDigest) {
    if (expectedDigest && record.digest) {
      manifestMatched = record.digest === expectedDigest
        && (computedDigest ? computedDigest === expectedDigest : true);
      if (record.digest !== expectedDigest) {
        const sameVersionLabel = record.version && manifestEntry?.version
          ? record.version === manifestEntry.version
          : true;
        issues.push({
          code: sameVersionLabel
            ? ISSUE_CODES.SAME_VERSION_DIGEST_CONFLICT
            : ISSUE_CODES.MANIFEST_DIGEST_CONFLICT,
          severity: 'critical',
          message: sameVersionLabel
            ? `同一版本标签 ${record.version ?? '(未命名)'} 下出现不同摘要：观测 ${short(record.digest)} ≠ 权威 ${short(expectedDigest)}`
            : `版本 ${record.version ?? '(未命名)'} 摘要与清单不一致：观测 ${short(record.digest)} ≠ 权威 ${short(expectedDigest)}`,
          expectedDigest,
          observedDigest: record.digest,
          computedDigest,
          version: record.version,
          manifestVersion: manifestEntry?.version ?? null,
          sameVersionLabel,
        });
      }
    }
    if (expectedSize != null && record.size != null && Number(record.size) !== Number(expectedSize)) {
      issues.push({
        code: ISSUE_CODES.MANIFEST_SIZE_MISMATCH,
        severity: 'critical',
        message: `size=${record.size} 与清单期望 ${expectedSize} 不一致`,
        expectedSize: Number(expectedSize),
        actualSize: record.size,
      });
    }
  }

  const status = deriveStatus(issues.map((issue) => issue.code));
  const blockingIssues = issues.filter((issue) => issue.severity !== 'minor');
  const integrityOk = blockingIssues.length === 0;
  const loadable = integrityOk && !record.quarantined && !coverage.closed && coverage.available;

  return {
    shardId: record.shardId,
    generationId: record.generationId,
    version: record.version,
    digest: record.digest,
    computedDigest,
    size: record.size,
    batchId: record.batchId,
    sequence: record.sequence,
    refCount: record.refCount,
    reportedVerified: record.reportedVerified,
    mmap: {
      id: mmapId,
      available: coverage.available,
      closed: coverage.closed,
      complete: coverage.complete,
      mappedBytes: coverage.mappedBytes,
      totalBytes: coverage.total,
      coverage: Number(coverage.coverage.toFixed(4)),
      ranges: coverage.ranges,
    },
    integrity: {
      status,
      ok: integrityOk,
      self: {
        mmapComplete: coverage.complete && coverage.available && !coverage.closed,
        sizeMatch: record.size != null && (mmapTotal == null || Number(mmapTotal) === record.size),
        digestMatch: selfDigestMatch,
      },
      manifest: {
        checked: Boolean(manifestEntry || record.expectedDigest),
        matched: manifestMatched,
        expectedDigest,
        expectedSize: expectedSize == null ? null : Number(expectedSize),
      },
      issues,
    },
    loadability: {
      loadable,
      blockers: blockingIssues.map((issue) => ({ code: issue.code, severity: issue.severity, message: issue.message })),
    },
  };
}

function analyzeRequest(request, ctx, gensByShard, genById, currentByShard, baselineByShard) {
  const handles = request.handles.map((handle) => {
    let gen = null;
    if (handle.generationId && genById.has(handle.generationId)) {
      gen = genById.get(handle.generationId);
    } else if (handle.shardId && gensByShard.has(handle.shardId)) {
      const resolved = matchGeneration(parseRef(handle), gensByShard.get(handle.shardId));
      gen = resolved?.gen ?? null;
    } else if (handle.generationId && gensByShard.has(handle.generationId)) {
      // 句柄直接给了 shardId 字符串：按当前指针解析。
      gen = currentByShard.get(handle.generationId) ?? null;
      return { shardId: handle.generationId, generationId: gen?.generationId ?? null, digest: gen?.digest ?? null, side: null, resolved: Boolean(gen), via: 'current-pointer' };
    }
    if (!gen && handle.digest) {
      gen = [...genById.values()].find((candidate) => candidate.digest === handle.digest) ?? null;
    }
    if (!gen) {
      return { shardId: handle.shardId, generationId: handle.generationId, digest: handle.digest, side: 'unresolved', resolved: false };
    }
    const current = currentByShard.get(gen.shardId);
    const baseline = baselineByShard.get(gen.shardId);
    let side = 'other';
    if (current?.generationId === gen.generationId && baseline?.generationId === gen.generationId) side = 'common';
    else if (current?.generationId === gen.generationId) side = 'current';
    else if (baseline?.generationId === gen.generationId) side = 'baseline';
    return { shardId: gen.shardId, generationId: gen.generationId, digest: gen.digest, batchId: gen.batchId, side, resolved: true };
  });

  const resolvedHandles = handles.filter((handle) => handle.resolved);
  const sides = new Set(resolvedHandles.map((handle) => handle.side));
  const cohorts = new Set(resolvedHandles.map((handle) => handle.batchId).filter(Boolean));
  const touchesDriftedCurrent = sides.has('current');
  const touchesBaselineSet = sides.has('baseline') || sides.has('common');
  const cohortMix = cohorts.size > 1;
  const mixed = (touchesDriftedCurrent && touchesBaselineSet) || cohortMix;

  return {
    id: request.id,
    mixed,
    reasons: [
      ...(touchesDriftedCurrent && touchesBaselineSet ? ['REQUEST_SPANS_CURRENT_AND_BASELINE'] : []),
      ...(cohortMix ? ['REQUEST_SPANS_LOAD_COHORTS'] : []),
    ],
    handles,
    cohortIds: [...cohorts],
  };
}

/**
 * 分析一个 shard 并发加载场景，输出每个版本的完整性/可加载性、
 * 混合权重判定、残留映射与确定性恢复顺序。
 *
 * @param {object} input 场景输入（字段见 README）
 * @returns {object} 完整分析报告
 */
export function analyzeScenario(input) {
  const ctx = normalizeScenario(input);

  const gensByShard = new Map();
  for (const record of ctx.records) {
    if (!gensByShard.has(record.shardId)) gensByShard.set(record.shardId, []);
    gensByShard.get(record.shardId).push(record);
  }
  const genById = new Map(ctx.records.map((record) => [record.generationId, record]));

  const assessments = ctx.records.map((record) => assessGeneration(record, ctx.manifestByShard));
  const assessmentById = new Map(assessments.map((assessment) => [assessment.generationId, assessment]));

  // ---- 解析 current pointer ----
  const currentByShard = new Map();
  for (const shardId of ctx.shardOrder) {
    const generations = gensByShard.get(shardId);
    const ref = ctx.pointerByShard.get(shardId);
    let resolved = ref ? matchGeneration(ref, generations) : null;
    if (!resolved && generations.length === 1) resolved = { gen: generations[0], matchBy: 'only-generation' };
    currentByShard.set(shardId, resolved?.gen ?? null);
  }

  // ---- 选择基线（最后已知一致集）：回滚事件目标 > 权威清单 > 最早的已校验版本 ----
  const baselineByShard = new Map();
  const baselineSourceByShard = new Map();
  for (const shardId of ctx.shardOrder) {
    const generations = gensByShard.get(shardId);
    let chosen = null;
    let source = null;

    const eventsForShard = ctx.events
      .filter((event) => event.shardId === shardId && event.to)
      .sort((a, b) => a.seq - b.seq || a.index - b.index);
    for (const event of eventsForShard.slice().reverse()) {
      const matched = matchGeneration(event.to, generations);
      if (matched) {
        chosen = matched.gen;
        source = 'rollback-event';
        break;
      }
    }

    if (!chosen) {
      const entry = ctx.manifestByShard.get(shardId);
      if (entry?.digest) {
        chosen = generations.find((gen) => gen.digest === entry.digest)
          ?? generations.find((gen) => gen.expectedDigest === entry.digest)
          ?? null;
        if (chosen) source = 'manifest';
      }
    }

    if (!chosen) {
      const ranked = generations.slice().sort((a, b) => a.sequence - b.sequence || a.globalIndex - b.globalIndex);
      chosen = ranked.find((gen) => assessmentById.get(gen.generationId)?.integrity.status === 'verified') ?? ranked[0] ?? null;
      source = 'oldest-generation';
    }

    baselineByShard.set(shardId, chosen);
    baselineSourceByShard.set(shardId, source);
  }

  // ---- 给每个版本补上 current/baseline/引用保留状态 ----
  const versions = assessments.map((assessment) => {
    const record = genById.get(assessment.generationId);
    const isCurrent = currentByShard.get(assessment.shardId)?.generationId === assessment.generationId;
    const isBaseline = baselineByShard.get(assessment.shardId)?.generationId === assessment.generationId;
    const coverage = assessment.mmap;
    let releaseState;
    if (record.released || coverage.closed) releaseState = 'released';
    else if (isCurrent) releaseState = 'pinned-current';
    else if (record.refCount > 0) releaseState = 'waiting-refs';
    else releaseState = 'releasable';

    const releaseBlockers = [];
    if (isCurrent) {
      releaseBlockers.push({ code: ISSUE_CODES.CURRENT_POINTER, message: '该版本仍是 current 指针目标，不能释放' });
    }
    if (!isCurrent && record.refCount > 0) {
      releaseBlockers.push({
        code: ISSUE_CODES.REFERENCES_HELD,
        message: `仍有 ${record.refCount} 个句柄引用该映射`,
        refCount: record.refCount,
      });
    }
    return {
      ...assessment,
      isCurrent,
      isBaseline,
      retention: {
        refCount: record.refCount,
        releaseState,
        releasableNow: releaseState === 'releasable',
        releaseBlockers,
      },
    };
  });

  const versionById = new Map(versions.map((version) => [version.generationId, version]));

  // ---- 权重集指纹 ----
  const buildSelection = (mapByShard) => {
    const selections = {};
    const fingerprintEntries = [];
    for (const shardId of ctx.shardOrder) {
      const gen = mapByShard.get(shardId);
      if (!gen) {
        selections[shardId] = null;
        fingerprintEntries.push([shardId, null]);
        continue;
      }
      const version = versionById.get(gen.generationId);
      selections[shardId] = {
        generationId: gen.generationId,
        digest: gen.digest,
        version: gen.version,
        batchId: gen.batchId,
        integrityStatus: version?.integrity.status ?? null,
        loadable: version?.loadability.loadable ?? false,
        refCount: gen.refCount,
      };
      fingerprintEntries.push([shardId, gen.generationId]);
    }
    return { selections, fingerprint: stableFingerprint(fingerprintEntries) };
  };

  const currentSet = buildSelection(currentByShard);
  const baselineSet = buildSelection(baselineByShard);

  const driftedShards = ctx.shardOrder
    .filter((shardId) => {
      const current = currentByShard.get(shardId);
      const baseline = baselineByShard.get(shardId);
      return current && baseline && current.generationId !== baseline.generationId;
    })
    .sort();
  const missingCurrentShards = ctx.shardOrder.filter((shardId) => !currentByShard.get(shardId));

  // ---- 同版本标签下的摘要冲突（覆盖事故的根因） ----
  const collisionGroups = new Map();
  for (const record of ctx.records) {
    const label = record.version ?? '\u0000unlabeled';
    const key = `${record.shardId}::${label}`;
    if (!collisionGroups.has(key)) {
      collisionGroups.set(key, { shardId: record.shardId, version: record.version, generations: [] });
    }
    collisionGroups.get(key).generations.push(record);
  }
  const versionCollisions = [...collisionGroups.values()]
    .map((group) => {
      const digests = [...new Set(group.generations.map((gen) => gen.digest).filter(Boolean))];
      if (digests.length < 2) return null;
      const currentGen = currentByShard.get(group.shardId);
      return {
        shardId: group.shardId,
        version: group.version,
        digestCount: digests.length,
        digests,
        generationIds: group.generations.map((gen) => gen.generationId),
        currentGenerationId: currentGen?.generationId ?? null,
        currentDigest: currentGen?.digest ?? null,
      };
    })
    .filter(Boolean)
    .sort((a, b) => a.shardId.localeCompare(b.shardId));

  const manifestMismatches = ctx.shardOrder
    .sort()
    .map((shardId) => {
      const entry = ctx.manifestByShard.get(shardId);
      const current = currentByShard.get(shardId);
      if (!entry?.digest || !current || current.digest === entry.digest) return null;
      const assessment = assessmentById.get(current.generationId);
      return {
        shardId,
        currentGenerationId: current.generationId,
        currentDigest: current.digest,
        expectedDigest: entry.digest,
        expectedSize: entry.size,
        status: assessment?.integrity.status ?? 'unknown',
      };
    })
    .filter(Boolean);

  const currentCohorts = [...new Set(
    ctx.shardOrder.map((shardId) => currentByShard.get(shardId)?.batchId).filter(Boolean),
  )].sort();

  const mixedRequests = ctx.requests
    .map((request) => analyzeRequest(request, ctx, gensByShard, genById, currentByShard, baselineByShard))
    .filter((request) => request.mixed);

  const conflictVersions = versions
    .filter((version) => version.integrity.status === 'digest-conflict')
    .map((version) => ({
      shardId: version.shardId,
      generationId: version.generationId,
      version: version.version,
      digest: version.digest,
      expectedDigest: version.integrity.manifest.expectedDigest,
      kind: version.integrity.issues.some((issue) => issue.code === ISSUE_CODES.SAME_VERSION_DIGEST_CONFLICT)
        ? 'same-version-different-digest'
        : 'manifest-digest-mismatch',
      isCurrent: version.isCurrent,
      loadable: version.loadability.loadable,
    }))
    .sort((a, b) => a.shardId.localeCompare(b.shardId) || a.generationId.localeCompare(b.generationId));

  const reasons = [];
  if (driftedShards.length > 0 && driftedShards.length < ctx.shardOrder.length) {
    reasons.push('PARTIAL_POINTER_SWITCH');
  }
  if (manifestMismatches.length > 0) reasons.push('CURRENT_MANIFEST_DIGEST_MISMATCH');
  if (currentCohorts.length > 1) reasons.push('MULTIPLE_LOAD_COHORTS');
  if (mixedRequests.length > 0) reasons.push('MIXED_INFLIGHT_REQUESTS');
  const currentOnConflictingVersion = ctx.shardOrder.some((shardId) => {
    const current = currentByShard.get(shardId);
    const version = current ? versionById.get(current.generationId) : null;
    return version?.integrity.status === 'digest-conflict';
  });
  if (currentOnConflictingVersion) {
    reasons.push('SAME_VERSION_DIGEST_CONFLICT_AT_CURRENT');
  }
  if (missingCurrentShards.length > 0) reasons.push('MISSING_CURRENT_POINTER');

  const mixed = reasons.length > 0;
  const currentHasCritical = ctx.shardOrder.some((shardId) => {
    const current = currentByShard.get(shardId);
    const version = current ? versionById.get(current.generationId) : null;
    return version && !version.loadability.loadable;
  });
  const severity = !mixed ? 'ok' : (currentHasCritical || mixedRequests.length > 0 || manifestMismatches.length > 0)
    ? 'critical'
    : 'warning';

  const mixedWeights = {
    mixed,
    severity,
    reasons,
    summary: mixed
      ? `current 指针集合跨越 ${driftedShards.length} 个漂移 shard：${driftedShards.join(', ') || '(见清单冲突)'} 已切到同版本不同摘要的新代际，其余 shard 仍在基线权重集，后续请求会混用两套权重。`
      : 'current 指针集合与基线/权威清单一致，未检测到混合权重。',
    shardCount: ctx.shardOrder.length,
    driftedShards,
    missingCurrentShards,
    affectedShards: [...new Set([...driftedShards, ...manifestMismatches.map((item) => item.shardId), ...conflictVersions.map((item) => item.shardId)])].sort(),
    conflicts: conflictVersions,
    versionCollisions,
    manifestMismatches,
    currentCohorts,
    currentSet,
    baselineSet: { ...baselineSet, sourceByShard: Object.fromEntries(baselineSourceByShard) },
    mixedRequests,
    mixedRequestCount: mixedRequests.length,
  };

  // ---- 残留映射清单（诊断时刻仍驻留的 mmap） ----
  const mappings = versions.map((version) => {
    const record = genById.get(version.generationId);
    const coverage = version.mmap;
    let role;
    if (record.released || coverage.closed) role = 'released';
    else if (record.quarantined) role = 'quarantined';
    else if (version.isCurrent) role = 'current';
    else if (record.refCount > 0) role = 'inflight-held';
    else role = 'superseded-unreferenced';

    const residual = Boolean(record.mmap) && !coverage.closed && !version.isCurrent && role !== 'released';
    let residualReason = null;
    if (residual) {
      if (!coverage.complete) residualReason = 'partial-mmap-resident';
      else if (record.refCount > 0) residualReason = 'in-flight-request-holds-reference';
      else residualReason = 'superseded-mapping-not-reaped';
    }
    return {
      mappingId: coverage.id ?? `${version.generationId}#mmap`,
      shardId: version.shardId,
      generationId: version.generationId,
      version: version.version,
      digest: version.digest,
      mappedBytes: coverage.mappedBytes,
      totalBytes: coverage.totalBytes,
      coverage: coverage.coverage,
      complete: coverage.complete,
      closed: coverage.closed,
      refCount: record.refCount,
      role,
      isCurrent: version.isCurrent,
      isBaseline: version.isBaseline,
      residual,
      residualReason,
      releaseState: version.retention.releaseState,
      loadable: version.loadability.loadable,
    };
  }).sort((a, b) => a.shardId.localeCompare(b.shardId) || a.generationId.localeCompare(b.generationId));

  const residualMappings = mappings.filter((mapping) => mapping.residual);

  // ---- 恢复顺序 ----
  const plan = buildRecoveryPlan({
    ctx,
    assessmentById,
    currentByShard,
    baselineByShard,
    driftedShards,
    mixedWeights,
  });

  const verifiedCount = versions.filter((version) => version.integrity.status === 'verified').length;
  const conflictCount = conflictVersions.length;
  const partialCount = versions.filter((version) => version.integrity.status === 'partial-mmap').length;
  const closedCount = versions.filter((version) => version.mmap.closed).length;
  const residualBytes = residualMappings.reduce((sum, mapping) => sum + mapping.mappedBytes, 0);

  return {
    schemaVersion: '1.0',
    analyzedAt: ctx.now,
    targetVersion: ctx.modelVersion,
    shardCount: ctx.shardOrder.length,
    versions,
    current: currentSet.selections,
    baseline: baselineSet.selections,
    baselineSourceByShard: Object.fromEntries(baselineSourceByShard),
    coherence: {
      coherent: !mixed,
      manifestDeclared: ctx.manifestByShard.size > 0,
      currentManifestMatched: manifestMismatches.length === 0 && ctx.manifestByShard.size > 0,
      driftedShards,
      fullSwitch: driftedShards.length === ctx.shardOrder.length && ctx.shardOrder.length > 0,
      partialSwitch: driftedShards.length > 0 && driftedShards.length < ctx.shardOrder.length,
    },
    mixedWeights,
    mappings,
    residualMappings,
    rollbackOrder: plan.rollbackOrder,
    releaseOrder: plan.releaseOrder,
    recoveryOrder: plan.steps,
    recoveryPlan: plan,
    planStatus: plan.planStatus,
    summary: {
      shardCount: ctx.shardOrder.length,
      generationCount: ctx.records.length,
      verifiedCount,
      conflictCount,
      partialMmapCount: partialCount,
      closedMmapCount: closedCount,
      currentUnloadableCount: ctx.shardOrder.filter((shardId) => {
        const current = currentByShard.get(shardId);
        return current && !versionById.get(current.generationId)?.loadability.loadable;
      }).length,
      mixed: mixedWeights.mixed,
      mixedRequestCount: mixedRequests.length,
      residualMappingCount: residualMappings.length,
      residualBytes,
      rollbackEventCount: ctx.events.length,
      releaseCandidateCount: plan.releaseOrder.length,
      recoveryStepCount: plan.steps.length,
      recoveryRequired: plan.planStatus === 'recovery' || plan.planStatus === 'containment-only',
      cleanupRequired: plan.planStatus === 'cleanup',
    },
  };
}

export const analyze = analyzeScenario;
export default analyzeScenario;
