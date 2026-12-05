import { test } from 'node:test';
import assert from 'node:assert/strict';
import { analyzeScenario } from '../src/analyze.js';
import { buildIncidentFixture, buildHealthyScenario, weightMmap, SHARD_IDS, SIZE } from './helpers.js';
import { FakeMmap, makeWeightBytes } from '../src/mmap.js';

const actionIndex = (order, action) => order.findIndex((step) => step.action === action);

test('事故场景：逐版本计算完整性与可加载性', () => {
  const { scenario, digests } = buildIncidentFixture();
  const report = analyzeScenario(scenario);

  assert.equal(report.shardCount, 3);
  assert.equal(report.versions.length, 4);

  const old0 = report.versions.find((v) => v.generationId === 'shard-0@old');
  const new0 = report.versions.find((v) => v.generationId === 'shard-0@new');
  const s1 = report.versions.find((v) => v.generationId === 'shard-1@1');

  assert.equal(old0.integrity.status, 'verified');
  assert.equal(old0.loadability.loadable, true);
  assert.equal(old0.integrity.manifest.matched, true);
  assert.equal(old0.retention.releaseState, 'waiting-refs');
  assert.equal(old0.retention.refCount, 2);

  // 被覆盖的新文件自身完整（实算摘要 == 声明摘要），但与同版本权威摘要冲突。
  assert.equal(new0.integrity.status, 'digest-conflict');
  assert.equal(new0.loadability.loadable, false);
  assert.equal(new0.integrity.self.digestMatch, true);
  assert.equal(new0.integrity.self.mmapComplete, true);
  assert.equal(new0.integrity.manifest.matched, false);
  assert.equal(new0.integrity.manifest.expectedDigest, digests.d0old);
  const conflictCode = new0.integrity.issues.find((i) => i.code === 'SAME_VERSION_DIGEST_CONFLICT');
  assert.ok(conflictCode, '必须报 SAME_VERSION_DIGEST_CONFLICT');
  assert.equal(conflictCode.sameVersionLabel, true);
  assert.equal(new0.loadability.blockers[0].code, 'SAME_VERSION_DIGEST_CONFLICT');

  assert.equal(s1.integrity.status, 'verified');
  assert.equal(s1.loadability.loadable, true);
  assert.equal(report.summary.conflictCount, 1);
});

test('混合权重：直接切 current 导致部分 shard 漂移，请求级混用被检出', () => {
  const { scenario } = buildIncidentFixture();
  const report = analyzeScenario(scenario);
  const mixed = report.mixedWeights;

  assert.equal(mixed.mixed, true);
  assert.equal(mixed.severity, 'critical');
  assert.deepEqual(mixed.driftedShards, ['shard-0']);
  assert.deepEqual(mixed.affectedShards, ['shard-0']);
  assert.ok(mixed.reasons.includes('PARTIAL_POINTER_SWITCH'));
  assert.ok(mixed.reasons.includes('CURRENT_MANIFEST_DIGEST_MISMATCH'));
  assert.ok(mixed.reasons.includes('SAME_VERSION_DIGEST_CONFLICT_AT_CURRENT'));

  assert.notEqual(mixed.currentSet.fingerprint, mixed.baselineSet.fingerprint);
  assert.equal(mixed.currentSet.selections['shard-0'].generationId, 'shard-0@new');
  assert.equal(mixed.baselineSet.selections['shard-0'].generationId, 'shard-0@old');
  assert.equal(report.baselineSourceByShard['shard-0'], 'rollback-event');
  assert.equal(report.baselineSourceByShard['shard-1'], 'manifest');

  const mixedIds = mixed.mixedRequests.map((request) => request.id).sort();
  assert.deepEqual(mixedIds, ['req-all-new', 'req-mixed-after-switch']);
  const oldRequest = mixed.mixedRequests.find((r) => r.id === 'req-inflight-old');
  assert.equal(oldRequest, undefined, '切换前的一致旧请求不应被判为混用');

  assert.equal(report.coherence.coherent, false);
  assert.equal(report.coherence.partialSwitch, true);
  assert.equal(report.summary.mixedRequestCount, 2);
});

test('残留映射：持有引用的旧 mmap 被列出，current 映射不算残留', () => {
  const { scenario } = buildIncidentFixture();
  const report = analyzeScenario(scenario);

  assert.equal(report.mappings.length, 4);
  assert.equal(report.residualMappings.length, 1);
  const residual = report.residualMappings[0];
  assert.equal(residual.generationId, 'shard-0@old');
  assert.equal(residual.mappingId, 'mmap-shard0-old');
  assert.equal(residual.role, 'inflight-held');
  assert.equal(residual.refCount, 2);
  assert.equal(residual.residualReason, 'in-flight-request-holds-reference');
  assert.equal(residual.complete, true);
  assert.ok(report.summary.residualBytes > 0);

  const currentNew = report.mappings.find((m) => m.generationId === 'shard-0@new');
  assert.equal(currentNew.isCurrent, true);
  assert.equal(currentNew.residual, false);
});

test('恢复顺序：遏制→隔离→回滚→闸门→释放→恢复，且确定性可复现', () => {
  const { scenario } = buildIncidentFixture();
  const first = analyzeScenario(scenario);
  const second = analyzeScenario(structuredClone(scenario));

  assert.deepEqual(first.recoveryOrder, second.recoveryOrder);
  assert.equal(first.planStatus, 'recovery');

  const actions = first.recoveryOrder.map((step) => step.action);
  assert.deepEqual(actions, [
    'freeze-traffic',
    'quarantine-generation',
    'rollback-current-pointer',
    'verify-recovered-coherence',
    'release-mapping',
    'resume-traffic',
  ]);

  const positions = Object.fromEntries(actions.map((action, index) => [action, index]));
  assert.ok(positions['freeze-traffic'] < positions['quarantine-generation']);
  assert.ok(positions['quarantine-generation'] < positions['rollback-current-pointer']);
  assert.ok(positions['rollback-current-pointer'] < positions['verify-recovered-coherence']);
  assert.ok(positions['verify-recovered-coherence'] < positions['release-mapping']);
  assert.ok(positions['release-mapping'] < positions['resume-traffic']);

  for (const [index, step] of first.recoveryOrder.entries()) {
    assert.equal(step.order, index + 1);
    assert.ok(step.id.startsWith(`step-${String(index + 1).padStart(2, '0')}-`));
    for (const dep of step.dependsOn) assert.ok(first.recoveryOrder.some((candidate) => candidate.id === dep));
  }

  const rollback = first.recoveryOrder.find((step) => step.action === 'rollback-current-pointer');
  assert.equal(rollback.guard.requireAllTargetsLoadable, true);
  assert.equal(rollback.targets[0].shardId, 'shard-0');
  assert.equal(rollback.targets[0].toGenerationId, 'shard-0@old');
  assert.equal(rollback.targets[0].targetLoadable, true);
  assert.deepEqual(rollback.sourceEventSeqs, [1, 2]);

  assert.equal(first.rollbackOrder.length, 2);
  assert.equal(first.rollbackOrder[0].resolvedGenerationId, 'shard-0@old');
  assert.equal(first.rollbackOrder[0].targetLoadable, true);

  assert.equal(first.releaseOrder.length, 1);
  assert.equal(first.releaseOrder[0].generationId, 'shard-0@new');
  assert.equal(first.releaseOrder[0].releaseWhen, 'immediate-after-pointer-rollback');
});

test('部分 mmap：不可加载并在回滚前插入修复步骤，回滚守卫标记阻塞', () => {
  const { scenario } = buildIncidentFixture({ partialOldShard0: true });
  const report = analyzeScenario(scenario);

  const old0 = report.versions.find((v) => v.generationId === 'shard-0@old');
  assert.equal(old0.integrity.status, 'partial-mmap');
  assert.equal(old0.loadability.loadable, false);
  assert.equal(old0.integrity.issues[0].code, 'PARTIAL_MMAP');
  assert.equal(old0.mmap.complete, false);
  assert.equal(old0.mmap.mappedBytes, SIZE / 2);
  assert.ok(old0.mmap.coverage < 0.51);

  const rollbackEvent = report.rollbackOrder[1];
  assert.equal(rollbackEvent.targetStatus, 'partial-mmap');
  assert.equal(rollbackEvent.targetLoadable, false);

  const restoreIndex = actionIndex(report.recoveryOrder, 'restore-shard');
  const rollbackIndex = actionIndex(report.recoveryOrder, 'rollback-current-pointer');
  assert.ok(restoreIndex >= 0);
  assert.ok(restoreIndex < rollbackIndex);

  const restore = report.recoveryOrder[restoreIndex];
  assert.equal(restore.target.shardId, 'shard-0');
  assert.ok(restore.target.reasonCodes.includes('PARTIAL_MMAP'));

  const rollback = report.recoveryOrder[rollbackIndex];
  assert.equal(rollback.guard.requireAllTargetsLoadable, false);
  assert.deepEqual(rollback.guard.blockedBy, [restore.id]);
  assert.ok(rollback.dependsOn.includes(restore.id));
});

test('元数据-only 扁平输入与字段别名（id/hash/currentPointer 摘要键）', () => {
  const digestA = 'a'.repeat(64);
  const digestB = 'b'.repeat(64);
  const digestC = 'c'.repeat(64);
  const report = analyzeScenario({
    manifest: [
      { shardId: 's0', digest: digestA, size: 10 },
      { shardId: 's1', digest: digestC, size: 10 },
    ],
    shards: [
      { id: 's0', hash: digestA, size: 10, mmap: { id: 'm0', mappedBytes: 10, size: 10 }, refCount: 0 },
      { id: 's0', hash: digestB, size: 10, mmap: { id: 'm1', mappedBytes: 10, size: 10 }, refs: 0 },
      { id: 's1', hash: digestC, size: 10, mapping: { id: 'm2', mappedBytes: 10, size: 10 }, references: 0 },
    ],
    currentPointer: { s0: digestB, s1: digestC },
    rollbackEvents: [{ seq: 1, shardId: 's0', to: digestA, reason: 'conflict' }],
  });

  assert.equal(report.shardCount, 2);
  assert.equal(report.summary.generationCount, 3);
  assert.equal(report.mixedWeights.mixed, true);
  assert.deepEqual(report.mixedWeights.driftedShards, ['s0']);
  const conflict = report.versions.find((v) => v.shardId === 's0' && v.digest === digestB);
  assert.equal(conflict.integrity.status, 'digest-conflict');
  assert.equal(report.recoveryOrder.some((s) => s.action === 'rollback-current-pointer'), true);
});

test('健康一致场景：无混合、无恢复步骤、无残留', () => {
  const { scenario } = buildHealthyScenario();
  const report = analyzeScenario(scenario);

  assert.equal(report.mixedWeights.mixed, false);
  assert.deepEqual(report.mixedWeights.reasons, []);
  assert.equal(report.planStatus, 'healthy');
  assert.deepEqual(report.recoveryOrder, []);
  assert.deepEqual(report.residualMappings, []);
  assert.ok(report.versions.every((v) => v.integrity.status === 'verified' && v.loadability.loadable));
  assert.equal(report.summary.recoveryRequired, false);
});

test('整组一致升级不算混合，但旧映射进入释放计划', () => {
  const old = buildHealthyScenario();
  const newMmaps = SHARD_IDS.map((id) => weightMmap(`new/${id}`, `new-mmap-${id}`));
  const newDigests = newMmaps.map((mmap) => mmap.digest());
  const version = 'v4';
  const manifest = SHARD_IDS.map((shardId, index) => ({
    shardId, version, digest: newDigests[index], size: SIZE,
  }));
  const shards = [
    ...old.scenario.shards.map((record) => ({ ...record, refCount: 0 })),
    ...SHARD_IDS.map((shardId, index) => ({
      shardId, generationId: `${shardId}@v4`, version,
      digest: newDigests[index], size: SIZE, mmap: newMmaps[index],
      refCount: 0, batchId: 'batch-v4',
    })),
  ];
  const currentPointer = Object.fromEntries(SHARD_IDS.map((shardId) => [shardId, `${shardId}@v4`]));
  const report = analyzeScenario({ modelVersion: version, manifest, shards, currentPointer, rollbackEvents: [] });

  assert.equal(report.mixedWeights.mixed, false);
  assert.equal(report.coherence.currentManifestMatched, true);
  assert.deepEqual(report.mixedWeights.driftedShards, []);
  assert.ok(report.releaseOrder.length >= 3);
  assert.ok(report.recoveryOrder.every((step) => step.action === 'release-mapping'));
});

test('无清单时整组切到新队列属于 fullSwitch，但不判定为部分混用', () => {
  const old = buildHealthyScenario();
  const newMmaps = SHARD_IDS.map((id) => weightMmap(`new-cohort/${id}`, `new-cohort-mmap-${id}`));
  const newDigests = newMmaps.map((mmap) => mmap.digest());
  const shards = [
    ...old.scenario.shards.map((record) => ({ ...record, refCount: 0 })),
    ...SHARD_IDS.map((shardId, index) => ({
      shardId, generationId: `${shardId}@v4`, version: 'v4',
      digest: newDigests[index], size: SIZE, mmap: newMmaps[index],
      refCount: 0, batchId: 'batch-v4',
    })),
  ];
  const currentPointer = Object.fromEntries(SHARD_IDS.map((shardId) => [shardId, `${shardId}@v4`]));
  const report = analyzeScenario({ shards, currentPointer, rollbackEvents: [] });

  assert.equal(report.coherence.fullSwitch, true);
  assert.equal(report.coherence.partialSwitch, false);
  assert.equal(report.mixedWeights.mixed, false);
});

test('释放顺序按 无引用优先、shardId、sequence 确定性排列', () => {
  const shardIds = ['s0', 's1', 's2', 's3'];
  const shards = [];
  const manifest = [];
  for (const shardId of shardIds) {
    const currentMmap = new FakeMmap({ id: `cur-${shardId}`, bytes: makeWeightBytes(`cur/${shardId}`, 32) });
    const oldMmap = new FakeMmap({ id: `old-${shardId}`, bytes: makeWeightBytes(`old/${shardId}`, 32) });
    const currentDigest = currentMmap.digest();
    const oldDigest = oldMmap.digest();
    manifest.push({ shardId, digest: currentDigest, size: 32 });
    shards.push({
      shardId, generationId: `${shardId}-cur`, digest: currentDigest, size: 32,
      mmap: currentMmap, refCount: 0, sequence: 2,
    });
    shards.push({
      shardId, generationId: `${shardId}-old`, digest: oldDigest, size: 32,
      mmap: oldMmap, refCount: 0, sequence: 1,
    });
  }
  const currentPointer = Object.fromEntries(shardIds.map((id) => [id, `${id}-cur`]));
  const report = analyzeScenario({ manifest, shards, currentPointer, rollbackEvents: [] });
  assert.deepEqual(report.releaseOrder.map((item) => item.shardId), shardIds);
  assert.deepEqual(report.releaseOrder.map((item) => item.generationId), shardIds.map((id) => `${id}-old`));
});

test('实算摘要能发现 mmap 内容与声明摘要不一致', () => {
  const mmap = new FakeMmap({ id: 'tampered', bytes: makeWeightBytes('real-content', 64) });
  const report = analyzeScenario({
    shards: [{
      shardId: 's', digest: 'f'.repeat(64), size: 64, mmap, refCount: 0,
    }],
    currentPointer: { s: 'f'.repeat(64) },
  });
  const version = report.versions[0];
  assert.equal(version.integrity.status, 'digest-mismatch');
  assert.equal(version.loadability.loadable, false);
  assert.equal(version.integrity.self.digestMatch, false);
});
