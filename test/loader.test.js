import { test } from 'node:test';
import assert from 'node:assert/strict';
import {
  ShardLoader,
  createObjectStore,
  loadShardsFromStore,
  sha256Hex,
} from '../src/index.js';
import { FakeMmap, makeWeightBytes } from '../src/mmap.js';
import { ManifestCoherenceError } from '../src/errors.js';

const VERSION = 'llm-7b-v3';
const IDS = ['shard-0', 'shard-1', 'shard-2'];
const SIZE = 128;

async function buildCanonicalStore() {
  const store = createObjectStore();
  const digests = {};
  for (const shardId of IDS) {
    const bytes = makeWeightBytes(`canonical/${VERSION}/${shardId}`, SIZE);
    const info = await store.put(VERSION, shardId, bytes);
    digests[shardId] = info.digest;
  }
  return { store, digests };
}

function manifestEntries(digests, version = VERSION, size = SIZE) {
  return IDS.map((shardId) => ({ shardId, version, digest: digests[shardId], size }));
}

test('并发加载 + 原子提交：全部校验通过，句柄引用计数正确', async () => {
  const loader = new ShardLoader();
  const { store, digests } = await buildCanonicalStore();
  loader.declareManifest(VERSION, manifestEntries(digests));

  const results = await loadShardsFromStore(loader, store, VERSION, IDS, { batchId: 'batch-initial' });
  assert.equal(results.length, 3);
  for (const result of results) {
    assert.equal(result.assessment.integrity.status, 'verified');
    assert.equal(result.assessment.loadability.loadable, true);
  }

  const commit = loader.commitManifest(VERSION);
  assert.deepEqual([...loader.current.keys()].sort(), [...IDS].sort());
  assert.equal(commit.switches.length, 3);

  const handle0 = loader.acquire('shard-0');
  const handle0b = loader.acquire('shard-0');
  assert.equal(handle0.refCount(), 2);
  const expectedBytes = makeWeightBytes(`canonical/${VERSION}/shard-0`, SIZE);
  assert.ok(handle0.read(0, 32).equals(expectedBytes.subarray(0, 32)));

  handle0.release();
  handle0.release(); // 幂等
  assert.equal(loader.records.get(handle0.generationId).refCount, 1);
  handle0b.release();
  assert.equal(loader.records.get(handle0.generationId).refCount, 0);

  // current 版本即使引用归零也不回收
  assert.deepEqual(loader.reap(), []);
  assert.equal(loader.records.get(handle0.generationId).state, 'current');
  assert.equal(loader.records.get(handle0.generationId).mmap.closed, false);
});

test('覆盖发生在提交后：坏代际被暂存拒绝，current 保持一致', async () => {
  const loader = new ShardLoader();
  const { store, digests } = await buildCanonicalStore();
  loader.declareManifest(VERSION, manifestEntries(digests));
  await loadShardsFromStore(loader, store, VERSION, IDS, { batchId: 'batch-initial' });
  loader.commitManifest(VERSION);
  const oldPointers = Object.fromEntries(loader.current);

  const badBytes = makeWeightBytes(`overwrite/${VERSION}/shard-0`, SIZE);
  const badInfo = await store.overwrite(VERSION, 'shard-0', badBytes);
  const badSpec = await store.get(VERSION, 'shard-0');
  const loaded = await loader.loadCandidate({ ...badSpec, batchId: 'batch-overwrite' });

  assert.equal(loaded.assessment.integrity.status, 'digest-conflict');
  assert.equal(loaded.assessment.loadability.loadable, false);
  assert.equal(loaded.assessment.integrity.self.digestMatch, true);
  assert.equal(loaded.record.digest, badInfo.digest);

  // 再次提交只选中匹配权威清单的旧代际，坏代际永远不会进入 current。
  const commit = loader.commitManifest(VERSION);
  assert.deepEqual(commit.switches, []);
  assert.deepEqual(Object.fromEntries(loader.current), oldPointers);

  const analysis = loader.analyze();
  assert.equal(analysis.mixedWeights.mixed, false);
  assert.equal(analysis.summary.recoveryRequired, false);
  assert.equal(analysis.summary.conflictCount, 1);
});

test('复现直接切指针事故并执行恢复：回滚、隔离、释放坏映射、排空旧句柄', async () => {
  const loader = new ShardLoader();
  const { store, digests } = await buildCanonicalStore();
  loader.declareManifest(VERSION, manifestEntries(digests));
  await loadShardsFromStore(loader, store, VERSION, IDS, { batchId: 'batch-initial' });
  loader.commitManifest(VERSION);

  const oldHandle0 = loader.acquire('shard-0');
  const oldHandle1 = loader.acquire('shard-1');
  assert.equal(oldHandle0.refCount(), 1);

  const badBytes = makeWeightBytes(`overwrite/${VERSION}/shard-0`, SIZE);
  await store.overwrite(VERSION, 'shard-0', badBytes);
  const badSpec = await store.get(VERSION, 'shard-0');
  const badLoaded = await loader.loadCandidate({ ...badSpec, batchId: 'batch-overwrite' });

  // 事故动作：加载器直接切换 current 指针。
  loader.switchCurrentDirect('shard-0', badLoaded.record.generationId);
  loader.recordRollbackEvent({
    seq: 1,
    type: 'rollback-request',
    shardId: 'shard-0',
    from: badLoaded.record.generationId,
    to: oldHandle0.generationId,
    reason: 'SAME_VERSION_DIGEST_CONFLICT',
  });

  const before = loader.analyze();
  assert.equal(before.mixedWeights.mixed, true);
  assert.deepEqual(before.mixedWeights.driftedShards, ['shard-0']);
  assert.ok(before.residualMappings.some((m) => m.generationId === oldHandle0.generationId && m.refCount === 1));

  // 旧基线映射仍完整可加载，恢复不需要 fetcher。
  const report = await loader.recover({
    fetch: async () => {
      throw new Error('基线映射仍在，不应触发重新拉取');
    },
  });

  assert.equal(report.verified, true);
  assert.equal(report.finalMixed, false);
  assert.equal(loader.frozen, false);
  assert.equal(loader.current.get('shard-0'), oldHandle0.generationId);
  assert.ok(report.quarantined.includes(badLoaded.record.generationId));
  assert.ok(report.released.includes(badLoaded.record.generationId));
  assert.equal(loader.records.get(badLoaded.record.generationId).state, 'released');
  assert.equal(badSpec.mmap.closed, true);
  assert.equal(loader.records.get(oldHandle0.generationId).mmap.closed, false);

  // 在途旧句柄在恢复后仍可读取正确权重。
  const canonical0 = makeWeightBytes(`canonical/${VERSION}/shard-0`, SIZE);
  assert.ok(oldHandle0.read(0, 16).equals(canonical0.subarray(0, 16)));

  oldHandle0.release();
  oldHandle1.release();
  assert.deepEqual(loader.reap(), []);

  const after = loader.analyze();
  assert.equal(after.mixedWeights.mixed, false);
  assert.deepEqual(after.residualMappings, []);
  assert.equal(after.planStatus, 'healthy');
});

test('回滚目标是部分 mmap：恢复时先拉取完整映射再切换，最后回收残映射', async () => {
  const loader = new ShardLoader();
  const size = 64;
  const goodBytes = makeWeightBytes('good-canonical-weight', size);
  const goodDigest = sha256Hex(goodBytes);
  loader.declareManifest('v1', [{ shardId: 's', version: 'v1', digest: goodDigest, size }]);

  const badBytes = makeWeightBytes('bad-overwrite-weight', size);
  const badDigest = sha256Hex(badBytes);
  const badMmap = new FakeMmap({ id: 'mmap-bad', bytes: badBytes });
  const badLoaded = await loader.loadCandidate({
    shardId: 's', version: 'v1', digest: badDigest, size, mmap: badMmap, batchId: 'overwrite',
  });
  loader.switchCurrentDirect('s', badLoaded.record.generationId);

  const partialMmap = new FakeMmap({ id: 'mmap-old-partial', bytes: goodBytes, mappedBytes: size / 2 });
  const oldPartial = await loader.loadCandidate({
    shardId: 's', version: 'v1', digest: goodDigest, size, mmap: partialMmap, batchId: 'initial',
  });
  loader.recordRollbackEvent({ seq: 1, shardId: 's', to: oldPartial.record.generationId });

  const before = loader.analyze();
  assert.equal(before.mixedWeights.mixed, true);
  const restoreStep = before.recoveryOrder.find((step) => step.action === 'restore-shard');
  const rollbackStep = before.recoveryOrder.find((step) => step.action === 'rollback-current-pointer');
  assert.ok(restoreStep);
  assert.ok(before.recoveryOrder.indexOf(restoreStep) < before.recoveryOrder.indexOf(rollbackStep));

  const report = await loader.recover({
    fetch: async (spec) => {
      assert.equal(spec.shardId, 's');
      assert.equal(spec.digest, goodDigest);
      return { digest: goodDigest, size, mmap: new FakeMmap({ id: 'mmap-restored', bytes: goodBytes }) };
    },
  });

  assert.equal(report.verified, true);
  assert.equal(report.finalMixed, false);
  assert.equal(report.restored.length, 1);
  assert.equal(partialMmap.closed, true);
  assert.equal(badMmap.closed, true);

  const currentId = loader.current.get('s');
  const currentRecord = loader.records.get(currentId);
  assert.equal(currentRecord.digest, goodDigest);
  assert.equal(currentRecord.mmap.isComplete(), true);

  const after = loader.analyze();
  assert.equal(after.mixedWeights.mixed, false);
  assert.deepEqual(after.residualMappings, []);
});

test('前向提交新清单：旧 shard 按引用计数延迟释放，顺序确定', async () => {
  const loader = new ShardLoader();
  const size = 64;
  const oldDigests = {};
  const newDigests = {};
  const oldMmaps = {};
  const newMmaps = {};
  for (const shardId of IDS) {
    const oldBytes = makeWeightBytes(`old/${shardId}`, size);
    const newBytes = makeWeightBytes(`new/${shardId}`, size);
    oldDigests[shardId] = sha256Hex(oldBytes);
    newDigests[shardId] = sha256Hex(newBytes);
    oldMmaps[shardId] = new FakeMmap({ id: `old-mmap-${shardId}`, bytes: oldBytes });
    newMmaps[shardId] = new FakeMmap({ id: `new-mmap-${shardId}`, bytes: newBytes });
  }

  loader.declareManifest('v1', manifestEntries(oldDigests, 'v1', size));
  for (const shardId of IDS) {
    await loader.loadCandidate({
      shardId, version: 'v1', digest: oldDigests[shardId], size, mmap: oldMmaps[shardId], batchId: 'b1',
    });
  }
  loader.commitManifest('v1');

  const old0Id = `shard-0#${oldDigests['shard-0'].slice(0, 16)}`;
  const old1Id = `shard-1#${oldDigests['shard-1'].slice(0, 16)}`;
  const handle0a = loader.acquire(old0Id);
  const handle0b = loader.acquire(old0Id);
  const handle1 = loader.acquire(old1Id);
  assert.equal(loader.records.get(old0Id).refCount, 2);

  loader.declareManifest('v2', manifestEntries(newDigests, 'v2', size));
  for (const shardId of IDS) {
    await loader.loadCandidate({
      shardId, version: 'v2', digest: newDigests[shardId], size, mmap: newMmaps[shardId], batchId: 'b2',
    });
  }
  loader.commitManifest('v2');
  assert.deepEqual(
    [...loader.current.values()].map((id) => loader.records.get(id).digest).sort(),
    Object.values(newDigests).sort(),
  );

  // shard-2 旧代际无引用，立即回收；shard-0/1 仍被句柄持有。
  const reaped = loader.reap();
  const old2Id = `shard-2#${oldDigests['shard-2'].slice(0, 16)}`;
  assert.deepEqual(reaped.map((item) => item.generationId), [old2Id]);
  assert.equal(oldMmaps['shard-2'].closed, true);
  assert.equal(oldMmaps['shard-0'].closed, false);
  assert.equal(oldMmaps['shard-1'].closed, false);

  handle0a.release();
  handle0b.release();
  handle1.release();
  const reapedAgain = loader.reap();
  const releasedIds = reapedAgain.map((item) => item.generationId);
  assert.ok(releasedIds.includes(old0Id));
  assert.ok(releasedIds.includes(old1Id));
  assert.equal(oldMmaps['shard-0'].closed, true);
  assert.equal(oldMmaps['shard-1'].closed, true);

  // 新 current 映射即使引用归零也保留。
  for (const shardId of IDS) {
    const newId = `${shardId}#${newDigests[shardId].slice(0, 16)}`;
    assert.equal(loader.records.get(newId).state, 'current');
    assert.equal(newMmaps[shardId].closed, false);
  }
});

test('回滚到不可加载目标被守卫拒绝且不改动 current', async () => {
  const loader = new ShardLoader();
  const size = 32;
  const goodBytes = makeWeightBytes('good', size);
  const goodDigest = sha256Hex(goodBytes);
  loader.declareManifest('v1', [{ shardId: 's', version: 'v1', digest: goodDigest, size }]);
  const good = await loader.loadCandidate({
    shardId: 's', version: 'v1', digest: goodDigest, size,
    mmap: new FakeMmap({ id: 'good', bytes: goodBytes }),
  });
  loader.commitManifest('v1');

  const partial = await loader.loadCandidate({
    shardId: 's', version: 'v1', digest: 'd'.repeat(64), size,
    mmap: new FakeMmap({ id: 'partial', bytes: makeWeightBytes('x', size), mappedBytes: size / 2 }),
  });
  loader.switchCurrentDirect('s', partial.record.generationId);

  const result = loader.applyRollback({ shardId: 's', to: good.record.generationId });
  assert.equal(result.applied, true);
  assert.equal(loader.current.get('s'), good.record.generationId);

  const rejected = loader.applyRollback({ shardId: 's', to: partial.record.generationId });
  assert.equal(rejected.applied, false);
  assert.equal(rejected.code, 'ROLLBACK_TARGET_UNLOADABLE');
  assert.equal(loader.current.get('s'), good.record.generationId);
});

test('并发加载相同 key 会合并为同一次校验', async () => {
  const loader = new ShardLoader();
  const mmap = new FakeMmap({ id: 'shared', bytes: makeWeightBytes('shared', 32) });
  const digest = mmap.digest();
  const spec = { shardId: 's', version: 'v1', digest, size: 32, mmap };
  const [first, second] = await Promise.all([
    loader.loadCandidate(spec),
    loader.loadCandidate({ ...spec }),
  ]);
  assert.equal(first.record.generationId, second.record.generationId);
  assert.equal(second, first, '并发相同 key 应共享同一个加载 Promise/结果');

  const sequential = await loader.loadCandidate({ ...spec });
  assert.equal(sequential.reused, true);
  assert.equal(sequential.record, first.record);
});

test('清单不一致时 commit 抛出 ManifestCoherenceError 且不切换指针', async () => {
  const loader = new ShardLoader();
  loader.declareManifest('v1', [{ shardId: 's', version: 'v1', digest: 'a'.repeat(64), size: 10 }]);
  await loader.loadCandidate({
    shardId: 's', version: 'v1', digest: 'b'.repeat(64), size: 10,
    mmap: { id: 'm', mappedBytes: 10, size: 10 },
  });
  assert.throws(() => loader.commitManifest('v1'), ManifestCoherenceError);
  assert.equal(loader.current.size, 0);
});
