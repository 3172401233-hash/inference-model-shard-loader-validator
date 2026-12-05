#!/usr/bin/env node
// 事故复现演示：同版本 shard 校验后被不同摘要文件覆盖，直接切 current 导致混用权重。
// 纯 CPU/内存模拟，不访问真实 GPU 或网络。运行：node examples/incident-demo.js

import { analyzeScenario } from '../src/analyze.js';
import { FakeMmap, makeWeightBytes } from '../src/mmap.js';
import { createHash } from 'node:crypto';

const sha256 = (buffer) => createHash('sha256').update(buffer).digest('hex');
const size = 256;
const version = 'llm-7b-v3';
const shardIds = ['shard-0', 'shard-1', 'shard-2'];

const mmapOld0 = new FakeMmap({ id: 'mmap-shard0-old', bytes: makeWeightBytes('canonical/shard-0', size) });
const mmapNew0 = new FakeMmap({ id: 'mmap-shard0-overwrite', bytes: makeWeightBytes('overwrite/shard-0-b', size) });
const mmap1 = new FakeMmap({ id: 'mmap-shard1', bytes: makeWeightBytes('canonical/shard-1', size) });
const mmap2 = new FakeMmap({ id: 'mmap-shard2', bytes: makeWeightBytes('canonical/shard-2', size) });

const d0old = sha256(mmapOld0.buffer);
const d0new = mmapNew0.digest();
const d1 = mmap1.digest();
const d2 = mmap2.digest();

const scenario = {
  modelVersion: version,
  manifest: [
    { shardId: 'shard-0', version, digest: d0old, size },
    { shardId: 'shard-1', version, digest: d1, size },
    { shardId: 'shard-2', version, digest: d2, size },
  ],
  shards: [
    { shardId: 'shard-0', generationId: 'shard-0@old', version, digest: d0old, size, mmap: mmapOld0, refCount: 2, batchId: 'batch-initial' },
    { shardId: 'shard-0', generationId: 'shard-0@new', version, digest: d0new, size, mmap: mmapNew0, refCount: 0, batchId: 'batch-overwrite' },
    { shardId: 'shard-1', generationId: 'shard-1@1', version, digest: d1, size, mmap: mmap1, refCount: 1, batchId: 'batch-initial' },
    { shardId: 'shard-2', generationId: 'shard-2@1', version, digest: d2, size, mmap: mmap2, refCount: 0, batchId: 'batch-initial' },
  ],
  currentPointer: { 'shard-0': 'shard-0@new', 'shard-1': 'shard-1@1', 'shard-2': 'shard-2@1' },
  rollbackEvents: [
    { seq: 1, shardId: 'shard-0', from: 'shard-0@new', to: 'shard-0@old', reason: 'SAME_VERSION_DIGEST_CONFLICT' },
    { seq: 2, shardId: 'shard-0', from: 'shard-0@new', to: 'shard-0@old', reason: 'operator-confirm' },
  ],
  requests: [
    { id: 'req-old', handles: [{ shardId: 'shard-0', generationId: 'shard-0@old' }, { shardId: 'shard-1', generationId: 'shard-1@1' }] },
    { id: 'req-mixed', handles: [{ shardId: 'shard-0', generationId: 'shard-0@new' }, { shardId: 'shard-1', generationId: 'shard-1@1' }] },
  ],
};

const report = analyzeScenario(scenario);

console.log('=== 推理 Shard 加载事故分析（纯内存模拟，无 GPU）===');
console.log(`目标版本: ${report.targetVersion} | shard 数: ${report.shardCount} | 代际数: ${report.summary.generationCount}`);

console.log('\n[完整性 / 可加载性] 每个版本:');
for (const v of report.versions) {
  console.log(`- ${v.shardId} ${v.generationId} :: status=${v.integrity.status} loadable=${v.loadability.loadable} ref=${v.retention.refCount} state=${v.retention.releaseState}`);
  for (const issue of v.integrity.issues) {
    console.log(`    * [${issue.severity}] ${issue.code}: ${issue.message}`);
  }
}

console.log('\n[混合权重 MIXED_WEIGHTS]');
console.log(JSON.stringify({
  mixed: report.mixedWeights.mixed,
  severity: report.mixedWeights.severity,
  reasons: report.mixedWeights.reasons,
  driftedShards: report.mixedWeights.driftedShards,
  conflicts: report.mixedWeights.conflicts,
  mixedRequests: report.mixedWeights.mixedRequests.map((r) => ({ id: r.id, reasons: r.reasons })),
  currentFingerprint: report.mixedWeights.currentSet.fingerprint,
  baselineFingerprint: report.mixedWeights.baselineSet.fingerprint,
}, null, 2));

console.log('\n[残留映射 RESIDUAL_MAPPINGS]');
for (const m of report.residualMappings) {
  console.log(`- ${m.mappingId} ${m.shardId}/${m.generationId} role=${m.role} ref=${m.refCount} reason=${m.residualReason} mapped=${m.mappedBytes}/${m.totalBytes}`);
}
if (report.residualMappings.length === 0) console.log('- (无)');

console.log('\n[恢复顺序 RECOVERY_ORDER]');
for (const step of report.recoveryOrder) {
  console.log(`${String(step.order).padStart(2, '0')}. [${step.phase}] ${step.action} — ${step.title}`);
}

console.log('\n[释放顺序 RELEASE_ORDER]');
for (const item of report.releaseOrder) {
  console.log(`${item.order}. ${item.mappingId} (${item.generationId}) ref=${item.refCount} when=${item.releaseWhen}`);
}

console.log('\n结论:', report.mixedWeights.summary);
