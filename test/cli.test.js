import { test } from 'node:test';
import assert from 'node:assert/strict';
import { execFileSync } from 'node:child_process';
import { writeFileSync, mkdtempSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { fileURLToPath } from 'node:url';
import { dirname } from 'node:path';

const root = join(dirname(fileURLToPath(import.meta.url)), '..');
const bin = join(root, 'bin', 'shard-loader-validator.js');

function buildJsonScenario() {
  const d0old = 'a'.repeat(64);
  const d0new = 'b'.repeat(64);
  const d1 = 'c'.repeat(64);
  const d2 = 'd'.repeat(64);
  const mmap = (id, mapped = 256) => ({ id, size: 256, mappedBytes: mapped });
  return {
    modelVersion: 'llm-7b-v3',
    manifest: [
      { shardId: 'shard-0', version: 'llm-7b-v3', digest: d0old, size: 256 },
      { shardId: 'shard-1', version: 'llm-7b-v3', digest: d1, size: 256 },
      { shardId: 'shard-2', version: 'llm-7b-v3', digest: d2, size: 256 },
    ],
    shards: [
      { shardId: 'shard-0', generationId: 'shard-0@old', version: 'llm-7b-v3', digest: d0old, size: 256, mmap: mmap('mmap-old'), refCount: 2 },
      { shardId: 'shard-0', generationId: 'shard-0@new', version: 'llm-7b-v3', digest: d0new, size: 256, mmap: mmap('mmap-new'), refCount: 0 },
      { shardId: 'shard-1', generationId: 'shard-1@1', version: 'llm-7b-v3', digest: d1, size: 256, mmap: mmap('mmap-1'), refCount: 1 },
      { shardId: 'shard-2', generationId: 'shard-2@1', version: 'llm-7b-v3', digest: d2, size: 256, mmap: mmap('mmap-2'), refCount: 0 },
    ],
    currentPointer: { 'shard-0': 'shard-0@new', 'shard-1': 'shard-1@1', 'shard-2': 'shard-2@1' },
    rollbackEvents: [
      { seq: 1, shardId: 'shard-0', from: 'shard-0@new', to: 'shard-0@old', reason: 'conflict' },
    ],
  };
}

test('CLI：从 stdin 读取场景并输出完整 JSON 报告', () => {
  const stdout = execFileSync(process.execPath, [bin], {
    cwd: root,
    encoding: 'utf8',
    timeout: 10000,
    input: JSON.stringify(buildJsonScenario()),
  });
  const report = JSON.parse(stdout);
  assert.equal(report.schemaVersion, '1.0');
  assert.equal(report.mixedWeights.mixed, true);
  assert.deepEqual(report.mixedWeights.driftedShards, ['shard-0']);
  assert.equal(report.versions.length, 4);
  assert.ok(report.residualMappings.some((m) => m.generationId === 'shard-0@old'));
  assert.ok(report.recoveryOrder.some((step) => step.action === 'rollback-current-pointer'));
  assert.ok(report.recoveryOrder.some((step) => step.action === 'resume-traffic'));
});

test('CLI：--file 读取场景文件；非法 JSON 以非零码退出', () => {
  const dir = mkdtempSync(join(tmpdir(), 'slv-'));
  const file = join(dir, 'scenario.json');
  writeFileSync(file, JSON.stringify(buildJsonScenario()));
  const stdout = execFileSync(process.execPath, [bin, '--file', file], {
    cwd: root,
    encoding: 'utf8',
    timeout: 10000,
  });
  const report = JSON.parse(stdout);
  assert.equal(report.mixedWeights.severity, 'critical');

  assert.throws(() => execFileSync(process.execPath, [bin, '--file', join(dir, 'missing.json')], {
    cwd: root, encoding: 'utf8', timeout: 10000,
  }), /ENOENT| exited with code/);

  const badFile = join(dir, 'bad.json');
  writeFileSync(badFile, '{not-json');
  assert.throws(() => execFileSync(process.execPath, [bin, '--file', badFile], {
    cwd: root, encoding: 'utf8', timeout: 10000,
  }), /SyntaxError|Unexpected|exited with code 1/);
});
