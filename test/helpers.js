import { createHash } from 'node:crypto';
import { FakeMmap, makeWeightBytes } from '../src/mmap.js';

export const MODEL_VERSION = 'llm-7b-v3';
export const SHARD_IDS = ['shard-0', 'shard-1', 'shard-2'];
export const SIZE = 256;

export function sha256Bytes(buffer) {
  return createHash('sha256').update(buffer).digest('hex');
}

export function weightMmap(seed, id, size = SIZE, extra = {}) {
  return new FakeMmap({ id, size, bytes: makeWeightBytes(seed, size), ...extra });
}

/**
 * 构造题目描述的标准事故场景：
 *  - 三个 shard 同属模型版本 llm-7b-v3，首次并发加载并校验通过（batch-initial）；
 *  - shard-0 校验后被同版本标签、不同摘要的对象覆盖，产生第二个代际（batch-overwrite）；
 *  - 加载器直接把 current 指针切到新代际；
 *  - 旧 shard-0 映射仍被 2 个在途句柄持有；
 *  - 输入包含两条回滚事件，目标都是旧代际；
 *  - 包含一个一致的旧请求和两个混用请求。
 */
export function buildIncidentFixture(options = {}) {
  const { partialOldShard0 = false, ...overrides } = options;

  const old0Mmap = weightMmap(
    'weights/shard-0/v3/canonical',
    'mmap-shard0-old',
    SIZE,
    partialOldShard0 ? { mappedBytes: SIZE / 2 } : {},
  );
  const new0Mmap = weightMmap('weights/shard-0/v3/overwrite-b', 'mmap-shard0-new');
  const s1Mmap = weightMmap('weights/shard-1/v3/canonical', 'mmap-shard1');
  const s2Mmap = weightMmap('weights/shard-2/v3/canonical', 'mmap-shard2');

  const d0old = sha256Bytes(old0Mmap.buffer);
  const d0new = new0Mmap.digest();
  const d1 = s1Mmap.digest();
  const d2 = s2Mmap.digest();

  const digestByShard = { 'shard-0': d0old, 'shard-1': d1, 'shard-2': d2 };
  const manifest = SHARD_IDS.map((shardId) => ({
    shardId,
    version: MODEL_VERSION,
    digest: digestByShard[shardId],
    size: SIZE,
  }));

  const shards = [
    {
      shardId: 'shard-0', generationId: 'shard-0@old', version: MODEL_VERSION,
      digest: d0old, size: SIZE, mmap: old0Mmap, refCount: 2,
      batchId: 'batch-initial', sequence: 1, verified: true,
    },
    {
      shardId: 'shard-0', generationId: 'shard-0@new', version: MODEL_VERSION,
      digest: d0new, size: SIZE, mmap: new0Mmap, refCount: 0,
      batchId: 'batch-overwrite', sequence: 2, verified: true,
    },
    {
      shardId: 'shard-1', generationId: 'shard-1@1', version: MODEL_VERSION,
      digest: d1, size: SIZE, mmap: s1Mmap, refCount: 1,
      batchId: 'batch-initial', sequence: 1, verified: true,
    },
    {
      shardId: 'shard-2', generationId: 'shard-2@1', version: MODEL_VERSION,
      digest: d2, size: SIZE, mmap: s2Mmap, refCount: 0,
      batchId: 'batch-initial', sequence: 1, verified: true,
    },
  ];

  const currentPointer = {
    'shard-0': 'shard-0@new',
    'shard-1': 'shard-1@1',
    'shard-2': 'shard-2@1',
  };

  const rollbackEvents = [
    {
      seq: 1, id: 'rb-1', type: 'rollback-request', shardId: 'shard-0',
      from: 'shard-0@new', to: 'shard-0@old', reason: 'SAME_VERSION_DIGEST_CONFLICT',
    },
    {
      seq: 2, id: 'rb-2', type: 'rollback', shardId: 'shard-0',
      from: 'shard-0@new', to: 'shard-0@old', reason: 'operator-confirm',
    },
  ];

  const requests = [
    {
      id: 'req-inflight-old',
      handles: [
        { shardId: 'shard-0', generationId: 'shard-0@old' },
        { shardId: 'shard-1', generationId: 'shard-1@1' },
      ],
    },
    {
      id: 'req-mixed-after-switch',
      handles: [
        { shardId: 'shard-0', generationId: 'shard-0@new' },
        { shardId: 'shard-1', generationId: 'shard-1@1' },
      ],
    },
    {
      id: 'req-all-new',
      handles: [
        { shardId: 'shard-0', generationId: 'shard-0@new' },
        { shardId: 'shard-1', generationId: 'shard-1@1' },
        { shardId: 'shard-2', generationId: 'shard-2@1' },
      ],
    },
  ];

  const scenario = {
    modelVersion: MODEL_VERSION,
    manifest,
    shards,
    currentPointer,
    rollbackEvents,
    requests,
    ...overrides,
  };

  return {
    scenario,
    digests: { d0old, d0new, d1, d2 },
    mmaps: { old0Mmap, new0Mmap, s1Mmap, s2Mmap },
  };
}

export function buildHealthyScenario(overrides = {}) {
  const mmaps = SHARD_IDS.map((id) => weightMmap(`weights/${id}/v3/canonical`, `mmap-${id}`));
  const digests = mmaps.map((mmap) => mmap.digest());
  const manifest = SHARD_IDS.map((shardId, index) => ({
    shardId, version: MODEL_VERSION, digest: digests[index], size: SIZE,
  }));
  const shards = SHARD_IDS.map((shardId, index) => ({
    shardId,
    generationId: `${shardId}@1`,
    version: MODEL_VERSION,
    digest: digests[index],
    size: SIZE,
    mmap: mmaps[index],
    refCount: index === 0 ? 2 : 0,
    batchId: 'batch-initial',
  }));
  const currentPointer = Object.fromEntries(SHARD_IDS.map((shardId) => [shardId, `${shardId}@1`]));
  const scenario = {
    modelVersion: MODEL_VERSION,
    manifest,
    shards,
    currentPointer,
    rollbackEvents: [],
    requests: [],
    ...overrides,
  };
  return { scenario, digests, mmaps };
}
