# inference-model-shard-loader-validator

推理节点模型 shard 并发加载的**完整性 / 可加载性校验器**与**回滚恢复规划库**。
纯 Node.js（ESM，零第三方依赖）实现，使用 Node.js 24.16.0 验证；**不访问真实 GPU、不加载真实模型权重、不发起网络请求**，
mmap 由 `Buffer` 支撑的 `FakeMmap` 模拟（接口与真实 mmap 适配对象一致，可替换）。

## 要解决的事故

推理节点从对象存储并发加载一个模型版本的多个 shard：

1. 首批 shard 下载后逐片重算摘要、校验 size 与 mmap 覆盖，全部通过并发布 `current` 指针集；
2. `shard-0` 校验完成之后，对象存储上同一版本标签（例如 `llm-7b-v3`）的文件被一份
   **同版本号但不同摘要**的内容覆盖（重新上传、CDN 不一致或损坏）；
3. 有缺陷的加载器直接执行 `current['shard-0'] = newGeneration`（单指针切换），既不做跨 shard
   清单一致性检查，也不关心旧映射的引用计数；
4. 此后新请求读到 `shard-0` 的新权重，而其余 shard 仍是旧权重 —— 一次推理混用两套权重，
   结果静默错误，且旧 mmap 可能因在途请求持有引用而成为残留映射。

本库把该事故建模为**不可变代际（generation）+ 权威清单（manifest）+ 引用计数 + 指针集原子提交**，
并提供一个纯函数分析器：输入题目指定的全部状态，输出每个版本的完整性与可加载性、混合权重判定、
残留映射清单和确定性恢复顺序；`ShardLoader` 则实现正确的加载/提交/回滚/释放协议，并可执行恢复计划。

## 快速开始

```js
import { analyzeScenario, ShardLoader, createObjectStore } from './src/index.js';

// 1) 纯分析：直接给出题目描述的场景输入，得到四类结果
const report = analyzeScenario(scenario);
console.log(report.versions);        // 每个版本的 integrity / loadability / retention
console.log(report.mixedWeights);    // 混合权重判定（漂移 shard、冲突、混用请求、权重集指纹）
console.log(report.residualMappings);// 仍驻留的 mmap 与残留原因
console.log(report.recoveryOrder);   // 有序恢复步骤（含依赖与守卫）

// 2) 有状态加载器：并发加载 -> 校验暂存 -> 清单原子提交 -> 句柄引用计数 -> 回滚/恢复
const loader = new ShardLoader();
loader.declareManifest('llm-7b-v3', manifestEntries);
await loadShardsFromStore(loader, store, 'llm-7b-v3', shardIds);
loader.commitManifest('llm-7b-v3'); // 任一 shard 不匹配则整体拒绝，current 不变

const handle = loader.acquire('shard-0'); // refCount +1
handle.read(0, 16);
handle.release();                        // refCount -1
loader.reap();                           // 仅回收 refCount=0 且已离开 current 的映射

const recovery = await loader.recover({ fetch: restoreFromTrustedReplica });
```

运行自带的事故复现演示（打印完整分析）：

```sh
npm run demo        # 等价于 node examples/incident-demo.js
```

也可以把题目描述的场景整理成 JSON，通过 CLI 得到报告：

```sh
node bin/shard-loader-validator.js --file scenario.json
cat scenario.json | node bin/shard-loader-validator.js
```

输出即 `analyzeScenario` 的完整 JSON（`versions` / `mixedWeights` / `residualMappings` / `recoveryOrder`）。

## 测试

```sh
node --test
```

测试基于内置 `node:test` + `node:assert/strict`，无需安装依赖。覆盖：

- `test/analyzer.test.js`：标准事故场景的逐版本评估、混合权重/请求级混用、残留映射、
  恢复顺序与确定性、部分 mmap、摘要冲突、扁平输入与字段别名、健康场景、整组升级、释放排序、实算摘要篡改；
- `test/loader.test.js`：并发加载合并、原子提交、覆盖后坏代际被拒、直接切指针事故的端到端恢复、
  部分 mmap 经 fetcher 修复后回滚、引用计数驱动的旧 shard 延迟释放、回滚守卫、清单不一致拒绝；
- `test/invariants.test.js`：`src` 零第三方依赖（仅 `node:` 内置与相对路径）、README 约定、demo 可运行。

所有测试都是纯 CPU/内存逻辑，**不访问真实 GPU**，也不访问网络或对象存储。

## 输入契约（`analyzeScenario(input)`）

| 字段 | 别名 | 含义 |
| --- | --- | --- |
| `shards` | `records` / `shardRecords` | 版本记录数组；支持扁平代际记录，或 `{ shardId, current, versions: [...] }` 分组形态 |
| `shards[].shardId` | `id` / `shard` | shard ID（扁平形态下顶层 `id` 按题意视为 shard ID） |
| `shards[].generationId` | `genId` / `generation` | 代际 ID；缺省由 `shardId + digest 前缀` 确定性生成 |
| `shards[].digest` | `hash` / `checksum` / `digestHex` | 该版本观测到的摘要（加载时实算/记录） |
| `shards[].expectedDigest` | `expectedHash` | 可选，单条记录的权威摘要（优先级高于 manifest） |
| `shards[].size` | `bytes` / `length` / `totalBytes` | 该 shard 的声明大小（字节） |
| `shards[].mmap` | `mapping` / `mmapView` | mmap 描述/对象：`{ id, size, mappedBytes, ranges, closed }` 或带 `read/digest/close` 的 `FakeMmap`/真实适配 |
| `shards[].refCount` | `refs` / `references` / `holders` | 持有该映射的在途句柄数 |
| `shards[].version` | `modelVersion` / `revision` | 逻辑模型版本标签；事故中被同标签复用 |
| `shards[].batchId` | `cohortId` / `loadId` / `epoch` | 并发加载批次/权重队列，用于无 manifest 时的队列分组 |
| `shards[].verified` | `validated` | 校验是否完成；显式 `false` 会阻断可加载性 |
| `currentPointer` | `currentPointer` / `current` / `pointers` | `{ [shardId]: generationId | digest | { generationId, digest } }`，即 current pointer |
| `rollbackEvents` | `rollbacks` / `rollback` | 有序回滚事件 `{ seq, type, shardId, from, to, reason }` |
| `manifest` | `manifests` | 权威清单 `[{ shardId, version, digest, size }]`，定义目标版本每个 shard 的期望值 |
| `requests` | `inflight` | 在途请求及其句柄 `[{ id, handles: [{ shardId, generationId/digest }] }]`，用于请求级混用判定 |
| `modelVersion` | `manifestVersion` / `version` | 目标模型版本标签 |

## 输出契约（报告关键字段）

- `versions[]`：每个版本一行评估。
  - `integrity.status`：`verified | partial-mmap | mapping-closed | mapping-unavailable | size-mismatch | digest-mismatch | digest-conflict | quarantined | unverified`；
  - `integrity.self`：`mmapComplete / sizeMatch / digestMatch`（文件自身完整性）；
  - `integrity.manifest`：`checked / matched / expectedDigest / expectedSize`（相对权威清单）；
  - `integrity.issues[]`：`{ code, severity, message, ... }`，问题码见 `src/errors.js` 的 `ISSUE_CODES`；
  - `loadability.loadable`：完整性无 critical/major 问题、映射未关闭未隔离；
  - `retention`：`refCount`、`isCurrent`、`isBaseline`、`releaseState`
    （`released | pinned-current | waiting-refs | releasable`）与释放阻塞原因。
- `mixedWeights`：
  - `mixed` / `severity` / `reasons`（`PARTIAL_POINTER_SWITCH`、`CURRENT_MANIFEST_DIGEST_MISMATCH`、
    `SAME_VERSION_DIGEST_CONFLICT_AT_CURRENT`、`MULTIPLE_LOAD_COHORTS`、`MIXED_INFLIGHT_REQUESTS` 等）；
  - `driftedShards`：current 与基线集不一致的 shard（`0 < n < shardCount` 即部分切换 = 混用）；
  - `conflicts` / `versionCollisions` / `manifestMismatches`：同版本不同摘要与清单冲突明细；
  - `currentSet` / `baselineSet`：两个权重集的逐 shard 代际与稳定指纹；
  - `mixedRequests[]`：跨越 current 漂移侧与基线侧（或多个加载队列）的在途请求。
- `residualMappings[]`：诊断时刻仍驻留且不是当前指针的映射，含 `role`
  （`inflight-held | superseded-unreferenced | quarantined`）、`refCount`、覆盖度与 `residualReason`；
  完整映射清单见 `mappings[]`。
- `recoveryOrder[]`：有序步骤，每步含 `order / id / phase / action / target / dependsOn / guard / effects`；
  另有 `rollbackOrder[]`（逐条回滚事件及其目标可加载性）与 `releaseOrder[]`（确定性释放顺序）。
- `summary`：计数与 `recoveryRequired / cleanupRequired`。

## 一致性与恢复规则

**基线权重集的选择优先级**：最新回滚事件的 `to` 目标 → 权威 manifest 中摘要匹配的代际 →
最早（按 `sequence`/输入顺序）的已校验代际。两次分析结果仅依赖输入内容，指纹与步骤顺序完全确定。

**混合权重判定**：current 指针集与基线集的逐 shard 代际指纹不同即漂移；只有**部分 shard 漂移**
（其余 shard 仍在基线集）才判定为“两套权重混用”。整组一致切换到新清单属于正常升级（`fullSwitch`），
不算混用；但旧代际映射会进入释放计划。

**恢复顺序**（`buildRecoveryPlan` 生成，`ShardLoader.recover` 可执行）：

1. `freeze-traffic`：冻结新请求；
2. `quarantine-generation`：隔离 current 指向的不可用版本（摘要冲突/部分 mmap/关闭）；
3. `restore-shard`：回滚目标不可加载时，先从可信副本重新拉取、重建完整 mmap 并重算摘要
   （该步骤严格排在指针回滚之前，回滚守卫会标记 `blockedBy`）；
4. `rollback-current-pointer`：在单个同步临界区原子地把所有漂移 shard 切回一致基线集
   （JS 单线程 + 同步 Map 写入保证切换对读者原子）；
5. `verify-recovered-coherence`：重算分析，`mixed=false` 且所有 current 可加载才放行；
6. `drain-references`：等待在途句柄释放；引用计数未归零的映射绝不 `close`；
7. `release-mapping`：按 `无引用优先 → shardId 字典序 → sequence` 的确定性顺序 unmap/close；
8. `resume-traffic`：闸门通过后解冻。

## 安全加载协议（`ShardLoader`）

- `loadCandidate(spec)`：并发安全且同 key 合并；只评估、暂存代际，**不修改 current**；
  评估同时做文件自摘要校验与 manifest 权威校验。
- `commitManifest(version)`：所有 manifest shard 都存在“摘要匹配且可加载”的代际时，
  才在一个同步块内切换全部指针；否则抛 `ManifestCoherenceError` 并保持 current 不变（all-or-nothing）。
- `switchCurrentDirect(shardId, generationId)`：事故中的旧行为，保留用于复现与测试，
  会记录 `UNSAFE_DIRECT_SWITCH` 事件；分析器据此检出混用。
- `acquire(ref)` / `handle.release()`：句柄引用计数；`reap()` 只回收 `refCount=0`、
  不在 current、状态为 `superseded/quarantined` 的映射；current 映射即使零引用也保留。
- `applyRollback(event)`：守卫式回滚，目标不可加载时返回 `{ applied:false, code:'ROLLBACK_TARGET_UNLOADABLE' }`
  且不改动指针。
- `createObjectStore()`：内存模拟对象存储，`put`/`overwrite` 同 key 替换内容，用于复现覆盖时序。

## 目录布局

```
src/
  errors.js    # 错误类型与 ISSUE_CODES 问题码
  mmap.js      # FakeMmap、覆盖度计算、摘要计算、确定性权重字节
  normalize.js # 多形态输入归一、引用解析、稳定指纹
  analyze.js   # assessGeneration + analyzeScenario（核心纯函数）
  recovery.js  # buildRecoveryPlan（恢复/回滚/释放顺序）
  loader.js    # ShardLoader、ShardHandle、createObjectStore、并发加载辅助
  index.js     # 统一导出
bin/
  shard-loader-validator.js # JSON 场景 -> 分析报告 CLI
test/
  helpers.js        # 标准事故/健康场景夹具
  analyzer.test.js  # 分析器契约测试
  loader.test.js    # 加载器与端到端恢复测试
  cli.test.js       # CLI stdin/--file/错误退出测试
  invariants.test.js # 依赖/README/demo 不变量
examples/
  incident-demo.js  # 事故复现演示
```

## 环境

- Node.js 24.16.0（代码仅使用 Node 内置模块与稳定 API，`engines.node >= 20` 亦可运行）
- 零运行时依赖、零原生模块、无 GPU/网络要求
