import { analyzeScenario } from './analyze.js';
import { buildRecoveryPlan } from './recovery.js';

export { analyzeScenario, assessGeneration } from './analyze.js';
export { buildRecoveryPlan } from './recovery.js';

// 语义化别名，覆盖题目表述中的不同命名习惯。
export const analyze = analyzeScenario;
export const analyzeShardLoadScenario = analyzeScenario;
export const evaluateShardLoad = analyzeScenario;
export const validateShardLoadScenario = analyzeScenario;
export const planRecoveryOrder = buildRecoveryPlan;

export {
  ShardLoader,
  createObjectStore,
  loadShardsFromStore,
  sha256Hex,
} from './loader.js';
export {
  FakeMmap,
  makeWeightBytes,
  getMmapCoverage,
  hashMmap,
} from './mmap.js';
export {
  normalizeScenario,
  parseRef,
  matchGeneration,
  stableFingerprint,
} from './normalize.js';
export {
  ISSUE_CODES,
  ShardLoaderError,
  InvalidScenarioError,
  MmapError,
  ManifestCoherenceError,
  RollbackTargetUnloadableError,
  ObjectNotFoundError,
} from './errors.js';

export default analyzeScenario;
