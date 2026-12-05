// 统一错误类型与问题码。所有错误都携带稳定的 code，便于测试与恢复规划做分支判断。

export const ISSUE_CODES = Object.freeze({
  MMAP_MISSING: 'MMAP_MISSING',
  MMAP_CLOSED: 'MMAP_CLOSED',
  PARTIAL_MMAP: 'PARTIAL_MMAP',
  MMAP_READ_OUTSIDE_MAPPED_RANGE: 'MMAP_READ_OUTSIDE_MAPPED_RANGE',
  SIZE_MISMATCH: 'SIZE_MISMATCH',
  SIZE_NOT_DECLARED: 'SIZE_NOT_DECLARED',
  DIGEST_MISMATCH: 'DIGEST_MISMATCH',
  SAME_VERSION_DIGEST_CONFLICT: 'SAME_VERSION_DIGEST_CONFLICT',
  MANIFEST_DIGEST_CONFLICT: 'MANIFEST_DIGEST_CONFLICT',
  MANIFEST_SIZE_MISMATCH: 'MANIFEST_SIZE_MISMATCH',
  VALIDATION_NOT_COMPLETED: 'VALIDATION_NOT_COMPLETED',
  QUARANTINED: 'QUARANTINED',
  CURRENT_POINTER: 'CURRENT_POINTER',
  REFERENCES_HELD: 'REFERENCES_HELD',
  INVALID_SCENARIO: 'INVALID_SCENARIO',
  MANIFEST_NOT_DECLARED: 'MANIFEST_NOT_DECLARED',
  MANIFEST_COHERENCE: 'MANIFEST_COHERENCE',
  ROLLBACK_TARGET_UNLOADABLE: 'ROLLBACK_TARGET_UNLOADABLE',
  OBJECT_NOT_FOUND: 'OBJECT_NOT_FOUND',
  UNSAFE_DIRECT_SWITCH: 'UNSAFE_DIRECT_SWITCH',
});

export class ShardLoaderError extends Error {
  constructor(code, message, details = {}) {
    super(message);
    this.name = 'ShardLoaderError';
    this.code = code;
    this.details = details;
  }
}

export class InvalidScenarioError extends ShardLoaderError {
  constructor(message, details) {
    super(ISSUE_CODES.INVALID_SCENARIO, message, details);
    this.name = 'InvalidScenarioError';
  }
}

export class MmapError extends ShardLoaderError {
  constructor(code, message, details) {
    super(code, message, details);
    this.name = 'MmapError';
  }
}

export class ManifestCoherenceError extends ShardLoaderError {
  constructor(message, details) {
    super(ISSUE_CODES.MANIFEST_COHERENCE, message, details);
    this.name = 'ManifestCoherenceError';
  }
}

export class RollbackTargetUnloadableError extends ShardLoaderError {
  constructor(message, details) {
    super(ISSUE_CODES.ROLLBACK_TARGET_UNLOADABLE, message, details);
    this.name = 'RollbackTargetUnloadableError';
  }
}

export class ObjectNotFoundError extends ShardLoaderError {
  constructor(message, details) {
    super(ISSUE_CODES.OBJECT_NOT_FOUND, message, details);
    this.name = 'ObjectNotFoundError';
  }
}
