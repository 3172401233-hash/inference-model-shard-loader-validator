#!/usr/bin/env node
// 命令行入口：读取场景 JSON（--file <path> 或 stdin），输出分析报告 JSON。
// 场景字段与 src/analyze.js 的 analyzeScenario 输入一致；纯本地计算，不访问 GPU/网络。

import { readFileSync } from 'node:fs';
import { analyzeScenario } from '../src/analyze.js';

function readScenarioInput(argv) {
  const fileIndex = argv.indexOf('--file');
  if (fileIndex !== -1) {
    const path = argv[fileIndex + 1];
    if (!path) throw new Error('--file 需要一个路径参数');
    return readFileSync(path, 'utf8');
  }
  const inline = argv.find((arg) => arg.startsWith('--json='));
  if (inline) return inline.slice('--json='.length);
  if (argv.includes('--help') || argv.includes('-h')) {
    process.stdout.write([
      'shard-loader-validator — 推理 shard 加载完整性/混合权重/恢复顺序分析',
      '',
      '用法:',
      '  node bin/shard-loader-validator.js --file scenario.json',
      '  cat scenario.json | node bin/shard-loader-validator.js',
      '  node bin/shard-loader-validator.js --json=\'<scenario-json>\'',
      '',
      '输出: 分析报告 JSON（versions / mixedWeights / residualMappings / recoveryOrder）。',
      '测试: node --test',
      '',
    ].join('\n'));
    process.exit(0);
  }
  return readFileSync(0, 'utf8');
}

function main() {
  const raw = readScenarioInput(process.argv.slice(2));
  if (!raw.trim()) {
    throw new Error('未提供场景 JSON：请通过 --file 或 stdin 输入');
  }
  const scenario = JSON.parse(raw);
  const report = analyzeScenario(scenario);
  process.stdout.write(`${JSON.stringify(report, null, 2)}\n`);
}

try {
  main();
} catch (error) {
  process.stderr.write(JSON.stringify({
    ok: false,
    error: error?.name ?? 'Error',
    message: error?.message ?? String(error),
    code: error?.code ?? null,
  }, null, 2) + '\n');
  process.exit(1);
}
