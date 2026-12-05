import { test } from 'node:test';
import assert from 'node:assert/strict';
import { readFileSync, readdirSync, statSync } from 'node:fs';
import { fileURLToPath } from 'node:url';
import { dirname, join } from 'node:path';
import { execFileSync } from 'node:child_process';

const root = join(dirname(fileURLToPath(import.meta.url)), '..');

function listSourceFiles(directory) {
  const files = [];
  for (const entry of readdirSync(directory)) {
    const full = join(directory, entry);
    if (statSync(full).isDirectory()) files.push(...listSourceFiles(full));
    else if (entry.endsWith('.js')) files.push(full);
  }
  return files;
}

test('src 只依赖 Node 内置模块与相对路径，零第三方依赖（无 GPU/原生模块）', () => {
  const importPattern = /(?:import|export)\s+(?:[^'"]*?from\s+)?['"]([^'"]+)['"]/g;
  const offenders = [];
  for (const file of listSourceFiles(join(root, 'src'))) {
    const source = readFileSync(file, 'utf8');
    for (const match of source.matchAll(importPattern)) {
      const specifier = match[1];
      const isBuiltin = specifier.startsWith('node:');
      const isRelative = specifier.startsWith('./') || specifier.startsWith('../');
      if (!isBuiltin && !isRelative) offenders.push(`${file}: ${specifier}`);
    }
  }
  assert.deepEqual(offenders, []);

  const packageJson = JSON.parse(readFileSync(join(root, 'package.json'), 'utf8'));
  assert.equal(packageJson.type, 'module');
  assert.equal(packageJson.scripts.test, 'node --test');
  const dependencies = packageJson.dependencies ?? {};
  assert.deepEqual(Object.keys(dependencies), []);
});

test('README 说明不访问真实 GPU 并给出 node --test 执行方式', () => {
  const readme = readFileSync(join(root, 'README.md'), 'utf8');
  assert.ok(/node --test/.test(readme));
  assert.ok(/GPU/.test(readme));
  assert.ok(/不访问真实\s*GPU|不依赖\s*GPU|无需\s*GPU|无 GPU/.test(readme));
});

test('examples/incident-demo.js 可运行并输出四类结果', () => {
  const output = execFileSync(process.execPath, [join(root, 'examples', 'incident-demo.js')], {
    cwd: root,
    encoding: 'utf8',
    timeout: 15000,
  });
  for (const marker of ['完整性', '混合权重', '残留映射', '恢复顺序', 'MIXED_WEIGHTS']) {
    assert.ok(output.includes(marker), `demo 输出缺少 ${marker}`);
  }
});
