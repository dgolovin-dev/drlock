// Runs the numbered examples in order. `05-redis-using` needs the `using` syntax
// (Node >= 23), so it is skipped on older Node. Used by `npm run examples:check`.
import { readdirSync } from 'node:fs';
import { spawnSync } from 'node:child_process';
import { dirname, join } from 'node:path';
import { fileURLToPath } from 'node:url';

const root = dirname(fileURLToPath(import.meta.url));
const [nodeMajor = 0, nodeMinor = 0] = process.versions.node.split('.').map(Number);
// Native type stripping is Node 22.6+; older Node loads .ts through tsx.
const nativeStrip = nodeMajor > 22 || (nodeMajor === 22 && nodeMinor >= 6);
const tsFlags = nativeStrip ? ['--experimental-strip-types'] : ['--import', 'tsx'];
const names = readdirSync(root)
  .filter((name) => /^\d{2}-/.test(name))
  .sort();

for (const name of names) {
  if (name.includes('using') && nodeMajor < 23) {
    console.log(`skip ${name} (await using needs Node >= 23; running ${process.version})`);
    continue;
  }
  console.log(`\n### ${name}`);
  const { status } = spawnSync(
    process.execPath,
    [...tsFlags, join(root, name, 'index.ts')],
    { stdio: 'inherit' },
  );
  if (status !== 0) process.exit(status ?? 1);
}
