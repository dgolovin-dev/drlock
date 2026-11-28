// Runs the numbered examples in order. `05-redis-using` needs the `using` syntax
// (Node >= 23), so it is skipped on older Node. Used by `npm run examples:check`.
import { readdirSync } from 'node:fs';
import { spawnSync } from 'node:child_process';
import { dirname, join } from 'node:path';
import { fileURLToPath } from 'node:url';

const root = dirname(fileURLToPath(import.meta.url));
const nodeMajor = Number(process.versions.node.split('.')[0]);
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
    ['--experimental-strip-types', join(root, name, 'index.ts')],
    { stdio: 'inherit' },
  );
  if (status !== 0) process.exit(status ?? 1);
}
