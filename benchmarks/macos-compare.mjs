// Compares two fastsh builds over MCP on the same machine, round by round.
//
//   node benchmarks/macos-compare.mjs <baseline-binary> <candidate-binary> [real-repo-dir]
//
// Each round runs the same operation on both builds, alternating which goes first, and every
// search's output must match between the builds. Prints a JSON report and a Markdown table.
import assert from 'node:assert/strict';
import { spawn } from 'node:child_process';
import { mkdir, mkdtemp, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join, resolve } from 'node:path';
import { createInterface } from 'node:readline';

const [baselineBin, candidateBin, realRepo] = process.argv.slice(2).map((p) => p && resolve(p));
if (!baselineBin || !candidateBin) {
  console.error('usage: node benchmarks/macos-compare.mjs <baseline> <candidate> [real-repo-dir]');
  process.exit(2);
}
const builds = { baseline: baselineBin, candidate: candidateBin };
const work = await mkdtemp(join(tmpdir(), 'fastsh-compare-'));
const { FASTSH_ROOT, FASTSH_CLIENT, RIPGREP_CONFIG_PATH, FASTSH_NO_METRICS, ...parentEnv } = process.env;

function connect(binary, { metrics = false, tag = 'x' } = {}) {
  const env = { ...parentEnv, LC_ALL: 'C' };
  if (metrics) env.FASTSH_METRICS_PATH = join(work, `metrics-${tag}.jsonl`);
  else env.FASTSH_NO_METRICS = '1';
  const child = spawn(binary, ['mcp'], { cwd: work, env, stdio: ['pipe', 'pipe', 'inherit'] });
  const pending = new Map();
  let nextId = 1;
  createInterface({ input: child.stdout }).on('line', (line) => {
    const msg = JSON.parse(line);
    const req = pending.get(msg.id);
    if (!req) return;
    pending.delete(msg.id);
    if (msg.error) req.reject(new Error(JSON.stringify(msg.error)));
    else req.resolve(msg.result);
  });
  const closed = new Promise((done) => child.once('close', done));
  const send = (method, params, id) =>
    child.stdin.write(`${JSON.stringify({ jsonrpc: '2.0', id, method, params })}\n`);
  const request = (method, params) => new Promise((resolveReq, rejectReq) => {
    const id = nextId++;
    const timer = setTimeout(() => rejectReq(new Error(`timeout: ${method}`)), 60_000);
    pending.set(id, {
      resolve: (v) => { clearTimeout(timer); resolveReq(v); },
      reject: (e) => { clearTimeout(timer); rejectReq(e); },
    });
    send(method, params, id);
  });
  return {
    async init() {
      await request('initialize', {
        protocolVersion: '2024-11-05', capabilities: {}, clientInfo: { name: 'fastsh-compare', version: '1' },
      });
      send('notifications/initialized');
    },
    async tool(name, args) {
      const res = await request('tools/call', { name, arguments: args });
      return res.content.map((p) => p.text).join('\n');
    },
    async close() {
      child.stdin.end();
      const t = setTimeout(() => child.kill('SIGKILL'), 3000);
      await closed;
      clearTimeout(t);
    },
  };
}

// Drops fastsh's trailing "[12ms · built-in]" footer so outputs from two builds compare.
const body = (text) => text.replace(/\n?\[[^\n]*\]\s*$/, '');

function summarize(samples) {
  const s = [...samples].sort((a, b) => a - b);
  const q = (p) => s[Math.min(s.length - 1, Math.max(0, Math.ceil(p * s.length) - 1))];
  return { median: q(0.5), p95: q(0.95), min: s[0], n: s.length };
}

const results = [];
async function compare(name, rounds, warmups, op) {
  const samples = { baseline: [], candidate: [] };
  for (let round = 0; round < rounds + warmups; round++) {
    const order = round % 2 ? ['candidate', 'baseline'] : ['baseline', 'candidate'];
    for (const which of order) {
      const ms = await op(which);
      if (round >= warmups) samples[which].push(ms);
    }
  }
  const row = { name, baseline: summarize(samples.baseline), candidate: summarize(samples.candidate) };
  row.speedup = row.baseline.median / row.candidate.median;
  results.push(row);
  console.error(`${name}: ${row.baseline.median.toFixed(2)} ms -> ${row.candidate.median.toFixed(2)} ms (${row.speedup.toFixed(2)}x)`);
}

async function timed(fn) {
  const t0 = performance.now();
  await fn();
  return performance.now() - t0;
}

// ---- Synthetic repository: source files, small binaries, and big binaries over 512 KiB.
let seed = 12345;
const rand = () => ((seed = (seed * 1103515245 + 12345) & 0x7fffffff) / 0x7fffffff);
const pick = (xs) => xs[Math.floor(rand() * xs.length)];
const words = ['alpha', 'beta', 'gamma', 'request', 'response', 'handler', 'cache', 'value', 'player', 'spawn', 'state', 'update'];
const repo = join(work, 'repo');
let fixtureFiles = 0;
let fixtureBytes = 0;
for (let i = 0; i < 1500; i++) {
  const dir = join(repo, `src/mod${i % 25}/sub${i % 7}`);
  await mkdir(dir, { recursive: true });
  const lines = [];
  const lineCount = 20 + Math.floor(rand() * 600);
  for (let l = 0; l < lineCount; l++) {
    let line = `local function ${pick(words)}_${l}(${pick(words)}, ${pick(words)}) return ${pick(words)}[${l}] end`;
    if (rand() < 0.02) line += ' -- TODO tidy';
    if (rand() < 0.01) line += ' -- FixMe later';
    if (l === 3 && i % 500 === 7) line += ' RARE_NEEDLE_TOKEN';
    if (rand() < 0.05) line = `function handle_request(req) ${line}`;
    lines.push(line);
  }
  const text = `${lines.join('\n')}\n`;
  await writeFile(join(dir, `file${i}.luau`), text);
  fixtureFiles++;
  fixtureBytes += text.length;
}
await mkdir(join(repo, 'assets/images'), { recursive: true });
for (let i = 0; i < 150; i++) {
  const size = 20_000 + Math.floor(rand() * 380_000);
  const buf = Buffer.alloc(size);
  for (let b = 0; b < size; b++) buf[b] = rand() < 0.2 ? 0 : 32 + Math.floor(rand() * 90);
  buf.write('\x89PNG\r\n\x1a\n', 0, 'latin1');
  buf.write('alpha beta RARE_NEEDLE_TOKEN', 100, 'latin1');
  await writeFile(join(repo, `assets/images/img${i}.png`), buf);
  fixtureFiles++;
  fixtureBytes += size;
}
await mkdir(join(repo, 'places'), { recursive: true });
for (let i = 0; i < 6; i++) {
  const buf = Buffer.alloc(3 * 1024 * 1024, 7);
  buf.write('<roblox!\x89\xff\r\n\x1a\n\x00\x00', 0, 'latin1');
  await writeFile(join(repo, `places/place${i}.rbxl`), buf);
  fixtureFiles++;
  fixtureBytes += buf.length;
}

const warmSearches = {
  'rg -n rare literal': 'rg -n RARE_NEEDLE_TOKEN .',
  'rg -c -i regex': "rg -c -i 'todo|fixme' .",
  'rg -l -w word': 'rg -l -w handle_request .',
  'rg -n -S anchored': "rg -n -S '^function handle_request.*FixMe' .",
  'rg --counts 3 literals': 'rg --counts -F -e alpha -e RARE_NEEDLE_TOKEN -e zzz_absent .',
};
const batchCmds = Object.values(warmSearches).concat(['rg -c spawn_ .']);

async function main() {
  const conns = {};
  const metricConns = {};
  for (const [which, bin] of Object.entries(builds)) {
    conns[which] = connect(bin);
    await conns[which].init();
    metricConns[which] = connect(bin, { metrics: true, tag: which });
    await metricConns[which].init();
  }

  // Parity: every search returns the same output from both builds, cold and warm.
  for (const cmd of [...Object.values(warmSearches), 'rg -c RARE_NEEDLE_TOKEN .']) {
    const outs = {};
    for (const which of Object.keys(builds)) {
      const cold = body(await conns[which].tool('run', { cmd, cwd: repo, max_output_bytes: 2_000_000 }));
      const warm = body(await conns[which].tool('run', { cmd, cwd: repo, max_output_bytes: 2_000_000 }));
      assert.equal(cold, warm, `${which}: cold and warm differ for ${cmd}`);
      outs[which] = warm;
    }
    assert.equal(outs.candidate, outs.baseline, `builds differ for: ${cmd}`);
    assert(!outs.candidate.includes('.png') && !outs.candidate.includes('.rbxl'), `binary file matched: ${cmd}`);
  }

  await compare('run `echo ok` (metrics off)', 101, 10, (w) => timed(() => conns[w].tool('run', { cmd: 'echo ok' })));
  await compare('run `echo ok` (metrics on)', 101, 10, (w) => timed(() => metricConns[w].tool('run', { cmd: 'echo ok' })));
  await compare('run_batch 4× echo (metrics on)', 51, 5, (w) => timed(() =>
    metricConns[w].tool('run_batch', { cmds: ['echo a', 'echo b', 'echo c', 'echo d'] })));
  await compare('run `whoami`', 51, 5, (w) => timed(() => conns[w].tool('run', { cmd: 'whoami' })));
  await compare('run `date +%Y-%m-%d`', 51, 5, (w) => timed(() => conns[w].tool('run', { cmd: 'date +%Y-%m-%d' })));
  await compare('run `hostname -s`', 51, 5, (w) => timed(() => conns[w].tool('run', { cmd: 'hostname -s' })));

  for (const [name, cmd] of Object.entries(warmSearches)) {
    await compare(`warm ${name}`, 41, 5, (w) => timed(() => conns[w].tool('run', { cmd, cwd: repo, max_output_bytes: 2_000_000 })));
  }
  await compare('warm run_batch 6 rg', 31, 3, (w) =>
    timed(() => conns[w].tool('run_batch', { cmds: batchCmds, cwd: repo, max_concurrency: 6, max_output_bytes: 2_000_000 })));

  // Cold: a fresh server per sample, so the batch's six searches all start on an empty cache.
  await compare('cold run_batch 6 rg (fresh server)', 15, 2, async (w) => {
    const c = connect(builds[w]);
    await c.init();
    const ms = await timed(() => c.tool('run_batch', { cmds: batchCmds, cwd: repo, max_concurrency: 6, max_output_bytes: 2_000_000 }));
    await c.close();
    return ms;
  });

  // Session wait_for on ~1.9 MB of output ahead of the banner.
  const chatty = "/bin/sh -c '/usr/bin/seq 1 60000 | /usr/bin/sed \"s/^/log line padding padding padding /\"; echo READY_BANNER; /bin/sleep 30'";
  await compare('session wait_for after 1.9 MB output', 11, 1, async (w) => {
    let id;
    const ms = await timed(async () => {
      const text = await conns[w].tool('session', { action: 'start', cmd: chatty, cwd: work, wait_for: 'READY_BANNER', timeout_ms: 30000 });
      assert.match(text, /READY_BANNER/, text.slice(-300));
      id = text.match(/session (s\d+)/)[1];
    });
    await conns[w].tool('session', { action: 'kill', id });
    return ms;
  });

  if (realRepo) {
    for (const [name, cmd] of Object.entries({
      'real repo: warm rg -n rare literal': 'rg -n zz_fastsh_absent_token_zz .',
      'real repo: warm rg -c -i regex': "rg -c -i 'todo|fixme' .",
      'real repo: warm rg -l word': 'rg -l -w Players .',
    })) {
      const outs = {};
      for (const which of Object.keys(builds)) {
        await conns[which].tool('run', { cmd, cwd: realRepo });
        outs[which] = body(await conns[which].tool('run', { cmd, cwd: realRepo, max_output_bytes: 2_000_000 }));
      }
      assert.equal(outs.candidate, outs.baseline, `builds differ on real repo for: ${cmd}`);
      await compare(name, 31, 3, (w) => timed(() => conns[w].tool('run', { cmd, cwd: realRepo, max_output_bytes: 2_000_000 })));
    }
    await compare('real repo: cold run_batch 4 rg (fresh server)', 11, 1, async (w) => {
      const c = connect(builds[w]);
      await c.init();
      const ms = await timed(() => c.tool('run_batch', {
        cmds: ['rg -c -i todo .', 'rg -l -w Players .', 'rg -c zz_absent_zz .', 'rg -c -F require .'],
        cwd: realRepo, max_concurrency: 4, max_output_bytes: 2_000_000,
      }));
      await c.close();
      return ms;
    });
  }

  for (const c of [...Object.values(conns), ...Object.values(metricConns)]) await c.close();

  const fmt = (x) => (x >= 100 ? x.toFixed(0) : x >= 10 ? x.toFixed(1) : x.toFixed(2));
  const table = [
    '| Scenario | Baseline median (p95) | New median (p95) | Speedup |',
    '| --- | ---: | ---: | ---: |',
    ...results.map((r) => `| ${r.name} | ${fmt(r.baseline.median)} ms (${fmt(r.baseline.p95)}) | ${fmt(r.candidate.median)} ms (${fmt(r.candidate.p95)}) | ${r.speedup.toFixed(2)}× |`),
  ].join('\n');
  console.log(JSON.stringify({
    fixture: { files: fixtureFiles, bytes: fixtureBytes },
    realRepo: realRepo ?? null,
    results,
  }, null, 2));
  console.log(`\n${table}`);
}

try {
  await main();
} finally {
  await rm(work, { recursive: true, force: true });
}
