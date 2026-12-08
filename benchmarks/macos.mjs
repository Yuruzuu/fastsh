import assert from 'node:assert/strict';
import { execFile, spawn } from 'node:child_process';
import { mkdtemp, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join, resolve } from 'node:path';
import { createInterface } from 'node:readline';
import { promisify } from 'node:util';

const exec = promisify(execFile);
const binary = resolve(process.argv[2] ?? 'target/release/fastsh');
const rg = process.env.FASTSH_BENCH_RG ?? 'rg';
const cwd = await mkdtemp(join(tmpdir(), 'fastsh-benchmark-'));
const { FASTSH_ROOT, FASTSH_CLIENT, RIPGREP_CONFIG_PATH, ...parentEnv } = process.env;
const env = { ...parentEnv, FASTSH_NO_METRICS: '1', LC_ALL: 'C' };

function connect() {
  const child = spawn(binary, ['mcp'], { cwd, env, stdio: ['pipe', 'pipe', 'inherit'] });
  const pending = new Map();
  let nextId = 1;
  let failure;

  function fail(error) {
    failure = error;
    for (const { reject } of pending.values()) reject(error);
    pending.clear();
  }

  const closed = new Promise((done) => child.once('close', (code, signal) => {
    fail(new Error(`FastSH closed (${signal ?? code})`));
    done();
  }));
  child.on('error', fail);
  child.stdin.on('error', fail);
  createInterface({ input: child.stdout }).on('line', (line) => {
    const response = JSON.parse(line);
    const request = pending.get(response.id);
    if (!request) return;
    pending.delete(response.id);
    if (response.error) request.reject(new Error(JSON.stringify(response.error)));
    else request.resolve(response.result);
  });

  function notify(method, params, id) {
    child.stdin.write(`${JSON.stringify({ jsonrpc: '2.0', id, method, params })}\n`);
  }

  function request(method, params) {
    if (failure) return Promise.reject(failure);
    const id = nextId++;
    return new Promise((resolveResult, rejectResult) => {
      const timer = setTimeout(() => {
        pending.delete(id);
        rejectResult(new Error(`Request timed out (${method})`));
      }, 10_000);
      pending.set(id, {
        resolve: (value) => { clearTimeout(timer); resolveResult(value); },
        reject: (error) => { clearTimeout(timer); rejectResult(error); },
      });
      notify(method, params, id);
    });
  }

  return {
    request,
    notify,
    async tool(name, args) {
      const response = await request('tools/call', { name, arguments: args });
      const text = response.content.map((part) => part.text).join('\n');
      assert(!response.isError, text);
      return text;
    },
    async close() {
      child.stdin.end();
      const timer = setTimeout(() => child.kill('SIGKILL'), 2000);
      try { await closed; } finally { clearTimeout(timer); }
    },
  };
}

function native(file, args) {
  return exec(file, args, { cwd, env, timeout: 10_000 });
}

function commandLine(command) {
  return native('/bin/zsh', ['-f', '-c', command]);
}

function summarize(samples) {
  const sorted = [...samples].sort((a, b) => a - b);
  const median = (sorted[Math.floor((sorted.length - 1) / 2)] + sorted[Math.floor(sorted.length / 2)]) / 2;
  return { median, p95: sorted[Math.ceil(0.95 * sorted.length) - 1], samples };
}

async function measure(operations, sampleCount, warmups = 5) {
  const entries = Object.entries(operations);
  const samples = entries.map(() => []);
  for (let round = 0; round < sampleCount + warmups; round++) {
    // Rotate execution order across rounds to reduce warm-cache and load bias.
    for (let offset = 0; offset < entries.length; offset++) {
      const index = (round + offset) % entries.length;
      const start = performance.now();
      await entries[index][1]();
      if (round >= warmups) samples[index].push(performance.now() - start);
    }
  }
  return Object.fromEntries(entries.map(([name], index) => [name, summarize(samples[index])]));
}

const mcp = connect();
try {
  await mcp.request('initialize', {
    protocolVersion: '2024-11-05',
    capabilities: {},
    clientInfo: { name: 'fastsh-macos-benchmark', version: '1' },
  });
  mcp.notify('notifications/initialized');
  const { tools } = await mcp.request('tools/list');
  assert.deepEqual(tools.map(({ name }) => name).sort(), ['run', 'run_batch', 'session']);
  assert(!JSON.stringify(tools).match(/"(?:anyOf|oneOf)":/));
  const session = await mcp.tool('session', { action: 'start', cmd: '/bin/cat', wait_ms: 0 });
  const sessionId = session.match(/^session (s\d+) started/)[1];
  try {
    await mcp.tool('session', { action: 'write', id: sessionId, input: 'session-ok\n' });
    const echo = await mcp.tool('session', {
      action: 'read', id: sessionId, wait_for: '^session-ok', timeout_ms: 1000,
    });
    assert.match(echo, /^session-ok\n/);
  } finally {
    assert.match(await mcp.tool('session', { action: 'kill', id: sessionId }), /killed/);
  }

  const tiny = await measure({
    zsh: async () => assert.equal((await commandLine('echo ok')).stdout, 'ok\n'),
    fastshCli: async () => assert.match((await native(binary, ['run', 'echo ok'])).stdout, /^ok\n/),
    fastshMcp: async () => assert.match(await mcp.tool('run', { cmd: 'echo ok' }), /^ok\n/),
  }, 51);

  const lineCount = 10_000;
  const jobCount = 12;
  const needle = 'FASTSH_BENCH_NEEDLE';
  const searchArgs = [];
  const expected = [];
  let fixtureBytes = 0;
  for (let index = 0; index < jobCount; index++) {
    const name = `shard-${index}.log`;
    const modulo = 7 + index;
    const contents = Array.from({ length: lineCount }, (_, line) =>
      `event ${line} request completed ${line % modulo === 0 ? needle : 'response status 200'}\n`
    ).join('');
    await writeFile(join(cwd, name), contents);
    fixtureBytes += Buffer.byteLength(contents);
    searchArgs.push(['-c', '-I', needle, name]);
    expected.push(Math.ceil(lineCount / modulo));
  }
  const commands = searchArgs.map((args) => `rg ${args.join(' ')}`);
  const count = (stdout) => Number(stdout.trim());
  const searches = await measure({
    rgSerial: async () => {
      for (const [index, args] of searchArgs.entries()) {
        assert.equal(count((await native(rg, args)).stdout), expected[index]);
      }
    },
    rgParallel: async () => {
      const outputs = await Promise.all(searchArgs.map((args) => native(rg, args)));
      assert.deepEqual(outputs.map(({ stdout }) => count(stdout)), expected);
    },
    fastshMcpSerial: async () => {
      for (const [index, cmd] of commands.entries()) {
        const text = await mcp.tool('run', { cmd });
        assert.equal(count(text.split('\n', 1)[0]), expected[index], text);
      }
    },
    fastshMcpBatch: async () => {
      const text = await mcp.tool('run_batch', { cmds: commands, max_concurrency: jobCount });
      const counts = [...text.matchAll(/^=== \[\d+\].* ===\n(\d+)\n/gm)].map((match) => Number(match[1]));
      assert.deepEqual(counts, expected, text);
    },
  }, 31);

  const inheritedPipes = "/bin/sh -c '/bin/sleep 0.65 & printf \"ready\\n\"'";
  const orphan = await measure({
    zsh: async () => assert.equal((await commandLine(inheritedPipes)).stdout, 'ready\n'),
    fastshMcp: async () => assert.match(await mcp.tool('run', { cmd: inheritedPipes }), /^ready\n/),
  }, 9, 1);

  const log = Array.from({ length: 1200 }, (_, line) => {
    if (line === 148 || line === 923) return `FAILED test_api.py::test_case_${line} - AssertionError`;
    return `test_api.py::test_case_${line} PASSED [ 50%]`;
  }).join('\n');
  await writeFile(join(cwd, 'simulated-tests.log'), `${log}\n`);
  const logOptions = { cmd: 'cat simulated-tests.log', max_output_bytes: 100_000 };
  const full = await mcp.tool('run', { ...logOptions, compact: false });
  const compact = await mcp.tool('run', { ...logOptions, compact: true });
  assert(full.startsWith(`${log}\n[`));
  const failures = (text) => text.split('\n').filter((line) => line.startsWith('FAILED '));
  assert.equal(failures(full).length, 2);
  assert.deepEqual(failures(compact), failures(full));

  const [{ stdout: chip }, { stdout: macos }, { stdout: fastshVersion }, { stdout: rgVersion }] = await Promise.all([
    native('/usr/sbin/sysctl', ['-n', 'machdep.cpu.brand_string']),
    native('/usr/bin/sw_vers', ['-productVersion']),
    native(binary, ['--version']),
    native(rg, ['--version']),
  ]);
  console.log(JSON.stringify({
    host: { chip: chip.trim(), macos: macos.trim(), arch: process.arch },
    fastsh: fastshVersion.trim(),
    rg: rgVersion.split('\n', 1)[0],
    timings: { tiny, searches, orphan },
    searchFixture: { jobCount, lineCount: jobCount * lineCount, bytes: fixtureBytes },
    inheritedPipeSeconds: 0.65,
    outputBytes: { full: Buffer.byteLength(full), compact: Buffer.byteLength(compact), failuresKept: failures(compact).length },
  }, null, 2));
} finally {
  await mcp.close();
  await rm(cwd, { recursive: true, force: true });
}
