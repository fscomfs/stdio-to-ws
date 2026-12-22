import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import { createHash } from "node:crypto";
import { mkdtemp, readFile, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { test } from "node:test";
import { fileURLToPath } from "node:url";
import { WebSocket } from "ws";

const MAIN = fileURLToPath(new URL("../dist/main.js", import.meta.url));
const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));
const sha256 = (data) => createHash("sha256").update(data).digest("hex");

let workDir;
let nextPort = 30000 + Math.floor(Math.random() * 10000);

test.before(async () => {
  workDir = await mkdtemp(join(tmpdir(), "stdio-to-ws-files-test-"));
});

test.after(async () => {
  await rm(workDir, { recursive: true, force: true });
});

async function startProxy(extraArgs) {
  const script = join(workDir, "agent.mjs");
  await writeFile(script, "setInterval(() => {}, 1000);\n");
  const port = nextPort++;
  // string-argv treats backslashes as escapes, so use forward slashes on every platform
  const command = `"${process.execPath.replaceAll("\\", "/")}" "${script.replaceAll("\\", "/")}"`;
  const proxy = spawn(process.execPath, [MAIN, "-p", String(port), command, ...extraArgs], {
    stdio: ["ignore", "pipe", "pipe"],
  });
  let output = "";
  const collect = (d) => {
    output += d;
  };
  proxy.stdout.on("data", collect);
  proxy.stderr.on("data", collect);

  for (let attempt = 0; attempt < 50 && !output.includes("listening on port"); attempt++) {
    await sleep(100);
  }
  if (!output.includes("listening on port")) {
    proxy.kill("SIGKILL");
    throw new Error(`Proxy did not start.\n${output}`);
  }
  return { proxy, url: `ws://localhost:${port}` };
}

async function stopProxy(proxy) {
  proxy.kill("SIGKILL");
  await sleep(100);
}

const FRAME_TIMEOUT_MS = 5000;

/**
 * Open a file channel connection. Frames are queued in arrival order, and
 * `next` hands them out one at a time: only one reader may wait at once.
 */
function openFiles(url) {
  return new Promise((resolve, reject) => {
    const ws = new WebSocket(url, { headers: { "X-Channel": "files" } });
    const queue = [];
    let waiter;
    const closed = new Error("file channel connection closed");
    ws.on("message", (data, isBinary) => {
      const frame = { data, isBinary };
      if (waiter) waiter(frame);
      else queue.push(frame);
    });
    ws.on("close", () => {
      if (waiter) waiter(Promise.reject(closed));
    });
    ws.once("error", reject);
    ws.once("open", () =>
      resolve({
        ws,
        // One pending read at a time; a second one would steal the first one's frames
        next: () => {
          if (queue.length > 0) return Promise.resolve(queue.shift());
          if (ws.readyState === WebSocket.CLOSED) return Promise.reject(closed);
          return new Promise((resolve, reject) => {
            waiter = (frame) => {
              clearTimeout(timer);
              waiter = undefined;
              resolve(frame);
            };
            const timer = setTimeout(() => {
              waiter = undefined;
              reject(new Error("Timed out waiting for a file channel frame"));
            }, FRAME_TIMEOUT_MS);
          });
        },
      }),
    );
  });
}

/** The next control frame that satisfies `predicate`; binary frames are skipped. */
async function nextJson(channel, predicate = () => true) {
  for (;;) {
    const frame = await channel.next();
    if (frame.isBinary) continue;
    let message;
    try {
      message = JSON.parse(frame.data.toString());
    } catch {
      continue;
    }
    if (predicate(message)) return message;
  }
}

/** Send one request and return its final reply. */
function request(channel, body) {
  channel.ws.send(JSON.stringify(body));
  return nextJson(channel, (message) => message.id === body.id && message.ok !== undefined);
}

/** Run a `write` through: request, payload, final reply. */
async function write(channel, id, path, data) {
  channel.ws.send(JSON.stringify({ id, op: "write", path, size: data.length }));
  // The payload only goes out once the bridge has accepted the write
  await nextJson(channel, (message) => message.id === id && message.accepted === true);
  channel.ws.send(data, { binary: true });
  return nextJson(channel, (message) => message.id === id && message.ok !== undefined);
}

/** Run a `read` through and return the final reply together with the payload. */
async function read(channel, id, path, maxBytes = 1 << 20) {
  channel.ws.send(JSON.stringify({ id, op: "read", path, maxBytes }));
  const chunks = [];
  for (;;) {
    const frame = await channel.next();
    if (frame.isBinary) {
      chunks.push(frame.data);
      continue;
    }
    const message = JSON.parse(frame.data.toString());
    if (message.id === id && message.ok !== undefined)
      return { ...message, data: Buffer.concat(chunks).toString() };
  }
}

// The file channel speaks POSIX paths, and `/` is only a root that contains
// everything on POSIX systems.
const posixOnly = { skip: process.platform === "win32" };

test("the default root `/` serves any path", posixOnly, async (t) => {
  // A directory outside any project layout: it lies under the system temp directory
  const dir = await mkdtemp(join(tmpdir(), "stdio-to-ws-files-outside-"));
  t.after(() => rm(dir, { recursive: true, force: true }));
  // No `--files`: the default roots apply
  const { proxy, url } = await startProxy([]);
  t.after(() => stopProxy(proxy));

  const channel = await openFiles(url);
  t.after(() => channel.ws.terminate());

  const handshake = await nextJson(channel, (message) => message.type === "files");
  assert.deepEqual(handshake.roots, ["/"]);

  assert.deepEqual(await request(channel, { id: 1, op: "stat", path: "/" }), {
    id: 1,
    ok: true,
    type: "directory",
  });
  const target = join(dir, "nested", "a.txt");
  assert.deepEqual(await request(channel, { id: 2, op: "mkdir", path: join(dir, "nested") }), {
    id: 2,
    ok: true,
  });
  assert.deepEqual(await write(channel, 3, target, "hello"), {
    id: 3,
    ok: true,
    size: 5,
    sha256: sha256("hello"),
  });
  assert.equal(await readFile(target, "utf8"), "hello");
  assert.deepEqual(await read(channel, 4, target), {
    id: 4,
    ok: true,
    size: 5,
    sha256: sha256("hello"),
    data: "hello",
  });
});

test("a narrower root still confines the channel", async (t) => {
  const root = await mkdtemp(join(tmpdir(), "stdio-to-ws-files-root-"));
  const outside = await mkdtemp(join(tmpdir(), "stdio-to-ws-files-outside-"));
  t.after(() => rm(root, { recursive: true, force: true }));
  t.after(() => rm(outside, { recursive: true, force: true }));
  const { proxy, url } = await startProxy(["--files", root]);
  t.after(() => stopProxy(proxy));

  const channel = await openFiles(url);
  t.after(() => channel.ws.terminate());
  await nextJson(channel, (message) => message.type === "files");

  const target = join(outside, "a.txt");
  const refused = await request(channel, { id: 1, op: "write", path: target, size: 5 });
  assert.equal(refused.ok, false);
  assert.equal(refused.code, "unsafe-path");
  await assert.rejects(readFile(target));

  assert.equal((await write(channel, 2, join(root, "a.txt"), "hello")).ok, true);
  assert.equal(await readFile(join(root, "a.txt"), "utf8"), "hello");
});
