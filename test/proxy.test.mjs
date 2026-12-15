import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import { mkdtemp, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { test } from "node:test";
import { fileURLToPath } from "node:url";
import { WebSocket } from "ws";

const MAIN = fileURLToPath(new URL("../dist/main.js", import.meta.url));
const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));

// Minimal stand-ins for an ACP agent
const AGENTS = {
  // Several newline-delimited messages in a single stdout write
  burst:
    'process.stdout.write(JSON.stringify({ jsonrpc: "2.0", id: 1, result: {} }) + "\\n" + JSON.stringify({ jsonrpc: "2.0", id: 2, result: {} }) + "\\n");\n' +
    "setInterval(() => {}, 1000);\n",
  // One message split across two writes, cutting through a multi-byte UTF-8 character
  split:
    'const msg = Buffer.from(JSON.stringify({ jsonrpc: "2.0", id: 1, result: { text: "中文" } }) + "\\n");\n' +
    'const cut = msg.indexOf(Buffer.from("中")) + 1;\n' +
    "process.stdout.write(msg.subarray(0, cut));\n" +
    "setTimeout(() => process.stdout.write(msg.subarray(cut)), 100);\n" +
    "setInterval(() => {}, 1000);\n",
  // Prints its pid, then emits a message every 200ms
  ticker:
    'console.log(JSON.stringify({ jsonrpc: "2.0", method: "pid", params: { pid: process.pid } }));\n' +
    'let id = 0; setInterval(() => console.log(JSON.stringify({ jsonrpc: "2.0", id: ++id, result: {} })), 200);\n',
  // Prints its pid, then exits like a crashing agent
  crasher:
    'console.log(JSON.stringify({ jsonrpc: "2.0", method: "pid", params: { pid: process.pid } }));\n' +
    "setTimeout(() => process.exit(1), 500);\n",
};

let agentDir;
let nextPort = 20000 + Math.floor(Math.random() * 10000);

async function startProxy(agent, extraArgs = []) {
  const script = join(agentDir, `${agent}.mjs`);
  await writeFile(script, AGENTS[agent]);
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
  proxy.output = () => output;

  // Wait for the server to report it is listening
  for (let attempt = 0; attempt < 50 && !output.includes("listening on port"); attempt++) {
    await sleep(100);
  }
  if (!output.includes("listening on port")) {
    proxy.kill("SIGKILL");
    throw new Error(`Proxy did not start.\n${output}`);
  }
  await sleep(100);
  return { proxy, url: `ws://localhost:${port}` };
}

function connect(url, headers = {}) {
  return new Promise((resolve, reject) => {
    const ws = new WebSocket(url, { headers });
    // Record every frame from the start so nothing sent right after the handshake is missed
    ws.frames = [];
    ws.on("message", (data) => ws.frames.push(data.toString()));
    ws.once("open", () => resolve(ws));
    ws.once("error", reject);
  });
}

function jsonFrames(ws) {
  return ws.frames.flatMap((frame) => {
    try {
      return [JSON.parse(frame)];
    } catch {
      return [];
    }
  });
}

function nextJson(ws, predicate = () => true) {
  return new Promise((resolve, reject) => {
    const timer = setTimeout(() => {
      ws.off("message", onMessage);
      reject(new Error("Timed out waiting for message"));
    }, 5000);
    const onMessage = (data) => {
      let msg;
      try {
        msg = JSON.parse(data.toString());
      } catch {
        return;
      }
      if (!predicate(msg)) return;
      clearTimeout(timer);
      ws.off("message", onMessage);
      resolve(msg);
    };
    ws.on("message", onMessage);
  });
}

function nextClose(ws) {
  return new Promise((resolve) =>
    ws.once("close", (code, reason) => resolve({ code, reason: reason.toString() })),
  );
}

function isAlive(pid) {
  try {
    process.kill(pid, 0);
    return true;
  } catch {
    return false;
  }
}

async function stopProxy(proxy) {
  proxy.kill("SIGKILL");
  await sleep(100);
}

test.before(async () => {
  agentDir = await mkdtemp(join(tmpdir(), "stdio-to-ws-test-"));
});

test.after(async () => {
  await rm(agentDir, { recursive: true, force: true });
});

test("line framing: one WebSocket message per newline-delimited stdout message", async (t) => {
  const { proxy, url } = await startProxy("burst");
  t.after(() => stopProxy(proxy));

  const ws = await connect(url);
  const frames = [];
  ws.on("message", (data) => frames.push(data.toString()));
  await nextJson(ws, (m) => m.id === 2);
  await sleep(200);

  assert.deepEqual(
    frames.map((f) => JSON.parse(f)),
    [
      { jsonrpc: "2.0", id: 1, result: {} },
      { jsonrpc: "2.0", id: 2, result: {} },
    ],
  );
  assert.equal(frames.length, 2, "each JSON-RPC message must arrive as its own frame");
});

test("line framing: a message split across stdout chunks is reassembled intact", async (t) => {
  const { proxy, url } = await startProxy("split");
  t.after(() => stopProxy(proxy));

  const ws = await connect(url);
  const frames = [];
  ws.on("message", (data) => frames.push(data.toString()));
  await nextJson(ws);
  await sleep(300);

  assert.deepEqual(
    frames.map((f) => JSON.parse(f)),
    [{ jsonrpc: "2.0", id: 1, result: { text: "中文" } }],
  );
});

test("raw framing: stdout chunks are forwarded as-is", async (t) => {
  const { proxy, url } = await startProxy("burst", ["--framing", "raw"]);
  t.after(() => stopProxy(proxy));

  const ws = await connect(url);
  const frame = await new Promise((resolve) =>
    ws.once("message", (data) => resolve(data.toString())),
  );
  assert.equal(frame.match(/\n/g).length, 2, "both lines should arrive in a single frame");
});

test("reconnect supersedes the old socket; its late close does not kill the agent", async (t) => {
  const { proxy, url } = await startProxy("ticker", ["--persist", "--grace-period", "1"]);
  t.after(() => stopProxy(proxy));

  const ws1 = await connect(url);
  const hello = await nextJson(ws1, (m) => m.type === "connected");
  const pid = (await nextJson(ws1, (m) => m.params?.pid)).params.pid;

  // Reconnect while the first socket is still open, as after a network switch
  const ws2 = await connect(url, { "X-Client-Id": hello.clientId });
  const reconnected = await nextJson(ws2, (m) => m.type === "reconnect");
  assert.equal(reconnected.clientId, hello.clientId);

  const oldClose = nextClose(ws1);
  await sleep(200);
  ws1.close();
  const close = await oldClose;
  assert.equal(close.code, 4001, "the superseded socket should be closed by the server");

  // Wait past the grace period: the agent must survive because ws2 is still connected
  await sleep(2000);
  assert.ok(isAlive(pid), "agent must not be killed by the superseded socket's close");

  // And output keeps flowing to the new socket only
  const id = await nextJson(ws2, (m) => typeof m.id === "number");
  assert.ok(id.id > 1, "the reconnected socket should still receive agent output");

  // Disconnecting the remaining socket starts the grace period as before
  ws2.close();
  await sleep(2000);
  assert.ok(!isAlive(pid), "agent should be killed once the grace period expires");
});

test("output produced while disconnected is replayed on reconnect", async (t) => {
  const { proxy, url } = await startProxy("ticker", ["--persist", "--grace-period", "5"]);
  t.after(() => stopProxy(proxy));

  const ws1 = await connect(url);
  const hello = await nextJson(ws1, (m) => m.type === "connected");
  const before = (await nextJson(ws1, (m) => typeof m.id === "number")).id;
  ws1.close();

  // Let the agent emit a few messages with nobody connected
  await sleep(700);

  const ws2 = await connect(url, { "X-Client-Id": hello.clientId });
  await nextJson(ws2, (m) => m.type === "reconnect");
  // Buffered frames are flushed synchronously after the reconnect notice
  await sleep(200);
  const ids = jsonFrames(ws2)
    .filter((m) => typeof m.id === "number")
    .slice(0, 3)
    .map((m) => m.id);
  assert.deepEqual(
    ids,
    [before + 1, before + 2, before + 3],
    "buffered messages must be replayed in order",
  );
});

test("agent exit closes the socket that is currently attached, not the original one", async (t) => {
  const { proxy, url } = await startProxy("crasher", ["--persist", "--grace-period", "5"]);
  t.after(() => stopProxy(proxy));

  const ws1 = await connect(url);
  const hello = await nextJson(ws1, (m) => m.type === "connected");

  const ws2 = await connect(url, { "X-Client-Id": hello.clientId });
  await nextJson(ws2, (m) => m.type === "reconnect");

  // 1005 = the server closed the socket without a status code (ws.close())
  const closed = await nextClose(ws2);
  assert.equal(closed.code, 1005, "the active socket should be closed when the agent exits");
  assert.ok(proxy.output().includes("Child process exited"), proxy.output());
});
