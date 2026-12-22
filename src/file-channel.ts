import { createHash, randomBytes } from "node:crypto";
import { createReadStream } from "node:fs";
import { chmod, mkdir, open, readdir, realpath, rename, rm, stat } from "node:fs/promises";
import { posix } from "node:path";
import { WebSocket } from "ws";

/**
 * File channel (protocol 1).
 *
 * A WebSocket connection that arrives with the `X-Channel: files` header is
 * served by this module instead of being bridged to a child process: no
 * process is spawned, the socket is not registered as a persistent client and
 * nothing is buffered for replay. The socket speaks a small request/response
 * protocol:
 *
 *   text frame    {"id":n,"op":"stat"|"list"|"mkdir"|"write"|"read", ...}            request
 *   text frame    {"id":n,"ok":true,...} | {"id":n,"ok":false,"code","message"}       final reply
 *   text frame    {"ack":bytesWritten}                                                 write progress
 *   binary frame  payload of the single in-flight `write` / `read`
 *
 * One operation is in flight at a time. Every path is confined to the roots
 * given at startup (`--files`, default `/`, which serves any path), a symlink
 * under a root leading wherever it may. There is deliberately no delete,
 * move or execute operation.
 */

/** Protocol version announced in the handshake. */
export const FILE_CHANNEL_PROTO = 1;

/** Request header that selects the file channel. */
export const FILE_CHANNEL_HEADER = "x-channel";

/** Close code: the client violated the protocol. */
export const FILE_PROTOCOL_ERROR_CLOSE_CODE = 4002;

/** Close code: the file channel is not enabled on this bridge. */
export const FILE_DISABLED_CLOSE_CODE = 4003;

/**
 * Roots the file channel serves when the caller names none: the filesystem
 * root, which contains every absolute path, so the channel accepts any path.
 * Narrow them with `--files`, or turn the channel off with `--no-files`.
 */
export const DEFAULT_FILE_ROOTS: string[] = ["/"];

/** Payload upper bound of one binary frame. */
export const FILE_CHUNK_BYTES = 1024 * 1024;

/** How many binary frames a read may have handed to the socket before waiting for their send callbacks. */
const READ_WINDOW_FRAMES = 4;

/** A `write` that receives no data for this long is abandoned. */
const WRITE_IDLE_MS = 60_000;

export interface FileChannelOptions {
  /** Directory paths the channel may operate in. */
  roots: string[];
  /** Largest file the channel writes or reads, in bytes. */
  maxBytes: number;
  /** The bridge's logger (already respects the quiet flag). */
  log: (...args: unknown[]) => void;
}

interface Failure {
  ok: false;
  code: string;
  message: string;
  [key: string]: unknown;
}

/** A path that is lexically invalid or outside the roots. */
class UnsafePathError extends Error {}

interface WriteState {
  op: "write";
  id: number;
  size: number;
  target: string;
  temp: string;
  mode: number | undefined;
  handle: Awaited<ReturnType<typeof open>>;
  hash: ReturnType<typeof createHash>;
  received: number;
  idleTimer: NodeJS.Timeout | undefined;
}

interface ReadState {
  op: "read";
  stream: ReturnType<typeof createReadStream>;
}

type InFlight = WriteState | ReadState;

interface Session {
  ws: WebSocket;
  options: FileChannelOptions;
  /** The roots after `realpath`; announced in the handshake. */
  roots: string[];
  /** Where a path written as is is served: each root as it was named and after `realpath`. */
  allowedRoots: string[];
  inFlight: InFlight | undefined;
  /** Request ids answered so far; a reused id is a protocol violation. */
  seen: Set<number>;
  /** Handlers run strictly one after another, in arrival order. */
  chain: Promise<unknown>;
  closed: boolean;
}

function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === "object" && value !== null && !Array.isArray(value);
}

function failure(code: string, message: string): Failure {
  return { ok: false, code, message };
}

function toBuffer(data: unknown): Buffer {
  if (Buffer.isBuffer(data)) return data;
  if (Array.isArray(data)) return Buffer.concat(data);
  return Buffer.from(data as ArrayBuffer);
}

function isOpen(ws: WebSocket): boolean {
  return ws.readyState === WebSocket.OPEN;
}

function send(ws: WebSocket, control: Record<string, unknown>): void {
  if (!isOpen(ws)) return;
  ws.send(JSON.stringify(control));
}

/** Send one binary frame; resolves once its send callback has fired. */
function sendFrame(ws: WebSocket, payload: Buffer): Promise<void> {
  return new Promise((resolve, reject) => {
    ws.send(payload, { binary: true }, (error) => {
      if (error) reject(error);
      else resolve();
    });
  });
}

/**
 * Describe a filesystem failure as a protocol failure. `not-found` is the one
 * code clients branch on; everything else stays visible as `io-error`.
 */
function fsFailure(error: unknown, pathname: string): Failure {
  const code = (error as NodeJS.ErrnoException).code;
  if (code === "ENOENT" || code === "ENOTDIR")
    return failure("not-found", `no such file or directory: ${pathname}`);
  return failure("io-error", `${pathname}: ${(error as Error).message}`);
}

/**
 * Whether a path is `root` itself or lies underneath it. The root `/`
 * contains every path, so naming it as a root lifts the confinement.
 */
function isWithinRoot(root: string, pathname: string): boolean {
  return root === "/" || pathname === root || pathname.startsWith(`${root}/`);
}

/**
 * Normalize an absolute path and confine it to the roots: reject `..`, `.`,
 * empty segments and NUL lexically. Returns the path the operation should
 * act on.
 *
 * A path written under one of the roots is served as written, symlinks and
 * all: `/projects/ev_sdk` may be a symlink to `/usr/local/ev_sdk`, and the
 * files under it are still reachable through `/projects/ev_sdk/...`. A path
 * written anywhere else is served only when it resolves, symlinks followed,
 * to somewhere inside the roots.
 */
export async function resolveWithinRoots(
  pathname: string,
  session: Pick<Session, "roots" | "allowedRoots">,
): Promise<string> {
  if (!posix.isAbsolute(pathname) || pathname.includes("\0")) {
    throw new UnsafePathError("path must be absolute and must not contain NUL");
  }
  // A single trailing slash is tolerated; any other empty segment is not.
  const requested = pathname.replace(/\/$/, "") || "/";
  const segments = requested === "/" ? [] : requested.split("/").slice(1);
  if (segments.some((segment) => segment === "" || segment === "." || segment === "..")) {
    throw new UnsafePathError("path must not contain empty, '.' or '..' segments");
  }
  if (session.allowedRoots.some((root) => isWithinRoot(root, requested))) return requested;
  // Written outside the roots. Walk up from the path as written: an ancestor
  // that is one of the roots means the path was written under it after all,
  // with a symlinked ancestor spelled out. Otherwise the nearest existing
  // ancestor shows where its symlinks lead.
  let current = requested;
  const rest: string[] = [];
  let resolved: string | undefined;
  for (;;) {
    try {
      const real = await realpath(current);
      if (session.roots.includes(real)) return requested;
      resolved ??= real;
    } catch (error) {
      // Until an existing ancestor turns up, an unusual failure is the operation's to report
      if (resolved === undefined) {
        const code = (error as NodeJS.ErrnoException).code;
        const parent = posix.dirname(current);
        if ((code !== "ENOENT" && code !== "ENOTDIR") || parent === current) throw error;
        rest.unshift(posix.basename(current));
      }
    }
    const parent = posix.dirname(current);
    if (parent === current) break;
    current = parent;
  }
  if (resolved === undefined || !session.roots.some((root) => isWithinRoot(root, resolved))) {
    throw new UnsafePathError("path is outside the roots this bridge serves");
  }
  return posix.join(resolved, ...rest);
}

function typeOf(stats: Awaited<ReturnType<typeof stat>>): "file" | "directory" | "other" {
  if (stats.isDirectory()) return "directory";
  if (stats.isFile()) return "file";
  return "other";
}

async function statOf(target: string): Promise<Record<string, unknown>> {
  const stats = await stat(target);
  const type = typeOf(stats);
  return stats.isFile()
    ? { ok: true, type, size: stats.size, mtimeMs: Math.round(stats.mtimeMs) }
    : { ok: true, type };
}

/** Direct children of a directory, sorted by name; dot entries included. */
async function listOf(target: string): Promise<Record<string, unknown>> {
  const stats = await stat(target);
  if (!stats.isDirectory()) return failure("not-directory", "not a directory");
  const names = await readdir(target);
  const entries: { name: string; type: string; size?: number; mtimeMs?: number }[] = [];
  for (const name of names) {
    // A broken symlink or an unreadable entry still shows up, as `other`.
    const entryStats = await stat(posix.join(target, name)).catch(() => undefined);
    const entry: (typeof entries)[number] = {
      name,
      type: entryStats === undefined ? "other" : typeOf(entryStats),
    };
    if (entryStats?.isFile()) {
      entry.size = entryStats.size;
      entry.mtimeMs = Math.round(entryStats.mtimeMs);
    }
    entries.push(entry);
  }
  entries.sort((left, right) => (left.name < right.name ? -1 : left.name > right.name ? 1 : 0));
  return { ok: true, entries };
}

/** Remove the temporary file of a write that will not complete. */
async function discardWrite(write: WriteState): Promise<void> {
  if (write.idleTimer !== undefined) clearTimeout(write.idleTimer);
  write.idleTimer = undefined;
  await write.handle.close().catch(() => {});
  await rm(write.temp, { force: true }).catch(() => {});
}

/** Fail the write in flight without touching its target, and report why. */
async function abortWrite(session: Session, write: WriteState, reason: Failure): Promise<void> {
  session.inFlight = undefined;
  await discardWrite(write);
  session.options.log(`file write ${write.target} failed (${reason.code})`);
  send(session.ws, { id: write.id, ...reason });
}

/** The declared byte count has arrived: publish the temp file over the target. */
async function finishWrite(session: Session, write: WriteState): Promise<void> {
  try {
    if (write.idleTimer !== undefined) clearTimeout(write.idleTimer);
    write.idleTimer = undefined;
    await write.handle.close();
    await rename(write.temp, write.target);
    if (write.mode !== undefined) await chmod(write.target, write.mode);
  } catch (error) {
    session.inFlight = undefined;
    await rm(write.temp, { force: true }).catch(() => {});
    session.options.log(`file write ${write.target} failed (io-error)`);
    send(session.ws, { id: write.id, ...failure("io-error", (error as Error).message) });
    return;
  }
  session.inFlight = undefined;
  session.options.log(`file write ${write.target} (${write.received} bytes)`);
  send(session.ws, {
    id: write.id,
    ok: true,
    size: write.received,
    sha256: write.hash.digest("hex"),
  });
}

async function beginWrite(
  session: Session,
  id: number,
  request: Record<string, unknown>,
): Promise<void> {
  const size = request.size;
  if (!Number.isSafeInteger(size) || (size as number) < 0) {
    send(session.ws, { id, ...failure("invalid-request", "size must be a non-negative integer") });
    return;
  }
  if ((size as number) > session.options.maxBytes) {
    send(session.ws, {
      id,
      ...failure("too-large", `file exceeds the bridge limit of ${session.options.maxBytes} bytes`),
    });
    return;
  }
  const mode = request.mode;
  if (
    mode !== undefined &&
    (!Number.isSafeInteger(mode) || (mode as number) < 0 || (mode as number) > 0o777)
  ) {
    send(session.ws, { id, ...failure("invalid-request", "mode must be an integer in 0..511") });
    return;
  }
  const target = await resolveWithinRoots(request.path as string, session);
  const directory = posix.dirname(target);
  await mkdir(directory, { recursive: true });
  // The temp file lives in the target's directory so the final rename stays on one filesystem.
  const temp = posix.join(
    directory,
    `.${posix.basename(target)}.cvmart-upload-${randomBytes(6).toString("hex")}`,
  );
  const handle = await open(temp, "wx", 0o600);
  const write: WriteState = {
    op: "write",
    id,
    size: size as number,
    target,
    temp,
    mode: mode as number | undefined,
    handle,
    hash: createHash("sha256"),
    received: 0,
    idleTimer: undefined,
  };
  session.inFlight = write;
  send(session.ws, { id, accepted: true });
  if (write.size === 0) {
    await finishWrite(session, write);
    return;
  }
  write.idleTimer = setTimeout(() => {
    if (session.inFlight === write)
      void abortWrite(
        session,
        write,
        failure("timeout", "no data received for the write in progress"),
      );
  }, WRITE_IDLE_MS);
  write.idleTimer.unref?.();
}

async function beginRead(
  session: Session,
  id: number,
  request: Record<string, unknown>,
): Promise<void> {
  const maxBytes = request.maxBytes;
  if (!Number.isSafeInteger(maxBytes) || (maxBytes as number) < 0) {
    send(session.ws, {
      id,
      ...failure("invalid-request", "maxBytes must be a non-negative integer"),
    });
    return;
  }
  const pathname = request.path as string;
  const target = await resolveWithinRoots(pathname, session);
  const stats = await stat(target);
  if (!stats.isFile()) {
    send(session.ws, { id, ...failure("is-directory", `not a file: ${pathname}`) });
    return;
  }
  if (stats.size > (maxBytes as number)) {
    session.options.log(`file read ${pathname} refused (too-large, ${stats.size} bytes)`);
    send(session.ws, {
      id,
      ...failure("too-large", `file is ${stats.size} bytes, more than the requested ${maxBytes}`),
    });
    return;
  }
  const stream = createReadStream(target, { highWaterMark: FILE_CHUNK_BYTES });
  session.inFlight = { op: "read", stream };
  const hash = createHash("sha256");
  let sent = 0;
  // Frames handed to the socket whose send callback has not fired yet.
  const window: Promise<void>[] = [];
  try {
    for await (const piece of stream) {
      const chunk = piece as Buffer;
      hash.update(chunk);
      for (let offset = 0; offset < chunk.length; offset += FILE_CHUNK_BYTES) {
        if (session.closed || !isOpen(session.ws)) return;
        const end = Math.min(offset + FILE_CHUNK_BYTES, chunk.length);
        window.push(sendFrame(session.ws, chunk.subarray(offset, end)));
        sent += end - offset;
        // Bound what this process hands over before the peer has taken it: a
        // send callback fires once the frame left the socket's write queue.
        // (`ws` has no send-side `drain` event to wait for.)
        if (window.length > READ_WINDOW_FRAMES) await window.shift();
      }
    }
    await Promise.all(window);
    if (session.closed) return;
    session.inFlight = undefined;
    session.options.log(`file read ${pathname} (${sent} bytes)`);
    send(session.ws, { id, ok: true, size: sent, sha256: hash.digest("hex") });
  } catch (error) {
    session.inFlight = undefined;
    stream.destroy();
    send(session.ws, { id, ...failure("io-error", (error as Error).message) });
  }
}

/** A binary frame: payload of the write in flight, nothing else. */
async function onBinary(session: Session, payload: Buffer): Promise<void> {
  if (session.closed) return;
  const write = session.inFlight;
  if (write?.op !== "write") throw new Error("binary frame outside of a write");
  if (payload.length === 0) return;
  if (write.received + payload.length > write.size) {
    await abortWrite(
      session,
      write,
      failure("size-mismatch", "more bytes than the write declared"),
    );
    return;
  }
  try {
    write.hash.update(payload);
    // Awaiting the write is what bounds the bridge's memory: the client keeps
    // only a small window of unacknowledged chunks in flight.
    await write.handle.write(payload);
    write.received += payload.length;
    write.idleTimer?.refresh();
    send(session.ws, { ack: write.received });
    if (write.received === write.size) await finishWrite(session, write);
  } catch (error) {
    if (session.inFlight === write)
      await abortWrite(session, write, failure("io-error", (error as Error).message));
  }
}

async function onControl(session: Session, text: string): Promise<void> {
  if (session.closed) return;
  let request: unknown;
  try {
    request = JSON.parse(text);
  } catch {
    throw new Error("control frame is not JSON");
  }
  if (!isRecord(request) || !Number.isSafeInteger(request.id) || (request.id as number) < 0) {
    throw new Error("control frame is not a request with a numeric id");
  }
  const id = request.id as number;
  if (session.seen.has(id)) throw new Error(`request id ${id} was already used`);
  if (session.inFlight !== undefined)
    throw new Error("a request arrived while another operation is in flight");
  session.seen.add(id);
  const reply = (body: Record<string, unknown>) => send(session.ws, { id, ...body });
  if (typeof request.path !== "string") {
    reply(failure("invalid-request", "path is required"));
    return;
  }
  const { path: pathname, op } = request;
  try {
    if (op === "write") {
      await beginWrite(session, id, request);
    } else if (op === "read") {
      await beginRead(session, id, request);
    } else if (op === "stat") {
      const target = await resolveWithinRoots(pathname, session);
      const result = await statOf(target);
      session.options.log(`file stat ${pathname} (${String(result.type)})`);
      reply(result);
    } else if (op === "list") {
      const target = await resolveWithinRoots(pathname, session);
      const result = await listOf(target);
      session.options.log(
        `file list ${pathname} (${Array.isArray(result.entries) ? result.entries.length : 0} entries)`,
      );
      reply(result);
    } else if (op === "mkdir") {
      const target = await resolveWithinRoots(pathname, session);
      await mkdir(target, { recursive: true });
      session.options.log(`file mkdir ${pathname}`);
      reply({ ok: true });
    } else {
      reply(failure("unknown-op", `unknown operation: ${String(op)}`));
    }
  } catch (error) {
    reply(
      error instanceof UnsafePathError
        ? failure("unsafe-path", error.message)
        : fsFailure(error, pathname),
    );
  }
}

async function onClosed(session: Session): Promise<void> {
  session.closed = true;
  await session.chain.catch(() => {});
  const inFlight = session.inFlight;
  session.inFlight = undefined;
  if (inFlight?.op === "write") await discardWrite(inFlight);
  else if (inFlight !== undefined) inFlight.stream.destroy();
}

/** A protocol violation ends the connection; the temp file of a write in flight is removed. */
async function protocolError(session: Session, error: unknown): Promise<void> {
  session.options.log("file channel protocol error:", (error as Error).message);
  const inFlight = session.inFlight;
  session.inFlight = undefined;
  if (inFlight?.op === "write") await discardWrite(inFlight);
  else if (inFlight !== undefined) inFlight.stream.destroy();
  session.ws.close(FILE_PROTOCOL_ERROR_CLOSE_CODE, "file channel protocol error");
}

/**
 * Serve the file channel on `ws`. The handshake is the first frame the client
 * receives; nothing is read from the socket before the roots are resolved.
 */
export async function attachFileChannel(ws: WebSocket, options: FileChannelOptions): Promise<void> {
  const roots: string[] = [];
  // A client may write a path under a root as the root was named, or as it resolves
  const allowedRoots: string[] = [];
  for (const root of options.roots) {
    try {
      const resolved = await realpath(root);
      roots.push(resolved);
      allowedRoots.push(root.replace(/\/+$/, "") || "/", resolved);
    } catch {
      // A root that does not exist yet confines nothing and serves no path.
      options.log(`file channel root does not exist, ignoring it: ${root}`);
    }
  }
  const session: Session = {
    ws,
    options,
    roots,
    allowedRoots,
    inFlight: undefined,
    seen: new Set(),
    chain: Promise.resolve(),
    closed: false,
  };
  ws.on("message", (data: unknown, isBinary: boolean) => {
    // Handlers are serialized: a frame never overtakes the one before it, and
    // a handler's failure closes the socket instead of poisoning the queue.
    const run = isBinary
      ? () => onBinary(session, toBuffer(data))
      : () => onControl(session, toBuffer(data).toString());
    session.chain = session.chain
      .then(run, run)
      .catch((error: unknown) => void protocolError(session, error));
  });
  ws.on("close", () => void onClosed(session));
  send(ws, {
    type: "files",
    proto: FILE_CHANNEL_PROTO,
    roots,
    chunk: FILE_CHUNK_BYTES,
    maxBytes: options.maxBytes,
  });
}
