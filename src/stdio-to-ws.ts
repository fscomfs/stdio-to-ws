import type { ChildProcess } from "node:child_process";
import { spawn } from "node:child_process";
import { randomUUID } from "node:crypto";
import { StringDecoder } from "node:string_decoder";
import { inspect } from "node:util";
import { WebSocket, WebSocketServer } from "ws";
import {
  attachFileChannel,
  DEFAULT_FILE_ROOTS,
  FILE_CHANNEL_HEADER,
  FILE_DISABLED_CLOSE_CODE,
  type FileChannelOptions,
} from "./file-channel.js";

let isQuiet = false;

function logError(...args: unknown[]): void {
  if (!isQuiet) console.error("[stdio-to-ws]", ...args);
}
function log(...args: unknown[]): void {
  if (!isQuiet) console.log("[stdio-to-ws]", ...args);
}

function prettyPrintMessage(
  direction: "[Client → Server]" | "[Server → Client]",
  message: string,
): void {
  if (isQuiet) return;
  try {
    const parsed = JSON.parse(message);
    console.log(`${direction}:`, inspect(parsed, { depth: 5, colors: true }));
  } catch {
    // Not JSON, print as-is
    console.log(`${direction}:`, message);
  }
}

/** How stdout of the child is split into WebSocket messages. */
export type Framing = "line" | "raw";

/**
 * Strip an LSP-style `Content-Length` header if present.
 * ACP itself is newline-delimited, but this keeps the bridge usable for LSP-like agents.
 */
function stripContentLength(message: string): string {
  return message.replace(/^Content-Length: \d+\r?\n\r?\n/, "");
}

// Close code used when a connection is superseded by a newer one carrying the same client id.
const SUPERSEDED_CLOSE_CODE = 4001;

// Persistence support for reconnections
interface Client {
  id: string;
  child: ChildProcess;
  /**
   * The single active socket. A client id maps to exactly one agent process with one
   * stdin/stdout pair, so a reconnect replaces this reference and supersedes the old socket.
   */
  ws: WebSocket;
  buffer: string[];
  cleanupTimer?: NodeJS.Timeout;
}

const clients = new Map<string, Client>();

function cleanupClient(clientId: string): void {
  const client = clients.get(clientId);
  if (!client) return;

  log(`Cleaning up client ${clientId}`);
  if (client.cleanupTimer) {
    clearTimeout(client.cleanupTimer);
  }
  client.child.kill();
  clients.delete(clientId);
}

/** Deliver child output to the active socket, or buffer it while the client is disconnected. */
function sendToClient(client: Client, content: string, persist: boolean): void {
  if (client.ws.readyState === WebSocket.OPEN) {
    client.ws.send(content);
  } else if (persist) {
    client.buffer.push(content);
  }
}

/** Forward child stdout to the socket, splitting it into messages according to `framing`. */
function pipeStdoutToClient(client: Client, framing: Framing, persist: boolean): void {
  // Decode UTF-8 across chunk boundaries so multi-byte characters are never split
  const decoder = new StringDecoder("utf8");
  let pending = "";

  const deliver = (content: string): void => {
    const stripped = stripContentLength(content);
    prettyPrintMessage("[Server → Client]", stripped);
    sendToClient(client, stripped, persist);
  };

  const stdout = client.child.stdout;
  if (!stdout) return;

  stdout.on("data", (data: Buffer) => {
    try {
      pending += decoder.write(data);
      if (framing === "raw") {
        deliver(pending);
        pending = "";
        return;
      }
      // ACP messages are newline-delimited: emit exactly one message per WebSocket frame
      let newline = pending.indexOf("\n");
      while (newline !== -1) {
        deliver(pending.slice(0, newline + 1));
        pending = pending.slice(newline + 1);
        newline = pending.indexOf("\n");
      }
    } catch (error) {
      logError("Failed to send data to WebSocket:", error);
    }
  });

  stdout.on("end", () => {
    // Flush whatever the child wrote after its last newline
    try {
      pending += decoder.end();
      if (pending) deliver(pending);
      pending = "";
    } catch (error) {
      logError("Failed to send data to WebSocket:", error);
    }
  });
}

/**
 * Wire socket → child forwarding and the disconnect grace period for `webSocket`.
 * Only one socket per client is active: if the client is already bound to another socket
 * (e.g. a half-open TCP connection left over from a network switch), that socket is
 * superseded so it neither receives output nor writes to the child.
 */
function attachSocket(
  client: Client,
  webSocket: WebSocket,
  options: { persist: boolean; gracePeriodMs: number },
): void {
  const { persist, gracePeriodMs } = options;
  // -1 means infinite grace period (no cleanup)
  const isInfinite = gracePeriodMs === -1;

  const previous = client.ws;
  if (previous !== webSocket) {
    // Rebind first so the old socket's close event is ignored below
    client.ws = webSocket;
    previous.removeAllListeners("message");
    previous.removeAllListeners("close");
    previous.removeAllListeners("error");
    log(`Superseding previous connection for client ${client.id}`);
    if (previous.readyState < WebSocket.CLOSING) {
      previous.close(SUPERSEDED_CLOSE_CODE, "Superseded by a newer connection");
    }
  }

  webSocket.on("message", (data) => {
    try {
      const content = stripContentLength(data.toString());
      prettyPrintMessage("[Client → Server]", content);
      client.child.stdin?.write(content);
    } catch (error) {
      logError("Failed to write to child stdin:", error);
    }
  });

  webSocket.on("error", (error) => {
    logError("WebSocket error:", error);
  });

  webSocket.on("close", () => {
    // A superseded socket closing must not touch the client's lifecycle
    if (client.ws !== webSocket) return;

    if (!persist) {
      client.child.kill();
      return;
    }

    log(
      `WebSocket closed for client ${client.id}${isInfinite ? " (infinite persistence)" : ", starting grace period"}`,
    );
    if (!isInfinite) {
      client.cleanupTimer = setTimeout(() => {
        cleanupClient(client.id);
      }, gracePeriodMs);
    }
  });
}

function handleWebSocketConnection(
  command: string[],
  webSocket: WebSocket,
  options: {
    persist: boolean;
    gracePeriodMs: number;
    framing: Framing;
    clientId?: string;
    env?: Record<string, string>;
  },
): void {
  const { persist, gracePeriodMs, framing, clientId: requestedId, env: clientEnv } = options;

  // Reconnect to an existing client if possible
  let client = persist && requestedId ? clients.get(requestedId) : undefined;
  const isReconnect = client !== undefined;

  if (client) {
    log(`Reconnecting to existing client ${client.id}`);
    if (client.cleanupTimer) {
      clearTimeout(client.cleanupTimer);
      client.cleanupTimer = undefined;
    }
  } else {
    const child = spawn(command[0]!, command.slice(1), {
      env: clientEnv ? { ...process.env, ...clientEnv } : process.env,
    });
    const fresh: Client = { id: requestedId || randomUUID(), child, ws: webSocket, buffer: [] };
    client = fresh;
    if (persist) {
      clients.set(fresh.id, fresh);
      log(`Created new client ${fresh.id}`);
    }

    // Writes can fail asynchronously (e.g. EPIPE once the child stopped reading stdin);
    // without a listener that would crash the bridge instead of just failing the write
    child.stdin?.on("error", (error) => {
      logError("Child stdin error:", error);
    });

    child.on("error", (error) => {
      logError("Child process error:", error);
      if (persist) cleanupClient(fresh.id);
      fresh.ws.close();
    });

    child.on("exit", (code) => {
      log(`Child process exited with code ${code}`);
      if (persist) cleanupClient(fresh.id);
      // Close whichever socket is active now, which may be a later one than the original
      fresh.ws.close();
    });

    pipeStdoutToClient(fresh, framing, persist);

    if (persist) {
      webSocket.send(JSON.stringify({ type: "connected", clientId: fresh.id }));
    }
  }

  const active = client;
  attachSocket(active, webSocket, { persist, gracePeriodMs });

  if (isReconnect) {
    // Send reconnect confirmation and flush buffered messages
    webSocket.send(JSON.stringify({ type: "reconnect", clientId: active.id }));
    for (const msg of active.buffer) {
      webSocket.send(msg);
    }
    active.buffer = [];
  }
}

export function startWebSocketServer(opts: {
  port: number;
  command: string[];
  corsOrigin?: string | string[] | boolean;
  quiet?: boolean;
  persist?: boolean;
  gracePeriodMs?: number;
  framing?: Framing;
  /** Directory paths the file channel may operate in; empty = file channel disabled. Default: `/project`. */
  fileRoots?: string[];
  /** Largest file the file channel writes or reads, in bytes. Default: 268435456 (256 MiB). */
  fileMaxBytes?: number;
}): void {
  const {
    port,
    command,
    corsOrigin,
    quiet = false,
    persist = false,
    gracePeriodMs = 30000,
    framing = "line",
    fileRoots = DEFAULT_FILE_ROOTS,
    fileMaxBytes = 268435456,
  } = opts;
  isQuiet = quiet;

  const wss = new WebSocketServer({
    port,
    verifyClient: corsOrigin
      ? ({ origin }: { origin: string }) => {
          if (corsOrigin === true) return true;
          if (typeof corsOrigin === "string") return origin === corsOrigin;
          if (Array.isArray(corsOrigin)) return corsOrigin.includes(origin);
          return false;
        }
      : undefined,
  });

  wss.on("error", (error) => {
    logError("WebSocket server error:", error);
  });

  wss.on("connection", (webSocket, request) => {
    const clientId = request.headers["x-client-id"] as string | undefined;
    const envHeader = request.headers["x-env"] as string | undefined;

    let clientEnv: Record<string, string> | undefined;
    if (envHeader) {
      try {
        clientEnv = JSON.parse(envHeader);
      } catch {
        logError("Invalid X-Env header, must be a JSON object");
      }
    }

    // The file channel is a separate mode of the same port: such a connection
    // is never bridged to a child process.
    if (request.headers[FILE_CHANNEL_HEADER] === "files") {
      if (fileRoots.length === 0) {
        log("Refused a file channel connection: the file channel is disabled (--no-files)");
        webSocket.close(FILE_DISABLED_CLOSE_CODE, "file channel is not enabled");
        return;
      }
      log(`File channel connection (roots: ${fileRoots.join(", ")})`);
      const fileOptions: FileChannelOptions = { roots: fileRoots, maxBytes: fileMaxBytes, log };
      void attachFileChannel(webSocket, fileOptions).catch((error: unknown) => {
        logError("File channel failed to start:", error);
        webSocket.close(FILE_DISABLED_CLOSE_CODE, "file channel failed to start");
      });
      return;
    }

    log(
      "New WebSocket connection",
      clientId ? `(X-Client-Id: ${clientId})` : "(no X-Client-Id header)",
    );
    handleWebSocketConnection(command, webSocket, {
      persist,
      gracePeriodMs,
      framing,
      clientId,
      env: clientEnv,
    });
  });

  const graceDisplay = gracePeriodMs === -1 ? "infinite" : `${gracePeriodMs / 1000}s`;
  log(
    `WebSocket server listening on port ${port}${persist ? ` (persistence enabled, grace period: ${graceDisplay})` : ""} (framing: ${framing})`,
  );
  if (fileRoots.length > 0) {
    log(`File channel enabled (roots: ${fileRoots.join(", ")}, max file: ${fileMaxBytes} bytes)`);
  }
}
