# stdio-to-ws

Bridge any stdio process to a WebSocket server. Optionally expose it to the internet via [Microsoft Dev Tunnels](https://aka.ms/devtunnels/docs) — no reverse proxy or DNS required.

## Usage

```bash
npx stdio-to-ws "stdio command" --port 3000
```

Example:

```bash
npx stdio-to-ws "npx @google/gemini-cli --experimental-acp" --port 3000
```

### Options

```
-p, --port <port>              Port to listen on (default: 3000)
--persist                      Keep child process alive during disconnections
-g, --grace-period <seconds>   Time in seconds before killing disconnected process (default: 30, -1 for infinite)
--tunnel                       Expose the server via a Dev Tunnel (auto-creates a wss:// URL)
--tunnel-name <name>           Use a named Dev Tunnel (reusable across restarts, implies --tunnel)
-q, --quiet                    Suppress logging output
--framing <line|raw>           How child stdout is split into WebSocket messages (default: line)
--files <root[,root...]>       Directories the file channel may serve (default: /, any path)
--files-max-mb <mb>            Largest file the file channel transfers (default: 256)
--no-files                     Disable the file channel (it is on by default)
-h, --help                     Show help message
```

### Framing

ACP (and JSON-RPC over stdio in general) is newline-delimited: one message per line. With the default
`--framing line`, the bridge reassembles stdout into exactly one message per WebSocket frame, regardless of
how the child's writes are chunked. Use `--framing raw` to forward stdout chunks as-is for protocols that
are not line-based.

### Persistence Mode

Use `--persist` to keep the child process alive during brief disconnections (e.g., iOS app backgrounding):

```bash
npx stdio-to-ws --persist "python my-script.py"
```

When enabled:

- Server sends `{"type": "connected", "clientId": "..."}` on new connection
- Client saves the `clientId` and sends it via `X-Client-Id` header on reconnect
- Messages are buffered during disconnection and replayed on reconnect
- Server sends `{"type": "reconnect", "clientId": "..."}` on reconnect, followed by the buffered messages

A `clientId` is bound to exactly one agent process, so only one connection is active at a time. If a client
reconnects while its previous socket is still open (e.g. a half-open TCP connection after a network switch),
the old socket is superseded and closed by the server with close code `4001`.

Note that `--persist` only keeps the agent process alive; it does not persist the ACP session itself. If the
process exits (crash, or grace period elapsed), a reconnect with the old `clientId` starts a fresh agent and
returns a new `{"type": "connected"}` message. Resuming the conversation is then up to the agent's own
session capabilities (`session/load` / `session/resume`).

### File Channel

The same port also serves a small file-transfer protocol. It is **on by default** and its root is `/`, the
filesystem root, so a start-up command does not have to name anything and the channel accepts any absolute
path:

```bash
npx stdio-to-ws --persist "copilot --acp"
```

`--files <root,…>` narrows it to other roots instead; `--no-files` turns the channel off. A root that does
not exist confines nothing.

A WebSocket connection that carries the request header `X-Channel: files` enters the file channel. Such a
connection is never bridged to a child process, is not a persistent client and nothing is buffered for it.
Connections without the header behave exactly as before. With the channel disabled (`--no-files`), a file
channel connection is closed with code `4003` and no child process is started.

The bridge has no authentication of its own; whoever can reach the port can use the file channel within
the roots. By default that is the whole filesystem, readable and writable as far as the bridge's own user
can, so put the bridge behind whatever guards the rest of it, such as inside a container, or narrow the
roots with `--files`.

#### Handshake

The first frame on a file channel connection is the handshake:

```json
{"type": "files", "proto": 1, "roots": ["/"], "chunk": 1048576, "maxBytes": 268435456}
```

`roots` are the roots after symlink resolution (`[]` when none of them exists), `chunk` the largest binary
frame either side sends, and `maxBytes` the bridge's file limit. A client should treat any other first
frame — or none — as "this bridge
does not have the file channel" and close the connection.

#### Messages

Text frames carry JSON control messages; binary frames carry file content. One operation is in flight at
a time, and a binary frame is only valid inside the `write` or `read` that is in flight.

| Direction | Message | Meaning |
|---|---|---|
| client → bridge | `{"id": 1, "op": "stat", "path": "/project/a.txt"}` | File type and size |
| client → bridge | `{"id": 2, "op": "list", "path": "/project"}` | Direct children, sorted by name, dot entries included |
| client → bridge | `{"id": 3, "op": "mkdir", "path": "/project/x/y"}` | Create a directory and its parents; already existing is fine |
| client → bridge | `{"id": 4, "op": "write", "path": "/project/a.bin", "size": 3, "mode": 384}` | Start a write; followed by `size` bytes of binary frames |
| client → bridge | `{"id": 5, "op": "read", "path": "/project/a.bin", "maxBytes": 1048576}` | Read a file; refuses it with `too-large` when larger than `maxBytes` |
| bridge → client | `{"id": 4, "accepted": true}` | The write is open and waiting for data |
| bridge → client | `{"ack": 1048576}` | Write progress: bytes received so far |
| bridge → client | `{"id": n, "ok": true, ...}` | Final reply of operation `n` |
| bridge → client | `{"id": n, "ok": false, "code": "...", "message": "..."}` | Final reply: the operation failed |

Final replies:

| Operation | Success payload |
|---|---|
| `stat` | `type` (`file` / `directory` / `other`), plus `size` and `mtimeMs` for files |
| `list` | `entries`: `[{ name, type, size?, mtimeMs? }]` |
| `mkdir` | — |
| `write` | `size`, `sha256` (lowercase hex, of the bytes written) |
| `read` | The file's bytes as binary frames, then `size` and `sha256` |

Failure codes: `not-found`, `not-directory`, `is-directory`, `unsafe-path`, `too-large`, `size-mismatch`,
`invalid-request`, `unknown-op`, `timeout`, `io-error`.

#### Writing

Send `write`, wait for `accepted`, then stream the content in binary frames no larger than `chunk`. The
bridge acknowledges every frame it has handed to the file with `ack`, and the final reply carries the
sha-256 of what it wrote. Keep only a few frames (4 is a good window) unacknowledged: an
acknowledgement means the bytes are written, not merely received.

The content goes to a temporary file next to the target and replaces the target only when exactly `size`
bytes have arrived, so an interrupted or failed write never leaves a partial target behind. A write that
receives no data for 60 seconds is abandoned.

#### Paths

Paths are absolute. `..`, `.` and empty segments are rejected; otherwise the reply is `unsafe-path` and nothing
is touched. A path written under one of the roots is served as written, symlinks and all: `/projects/ev_sdk`
may be a symlink to `/usr/local/ev_sdk`, and the files under it are reachable as
`/projects/ev_sdk/...`, and the same holds when the root itself is a symlink. A path written anywhere else is served
only when, symlinks followed, it lands inside
the roots. There is no delete, move or execute operation.

#### Protocol violations

A frame the bridge cannot make sense of (a binary frame outside a write, a non-JSON text frame, a reused
`id`, a second request while one is in flight) closes the connection with code `4002`.

### Dev Tunnels

Add `--tunnel` to make the WebSocket server accessible from anywhere over `wss://`, with no manual TLS or proxy setup:

```bash
npx stdio-to-ws --tunnel "copilot --acp"
```

On first run you'll be prompted to authenticate with GitHub via device code flow. The token is cached at `~/.config/stdio-to-ws/tunnel-auth.json` for subsequent runs.

Once connected the tunnel URL is printed to the console:

```
  Tunnel URL: https://<id>-3000.<cluster>.devtunnels.ms
```

Connect to this URL from any WebSocket client (e.g. [Agmente](https://github.com/rebornix/Agmente)).

#### Named tunnels

Use `--tunnel-name` to create a reusable tunnel that keeps the same URL across restarts:

```bash
npx stdio-to-ws --tunnel-name my-agent --persist --grace-period 604800 "copilot --acp"
```

If a tunnel with that name already exists it will be reused; otherwise a new one is created.

#### How it works

1. Authenticates with GitHub (device code flow, same OAuth app as VS Code).
2. Creates (or finds) a Dev Tunnel via the management API.
3. Registers the WebSocket port with anonymous connect access.
4. Starts a `TunnelRelayTunnelHost` that forwards incoming relay connections to `localhost:<port>`.

The tunnel is cleaned up automatically on SIGINT/SIGTERM.

## Development

```bash
pnpm install
pnpm test        # builds, then runs the proxy test suite (test/*.test.mjs)
```

## License

Apache 2.0
