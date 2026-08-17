"""
realtime.py -- a dependency-free WebSocket + HTTP server on the Python standard library.

This module exists because the target environment has no package manager available,
so `pip install websockets` is not an option. Everything here is implemented against
RFC 6455 directly using only `http.server`, `socket`, `hashlib` and `base64`.

It is shared verbatim by three projects (appointment booking, chat, stock aggregator),
each of which supplies its own `App` object.

An application plugs in by subclassing `App` and implementing any of:

    on_connect(client)            -> called after the socket is upgraded
    on_message(client, payload)   -> called with the decoded JSON of each frame
    on_disconnect(client)         -> called once, on any form of teardown
    on_http(method, path, body)   -> return (status:int, obj) to serve a JSON REST call,
                                     or None to fall through to static file serving

Usage:

    serve(App(), static_dir="static", port=8000)
"""

import base64
import hashlib
import json
import os
import socket
import struct
import sys
import threading
import time
from http.server import SimpleHTTPRequestHandler, ThreadingHTTPServer

# The fixed GUID that RFC 6455 mandates be concatenated to the client key.
WS_MAGIC = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11"

OP_CONT, OP_TEXT, OP_BINARY = 0x0, 0x1, 0x2
OP_CLOSE, OP_PING, OP_PONG = 0x8, 0x9, 0xA


class WebSocketError(Exception):
    """Raised on a protocol violation or a peer that vanished."""


# --------------------------------------------------------------------------- #
# Frame codec
# --------------------------------------------------------------------------- #

def _recv_exactly(rfile, n):
    """Read exactly n bytes or raise. rfile.read() on a socket can short-read."""
    chunks = []
    remaining = n
    while remaining > 0:
        chunk = rfile.read(remaining)
        if not chunk:
            raise WebSocketError("peer closed mid-frame")
        chunks.append(chunk)
        remaining -= len(chunk)
    return b"".join(chunks)


def read_frame(rfile):
    """Decode one frame. Returns (opcode, payload_bytes).

    Continuation frames are reassembled by the caller (`_read_message`)."""
    header = _recv_exactly(rfile, 2)
    b0, b1 = header[0], header[1]

    fin = bool(b0 & 0x80)
    opcode = b0 & 0x0F
    masked = bool(b1 & 0x80)
    length = b1 & 0x7F

    if length == 126:
        length = struct.unpack("!H", _recv_exactly(rfile, 2))[0]
    elif length == 127:
        length = struct.unpack("!Q", _recv_exactly(rfile, 8))[0]

    # A client MUST mask its frames; a server that accepts unmasked data is
    # non-conformant, so we reject rather than silently tolerate it.
    if not masked:
        raise WebSocketError("client frame was not masked")

    mask = _recv_exactly(rfile, 4)
    payload = bytearray(_recv_exactly(rfile, length))
    for i in range(length):
        payload[i] ^= mask[i & 3]

    return fin, opcode, bytes(payload)


def build_frame(payload, opcode=OP_TEXT):
    """Encode a server->client frame. Server frames are never masked."""
    if isinstance(payload, str):
        payload = payload.encode("utf-8")

    header = bytearray([0x80 | opcode])
    length = len(payload)
    if length < 126:
        header.append(length)
    elif length < 65536:
        header.append(126)
        header += struct.pack("!H", length)
    else:
        header.append(127)
        header += struct.pack("!Q", length)
    return bytes(header) + payload


# --------------------------------------------------------------------------- #
# Client handle
# --------------------------------------------------------------------------- #

class Client:
    """One connected WebSocket peer.

    `send` is guarded by a per-client lock because application threads (timers,
    broadcast loops) may write to the same socket concurrently.
    """

    _counter = 0
    _counter_lock = threading.Lock()

    def __init__(self, conn, addr):
        with Client._counter_lock:
            Client._counter += 1
            self.id = "c%d" % Client._counter
        self.conn = conn
        self.addr = addr
        self.state = {}          # free-form per-connection app state
        self.alive = True
        self._lock = threading.Lock()

    def send(self, obj):
        """Send a JSON message. Never raises -- a dead peer just marks itself dead."""
        if not self.alive:
            return False
        data = obj if isinstance(obj, (str, bytes)) else json.dumps(obj)
        try:
            with self._lock:
                self.conn.sendall(build_frame(data, OP_TEXT))
            return True
        except OSError:
            self.alive = False
            return False

    def send_raw(self, payload, opcode):
        if not self.alive:
            return False
        try:
            with self._lock:
                self.conn.sendall(build_frame(payload, opcode))
            return True
        except OSError:
            self.alive = False
            return False

    def close(self):
        self.alive = False
        try:
            self.conn.sendall(build_frame(b"", OP_CLOSE))
        except OSError:
            pass


# --------------------------------------------------------------------------- #
# Hub
# --------------------------------------------------------------------------- #

class Hub:
    """Thread-safe registry of connected clients with broadcast helpers."""

    def __init__(self):
        self._clients = {}
        self._lock = threading.RLock()

    def add(self, client):
        with self._lock:
            self._clients[client.id] = client

    def remove(self, client):
        with self._lock:
            self._clients.pop(client.id, None)

    def all(self):
        with self._lock:
            return list(self._clients.values())

    def count(self):
        with self._lock:
            return len(self._clients)

    def broadcast(self, obj, predicate=None, exclude=None):
        """Send to every client matching `predicate`, skipping `exclude`.

        Dead clients are reaped here so a disconnected peer cannot wedge a
        broadcast for everyone else.
        """
        payload = json.dumps(obj)
        dead = []
        for client in self.all():
            if exclude is not None and client.id == exclude.id:
                continue
            if predicate is not None and not predicate(client):
                continue
            if not client.send(payload):
                dead.append(client)
        for client in dead:
            self.remove(client)


# --------------------------------------------------------------------------- #
# Application base class
# --------------------------------------------------------------------------- #

class App:
    """Override the hooks you need. `self.hub` is injected by `serve`."""

    def __init__(self):
        self.hub = Hub()

    def on_connect(self, client):
        pass

    def on_message(self, client, payload):
        pass

    def on_disconnect(self, client):
        pass

    def on_http(self, method, path, body):
        """Return (status, json_serialisable) or None to fall through to static files."""
        return None

    def on_start(self):
        """Called once after the server socket is bound. Good place for timers."""
        pass


# --------------------------------------------------------------------------- #
# HTTP + WebSocket request handler
# --------------------------------------------------------------------------- #

class _Handler(SimpleHTTPRequestHandler):
    app = None          # injected by serve()
    static_dir = None   # injected by serve()

    # Keep-alive matters: the browser opens the WS on the same origin as the
    # static assets, and HTTP/1.0 would close between requests.
    protocol_version = "HTTP/1.1"

    def __init__(self, *args, **kwargs):
        super().__init__(*args, directory=self.static_dir, **kwargs)

    # -- logging -----------------------------------------------------------
    def log_message(self, fmt, *args):
        # SimpleHTTPRequestHandler logs every asset fetch to stderr, which
        # drowns out the application's own output. Only surface errors.
        if str(args[1] if len(args) > 1 else "").startswith(("4", "5")):
            sys.stderr.write("[http] %s - %s\n" % (self.address_string(), fmt % args))

    # -- helpers -----------------------------------------------------------
    def _send_json(self, status, obj):
        body = json.dumps(obj).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        self.wfile.write(body)

    def _read_body(self):
        length = int(self.headers.get("Content-Length") or 0)
        if not length:
            return None
        raw = self.rfile.read(length)
        try:
            return json.loads(raw.decode("utf-8"))
        except (ValueError, UnicodeDecodeError):
            return None

    def _try_app_http(self, method):
        """Give the app first refusal on this request. True if it handled it."""
        try:
            body = self._read_body() if method in ("POST", "PUT", "PATCH", "DELETE") else None
            result = self.app.on_http(method, self.path, body)
        except Exception as exc:  # an app bug must not kill the connection thread
            self._send_json(500, {"error": str(exc)})
            return True
        if result is None:
            return False
        status, obj = result
        self._send_json(status, obj)
        return True

    # -- verbs -------------------------------------------------------------
    def do_GET(self):
        if self.headers.get("Upgrade", "").lower() == "websocket":
            self._do_websocket()
            return
        if self._try_app_http("GET"):
            return
        # Serve index.html for the bare root.
        if self.path == "/":
            self.path = "/index.html"
        super().do_GET()

    def do_POST(self):
        if not self._try_app_http("POST"):
            self._send_json(404, {"error": "no route"})

    def do_DELETE(self):
        if not self._try_app_http("DELETE"):
            self._send_json(404, {"error": "no route"})

    # -- websocket ---------------------------------------------------------
    def _do_websocket(self):
        key = self.headers.get("Sec-WebSocket-Key")
        if not key:
            self.send_error(400, "missing Sec-WebSocket-Key")
            return

        accept = base64.b64encode(
            hashlib.sha1((key + WS_MAGIC).encode("utf-8")).digest()
        ).decode("ascii")

        # Write the 101 by hand: send_response() would add Content-Length and
        # other headers that make some proxies treat this as a normal response.
        handshake = (
            "HTTP/1.1 101 Switching Protocols\r\n"
            "Upgrade: websocket\r\n"
            "Connection: Upgrade\r\n"
            "Sec-WebSocket-Accept: %s\r\n\r\n" % accept
        )
        self.wfile.write(handshake.encode("ascii"))
        self.wfile.flush()

        client = Client(self.connection, self.client_address)
        self.app.hub.add(client)
        try:
            self.app.on_connect(client)
            self._pump(client)
        except (WebSocketError, OSError):
            pass
        except Exception as exc:
            sys.stderr.write("[ws] handler error: %r\n" % (exc,))
        finally:
            client.alive = False
            self.app.hub.remove(client)
            try:
                self.app.on_disconnect(client)
            except Exception as exc:
                sys.stderr.write("[ws] disconnect hook error: %r\n" % (exc,))
            self.close_connection = True

    def _pump(self, client):
        """Read frames until the peer goes away, reassembling fragments."""
        buffer = bytearray()
        buffer_opcode = None

        while client.alive:
            fin, opcode, payload = read_frame(self.rfile)

            if opcode == OP_CLOSE:
                client.close()
                return
            if opcode == OP_PING:
                client.send_raw(payload, OP_PONG)
                continue
            if opcode == OP_PONG:
                continue

            if opcode == OP_CONT:
                buffer += payload
            else:
                buffer = bytearray(payload)
                buffer_opcode = opcode

            if not fin:
                continue  # wait for the rest of the fragmented message

            if buffer_opcode == OP_TEXT:
                try:
                    message = json.loads(bytes(buffer).decode("utf-8"))
                except (ValueError, UnicodeDecodeError):
                    buffer = bytearray()
                    continue
                try:
                    self.app.on_message(client, message)
                except Exception as exc:
                    # One malformed message must not tear down the socket.
                    sys.stderr.write("[ws] on_message error: %r\n" % (exc,))
            buffer = bytearray()


# --------------------------------------------------------------------------- #
# Entry point
# --------------------------------------------------------------------------- #

class _Server(ThreadingHTTPServer):
    daemon_threads = True
    allow_reuse_address = True


def serve(app, static_dir, port=8000, host="127.0.0.1", banner=None):
    """Bind and serve forever. Blocks until Ctrl-C."""
    static_dir = os.path.abspath(static_dir)

    handler = type("BoundHandler", (_Handler,), {"app": app, "static_dir": static_dir})

    httpd = _Server((host, port), handler)
    app.on_start()

    url = "http://%s:%d" % ("localhost" if host in ("127.0.0.1", "0.0.0.0") else host, port)
    print("=" * 62)
    print(banner or "server running")
    print("  %s" % url)
    print("  static files: %s" % static_dir)
    print("  Ctrl-C to stop")
    print("=" * 62)

    try:
        httpd.serve_forever()
    except KeyboardInterrupt:
        print("\nshutting down...")
    finally:
        for client in app.hub.all():
            client.close()
        httpd.shutdown()
        httpd.server_close()
