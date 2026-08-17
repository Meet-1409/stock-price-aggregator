"""
verify_timestamps.py -- audits the live stream against the timestamp rule.

The requirement is easy to state and easy to fake: each source column must keep
its own update time, and that time must move *exactly* when the price changes.
A server that stamps `now` on every poll looks identical in a screenshot.

Sampling the REST snapshot twice cannot prove this -- a price can move away and
back between two samples, so an unchanged endpoint reading is not evidence of a
missed change. This script instead consumes the delta stream itself and checks
the properties that must hold on every frame:

  1. no update repeats the price the cell already had  (an unchanged quote is
     not an update, so it must never be emitted at all)
  2. every emitted update carries a strictly newer timestamp than that cell's
     previous update
  3. timestamps never go backwards
  4. different sources hold independent timestamps for the same symbol

Usage:  python3 verify_timestamps.py [--port 8000] [--seconds 20]
"""

import argparse
import base64
import json
import os
import socket
import struct
import sys
import time


def ws_connect(host, port, path="/ws", timeout=10):
    """Minimal RFC 6455 client handshake."""
    sock = socket.create_connection((host, port), timeout=timeout)
    key = base64.b64encode(os.urandom(16)).decode()
    sock.sendall((
        "GET %s HTTP/1.1\r\nHost: %s:%d\r\nUpgrade: websocket\r\n"
        "Connection: Upgrade\r\nSec-WebSocket-Key: %s\r\n"
        "Sec-WebSocket-Version: 13\r\n\r\n" % (path, host, port, key)
    ).encode())

    buffer = b""
    while b"\r\n\r\n" not in buffer:
        chunk = sock.recv(4096)
        if not chunk:
            raise RuntimeError("server closed during handshake")
        buffer += chunk
    head, rest = buffer.split(b"\r\n\r\n", 1)
    if b"101" not in head.split(b"\r\n")[0]:
        raise RuntimeError("upgrade refused: %s" % head.decode(errors="replace"))
    return sock, rest


def ws_frames(sock, pending=b""):
    """Yield decoded text frames (server frames are unmasked)."""
    buffer = bytearray(pending)

    def need(n):
        while len(buffer) < n:
            chunk = sock.recv(65536)
            if not chunk:
                raise StopIteration
            buffer.extend(chunk)

    while True:
        try:
            need(2)
            length = buffer[1] & 0x7F
            offset = 2
            if length == 126:
                need(4)
                length = struct.unpack("!H", bytes(buffer[2:4]))[0]
                offset = 4
            elif length == 127:
                need(10)
                length = struct.unpack("!Q", bytes(buffer[2:10]))[0]
                offset = 10
            need(offset + length)
            payload = bytes(buffer[offset:offset + length])
            del buffer[:offset + length]
            yield json.loads(payload.decode("utf-8"))
        except (StopIteration, ConnectionError, OSError):
            return
        except ValueError:
            continue


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=8000)
    parser.add_argument("--seconds", type=float, default=20.0)
    args = parser.parse_args()

    sock, rest = ws_connect(args.host, args.port)
    sock.settimeout(args.seconds + 5)

    known = {}          # (symbol, source) -> {"ltp":…, "ts":…}
    violations = []
    updates = 0
    frames = 0
    deadline = time.time() + args.seconds

    print("listening for %.0fs on ws://%s:%d/ws …\n" % (args.seconds, args.host, args.port))

    for message in ws_frames(sock, rest):
        kind = message.get("type")

        if kind == "init":
            for cell in message.get("snapshot", []):
                known[(cell["symbol"], cell["source"])] = {
                    "ltp": cell["ltp"], "ts": cell["updated_ms"]}
            print("snapshot: %d cells across %d sources"
                  % (len(known), len(message["meta"]["sources"])))

        elif kind == "tick":
            frames += 1
            for cell in message.get("updates", []):
                updates += 1
                key = (cell["symbol"], cell["source"])
                price, stamp = cell["ltp"], cell["updated_ms"]
                previous = known.get(key)

                if previous is not None:
                    if price == previous["ltp"]:
                        violations.append(
                            "%s/%s emitted an update at an unchanged price %.2f"
                            % (key[0], key[1], price))
                    if stamp == previous["ts"] and price != previous["ltp"]:
                        violations.append(
                            "%s/%s price moved %.2f -> %.2f but the timestamp "
                            "did not" % (key[0], key[1], previous["ltp"], price))
                    if stamp < previous["ts"]:
                        violations.append(
                            "%s/%s timestamp went backwards" % key)

                known[key] = {"ltp": price, "ts": stamp}

        if time.time() >= deadline:
            break

    sock.close()

    # Independence: the same symbol quoted by different sources must not share
    # one timestamp, or the columns are not really independent.
    by_symbol = {}
    for (symbol, source), data in known.items():
        by_symbol.setdefault(symbol, set()).add(data["ts"])
    shared = [s for s, stamps in by_symbol.items() if len(stamps) == 1]

    print("frames: %d   cell updates: %d   cells tracked: %d"
          % (frames, updates, len(known)))
    print("symbols whose sources all share one timestamp: %d (want 0)"
          % len(shared))
    print()

    if violations:
        print("FAIL -- %d violation(s):" % len(violations))
        for line in violations[:20]:
            print("  -", line)
        return 1

    if updates == 0:
        print("INCONCLUSIVE -- no updates observed; is the server running?")
        return 2

    print("PASS")
    print("  - every emitted update carried a genuinely different price")
    print("  - every price change advanced that cell's own timestamp")
    print("  - no timestamp moved without a price change")
    print("  - no timestamp went backwards")
    return 0


if __name__ == "__main__":
    sys.exit(main())
