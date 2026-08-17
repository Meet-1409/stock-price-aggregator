"""
server.py -- streams the aggregated grid to browsers over WebSocket.

On connect a client receives the metadata (symbols, source columns) and a full
snapshot, then only deltas: a list of the cells that actually changed. Sending
the whole 10x4 grid on every tick would work at this size but scales badly and
hides which cell moved, which is the one thing the UI needs to know in order to
flash the right cell.

Run:  python3 server.py [--port 8000] [--live]
"""

import argparse
import os
import threading
import time

import realtime
from engine import Aggregator, now_ms


class StockApp(realtime.App):
    def __init__(self, live=False, seed=None):
        super().__init__()
        self.aggregator = Aggregator(live=live, seed=seed,
                                     on_updates=self._on_updates)
        self._batch_lock = threading.Lock()
        self._pending = []

    # -- fan-out -----------------------------------------------------------
    def _on_updates(self, changed):
        """Queue changed cells; a coalescing thread flushes them."""
        with self._batch_lock:
            self._pending.extend(changed)

    def _flush_loop(self):
        """Coalesce updates into ~10 frames/sec.

        Four sources polling ten symbols can produce bursts of tiny frames.
        Batching bounds the frame rate without adding perceptible latency, and
        crucially does not alter any timestamp: each cell already carries the
        instant its own price changed.
        """
        while True:
            time.sleep(0.1)
            with self._batch_lock:
                if not self._pending:
                    continue
                batch, self._pending = self._pending, []

            # Keep only the newest entry per cell within this batch.
            latest = {}
            for cell in batch:
                latest[(cell["symbol"], cell["source"])] = cell

            self.hub.broadcast({
                "type": "tick",
                "updates": list(latest.values()),
                "spreads": self.aggregator.spreads(),
                "sent_ms": now_ms(),
            })

    def _health_loop(self):
        while True:
            time.sleep(5.0)
            self.hub.broadcast({
                "type": "health",
                "sources": self.aggregator.source_health(),
                "clients": self.hub.count(),
            })

    # -- lifecycle ---------------------------------------------------------
    def on_start(self):
        self.aggregator.start()
        threading.Thread(target=self._flush_loop, daemon=True).start()
        threading.Thread(target=self._health_loop, daemon=True).start()

    def on_connect(self, client):
        client.send({
            "type": "init",
            "meta": self.aggregator.metadata(),
            "snapshot": self.aggregator.snapshot(),
            "spreads": self.aggregator.spreads(),
            "sources": self.aggregator.source_health(),
        })

    def on_message(self, client, frame):
        if frame.get("type") == "ping":
            client.send({"type": "pong", "t": frame.get("t"),
                         "server_ms": now_ms()})

    # -- rest --------------------------------------------------------------
    def on_http(self, method, path, body):
        if path == "/api/snapshot" and method == "GET":
            return 200, {
                "meta": self.aggregator.metadata(),
                "snapshot": self.aggregator.snapshot(),
                "spreads": self.aggregator.spreads(),
                "sources": self.aggregator.source_health(),
            }
        return None


def main():
    parser = argparse.ArgumentParser(
        description="Real-time multi-source stock price aggregator")
    parser.add_argument("--port", type=int, default=8000)
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--live", action="store_true",
                        help="poll Yahoo Finance for real quotes (rate limited; "
                             "falls back to simulation per symbol)")
    parser.add_argument("--seed", type=int, default=None,
                        help="seed the simulator for reproducible runs")
    args = parser.parse_args()

    app = StockApp(live=args.live, seed=args.seed)
    here = os.path.dirname(os.path.abspath(__file__))
    realtime.serve(app, static_dir=os.path.join(here, "static"),
                   port=args.port, host=args.host,
                   banner="Stock Price Aggregator -- %s feed, 10 symbols x 4 sources"
                          % ("live + simulated" if args.live else "simulated"))


if __name__ == "__main__":
    main()
