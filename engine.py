"""
engine.py -- aggregates several sources into one grid and emits deltas.

The rule this module exists to enforce
--------------------------------------
Each (symbol, source) cell keeps its **own** last-traded price and its own
update timestamp, and that timestamp advances **only when the price actually
changes**. A poll that returns the same price is not an update: the cell keeps
its previous timestamp, so "NSE last moved 8s ago" stays truthful rather than
resetting every polling cycle.

This is easy to get wrong -- stamping `now` on every poll looks correct on
screen and is completely meaningless. `tests/test_engine.py` pins the behaviour.

Scheduling
----------
Each source runs on its own thread with its own interval and jitter, so the
four columns update independently and drift out of phase, which is what makes
the per-source timestamps worth showing at all. Sources never block each other:
a slow HTTP source cannot stall the simulated ones.
"""

import random
import threading
import time

from sources import NAMES, SYMBOLS, build_sources, ReferenceMarket


def now_ms():
    return int(time.time() * 1000)


class Cell:
    """One (symbol, source) quote."""

    __slots__ = ("symbol", "source", "ltp", "prev_ltp", "updated_ms",
                 "updates", "open_price")

    def __init__(self, symbol, source, open_price):
        self.symbol = symbol
        self.source = source
        self.ltp = None
        self.prev_ltp = None
        self.updated_ms = None      # None until the first real print
        self.updates = 0
        self.open_price = open_price

    def apply(self, price, stamp_ms):
        """Record a poll. Returns True only if this was a genuine change.

        Returning False on an unchanged price is the whole point: the caller
        must not touch the timestamp, and must not emit a delta.
        """
        if self.ltp is not None and abs(price - self.ltp) < 1e-9:
            return False
        self.prev_ltp = self.ltp
        self.ltp = price
        self.updated_ms = stamp_ms
        self.updates += 1
        return True

    def to_dict(self):
        change = None
        change_pct = None
        if self.ltp is not None and self.open_price:
            change = round(self.ltp - self.open_price, 2)
            change_pct = round(change / self.open_price * 100.0, 2)
        direction = None
        if self.ltp is not None and self.prev_ltp is not None:
            if self.ltp > self.prev_ltp:
                direction = "up"
            elif self.ltp < self.prev_ltp:
                direction = "down"
        return {
            "symbol": self.symbol,
            "source": self.source,
            "ltp": self.ltp,
            "updated_ms": self.updated_ms,
            "updates": self.updates,
            "change": change,
            "change_pct": change_pct,
            "dir": direction,
        }


class Aggregator:
    """Owns the grid, runs the pollers, and hands deltas to a listener."""

    def __init__(self, live=False, seed=None, on_updates=None):
        self.reference = ReferenceMarket(seed=seed)
        self.sources = build_sources(self.reference, live=live, seed=seed)
        self.on_updates = on_updates          # callable(list_of_cell_dicts)
        self._lock = threading.RLock()
        self._threads = []
        self._stop = threading.Event()

        self.cells = {}
        for symbol in SYMBOLS:
            for source in self.sources:
                self.cells[(symbol, source.key)] = Cell(
                    symbol, source.key, self.reference.open_price(symbol))

        # Each source polls on its own cadence, so the columns fall out of
        # phase and every cell keeps a genuinely independent timestamp.
        self.intervals = {
            "nse": 0.9,
            "bse": 1.3,
            "broker": 1.6,
            "yahoo": 2.2 if not live else 3.5,
        }

    # -- snapshot ----------------------------------------------------------
    def metadata(self):
        return {
            "symbols": [{"symbol": s, "name": NAMES[s],
                         "open": self.reference.open_price(s)} for s in SYMBOLS],
            "sources": [{"key": s.key, "label": s.label} for s in self.sources],
            "server_time_ms": now_ms(),
        }

    def snapshot(self):
        with self._lock:
            return [cell.to_dict() for cell in self.cells.values()
                    if cell.ltp is not None]

    def source_health(self):
        return [{"key": s.key, "label": s.label, "healthy": s.healthy,
                 "error": s.last_error} for s in self.sources]

    # -- polling -----------------------------------------------------------
    def _poll_once(self, source):
        try:
            quotes = source.poll(SYMBOLS)
        except Exception as exc:            # an adapter bug must not kill the loop
            source.healthy = False
            source.last_error = repr(exc)[:120]
            return []

        stamp = now_ms()
        changed = []
        with self._lock:
            for symbol, price in quotes.items():
                cell = self.cells.get((symbol, source.key))
                if cell is None:
                    continue
                # apply() decides; an unchanged price leaves the timestamp alone.
                if cell.apply(price, stamp):
                    changed.append(cell.to_dict())
        return changed

    def _loop(self, source):
        interval = self.intervals.get(source.key, 1.0)
        rng = random.Random(hash(source.key) & 0xFFFF)
        # Stagger the first poll so the sources do not all fire together.
        self._stop.wait(rng.uniform(0.0, interval))
        while not self._stop.is_set():
            self.reference.step()
            changed = self._poll_once(source)
            if changed and self.on_updates:
                try:
                    self.on_updates(changed)
                except Exception:
                    pass
            # Jitter keeps the columns from re-synchronising over time.
            self._stop.wait(interval * rng.uniform(0.85, 1.15))

    def start(self):
        for source in self.sources:
            thread = threading.Thread(target=self._loop, args=(source,), daemon=True)
            thread.start()
            self._threads.append(thread)

    def stop(self):
        self._stop.set()

    # -- analytics ---------------------------------------------------------
    def spreads(self):
        """Max-min across sources per symbol -- the cross-source disagreement."""
        out = {}
        with self._lock:
            for symbol in SYMBOLS:
                # Look the cell up defensively: a source registered after
                # construction has no cells yet, and a missing quote is a
                # normal state, not an error.
                prices = []
                for source in self.sources:
                    cell = self.cells.get((symbol, source.key))
                    if cell is not None and cell.ltp is not None:
                        prices.append(cell.ltp)
                if len(prices) >= 2:
                    high, low = max(prices), min(prices)
                    out[symbol] = {
                        "spread": round(high - low, 2),
                        "spread_bps": round((high - low) / low * 10000.0, 1) if low else 0.0,
                        "high": high,
                        "low": low,
                    }
        return out
