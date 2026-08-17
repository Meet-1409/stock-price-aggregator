"""
Tests for the aggregation engine.

The central requirement under test: each (symbol, source) cell keeps its own
timestamp, and that timestamp moves *only* when the price actually changes.
Stamping `now` on every poll looks identical on screen and is meaningless, so
these tests are what stop that regression.
"""

import os
import sys
import time
import unittest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from engine import Aggregator, Cell, now_ms
from sources import (OPENS, SYMBOLS, ReferenceMarket, SimulatedSource, Source,
                     TICK_SIZE, snap)


class StubSource(Source):
    """Returns exactly what the test tells it to."""

    def __init__(self, key="stub", label="Stub"):
        super().__init__(key, label)
        self.queue = []
        self.polls = 0

    def poll(self, symbols):
        self.polls += 1
        return self.queue.pop(0) if self.queue else {}


class CellTimestampTests(unittest.TestCase):
    def setUp(self):
        self.cell = Cell("RELIANCE", "nse", OPENS["RELIANCE"])

    def test_first_price_sets_a_timestamp(self):
        self.assertIsNone(self.cell.updated_ms)
        self.assertTrue(self.cell.apply(100.0, 1000))
        self.assertEqual(self.cell.updated_ms, 1000)
        self.assertEqual(self.cell.updates, 1)

    def test_unchanged_price_does_not_move_the_timestamp(self):
        """The core rule."""
        self.cell.apply(100.0, 1000)
        changed = self.cell.apply(100.0, 5000)   # same price, much later
        self.assertFalse(changed, "an unchanged price is not an update")
        self.assertEqual(self.cell.updated_ms, 1000,
                         "timestamp must stay at the last genuine change")
        self.assertEqual(self.cell.updates, 1)

    def test_changed_price_moves_the_timestamp(self):
        self.cell.apply(100.0, 1000)
        self.assertTrue(self.cell.apply(100.05, 5000))
        self.assertEqual(self.cell.updated_ms, 5000)
        self.assertEqual(self.cell.updates, 2)

    def test_repeated_polls_then_a_change(self):
        self.cell.apply(100.0, 1000)
        for stamp in (2000, 3000, 4000, 5000):
            self.assertFalse(self.cell.apply(100.0, stamp))
        self.assertEqual(self.cell.updated_ms, 1000)
        self.assertTrue(self.cell.apply(99.95, 6000))
        self.assertEqual(self.cell.updated_ms, 6000)

    def test_direction_tracks_the_previous_price(self):
        self.cell.apply(100.0, 1000)
        self.cell.apply(101.0, 2000)
        self.assertEqual(self.cell.to_dict()["dir"], "up")
        self.cell.apply(99.0, 3000)
        self.assertEqual(self.cell.to_dict()["dir"], "down")

    def test_change_is_measured_against_the_open(self):
        cell = Cell("X", "nse", 100.0)
        cell.apply(110.0, 1000)
        data = cell.to_dict()
        self.assertEqual(data["change"], 10.0)
        self.assertEqual(data["change_pct"], 10.0)


class AggregatorTests(unittest.TestCase):
    def setUp(self):
        self.agg = Aggregator(seed=42)

    def test_grid_covers_every_symbol_and_source(self):
        self.assertEqual(len(self.agg.cells), len(SYMBOLS) * len(self.agg.sources))
        for symbol in SYMBOLS:
            for source in self.agg.sources:
                self.assertIn((symbol, source.key), self.agg.cells)

    def test_four_sources_are_exposed(self):
        keys = [s.key for s in self.agg.sources]
        self.assertEqual(keys, ["nse", "bse", "yahoo", "broker"])

    def test_poll_emits_only_genuine_changes(self):
        stub = StubSource()
        self.agg.sources.append(stub)
        for symbol in SYMBOLS:
            self.agg.cells[(symbol, "stub")] = Cell(symbol, "stub", OPENS[symbol])

        stub.queue = [
            {"RELIANCE": 100.0, "TCS": 200.0},
            {"RELIANCE": 100.0, "TCS": 200.0},   # identical -> no deltas
            {"RELIANCE": 100.05, "TCS": 200.0},  # only RELIANCE moved
        ]

        first = self.agg._poll_once(stub)
        self.assertEqual(len(first), 2)

        second = self.agg._poll_once(stub)
        self.assertEqual(second, [], "unchanged prices must emit nothing")

        third = self.agg._poll_once(stub)
        self.assertEqual([c["symbol"] for c in third], ["RELIANCE"])

    def test_timestamps_are_independent_per_source(self):
        """Two sources quoting the same symbol keep separate update times."""
        stub_a, stub_b = StubSource("a"), StubSource("b")
        for symbol in SYMBOLS:
            self.agg.cells[(symbol, "a")] = Cell(symbol, "a", OPENS[symbol])
            self.agg.cells[(symbol, "b")] = Cell(symbol, "b", OPENS[symbol])

        stub_a.queue = [{"RELIANCE": 100.0}]
        stub_b.queue = [{"RELIANCE": 100.0}]

        self.agg._poll_once(stub_a)
        time.sleep(0.01)
        self.agg._poll_once(stub_b)

        ts_a = self.agg.cells[("RELIANCE", "a")].updated_ms
        ts_b = self.agg.cells[("RELIANCE", "b")].updated_ms
        self.assertIsNotNone(ts_a)
        self.assertIsNotNone(ts_b)
        self.assertNotEqual(ts_a, ts_b,
                            "each source must carry its own update time")

    def test_snapshot_excludes_cells_that_never_printed(self):
        self.assertEqual(self.agg.snapshot(), [])
        stub = StubSource()
        self.agg.cells[("RELIANCE", "stub")] = Cell("RELIANCE", "stub", 100.0)
        stub.queue = [{"RELIANCE": 100.0}]
        self.agg._poll_once(stub)
        self.assertEqual(len(self.agg.snapshot()), 1)

    def test_adapter_exception_does_not_propagate(self):
        class Broken(Source):
            def poll(self, symbols):
                raise RuntimeError("feed exploded")

        broken = Broken("broken", "Broken")
        self.assertEqual(self.agg._poll_once(broken), [])
        self.assertFalse(broken.healthy)
        self.assertIn("feed exploded", broken.last_error)

    def test_spreads_need_at_least_two_sources(self):
        stub_a, stub_b = StubSource("a"), StubSource("b")
        # spreads() only considers registered sources, so the stubs have to be
        # registered as well as given cells.
        self.agg.sources = [stub_a, stub_b]
        for key in ("a", "b"):
            self.agg.cells[("RELIANCE", key)] = Cell("RELIANCE", key, 100.0)

        stub_a.queue = [{"RELIANCE": 100.0}]
        self.agg._poll_once(stub_a)
        self.assertNotIn("RELIANCE", self.agg.spreads())

        stub_b.queue = [{"RELIANCE": 100.50}]
        self.agg._poll_once(stub_b)
        spread = self.agg.spreads()["RELIANCE"]
        self.assertAlmostEqual(spread["spread"], 0.50, places=2)
        self.assertEqual(spread["high"], 100.50)
        self.assertEqual(spread["low"], 100.0)


class SimulationTests(unittest.TestCase):
    def test_prices_snap_to_the_tick_size(self):
        reference = ReferenceMarket(seed=7)
        source = SimulatedSource("x", "X", reference, seed=7)
        for _ in range(20):
            reference.step()
            for price in source.poll(SYMBOLS).values():
                steps = price / TICK_SIZE
                self.assertAlmostEqual(steps, round(steps), places=6,
                                       msg="%s is off the tick grid" % price)

    def test_snap_rounds_to_nearest_tick(self):
        self.assertEqual(snap(100.02), 100.0)
        self.assertEqual(snap(100.03), 100.05)
        self.assertEqual(snap(100.07), 100.05)

    def test_sources_diverge_but_stay_close(self):
        """A realistic spread: sources must differ, but not drift apart."""
        agg = Aggregator(seed=11)
        for _ in range(40):
            agg.reference.step()
            for source in agg.sources:
                agg._poll_once(source)
            time.sleep(0.001)

        spreads = agg.spreads()
        self.assertTrue(spreads, "expected quotes from several sources")
        for symbol, data in spreads.items():
            self.assertLess(data["spread_bps"], 200.0,
                            "%s diverged by %.1f bps -- sources should track "
                            "one reference price" % (symbol, data["spread_bps"]))

    def test_unreliable_source_sometimes_skips_symbols(self):
        reference = ReferenceMarket(seed=3)
        flaky = SimulatedSource("f", "F", reference, reliability=0.5, seed=3)
        counts = [len(flaky.poll(SYMBOLS)) for _ in range(30)]
        self.assertTrue(any(c < len(SYMBOLS) for c in counts),
                        "a source with reliability<1 should skip some symbols")


if __name__ == "__main__":
    unittest.main(verbosity=2)
