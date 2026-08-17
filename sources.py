"""
sources.py -- pluggable market data adapters.

Every source implements one method:

    poll(symbols) -> {symbol: price}

which lets the engine treat a simulated feed, a REST endpoint and a broker API
identically. Two adapters ship here:

  SimulatedSource  -- default. Deterministic-seedable, always available, and
                      fast enough to exercise the UI properly.
  YahooFinanceSource -- live quotes from Yahoo's public chart endpoint.

Why simulation is the default rather than a fallback
----------------------------------------------------
The free endpoints that serve Indian equities rate limit aggressively (Yahoo
returns HTTP 429 within a few requests from a single IP) and return nothing at
all outside NSE/BSE trading hours. A dashboard whose entire purpose is to show
*continuous* multi-source divergence cannot depend on that. So the simulator is
the default and live mode is opt-in via `--live`; the adapter interface is what
matters architecturally, and swapping in a paid feed means writing one class.

Modelling divergence honestly
-----------------------------
Each stock has one "true" price that evolves as geometric Brownian motion.
Sources do not each wander off independently -- they sample that shared
reference through their own lag and bias, which is what really happens: NSE and
BSE quote the same instrument with a small spread, aggregators lag the
exchanges, and a broker feed sits somewhere between. Independent random walks
would drift apart without bound and make the comparison meaningless.

Prices snap to a 0.05 tick, like the real exchanges. That matters for a
requirement elsewhere in this project: many polls legitimately return an
unchanged price, which is exactly when a timestamp must NOT move.
"""

import json
import math
import random
import ssl
import threading
import time
import urllib.error
import urllib.request

TICK_SIZE = 0.05

# Symbol -> (display name, opening price, annualised volatility)
UNIVERSE = [
    ("RELIANCE",   "Reliance Industries",     2945.60, 0.22),
    ("TCS",        "Tata Consultancy",        4120.35, 0.19),
    ("INFY",       "Infosys",                 1875.90, 0.24),
    ("HDFCBANK",   "HDFC Bank",               1698.25, 0.18),
    ("ICICIBANK",  "ICICI Bank",              1284.70, 0.20),
    ("SBIN",       "State Bank of India",      842.15, 0.26),
    ("BHARTIARTL", "Bharti Airtel",           1652.80, 0.23),
    ("ITC",        "ITC Limited",              476.35, 0.17),
    ("LT",         "Larsen & Toubro",         3689.45, 0.21),
    ("HINDUNILVR", "Hindustan Unilever",      2412.90, 0.16),
]

SYMBOLS = [row[0] for row in UNIVERSE]
NAMES = {row[0]: row[1] for row in UNIVERSE}
OPENS = {row[0]: row[2] for row in UNIVERSE}
VOLS = {row[0]: row[3] for row in UNIVERSE}


def snap(price):
    """Round to the exchange tick size."""
    return round(round(price / TICK_SIZE) * TICK_SIZE, 2)


# --------------------------------------------------------------------------- #
# Shared reference market
# --------------------------------------------------------------------------- #

class ReferenceMarket:
    """The single 'true' price per symbol, evolving as GBM in real time.

    Sources read from this rather than each running their own walk, so the
    cross-source spread stays realistic instead of diverging without bound.
    """

    def __init__(self, seed=None, drift=0.0):
        self._rng = random.Random(seed)
        self._lock = threading.Lock()
        self._drift = drift
        self._last_step = time.time()
        self.prices = dict(OPENS)
        self.opens = dict(OPENS)

    def step(self):
        """Advance every symbol by the time elapsed since the last call."""
        now = time.time()
        with self._lock:
            dt = max(0.0, now - self._last_step)
            self._last_step = now
            if dt <= 0:
                return
            # dt is in seconds; convert to a fraction of a 6.25h trading day.
            horizon = dt / (6.25 * 3600.0)
            for symbol in SYMBOLS:
                sigma = VOLS[symbol]
                shock = self._rng.gauss(0.0, 1.0)
                growth = ((self._drift - 0.5 * sigma * sigma) * horizon
                          + sigma * math.sqrt(horizon) * shock)
                self.prices[symbol] = max(1.0, self.prices[symbol] * math.exp(growth))

    def price(self, symbol):
        with self._lock:
            return self.prices.get(symbol, 0.0)

    def open_price(self, symbol):
        return self.opens.get(symbol, 0.0)


# --------------------------------------------------------------------------- #
# Adapters
# --------------------------------------------------------------------------- #

class Source:
    """Base adapter. `key` is the column id used end to end."""

    def __init__(self, key, label):
        self.key = key
        self.label = label
        self.healthy = True
        self.last_error = None

    def poll(self, symbols):
        raise NotImplementedError


class SimulatedSource(Source):
    """Samples the shared reference through a per-source lag and bias.

    `bias` is a constant proportional offset (an exchange spread).
    `lag` blends toward the reference instead of jumping to it, which makes a
    slower aggregator visibly trail the exchanges.
    `reliability` occasionally skips a symbol, so sources fall out of step and
    each column keeps its own independent update time.
    """

    def __init__(self, key, label, reference, bias=0.0, lag=0.0,
                 reliability=1.0, seed=None):
        super().__init__(key, label)
        self.reference = reference
        self.bias = bias
        self.lag = lag
        self.reliability = reliability
        self._rng = random.Random(seed)
        self._shown = {}

    def poll(self, symbols):
        out = {}
        for symbol in symbols:
            if self.reliability < 1.0 and self._rng.random() > self.reliability:
                continue  # this source simply has no fresh print this cycle
            target = self.reference.price(symbol) * (1.0 + self.bias)
            previous = self._shown.get(symbol, target)
            blended = previous + (target - previous) * (1.0 - self.lag)
            # A little quote noise on top, so two sources rarely agree exactly.
            noisy = blended * (1.0 + self._rng.gauss(0.0, 0.00012))
            self._shown[symbol] = noisy
            out[symbol] = snap(noisy)
        return out


class YahooFinanceSource(Source):
    """Live quotes from Yahoo's public chart endpoint.

    Opt-in (`--live`). Yahoo rate limits hard from a single IP, so failures are
    absorbed: the source marks itself unhealthy, the UI shows it as stale, and
    the rest of the dashboard carries on.
    """

    ENDPOINT = ("https://query2.finance.yahoo.com/v8/finance/chart/"
                "%s.NS?interval=1m&range=1d")
    USER_AGENT = ("Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) "
                  "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0 Safari/537.36")

    def __init__(self, key, label, timeout=6.0, fallback=None):
        super().__init__(key, label)
        self.timeout = timeout
        self.fallback = fallback      # used per-symbol when live data is missing
        self._ctx = ssl.create_default_context()
        self._cursor = 0

    def _fetch(self, symbol):
        request = urllib.request.Request(
            self.ENDPOINT % symbol, headers={"User-Agent": self.USER_AGENT})
        with urllib.request.urlopen(request, timeout=self.timeout,
                                    context=self._ctx) as response:
            payload = json.loads(response.read().decode("utf-8"))
        meta = payload["chart"]["result"][0]["meta"]
        price = meta.get("regularMarketPrice")
        return float(price) if price is not None else None

    def poll(self, symbols):
        out = {}
        # One symbol per cycle, round-robin: polling ten symbols every tick
        # would trip Yahoo's rate limiter within seconds.
        if symbols:
            symbol = symbols[self._cursor % len(symbols)]
            self._cursor += 1
            try:
                price = self._fetch(symbol)
                if price:
                    out[symbol] = snap(price)
                    self.healthy = True
                    self.last_error = None
            except (urllib.error.URLError, urllib.error.HTTPError, KeyError,
                    IndexError, ValueError, TimeoutError, OSError) as exc:
                self.healthy = False
                self.last_error = str(exc)[:120]

        # Keep the column alive between successful live fetches.
        if self.fallback is not None:
            for symbol, price in self.fallback.poll(symbols).items():
                out.setdefault(symbol, price)
        return out


def build_sources(reference, live=False, seed=None):
    """The four columns the dashboard renders, in display order."""
    rng = random.Random(seed)

    nse = SimulatedSource(
        "nse", "NSE", reference, bias=0.0, lag=0.0,
        reliability=0.90, seed=rng.randrange(1 << 30))

    bse = SimulatedSource(
        # A real exchange spread: BSE quotes a few basis points off NSE.
        "bse", "BSE", reference, bias=0.00035, lag=0.15,
        reliability=0.85, seed=rng.randrange(1 << 30))

    broker = SimulatedSource(
        "broker", "Broker Feed", reference, bias=-0.00018, lag=0.10,
        reliability=0.88, seed=rng.randrange(1 << 30))

    yahoo_sim = SimulatedSource(
        # Aggregators lag the exchanges noticeably.
        "yahoo", "Yahoo Finance", reference, bias=0.00012, lag=0.45,
        reliability=0.80, seed=rng.randrange(1 << 30))

    if live:
        yahoo = YahooFinanceSource("yahoo", "Yahoo Finance (live)",
                                   fallback=yahoo_sim)
    else:
        yahoo = yahoo_sim

    return [nse, bse, yahoo, broker]
