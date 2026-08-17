# Real-Time Multi-Source Stock Price Aggregator

A live dashboard comparing the Last Traded Price of 10 NSE stocks across 4
independent data sources at once, each column carrying its own update
timestamp.

**Zero dependencies.** Pure Python 3 standard library and vanilla JavaScript.

```bash
python3 server.py
# open http://localhost:8000
```

Flags: `--port`, `--seed N` (reproducible run), `--live` (poll Yahoo Finance for
real quotes).

Run the tests, then audit the running server:

```bash
python3 -m unittest discover -s tests -v
python3 verify_timestamps.py --port 8000 --seconds 20
```

---

## Approach in brief

**1. The hard requirement is the timestamp rule, so it is enforced in one place
and independently audited.**

> "Timestamps must update exactly at the moment the price changes."

This is easy to state and easy to fake — stamping `now` on every poll looks
identical on screen and means nothing. So every `(symbol, source)` cell owns its
price and its timestamp, and `Cell.apply()` is the single place that decides:

```python
if self.ltp is not None and abs(price - self.ltp) < 1e-9:
    return False          # not an update: timestamp untouched, no delta emitted
```

An unchanged quote is not an update. The cell keeps its previous timestamp, so
"NSE last moved 8s ago" stays truthful instead of resetting on every polling
cycle.

Two layers of proof, because a unit test alone does not prove the live system
behaves:

- `tests/test_engine.py` pins the cell logic directly, including repeated polls
  at an identical price followed by a real change.
- `verify_timestamps.py` connects to the **running** server as a WebSocket
  client and audits the actual delta stream: no update may repeat a price, every
  price change must advance that cell's own timestamp, no timestamp may move
  without a change or go backwards, and no symbol may have all four sources
  sharing one timestamp.

A verified run: 509 cell updates over 20 seconds, zero violations.

Note that sampling the REST snapshot twice *cannot* prove this — a price can
move away and back between two samples, so an unchanged reading is not evidence
of a missed change. Auditing the delta stream is what actually settles it.

**2. Sources are adapters, so the feed is a swap not a rewrite.**
Every source implements one method, `poll(symbols) -> {symbol: price}`. The
engine treats a simulator, a REST endpoint and a broker API identically.

**3. Simulation is the default, and that is a deliberate choice.**
The free endpoints serving Indian equities rate limit hard — Yahoo returns HTTP
429 within a few requests from one IP — and return nothing outside NSE/BSE
trading hours. A dashboard whose entire point is showing *continuous*
multi-source divergence cannot depend on that.

`--live` is real and works: it polls Yahoo's chart endpoint one symbol per cycle
(round-robin, to stay under the limiter). When it is throttled the source marks
itself unhealthy, the status bar shows it red with the reason, the simulated
fallback keeps the column populated, and the rest of the dashboard is unaffected.
That degradation path is tested, not hypothetical.

**4. Divergence is modelled from one shared reference, not four random walks.**
Each stock has a single "true" price evolving as geometric Brownian motion.
Sources sample it through their own bias and lag — NSE and BSE quote the same
instrument a few basis points apart, an aggregator trails the exchanges, a
broker feed sits in between. Four independent random walks would drift apart
without bound and make the comparison meaningless; here observed spreads stay in
a realistic 3–50 bps band, which a test asserts.

Prices snap to the exchange's ₹0.05 tick. That matters: it means many polls
legitimately return an unchanged price, which is exactly the case the timestamp
rule has to handle.

**5. Sources poll on independent schedules.**
Each source runs its own thread with its own interval (0.9s / 1.3s / 1.6s /
2.2s) plus jitter and a staggered start, so the columns drift out of phase and
stay out. If they polled in lockstep the per-source timestamps would be
identical and the whole comparison would be theatre. Each source also skips
symbols occasionally, as a real feed does. A slow HTTP source cannot stall the
others.

**6. Deltas, not snapshots.**
Clients get metadata plus one full snapshot on connect, then only the cells that
actually changed. Updates are coalesced into ~10 frames/sec — enough to bound
the frame rate under bursts without perceptible latency. Batching never alters a
timestamp: each cell already carries the instant its own price moved.

**7. The client keeps no price model.**
Values and update times come from the server, which is the only thing that
decides what a change is. The one locally computed field is the "age" label,
which ticks once a second off the server timestamp — so a cell that has not
moved visibly *ages* instead of silently looking fresh. A clock offset measured
at connect keeps that honest even if the browser clock is skewed.

---

## What's on screen

- 10 stocks × 4 sources, all visible at once, in a scrollable grid with a frozen
  stock column and sticky headers
- Per cell: LTP, change % against the open, and the time it last **changed**
  (absolute plus a live "Ns ago"); cells idle beyond 15s dim
- Green/red flash on every price move, restartable so rapid successive changes
  each register
- Spread column: max−min across the four sources, in rupees and basis points —
  the cross-source disagreement, which is the actual point of the comparison
- Source health bar, live update counter and updates/sec, client count
- Auto-reconnect with exponential backoff

## Layout

| File | Role |
| --- | --- |
| `sources.py` | adapter interface, shared reference market, simulated + Yahoo sources |
| `engine.py` | the grid, per-source polling threads, the change/timestamp rule |
| `realtime.py` | stdlib WebSocket + static/JSON HTTP server |
| `server.py` | delta fan-out, coalescing, health broadcasts |
| `verify_timestamps.py` | live audit of the running server against the rule |
| `static/` | dashboard |
| `tests/` | 17 unit tests |

## Stocks tracked

RELIANCE · TCS · INFY · HDFCBANK · ICICIBANK · SBIN · BHARTIARTL · ITC · LT ·
HINDUNILVR

## Known limitations

- Default mode is simulated. It is realistic in structure — shared reference,
  per-source spread and lag, tick rounding, dropped quotes — but the numbers are
  synthetic. `--live` gives real Yahoo prices within its rate limit.
- NSE, BSE and the broker column have no free public real-time API; wiring them
  up means implementing three more `Source` subclasses against paid feeds, which
  is the reason the adapter boundary exists.
- State is in memory; restarting resets the opening prices and history.
- No historical charting, order book depth, or persistence.
