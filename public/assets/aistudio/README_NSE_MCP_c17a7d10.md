# NSE Bhavcopy MCP feed — how to run

Upstream: `https://mcp.nseindia.in/bhavcopy/cm/mcp` (JSON-RPC MCP, server name
`nse-bhavcopy-redis-mcp`, ~5000 NSE equities, 5-year window).

It is **end-of-day bhavcopy data**, not a live tick feed, and its CORS allow-list
only covers `*.nseindia.com`. So the dashboard cannot call it from `localhost`
directly — `nse_mcp_feed.py` bridges it.

## Run

```bash
cd "~/Documents/Projects/market analysis"
python3 nse_mcp_feed.py 8010
```

Then open:

```
http://127.0.0.1:8010/nse_live_quantitative_terminal_real_3s_web_refresh_option_chain_gex_ai.html
```

The relay serves the HTML from the same origin, so `/api/nse` is same-origin —
no CORS, no proxy.

## Endpoints

| Endpoint | Purpose |
|---|---|
| `GET /api/health` | relay status + cache keys |
| `GET /api/nse/snapshot?date=YYYY-MM-DD[&fresh=1]` | normalised index dashboard payload |
| `GET /api/nse/quote?symbol=RELIANCE[&fresh=1]` | one stock's EOD quote + RSI / VWAP / 52W range |
| `GET /api/nse/option-chain?symbol=NIFTY[&expiry=01-Dec-2026][&fresh=1]` | real NSE option chain (OI, IV, LTP, volume) |
| `GET /api/nse/fii-dii[&fresh=1]` | NSE FII/DII cash flows + participant-wise F&O OI |
| `GET /api/nse/stocks?index=NIFTY%20500[&fresh=1]` | EOD constituent rows for the stock screener |
| `GET /api/nse/calendar[&fresh=1]` | NSE holiday master + current / next trading date |
| `GET /api/nse/history?symbol=RELIANCE[&months=6][&fresh=1]` | daily OHLCV for local EMA / RSI calculations |
| `GET /api/nse/fo-bhavcopy?date=YYYY-MM-DD&symbol=NIFTY[&expiry=...][&kind=OPT|FUT]` | NSE FO UDiFF contract rows for a date |
| `GET /api/nse/fo-history?symbol=NIFTY&expiry=...&strike=...&optionType=CE&from=...&to=...` | daily contract history for EOD backtests |
| `GET /api/nse/tool?name=get_market_mood&args={"date":"2026-11-25"}` | raw passthrough to any of the 22 MCP tools |

Cached 5 min in memory (bhavcopy only changes once a day).

## What the feed actually supplies

Live from NSE bhavcopy (as of the requested trading day):

- index OHLC + previous close + % change + P/E, P/B, dividend yield
  (NIFTY 50, Nifty Bank, Nifty Financial Services, Nifty Midcap Select, India VIX)
- 16 sector indices
- India VIX level and 1-day change
- market breadth (advances/declines, index and stock level)
- top gainers / losers (with a corporate-action flag on moves > 20%)
- 13 months of daily OHLCV for index analytics
- single-stock quotes via `get_bulk_quote` (LTP, O/H/L, prev close, volume) and
  up to 12 months of that stock's daily bars via `get_stock_history`

Computed server-side from that real OHLC series (no typed-in constants):

- RSI(14) — Wilder
- HV10 / HV30 / Parkinson20 — realised volatility
- ATR(14), EMA 9/21/50/200
- 52-week high / low
- 10-session swing low/high, snapped to the nearest strike (support / resistance)
- SD bands = close ± 1.5 × ATR(14)
- DTE = days to the next Tuesday (assumed weekly expiry)
- Max Pain from the loaded OI profile (`computeExactMaxPain`)
- Futures fair value from cost of carry, labelled `(FV)`
- 4-row MTF (5D / 10D / 20D / 50D) from daily EMA stack
- market structure and candlestick from the last two real bars
- stock inspector: real traded-value/volume VWAP, RSI(14), 52W high/low and CPR
  pivot, all from the stock's daily bhavcopy bars

## Live option chain

The MCP server has no F&O tools, so the relay also talks to NSE's own option-chain
API server-side (`www.nseindia.in/api/option-chain-v3`, fetched with the browser
page's cookies). This is real exchange data, not the bhavcopy baseline:

- nearest expiry is selected automatically from `option-chain-contract-info`
- OI, IV, LTP, volume and OI change for ~100 strikes around the spot
- OI converted to lakh contracts (the unit the dashboard's GEX engine expects)
- PCR, ATM IV, max pain, OI walls (highest CE/PE OI), OI-buildup quadrant and DTE
  all recomputed from the live chain
- Black-Scholes Greeks use **each strike's real IV**, real spot and real DTE
- chain rows show the model price plus the market LTP (`mkt`)
- cached 30 s; the dashboard auto-polls the latest exchange snapshot every 30 s while
  **Auto 30s: ON** (default). Use **⟳ NSE Chain** to force a fresh snapshot immediately,
  or **Auto 30s** to pause polling. NSE publishes snapshots, not tick-by-tick data, so
  the timestamp can stay unchanged until NSE publishes a newer one.

## FII / DII & participant positioning

The same relay also reads two public NSE report feeds that the bhavcopy MCP does
not expose:

- `/api/fiidiiTradeNse` (`reports/fii-dii`) — FII/FPI and DII **cash** buy, sell
  and net values in ₹ Cr.
- `/api/daily-reports?key=FO` → `FO-PARTICIPANTWISE-OI` CSV from
  `nsearchives.nseindia.in` — actual FII / DII Long and Short contracts for index
  futures and stock futures. The dashboard shows **net Long−Short contracts**,
  not a made-up rupee amount.

The six panel cards, the cash-flow bar chart, audit factor #15 and the AI
rationale all use this feed. If either NSE file is unavailable, that component
stays `n/a` instead of falling back to the old baseline numbers. Cached 5 min;
use **⟳ NSE FII/DII** to force a refresh.

## Log-normal & regime probability model

The panel on the Institutional tab is now rendered whenever that tab is active.
Its inputs are the live NSE chain (spot, ATM IV, DTE, option OI walls) plus NSE
bhavcopy VIX. The log-normal band, regime drift and probability percentages are
**derived** locally; the source line under the chart states the exact inputs and
timestamp. If the chain is unavailable, the note says HV30 is being used instead.

Still **not** available from the NSE feeds — shown as `n/a`, never faked:

- exchange futures quote and real basis (fair value is a labelled model)
- GIFT Nifty
- SENSEX (BSE index)
- tick-by-tick streaming (the chain is NSE's last published snapshot)

The Markets tab carries a **Data Provenance** panel that lists real / derived /
unavailable fields. When the live chain is loaded it lists real NSE OI / IV / LTP
and Black-Scholes Greeks from real per-strike IV; it also lists real NSE FII/DII
cash and participant-OI fields. Before the chain loads, Greeks fall back to HV30
as the vol input and the panel says so. Index VWAP is the OHLC typical price
because bhavcopy has no intraday VWAP.

## Research workbench (second page)

Open `http://127.0.0.1:8010/nse_quant_workbench.html`. The main terminal links
to it both as nav item **7. NSE Research Workbench** (after
`6. 24-Factor & Journal`) and as **Research Desk** in the header. It contains:

- **Open Interest** — grouped CE/PE OI bars (or OI change) from the same live
  option chain, plus a top-10 OI table and 30s auto-refresh.
- **Trading Calendar** — month grid derived from NSE holiday master (CM / F&O)
  plus weekends, with current and next trading dates.
- **Stock Screener** — NIFTY 50 / 500 / Midcap 100 / Bank constituents with
  price, change, turnover and 52W-distance filters. Signal labels are rule-based
  and derived locally from those real EOD fields.
- **Technical Analysis** — real bhavcopy daily OHLCV for the selected stock,
  with local EMA(9/21/50), RSI(14) and labelled signal rules.
- **Multi Straddle / Strangle** — long/short straddle and strangle presets plus
  a custom leg builder. Payoff at expiry is computed from real NSE LTP premiums;
  it is explicitly labelled model-derived and the lot size is editable because
  the chain payload does not publish it.

Sensibull is not used: it requires an authenticated session and exposes no
public unauthenticated API. Nothing is scraped or simulated from it. Missing
fields remain `n/a`.

## UI controls

- **API Keys → 1b. NSE Bhavcopy MCP Feed**: relay path, bhavcopy date,
  *Test MCP Feed*, *Disable/Enable MCP Feed*.
- **Update all data**: refreshes TradingView hosted charts and requests the latest
  available NSE bhavcopy, option-chain and FII/DII snapshots from the local relay.
  INDstocks can also provide a quote when its token is configured.
- **Stock inspector** (symbol box / quick-stock buttons): uses the NSE relay when
  available and offers a TradingView chart for the selected symbol.
- **Auto 30s** / **⟳ NSE Chain** (option-chain panel): auto-polls the latest NSE
  snapshot every 30 s by default; the button forces a fresh snapshot immediately.
  On page load, index switch and auto-poll ticks it also refreshes automatically.
- **⟳ NSE FII/DII** (Institutional tab): force-refresh cash flows and participant OI.
  It also loads automatically on page load.
- **Import NSE**: override OI / PCR / IV from your own NSE export.

## Note

Every tool response carries the NSE/SEBI disclaimer: informational and
educational purposes only, not investment advice.
