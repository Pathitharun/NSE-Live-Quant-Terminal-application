#!/usr/bin/env python3
"""
NSE Bhavcopy MCP  ->  local JSON relay + static file server.

Upstream : https://mcp.nseindia.in/bhavcopy/cm/mcp   (JSON-RPC / MCP over HTTP)
Purpose  : the NSE MCP endpoint only allows CORS from nseindia.com origins, so a
           browser page served from localhost cannot call it directly. This
           relay speaks MCP server-side and re-exposes a flat JSON API, plus it
           serves the dashboard from the same origin (no CORS at all).

Endpoints
  GET /api/health
  GET /api/nse/snapshot?date=YYYY-MM-DD[&fresh=1]
  GET /api/nse/quote?symbol=RELIANCE[&fresh=1]   (stock inspector: EOD quote)
  GET /api/nse/option-chain?symbol=NIFTY[&expiry=01-Dec-2026][&fresh=1]
  GET /api/nse/fii-dii[&fresh=1]          (NSE cash flows + participant-wise F&O OI)
  GET /api/nse/stocks?index=NIFTY%20500[&fresh=1]   (EOD constituent screener rows)
  GET /api/nse/calendar[&fresh=1]          (NSE holiday master + next trading date)
  GET /api/nse/history?symbol=RELIANCE[&months=6][&fresh=1]  (daily OHLCV for TA)
  GET /api/nse/fo-bhavcopy?date=YYYY-MM-DD&symbol=NIFTY[&expiry=...][&kind=OPT|FUT]
  GET /api/nse/fo-history?symbol=NIFTY&expiry=...&strike=...&optionType=CE&from=...&to=...
  GET /api/nse/tool?name=get_market_mood&args={"date":"2026-11-25"}

Run:  python3 nse_mcp_feed.py [port]
"""

import csv
import http.cookiejar
import io
import json
import math
import os
import re
import sys
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
from datetime import date as _date
import datetime
from http.server import SimpleHTTPRequestHandler, ThreadingHTTPServer

UPSTREAM = "https://mcp.nseindia.in/bhavcopy/cm/mcp"
ROOT = os.path.dirname(os.path.abspath(__file__))
CACHE_TTL = 300  # bhavcopy is end-of-day data; 5 min is plenty

INDEX_MAP = {
    "NIFTY": "Nifty 50",
    "BANKNIFTY": "Nifty Bank",
    "FINNIFTY": "Nifty Financial Services",
    "MIDCPNIFTY": "Nifty Midcap Select",
    "INDIAVIX": "India VIX",
}

SECTOR_MAP = {
    "NIFTY IT": "Nifty IT",
    "NIFTY PHARMA": "Nifty Pharma",
    "NIFTY AUTO": "Nifty Auto",
    "NIFTY FMCG": "Nifty FMCG",
    "NIFTY METAL": "Nifty Metal",
    "NIFTY ENERGY": "Nifty Energy",
    "NIFTY REALTY": "Nifty Realty",
    "NIFTY BANK": "Nifty Bank",
    "NIFTY PSU BANK": "Nifty PSU Bank",
    "NIFTY PRIVATE BANK": "Nifty Private Bank",
    "NIFTY FIN SERVICES": "Nifty Financial Services",
    "NIFTY MEDIA": "Nifty Media",
    "NIFTY HEALTHCARE": "Nifty Healthcare Index",
    "NIFTY OIL & GAS": "Nifty Oil & Gas",
    "NIFTY CONSUMER DURABLES": "Nifty Consumer Durables",
    "NIFTY DEFENCE": "Nifty India Defence",
}


class McpClient:
    """Minimal streamable-HTTP MCP client (initialize / tools.call)."""

    def __init__(self, url=UPSTREAM):
        self.url = url
        self.sid = None
        self.lock = threading.Lock()

    def _post(self, payload, timeout=60):
        body = json.dumps(payload).encode()
        req = urllib.request.Request(self.url, data=body, method="POST")
        req.add_header("Content-Type", "application/json")
        req.add_header("Accept", "application/json, text/event-stream")
        req.add_header("User-Agent", "nse-mcp-relay/1.0")
        if self.sid:
            req.add_header("Mcp-Session-Id", self.sid)
        with urllib.request.urlopen(req, timeout=timeout) as r:
            return r.status, dict(r.headers), r.read().decode("utf-8", "replace")

    def _parse(self, text):
        m = re.search(r"data:(\{.*\})", text, re.S)
        return json.loads(m.group(1) if m else text)

    def connect(self):
        with self.lock:
            if self.sid:
                return
            st, headers, _ = self._post({
                "jsonrpc": "2.0", "id": 1, "method": "initialize",
                "params": {
                    "protocolVersion": "2024-11-05",
                    "capabilities": {},
                    "clientInfo": {"name": "nse-mcp-relay", "version": "1.0"},
                },
            })
            for k, v in headers.items():
                if k.lower() == "mcp-session-id":
                    self.sid = v
            self._post({"jsonrpc": "2.0", "method": "notifications/initialized"})

    def call(self, name, args, _retry=True):
        self.connect()
        payload = {"jsonrpc": "2.0", "id": 2, "method": "tools/call",
                   "params": {"name": name, "arguments": args}}
        try:
            with self.lock:
                st, _, text = self._post(payload)
            data = self._parse(text)
        except urllib.error.HTTPError as e:
            if e.code in (400, 404) and _retry:
                self.sid = None          # session expired -> re-handshake once
                return self.call(name, args, _retry=False)
            raise
        if "error" in data:
            raise RuntimeError(f"MCP error: {data['error']}")
        content = data.get("result", {}).get("content") or []
        if not content:
            return None
        text = content[0].get("text", "")
        try:
            return json.loads(text)
        except json.JSONDecodeError:
            return text


mcp = McpClient()
CACHE = {}


def _num(v, default=0.0):
    try:
        return float(v)
    except (TypeError, ValueError):
        return default


def _money(v, default=None):
    """NSE report values arrive as strings like '16,507.72'."""
    try:
        return round(float(str(v).replace(",", "").strip()), 2)
    except (TypeError, ValueError):
        return default


# ---------------------------------------------------------------- analytics ---
# Everything below is computed from real bhavcopy OHLC series, so the dashboard
# never has to fall back to a typed-in constant.

def _rsi(closes, period=14):
    if len(closes) < period + 2:
        return None
    gains = losses = 0.0
    for i in range(1, period + 1):
        d = closes[i] - closes[i - 1]
        gains += max(d, 0.0)
        losses += max(-d, 0.0)
    ag, al = gains / period, losses / period
    for i in range(period + 1, len(closes)):
        d = closes[i] - closes[i - 1]
        ag = (ag * (period - 1) + max(d, 0.0)) / period
        al = (al * (period - 1) + max(-d, 0.0)) / period
    if al == 0:
        return 100.0
    return round(100 - 100 / (1 + ag / al), 2)


def _ema(closes, period):
    if len(closes) < period:
        return None
    k = 2 / (period + 1)
    e = closes[0]
    for c in closes[1:]:
        e = c * k + e * (1 - k)
    return round(e, 2)


def _hv(closes, n):
    """Annualised close-to-close historical volatility, %."""
    if len(closes) < n + 2:
        return None
    seg = closes[-(n + 1):]
    rets = [math.log(seg[i] / seg[i - 1]) for i in range(1, len(seg)) if seg[i - 1] > 0]
    if len(rets) < 2:
        return None
    m = sum(rets) / len(rets)
    var = sum((r - m) ** 2 for r in rets) / (len(rets) - 1)
    return round(math.sqrt(var * 252) * 100, 2)


def _parkinson(rows, n=20):
    """Annualised Parkinson range volatility, %."""
    seg = rows[-n:]
    vals = [math.log(r["high"] / r["low"]) ** 2 for r in seg if r["low"] > 0 and r["high"] > 0]
    if len(vals) < 5:
        return None
    return round(math.sqrt(sum(vals) / len(vals) / (4 * math.log(2)) * 252) * 100, 2)


def _atr(rows, n=14):
    if len(rows) < n + 1:
        return None
    trs = []
    for i in range(1, len(rows)):
        h, l, pc = rows[i]["high"], rows[i]["low"], rows[i - 1]["close"]
        trs.append(max(h - l, abs(h - pc), abs(l - pc)))
    if len(trs) < n:
        return None
    atr = sum(trs[:n]) / n
    for tr in trs[n:]:
        atr = (atr * (n - 1) + tr) / n
    return round(atr, 2)


def next_expiry(date_str):
    """NSE moved index weekly expiry to Tuesday (Sep 2025). Returns next Tuesday."""
    d = datetime.date.fromisoformat(date_str)
    days = (1 - d.weekday()) % 7          # Tuesday == 1
    if days == 0:
        days = 7
    nxt = d + datetime.timedelta(days=days)
    return {"date": nxt.isoformat(), "dte": float(days),
            "assumption": "NSE index weekly expiry assumed = Tuesday"}


def analytics_for(rows):
    rows = [r for r in rows if r["close"] > 0]
    if len(rows) < 30:
        return {}
    closes = [r["close"] for r in rows]
    highs = [r["high"] for r in rows]
    lows = [r["low"] for r in rows]
    last = closes[-1]
    atr = _atr(rows, 14)
    hv30 = _hv(closes, 30)
    return {
        "rsi14": _rsi(closes, 14),
        "hv30": hv30,
        "hv10": _hv(closes, 10),
        "parkinson20": _parkinson(rows, 20),
        "atr14": atr,
        "ema9": _ema(closes, 9),
        "ema21": _ema(closes, 21),
        "ema50": _ema(closes, 50),
        "ema200": _ema(closes, 200),
        "swingHigh20": round(max(highs[-20:]), 2),
        "swingLow20": round(min(lows[-20:]), 2),
        "high52w": round(max(highs[-250:]), 2),
        "low52w": round(min(lows[-250:]), 2),
        "sdLow": round(last - (atr or 0) * 1.5, 2),
        "sdHigh": round(last + (atr or 0) * 1.5, 2),
        "closeSeries": closes[-260:],
        "dates": [r["date"] for r in rows][-260:],
        "bars": len(rows),
    }


def build_snapshot(date):
    snap = mcp.call("get_index_snapshot", {"date": date, "filter": ""}) or {}
    rows = {i.get("indexName"): i for i in snap.get("indices", [])}

    def idx(name):
        r = rows.get(name)
        if not r:
            return None
        close = _num(r.get("close"))
        pts = _num(r.get("pointsChange"))
        return {
            "name": r.get("indexName"),
            "open": _num(r.get("open")),
            "high": _num(r.get("high")),
            "low": _num(r.get("low")),
            "close": close,
            "prevClose": round(close - pts, 2) if pts else _num(r.get("prevClose")),
            "chgPct": _num(r.get("pctChange")),
            "volume": int(_num(r.get("volume"))),
            "turnoverCr": _num(r.get("turnoverCr")),
            "pe": _num(r.get("pe")),
            "pb": _num(r.get("pb")),
            "divYield": _num(r.get("divYield")),
            "date": r.get("date"),
        }

    indices = {k: idx(v) for k, v in INDEX_MAP.items()}
    sectors = {k: idx(v) for k, v in SECTOR_MAP.items()}

    mood = {}
    try:
        mood = mcp.call("get_market_mood", {"date": date}) or {}
    except Exception as e:
        mood = {"_error": str(e)}

    def movers(direction, n=8):
        try:
            d = mcp.call("get_top_movers", {"date": date, "n": n, "direction": direction}) or {}
        except Exception as e:
            return [], [f"top_movers({direction}): {e}"]
        out, warn = [], []
        for s in d.get("stocks", []):
            sym = (s.get("symbol") or "").upper()
            if not sym or re.search(r"\d", sym):   # drop NCDs / bonds / odd series
                continue
            pct = _num(s.get("pct_change"))
            out.append({
                "sym": sym,
                "name": sym,
                "price": _num(s.get("close")),
                "chg": round(pct, 2),
                "caSuspect": abs(pct) > 20,
            })
            if abs(pct) > 20:
                warn.append(f"{sym} {pct:+.1f}% — verify corporate action (split/bonus) before trusting")
        return out[:6], warn

    gainers, w1 = movers("gain")
    losers, w2 = movers("loss")

    series = {}
    for key, nse_name in (("NIFTY", "Nifty 50"), ("BANKNIFTY", "Nifty Bank"), ("FINNIFTY", "Nifty Financial Services")):
        try:
            h = mcp.call("get_index_history", {"indexName": nse_name, "months": 13, "endDate": date}) or {}
            series[key] = [{"date": r.get("date"), "close": _num(r.get("close")),
                            "open": _num(r.get("open")), "high": _num(r.get("high")), "low": _num(r.get("low")),
                            "volume": _num(r.get("volume"))}
                           for r in h.get("data", [])]
        except Exception as e:
            series[key] = []
            w1.append(f"history {nse_name}: {e}")

    vix = mood.get("india_vix") or {}
    vix_row = indices.get("INDIAVIX") or {}

    return {
        "source": "NSE Bhavcopy MCP (mcp.nseindia.in) — end-of-day",
        "upstream": UPSTREAM,
        "date": snap.get("date") or date,
        "requestedDate": date,
        "fetchedAt": time.strftime("%Y-%m-%dT%H:%M:%S%z"),
        "indices": indices,
        "sectors": sectors,
        "vix": {
            "level": _num(vix.get("level"), _num(vix_row.get("close"))),
            "changePct": _num(vix.get("change_1d_pct"), _num(vix_row.get("chgPct"))),
            "weekChangePct": _num((vix.get("vs_1w_ago") or {}).get("change_pct")),
        },
        "breadth": {
            "stockUp": _num((mood.get("stock_breadth") or {}).get("up")),
            "stockDown": _num((mood.get("stock_breadth") or {}).get("down")),
            "stockUpPct": _num((mood.get("stock_breadth") or {}).get("up_pct")),
            "indexUpPct": _num((mood.get("index_breadth") or {}).get("up_pct")),
        },
        "gainers": gainers,
        "losers": losers,
        "series": series,
        "analytics": {k: analytics_for(v) for k, v in series.items()},
        "expiry": next_expiry(snap.get("date") or date),
        "provenance": {
            "real": [
                "index OHLC, prev close, % change, P/E, P/B, dividend yield",
                "India VIX level and change",
                "sector index closes and % change",
                "market breadth (advances / declines)",
                "top gainers / losers",
                "13-month daily OHLCV per index",
            ],
            "derived": [
                "RSI(14), ATR(14), EMA 9/21/50/200 — Wilder/EMA over real bhavcopy closes",
                "HV10 / HV30 / Parkinson20 — realised volatility from real ranges",
                "support / resistance — 20-session swing low / high",
                "SD bands — close ± 1.5 × ATR(14)",
                "52-week high / low — 250-session range",
                "DTE — days to next Tuesday (assumed weekly expiry)",
            ],
            "unavailable": [
                "option-chain OI, PCR, option IV, Greeks, Max Pain, GEX (no F&O endpoint on this server)",
                "exchange futures price and real basis, GIFT Nifty",
                "FII / DII cash flows (not in bhavcopy; see /api/nse/fii-dii)",
                "SENSEX (BSE)",
                "intraday ticks",
            ],
        },
        "notAvailable": [
            "Option chain OI / PCR / IV / Greeks / Max Pain / GEX (bhavcopy feed has no F&O data)",
            "Futures price & basis, GIFT Nifty",
            "FII / DII cash flows from bhavcopy (available via /api/nse/fii-dii)",
            "SENSEX (BSE index, not in NSE bhavcopy)",
            "Intraday ticks (this feed is end-of-day only)",
        ],
        "warnings": (w1 + w2)[:12],
    }


def get_snapshot(date, fresh=False):
    key = f"snapshot:{date}"
    now = time.time()
    if not fresh and key in CACHE and now - CACHE[key][0] < CACHE_TTL:
        return CACHE[key][1]
    snap = build_snapshot(date)
    CACHE[key] = (now, snap)
    return snap


# ------------------------------------------------------------- stock quote ---
def build_stock_quote(symbol):
    """Normalised EOD quote + real-derived indicators for one NSE stock.

    The NSE bhavcopy MCP has get_bulk_quote and get_stock_history, so the
    dashboard serves these fields from real NSE end-of-day data.
    """
    sym = re.sub(r"\.NS$", "", symbol.strip(), flags=re.I).upper()
    if not re.fullmatch(r"[A-Z0-9&._-]{1,30}", sym):
        raise ValueError("invalid NSE symbol")

    q = mcp.call("get_bulk_quote", {"symbols": [sym]}) or {}
    quotes = q.get("quotes") or []
    if not quotes:
        raise LookupError(f"no NSE bhavcopy quote for {sym}")
    row = quotes[0]

    # Up to 12 months of daily bars (4 × 3-month chunks) for RSI / 52w / VWAP.
    rows, end = [], "today"
    for _ in range(4):
        h = mcp.call("get_stock_history", {"symbol": sym, "months": 3,
                                           "endDate": end}) or {}
        rows = list(h.get("data") or []) + rows
        nxt = h.get("next_end_date")
        if not nxt:
            break
        end = nxt
    rows.sort(key=lambda r: r.get("date") or "")

    closes = [_num(r.get("close")) for r in rows if _num(r.get("close")) > 0]
    last = rows[-1] if rows else {}
    high52 = max([_num(r.get("high")) for r in rows[-250:]], default=None)
    low52 = min([_num(r.get("low")) for r in rows[-250:] if _num(r.get("low")) > 0], default=None)
    vol = _num(row.get("volume")) or _num(last.get("volume"))
    traded_value = _num(last.get("totalTradedValue"))
    ltp = _num(row.get("close")) or _num(row.get("ltp"))

    return {
        "ok": True,
        "symbol": sym,
        "source": "NSE bhavcopy MCP (end-of-day)",
        "asOf": row.get("date") or last.get("date"),
        "quote": {
            "ltp": round(ltp, 2),
            "open": round(_num(row.get("open")), 2),
            "high": round(_num(row.get("high")), 2),
            "low": round(_num(row.get("low")), 2),
            "prevClose": round(_num(row.get("prev_close")), 2),
            "pctChange": round(_num(row.get("pct_change")), 2),
            "volume": int(vol),
            "turnoverCr": round(traded_value / 1e7, 2) if traded_value else None,
            "date": row.get("date") or last.get("date"),
        },
        "rsi14": _rsi(closes, 14),
        "high52w": round(high52, 2) if high52 else None,
        "low52w": round(low52, 2) if low52 else None,
        "vwap": round(traded_value / vol, 2) if vol > 0 and traded_value > 0 else None,
        "historyDays": len(rows),
        "status": "bhavcopy EOD — no intraday ticks from this feed",
    }


def get_stock_quote(symbol, fresh=False):
    key = "quote:" + re.sub(r"\.NS$", "", symbol.strip(), flags=re.I).upper()
    now = time.time()
    if not fresh and key in CACHE and now - CACHE[key][0] < CACHE_TTL:
        return CACHE[key][1]
    out = build_stock_quote(symbol)
    CACHE[key] = (now, out)
    return out


# ------------------------------------------------------- live option chain ---
# The bhavcopy MCP has no F&O tools. NSE's own option-chain API is reachable
# server-side (its browser page sets the cookies the API expects), so the relay
# fetches it here — the browser still talks only to this same-origin endpoint.
NSE_WEB = "https://www.nseindia.in"
NSE_UA = ("Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) "
          "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36")
INDEX_SYMBOLS = {"NIFTY", "BANKNIFTY", "FINNIFTY", "MIDCPNIFTY"}
_NSE_OPENER = None
_NSE_SESSION_AT = 0.0
_NSE_LOCK = threading.Lock()
CHAIN_TTL = 30  # intraday chain; the dashboard polls the latest snapshot every 30 s


def _nse_session(force=False):
    global _NSE_OPENER, _NSE_SESSION_AT
    with _NSE_LOCK:
        if force or _NSE_OPENER is None or time.time() - _NSE_SESSION_AT > 1800:
            jar = http.cookiejar.CookieJar()
            opener = urllib.request.build_opener(urllib.request.HTTPCookieProcessor(jar))
            req = urllib.request.Request(NSE_WEB + "/option-chain", headers={
                "User-Agent": NSE_UA,
                "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
                "Accept-Language": "en-US,en;q=0.9",
            })
            with opener.open(req, timeout=30) as r:
                r.read()
            _NSE_OPENER = opener
            _NSE_SESSION_AT = time.time()
        return _NSE_OPENER


def _nse_get(path, retry=True, referer=None):
    req = urllib.request.Request(NSE_WEB + path, headers={
        "User-Agent": NSE_UA,
        "Accept": "application/json, text/plain, */*",
        "Accept-Language": "en-US,en;q=0.9",
        "Referer": referer or (NSE_WEB + "/option-chain"),
        "X-Requested-With": "XMLHttpRequest",
        "Sec-Fetch-Site": "same-origin",
        "Sec-Fetch-Mode": "cors",
        "Sec-Fetch-Dest": "empty",
    })
    with _nse_session().open(req, timeout=30) as r:
        raw = r.read().decode("utf-8", "replace")
    try:
        data = json.loads(raw)
    except json.JSONDecodeError:
        data = {}
    if not data and retry:
        _nse_session(force=True)
        return _nse_get(path, retry=False, referer=referer)
    return data


def _nse_fetch_text(url, referer=None, retry=True):
    """Fetch a text file from nseindia.in / nsearchives.nseindia.in."""
    req = urllib.request.Request(url, headers={
        "User-Agent": NSE_UA,
        "Accept": "text/plain,application/json,*/*",
        "Accept-Language": "en-US,en;q=0.9",
        "Referer": referer or (NSE_WEB + "/all-reports-derivatives"),
    })
    with _nse_session().open(req, timeout=30) as r:
        raw = r.read().decode("utf-8-sig", "replace")
    if not raw.strip() and retry:
        _nse_session(force=True)
        return _nse_fetch_text(url, referer=referer, retry=False)
    return raw


def _ddmon(value):
    try:
        return datetime.datetime.strptime(value, "%d-%b-%Y").date()
    except (TypeError, ValueError):
        return None


def build_option_chain(symbol, expiry=None):
    sym = symbol.strip().upper()
    if not re.fullmatch(r"[A-Z0-9&._-]{1,30}", sym):
        raise ValueError("invalid option underlying symbol")
    kind = "Indices" if sym in INDEX_SYMBOLS else "Equity"

    info = _nse_get(f"/api/option-chain-contract-info?symbol={urllib.parse.quote(sym)}") or {}
    expiries = info.get("expiryDates") or []
    if not expiries:
        raise LookupError(f"NSE returned no expiries for {sym}")
    if not expiry:
        anchor = _date.today()
        expiry = next((e for e in expiries if (_ddmon(e) and _ddmon(e) >= anchor)), expiries[0])

    chain = _nse_get("/api/option-chain-v3?type=" + kind + "&symbol="
                     + urllib.parse.quote(sym) + "&expiry="
                     + urllib.parse.quote(expiry)) or {}
    rec = chain.get("records") or {}
    rows = rec.get("data") or []
    if not rows:
        raise LookupError(f"NSE returned an empty option chain for {sym} {expiry}")

    spot = _num(rec.get("underlyingValue"))
    selected = [r for r in rows if spot <= 0 or abs(_num(r.get("strikePrice")) - spot) <= spot * 0.10]
    strikes = []
    for r in selected:
        ce, pe = r.get("CE") or {}, r.get("PE") or {}
        strikes.append({
            "strike": _num(r.get("strikePrice")),
            "callOI": round(_num(ce.get("openInterest")) / 1e5, 3),
            "putOI": round(_num(pe.get("openInterest")) / 1e5, 3),
            "ceIV": round(_num(ce.get("impliedVolatility")), 2),
            "peIV": round(_num(pe.get("impliedVolatility")), 2),
            "ceLTP": round(_num(ce.get("lastPrice")), 2),
            "peLTP": round(_num(pe.get("lastPrice")), 2),
            "ceVol": int(_num(ce.get("totalTradedVolume"))),
            "peVol": int(_num(pe.get("totalTradedVolume"))),
            "ceOiChg": int(_num(ce.get("changeinOpenInterest"))),
            "peOiChg": int(_num(pe.get("changeinOpenInterest"))),
        })
    strikes.sort(key=lambda r: r["strike"])
    ce_oi = sum(s["callOI"] for s in strikes)
    pe_oi = sum(s["putOI"] for s in strikes)
    stamp = rec.get("timestamp") or ""
    anchor = _ddmon(stamp.split()[0]) or _date.today()
    exp_date = _ddmon(expiry)
    atm = min(strikes, key=lambda s: abs(s["strike"] - spot)) if strikes else {}
    ivs = [v for v in (atm.get("ceIV"), atm.get("peIV")) if v > 0]

    return {
        "ok": True,
        "symbol": sym,
        "type": kind,
        "source": "NSE option chain (www.nseindia.in)",
        "expiry": expiry,
        "expiries": expiries,
        "timestamp": stamp,
        "spot": round(spot, 2),
        "dte": max((exp_date - anchor).days, 1) if exp_date else None,
        "atmIV": round(sum(ivs) / len(ivs), 2) if ivs else None,
        "pcr": round(pe_oi / ce_oi, 2) if ce_oi else None,
        "callOiLakhs": round(ce_oi, 2),
        "putOiLakhs": round(pe_oi, 2),
        "strikes": strikes,
        "note": "Real NSE OI, IV, LTP and volume. OI converted to lakh contracts; Black-Scholes Greeks computed locally.",
    }


def get_option_chain(symbol, expiry=None, fresh=False):
    key = "chain:" + symbol.strip().upper() + ":" + (expiry or "auto")
    now = time.time()
    if not fresh and key in CACHE and now - CACHE[key][0] < CHAIN_TTL:
        return CACHE[key][1]
    out = build_option_chain(symbol, expiry)
    CACHE[key] = (now, out)
    return out


# --------------------------------------------------- FII / DII participant data ---
# NSE's reports/fii-dii page publishes FII/FPI and DII cash flows per day, and
# daily-reports?key=FO exposes the participant-wise F&O open-interest CSV. Both
# are exchange files; the dashboard gets them through this same-origin relay.
FII_TTL = 300


def _norm_header(value):
    return re.sub(r"\s+", " ", str(value or "").strip().lower())


def _parse_participant_csv(text):
    rows = list(csv.reader(io.StringIO(text)))
    header_idx = next((i for i, r in enumerate(rows)
                       if any(_norm_header(c) == "client type" for c in r)), None)
    if header_idx is None:
        raise LookupError("participant OI CSV has no Client Type header")
    header = [_norm_header(c) for c in rows[header_idx]]

    def col(*names):
        for name in names:
            if name in header:
                return header.index(name)
        return None

    c_cat = col("client type")
    columns = {
        "idxLong": col("future index long"),
        "idxShort": col("future index short"),
        "stkLong": col("future stock long"),
        "stkShort": col("future stock short"),
        "totalLong": col("total long contracts"),
        "totalShort": col("total short contracts"),
    }
    if c_cat is None or any(v is None for v in columns.values()):
        raise LookupError("participant OI CSV columns changed")

    title = " ".join(" ".join(r) for r in rows[:header_idx])
    m = re.search(r"as on\s+([A-Za-z]+\s+\d+,\s+\d{4})", title)
    as_of = None
    if m:
        try:
            as_of = datetime.datetime.strptime(m.group(1), "%b %d, %Y").date().isoformat()
        except ValueError:
            pass

    participants = []
    for r in rows[header_idx + 1:]:
        if len(r) <= c_cat:
            continue
        cat = r[c_cat].strip().upper()
        if cat not in ("FII", "DII"):
            continue
        vals = {k: int(_num(r[i]) if i < len(r) else 0) for k, i in columns.items()}
        participants.append({
            "category": cat,
            "idxFutLong": vals["idxLong"],
            "idxFutShort": vals["idxShort"],
            "idxFutNet": vals["idxLong"] - vals["idxShort"],
            "stkFutLong": vals["stkLong"],
            "stkFutShort": vals["stkShort"],
            "stkFutNet": vals["stkLong"] - vals["stkShort"],
            "totalLong": vals["totalLong"],
            "totalShort": vals["totalShort"],
            "totalNet": vals["totalLong"] - vals["totalShort"],
        })
    if not participants:
        raise LookupError("participant OI CSV has no FII / DII rows")
    return {"asOf": as_of, "participants": participants}


def build_fii_dii():
    errors, out = [], {
        "ok": False,
        "source": "NSE reports/fii-dii + NSE daily FO participant OI CSV",
        "cashDate": None, "oiDate": None,
        "fiiCashCr": None, "diiCashCr": None,
        "fiiBuyCr": None, "fiiSellCr": None,
        "diiBuyCr": None, "diiSellCr": None,
        "fiiIdxFut": None, "fiiStkFut": None,
        "diiIdxFut": None, "diiStkFut": None,
        "participants": [],
        "note": "Cash flows in ₹ Cr from NSE's FII/FPI & DII report; futures are net Long−Short contracts from NSE's participant-wise F&O OI CSV.",
    }

    try:
        cash = _nse_get("/api/fiidiiTradeNse", referer=NSE_WEB + "/reports/fii-dii")
        if not isinstance(cash, list) or not cash:
            raise LookupError("empty NSE FII/DII cash report")
        for r in cash:
            cat = str(r.get("category") or "").upper()
            net, buy, sell = (_money(r.get("netValue")), _money(r.get("buyValue")),
                              _money(r.get("sellValue")))
            if cat.startswith("FII"):
                out.update(fiiCashCr=net, fiiBuyCr=buy, fiiSellCr=sell,
                           cashDate=r.get("date"))
            elif cat.startswith("DII"):
                out.update(diiCashCr=net, diiBuyCr=buy, diiSellCr=sell,
                           cashDate=out["cashDate"] or r.get("date"))
        if out["fiiCashCr"] is None and out["diiCashCr"] is None:
            raise LookupError("NSE cash report has no FII / DII rows")
    except Exception as e:
        errors.append("cash: " + str(e))

    try:
        reports = _nse_get("/api/daily-reports?key=FO",
                           referer=NSE_WEB + "/all-reports-derivatives") or {}
        candidates = []
        for bucket in ("CurrentDay", "PreviousDay"):
            for r in (reports.get(bucket) or []):
                if isinstance(r, dict) and r.get("fileKey") == "FO-PARTICIPANTWISE-OI":
                    candidates.append(r)
        candidates.sort(key=lambda r: _ddmon(r.get("tradingDate") or "") or _date.min,
                        reverse=True)
        if not candidates:
            raise LookupError("NSE daily FO report has no participant-wise OI file")
        item = candidates[0]
        url = str(item.get("filePath") or "").rstrip("/") + "/" + str(item.get("fileActlName") or "")
        if not item.get("fileActlName"):
            raise LookupError("participant-wise OI file name missing")
        raw = _nse_fetch_text(url, referer=NSE_WEB + "/all-reports-derivatives")
        parsed = _parse_participant_csv(raw)
        out["oiDate"] = parsed["asOf"] or item.get("tradingDate")
        out["participants"] = parsed["participants"]
        for p in parsed["participants"]:
            if p["category"] == "FII":
                out["fiiIdxFut"], out["fiiStkFut"] = p["idxFutNet"], p["stkFutNet"]
            elif p["category"] == "DII":
                out["diiIdxFut"], out["diiStkFut"] = p["idxFutNet"], p["stkFutNet"]
    except Exception as e:
        errors.append("participant OI: " + str(e))

    out["ok"] = out["fiiCashCr"] is not None or out["fiiIdxFut"] is not None
    if errors:
        out["errors"] = errors
    return out


def get_fii_dii(fresh=False):
    key = "fii-dii"
    now = time.time()
    if not fresh and key in CACHE and now - CACHE[key][0] < FII_TTL:
        return CACHE[key][1]
    out = build_fii_dii()
    CACHE[key] = (now, out)
    return out


# ------------------------------------------------ research workbench feeds ---
# The second page (OI bars, stock screener, trading calendar, strategy payoff
# and technical analysis) uses these three small normalisers over feeds that
# are already available: NSE's equity index constituents, holiday master, and
# the bhavcopy MCP daily history used by the stock quote endpoint.
STOCK_TTL = 300
CAL_TTL = 3600
HIST_TTL = 900
FO_TTL = 3600
SCREEN_INDICES = {
    "NIFTY 50", "NIFTY 500", "NIFTY MIDCAP 100", "NIFTY MIDCAP 50",
    "NIFTY SMALLCAP 100", "NIFTY BANK", "NIFTY IT", "NIFTY AUTO", "NIFTY PHARMA",
}


def _iso_any(value):
    """NSE feeds mix '27-Nov-2026', 'Nov 27,2026' and ISO dates."""
    if not value:
        return None
    s = str(value).strip()
    for fmt in ("%d-%b-%Y", "%b %d, %Y", "%b %d,%Y", "%Y-%m-%d"):
        try:
            return datetime.datetime.strptime(s, fmt).date().isoformat()
        except ValueError:
            pass
    return s


def get_stock_universe(index, fresh=False):
    idx = re.sub(r"\s+", " ", str(index or "NIFTY 500").strip()).upper()
    if idx not in SCREEN_INDICES and not re.fullmatch(r"NIFTY [A-Z0-9 &.-]{2,35}", idx):
        raise ValueError("invalid index")
    key = "stocks:" + idx
    now = time.time()
    if not fresh and key in CACHE and now - CACHE[key][0] < STOCK_TTL:
        return CACHE[key][1]
    data = _nse_get("/api/equity-stock-indices?index=" + urllib.parse.quote(idx)) or {}
    stocks = []
    for r in data.get("data") or []:
        sym = str(r.get("symbol") or "").strip()
        if not sym or sym.upper() == idx:
            continue  # skip the index row itself
        turnover = _num(r.get("totalTradedValue"))
        stocks.append({
            "symbol": sym,
            "identifier": r.get("identifier"),
            "ltp": round(_num(r.get("lastPrice")), 2),
            "change": round(_num(r.get("change")), 2),
            "pChange": round(_num(r.get("pChange")), 2),
            "open": round(_num(r.get("open")), 2),
            "high": round(_num(r.get("dayHigh")), 2),
            "low": round(_num(r.get("dayLow")), 2),
            "prevClose": round(_num(r.get("previousClose")), 2),
            "volume": int(_num(r.get("totalTradedVolume"))),
            "turnoverCr": round(turnover / 1e7, 2) if turnover else None,
            "below52wHighPct": round(_num(r.get("nearWKH")), 2) if r.get("nearWKH") is not None else None,
            "above52wLowPct": round(_num(r.get("nearWKL")), 2) if r.get("nearWKL") is not None else None,
            "ret30dPct": round(_num(r.get("perChange30d")), 2) if r.get("perChange30d") is not None else None,
            "ret365dPct": round(_num(r.get("perChange365d")), 2) if r.get("perChange365d") is not None else None,
            "yearHigh": round(_num(r.get("yearHigh")), 2) if r.get("yearHigh") else None,
            "yearLow": round(_num(r.get("yearLow")), 2) if r.get("yearLow") else None,
        })
    out = {
        "ok": bool(stocks),
        "source": "NSE equity-stock-indices (EOD constituent snapshot)",
        "index": idx,
        "timestamp": data.get("timestamp"),
        "count": len(stocks),
        "stocks": stocks,
    }
    CACHE[key] = (now, out)
    return out


def get_calendar(fresh=False):
    key = "calendar"
    now = time.time()
    if not fresh and key in CACHE and now - CACHE[key][0] < CAL_TTL:
        return CACHE[key][1]
    master = _nse_get("/api/holiday-master?type=trading") or {}
    status = _nse_get("/api/allMarketStatus") or []
    cm = next((x for x in status if isinstance(x, dict) and x.get("market") == "CM"), {})
    holidays = {}
    for seg in ("CM", "FO"):
        rows = []
        for h in (master.get(seg) or []):
            if not isinstance(h, dict):
                continue
            rows.append({
                "date": _iso_any(h.get("tradingDate")),
                "weekDay": h.get("weekDay"),
                "description": str(h.get("description") or "").strip(),
                "segment": seg,
            })
        rows.sort(key=lambda x: x["date"] or "")
        holidays[seg] = rows
    out = {
        "ok": bool(holidays["CM"] or holidays["FO"]),
        "source": "NSE holiday-master (CM/FO) + allMarketStatus",
        "currentTradingDate": _iso_any(cm.get("marketCurrentTradingDate")),
        "nextTradingDate": _iso_any(cm.get("marketNextTradingDate")),
        "previousTradingDate": _iso_any(cm.get("marketPreviousTradingDate")),
        "marketStatus": cm.get("marketOpenOrClose"),
        "holidays": holidays,
        "generatedAt": datetime.datetime.now().isoformat(timespec="seconds"),
    }
    CACHE[key] = (now, out)
    return out


def get_stock_history(symbol, months=6, fresh=False):
    sym = re.sub(r"\.NS$", "", str(symbol or "").strip(), flags=re.I).upper()
    if not re.fullmatch(r"[A-Z0-9&._-]{1,30}", sym):
        raise ValueError("invalid NSE symbol")
    try:
        months = max(1, min(12, int(months)))
    except (TypeError, ValueError):
        months = 6
    key = f"history:{sym}:{months}"
    now = time.time()
    if not fresh and key in CACHE and now - CACHE[key][0] < HIST_TTL:
        return CACHE[key][1]
    rows, end = [], "today"
    for _ in range((months + 2) // 3):
        h = mcp.call("get_stock_history", {"symbol": sym, "months": 3, "endDate": end}) or {}
        rows = list(h.get("data") or []) + rows
        nxt = h.get("next_end_date")
        if not nxt:
            break
        end = nxt
    rows.sort(key=lambda r: r.get("date") or "")
    out = {
        "ok": bool(rows),
        "source": "NSE bhavcopy MCP (daily OHLCV, EOD)",
        "symbol": sym,
        "asOf": rows[-1].get("date") if rows else None,
        "days": len(rows),
        "requestedMonths": months,
        "status": "bhavcopy EOD — no intraday ticks from this feed",
        "rows": [{
            "date": r.get("date"),
            "open": round(_num(r.get("open")), 2),
            "high": round(_num(r.get("high")), 2),
            "low": round(_num(r.get("low")), 2),
            "close": round(_num(r.get("close")), 2),
            "volume": int(_num(r.get("volume"))),
            "turnoverCr": round(_num(r.get("totalTradedValue")) / 1e7, 2),
        } for r in rows],
    }
    CACHE[key] = (now, out)
    return out


# ----------------------------------------------------------- FO bhavcopy ---
# NSE publishes daily F&O UDiFF bhavcopy zip files with contract-level OHLC,
# settlement price, OI and volume. This is real EOD data suitable for EOD
# backtesting; it is not tick/intraday data.

def _fo_bhavcopy_url(date_iso):
    d = datetime.date.fromisoformat(date_iso)
    name = f"BhavCopy_NSE_FO_0_0_0_{d.strftime('%Y%m%d')}_F_0000.csv.zip"
    return f"https://nsearchives.nseindia.in/content/fo/{name}", name


def _fetch_fo_bhavcopy_rows(date_iso, fresh=False):
    key = "fo:" + date_iso
    now = time.time()
    if not fresh and key in CACHE and now - CACHE[key][0] < FO_TTL:
        return CACHE[key][1]
    url, name = _fo_bhavcopy_url(date_iso)
    req = urllib.request.Request(url, headers={
        "User-Agent": NSE_UA,
        "Accept": "*/*",
        "Referer": NSE_WEB + "/all-reports-derivatives",
    })
    with _nse_session().open(req, timeout=60) as r:
        body = r.read()
    import zipfile
    z = zipfile.ZipFile(io.BytesIO(body))
    inner = z.namelist()[0]
    with z.open(inner) as f:
        reader = csv.DictReader(io.TextIOWrapper(f, encoding="utf-8-sig"))
        rows = list(reader)
    CACHE[key] = (now, rows)
    return rows


def _fo_kind(row):
    tp = str(row.get("FinInstrmTp") or "").upper()
    if tp in ("IDO", "STO"): return "OPT"
    if tp in ("IDF", "STF"): return "FUT"
    return tp


def _fo_norm_row(r):
    kind = _fo_kind(r)
    strike = _num(r.get("StrkPric")) if r.get("StrkPric") not in (None, "") else None
    opt = str(r.get("OptnTp") or "").strip().upper() or None
    return {
        "date": r.get("TradDt"),
        "symbol": str(r.get("TckrSymb") or "").strip().upper(),
        "kind": kind,
        "instrumentType": r.get("FinInstrmTp"),
        "expiry": r.get("XpryDt"),
        "strike": strike,
        "optionType": opt,
        "open": _num(r.get("OpnPric")),
        "high": _num(r.get("HghPric")),
        "low": _num(r.get("LwPric")),
        "close": _num(r.get("ClsPric")),
        "settle": _num(r.get("SttlmPric")),
        "last": _num(r.get("LastPric")),
        "prevClose": _num(r.get("PrvsClsgPric")),
        "volume": int(_num(r.get("TtlTradgVol"))),
        "oi": int(_num(r.get("OpnIntrst"))),
        "oiChg": int(_num(r.get("ChngInOpnIntrst"))),
        "contracts": int(_num(r.get("TtlNbOfTxsExctd"))),
        "lotSize": int(_num(r.get("NewBrdLotQty"))) if r.get("NewBrdLotQty") else None,
    }


def get_fo_bhavcopy(date, symbol=None, expiry=None, kind="ALL", strike=None, option_type=None, fresh=False):
    if not re.fullmatch(r"\d{4}-\d{2}-\d{2}", str(date or "")):
        raise ValueError("date must be YYYY-MM-DD")
    rows = _fetch_fo_bhavcopy_rows(date, fresh=fresh)
    sym = str(symbol or "").strip().upper()
    exp = str(expiry or "").strip()
    kind = str(kind or "ALL").strip().upper()
    opt = str(option_type or "").strip().upper()
    strike_v = float(strike) if strike not in (None, "") else None
    out = []
    for r in rows:
        nr = _fo_norm_row(r)
        if sym and nr["symbol"] != sym: continue
        if exp and nr["expiry"] != exp: continue
        if kind in ("OPT", "FUT") and nr["kind"] != kind: continue
        if opt and nr["optionType"] != opt: continue
        if strike_v is not None and nr["strike"] != strike_v: continue
        out.append(nr)
    expiries = sorted({r["expiry"] for r in out if r.get("expiry")})
    return {
        "ok": True,
        "source": "NSE FO UDiFF bhavcopy (EOD contract-level OHLC/OI/settle)",
        "date": date,
        "symbol": sym or None,
        "count": len(out),
        "expiries": expiries,
        "status": "EOD bhavcopy — no intraday ticks; suitable for daily backtests",
        "rows": out,
    }


def get_fo_history(symbol, expiry, strike, option_type, from_date, to_date, fresh=False):
    sym = re.sub(r"[^A-Z0-9&._-]", "", str(symbol or "").upper())
    opt = str(option_type or "").upper()
    if opt not in ("CE", "PE"):
        raise ValueError("optionType must be CE or PE")
    if not re.fullmatch(r"\d{4}-\d{2}-\d{2}", str(from_date or "")):
        raise ValueError("from must be YYYY-MM-DD")
    if not re.fullmatch(r"\d{4}-\d{2}-\d{2}", str(to_date or "")):
        raise ValueError("to must be YYYY-MM-DD")
    d0 = datetime.date.fromisoformat(from_date)
    d1 = datetime.date.fromisoformat(to_date)
    if d1 < d0: d0, d1 = d1, d0
    days = (d1 - d0).days
    if days > 45:
        raise ValueError("date range too large; use <= 45 calendar days")
    strike_v = float(strike)
    rows = []
    cur = d0
    while cur <= d1:
        iso = cur.isoformat()
        try:
            day = _fetch_fo_bhavcopy_rows(iso, fresh=fresh)
            for r in day:
                nr = _fo_norm_row(r)
                if nr["symbol"] == sym and nr["expiry"] == expiry and nr["optionType"] == opt and nr["strike"] == strike_v:
                    rows.append(nr)
                    break
        except Exception:
            pass  # holiday/weekend/missing file
        cur += datetime.timedelta(days=1)
    rows.sort(key=lambda r: r.get("date") or "")
    return {
        "ok": bool(rows),
        "source": "NSE FO UDiFF bhavcopy (daily contract history)",
        "symbol": sym, "expiry": expiry, "strike": strike_v, "optionType": opt,
        "from": d0.isoformat(), "to": d1.isoformat(),
        "count": len(rows),
        "status": "EOD only; missing dates usually mean holidays/no trading",
        "rows": rows,
    }


class Handler(SimpleHTTPRequestHandler):
    def __init__(self, *a, **kw):
        super().__init__(*a, directory=ROOT, **kw)

    def log_message(self, fmt, *args):
        sys.stderr.write("[relay] %s\n" % (fmt % args))

    def _json(self, code, obj):
        body = json.dumps(obj).encode()
        self.send_response(code)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Access-Control-Allow-Origin", "*")
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        self.wfile.write(body)

    def do_OPTIONS(self):
        self.send_response(204)
        self.send_header("Access-Control-Allow-Origin", "*")
        self.send_header("Access-Control-Allow-Headers", "*")
        self.send_header("Access-Control-Allow-Methods", "GET,OPTIONS")
        self.end_headers()

    def do_GET(self):
        parsed = urllib.parse.urlparse(self.path)
        qs = urllib.parse.parse_qs(parsed.query)

        if parsed.path == "/api/health":
            return self._json(200, {
                "ok": True,
                "upstream": UPSTREAM,
                "cached": list(CACHE.keys()),
                "server": "nse-bhavcopy-relay",
            })

        if parsed.path == "/api/nse/tool":
            name = (qs.get("name") or [""])[0]
            if not name:
                return self._json(400, {"error": "missing ?name="})
            try:
                args = json.loads((qs.get("args") or ["{}"])[0])
            except json.JSONDecodeError as e:
                return self._json(400, {"error": f"bad args json: {e}"})
            try:
                return self._json(200, mcp.call(name, args))
            except Exception as e:
                return self._json(502, {"error": str(e), "tool": name})

        if parsed.path == "/api/nse/snapshot":
            date = (qs.get("date") or [time.strftime("%Y-%m-%d")])[0]
            if not re.fullmatch(r"\d{4}-\d{2}-\d{2}", date):
                return self._json(400, {"error": "date must be YYYY-MM-DD"})
            fresh = (qs.get("fresh") or ["0"])[0] in ("1", "true")
            try:
                return self._json(200, get_snapshot(date, fresh))
            except Exception as e:
                return self._json(502, {"error": str(e), "date": date})

        if parsed.path == "/api/nse/quote":
            symbol = (qs.get("symbol") or [""])[0]
            if not symbol:
                return self._json(400, {"error": "missing ?symbol=RELIANCE"})
            fresh = (qs.get("fresh") or ["0"])[0] in ("1", "true")
            try:
                return self._json(200, get_stock_quote(symbol, fresh))
            except Exception as e:
                return self._json(502, {"error": str(e), "symbol": symbol})

        if parsed.path == "/api/nse/option-chain":
            symbol = (qs.get("symbol") or ["NIFTY"])[0]
            expiry = (qs.get("expiry") or [""])[0] or None
            fresh = (qs.get("fresh") or ["0"])[0] in ("1", "true")
            try:
                return self._json(200, get_option_chain(symbol, expiry, fresh))
            except Exception as e:
                return self._json(502, {"error": str(e), "symbol": symbol, "expiry": expiry})

        if parsed.path == "/api/nse/fii-dii":
            fresh = (qs.get("fresh") or ["0"])[0] in ("1", "true")
            try:
                return self._json(200, get_fii_dii(fresh))
            except Exception as e:
                return self._json(502, {"error": str(e)})

        if parsed.path == "/api/nse/stocks":
            index = (qs.get("index") or ["NIFTY 500"])[0]
            fresh = (qs.get("fresh") or ["0"])[0] in ("1", "true")
            try:
                return self._json(200, get_stock_universe(index, fresh))
            except Exception as e:
                return self._json(502, {"error": str(e), "index": index})

        if parsed.path == "/api/nse/calendar":
            fresh = (qs.get("fresh") or ["0"])[0] in ("1", "true")
            try:
                return self._json(200, get_calendar(fresh))
            except Exception as e:
                return self._json(502, {"error": str(e)})

        if parsed.path == "/api/nse/history":
            symbol = (qs.get("symbol") or [""])[0]
            if not symbol:
                return self._json(400, {"error": "missing ?symbol=RELIANCE"})
            months = (qs.get("months") or ["6"])[0]
            fresh = (qs.get("fresh") or ["0"])[0] in ("1", "true")
            try:
                return self._json(200, get_stock_history(symbol, months, fresh))
            except Exception as e:
                return self._json(502, {"error": str(e), "symbol": symbol})

        if parsed.path == "/api/nse/fo-bhavcopy":
            date = (qs.get("date") or [""])[0]
            if not date:
                return self._json(400, {"error": "missing ?date=YYYY-MM-DD"})
            fresh = (qs.get("fresh") or ["0"])[0] in ("1", "true")
            try:
                return self._json(200, get_fo_bhavcopy(
                    date,
                    symbol=(qs.get("symbol") or [""])[0] or None,
                    expiry=(qs.get("expiry") or [""])[0] or None,
                    kind=(qs.get("kind") or ["ALL"])[0],
                    strike=(qs.get("strike") or [""])[0] or None,
                    option_type=(qs.get("optionType") or [""])[0] or None,
                    fresh=fresh,
                ))
            except Exception as e:
                return self._json(502, {"error": str(e), "date": date})

        if parsed.path == "/api/nse/fo-history":
            fresh = (qs.get("fresh") or ["0"])[0] in ("1", "true")
            try:
                return self._json(200, get_fo_history(
                    symbol=(qs.get("symbol") or [""])[0],
                    expiry=(qs.get("expiry") or [""])[0],
                    strike=(qs.get("strike") or [""])[0],
                    option_type=(qs.get("optionType") or [""])[0],
                    from_date=(qs.get("from") or [""])[0],
                    to_date=(qs.get("to") or [""])[0],
                    fresh=fresh,
                ))
            except Exception as e:
                return self._json(502, {"error": str(e)})

        return super().do_GET()


def main():
    port = int(sys.argv[1]) if len(sys.argv) > 1 else 8010
    srv = ThreadingHTTPServer(("127.0.0.1", port), Handler)
    print(f"relay:  http://127.0.0.1:{port}/api/nse/snapshot")
    print(f"page :  http://127.0.0.1:{port}/nse_live_quantitative_terminal_real_3s_web_refresh_option_chain_gex_ai.html")
    print(f"workbench: http://127.0.0.1:{port}/nse_quant_workbench.html")
    print(f"backtest : http://127.0.0.1:{port}/nse_backtest_terminal.html")
    print(f"upstream: {UPSTREAM}")
    try:
        srv.serve_forever()
    except KeyboardInterrupt:
        print("\nstopped")


if __name__ == "__main__":
    main()
