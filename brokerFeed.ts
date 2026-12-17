import crypto from 'crypto';
import { createRequire } from 'module';
import path from 'path';
import { fileURLToPath } from 'url';
import WebSocket, { WebSocketServer } from 'ws';

const __filename = fileURLToPath(import.meta.url);
const __dirname = path.dirname(__filename);
const require = createRequire(import.meta.url);
const protobuf = require('protobufjs');

export type BrokerProvider = 'none' | 'public' | 'upstox' | 'dhan';
export type UnderlyingSymbol =
  | 'NIFTY'
  | 'SENSEX'
  | 'BANKNIFTY'
  | 'BANKEX'
  | 'FINNIFTY'
  | 'MIDCPNIFTY'
  | 'NIFTYNXT50'
  | 'FOCIT';

interface StrikeSubscriptionMeta {
  symbol: UnderlyingSymbol;
  strike: number;
  side: 'CE' | 'PE';
  expiry: string;
}

export interface NormalizedTick {
  type: 'tick';
  seq?: number;
  provider: BrokerProvider;
  instrumentKey: string;
  role: 'spot' | 'vix' | 'sensex' | 'option';
  symbol?: UnderlyingSymbol;
  strike?: number;
  side?: 'CE' | 'PE';
  ltp: number;
  prevClose?: number;
  open?: number;
  high?: number;
  low?: number;
  ltq?: number;
  ltt?: number;
  volume?: number;
  oi?: number;
  iv?: number;
  delta?: number;
  gamma?: number;
  theta?: number;
  vega?: number;
  bid?: number;
  ask?: number;
  ts: number;
}

type SequencedTick = NormalizedTick & { seq: number };
interface TrackedSocket extends WebSocket {
  isAlive?: boolean;
}

interface BrokerSessionState {
  provider: BrokerProvider;
  upstoxToken: string;
  dhanClientId: string;
  dhanToken: string;
  activeSymbol: UnderlyingSymbol;
  activeExpiry: string;
  wsStatus: 'disconnected' | 'connecting' | 'connected' | 'error';
  wsError: string;
  subscribedKeys: string[];
  ticksThisSecond: number;
  ticksPerSec: number;
  totalTicks: number;
  lastTickAt: number | null;
  latestSpot: Record<string, { ltp: number; prevClose?: number; high?: number; low?: number; open?: number; ts: number }>;
}

interface MarketMeta {
  exchange: 'NSE' | 'BSE';
  label: string;
  growwChainSlug: string;
  chartExchange: 'NSE' | 'BSE';
  chartSymbol: string;
  yahooSymbol: string | null;
  futuresPrefix: string;
  upstoxKey: string;
  dhanId: number | null;
  dividendYield: number;
}

const UPSTREAM_TIMEOUT_MS = 15000;

const MARKET_META: Record<UnderlyingSymbol, MarketMeta> = {
  NIFTY: {
    exchange: 'NSE',
    label: 'NIFTY 50',
    growwChainSlug: 'nifty',
    chartExchange: 'NSE',
    chartSymbol: 'NIFTY',
    yahooSymbol: '%5ENSEI',
    futuresPrefix: 'NIFTY',
    upstoxKey: 'NSE_INDEX|Nifty 50',
    dhanId: 13,
    dividendYield: 0.0122,
  },
  SENSEX: {
    exchange: 'BSE',
    label: 'BSE SENSEX',
    growwChainSlug: 'sp-bse-sensex',
    chartExchange: 'BSE',
    chartSymbol: 'SENSEX',
    yahooSymbol: '%5EBSESN',
    futuresPrefix: 'SENSEX',
    upstoxKey: 'BSE_INDEX|SENSEX',
    dhanId: 51,
    dividendYield: 0.0115,
  },
  BANKNIFTY: {
    exchange: 'NSE',
    label: 'BANK NIFTY',
    growwChainSlug: 'nifty-bank',
    chartExchange: 'NSE',
    chartSymbol: 'BANKNIFTY',
    yahooSymbol: '%5ENSEBANK',
    futuresPrefix: 'BANKNIFTY',
    upstoxKey: 'NSE_INDEX|Nifty Bank',
    dhanId: 25,
    dividendYield: 0.008,
  },
  BANKEX: {
    exchange: 'BSE',
    label: 'BSE BANKEX',
    growwChainSlug: 'sp-bse-bankex',
    chartExchange: 'BSE',
    chartSymbol: '14',
    yahooSymbol: 'BSE-BANK.BO',
    futuresPrefix: 'BANKEX',
    upstoxKey: 'BSE_INDEX|BANKEX',
    dhanId: 69,
    dividendYield: 0.008,
  },
  FINNIFTY: {
    exchange: 'NSE',
    label: 'NIFTY FINANCIAL',
    growwChainSlug: 'nifty-financial-services',
    chartExchange: 'NSE',
    chartSymbol: 'FINNIFTY',
    yahooSymbol: 'NIFTY_FIN_SERVICE.NS',
    futuresPrefix: 'FINNIFTY',
    upstoxKey: 'NSE_INDEX|Nifty Fin Service',
    dhanId: 27,
    dividendYield: 0.008,
  },
  MIDCPNIFTY: {
    exchange: 'NSE',
    label: 'NIFTY MIDCAP SEL',
    growwChainSlug: 'nifty-midcap-select',
    chartExchange: 'NSE',
    chartSymbol: 'NIFTYMIDSELECT',
    yahooSymbol: null,
    futuresPrefix: 'MIDCPNIFTY',
    upstoxKey: 'NSE_INDEX|NIFTY MID SELECT',
    dhanId: 442,
    dividendYield: 0.009,
  },
  NIFTYNXT50: {
    exchange: 'NSE',
    label: 'NIFTY NEXT 50',
    growwChainSlug: 'nifty-next',
    chartExchange: 'NSE',
    chartSymbol: 'NIFTYJR',
    yahooSymbol: '%5ENSMIDCP',
    futuresPrefix: 'NIFTYNXT50',
    upstoxKey: 'NSE_INDEX|Nifty Next 50',
    dhanId: 38,
    dividendYield: 0.011,
  },
  FOCIT: {
    exchange: 'BSE',
    label: 'BSE FOCUSED IT',
    growwChainSlug: 'bse-focit',
    chartExchange: 'BSE',
    chartSymbol: '93',
    yahooSymbol: 'FOCIT.BO',
    futuresPrefix: 'FOCIT',
    upstoxKey: 'BSE_INDEX|FOCIT',
    dhanId: null,
    dividendYield: 0.015,
  },
};

const ALL_SYMBOLS = Object.keys(MARKET_META) as UnderlyingSymbol[];
const UPSTOX_INDIAVIX_KEY = 'NSE_INDEX|India VIX';
const DHAN_INDIAVIX_ID = 21;
const YAHOO_INDIAVIX_SYMBOL = '%5EINDIAVIX';

const PUBLIC_FETCH_HEADERS = {
  'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36',
  Accept: 'application/json, text/plain, */*',
};

function normCdf(x: number): number {
  const t = 1 / (1 + 0.2316419 * Math.abs(x));
  const d = 0.3989422804014327 * Math.exp(-0.5 * x * x);
  const p = d * t * (0.31938153 + t * (-0.356563782 + t * (1.781477937 + t * (-1.821255978 + t * 1.330274429))));
  return x > 0 ? 1 - p : p;
}

function mertonBsmPrice(spot: number, strike: number, tYears: number, sigma: number, isCall: boolean, q: number): number {
  const r = 0.0587;
  const sqrtT = Math.sqrt(Math.max(tYears, 1e-5));
  const s = Math.max(sigma, 0.01);
  const d1 = (Math.log(spot / strike) + (r - q + 0.5 * s * s) * tYears) / (s * sqrtT);
  const d2 = d1 - s * sqrtT;
  const dfR = Math.exp(-r * tYears);
  const dfQ = Math.exp(-q * tYears);
  return isCall
    ? spot * dfQ * normCdf(d1) - strike * dfR * normCdf(d2)
    : strike * dfR * normCdf(-d2) - spot * dfQ * normCdf(-d1);
}

function solveImpliedVol(spot: number, strike: number, dteDays: number, ltp: number, isCall: boolean, symbol: UnderlyingSymbol): number {
  if (!(spot > 0 && strike > 0 && ltp > 0)) return 0;
  const q = MARKET_META[symbol]?.dividendYield ?? 0.01;
  const tYears = Math.max(dteDays, 0.25) / 365;
  const intrinsic = isCall ? Math.max(spot - strike, 0) : Math.max(strike - spot, 0);
  if (ltp <= intrinsic + 0.25) return 0;
  let lo = 0.03, hi = 1.5;
  for (let i = 0; i < 22; i++) {
    const mid = 0.5 * (lo + hi);
    const px = mertonBsmPrice(spot, strike, tYears, mid, isCall, q);
    if (px > ltp) hi = mid;
    else lo = mid;
  }
  const iv = 0.5 * (lo + hi) * 100;
  return iv >= 3 && iv <= 150 ? Number(iv.toFixed(2)) : 0;
}

function getGrowwFuturesSlug(symbol: UnderlyingSymbol, expiries: string[]): string {
  const months = ['JAN', 'FEB', 'MAR', 'APR', 'MAY', 'JUN', 'JUL', 'AUG', 'SEP', 'OCT', 'NOV', 'DEC'];
  const refIso = expiries.find((d) => isValidIsoDate(d)) || new Date().toISOString().slice(0, 10);
  const dt = new Date(`${refIso}T00:00:00Z`);
  const yy = String(dt.getUTCFullYear()).slice(-2);
  const mon = months[dt.getUTCMonth()] || 'DEC';
  return `${MARKET_META[symbol].futuresPrefix}${yy}${mon}FUT`;
}

function inferFnoExchange(symbol: UnderlyingSymbol, contractId?: string): 'NSE' | 'BSE' {
  if (contractId) {
    const upper = contractId.toUpperCase();
    if (upper.startsWith('SENSEX') || upper.startsWith('BANKEX') || upper.startsWith('FOCIT')) return 'BSE';
    if (upper.startsWith('NIFTY') || upper.startsWith('BANKNIFTY') || upper.startsWith('FINNIFTY') || upper.startsWith('MIDCPNIFTY')) return 'NSE';
  }
  return MARKET_META[symbol].exchange;
}

let feedResponseType: any = null;
function getUpstoxFeedResponseType(): any {
  if (feedResponseType) return feedResponseType;
  const protoPath = path.resolve(
    __dirname,
    'node_modules/upstox-js-sdk/dist/feeder/proto/MarketDataFeedV3.proto',
  );
  const root = protobuf.loadSync(protoPath);
  feedResponseType = root.lookupType('com.upstox.marketdatafeederv3udapi.rpc.proto.FeedResponse');
  return feedResponseType;
}

function toNum(v: unknown): number | undefined {
  if (v === null || v === undefined) return undefined;
  const n = typeof v === 'object' && typeof (v as { toString?: () => string }).toString === 'function'
    ? Number((v as { toString: () => string }).toString())
    : Number(v);
  return Number.isFinite(n) ? n : undefined;
}

export function isValidMarketSymbol(raw?: string | null): boolean {
  if (!raw) return false;
  const s = String(raw).trim().toUpperCase();
  return (ALL_SYMBOLS as string[]).includes(s) || [
    'NIFTY50', 'NIFTY 50', 'BSESENSEX', 'BSE SENSEX', 'BANKNIFTY', 'NIFTYBANK', 'BANK NIFTY',
    'BSEBANKEX', 'BSE BANKEX', 'NIFTYFIN', 'NIFTY FINANCIAL', 'NIFTYMIDSELECT', 'MIDCAP',
    'NIFTY MIDCAP SEL', 'NIFTYNEXT50', 'NIFTYJR', 'NIFTY NEXT 50', 'BSEFOCIT', 'FOCUSEDIT', 'BSE FOCUSED IT',
  ].includes(s);
}

function normalizeSymbol(raw?: string): UnderlyingSymbol {
  const s = String(raw || 'NIFTY').trim().toUpperCase();
  if ((ALL_SYMBOLS as string[]).includes(s)) return s as UnderlyingSymbol;
  if (s === 'NIFTY50' || s === 'NIFTY 50') return 'NIFTY';
  if (s === 'BSESENSEX' || s === 'BSE SENSEX') return 'SENSEX';
  if (s === 'BANKNIFTY' || s === 'NIFTYBANK' || s === 'BANK NIFTY') return 'BANKNIFTY';
  if (s === 'BSEBANKEX' || s === 'BSE BANKEX') return 'BANKEX';
  if (s === 'NIFTYFIN' || s === 'NIFTY FINANCIAL') return 'FINNIFTY';
  if (s === 'NIFTYMIDSELECT' || s === 'MIDCAP' || s === 'NIFTY MIDCAP SEL') return 'MIDCPNIFTY';
  if (s === 'NIFTYNEXT50' || s === 'NIFTYJR' || s === 'NIFTY NEXT 50') return 'NIFTYNXT50';
  if (s === 'BSEFOCIT' || s === 'FOCUSEDIT' || s === 'BSE FOCUSED IT') return 'FOCIT';
  return 'NIFTY';
}

export function isValidIsoDate(val?: string | null): boolean {
  return !!val && /^\d{4}-\d{2}-\d{2}$/.test(val);
}

function calcFractionalDte(expiryIso: string, nowMs = Date.now()): number {
  const expMs = Date.parse(`${expiryIso}T15:30:00+05:30`);
  if (!Number.isFinite(expMs)) return 1;
  return Math.max(0.05, Number(((expMs - nowMs) / 86400000).toFixed(2)));
}

function parseCommaNum(val: unknown): number | null {
  if (val === null || val === undefined || val === '') return null;
  const n = Number(String(val).replace(/,/g, '').trim());
  return Number.isFinite(n) ? Number(n.toFixed(2)) : null;
}

export class BrokerFeedHub {
  private state: BrokerSessionState = {
    provider: 'none',
    upstoxToken: process.env.UPSTOX_ACCESS_TOKEN?.trim() || '',
    dhanClientId: process.env.DHAN_CLIENT_ID?.trim() || '',
    dhanToken: process.env.DHAN_ACCESS_TOKEN?.trim() || '',
    activeSymbol: 'NIFTY',
    activeExpiry: '',
    wsStatus: 'disconnected',
    wsError: '',
    subscribedKeys: [],
    ticksThisSecond: 0,
    ticksPerSec: 0,
    totalTicks: 0,
    lastTickAt: null,
    latestSpot: {},
  };

  private upstreamWs: WebSocket | null = null;
  private reconnectTimer: NodeJS.Timeout | null = null;
  private publicPollTimer: NodeJS.Timeout | null = null;
  private publicPollInFlight = false;
  private metricsTimer: NodeJS.Timeout | null = null;
  private manualDisconnect = false;
  private browserClients = new Set<TrackedSocket>();
  private publicFiiDiiCache: { expiresAt: number; payload: any } | null = null;
  private lastGoodFiiDii: any = null;
  private lastBroadcastFiiKey = '';
  private fiiSyncTimer: NodeJS.Timeout | null = null;
  private heartbeatTimer: NodeJS.Timeout | null = null;
  private keyMetaMap = new Map<string, StrikeSubscriptionMeta>();
  private lastLtpMap = new Map<string, number>();
  private publicTickCache = new Map<string, { ltp: number; vol: number; oi: number; ltt: number }>();
  private tickSeq = 0;
  private recentTicks: SequencedTick[] = [];
  private inFlight = new Map<string, Promise<any>>();
  private optionChainCache = new Map<string, { expiresAt: number; payload: any }>();
  private lastGoodOptionChain = new Map<UnderlyingSymbol, any>();
  private intradayCache = new Map<string, { expiresAt: number; payload: any }>();
  private benchmarkCache: { expiresAt: number; payload: any } | null = null;
  private lastGoodBenchmarks: any = null;

  constructor() {
    if (this.state.upstoxToken) {
      this.state.provider = 'upstox';
    } else if (this.state.dhanClientId && this.state.dhanToken) {
      this.state.provider = 'dhan';
    } else {
      this.state.provider = 'public';
    }

    this.metricsTimer = setInterval(() => {
      this.state.ticksPerSec = this.state.ticksThisSecond;
      this.state.ticksThisSecond = 0;
      if (this.browserClients.size > 0) {
        this.broadcast({
          type: 'metrics',
          seq: this.tickSeq,
          ...this.getPublicStatus(),
        });
      }
    }, 1000);

    this.fiiSyncTimer = setInterval(() => {
      if (this.browserClients.size > 0) {
        void this.checkAndBroadcastFiiDii(true);
      }
    }, 60_000);

    void this.startTickStream();
  }

  prewarm(): void {
    void this.fetchFiiDii(false).catch(() => {});
    void this.fetchOptionChain(this.state.activeSymbol).catch(() => {});
    void this.fetchBenchmarks(false).catch(() => {});
  }

  private coalesce<T>(key: string, fn: () => Promise<T>): Promise<T> {
    const existing = this.inFlight.get(key) as Promise<T> | undefined;
    if (existing) return existing;
    const p = fn().finally(() => {
      if (this.inFlight.get(key) === p) {
        this.inFlight.delete(key);
      }
    });
    this.inFlight.set(key, p);
    return p;
  }

  private replayMissedTicks(ws: TrackedSocket, sinceSeq: number, symbol?: UnderlyingSymbol): void {
    if (!(sinceSeq > 0) || sinceSeq >= this.tickSeq || ws.readyState !== WebSocket.OPEN) return;
    const targetSym = symbol || this.state.activeSymbol;
    let replayed = 0;
    for (const t of this.recentTicks) {
      if (t.seq > sinceSeq && (!t.symbol || t.symbol === targetSym || t.role === 'vix')) {
        ws.send(JSON.stringify(t));
        replayed += 1;
        if (replayed >= 200) break;
      }
    }
  }

  attachWebSocketServer(wss: WebSocketServer): void {
    if (this.heartbeatTimer) clearInterval(this.heartbeatTimer);
    this.heartbeatTimer = setInterval(() => {
      for (const client of this.browserClients) {
        if (client.isAlive === false) {
          this.browserClients.delete(client);
          try { client.terminate(); } catch { /* ignore */ }
          continue;
        }
        client.isAlive = false;
        if (client.readyState === WebSocket.OPEN) {
          try { client.ping(); } catch { /* ignore */ }
        }
      }
    }, 25_000);

    wss.on('connection', (ws: TrackedSocket, req) => {
      const wasEmpty = this.browserClients.size === 0;
      ws.isAlive = true;
      ws.on('pong', () => {
        ws.isAlive = true;
      });
      this.browserClients.add(ws);

      let sinceSeq = 0;
      try {
        const parsedUrl = new URL(req?.url || '/ws/ticks', 'http://localhost');
        const qSeq = Number(parsedUrl.searchParams.get('sinceSeq') || 0);
        if (Number.isFinite(qSeq) && qSeq > 0) sinceSeq = Math.floor(qSeq);
      } catch {
        // Ignore query parse error
      }

      ws.send(JSON.stringify({
        type: 'status',
        seq: this.tickSeq,
        ...this.getPublicStatus(),
      }));

      if (sinceSeq > 0) {
        this.replayMissedTicks(ws, sinceSeq, this.state.activeSymbol);
      } else if (this.state.provider === 'public') {
        const spotObj = this.state.latestSpot[this.state.activeSymbol];
        if (spotObj && spotObj.ltp > 0) {
          ws.send(JSON.stringify({
            type: 'tick',
            seq: this.tickSeq,
            provider: 'public',
            instrumentKey: `PUBLIC:${this.state.activeSymbol}:SPOT`,
            role: 'spot',
            symbol: this.state.activeSymbol,
            ltp: spotObj.ltp,
            prevClose: spotObj.prevClose,
            open: spotObj.open,
            high: spotObj.high,
            low: spotObj.low,
            ts: spotObj.ts || Date.now(),
          }));
        }
      }

      if (this.state.provider === 'public' && wasEmpty) {
        void this.runPublicPollCycle();
      }
      if (this.publicFiiDiiCache?.payload?.ok) {
        ws.send(JSON.stringify({ type: 'fii_dii', data: this.publicFiiDiiCache.payload }));
      } else {
        void this.checkAndBroadcastFiiDii(false);
      }

      ws.on('message', (raw) => {
        try {
          const text = raw.toString();
          if (text.length > 2048) return;
          const msg = JSON.parse(text);
          if (msg?.type === 'switch_symbol') {
            const nextSym = normalizeSymbol(msg.symbol);
            if (nextSym !== this.state.activeSymbol) {
              this.state.activeSymbol = nextSym;
              this.state.activeExpiry = '';
              this.publicTickCache.clear();
              const cachedSpot = this.state.latestSpot[nextSym];
              if (cachedSpot && cachedSpot.ltp > 0 && ws.readyState === WebSocket.OPEN) {
                ws.send(JSON.stringify({
                  type: 'tick',
                  seq: this.tickSeq,
                  provider: this.state.provider,
                  instrumentKey: `SPOT:${nextSym}`,
                  role: 'spot',
                  symbol: nextSym,
                  ltp: cachedSpot.ltp,
                  prevClose: cachedSpot.prevClose,
                  open: cachedSpot.open,
                  high: cachedSpot.high,
                  low: cachedSpot.low,
                  ts: cachedSpot.ts || Date.now(),
                }));
              }
              if (this.state.provider !== 'none') {
                void this.refreshSubscriptionsForSymbol(nextSym);
              }
            }
          } else if (msg?.type === 'resume') {
            const seqNum = Number(msg.sinceSeq || 0);
            const sym = msg.symbol ? normalizeSymbol(msg.symbol) : this.state.activeSymbol;
            if (Number.isFinite(seqNum) && seqNum > 0) {
              this.replayMissedTicks(ws, Math.floor(seqNum), sym);
            }
          }
        } catch {
          // Ignore malformed client messages
        }
      });

      ws.on('close', () => {
        this.browserClients.delete(ws);
      });
    });
  }

  hasActiveBroker(): boolean {
    if (this.state.provider === 'public') return true;
    if (this.state.provider === 'upstox') return Boolean(this.state.upstoxToken);
    if (this.state.provider === 'dhan') return Boolean(this.state.dhanClientId && this.state.dhanToken);
    return false;
  }

  getPublicStatus() {
    return {
      provider: this.state.provider,
      configured: this.hasActiveBroker(),
      activeSymbol: this.state.activeSymbol,
      activeExpiry: this.state.activeExpiry,
      wsStatus: this.state.wsStatus,
      wsError: this.state.wsError,
      subscribedCount: this.state.subscribedKeys.length,
      ticksPerSec: this.state.ticksPerSec,
      totalTicks: this.state.totalTicks,
      lastTickAt: this.state.lastTickAt,
      latestSpot: this.state.latestSpot,
    };
  }

  async connect(config: {
    provider: BrokerProvider;
    upstoxToken?: string;
    dhanClientId?: string;
    dhanToken?: string;
    symbol?: string;
  }) {
    const provider = config.provider;
    if (provider !== 'upstox' && provider !== 'dhan' && provider !== 'public' && provider !== 'none') {
      throw new Error('Unsupported broker provider');
    }

    if (provider === 'upstox') {
      const token = (config.upstoxToken || this.state.upstoxToken || '').trim();
      if (!token) throw new Error('Upstox access token is required');
      this.state.upstoxToken = token;
    } else if (provider === 'dhan') {
      const cid = (config.dhanClientId || this.state.dhanClientId || '').trim();
      const tok = (config.dhanToken || this.state.dhanToken || '').trim();
      if (!cid || !tok) throw new Error('Dhan Client ID and Access Token are required');
      this.state.dhanClientId = cid;
      this.state.dhanToken = tok;
    }

    this.state.provider = provider;
    if (config.symbol) {
      this.state.activeSymbol = normalizeSymbol(config.symbol);
    }

    if (provider === 'none') {
      this.disconnect();
      return this.getPublicStatus();
    }

    await this.startTickStream();
    return this.getPublicStatus();
  }

  disconnect(): void {
    this.manualDisconnect = true;
    if (this.reconnectTimer) {
      clearTimeout(this.reconnectTimer);
      this.reconnectTimer = null;
    }
    if (this.publicPollTimer) {
      clearTimeout(this.publicPollTimer);
      this.publicPollTimer = null;
    }
    if (this.upstreamWs) {
      try {
        this.upstreamWs.close(1000);
      } catch {
        // Ignore close error
      }
      this.upstreamWs = null;
    }
    this.state.provider = 'none';
    this.state.wsStatus = 'disconnected';
    this.state.wsError = '';
    this.state.subscribedKeys = [];
    this.state.ticksPerSec = 0;
    this.broadcast({ type: 'status', ...this.getPublicStatus() });
  }

  shutdown(): void {
    if (this.metricsTimer) clearInterval(this.metricsTimer);
    if (this.fiiSyncTimer) clearInterval(this.fiiSyncTimer);
    if (this.heartbeatTimer) clearInterval(this.heartbeatTimer);
    this.disconnect();
  }

  private getFiiSnapshotKey(payload: any): string {
    if (!payload || !payload.ok) return '';
    return [
      payload.cashDate ?? '',
      payload.fiiCashCr ?? '',
      payload.diiCashCr ?? '',
      payload.oiDate ?? '',
      payload.fiiIdxFut ?? '',
      payload.fiiStkFut ?? '',
      payload.fiiIdxOpt ?? '',
      payload.fiiStkOpt ?? '',
    ].join('|');
  }

  private async checkAndBroadcastFiiDii(forceRefresh = false): Promise<void> {
    try {
      const payload = await this.fetchFiiDii(forceRefresh);
      if (!payload?.ok) return;
      const key = this.getFiiSnapshotKey(payload);
      if (key && key !== this.lastBroadcastFiiKey) {
        this.lastBroadcastFiiKey = key;
        this.broadcast({ type: 'fii_dii', data: payload });
      }
    } catch {
      // Ignore transient FII/DII upstream refresh failure
    }
  }

  private broadcast(payload: unknown): void {
    if (this.browserClients.size === 0) return;
    const msg = JSON.stringify(payload);
    for (const client of this.browserClients) {
      if (client.readyState === WebSocket.OPEN) {
        client.send(msg);
      }
    }
  }

  private emitTick(tick: NormalizedTick): void {
    this.state.ticksThisSecond += 1;
    this.state.totalTicks += 1;
    this.state.lastTickAt = tick.ts;
    const seq = ++this.tickSeq;
    const seqTick: SequencedTick = { ...tick, seq };
    this.recentTicks.push(seqTick);
    if (this.recentTicks.length > 600) {
      this.recentTicks.shift();
    }
    if (tick.ltp > 0) {
      this.lastLtpMap.set(tick.instrumentKey, tick.ltp);
    }

    if (tick.role === 'spot' && tick.symbol) {
      const prev = this.state.latestSpot[tick.symbol] || { ltp: tick.ltp, ts: tick.ts };
      this.state.latestSpot[tick.symbol] = {
        ltp: tick.ltp,
        prevClose: tick.prevClose ?? prev.prevClose,
        high: tick.high ?? prev.high,
        low: tick.low ?? prev.low,
        open: tick.open ?? prev.open,
        ts: tick.ts,
      };
    } else if (tick.role === 'vix') {
      const prev = this.state.latestSpot.INDIAVIX || { ltp: tick.ltp, ts: tick.ts };
      this.state.latestSpot.INDIAVIX = {
        ltp: tick.ltp,
        prevClose: tick.prevClose ?? prev.prevClose,
        ts: tick.ts,
      };
    }

    this.broadcast(seqTick);
  }

  private async refreshSubscriptionsForSymbol(symbol: UnderlyingSymbol): Promise<void> {
    if (this.state.provider === 'public') {
      // Hot-switch without tearing down the polling timer
      void this.runPublicPollCycle();
      return;
    }
    if (this.upstreamWs && this.upstreamWs.readyState === WebSocket.OPEN) {
      try {
        await this.fetchOptionChain(symbol, undefined);
        return;
      } catch {
        // Fall through if incremental subscribe failed
      }
    }
    await this.startTickStream();
  }

  async startTickStream(): Promise<void> {
    if (!this.hasActiveBroker()) return;
    this.manualDisconnect = false;

    if (this.reconnectTimer) {
      clearTimeout(this.reconnectTimer);
      this.reconnectTimer = null;
    }
    if (this.publicPollTimer) {
      clearTimeout(this.publicPollTimer);
      this.publicPollTimer = null;
    }
    if (this.upstreamWs) {
      try {
        this.upstreamWs.removeAllListeners();
        this.upstreamWs.close(1000);
      } catch {
        // ignore
      }
      this.upstreamWs = null;
    }

    this.state.wsStatus = 'connecting';
    this.state.wsError = '';
    this.broadcast({ type: 'status', ...this.getPublicStatus() });

    if (this.state.provider === 'public') {
      await this.startPublicLiveFeed();
      return;
    }

    // Preload option chain strikes so we also subscribe to ATM CE/PE ticks immediately
    if (this.keyMetaMap.size === 0) {
      try {
        await this.fetchOptionChain(this.state.activeSymbol, undefined);
      } catch {
        // Proceed with index subscriptions even if option chain preload fails
      }
    }

    if (this.state.provider === 'upstox') {
      await this.connectUpstoxWebSocket();
    } else if (this.state.provider === 'dhan') {
      this.connectDhanWebSocket();
    }
  }

  private scheduleReconnect(): void {
    if (this.manualDisconnect || !this.hasActiveBroker()) return;
    if (this.reconnectTimer) return;
    this.reconnectTimer = setTimeout(() => {
      this.reconnectTimer = null;
      void this.startTickStream();
    }, 3000);
  }

  // =========================================================================
  // UPSTOX V3 PROTOBUF WEBSOCKET & REST (OPTION CHAIN + FII/DII)
  // =========================================================================

  private async upstoxGet(apiPath: string): Promise<any> {
    const controller = new AbortController();
    const timer = setTimeout(() => controller.abort(), UPSTREAM_TIMEOUT_MS);
    try {
      const res = await fetch(`https://api.upstox.com${apiPath}`, {
        method: 'GET',
        headers: {
          Authorization: `Bearer ${this.state.upstoxToken}`,
          Accept: 'application/json',
        },
        signal: controller.signal,
      });
      const json: any = await res.json().catch(() => ({}));
      if (!res.ok) {
        const msg = json?.errors?.[0]?.message || json?.message || `Upstox HTTP ${res.status}`;
        throw new Error(msg);
      }
      return json;
    } finally {
      clearTimeout(timer);
    }
  }

  private async connectUpstoxWebSocket(): Promise<void> {
    try {
      getUpstoxFeedResponseType();
      let wsUrl = 'wss://api.upstox.com/v3/feed/market-data-feed';
      let useBearerHeader = true;
      try {
        const authResp = await this.upstoxGet('/v3/feed/market-data-feed/authorize');
        if (authResp?.data?.authorized_redirect_uri) {
          const parsed = new URL(authResp.data.authorized_redirect_uri);
          if (parsed.protocol === 'wss:' && parsed.hostname.endsWith('upstox.com')) {
            wsUrl = parsed.toString();
            useBearerHeader = false;
          }
        }
      } catch {
        // Fallback to direct V3 endpoint with Authorization header
      }

      const ws = new WebSocket(
        wsUrl,
        useBearerHeader
          ? {
              headers: { Authorization: `Bearer ${this.state.upstoxToken}` },
              followRedirects: true,
            }
          : { followRedirects: true },
      );

      this.upstreamWs = ws;

      ws.on('open', () => {
        this.state.wsStatus = 'connected';
        this.state.wsError = '';
        const coreKeys = [
          ...ALL_SYMBOLS.map((s) => MARKET_META[s].upstoxKey),
          UPSTOX_INDIAVIX_KEY,
        ];
        const optionKeys = Array.from(this.keyMetaMap.keys()).slice(0, 80);
        const allKeys = Array.from(new Set([...coreKeys, ...optionKeys]));
        this.state.subscribedKeys = allKeys;

        const subPayload = {
          guid: crypto.randomUUID(),
          method: 'sub',
          data: {
            mode: 'full',
            instrumentKeys: allKeys,
          },
        };
        ws.send(Buffer.from(JSON.stringify(subPayload)));
        this.broadcast({ type: 'status', ...this.getPublicStatus() });
      });

      ws.on('message', (data: WebSocket.RawData) => {
        try {
          const buf = Buffer.isBuffer(data) ? data : Buffer.from(data as ArrayBuffer);
          const FeedResponse = getUpstoxFeedResponseType();
          const decoded = FeedResponse.decode(buf);
          const obj = FeedResponse.toObject(decoded, { longs: Number, enums: String, defaults: false });
          this.handleUpstoxFeedMessage(obj);
        } catch {
          // Ignore non-protobuf control messages
        }
      });

      ws.on('error', (err) => {
        this.state.wsStatus = 'error';
        this.state.wsError = err.message || 'Upstox WebSocket error';
        this.broadcast({ type: 'status', ...this.getPublicStatus() });
      });

      ws.on('close', (code) => {
        if (this.upstreamWs === ws) {
          this.upstreamWs = null;
          if (!this.manualDisconnect) {
            this.state.wsStatus = 'disconnected';
            if (code !== 1000 && !this.state.wsError) {
              this.state.wsError = `Upstox stream closed (${code})`;
            }
            this.broadcast({ type: 'status', ...this.getPublicStatus() });
            this.scheduleReconnect();
          }
        }
      });
    } catch (err: any) {
      this.state.wsStatus = 'error';
      this.state.wsError = err?.message || 'Failed to connect Upstox feed';
      this.broadcast({ type: 'status', ...this.getPublicStatus() });
      this.scheduleReconnect();
    }
  }

  private handleUpstoxFeedMessage(msg: any): void {
    const feeds = msg?.feeds;
    if (!feeds || typeof feeds !== 'object') return;
    const now = toNum(msg.currentTs) || Date.now();

    for (const [instrumentKey, feed] of Object.entries<any>(feeds)) {
      const mff = feed?.fullFeed?.marketFF;
      const iff = feed?.fullFeed?.indexFF;
      const flg = feed?.firstLevelWithGreeks;
      const ltpc = mff?.ltpc || iff?.ltpc || flg?.ltpc || feed?.ltpc;
      const ltp = toNum(ltpc?.ltp);
      if (ltp === undefined || ltp <= 0) continue;

      const ohlcArr = mff?.marketOHLC?.ohlc || iff?.marketOHLC?.ohlc || [];
      const dayBar = Array.isArray(ohlcArr)
        ? ohlcArr.find((b: any) => b.interval === '1d') || ohlcArr[0]
        : undefined;
      const greeks = mff?.optionGreeks || flg?.optionGreeks;
      const depth0 = mff?.marketLevel?.bidAskQuote?.[0] || flg?.firstDepth;

      let role: NormalizedTick['role'] = 'option';
      let symbol: UnderlyingSymbol | undefined;
      let strike: number | undefined;
      let side: 'CE' | 'PE' | undefined;

      if (instrumentKey === UPSTOX_INDIAVIX_KEY) {
        role = 'vix';
      } else {
        const matchedSym = ALL_SYMBOLS.find((s) => MARKET_META[s].upstoxKey === instrumentKey);
        if (matchedSym) {
          role = 'spot';
          symbol = matchedSym;
        } else {
          const meta = this.keyMetaMap.get(instrumentKey);
          if (meta) {
            role = 'option';
            symbol = meta.symbol;
            strike = meta.strike;
            side = meta.side;
          }
        }
      }

      this.emitTick({
        type: 'tick',
        provider: 'upstox',
        instrumentKey,
        role,
        symbol,
        strike,
        side,
        ltp: Number(ltp.toFixed(2)),
        prevClose: toNum(ltpc?.cp),
        open: toNum(dayBar?.open),
        high: toNum(dayBar?.high),
        low: toNum(dayBar?.low),
        ltq: toNum(ltpc?.ltq),
        ltt: toNum(ltpc?.ltt),
        volume: toNum(mff?.vtt ?? flg?.vtt),
        oi: toNum(mff?.oi ?? flg?.oi),
        iv: toNum(mff?.iv ?? flg?.iv),
        delta: toNum(greeks?.delta),
        gamma: toNum(greeks?.gamma),
        theta: toNum(greeks?.theta),
        vega: toNum(greeks?.vega),
        bid: toNum(depth0?.bidP),
        ask: toNum(depth0?.askP),
        ts: now,
      });
    }
  }

  private async fetchUpstoxOptionChain(symbol: UnderlyingSymbol, requestedExpiry?: string) {
    const instKey = MARKET_META[symbol].upstoxKey;
    let expiry = requestedExpiry && isValidIsoDate(requestedExpiry) ? requestedExpiry : '';
    let expiries: string[] = [];

    const contractsResp = await this.upstoxGet(
      `/v2/option/contract?instrument_key=${encodeURIComponent(instKey)}`,
    );
    const contracts: any[] = contractsResp?.data || [];
    const todayIso = new Date().toISOString().slice(0, 10);
    expiries = Array.from(
      new Set(
        contracts
          .map((c) => String(c.expiry || '').slice(0, 10))
          .filter((d) => isValidIsoDate(d) && d >= todayIso),
      ),
    ).sort();

    if (!expiry) {
      expiry = expiries[0] || todayIso;
    }

    const chainResp = await this.upstoxGet(
      `/v2/option/chain?instrument_key=${encodeURIComponent(instKey)}&expiry_date=${encodeURIComponent(expiry)}`,
    );
    const rows: any[] = chainResp?.data || [];
    if (!rows.length) {
      throw new Error(`Upstox returned empty option chain for ${symbol} (${expiry})`);
    }

    const spot = Number(rows[0]?.underlying_spot_price || 0);
    const filtered = rows
      .filter((r) => spot <= 0 || Math.abs(Number(r.strike_price) - spot) <= spot * 0.08)
      .sort((a, b) => Number(a.strike_price) - Number(b.strike_price));

    this.keyMetaMap.clear();
    const atmCandidates = [...filtered]
      .sort((a, b) => Math.abs(Number(a.strike_price) - spot) - Math.abs(Number(b.strike_price) - spot))
      .slice(0, 40);
    for (const r of atmCandidates) {
      const strike = Number(r.strike_price);
      if (r.call_options?.instrument_key) {
        this.keyMetaMap.set(String(r.call_options.instrument_key), { symbol, strike, side: 'CE', expiry });
      }
      if (r.put_options?.instrument_key) {
        this.keyMetaMap.set(String(r.put_options.instrument_key), { symbol, strike, side: 'PE', expiry });
      }
    }

    const strikes = filtered.map((r) => {
      const strike = Number(r.strike_price);
      const ce = r.call_options || {};
      const pe = r.put_options || {};
      const ceMd = ce.market_data || {};
      const peMd = pe.market_data || {};
      const ceGk = ce.option_greeks || {};
      const peGk = pe.option_greeks || {};

      const ceOi = Number(ceMd.oi || 0);
      const cePrevOi = Number(ceMd.prev_oi || 0);
      const peOi = Number(peMd.oi || 0);
      const pePrevOi = Number(peMd.prev_oi || 0);

      return {
        strike,
        callOI: Number((ceOi / 1e5).toFixed(3)),
        putOI: Number((peOi / 1e5).toFixed(3)),
        ceIV: Number(Number(ceGk.iv || 0).toFixed(2)),
        peIV: Number(Number(peGk.iv || 0).toFixed(2)),
        ceLTP: Number(Number(ceMd.ltp || 0).toFixed(2)),
        peLTP: Number(Number(peMd.ltp || 0).toFixed(2)),
        ceVol: Number(ceMd.volume || 0),
        peVol: Number(peMd.volume || 0),
        ceOiChg: Math.round(ceOi - cePrevOi),
        peOiChg: Math.round(peOi - pePrevOi),
        ceInstrumentKey: ce.instrument_key || null,
        peInstrumentKey: pe.instrument_key || null,
      };
    });

    const callOiLakhs = Number(strikes.reduce((a, r) => a + r.callOI, 0).toFixed(2));
    const putOiLakhs = Number(strikes.reduce((a, r) => a + r.putOI, 0).toFixed(2));
    const atm = strikes.reduce(
      (best, cur) => (Math.abs(cur.strike - spot) < Math.abs(best.strike - spot) ? cur : best),
      strikes[0],
    );
    const atmIvs = [atm?.ceIV, atm?.peIV].filter((v): v is number => Number(v) > 0);
    const dte = calcFractionalDte(expiry);

    this.state.activeSymbol = symbol;
    this.state.activeExpiry = expiry;

    // Resubscribe WS if already connected so ATM strike ticks start immediately
    if (this.upstreamWs && this.upstreamWs.readyState === WebSocket.OPEN) {
      const optionKeys = Array.from(this.keyMetaMap.keys()).slice(0, 80);
      if (optionKeys.length > 0) {
        this.state.subscribedKeys = Array.from(new Set([
          ...ALL_SYMBOLS.map((s) => MARKET_META[s].upstoxKey),
          UPSTOX_INDIAVIX_KEY,
          ...optionKeys,
        ]));
        this.upstreamWs.send(
          Buffer.from(
            JSON.stringify({
              guid: crypto.randomUUID(),
              method: 'sub',
              data: { mode: 'full', instrumentKeys: optionKeys },
            }),
          ),
        );
        this.broadcast({ type: 'status', ...this.getPublicStatus() });
      }
    }

    return {
      ok: true,
      symbol,
      type: 'Indices',
      source: 'Upstox Live Option Chain + Tick WS',
      expiry,
      expiries,
      timestamp: new Date().toLocaleString('en-IN', { timeZone: 'Asia/Kolkata' }) + ' IST',
      spot: Number(spot.toFixed(2)),
      dte,
      atmIV: atmIvs.length ? Number((atmIvs.reduce((a, b) => a + b, 0) / atmIvs.length).toFixed(2)) : null,
      pcr: callOiLakhs > 0 ? Number((putOiLakhs / callOiLakhs).toFixed(2)) : null,
      callOiLakhs,
      putOiLakhs,
      strikes,
      note: 'Live Upstox /v2/option/chain paired with Upstox V3 WebSocket tick-by-tick stream.',
    };
  }

  private async fetchUpstoxFiiDii() {
    const [fiiCash, diiCash, fiiIdxFut, fiiStkFut] = await Promise.allSettled([
      this.upstoxGet('/v2/market/fii?data_type=NSE_EQ%7CCASH&interval=1D'),
      this.upstoxGet('/v2/market/dii?data_type=NSE_EQ%7CCASH&interval=1D'),
      this.upstoxGet('/v2/market/fii?data_type=NSE_FO%7CINDEX_FUTURES&interval=1D'),
      this.upstoxGet('/v2/market/fii?data_type=NSE_FO%7CSTOCK_FUTURES&interval=1D'),
    ]);

    const pickLatest = (res: PromiseSettledResult<any>): any => {
      if (res.status !== 'fulfilled') return null;
      const d = res.value?.data;
      if (Array.isArray(d)) return d[d.length - 1] || d[0] || null;
      if (d && Array.isArray(d.data)) return d.data[d.data.length - 1] || d.data[0] || null;
      return d || null;
    };

    const fc = pickLatest(fiiCash);
    const dc = pickLatest(diiCash);
    const fif = pickLatest(fiiIdxFut);
    const fsf = pickLatest(fiiStkFut);

    const numOrNull = (v: unknown) => {
      const n = Number(v);
      return Number.isFinite(n) ? n : null;
    };

    const fiiCashCr = numOrNull(fc?.net_value ?? fc?.netValue ?? fc?.fii_net ?? (fc?.buy_value != null && fc?.sell_value != null ? Number(fc.buy_value) - Number(fc.sell_value) : null));
    const diiCashCr = numOrNull(dc?.net_value ?? dc?.netValue ?? dc?.dii_net ?? (dc?.buy_value != null && dc?.sell_value != null ? Number(dc.buy_value) - Number(dc.sell_value) : null));
    const fiiIdxNet = numOrNull(fif?.net_oi ?? fif?.net_contracts ?? (fif?.long_contracts != null && fif?.short_contracts != null ? Number(fif.long_contracts) - Number(fif.short_contracts) : null));
    const fiiStkNet = numOrNull(fsf?.net_oi ?? fsf?.net_contracts ?? (fsf?.long_contracts != null && fsf?.short_contracts != null ? Number(fsf.long_contracts) - Number(fsf.short_contracts) : null));

    const cashDate = String(fc?.date || dc?.date || new Date().toISOString().slice(0, 10));
    const oiDate = String(fif?.date || fsf?.date || cashDate);

    return {
      ok: fiiCashCr !== null || diiCashCr !== null || fiiIdxNet !== null,
      source: 'Upstox Market Info API (/v2/market/fii & /v2/market/dii)',
      cashDate,
      oiDate,
      fiiCashCr,
      diiCashCr,
      fiiBuyCr: numOrNull(fc?.buy_value ?? fc?.buyValue),
      fiiSellCr: numOrNull(fc?.sell_value ?? fc?.sellValue),
      diiBuyCr: numOrNull(dc?.buy_value ?? dc?.buyValue),
      diiSellCr: numOrNull(dc?.sell_value ?? dc?.sellValue),
      fiiIdxFut: fiiIdxNet,
      fiiStkFut: fiiStkNet,
      diiIdxFut: null,
      diiStkFut: null,
      participants: [],
      note: 'Fetched live via Upstox /v2/market/fii & /v2/market/dii endpoints.',
    };
  }

  // =========================================================================
  // DHANHQ V2 BINARY WEBSOCKET & OPTION CHAIN REST
  // =========================================================================

  private async dhanPost(apiPath: string, body: Record<string, unknown>): Promise<any> {
    const controller = new AbortController();
    const timer = setTimeout(() => controller.abort(), UPSTREAM_TIMEOUT_MS);
    try {
      const res = await fetch(`https://api.dhan.co${apiPath}`, {
        method: 'POST',
        headers: {
          'Content-Type': 'application/json',
          'client-id': this.state.dhanClientId,
          'access-token': this.state.dhanToken,
        },
        body: JSON.stringify(body),
        signal: controller.signal,
      });
      const json: any = await res.json().catch(() => ({}));
      if (!res.ok) {
        throw new Error(json?.errorMessage || json?.message || `Dhan HTTP ${res.status}`);
      }
      return json;
    } finally {
      clearTimeout(timer);
    }
  }

  private connectDhanWebSocket(): void {
    try {
      const url = `wss://api-feed.dhan.co?version=2&token=${encodeURIComponent(this.state.dhanToken)}&clientId=${encodeURIComponent(this.state.dhanClientId)}&authType=2`;
      const ws = new WebSocket(url);
      this.upstreamWs = ws;

      ws.on('open', () => {
        this.state.wsStatus = 'connected';
        this.state.wsError = '';

        const instruments: Array<{ ExchangeSegment: string; SecurityId: string }> = [
          ...ALL_SYMBOLS
            .map((s) => MARKET_META[s].dhanId)
            .filter((id): id is number => typeof id === 'number')
            .map((id) => ({ ExchangeSegment: 'IDX_I', SecurityId: String(id) })),
          { ExchangeSegment: 'IDX_I', SecurityId: String(DHAN_INDIAVIX_ID) },
        ];

        for (const key of Array.from(this.keyMetaMap.keys()).slice(0, 80)) {
          if (key.startsWith('NSE_FNO:')) {
            instruments.push({ ExchangeSegment: 'NSE_FNO', SecurityId: key.slice(8) });
          }
        }

        this.state.subscribedKeys = instruments.map((i) => `${i.ExchangeSegment}:${i.SecurityId}`);
        ws.send(
          JSON.stringify({
            RequestCode: 21,
            InstrumentCount: instruments.length,
            InstrumentList: instruments,
          }),
        );
        this.broadcast({ type: 'status', ...this.getPublicStatus() });
      });

      ws.on('message', (data: WebSocket.RawData) => {
        try {
          const buf = Buffer.isBuffer(data) ? data : Buffer.from(data as ArrayBuffer);
          this.parseDhanBinaryPacket(buf);
        } catch {
          // Ignore malformed packet
        }
      });

      ws.on('error', (err) => {
        this.state.wsStatus = 'error';
        this.state.wsError = err.message || 'Dhan WebSocket error';
        this.broadcast({ type: 'status', ...this.getPublicStatus() });
      });

      ws.on('close', (code) => {
        if (this.upstreamWs === ws) {
          this.upstreamWs = null;
          if (!this.manualDisconnect) {
            this.state.wsStatus = 'disconnected';
            if (code !== 1000 && !this.state.wsError) {
              this.state.wsError = `Dhan stream closed (${code})`;
            }
            this.broadcast({ type: 'status', ...this.getPublicStatus() });
            this.scheduleReconnect();
          }
        }
      });
    } catch (err: any) {
      this.state.wsStatus = 'error';
      this.state.wsError = err?.message || 'Failed to connect Dhan feed';
      this.broadcast({ type: 'status', ...this.getPublicStatus() });
      this.scheduleReconnect();
    }
  }

  private parseDhanBinaryPacket(buf: Buffer): void {
    if (buf.length < 8) return;
    let offset = 0;

    while (offset + 8 <= buf.length) {
      const code = buf.readUInt8(offset);
      const msgLen = buf.readUInt16LE(offset + 1);
      const seg = buf.readUInt8(offset + 3);
      const secId = buf.readUInt32LE(offset + 4);
      const packetEnd = msgLen >= 8 && offset + msgLen <= buf.length ? offset + msgLen : buf.length;

      let role: NormalizedTick['role'] = 'option';
      let symbol: UnderlyingSymbol | undefined;
      let strike: number | undefined;
      let side: 'CE' | 'PE' | undefined;

      // IDX_I ExchangeSegment enum in Dhan binary header is 0
      if (seg === 0) {
        if (secId === DHAN_INDIAVIX_ID) {
          role = 'vix';
        } else {
          const matchedSym = ALL_SYMBOLS.find((s) => MARKET_META[s].dhanId === secId);
          if (matchedSym) {
            role = 'spot';
            symbol = matchedSym;
          }
        }
      } else {
        const meta = this.keyMetaMap.get(`NSE_FNO:${secId}`);
        if (meta) {
          role = 'option';
          symbol = meta.symbol;
          strike = meta.strike;
          side = meta.side;
        }
      }

      const instrumentKey = seg === 0 ? `IDX_I:${secId}` : `NSE_FNO:${secId}`;
      const p = offset + 8;

      if (code === 2 && packetEnd >= p + 8) {
        // Ticker Packet: LTP (float32), LTT (int32)
        const ltp = buf.readFloatLE(p);
        const ltt = buf.readInt32LE(p + 4);
        if (ltp > 0) {
          this.emitTick({
            type: 'tick',
            provider: 'dhan',
            instrumentKey,
            role,
            symbol,
            strike,
            side,
            ltp: Number(ltp.toFixed(2)),
            ltt,
            ts: Date.now(),
          });
        }
      } else if (code === 5 && packetEnd >= p + 4) {
        // Standalone OI Data Packet (int32LE)
        const oi = buf.readUInt32LE(p);
        const lastLtp = this.lastLtpMap.get(instrumentKey) || 0;
        if (oi >= 0) {
          this.emitTick({
            type: 'tick',
            provider: 'dhan',
            instrumentKey,
            role,
            symbol,
            strike,
            side,
            ltp: lastLtp,
            oi,
            ts: Date.now(),
          });
        }
      } else if ((code === 4 || code === 8) && packetEnd >= p + 54) {
        // Quote (4) / Full Packet (8): bytes 8..61 + 5x20 depth
        const ltp = buf.readFloatLE(p);
        const ltq = buf.readInt16LE(p + 4);
        const ltt = buf.readInt32LE(p + 6);
        const vol = buf.readUInt32LE(p + 14);
        const oi = code === 8 && packetEnd >= p + 30 ? buf.readUInt32LE(p + 26) : undefined;
        const open = packetEnd >= p + 42 ? buf.readFloatLE(p + 38) : undefined;
        const close = packetEnd >= p + 46 ? buf.readFloatLE(p + 42) : undefined;
        const high = packetEnd >= p + 50 ? buf.readFloatLE(p + 46) : undefined;
        const low = packetEnd >= p + 54 ? buf.readFloatLE(p + 50) : undefined;
        const bid = code === 8 && packetEnd >= p + 74 ? buf.readFloatLE(p + 66) : undefined;
        const ask = code === 8 && packetEnd >= p + 74 ? buf.readFloatLE(p + 70) : undefined;
        if (ltp > 0) {
          this.emitTick({
            type: 'tick',
            provider: 'dhan',
            instrumentKey,
            role,
            symbol,
            strike,
            side,
            ltp: Number(ltp.toFixed(2)),
            prevClose: close && close > 0 ? Number(close.toFixed(2)) : undefined,
            open: open && open > 0 ? Number(open.toFixed(2)) : undefined,
            high: high && high > 0 ? Number(high.toFixed(2)) : undefined,
            low: low && low > 0 ? Number(low.toFixed(2)) : undefined,
            ltq,
            ltt,
            volume: vol,
            oi: oi !== undefined && oi >= 0 ? oi : undefined,
            bid: bid && bid > 0 ? Number(bid.toFixed(2)) : undefined,
            ask: ask && ask > 0 ? Number(ask.toFixed(2)) : undefined,
            ts: Date.now(),
          });
        }
      } else if (code === 50) {
        this.state.wsError = 'Dhan feed sent disconnect packet (check token/clientId)';
      }

      if (packetEnd <= offset) break;
      offset = packetEnd;
    }
  }

  private async fetchDhanOptionChain(symbol: UnderlyingSymbol, requestedExpiry?: string) {
    const scripId = MARKET_META[symbol].dhanId;
    if (!scripId) {
      throw new Error(`Dhan option chain does not support ${symbol}`);
    }
    const expResp = await this.dhanPost('/v2/optionchain/expirylist', {
      UnderlyingScrip: scripId,
      UnderlyingSeg: 'IDX_I',
    });
    const expiries: string[] = (expResp?.data || []).filter((d: unknown) => typeof d === 'string').sort();
    const todayIso = new Date().toISOString().slice(0, 10);
    const expiry = requestedExpiry && isValidIsoDate(requestedExpiry)
      ? requestedExpiry
      : expiries.find((d) => d >= todayIso) || expiries[0] || todayIso;

    const ocResp = await this.dhanPost('/v2/optionchain', {
      UnderlyingScrip: scripId,
      UnderlyingSeg: 'IDX_I',
      Expiry: expiry,
    });
    const data = ocResp?.data || {};
    const spot = Number(data.last_price || 0);
    const ocMap: Record<string, any> = data.oc || {};
    const entries = Object.entries(ocMap)
      .map(([k, v]) => ({ strike: Number(k), ...v }))
      .filter((r) => Number.isFinite(r.strike) && (spot <= 0 || Math.abs(r.strike - spot) <= spot * 0.08))
      .sort((a, b) => a.strike - b.strike);

    if (!entries.length) {
      throw new Error(`Dhan returned empty option chain for ${symbol} (${expiry})`);
    }

    this.keyMetaMap.clear();
    const atmDhan = [...entries]
      .sort((a, b) => Math.abs(a.strike - spot) - Math.abs(b.strike - spot))
      .slice(0, 40);
    for (const r of atmDhan) {
      if (r.ce?.security_id) {
        this.keyMetaMap.set(`NSE_FNO:${r.ce.security_id}`, { symbol, strike: r.strike, side: 'CE', expiry });
      }
      if (r.pe?.security_id) {
        this.keyMetaMap.set(`NSE_FNO:${r.pe.security_id}`, { symbol, strike: r.strike, side: 'PE', expiry });
      }
    }

    const strikes = entries.map((r) => {
      const ce = r.ce || {};
      const pe = r.pe || {};
      const ceOi = Number(ce.oi || 0);
      const cePrevOi = Number(ce.previous_oi || 0);
      const peOi = Number(pe.oi || 0);
      const pePrevOi = Number(pe.previous_oi || 0);

      return {
        strike: r.strike,
        callOI: Number((ceOi / 1e5).toFixed(3)),
        putOI: Number((peOi / 1e5).toFixed(3)),
        ceIV: Number(Number(ce.implied_volatility || 0).toFixed(2)),
        peIV: Number(Number(pe.implied_volatility || 0).toFixed(2)),
        ceLTP: Number(Number(ce.last_price || 0).toFixed(2)),
        peLTP: Number(Number(pe.last_price || 0).toFixed(2)),
        ceVol: Number(ce.volume || 0),
        peVol: Number(pe.volume || 0),
        ceOiChg: Math.round(ceOi - cePrevOi),
        peOiChg: Math.round(peOi - pePrevOi),
      };
    });

    const callOiLakhs = Number(strikes.reduce((a, r) => a + r.callOI, 0).toFixed(2));
    const putOiLakhs = Number(strikes.reduce((a, r) => a + r.putOI, 0).toFixed(2));
    const atm = strikes.reduce(
      (best, cur) => (Math.abs(cur.strike - spot) < Math.abs(best.strike - spot) ? cur : best),
      strikes[0],
    );
    const atmIvs = [atm?.ceIV, atm?.peIV].filter((v): v is number => Number(v) > 0);
    const dte = calcFractionalDte(expiry);

    this.state.activeSymbol = symbol;
    this.state.activeExpiry = expiry;

    if (this.upstreamWs && this.upstreamWs.readyState === WebSocket.OPEN) {
      const optionInstruments: Array<{ ExchangeSegment: string; SecurityId: string }> = [];
      for (const key of Array.from(this.keyMetaMap.keys()).slice(0, 80)) {
        if (key.startsWith('NSE_FNO:')) {
          optionInstruments.push({ ExchangeSegment: 'NSE_FNO', SecurityId: key.slice(8) });
        }
      }
      if (optionInstruments.length > 0) {
        this.state.subscribedKeys = [
          ...ALL_SYMBOLS
            .map((s) => MARKET_META[s].dhanId)
            .filter((id): id is number => typeof id === 'number')
            .map((id) => `IDX_I:${id}`),
          `IDX_I:${DHAN_INDIAVIX_ID}`,
          ...optionInstruments.map((i) => `${i.ExchangeSegment}:${i.SecurityId}`),
        ];
        this.upstreamWs.send(
          JSON.stringify({
            RequestCode: 21,
            InstrumentCount: optionInstruments.length,
            InstrumentList: optionInstruments,
          }),
        );
        this.broadcast({ type: 'status', ...this.getPublicStatus() });
      }
    }

    return {
      ok: true,
      symbol,
      type: 'Indices',
      source: 'DhanHQ v2 Live Option Chain + Binary Tick WS',
      expiry,
      expiries,
      timestamp: new Date().toLocaleString('en-IN', { timeZone: 'Asia/Kolkata' }) + ' IST',
      spot: Number(spot.toFixed(2)),
      dte,
      atmIV: atmIvs.length ? Number((atmIvs.reduce((a, b) => a + b, 0) / atmIvs.length).toFixed(2)) : null,
      pcr: callOiLakhs > 0 ? Number((putOiLakhs / callOiLakhs).toFixed(2)) : null,
      callOiLakhs,
      putOiLakhs,
      strikes,
      note: 'Live DhanHQ /v2/optionchain paired with DhanHQ v2 binary tick-by-tick WebSocket.',
    };
  }

  // =========================================================================
  // PUBLIC LIVE FEED (GROWW NSE OPTION CHAIN / FUTURES / 1M CHARTS + YAHOO)
  // =========================================================================

  private async fetchJsonPublic(url: string, timeoutMs = 8000): Promise<any> {
    const controller = new AbortController();
    const timer = setTimeout(() => controller.abort(), timeoutMs);
    try {
      const res = await fetch(url, {
        method: 'GET',
        headers: PUBLIC_FETCH_HEADERS,
        signal: controller.signal,
      });
      if (!res.ok) throw new Error(`HTTP ${res.status}`);
      return await res.json();
    } finally {
      clearTimeout(timer);
    }
  }

  private async fetchTextPublic(url: string, timeoutMs = 9000): Promise<string> {
    const controller = new AbortController();
    const timer = setTimeout(() => controller.abort(), timeoutMs);
    try {
      const res = await fetch(url, {
        method: 'GET',
        headers: {
          ...PUBLIC_FETCH_HEADERS,
          Accept: 'text/html,application/xhtml+xml,application/json,*/*',
        },
        signal: controller.signal,
      });
      if (!res.ok) throw new Error(`HTTP ${res.status}`);
      return await res.text();
    } finally {
      clearTimeout(timer);
    }
  }

  private async fetchPublicFiiDii(forceRefresh = false) {
    if (!forceRefresh && this.publicFiiDiiCache && Date.now() < this.publicFiiDiiCache.expiresAt) {
      return this.publicFiiDiiCache.payload;
    }

    const [scanxRes, mcRes, upstoxWebRes] = await Promise.allSettled([
      this.fetchTextPublic('https://scanx.trade/insight/fii-dii-data', 9000),
      this.fetchTextPublic('https://www.moneycontrol.com/stocks/marketstats/fii_dii_activity/index.php', 9000),
      this.fetchTextPublic('https://upstox.com/fii-dii-data/', 9000),
    ]);

    type HistRow = {
      date: string;
      fiiCashCr: number | null;
      diiCashCr: number | null;
      fiiBuyCr: number | null;
      fiiSellCr: number | null;
      diiBuyCr: number | null;
      diiSellCr: number | null;
      fiiIdxFut?: number | null;
      fiiStkFut?: number | null;
      fiiIdxOpt?: number | null;
      fiiStkOpt?: number | null;
    };

    const byDate = new Map<string, HistRow>();
    const upsertDate = (dateStr: string): HistRow => {
      let row = byDate.get(dateStr);
      if (!row) {
        row = {
          date: dateStr,
          fiiCashCr: null,
          diiCashCr: null,
          fiiBuyCr: null,
          fiiSellCr: null,
          diiBuyCr: null,
          diiSellCr: null,
        };
        byDate.set(dateStr, row);
      }
      return row;
    };

    let scanxCashDate: string | null = null;
    let mcCashDate: string | null = null;
    let mcOiDate: string | null = null;
    let upstoxCashDate: string | null = null;

    let fiiIdxFut: number | null = null;
    let fiiStkFut: number | null = null;
    let fiiIdxOpt: number | null = null;
    let fiiStkOpt: number | null = null;

    // 1. Dhan ScanX (freshest same-day Cash Buy/Sell/Net + 22d daily history)
    if (scanxRes.status === 'fulfilled') {
      try {
        const ngMatch = scanxRes.value.match(/<script id="ng-state"[^>]*>([\s\S]*?)<\/script>/);
        if (ngMatch) {
          const ngObj = JSON.parse(ngMatch[1]);
          const fiiEntry: any = Object.values(ngObj).find(
            (v: any) => v?.b?.data && Array.isArray(v.b.data.DII) && Array.isArray(v.b.data['FII/FPI']),
          );
          const d = fiiEntry?.b?.data;
          if (d) {
            const fiiDaily: any[] = d['FII/FPI'] || [];
            const diiDaily: any[] = d.DII || [];
            for (const r of fiiDaily) {
              if (!isValidIsoDate(r?.date)) continue;
              const row = upsertDate(r.date);
              row.fiiBuyCr = parseCommaNum(r.buy);
              row.fiiSellCr = parseCommaNum(r.sell);
              row.fiiCashCr = parseCommaNum(r.net);
            }
            for (const r of diiDaily) {
              if (!isValidIsoDate(r?.date)) continue;
              const row = upsertDate(r.date);
              row.diiBuyCr = parseCommaNum(r.buy);
              row.diiSellCr = parseCommaNum(r.sell);
              row.diiCashCr = parseCommaNum(r.net);
            }
            const latestFii = d.LATEST?.DAILY?.['FII/FPI']?.[0] || fiiDaily[0];
            const latestDii = d.LATEST?.DAILY?.DII?.[0] || diiDaily[0];
            if (isValidIsoDate(latestFii?.date)) {
              scanxCashDate = latestFii.date;
              const row = upsertDate(latestFii.date);
              row.fiiBuyCr = parseCommaNum(latestFii.buy) ?? row.fiiBuyCr;
              row.fiiSellCr = parseCommaNum(latestFii.sell) ?? row.fiiSellCr;
              row.fiiCashCr = parseCommaNum(latestFii.net) ?? row.fiiCashCr;
            }
            if (isValidIsoDate(latestDii?.date)) {
              const row = upsertDate(latestDii.date);
              row.diiBuyCr = parseCommaNum(latestDii.buy) ?? row.diiBuyCr;
              row.diiSellCr = parseCommaNum(latestDii.sell) ?? row.diiSellCr;
              row.diiCashCr = parseCommaNum(latestDii.net) ?? row.diiCashCr;
            }
          }
        }
      } catch {
        // Ignore ScanX parse error
      }
    }

    // 2. Moneycontrol (FII Derivatives Index/Stock Futures & Options + Cash fallback)
    if (mcRes.status === 'fulfilled') {
      try {
        const nextMatch = mcRes.value.match(/<script id="__NEXT_DATA__"[^>]*>([\s\S]*?)<\/script>/);
        if (nextMatch) {
          const mcJson = JSON.parse(nextMatch[1]);
          const mcRows: any[] = mcJson?.props?.pageProps?.FiiDiiData?.fiiDiiData || [];
          for (const r of mcRows) {
            if (!isValidIsoDate(r?.date)) continue;
            const row = upsertDate(r.date);
            if (row.fiiCashCr === null) row.fiiCashCr = parseCommaNum(r.fiiCM);
            if (row.diiCashCr === null) row.diiCashCr = parseCommaNum(r.diiCM);
            row.fiiIdxFut = parseCommaNum(r.fiiIdxFut);
            row.fiiStkFut = parseCommaNum(r.fiiStkFut);
            row.fiiIdxOpt = parseCommaNum(r.fiiIdxOpt);
            row.fiiStkOpt = parseCommaNum(r.fiiStkOpt);
          }
          const latestMc = mcRows.find((r) => isValidIsoDate(r?.date));
          if (latestMc) {
            mcCashDate = latestMc.date;
            mcOiDate = latestMc.date;
            fiiIdxFut = parseCommaNum(latestMc.fiiIdxFut);
            fiiStkFut = parseCommaNum(latestMc.fiiStkFut);
            fiiIdxOpt = parseCommaNum(latestMc.fiiIdxOpt);
            fiiStkOpt = parseCommaNum(latestMc.fiiStkOpt);
          }
        }
      } catch {
        // Ignore Moneycontrol parse error
      }
    }

    // 3. Upstox public FII/DII page fallback for Cash Buy/Sell/Net
    if (upstoxWebRes.status === 'fulfilled') {
      try {
        const html = upstoxWebRes.value.replace(/\\"/g, '"');
        const eqMatch = html.match(/"equityData":(\[\{[\s\S]*?\}\])/);
        if (eqMatch) {
          const eqRows: any[] = JSON.parse(eqMatch[1]);
          for (const r of eqRows) {
            if (!isValidIsoDate(r?.date)) continue;
            const row = upsertDate(r.date);
            if (row.fiiCashCr === null) row.fiiCashCr = parseCommaNum(r.netFii);
            if (row.diiCashCr === null) row.diiCashCr = parseCommaNum(r.netDii);
            if (row.fiiBuyCr === null) row.fiiBuyCr = parseCommaNum(r.totalBuyValueFii);
            if (row.fiiSellCr === null) row.fiiSellCr = parseCommaNum(r.totalSellValueFii);
            if (row.diiBuyCr === null) row.diiBuyCr = parseCommaNum(r.totalBuyValueDii);
            if (row.diiSellCr === null) row.diiSellCr = parseCommaNum(r.totalSellValueDii);
          }
          if (isValidIsoDate(eqRows[0]?.date)) upstoxCashDate = eqRows[0].date;
        }
      } catch {
        // Ignore Upstox web parse error
      }
    }

    const sortedDesc = Array.from(byDate.values())
      .filter((r) => r.fiiCashCr !== null || r.diiCashCr !== null)
      .sort((a, b) => b.date.localeCompare(a.date));

    const latestCash = sortedDesc[0] || null;
    if (!latestCash) {
      if (this.lastGoodFiiDii) {
        return { ...this.lastGoodFiiDii, stale: true, note: `${this.lastGoodFiiDii.note} (Serving last verified exchange snapshot during temporary upstream blip.)` };
      }
      throw new Error('Live FII/DII sources temporarily unreachable');
    }

    const sourcesUsed: string[] = [];
    if (scanxCashDate) sourcesUsed.push('Dhan ScanX');
    if (mcCashDate || mcOiDate) sourcesUsed.push('Moneycontrol');
    if (!scanxCashDate && upstoxCashDate) sourcesUsed.push('Upstox');

    const history = sortedDesc.slice(0, 12).reverse();
    const payload = {
      ok: true,
      source: `Live Public FII/DII (${sourcesUsed.join(' + ') || 'Market Feed'})`,
      cashDate: latestCash.date,
      oiDate: mcOiDate || latestCash.date,
      fnoUnit: fiiIdxFut !== null || fiiStkFut !== null ? 'Cr' : 'contracts',
      fiiCashCr: latestCash.fiiCashCr,
      diiCashCr: latestCash.diiCashCr,
      fiiBuyCr: latestCash.fiiBuyCr,
      fiiSellCr: latestCash.fiiSellCr,
      diiBuyCr: latestCash.diiBuyCr,
      diiSellCr: latestCash.diiSellCr,
      fiiIdxFut,
      fiiStkFut,
      fiiIdxOpt,
      fiiStkOpt,
      diiIdxFut: null as number | null,
      diiStkFut: null as number | null,
      history,
      participants: [],
      note: `Live FII/FPI & DII Cash (${latestCash.date}) + F&O segment flows (${mcOiDate || latestCash.date}) in ₹ Cr via ${sourcesUsed.join(' & ')}.`,
    };

    this.lastGoodFiiDii = payload;
    this.publicFiiDiiCache = {
      expiresAt: Date.now() + 90_000,
      payload,
    };
    return payload;
  }

  private async fetchGrowwChartSpotMeta(symbol: UnderlyingSymbol) {
    const meta = MARKET_META[symbol];
    const url = `https://groww.in/v1/api/charting_service/v2/chart/exchange/${meta.chartExchange}/segment/CASH/${encodeURIComponent(meta.chartSymbol)}/daily?intervalInMinutes=1`;
    const json = await this.fetchJsonPublic(url, 6000);
    const candles: any[] = (json?.candles || []).filter((c: any) => Array.isArray(c) && c.length >= 5 && Number(c[4]) > 0);
    if (!candles.length) return null;
    const first = candles[0];
    const last = candles[candles.length - 1];
    let high = -Infinity;
    let low = Infinity;
    for (const c of candles) {
      const h = Number(c[2]);
      const l = Number(c[3]);
      if (h > high) high = h;
      if (l > 0 && l < low) low = l;
    }
    const ltp = Number(last[4]);
    if (!(ltp > 0)) return null;
    return {
      ltp: Number(ltp.toFixed(2)),
      prevClose: undefined as number | undefined,
      open: Number(first[1]) > 0 ? Number(Number(first[1]).toFixed(2)) : undefined,
      high: Number.isFinite(high) ? Number(high.toFixed(2)) : undefined,
      low: Number.isFinite(low) ? Number(low.toFixed(2)) : undefined,
      ts: (Number(last[0]) || Math.floor(Date.now() / 1000)) * 1000,
    };
  }

  private async fetchYahooSpotMeta(symbolKey: UnderlyingSymbol | 'INDIAVIX') {
    const sym = symbolKey === 'INDIAVIX' ? YAHOO_INDIAVIX_SYMBOL : MARKET_META[symbolKey].yahooSymbol;
    if (sym) {
      try {
        const json = await this.fetchJsonPublic(
          `https://query1.finance.yahoo.com/v8/finance/chart/${sym}?interval=1m&range=1d`,
          6000,
        );
        const result = json?.chart?.result?.[0];
        const meta = result?.meta || {};
        const ltp = Number(meta.regularMarketPrice || 0);
        if (ltp > 0) {
          const openVal = Number(meta.regularMarketOpen || 0)
            || Number(result?.indicators?.quote?.[0]?.open?.find((x: unknown) => typeof x === 'number' && x > 0) || 0)
            || undefined;
          return {
            ltp: Number(ltp.toFixed(2)),
            prevClose: Number(meta.chartPreviousClose || meta.previousClose || 0) || undefined,
            open: openVal ? Number(openVal.toFixed(2)) : undefined,
            high: Number(meta.regularMarketDayHigh || 0) || undefined,
            low: Number(meta.regularMarketDayLow || 0) || undefined,
            ts: (Number(meta.regularMarketTime) || Math.floor(Date.now() / 1000)) * 1000,
          };
        }
      } catch {
        // Fall through to Groww spot chart fallback
      }
    }
    if (symbolKey !== 'INDIAVIX') {
      return await this.fetchGrowwChartSpotMeta(symbolKey);
    }
    return null;
  }

  private async fetchPublicOptionChain(symbol: UnderlyingSymbol, requestedExpiry?: string) {
    const meta = MARKET_META[symbol];
    const slug = meta.growwChainSlug;
    const expParam = requestedExpiry && isValidIsoDate(requestedExpiry) ? `?expiry=${encodeURIComponent(requestedExpiry)}` : '';
    const [chainRes, spotRes, vixRes] = await Promise.allSettled([
      this.fetchJsonPublic(`https://groww.in/v1/api/option_chain_service/v1/option_chain/${slug}${expParam}`, 9000),
      this.fetchYahooSpotMeta(symbol),
      this.fetchYahooSpotMeta('INDIAVIX'),
    ]);

    if (chainRes.status !== 'fulfilled') {
      throw new Error(`Public option chain fetch failed: ${(chainRes.reason as Error)?.message || 'error'}`);
    }
    const oc = chainRes.value?.optionChain;
    const rows: any[] = oc?.optionChains || [];
    if (!rows.length) {
      throw new Error(`Public feed returned empty option chain for ${symbol}`);
    }

    const expiries: string[] = (oc?.expiryDetailsDto?.expiryDates || []).filter((d: unknown) => typeof d === 'string').sort();
    const expiry = String(oc?.expiryDetailsDto?.currentExpiry || requestedExpiry || expiries[0] || new Date().toISOString().slice(0, 10));
    const futSlug = getGrowwFuturesSlug(symbol, expiries);
    let futuresPrice: number | null = null;
    try {
      const futJson = await this.fetchJsonPublic(
        `https://groww.in/v1/api/stocks_fo_data/v1/tr_live_prices/exchange/${meta.exchange}/segment/FNO/${encodeURIComponent(futSlug)}/latest`,
        4500,
      );
      if (Number(futJson?.ltp) > 0) futuresPrice = Number(Number(futJson.ltp).toFixed(2));
    } catch {
      // Optional futures quote
    }

    let spot = spotRes.status === 'fulfilled' && spotRes.value?.ltp ? spotRes.value.ltp : 0;
    if (!(spot > 0)) {
      const validParity = rows
        .filter((r) => r.callOption?.ltp > 0 && r.putOption?.ltp > 0)
        .sort((a, b) => Math.abs((a.callOption.ltp || 0) - (a.putOption.ltp || 0)) - Math.abs((b.callOption.ltp || 0) - (b.putOption.ltp || 0)));
      if (validParity.length) {
        const best = validParity[0];
        spot = Number(best.strikePrice) / 100 + (Number(best.callOption.ltp) - Number(best.putOption.ltp));
      } else if (futuresPrice && futuresPrice > 0) {
        spot = futuresPrice;
      } else {
        const sortedAll = [...rows].sort((a, b) => Number(a.strikePrice) - Number(b.strikePrice));
        const midRow = sortedAll[Math.floor(sortedAll.length / 2)];
        if (midRow) spot = Number(midRow.strikePrice) / 100;
      }
    }

    const dte = calcFractionalDte(expiry);
    let filtered = rows
      .filter((r) => spot <= 0 || Math.abs(Number(r.strikePrice) / 100 - spot) <= spot * 0.08)
      .sort((a, b) => Number(a.strikePrice) - Number(b.strikePrice));
    if (filtered.length < 7 && rows.length > 0 && spot > 0) {
      filtered = [...rows]
        .sort((a, b) => Math.abs(Number(a.strikePrice) / 100 - spot) - Math.abs(Number(b.strikePrice) / 100 - spot))
        .slice(0, 15)
        .sort((a, b) => Number(a.strikePrice) - Number(b.strikePrice));
    }

    const strikes = filtered.map((r) => {
      const strike = Number(r.strikePrice) / 100;
      const ce = r.callOption || {};
      const pe = r.putOption || {};
      const ceLtp = Number(ce.ltp || 0);
      const peLtp = Number(pe.ltp || 0);
      const ceOi = Number(ce.openInterest || 0);
      const cePrevOi = Number(ce.prevOpenInterest || 0);
      const peOi = Number(pe.openInterest || 0);
      const pePrevOi = Number(pe.prevOpenInterest || 0);

      return {
        strike,
        callOI: Number((ceOi / 1e5).toFixed(3)),
        putOI: Number((peOi / 1e5).toFixed(3)),
        ceIV: solveImpliedVol(spot, strike, dte, ceLtp, true, symbol),
        peIV: solveImpliedVol(spot, strike, dte, peLtp, false, symbol),
        ceLTP: Number(ceLtp.toFixed(2)),
        peLTP: Number(peLtp.toFixed(2)),
        ceVol: Number(ce.volume || 0),
        peVol: Number(pe.volume || 0),
        ceOiChg: Math.round(ceOi - cePrevOi),
        peOiChg: Math.round(peOi - pePrevOi),
        ceContractId: ce.growwContractId || null,
        peContractId: pe.growwContractId || null,
      };
    });

    const callOiLakhs = Number(strikes.reduce((a, r) => a + r.callOI, 0).toFixed(2));
    const putOiLakhs = Number(strikes.reduce((a, r) => a + r.putOI, 0).toFixed(2));
    const atm = strikes.length
      ? strikes.reduce((best, cur) => (Math.abs(cur.strike - spot) < Math.abs(best.strike - spot) ? cur : best), strikes[0])
      : undefined;
    const atmIvs = [atm?.ceIV, atm?.peIV].filter((v): v is number => Number(v) > 0);
    const vix = vixRes.status === 'fulfilled' && vixRes.value?.ltp ? vixRes.value.ltp : null;

    this.state.activeSymbol = symbol;
    this.state.activeExpiry = expiry;

    return {
      ok: true,
      symbol,
      type: 'Indices',
      source: `Live Public API (Groww ${meta.exchange} F&O + ${meta.yahooSymbol ? 'Yahoo/Groww' : 'Groww'} Spot)`,
      expiry,
      expiries,
      timestamp: new Date().toLocaleString('en-IN', { timeZone: 'Asia/Kolkata' }) + ' IST',
      spot: Number(spot.toFixed(2)),
      futures: futuresPrice,
      vix,
      dte,
      atmIV: atmIvs.length ? Number((atmIvs.reduce((a, b) => a + b, 0) / atmIvs.length).toFixed(2)) : null,
      pcr: callOiLakhs > 0 ? Number((putOiLakhs / callOiLakhs).toFixed(2)) : null,
      callOiLakhs,
      putOiLakhs,
      strikes,
      note: `Real-time ${meta.exchange} Option Chain & Futures via Groww public feed paired with live Spot/VIX.`,
    };
  }

  async fetchIntradayCandles(symbolRaw: string, contractId?: string) {
    const symbol = normalizeSymbol(symbolRaw);
    const cacheKey = `${symbol}:${contractId || 'SPOT'}`;
    const cached = this.intradayCache.get(cacheKey);
    if (cached && Date.now() < cached.expiresAt) {
      return cached.payload;
    }

    return await this.coalesce(`intraday:${cacheKey}`, async () => {
      const meta = MARKET_META[symbol];
      const fmtTime = (tsMs: number) => new Date(tsMs).toLocaleTimeString('en-IN', {
        timeZone: 'Asia/Kolkata', hour12: false, hour: '2-digit', minute: '2-digit', second: '2-digit',
      });

      if (contractId && /^[A-Z0-9_-]{6,40}$/i.test(contractId)) {
        const fnoExchange = inferFnoExchange(symbol, contractId);
        const url = `https://groww.in/v1/api/stocks_fo_data/v1/charting_service/delayed/chart/exchange/${fnoExchange}/segment/FNO/${encodeURIComponent(contractId)}/daily?intervalInMinutes=1`;
        const json = await this.fetchJsonPublic(url, 8000);
        const raw: any[] = json?.candles || [];
        const candles = raw
          .filter((c) => Array.isArray(c) && c.length >= 5 && Number(c[4]) > 0)
          .map((c) => {
            const ts = Number(c[0]) * 1000;
            return {
              ts,
              t: fmtTime(ts),
              o: Number(Number(c[1]).toFixed(2)),
              h: Number(Number(c[2]).toFixed(2)),
              l: Number(Number(c[3]).toFixed(2)),
              c: Number(Number(c[4]).toFixed(2)),
              v: Number(c[5]) || 0,
            };
          });
        const payload = { ok: true, symbol, contractId, interval: '1m', source: `Groww ${fnoExchange} FNO 1m Chart`, candles };
        this.intradayCache.set(cacheKey, { expiresAt: Date.now() + 2500, payload });
        return payload;
      }

      const [growwRes, yahooRes] = await Promise.allSettled([
        this.fetchJsonPublic(
          `https://groww.in/v1/api/charting_service/v2/chart/exchange/${meta.chartExchange}/segment/CASH/${encodeURIComponent(meta.chartSymbol)}/daily?intervalInMinutes=1`,
          8000,
        ),
        meta.yahooSymbol
          ? this.fetchJsonPublic(`https://query1.finance.yahoo.com/v8/finance/chart/${meta.yahooSymbol}?interval=1m&range=1d`, 8000)
          : Promise.resolve(null),
      ]);

      let candles: Array<{ ts: number; t: string; o: number; h: number; l: number; c: number; v: number }> = [];
      if (growwRes.status === 'fulfilled' && Array.isArray(growwRes.value?.candles)) {
        candles = growwRes.value.candles
          .filter((c: any) => Array.isArray(c) && c.length >= 5 && Number(c[4]) > 0)
          .map((c: any) => {
            const ts = Number(c[0]) * 1000;
            return {
              ts,
              t: fmtTime(ts),
              o: Number(Number(c[1]).toFixed(2)),
              h: Number(Number(c[2]).toFixed(2)),
              l: Number(Number(c[3]).toFixed(2)),
              c: Number(Number(c[4]).toFixed(2)),
              v: Number(c[5]) || 0,
            };
          });
      } else if (yahooRes.status === 'fulfilled' && yahooRes.value) {
        const r = yahooRes.value?.chart?.result?.[0];
        const tsArr: number[] = r?.timestamp || [];
        const q = r?.indicators?.quote?.[0] || {};
        for (let i = 0; i < tsArr.length; i++) {
          const c = Number(q.close?.[i]);
          const o = Number(q.open?.[i] ?? c);
          const h = Number(q.high?.[i] ?? Math.max(o, c));
          const l = Number(q.low?.[i] ?? Math.min(o, c));
          if (!(c > 0)) continue;
          const ts = Number(tsArr[i]) * 1000;
          candles.push({
            ts,
            t: fmtTime(ts),
            o: Number(o.toFixed(2)),
            h: Number(h.toFixed(2)),
            l: Number(l.toFixed(2)),
            c: Number(c.toFixed(2)),
            v: Number(q.volume?.[i]) || 0,
          });
        }
      }

      if (yahooRes.status === 'fulfilled' && yahooRes.value) {
        const yahooMeta = yahooRes.value?.chart?.result?.[0]?.meta;
        const livePx = Number(yahooMeta?.regularMarketPrice || 0);
        const liveTs = (Number(yahooMeta?.regularMarketTime) || Math.floor(Date.now() / 1000)) * 1000;
        if (livePx > 0 && candles.length > 0) {
          const bucket = Math.floor(liveTs / 60000) * 60000;
          const last = candles[candles.length - 1];
          if (last.ts === bucket) {
            last.c = Number(livePx.toFixed(2));
            if (last.c > last.h) last.h = last.c;
            if (last.c < last.l) last.l = last.c;
          } else if (bucket > last.ts) {
            candles.push({
              ts: bucket,
              t: fmtTime(bucket),
              o: Number(livePx.toFixed(2)),
              h: Number(livePx.toFixed(2)),
              l: Number(livePx.toFixed(2)),
              c: Number(livePx.toFixed(2)),
              v: 0,
            });
          }
        }
      }

      const payload = { ok: true, symbol, contractId: null, interval: '1m', source: `Groww ${meta.chartExchange} + Yahoo 1m Intraday`, candles };
      this.intradayCache.set(cacheKey, { expiresAt: Date.now() + 2500, payload });
      return payload;
    });
  }

  private async startPublicLiveFeed(): Promise<void> {
    this.state.wsStatus = 'connected';
    this.state.wsError = '';
    this.broadcast({ type: 'status', ...this.getPublicStatus() });
    await this.runPublicPollCycle();
    this.scheduleNextPublicPoll();
  }

  private scheduleNextPublicPoll(): void {
    if (this.manualDisconnect || this.state.provider !== 'public') return;
    if (this.publicPollTimer) clearTimeout(this.publicPollTimer);
    const intervalMs = this.browserClients.size > 0 ? 1100 : 4000;
    this.publicPollTimer = setTimeout(() => {
      this.publicPollTimer = null;
      void this.runPublicPollCycle().finally(() => this.scheduleNextPublicPoll());
    }, intervalMs);
  }

  private async runPublicPollCycle(): Promise<void> {
    if (this.publicPollInFlight || this.state.provider !== 'public' || this.manualDisconnect) return;
    this.publicPollInFlight = true;
    try {
      const sym = this.state.activeSymbol;
      const slug = MARKET_META[sym].growwChainSlug;
      const expParam = isValidIsoDate(this.state.activeExpiry) ? `?expiry=${encodeURIComponent(this.state.activeExpiry)}` : '';
      const [spotRes, vixRes, chainRes] = await Promise.allSettled([
        this.fetchYahooSpotMeta(sym),
        this.fetchYahooSpotMeta('INDIAVIX'),
        this.fetchJsonPublic(`https://groww.in/v1/api/option_chain_service/v1/option_chain/${slug}${expParam}`, 7000),
      ]);

      const now = Date.now();
      let spot = 0;

      if (spotRes.status === 'fulfilled' && spotRes.value) {
        const s = spotRes.value;
        spot = s.ltp;
        const spotKey = `PUBLIC:${sym}:SPOT`;
        const prev = this.publicTickCache.get(spotKey);
        if (!prev || prev.ltp !== s.ltp) {
          this.publicTickCache.set(spotKey, { ltp: s.ltp, vol: 0, oi: 0, ltt: s.ts });
          this.emitTick({
            type: 'tick',
            provider: 'public',
            instrumentKey: spotKey,
            role: 'spot',
            symbol: sym,
            ltp: s.ltp,
            prevClose: s.prevClose,
            open: s.open,
            high: s.high,
            low: s.low,
            ts: now,
          });
        }
      }

      if (vixRes.status === 'fulfilled' && vixRes.value) {
        const v = vixRes.value;
        const vixKey = 'PUBLIC:INDIAVIX';
        const prev = this.publicTickCache.get(vixKey);
        if (!prev || prev.ltp !== v.ltp) {
          this.publicTickCache.set(vixKey, { ltp: v.ltp, vol: 0, oi: 0, ltt: v.ts });
          this.emitTick({
            type: 'tick',
            provider: 'public',
            instrumentKey: vixKey,
            role: 'vix',
            ltp: v.ltp,
            prevClose: v.prevClose,
            ts: now,
          });
        }
      }

      if (chainRes.status === 'fulfilled') {
        const oc = chainRes.value?.optionChain;
        const rows: any[] = oc?.optionChains || [];
        const expiry = String(oc?.expiryDetailsDto?.currentExpiry || this.state.activeExpiry || '');
        if (expiry) this.state.activeExpiry = expiry;
        const dte = expiry ? calcFractionalDte(expiry, now) : 5;
        const refSpot = spot || this.state.latestSpot[sym]?.ltp || 0;
        const atmCandidates = refSpot > 0
          ? [...rows]
              .sort((a, b) => Math.abs(Number(a.strikePrice) / 100 - refSpot) - Math.abs(Number(b.strikePrice) / 100 - refSpot))
              .slice(0, 12)
          : rows.slice(Math.max(0, Math.floor(rows.length / 2) - 6), Math.floor(rows.length / 2) + 6);

        const keys: string[] = [`PUBLIC:${sym}:SPOT`, 'PUBLIC:INDIAVIX'];
        let emittedAtm = 0;

        for (const r of atmCandidates) {
          const strike = Number(r.strikePrice) / 100;
          for (const [side, opt] of [['CE', r.callOption], ['PE', r.putOption]] as const) {
            if (!opt || !(Number(opt.ltp) > 0)) continue;
            const cKey = String(opt.growwContractId || `${sym}:${strike}:${side}`);
            keys.push(cKey);
            const ltp = Number(Number(opt.ltp).toFixed(2));
            const vol = Number(opt.volume || 0);
            const oi = Number(opt.openInterest || 0);
            const ltt = Number(opt.lastTradeTime || 0);
            const prev = this.publicTickCache.get(cKey);
            const changed = !prev || prev.ltp !== ltp || prev.vol !== vol || prev.ltt !== ltt;
            if (changed && (prev || emittedAtm < 8)) {
              emittedAtm += 1;
              this.publicTickCache.set(cKey, { ltp, vol, oi, ltt });
              this.emitTick({
                type: 'tick',
                provider: 'public',
                instrumentKey: cKey,
                role: 'option',
                symbol: sym,
                strike,
                side,
                ltp,
                prevClose: Number(opt.close || 0) || undefined,
                open: Number(opt.open || 0) || undefined,
                high: Number(opt.high || 0) || undefined,
                low: Number(opt.low || 0) || undefined,
                ltq: Number(opt.lastTradeQty || 0) || undefined,
                ltt: ltt || undefined,
                volume: vol,
                oi,
                iv: refSpot > 0 ? solveImpliedVol(refSpot, strike, dte, ltp, side === 'CE', sym) : undefined,
                ts: now,
              });
            } else if (!prev) {
              this.publicTickCache.set(cKey, { ltp, vol, oi, ltt });
            }
          }
        }
        this.state.subscribedKeys = keys;
      }

      this.state.wsStatus = 'connected';
      this.state.wsError = '';
    } catch (err: any) {
      this.state.wsError = err?.message || 'Public market poll error';
    } finally {
      this.publicPollInFlight = false;
    }
  }

  // =========================================================================
  // PUBLIC DISPATCHERS (COALESCED + FAST CACHE + STALE-WHILE-ERROR FALLBACK)
  // =========================================================================

  async fetchOptionChain(symbolRaw: string, expiry?: string, forceFresh = false) {
    const symbol = normalizeSymbol(symbolRaw);
    const cacheKey = `${this.state.provider}:${symbol}:${expiry || 'nearest'}`;
    if (!forceFresh) {
      const cached = this.optionChainCache.get(cacheKey);
      if (cached && Date.now() < cached.expiresAt) {
        return cached.payload;
      }
    }

    return await this.coalesce(`oc:${cacheKey}`, async () => {
      try {
        let payload: any;
        if (this.state.provider === 'upstox') {
          payload = await this.fetchUpstoxOptionChain(symbol, expiry);
        } else if (this.state.provider === 'dhan') {
          payload = await this.fetchDhanOptionChain(symbol, expiry);
        } else if (this.state.provider === 'public') {
          payload = await this.fetchPublicOptionChain(symbol, expiry);
        } else {
          throw new Error('No broker connected');
        }
        this.optionChainCache.set(cacheKey, { expiresAt: Date.now() + 1500, payload });
        this.lastGoodOptionChain.set(symbol, payload);
        return payload;
      } catch (err) {
        const fallback = this.lastGoodOptionChain.get(symbol);
        if (fallback && (!expiry || fallback.expiry === expiry)) {
          return { ...fallback, stale: true };
        }
        throw err;
      }
    });
  }

  async fetchFiiDii(forceRefresh = false) {
    return await this.coalesce(`fii:${forceRefresh ? '1' : '0'}:${this.state.provider}`, async () => {
      if (this.state.provider === 'upstox') {
        try {
          const up = await this.fetchUpstoxFiiDii();
          if (up.ok) {
            this.lastGoodFiiDii = up;
            return up;
          }
        } catch {
          // Fallback to live public FII/DII aggregator
        }
      }
      return await this.fetchPublicFiiDii(forceRefresh);
    });
  }

  private async fetchYahooBenchmarkSeries(yahooSym: string) {
    const json = await this.fetchJsonPublic(
      `https://query1.finance.yahoo.com/v8/finance/chart/${yahooSym}?interval=1d&range=3mo`,
      7500,
    );
    const result = json?.chart?.result?.[0];
    if (!result) throw new Error('Yahoo chart returned empty result');
    const meta = result.meta || {};
    const tsArr: number[] = result.timestamp || [];
    const q = result.indicators?.quote?.[0] || {};
    const byDay = new Map<string, { date: string; open: number; high: number; low: number; close: number }>();

    for (let i = 0; i < tsArr.length; i++) {
      const c = Number(q.close?.[i]);
      if (!(c > 0)) continue;
      const o = Number(q.open?.[i] ?? c);
      const h = Number(q.high?.[i] ?? Math.max(o, c));
      const l = Number(q.low?.[i] ?? Math.min(o, c));
      const date = new Date(Number(tsArr[i]) * 1000).toLocaleDateString('en-CA', { timeZone: 'Asia/Kolkata' });
      byDay.set(date, {
        date,
        open: Number((o > 0 ? o : c).toFixed(2)),
        high: Number((h > 0 ? h : c).toFixed(2)),
        low: Number((l > 0 ? l : c).toFixed(2)),
        close: Number(c.toFixed(2)),
      });
    }

    const series = [...byDay.values()].sort((a, b) => a.date.localeCompare(b.date));
    const marketTsSec = Number(meta.regularMarketTime || 0);
    const marketDate = marketTsSec > 0
      ? new Date(marketTsSec * 1000).toLocaleDateString('en-CA', { timeZone: 'Asia/Kolkata' })
      : (series[series.length - 1]?.date || '');
    const metaPrice = Number(meta.regularMarketPrice || 0);
    const lastBar = series[series.length - 1];
    const price = metaPrice > 0 ? Number(metaPrice.toFixed(2)) : (lastBar?.close ?? null);

    if (price != null && marketDate) {
      if (!lastBar || marketDate > lastBar.date) {
        const op = Number(meta.regularMarketOpen || 0) || price;
        const hi = Number(meta.regularMarketDayHigh || 0) || Math.max(op, price);
        const lo = Number(meta.regularMarketDayLow || 0) || Math.min(op, price);
        series.push({
          date: marketDate,
          open: Number(op.toFixed(2)),
          high: Number(hi.toFixed(2)),
          low: Number(lo.toFixed(2)),
          close: price,
        });
      } else if (marketDate === lastBar.date) {
        lastBar.close = price;
        if (price > lastBar.high) lastBar.high = price;
        if (price < lastBar.low) lastBar.low = price;
      }
    }

    const prevClose = series.length >= 2
      ? series[series.length - 2].close
      : (Number(meta.previousClose || 0) || null);
    const chgPct = price != null && prevClose != null && prevClose > 0
      ? Number((((price - prevClose) / prevClose) * 100).toFixed(2))
      : null;
    const asOfTime = marketTsSec > 0
      ? `${new Date(marketTsSec * 1000).toLocaleString('en-IN', {
          timeZone: 'Asia/Kolkata',
          day: '2-digit',
          month: 'short',
          hour: '2-digit',
          minute: '2-digit',
          hour12: false,
        })} IST`
      : marketDate;

    return {
      price,
      prevClose,
      chgPct,
      date: series[series.length - 1]?.date || marketDate || null,
      asOf: asOfTime || null,
      series,
      source: 'Yahoo Finance live index',
      barLabel: 'Daily OHLC (Yahoo Finance)',
    };
  }

  private async fetchGrowwBenchmarkSeries(chartExchange: 'NSE' | 'BSE', chartSymbol: string, label: string) {
    const json = await this.fetchJsonPublic(
      `https://groww.in/v1/api/charting_service/v2/chart/exchange/${chartExchange}/segment/CASH/${encodeURIComponent(chartSymbol)}/monthly`,
      7500,
    );
    const raw: any[] = json?.candles || [];
    const byDay = new Map<string, { date: string; open: number; high: number; low: number; close: number }>();
    let lastTsSec = 0;

    for (const c of raw) {
      if (!Array.isArray(c) || c.length < 5) continue;
      const close = Number(c[4]);
      if (!(close > 0)) continue;
      const tsSec = Number(c[0]);
      if (tsSec > lastTsSec) lastTsSec = tsSec;
      const open = Number(c[1]) > 0 ? Number(c[1]) : close;
      const high = Number(c[2]) > 0 ? Number(c[2]) : Math.max(open, close);
      const low = Number(c[3]) > 0 ? Number(c[3]) : Math.min(open, close);
      const date = new Date(tsSec * 1000).toLocaleDateString('en-CA', { timeZone: 'Asia/Kolkata' });
      const existing = byDay.get(date);
      if (!existing) {
        byDay.set(date, {
          date,
          open: Number(open.toFixed(2)),
          high: Number(high.toFixed(2)),
          low: Number(low.toFixed(2)),
          close: Number(close.toFixed(2)),
        });
      } else {
        existing.high = Number(Math.max(existing.high, high).toFixed(2));
        existing.low = Number(Math.min(existing.low, low).toFixed(2));
        existing.close = Number(close.toFixed(2));
      }
    }

    const series = [...byDay.values()].sort((a, b) => a.date.localeCompare(b.date));
    if (!series.length) throw new Error(`Groww returned empty series for ${chartSymbol}`);
    const lastBar = series[series.length - 1];
    const prevBar = series.length >= 2 ? series[series.length - 2] : null;
    const prevClose = prevBar ? prevBar.close : (Number(json?.closingPrice || 0) || null);
    const price = lastBar.close;
    const chgPct = prevClose && prevClose > 0
      ? Number((((price - prevClose) / prevClose) * 100).toFixed(2))
      : null;
    const asOf = lastTsSec > 0
      ? `${new Date(lastTsSec * 1000).toLocaleString('en-IN', {
          timeZone: 'Asia/Kolkata',
          day: '2-digit',
          month: 'short',
          hour: '2-digit',
          minute: '2-digit',
          hour12: false,
        })} IST`
      : lastBar.date;

    return {
      price,
      prevClose,
      chgPct,
      date: lastBar.date,
      asOf,
      series,
      source: `${chartExchange} / Groww ${label}`,
      barLabel: `Daily OHLC (${chartExchange} Groww)`,
    };
  }

  async fetchBenchmarks(forceFresh = false) {
    if (!forceFresh && this.benchmarkCache && Date.now() < this.benchmarkCache.expiresAt) {
      return this.benchmarkCache.payload;
    }

    return await this.coalesce(`benchmarks:${forceFresh ? '1' : '0'}`, async () => {
      const specs: Array<{
        id: 'NIFTY' | 'BANKNIFTY' | 'FINNIFTY' | 'MIDCPNIFTY' | 'SENSEX' | 'INDIAVIX';
        name: string;
        exchange: 'NSE' | 'BSE';
        yahooSymbol: string | null;
        growwExchange: 'NSE' | 'BSE';
        growwSymbol: string;
      }> = [
        { id: 'NIFTY', name: 'NIFTY 50', exchange: 'NSE', yahooSymbol: '%5ENSEI', growwExchange: 'NSE', growwSymbol: 'NIFTY' },
        { id: 'BANKNIFTY', name: 'BANKNIFTY', exchange: 'NSE', yahooSymbol: '%5ENSEBANK', growwExchange: 'NSE', growwSymbol: 'BANKNIFTY' },
        { id: 'FINNIFTY', name: 'FINNIFTY', exchange: 'NSE', yahooSymbol: 'NIFTY_FIN_SERVICE.NS', growwExchange: 'NSE', growwSymbol: 'FINNIFTY' },
        { id: 'MIDCPNIFTY', name: 'MIDCAP NIFTY', exchange: 'NSE', yahooSymbol: null, growwExchange: 'NSE', growwSymbol: 'NIFTYMIDSELECT' },
        { id: 'SENSEX', name: 'BSE SENSEX', exchange: 'BSE', yahooSymbol: '%5EBSESN', growwExchange: 'BSE', growwSymbol: 'SENSEX' },
        { id: 'INDIAVIX', name: 'India VIX', exchange: 'NSE', yahooSymbol: '%5EINDIAVIX', growwExchange: 'NSE', growwSymbol: 'INDIAVIX' },
      ];

      const settled = await Promise.all(specs.map(async (spec) => {
        let data: {
          price: number | null;
          prevClose: number | null;
          chgPct: number | null;
          date: string | null;
          asOf: string | null;
          series: Array<{ date: string; open: number; high: number; low: number; close: number }>;
          source: string;
          barLabel: string;
        } | null = null;
        let lastErr = '';

        if (spec.yahooSymbol) {
          try {
            data = await this.fetchYahooBenchmarkSeries(spec.yahooSymbol);
          } catch (err: any) {
            lastErr = err?.message || 'Yahoo feed error';
          }
        }
        if (!data || !(data.series?.length > 1) || !(Number(data.price) > 0)) {
          try {
            const growwData = await this.fetchGrowwBenchmarkSeries(spec.growwExchange, spec.growwSymbol, spec.name);
            if (growwData && growwData.series.length > 0) {
              data = growwData;
            }
          } catch (err: any) {
            lastErr = err?.message || lastErr || 'Groww feed error';
          }
        }

        // Overlay freshest live WS tick if available for this benchmark
        const liveKey = spec.id === 'INDIAVIX' ? 'INDIAVIX' : spec.id;
        const liveTick = this.state.latestSpot[liveKey];
        if (data && liveTick && liveTick.ltp > 0 && liveTick.ts > Date.now() - 120_000) {
          data.price = Number(liveTick.ltp.toFixed(2));
          const pc = liveTick.prevClose || data.prevClose;
          if (pc && pc > 0) {
            data.prevClose = Number(pc.toFixed(2));
            data.chgPct = Number((((data.price - pc) / pc) * 100).toFixed(2));
          }
        }

        if (!data) {
          return {
            id: spec.id,
            name: spec.name,
            exchange: spec.exchange,
            price: null,
            prevClose: null,
            chgPct: null,
            date: null,
            asOf: null,
            source: null,
            barLabel: null,
            series: [],
            error: lastErr || 'Feed temporarily unavailable',
          };
        }

        return {
          id: spec.id,
          name: spec.name,
          exchange: spec.exchange,
          price: data.price,
          prevClose: data.prevClose,
          chgPct: data.chgPct,
          date: data.date,
          asOf: data.asOf,
          source: data.source,
          barLabel: data.barLabel,
          series: data.series,
          error: null,
        };
      }));

      const anyOk = settled.some((r) => r.price != null && r.series.length > 0);
      if (!anyOk && this.lastGoodBenchmarks) {
        return { ...this.lastGoodBenchmarks, stale: true };
      }

      const payload = {
        ok: anyOk,
        fetchedAt: new Date().toLocaleTimeString('en-IN', { timeZone: 'Asia/Kolkata', hour: '2-digit', minute: '2-digit', second: '2-digit' }) + ' IST',
        benchmarks: settled,
      };
      if (anyOk) {
        this.lastGoodBenchmarks = payload;
        this.benchmarkCache = { expiresAt: Date.now() + 15_000, payload };
      }
      return payload;
    });
  }
}

