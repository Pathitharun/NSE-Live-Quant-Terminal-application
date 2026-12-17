import express from 'express';
import http from 'http';
import path from 'path';
import zlib from 'zlib';
import { spawn, type ChildProcess } from 'child_process';
import { fileURLToPath } from 'url';
import { WebSocketServer } from 'ws';
import { GoogleGenAI, ThinkingLevel, Type, type Schema } from '@google/genai';
import {
  BrokerFeedHub,
  isValidIsoDate,
  isValidMarketSymbol,
  type BrokerProvider,
} from './brokerFeed.ts';

const __filename = fileURLToPath(import.meta.url);
const __dirname = path.dirname(__filename);

const PORT = Number(process.env.PORT) || 3000;
const RELAY_PORT = Number(process.env.NSE_RELAY_PORT) || 8010;
const RELAY_SCRIPT = path.resolve(__dirname, 'public/assets/aistudio/nse_mcp_feed_2f3dedbf.py');
const VALID_CONTRACT_RE = /^[A-Z0-9_-]{4,40}$/i;

let relayProcess: ChildProcess | null = null;
const brokerHub = new BrokerFeedHub();
const rateLimitMap = new Map<string, { count: number; resetAt: number }>();

function checkRateLimit(ip: string, maxPerMin = 60): boolean {
  const now = Date.now();
  const entry = rateLimitMap.get(ip);
  if (!entry || now >= entry.resetAt) {
    rateLimitMap.set(ip, { count: 1, resetAt: now + 60_000 });
    return true;
  }
  if (entry.count >= maxPerMin) return false;
  entry.count += 1;
  return true;
}

function getTrustedOriginHosts(req: http.IncomingMessage): Set<string> {
  const hosts = new Set<string>();
  const addHost = (val: string | undefined) => {
    const clean = (val || '').trim().toLowerCase();
    if (clean) hosts.add(clean);
  };
  for (const part of String(req.headers['x-forwarded-host'] || '').split(',')) {
    addHost(part);
  }
  addHost(String(req.headers.host || ''));
  for (const envUrl of [process.env.APP_URL, process.env.SHARED_APP_URL]) {
    if (!envUrl) continue;
    try {
      const h = new URL(envUrl).host.toLowerCase();
      addHost(h);
      if (h.startsWith('ais-dev-')) addHost(`ais-pre-${h.slice('ais-dev-'.length)}`);
      if (h.startsWith('ais-pre-')) addHost(`ais-dev-${h.slice('ais-pre-'.length)}`);
    } catch {}
  }
  return hosts;
}

function isSameOriginRequest(req: http.IncomingMessage): boolean {
  const secFetchSite = String(req.headers['sec-fetch-site'] || '').toLowerCase();
  if (secFetchSite === 'cross-site') return false;
  const origin = req.headers.origin;
  if (!origin) return true; // Same-origin non-CORS or server-side CLI request
  try {
    const parsedOrigin = new URL(origin);
    const originHost = parsedOrigin.host.toLowerCase();
    const trusted = getTrustedOriginHosts(req);
    if (trusted.has(originHost)) return true;
    // Also trust if Sec-Fetch-Site is explicitly same-origin and Referer matches origin host
    const referer = String(req.headers.referer || '');
    if (secFetchSite === 'same-origin' && referer.toLowerCase().startsWith(`${parsedOrigin.protocol}//${originHost}`)) {
      return true;
    }
    return false;
  } catch {
    return false;
  }
}

function sendJsonFast(req: express.Request, res: express.Response, payload: unknown, status = 200): void {
  const raw = JSON.stringify(payload);
  res.status(status);
  res.setHeader('Content-Type', 'application/json; charset=utf-8');
  res.setHeader('Cache-Control', 'no-store');
  const acceptEnc = String(req.headers['accept-encoding'] || '');
  if (raw.length > 1024 && /\bgzip\b/i.test(acceptEnc)) {
    const gz = zlib.gzipSync(Buffer.from(raw, 'utf8'), { level: 6 });
    res.setHeader('Content-Encoding', 'gzip');
    res.setHeader('Vary', 'Accept-Encoding');
    res.end(gz);
    return;
  }
  res.end(raw);
}

function startPythonRelay(): void {
  const proc = spawn('python3', [RELAY_SCRIPT, String(RELAY_PORT)], {
    cwd: path.dirname(RELAY_SCRIPT),
    stdio: ['ignore', 'pipe', 'pipe'],
  });
  relayProcess = proc;

  proc.stdout?.on('data', (chunk: Buffer) => {
    process.stdout.write(`[nse-relay] ${chunk.toString()}`);
  });
  proc.stderr?.on('data', (chunk: Buffer) => {
    process.stderr.write(`[nse-relay] ${chunk.toString()}`);
  });
  proc.on('exit', (code, signal) => {
    if (relayProcess === proc) {
      relayProcess = null;
    }
    console.log(`[nse-relay] exited (code=${code}, signal=${signal})`);
  });
}

function proxyToRelay(req: express.Request, res: express.Response): void {
  if (req.method !== 'GET' && req.method !== 'HEAD') {
    res.status(405).json({ ok: false, error: 'Method not allowed' });
    return;
  }

  // Strip sensitive browser auth/session headers before forwarding to internal Python relay
  const safeHeaders: Record<string, string | string[]> = {};
  for (const [k, v] of Object.entries(req.headers)) {
    const lower = k.toLowerCase();
    if (v === undefined) continue;
    if (lower === 'authorization' || lower === 'cookie' || lower === 'x-gemini-key' || lower === 'host') continue;
    safeHeaders[k] = v;
  }
  safeHeaders.host = `127.0.0.1:${RELAY_PORT}`;

  const targetReq = http.request(
    {
      hostname: '127.0.0.1',
      port: RELAY_PORT,
      path: req.originalUrl,
      method: req.method,
      headers: safeHeaders,
    },
    (targetRes) => {
      res.status(targetRes.statusCode || 200);
      for (const [key, value] of Object.entries(targetRes.headers)) {
        if (value !== undefined) {
          res.setHeader(key, value);
        }
      }
      targetRes.pipe(res);
    },
  );

  targetReq.setTimeout(25_000, () => {
    targetReq.destroy(new Error('NSE relay request timed out'));
  });

  targetReq.on('error', (err) => {
    if (!res.headersSent) {
      res.status(502).json({
        ok: false,
        error: `NSE relay unavailable: ${err.message}`,
      });
    }
  });

  targetReq.end();
}

async function startServer(): Promise<void> {
  startPythonRelay();

  const app = express();
  app.set('trust proxy', 1);
  app.disable('x-powered-by');

  // Baseline HTTP security headers (iframe-compatible)
  app.use((_req, res, next) => {
    res.setHeader('X-Content-Type-Options', 'nosniff');
    res.setHeader('Referrer-Policy', 'strict-origin-when-cross-origin');
    res.setHeader('Permissions-Policy', 'camera=(), microphone=(), geolocation=()');
    res.setHeader('X-DNS-Prefetch-Control', 'off');
    next();
  });

  const server = http.createServer(app);
  const wss = new WebSocketServer({ noServer: true, maxPayload: 16 * 1024 });
  brokerHub.attachWebSocketServer(wss);

  server.on('upgrade', (req, socket, head) => {
    const reqUrl = req.url || '';
    if (reqUrl === '/ws/ticks' || reqUrl.startsWith('/ws/ticks?')) {
      if (!isSameOriginRequest(req)) {
        socket.write('HTTP/1.1 403 Forbidden\r\n\r\n');
        socket.destroy();
        return;
      }
      wss.handleUpgrade(req, socket, head, (ws) => {
        wss.emit('connection', ws, req);
      });
      return;
    }
    socket.destroy();
  });

  app.use('/api/broker', express.json({ limit: '32kb' }));
  app.use('/api/ai', express.json({ limit: '8mb' }));

  const ALLOWED_IMAGE_MIMES = new Set(['image/png', 'image/jpeg', 'image/webp']);

  function getServerGeminiClient(): GoogleGenAI | null {
    const apiKey = process.env.GEMINI_API_KEY?.trim();
    if (!apiKey) return null;
    return new GoogleGenAI({
      apiKey,
      httpOptions: {
        headers: {
          'User-Agent': 'aistudio-build',
        },
      },
    });
  }

  function validateUploadedImage(
    base64Input: unknown,
    mimeInput: unknown,
  ): { ok: true; mimeType: 'image/png' | 'image/jpeg' | 'image/webp'; data: string; bytes: number } | { ok: false; error: string } {
    if (typeof base64Input !== 'string' || !base64Input.trim()) {
      return { ok: false, error: 'No image data provided.' };
    }
    let cleanBase64 = base64Input.trim();
    let detectedMime = typeof mimeInput === 'string' ? mimeInput.trim().toLowerCase() : '';
    const dataUrlMatch = cleanBase64.match(/^data:(image\/[a-z0-9.+-]+);base64,([A-Za-z0-9+/=\s]+)$/i);
    if (dataUrlMatch) {
      if (!detectedMime) detectedMime = dataUrlMatch[1].toLowerCase();
      cleanBase64 = dataUrlMatch[2];
    }
    if (detectedMime === 'image/jpg') detectedMime = 'image/jpeg';
    if (!ALLOWED_IMAGE_MIMES.has(detectedMime)) {
      return { ok: false, error: 'Unsupported image format. Please upload a PNG, JPG, or WebP screenshot.' };
    }
    cleanBase64 = cleanBase64.replace(/\s+/g, '');
    if (cleanBase64.length < 100 || cleanBase64.length > 6_000_000 || !/^[A-Za-z0-9+/]+={0,2}$/.test(cleanBase64)) {
      return { ok: false, error: 'Uploaded image payload is invalid or exceeds the 4 MB size limit.' };
    }
    const buf = Buffer.from(cleanBase64, 'base64');
    if (buf.length < 32 || buf.length > 4_500_000) {
      return { ok: false, error: 'Uploaded image size must be between 32 bytes and 4.5 MB.' };
    }
    const isPng =
      buf.length >= 8 &&
      buf[0] === 0x89 &&
      buf[1] === 0x50 &&
      buf[2] === 0x4e &&
      buf[3] === 0x47 &&
      buf[4] === 0x0d &&
      buf[5] === 0x0a &&
      buf[6] === 0x1a &&
      buf[7] === 0x0a;
    const isJpeg = buf.length >= 3 && buf[0] === 0xff && buf[1] === 0xd8 && buf[2] === 0xff;
    const isWebp =
      buf.length >= 12 &&
      buf.subarray(0, 4).toString('ascii') === 'RIFF' &&
      buf.subarray(8, 12).toString('ascii') === 'WEBP';

    if ((detectedMime === 'image/png' && !isPng) || (detectedMime === 'image/jpeg' && !isJpeg) || (detectedMime === 'image/webp' && !isWebp)) {
      return { ok: false, error: 'File contents do not match the declared PNG, JPG, or WebP format.' };
    }
    return { ok: true, mimeType: detectedMime as 'image/png' | 'image/jpeg' | 'image/webp', data: cleanBase64, bytes: buf.length };
  }

  const SCREENSHOT_FRESHNESS_THRESHOLD_MINUTES = 15;

  const INSTRUMENT_ALIAS_GROUPS: Record<string, string[]> = {
    NIFTY: ['NIFTY', 'NIFTY 50', 'NIFTY50', 'NIFTY_50', 'CNX NIFTY', '^NSEI'],
    SENSEX: ['SENSEX', 'BSE SENSEX', 'S&P BSE SENSEX', 'BSE30', '^BSESN'],
    BANKNIFTY: ['BANKNIFTY', 'BANK NIFTY', 'NIFTY BANK', 'NIFTYBANK', '^NSEBANK'],
    BANKEX: ['BANKEX', 'BSE BANKEX', 'S&P BSE BANKEX'],
    FINNIFTY: ['FINNIFTY', 'NIFTY FIN SERVICE', 'NIFTY FINANCIAL SERVICES', 'NIFTY FIN', 'NIFTY_FIN_SERVICE'],
    MIDCPNIFTY: ['MIDCPNIFTY', 'NIFTY MIDCAP SELECT', 'NIFTY MID SELECT', 'NIFTY MIDCAP SEL', 'NIFTY_MID_SELECT'],
    NIFTYNXT50: ['NIFTYNXT50', 'NIFTY NEXT 50', 'NIFTYNEXT50', 'NIFTY JR'],
    BSEIT: ['BSEIT', 'BSE FOCUSED IT', 'BSE IT', 'S&P BSE FOCUSED IT', 'BSE_FOCUSED_IT'],
  };

  function isMissingVisionField(val: unknown): boolean {
    if (typeof val !== 'string') return true;
    const t = val.trim();
    if (!t) return true;
    return /^(not shown|unreadable|unknown|n\/a|none|null|unavailable|partial|not applicable|-+)$/i.test(t);
  }

  function normalizeVisionSymbol(raw: string): string {
    const up = raw.toUpperCase().replace(/\s+/g, ' ').trim();
    for (const [canonical, aliases] of Object.entries(INSTRUMENT_ALIAS_GROUPS)) {
      if (aliases.some((a) => up === a || up.includes(a))) {
        return canonical;
      }
    }
    return up.replace(/[^A-Z0-9]/g, '');
  }

  function normalizeVisionExchange(raw: string): string {
    const up = raw.toUpperCase().trim();
    if (up === 'NFO' || up.includes('NSE')) return 'NSE';
    if (up === 'BFO' || up.includes('BSE')) return 'BSE';
    return up;
  }

  function parseNumericPrice(raw: unknown): number | null {
    if (typeof raw === 'number' && Number.isFinite(raw) && raw > 0) return raw;
    if (typeof raw !== 'string') return null;
    if (isMissingVisionField(raw)) return null;
    const m = raw.replace(/,/g, '').match(/(\d{3,7}(?:\.\d+)?)/);
    if (!m) return null;
    const n = Number(m[1]);
    return Number.isFinite(n) && n > 0 ? n : null;
  }

  function parseComparableTimestamp(raw: unknown): { ms: number | null; isDateOnly: boolean; dateKey: string | null; label: string } {
    const label = typeof raw === 'string' ? raw.trim() : '';
    if (!label || isMissingVisionField(label)) {
      return { ms: null, isDateOnly: false, dateKey: null, label: 'Not shown' };
    }
    // Strict ISO-8601 with date and time
    const isoFull = label.match(/\b(20\d{2})-(\d{2})-(\d{2})[T ](\d{2}):(\d{2})(?::(\d{2}))?(?:\s*(?:IST|\+05:30))?/i);
    if (isoFull) {
      const iso = `${isoFull[1]}-${isoFull[2]}-${isoFull[3]}T${isoFull[4]}:${isoFull[5]}:${isoFull[6] || '00'}+05:30`;
      const ms = Date.parse(iso);
      if (Number.isFinite(ms)) {
        return { ms, isDateOnly: false, dateKey: `${isoFull[1]}-${isoFull[2]}-${isoFull[3]}`, label };
      }
    }
    // DD-MMM-YYYY HH:MM(:SS)? or DD MMM YYYY HH:MM(:SS)?
    const months: Record<string, string> = {
      jan: '01', feb: '02', mar: '03', apr: '04', may: '05', jun: '06',
      jul: '07', aug: '08', sep: '09', oct: '10', nov: '11', dec: '12',
    };
    const dmyTime = label.match(/\b(\d{1,2})[\s\-\/]([A-Za-z]{3})[\s\-\/](20\d{2})[, ]+(\d{1,2}):(\d{2})(?::(\d{2}))?/);
    if (dmyTime) {
      const mm = months[dmyTime[2].toLowerCase()];
      if (mm) {
        const dd = dmyTime[1].padStart(2, '0');
        const hh = dmyTime[4].padStart(2, '0');
        const min = dmyTime[5].padStart(2, '0');
        const ss = (dmyTime[6] || '00').padStart(2, '0');
        const ms = Date.parse(`${dmyTime[3]}-${mm}-${dd}T${hh}:${min}:${ss}+05:30`);
        if (Number.isFinite(ms)) {
          return { ms, isDateOnly: false, dateKey: `${dmyTime[3]}-${mm}-${dd}`, label };
        }
      }
    }
    // Date-only (YYYY-MM-DD or DD MMM YYYY)
    const isoDateOnly = label.match(/\b(20\d{2})-(\d{2})-(\d{2})\b/);
    if (isoDateOnly) {
      const dateKey = `${isoDateOnly[1]}-${isoDateOnly[2]}-${isoDateOnly[3]}`;
      return { ms: null, isDateOnly: true, dateKey, label };
    }
    const dmyDateOnly = label.match(/\b(\d{1,2})[\s\-\/]([A-Za-z]{3})[\s\-\/](20\d{2})\b/);
    if (dmyDateOnly) {
      const mm = months[dmyDateOnly[2].toLowerCase()];
      if (mm) {
        const dateKey = `${dmyDateOnly[3]}-${mm}-${dmyDateOnly[1].padStart(2, '0')}`;
        return { ms: null, isDateOnly: true, dateKey, label };
      }
    }
    return { ms: null, isDateOnly: false, dateKey: null, label };
  }

  function reconcileScreenshotWithLiveFeed(
    extracted: any,
    legibility: any,
    liveCtx: any,
    liveOnly: boolean,
  ): {
    status: 'aligned' | 'unmatched_unverified' | 'stale' | 'conflict' | 'live_only';
    statusLabel: string;
    instrumentMatch: 'match' | 'mismatch' | 'unknown' | 'no_image';
    timestampStatus: 'aligned' | 'stale' | 'missing_timestamp' | 'uncomparable' | 'not_applicable';
    canCombineWithLiveFeed: boolean;
    freshnessThresholdMinutes: number;
    freshnessPolicy: string;
    comparisonNotes: string[];
    conflicts: string[];
    missingForMatch: string[];
  } {
    const freshnessPolicy = `Freshness threshold: ${SCREENSHOT_FRESHNESS_THRESHOLD_MINUTES} minutes for intraday timestamps (same trading date for Daily/EOD bars).`;
    if (liveOnly) {
      return {
        status: 'live_only',
        statusLabel: 'Live AI Explained',
        instrumentMatch: 'no_image',
        timestampStatus: 'not_applicable',
        canCombineWithLiveFeed: true,
        freshnessThresholdMinutes: SCREENSHOT_FRESHNESS_THRESHOLD_MINUTES,
        freshnessPolicy,
        comparisonNotes: [`Live-only mode (${liveCtx?.instrumentName || liveCtx?.instrumentSymbol || 'NIFTY'} @ ${liveCtx?.liveFeedTimestampOrLabel || 'Unavailable'}).`],
        conflicts: [],
        missingForMatch: [],
      };
    }

    const imgInst = String(extracted?.instrument || 'Not shown').trim();
    const imgExch = String(extracted?.exchange || 'Not shown').trim();
    const imgTime = String(extracted?.chartMarketTime || 'Not shown').trim();
    const imgTimeIso = String(extracted?.chartTimestampIso || 'Not shown').trim();
    const imgPriceRaw = String(extracted?.lastPrice || 'Not shown').trim();
    const imgTf = String(extracted?.timeframe || 'Not shown').trim();

    const liveInst = String(liveCtx?.instrumentSymbol || liveCtx?.instrumentName || 'NIFTY').trim();
    const liveName = String(liveCtx?.instrumentName || liveInst).trim();
    const liveExch = String(liveCtx?.exchange || 'NSE').trim();
    const liveLabel = String(liveCtx?.liveFeedTimestampOrLabel || 'Unavailable').trim();
    const liveIso = String(liveCtx?.liveFeedIso || '').trim();
    const liveDate = String(liveCtx?.liveFeedDate || '').trim();
    const liveSpot = parseNumericPrice(liveCtx?.spotPrice);

    const missingForMatch: string[] = [];
    if (isMissingVisionField(imgInst)) missingForMatch.push('instrument symbol');
    if (isMissingVisionField(imgExch)) missingForMatch.push('exchange');
    if (isMissingVisionField(imgTime)) missingForMatch.push('chart market date/time');

    if (!legibility?.readable) {
      return {
        status: 'unmatched_unverified',
        statusLabel: 'Unmatched / unverified',
        instrumentMatch: 'unknown',
        timestampStatus: 'missing_timestamp',
        canCombineWithLiveFeed: false,
        freshnessThresholdMinutes: SCREENSHOT_FRESHNESS_THRESHOLD_MINUTES,
        freshnessPolicy,
        comparisonNotes: ['Screenshot is illegible or missing key market chart labels; live-data comparison skipped.'],
        conflicts: [],
        missingForMatch: missingForMatch.length ? missingForMatch : ['legible chart data'],
      };
    }

    // Rule 2: If instrument, exchange, or chart time is missing, label "Unmatched / unverified" (never "Conflict / Stale").
    if (missingForMatch.length > 0) {
      const notes = [
        `Cannot verify match with live ${liveName} (${liveExch}) feed because image is missing: ${missingForMatch.join(', ')}.`,
      ];
      if (!isMissingVisionField(imgInst)) {
        const instSame = normalizeVisionSymbol(imgInst) === normalizeVisionSymbol(liveInst);
        if (!instSame) {
          notes.push(`Note: Visible image label "${imgInst}" differs from active terminal tab "${liveName}", but chart timestamp/exchange is missing so live comparison remains unverified.`);
        }
      }
      return {
        status: 'unmatched_unverified',
        statusLabel: 'Unmatched / unverified',
        instrumentMatch: isMissingVisionField(imgInst) ? 'unknown' : (normalizeVisionSymbol(imgInst) === normalizeVisionSymbol(liveInst) ? 'match' : 'mismatch'),
        timestampStatus: isMissingVisionField(imgTime) ? 'missing_timestamp' : 'uncomparable',
        canCombineWithLiveFeed: false,
        freshnessThresholdMinutes: SCREENSHOT_FRESHNESS_THRESHOLD_MINUTES,
        freshnessPolicy,
        comparisonNotes: notes,
        conflicts: [],
        missingForMatch,
      };
    }

    // Both instrument, exchange, and chart market time are readable -> check instrument & exchange match first
    const instMatched = normalizeVisionSymbol(imgInst) === normalizeVisionSymbol(liveInst)
      || normalizeVisionSymbol(imgInst) === normalizeVisionSymbol(liveName);
    const exchMatched = normalizeVisionExchange(imgExch) === normalizeVisionExchange(liveExch);

    if (!instMatched || !exchMatched) {
      return {
        status: 'conflict',
        statusLabel: 'Conflict',
        instrumentMatch: 'mismatch',
        timestampStatus: 'not_applicable',
        canCombineWithLiveFeed: false,
        freshnessThresholdMinutes: SCREENSHOT_FRESHNESS_THRESHOLD_MINUTES,
        freshnessPolicy,
        comparisonNotes: [
          `Instrument/exchange mismatch detected; screenshot values kept strictly separate from live terminal feed.`,
        ],
        conflicts: [
          `Conflict: Image shows ${imgInst} (${imgExch}) @ ${imgTime}, whereas live terminal feed is ${liveName} (${liveExch}) @ ${liveLabel}.`,
        ],
        missingForMatch: [],
      };
    }

    // Instrument and exchange match -> compare timestamps strictly
    const chartParsed = parseComparableTimestamp(!isMissingVisionField(imgTimeIso) ? imgTimeIso : imgTime);
    const liveParsed = parseComparableTimestamp(liveIso || liveCtx?.oiTimestamp || liveLabel || liveDate);
    const isDailyTf = /^(1d|d|daily|w|weekly|eod)$/i.test(imgTf);

    if (chartParsed.ms !== null && liveParsed.ms !== null) {
      const diffMinutes = Math.round(Math.abs(liveParsed.ms - chartParsed.ms) / 60_000);
      if (!isDailyTf && diffMinutes > SCREENSHOT_FRESHNESS_THRESHOLD_MINUTES) {
        return {
          status: 'stale',
          statusLabel: `Stale (>${SCREENSHOT_FRESHNESS_THRESHOLD_MINUTES}m)`,
          instrumentMatch: 'match',
          timestampStatus: 'stale',
          canCombineWithLiveFeed: false,
          freshnessThresholdMinutes: SCREENSHOT_FRESHNESS_THRESHOLD_MINUTES,
          freshnessPolicy,
          comparisonNotes: [
            `Matched ${liveName} (${liveExch}), but chart timestamp (${imgTime}) differs from live feed (${liveLabel}) by ${diffMinutes} min (exceeds ${SCREENSHOT_FRESHNESS_THRESHOLD_MINUTES}-min freshness threshold).`,
          ],
          conflicts: [
            `Stale screenshot: Image chart time is ${imgTime} vs live terminal time ${liveLabel} (${diffMinutes} min difference > ${SCREENSHOT_FRESHNESS_THRESHOLD_MINUTES} min threshold).`,
          ],
          missingForMatch: [],
        };
      }
      if (isDailyTf && chartParsed.dateKey && liveParsed.dateKey && chartParsed.dateKey !== liveParsed.dateKey) {
        return {
          status: 'stale',
          statusLabel: 'Stale (Date)',
          instrumentMatch: 'match',
          timestampStatus: 'stale',
          canCombineWithLiveFeed: false,
          freshnessThresholdMinutes: SCREENSHOT_FRESHNESS_THRESHOLD_MINUTES,
          freshnessPolicy,
          comparisonNotes: [
            `Matched ${liveName} (${liveExch}), but daily chart date (${chartParsed.dateKey}) does not match live feed date (${liveParsed.dateKey}).`,
          ],
          conflicts: [
            `Stale daily chart: Image date ${chartParsed.dateKey} vs live feed date ${liveParsed.dateKey}.`,
          ],
          missingForMatch: [],
        };
      }

      // Timestamps are fresh within threshold -> compare legible price if available
      const imgPrice = parseNumericPrice(imgPriceRaw);
      if (imgPrice !== null && liveSpot !== null) {
        const pctDiff = (Math.abs(imgPrice - liveSpot) / liveSpot) * 100;
        if (pctDiff > 0.5) {
          return {
            status: 'conflict',
            statusLabel: 'Conflict',
            instrumentMatch: 'match',
            timestampStatus: 'aligned',
            canCombineWithLiveFeed: false,
            freshnessThresholdMinutes: SCREENSHOT_FRESHNESS_THRESHOLD_MINUTES,
            freshnessPolicy,
            comparisonNotes: [
              `Matched ${liveName} (${liveExch}) within ${diffMinutes} min, but legible prices diverge by ${pctDiff.toFixed(2)}%.`,
            ],
            conflicts: [
              `Price conflict: Image price ${imgPriceRaw} (@ ${imgTime}) vs live spot ${liveSpot.toLocaleString('en-IN')} (@ ${liveLabel}) — ${pctDiff.toFixed(2)}% divergence.`,
            ],
            missingForMatch: [],
          };
        }
      }

      return {
        status: 'aligned',
        statusLabel: 'Aligned w/ Live',
        instrumentMatch: 'match',
        timestampStatus: 'aligned',
        canCombineWithLiveFeed: true,
        freshnessThresholdMinutes: SCREENSHOT_FRESHNESS_THRESHOLD_MINUTES,
        freshnessPolicy,
        comparisonNotes: [
          `Matched ${liveName} (${liveExch}): image @ ${imgTime}${imgPriceRaw !== 'Not shown' ? ` (${imgPriceRaw})` : ''} vs live @ ${liveLabel}${liveSpot ? ` (${liveSpot.toLocaleString('en-IN')})` : ''} — delta ${diffMinutes} min (within ${SCREENSHOT_FRESHNESS_THRESHOLD_MINUTES}-min threshold).`,
        ],
        conflicts: [],
        missingForMatch: [],
      };
    }

    // Date-only comparison when both are EOD/Daily
    if (isDailyTf && chartParsed.dateKey && (liveParsed.dateKey || /^\d{4}-\d{2}-\d{2}$/.test(liveDate))) {
      const liveDateKey = liveParsed.dateKey || liveDate;
      if (chartParsed.dateKey !== liveDateKey) {
        return {
          status: 'stale',
          statusLabel: 'Stale (Date)',
          instrumentMatch: 'match',
          timestampStatus: 'stale',
          canCombineWithLiveFeed: false,
          freshnessThresholdMinutes: SCREENSHOT_FRESHNESS_THRESHOLD_MINUTES,
          freshnessPolicy,
          comparisonNotes: [
            `Matched ${liveName} (${liveExch}), but chart date ${chartParsed.dateKey} differs from live feed date ${liveDateKey}.`,
          ],
          conflicts: [
            `Stale daily chart: Image date ${chartParsed.dateKey} vs live feed date ${liveDateKey}.`,
          ],
          missingForMatch: [],
        };
      }
      return {
        status: 'aligned',
        statusLabel: 'Aligned w/ Live',
        instrumentMatch: 'match',
        timestampStatus: 'aligned',
        canCombineWithLiveFeed: true,
        freshnessThresholdMinutes: SCREENSHOT_FRESHNESS_THRESHOLD_MINUTES,
        freshnessPolicy,
        comparisonNotes: [
          `Matched ${liveName} (${liveExch}) daily chart for ${chartParsed.dateKey} against live EOD feed (${liveLabel}).`,
        ],
        conflicts: [],
        missingForMatch: [],
      };
    }

    // Instrument & exchange matched, but chart or live timestamp lacks comparable full date+time
    return {
      status: 'unmatched_unverified',
      statusLabel: 'Unmatched / unverified',
      instrumentMatch: 'match',
      timestampStatus: 'uncomparable',
      canCombineWithLiveFeed: false,
      freshnessThresholdMinutes: SCREENSHOT_FRESHNESS_THRESHOLD_MINUTES,
      freshnessPolicy,
      comparisonNotes: [
        `Instrument ${imgInst} (${imgExch}) matches active tab, but timestamps are not directly comparable (image: "${imgTime}" vs live: "${liveLabel}"). Live comparison skipped.`,
      ],
      conflicts: [],
      missingForMatch: ['comparable full date+time on both image and live feed'],
    };
  }

  const VISION_REPORT_SCHEMA: Schema = {
    type: Type.OBJECT,
    required: ['legibility', 'extracted', 'trendAndBias', 'report'],
    properties: {
      legibility: {
        type: Type.OBJECT,
        required: ['readable', 'imageKind', 'qualitySummary', 'unreadableOrMissing'],
        properties: {
          readable: { type: Type.BOOLEAN, description: 'False if blank, blurry, non-financial, or visual chart/table bars cannot be discerned.' },
          imageKind: { type: Type.STRING, description: 'One of: chart, option_chain, hybrid, unreadable, non_market' },
          qualitySummary: { type: Type.STRING, description: 'Short factual assessment of image resolution and label legibility.' },
          unreadableOrMissing: { type: Type.ARRAY, items: { type: Type.STRING } },
        },
      },
      extracted: {
        type: Type.OBJECT,
        required: [
          'instrument',
          'exchange',
          'timeframe',
          'chartType',
          'chartMarketTime',
          'chartTimestampIso',
          'lastPrice',
          'broadTrend',
          'latestCandleDirection',
          'recentPriceAction',
          'sessionAndLabels',
          'visibleIndicators',
          'drawingsAndLevels',
          'candlePatternsAndStructure',
          'cannotVerifyFromImage',
          'optionChain',
        ],
        properties: {
          instrument: { type: Type.STRING, description: 'ONLY from text legible inside image pixels (never from filename). Else "Not shown" or "Unreadable".' },
          exchange: { type: Type.STRING, description: 'ONLY from text legible inside image pixels (NSE, BSE, NFO, BFO). Else "Not shown".' },
          timeframe: { type: Type.STRING, description: 'ONLY legible chart timeframe (e.g. 5m, 15m, Daily). Else "Not shown".' },
          chartType: { type: Type.STRING, description: 'e.g. Candlestick, Heikin Ashi, Line, Option Chain Table, or "Not shown"' },
          chartMarketTime: { type: Type.STRING, description: 'ONLY date/time text legible inside the chart axes/header (NEVER filename or upload/capture time). Else "Not shown".' },
          chartTimestampIso: { type: Type.STRING, description: 'ISO-8601 +05:30 ONLY if full date AND time are explicitly legible inside chart; otherwise "Not shown".' },
          lastPrice: { type: Type.STRING, description: 'Legible current/last price with original units, else "Unreadable" or "Not shown"' },
          broadTrend: { type: Type.STRING, description: 'Broader overall visual direction across the chart (e.g. "Rising overall", "Falling overall", "Sideways / range-bound", "Not shown").' },
          latestCandleDirection: { type: Type.STRING, description: 'Direction/size of the final/latest visible candle(s) (e.g. "Bearish (large red final candle)", "Bullish", "Doji", "Not shown").' },
          recentPriceAction: { type: Type.STRING, description: 'Specific short-term observation at right edge, explicitly distinguishing sloped trendlines (e.g. rising dashed trendline) from flat horizontal price levels if both are tested; never merge them into "horizontal/dashed".' },
          sessionAndLabels: { type: Type.ARRAY, items: { type: Type.STRING } },
          visibleIndicators: { type: Type.ARRAY, items: { type: Type.STRING } },
          drawingsAndLevels: { type: Type.ARRAY, items: { type: Type.STRING }, description: 'List sloped trendlines (e.g. rising dashed trendline) and flat horizontal price levels separately; never label two distinct lines as "horizontal/dashed".' },
          candlePatternsAndStructure: { type: Type.ARRAY, items: { type: Type.STRING } },
          cannotVerifyFromImage: { type: Type.ARRAY, items: { type: Type.STRING }, description: 'Explicit list of missing/unreadable fields, unshown indicator values, missing options/F&O context, or unconfirmed break/reversal status.' },
          optionChain: {
            type: Type.OBJECT,
            required: ['detected', 'headerSummary', 'expiryVisible', 'visibleColumns', 'rows'],
            properties: {
              detected: { type: Type.BOOLEAN },
              headerSummary: { type: Type.STRING },
              expiryVisible: { type: Type.STRING },
              visibleColumns: { type: Type.ARRAY, items: { type: Type.STRING } },
              rows: {
                type: Type.ARRAY,
                items: {
                  type: Type.OBJECT,
                  required: ['strike', 'callOI', 'callChgOI', 'callVol', 'callIV', 'callLTP', 'putLTP', 'putIV', 'putVol', 'putChgOI', 'putOI'],
                  properties: {
                    strike: { type: Type.STRING },
                    callOI: { type: Type.STRING },
                    callChgOI: { type: Type.STRING },
                    callVol: { type: Type.STRING },
                    callIV: { type: Type.STRING },
                    callLTP: { type: Type.STRING },
                    putLTP: { type: Type.STRING },
                    putIV: { type: Type.STRING },
                    putVol: { type: Type.STRING },
                    putChgOI: { type: Type.STRING },
                    putOI: { type: Type.STRING },
                  },
                },
              },
            },
          },
        },
      },
      trendAndBias: {
        type: Type.OBJECT,
        required: ['qualitativeBias', 'biasEvidence', 'broadTrendSummary', 'recentActionSummary', 'isBreakOrReversalConfirmed', 'confirmationExplanation'],
        properties: {
          qualitativeBias: { type: Type.STRING, description: 'Qualitative directional assessment ONLY (NO percentages! e.g. "Neutral, with recent bearish pressure", "Cautiously bullish above support", "Unverified / insufficient chart labels").' },
          biasEvidence: { type: Type.STRING, description: 'Concrete visible chart evidence supporting qualitativeBias.' },
          broadTrendSummary: { type: Type.STRING, description: 'Interpretation of the broader visible sequence separately from the latest candle.' },
          recentActionSummary: { type: Type.STRING, description: 'Interpretation of latest candle / short-term move (e.g. sharp final red candle near rising dashed line as bearish pressure or possible test, not a confirmed reversal).' },
          isBreakOrReversalConfirmed: { type: Type.BOOLEAN },
          confirmationExplanation: { type: Type.STRING },
        },
      },
      report: {
        type: Type.OBJECT,
        required: [
          'title',
          'visibleFacts',
          'technicalInterpretation',
          'smcObservations',
          'bullishScenario',
          'bearishScenario',
          'neutralScenario',
          'cannotVerify',
          'confidence',
          'disclaimer',
        ],
        properties: {
          title: { type: Type.STRING },
          visibleFacts: { type: Type.ARRAY, items: { type: Type.STRING }, description: 'Direct observations strictly labeled by source (e.g. "[Image Observation] ...").' },
          technicalInterpretation: { type: Type.STRING, description: 'Clearly labeled interpretation distinguishing broader visible trend from recent price action.' },
          smcObservations: { type: Type.STRING },
          bullishScenario: {
            type: Type.OBJECT,
            required: ['conditionAndEvidence', 'keyLevels', 'invalidation', 'derivedLevelsNote'],
            properties: {
              conditionAndEvidence: { type: Type.STRING },
              keyLevels: { type: Type.STRING },
              invalidation: { type: Type.STRING },
              derivedLevelsNote: { type: Type.STRING },
            },
          },
          bearishScenario: {
            type: Type.OBJECT,
            required: ['conditionAndEvidence', 'keyLevels', 'invalidation', 'derivedLevelsNote'],
            properties: {
              conditionAndEvidence: { type: Type.STRING },
              keyLevels: { type: Type.STRING },
              invalidation: { type: Type.STRING },
              derivedLevelsNote: { type: Type.STRING },
            },
          },
          neutralScenario: {
            type: Type.OBJECT,
            required: ['conditionAndEvidence', 'keyLevels', 'invalidation'],
            properties: {
              conditionAndEvidence: { type: Type.STRING },
              keyLevels: { type: Type.STRING },
              invalidation: { type: Type.STRING },
            },
          },
          cannotVerify: { type: Type.ARRAY, items: { type: Type.STRING } },
          confidence: {
            type: Type.OBJECT,
            required: ['level', 'explanation'],
            properties: {
              level: { type: Type.STRING, description: 'Low | Medium | High (analytical/readout confidence, kept separate from directional bias, NO directional win %).' },
              explanation: { type: Type.STRING },
            },
          },
          disclaimer: { type: Type.STRING },
        },
      },
    },
  };

  function mapGeminiError(err: any): { status: number; message: string } {
    let raw = String(err?.message || err || 'AI service request failed').trim();
    let parsedCode = Number(err?.status || err?.code || 0);
    if (raw.startsWith('{')) {
      try {
        const j = JSON.parse(raw);
        if (j?.error?.message) raw = String(j.error.message);
        if (j?.error?.code) parsedCode = Number(j.error.code);
      } catch {}
    }
    if (parsedCode === 403 || /PERMISSION_DENIED/i.test(raw)) {
      return { status: 403, message: 'Gemini API permission denied. Check GEMINI_API_KEY in Settings > Secrets.' };
    }
    if (parsedCode === 429 || /RESOURCE_EXHAUSTED|quota/i.test(raw)) {
      return { status: 429, message: 'Gemini API rate/quota limit reached. Please wait a moment and try again.' };
    }
    if (parsedCode === 503 || /UNAVAILABLE|high demand/i.test(raw)) {
      return { status: 503, message: 'AI model is temporarily busy due to high demand. Please retry in a few seconds.' };
    }
    if (parsedCode === 400 || /INVALID_ARGUMENT|API_KEY_INVALID/i.test(raw)) {
      return { status: 400, message: `Gemini request rejected: ${raw}` };
    }
    return { status: 502, message: raw };
  }

  async function generateContentWithRetry(
    ai: GoogleGenAI,
    contents: any,
    config: Record<string, any>,
  ): Promise<{ response: any; model: string }> {
    const attempts: Array<{ model: string; delayMs: number }> = [
      { model: 'gemini-4-hydrogen', delayMs: 0 },
      { model: 'gemini-4-hydrogen', delayMs: 400 },
      { model: 'gemini-3.5-flash-lite', delayMs: 150 },
    ];
    let lastErr: any = null;
    for (let idx = 0; idx < attempts.length; idx++) {
      const step = attempts[idx];
      if (step.delayMs > 0) {
        await new Promise((r) => setTimeout(r, step.delayMs));
      }
      try {
        const response = await ai.models.generateContent({
          model: step.model,
          contents,
          config: {
            ...config,
            abortSignal: AbortSignal.timeout(22_000),
          },
        });
        return { response, model: step.model };
      } catch (err: any) {
        lastErr = err;
        const msg = String(err?.message || err || '');
        const isQuota = /429|RESOURCE_EXHAUSTED|quota/i.test(msg);
        const isTransient = /503|500|UNAVAILABLE|high demand|overloaded|timed out|AbortError|timeout/i.test(msg);
        if (isQuota && !config?.tools && step.model !== 'gemini-3.5-flash-lite') {
          // Jump straight to the fallback model on RPM quota
          while (idx + 1 < attempts.length && attempts[idx + 1].model === step.model) {
            idx++;
          }
          continue;
        }
        if (!isTransient) throw err;
      }
    }
    throw lastErr;
  }

  app.get('/api/broker/status', (req, res) => {
    sendJsonFast(req, res, { ok: true, ...brokerHub.getPublicStatus() });
  });

  app.post('/api/broker/connect', async (req, res) => {
    if (!isSameOriginRequest(req)) {
      res.status(403).json({ ok: false, error: 'Cross-origin request rejected' });
      return;
    }
    const clientIp = req.ip || req.socket.remoteAddress || 'unknown';
    if (!checkRateLimit(`broker:${clientIp}`, 30)) {
      res.status(429).json({ ok: false, error: 'Rate limit exceeded. Please wait a moment.' });
      return;
    }
    try {
      const body = req.body || {};
      const providerRaw = String(body.provider || 'none').trim();
      if (!['none', 'public', 'upstox', 'dhan'].includes(providerRaw)) {
        res.status(400).json({ ok: false, error: 'Unsupported broker provider' });
        return;
      }
      const symbolRaw = typeof body.symbol === 'string' ? body.symbol.trim() : undefined;
      if (symbolRaw && !isValidMarketSymbol(symbolRaw)) {
        res.status(400).json({ ok: false, error: 'Unsupported market symbol' });
        return;
      }
      const upstoxToken = typeof body.upstoxToken === 'string' ? body.upstoxToken.trim() : undefined;
      const dhanClientId = typeof body.dhanClientId === 'string' ? body.dhanClientId.trim() : undefined;
      const dhanToken = typeof body.dhanToken === 'string' ? body.dhanToken.trim() : undefined;
      if ((upstoxToken && upstoxToken.length > 4096) || (dhanToken && dhanToken.length > 4096) || (dhanClientId && dhanClientId.length > 64)) {
        res.status(400).json({ ok: false, error: 'Invalid credential length' });
        return;
      }

      const status = await brokerHub.connect({
        provider: providerRaw as BrokerProvider,
        upstoxToken,
        dhanClientId,
        dhanToken,
        symbol: symbolRaw,
      });
      sendJsonFast(req, res, { ok: true, ...status });
    } catch (err: any) {
      res.status(400).json({ ok: false, error: err?.message || 'Invalid broker configuration' });
    }
  });

  app.post('/api/broker/disconnect', (req, res) => {
    if (!isSameOriginRequest(req)) {
      res.status(403).json({ ok: false, error: 'Cross-origin request rejected' });
      return;
    }
    brokerHub.disconnect();
    sendJsonFast(req, res, { ok: true, ...brokerHub.getPublicStatus() });
  });

  app.post('/api/ai/vision-analyze', async (req, res) => {
    if (!isSameOriginRequest(req)) {
      res.status(403).json({ ok: false, error: 'Cross-origin request rejected' });
      return;
    }
    const clientIp = req.ip || req.socket.remoteAddress || 'unknown';
    if (!checkRateLimit(`ai-vision:${clientIp}`, 20)) {
      res.status(429).json({ ok: false, error: 'AI vision rate limit exceeded. Please wait a minute.' });
      return;
    }
    const ai = getServerGeminiClient();
    if (!ai) {
      res.status(503).json({ ok: false, error: 'Gemini AI key is not configured on the server (Settings > Secrets).' });
      return;
    }

    const body = req.body || {};
    const liveOnly = Boolean(body.liveOnly && !body.imageBase64);
    let imagePart: { inlineData: { mimeType: 'image/png' | 'image/jpeg' | 'image/webp'; data: string } } | null = null;
    if (!liveOnly) {
      const check = validateUploadedImage(body.imageBase64, body.imageMime);
      if (check.ok === false) {
        res.status(400).json({ ok: false, error: check.error });
        return;
      }
      imagePart = { inlineData: { mimeType: check.mimeType, data: check.data } };
    }

    const liveCtx = typeof body.liveContext === 'object' && body.liveContext ? body.liveContext : {};
    const safeFileName = typeof body.fileName === 'string' ? body.fileName.replace(/[^\w.\- ()]/g, '').slice(0, 120) : 'screenshot';
    const uploadCaptureTimeIst = typeof body.uploadCaptureTimeIst === 'string' ? body.uploadCaptureTimeIst.slice(0, 64) : '';
    const fileLastModifiedIst = typeof body.fileLastModifiedIst === 'string' ? body.fileLastModifiedIst.slice(0, 64) : '';
    const serializedLive = JSON.stringify(liveCtx).slice(0, 4500);
    const analyzedAtIst = new Date().toLocaleString('en-IN', {
      timeZone: 'Asia/Kolkata',
      day: '2-digit',
      month: 'short',
      year: 'numeric',
      hour: '2-digit',
      minute: '2-digit',
      second: '2-digit',
      hour12: false,
    }) + ' IST';

    const systemInstruction = `You are a strict institutional quantitative chart and option-chain vision analyst for Indian equity index derivatives (NSE & BSE).
STRICT RULES:
1. Extract ONLY values that are clearly legible INSIDE the image pixels (when an image is attached). Preserve exact original units and labels. NEVER copy values from the live terminal context or filename into "extracted".
2. Mark blurry/occluded items as "Unreadable" and absent items as "Not shown". Treat capture/upload metadata as separate from chart market time — if the chart image itself does not display a date/time label, set chartMarketTime = "Not shown" and chartTimestampIso = "Not shown".
3. Never infer unseen indicator values, unseen option-chain strikes/OI, or unseen market context. List missing/unreadable/unverifiable items explicitly in extracted.cannotVerifyFromImage and report.cannotVerify.
4. Distinguish time horizons and chart geometry cleanly:
   - Report extracted.broadTrend / trendAndBias.broadTrendSummary (overall visible direction across the chart) SEPARATELY from extracted.latestCandleDirection / extracted.recentPriceAction / trendAndBias.recentActionSummary.
   - Distinguish sloped/diagonal trendlines (e.g., a rising dashed trendline) from flat horizontal price levels/lines (e.g., a horizontal support/reference level). NEVER combine them into ambiguous phrasing like "horizontal/dashed" — if the final candle tests both a rising dashed trendline and a horizontal price level, describe each line separately.
   - Do NOT call a trendline break or reversal confirmed unless clear follow-through confirmation is visible; otherwise set isBreakOrReversalConfirmed = false and explain why it is only a test or unconfirmed pressure.
5. NO UNSUPPORTED PERCENTAGES: Never output directional Bullish % / Bearish % probabilities (such as "52% Bullish / 48% Bearish"). Instead give a clearly labeled qualitative bias (e.g., "Neutral, with recent bearish pressure", "Rising overall, testing support", or "Unverified / insufficient chart labels") backed strictly by visible evidence.
6. Keep report.confidence ("Low" | "Medium" | "High") strictly about readout/analytical confidence given missing labels or unconfirmed price action, completely separate from directional bias. Never imply a visual estimate is a measured probability.
7. Discuss Order Blocks (OB), Fair Value Gaps (FVG), or Liquidity Sweeps ONLY when clearly visible; otherwise write "Not visually evidenced in screenshot". Give entry/stop/target notes ONLY when derivable from legible prices on the chart/chain; otherwise state "Not derivable from readable levels". Always include a non-advisory disclaimer.`;

    const promptText = imagePart
      ? `Inspect ONLY the attached chart or option-chain image pixels first. Do NOT borrow instrument names, prices, indicators, or timestamps from the live terminal context below into "extracted" — if a label is absent in the image pixels, output "Not shown".

Instructions:
- Extract legible instrument, exchange, timeframe, chartType, chartMarketTime (inside image only), chartTimestampIso (only if full date+time is visible inside image), lastPrice, visibleIndicators, drawingsAndLevels, and optionChain (only if an option-chain table is visible).
- Clearly distinguish sloped trendlines (e.g., a rising dashed trendline) from flat horizontal price levels in drawingsAndLevels, recentPriceAction, and technicalInterpretation — never merge them as "horizontal/dashed".
- Analyze broadTrend separately from latestCandleDirection and recentPriceAction. If a chart rises overall and ends with a large red candle near a rising dashed trendline and/or horizontal price level, describe both the broader rise and the recent bearish pressure / possible test rather than calling it a confirmed reversal.
- Provide qualitativeBias (NO directional percentages!) with visible evidence, clearly labeled visibleFacts ("Source: Uploaded Screenshot"), separate technicalInterpretation, qualitative bullish/bearish/neutral conditional scenarios (NO probability percentages), cannotVerify items, and separate confidence level + brief explanation.

LIVE TERMINAL CONTEXT (reference ONLY for non-image liveOnly mode; NEVER use this to fill missing image OCR fields):
${serializedLive}`
      : `No screenshot is attached (liveOnly=true). Explain ONLY the verified LIVE TERMINAL CONTEXT below without inventing unseen chart bars, indicators, or option strikes. State clearly in extracted.cannotVerifyFromImage and report.cannotVerify that no screenshot is attached. Avoid uncalibrated directional win percentages; use qualitative bias and separate confidence explanation.

LIVE TERMINAL CONTEXT:
${serializedLive}`;

    const contents = imagePart
      ? { parts: [imagePart, { text: promptText }] }
      : promptText;

    try {
      const { response, model } = await generateContentWithRetry(ai, contents, {
        systemInstruction,
        responseMimeType: 'application/json',
        responseSchema: VISION_REPORT_SCHEMA,
        thinkingConfig: { thinkingLevel: ThinkingLevel.LOW },
      });
      const rawText = (response.text || '').trim();
      if (!rawText) {
        res.status(502).json({ ok: false, error: 'AI returned an empty analysis response.' });
        return;
      }
      const parsed = JSON.parse(rawText);
      const sourceReconciliation = reconcileScreenshotWithLiveFeed(
        parsed?.extracted || {},
        parsed?.legibility || { readable: false },
        liveCtx,
        liveOnly,
      );
      parsed.sourceReconciliation = sourceReconciliation;
      parsed.captureMetadata = {
        fileName: liveOnly ? null : safeFileName,
        uploadedAtIst: uploadCaptureTimeIst || analyzedAtIst,
        fileLastModifiedIst: fileLastModifiedIst || null,
        note: 'Capture/upload metadata reflects when the screenshot file was uploaded or saved, NOT chart market time.',
      };
      sendJsonFast(req, res, {
        ok: true,
        analyzedAtIst,
        model,
        liveOnly,
        analysis: parsed,
      });
    } catch (err: any) {
      const mapped = mapGeminiError(err);
      res.status(mapped.status).json({ ok: false, error: mapped.message });
    }
  });

  app.post('/api/ai/analyze', async (req, res) => {
    if (!isSameOriginRequest(req)) {
      res.status(403).json({ ok: false, error: 'Cross-origin request rejected' });
      return;
    }
    const clientIp = req.ip || req.socket.remoteAddress || 'unknown';
    if (!checkRateLimit(`ai:${clientIp}`, 20)) {
      res.status(429).json({ ok: false, error: 'AI rate limit exceeded. Please wait a minute.' });
      return;
    }
    const ai = getServerGeminiClient();
    if (!ai) {
      res.status(503).json({ ok: false, error: 'Gemini AI key is not configured on the server (Settings > Secrets).' });
      return;
    }
    const body = req.body || {};
    const prompt = typeof body.prompt === 'string' ? body.prompt.trim() : '';
    if (!prompt || prompt.length > 12000) {
      res.status(400).json({ ok: false, error: 'Invalid prompt payload.' });
      return;
    }
    const parts: any[] = [{ text: prompt }];
    if (typeof body.imageBase64 === 'string' && body.imageBase64.trim().length > 0) {
      const check = validateUploadedImage(body.imageBase64, body.imageMime);
      if (check.ok === false) {
        res.status(400).json({ ok: false, error: check.error });
        return;
      }
      parts.unshift({ inlineData: { mimeType: check.mimeType, data: check.data } });
    }
    try {
      let response: any;
      let model = 'gemini-4-hydrogen';
      let webSearchAvailable = true;
      try {
        const out = await generateContentWithRetry(
          ai,
          parts.length === 1 ? prompt : { parts },
          {
            tools: [{ googleSearch: {} }],
            thinkingConfig: { thinkingLevel: ThinkingLevel.LOW },
          },
        );
        response = out.response;
        model = out.model;
      } catch (searchErr: any) {
        const msg = String(searchErr?.message || searchErr || '');
        if (!/429|RESOURCE_EXHAUSTED|quota/i.test(msg)) {
          throw searchErr;
        }
        webSearchAvailable = false;
        const fallbackParts = parts.map((p, idx) =>
          idx === parts.length - 1 && p.text
            ? {
                text: `${p.text}\n\nNOTE: Live web search grounding is temporarily unavailable (quota limit). Answer strictly from the uploaded screenshot (if attached) and the LIVE TERMINAL CONTEXT above. Clearly state that external web search is unavailable and do not invent live prices.`,
              }
            : p,
        );
        const out = await generateContentWithRetry(
          ai,
          fallbackParts.length === 1 ? fallbackParts[0].text : { parts: fallbackParts },
          {
            thinkingConfig: { thinkingLevel: ThinkingLevel.LOW },
          },
        );
        response = out.response;
        model = out.model;
      }
      sendJsonFast(req, res, {
        ok: true,
        model,
        webSearchAvailable,
        data: {
          text: response.text || '',
          candidates: response.candidates || [],
        },
      });
    } catch (err: any) {
      const mapped = mapGeminiError(err);
      res.status(mapped.status).json({ ok: false, error: mapped.message });
    }
  });

  app.get('/api/nse/option-chain', async (req, res) => {
    const symbolRaw = typeof req.query.symbol === 'string' ? req.query.symbol.trim() : 'NIFTY';
    if (!isValidMarketSymbol(symbolRaw)) {
      res.status(400).json({ ok: false, error: 'Unsupported market symbol' });
      return;
    }
    const expiryRaw = typeof req.query.expiry === 'string' ? req.query.expiry.trim() : undefined;
    if (expiryRaw && !isValidIsoDate(expiryRaw)) {
      res.status(400).json({ ok: false, error: 'Invalid expiry date format (YYYY-MM-DD)' });
      return;
    }
    const forceFresh = req.query.fresh === '1';

    if (brokerHub.hasActiveBroker()) {
      try {
        const data = await brokerHub.fetchOptionChain(symbolRaw, expiryRaw, forceFresh);
        sendJsonFast(req, res, data);
        return;
      } catch (err: any) {
        res.status(502).json({ ok: false, error: err?.message || 'Broker option chain failed', symbol: symbolRaw, expiry: expiryRaw || null });
        return;
      }
    }
    proxyToRelay(req, res);
  });

  app.get('/api/nse/fii-dii', async (req, res) => {
    const fresh = req.query.fresh === '1';
    try {
      const data = await brokerHub.fetchFiiDii(fresh);
      sendJsonFast(req, res, data);
      return;
    } catch {
      // Fallback to NSE Python relay if public sources are unavailable
    }
    proxyToRelay(req, res);
  });

  app.get('/api/market/intraday', async (req, res) => {
    const symbolRaw = typeof req.query.symbol === 'string' ? req.query.symbol.trim() : 'NIFTY';
    if (!isValidMarketSymbol(symbolRaw)) {
      res.status(400).json({ ok: false, error: 'Unsupported market symbol' });
      return;
    }
    const contractIdRaw = typeof req.query.contractId === 'string' ? req.query.contractId.trim() : undefined;
    if (contractIdRaw && !VALID_CONTRACT_RE.test(contractIdRaw)) {
      res.status(400).json({ ok: false, error: 'Invalid contractId' });
      return;
    }
    try {
      const data = await brokerHub.fetchIntradayCandles(symbolRaw, contractIdRaw);
      sendJsonFast(req, res, data);
    } catch (err: any) {
      res.status(502).json({ ok: false, error: err?.message || 'Intraday candles unavailable', symbol: symbolRaw });
    }
  });

  app.get('/api/market/benchmarks', async (req, res) => {
    const fresh = req.query.fresh === '1';
    try {
      const data = await brokerHub.fetchBenchmarks(fresh);
      sendJsonFast(req, res, data);
    } catch (err: any) {
      res.status(502).json({ ok: false, error: err?.message || 'Market benchmark feed unavailable' });
    }
  });

  app.get('/api/health', proxyToRelay);
  app.get('/api/nse/*', proxyToRelay);
  app.get('/api/nse', proxyToRelay);

  if (process.env.NODE_ENV !== 'production') {
    const { createServer: createViteServer } = await import('vite');
    const vite = await createViteServer({
      server: { middlewareMode: true, hmr: false },
      appType: 'spa',
    });
    app.use(vite.middlewares);
  } else {
    const distDir = path.resolve(__dirname, 'dist');
    app.use(express.static(distDir));
    app.get('*', (_req, res) => {
      res.sendFile(path.join(distDir, 'index.html'));
    });
  }

  server.listen(PORT, '0.0.0.0', () => {
    console.log(`NSE Live Quant Terminal server listening on http://0.0.0.0:${PORT}`);
    brokerHub.prewarm();
  });

  const shutdown = () => {
    brokerHub.shutdown();
    server.close();
    if (relayProcess && !relayProcess.killed) {
      relayProcess.kill('SIGTERM');
    }
    process.exit(0);
  };

  process.on('SIGINT', shutdown);
  process.on('SIGTERM', shutdown);
}

startServer().catch((err) => {
  console.error('Failed to start server:', err);
  process.exit(1);
});
