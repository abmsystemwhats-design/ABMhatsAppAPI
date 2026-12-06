// ABM_WHATSAPP_API_VERSION=2.1.0
// ============================================================
//  ABM WhatsApp API - Baileys Engine
//  Changes in 2.1.0:
//   • API Key auth (optional) + Rate limiting
//   • Webhook retry queue with exponential backoff
//   • Better LID→PN resolution (signalRepository + cache)
//   • Incoming media download (optional)
//   • Auto read receipts, typing indicators
//   • Unified /send with type routing (text/media/location/...)
//   • Message deduplication + /metrics endpoint
// ============================================================
import express from 'express';
import cors from 'cors';
import qrcode from 'qrcode';
import fs from 'fs';
import path from 'path';
import crypto from 'crypto';
import { fileURLToPath } from 'url';
import pino from 'pino';
import {
  default as makeWASocket,
  useMultiFileAuthState,
  DisconnectReason,
  makeCacheableSignalKeyStore,
  fetchLatestBaileysVersion,
  downloadMediaMessage,
  Browsers
} from '@whiskeysockets/baileys';

const __filename = fileURLToPath(import.meta.url);
const __dirname  = path.dirname(__filename);

console.log('[INIT] Baileys v7 loaded (ESM) — API v2.1.0');

// ═══════════════════════════════════════════════════════════
//  Configuration (env)
// ═══════════════════════════════════════════════════════════
const PORT              = parseInt(process.env.PORT || '8080', 10);
const SESSION           = process.env.SESSION_NAME || 'default';
const AUTH              = path.join(__dirname, 'baileys_auth', 'session-' + SESSION);
const API_KEY           = process.env.API_KEY || '';            // optional
const RATE_LIMIT_RPM    = parseInt(process.env.RATE_LIMIT_RPM || '120', 10);
const BOT_PORT          = parseInt(process.env.BOT_PORT || '5001', 10);
const WEBHOOK_DISABLED  = process.env.WEBHOOK_DISABLED === 'true';
const WEBHOOK_URL       = WEBHOOK_DISABLED
  ? null
  : (process.env.WEBHOOK_URL || `http://127.0.0.1:${BOT_PORT}/incoming`);
const WEBHOOK_SECRET    = process.env.WEBHOOK_SECRET || '';
const WEBHOOK_RETRY_MAX = parseInt(process.env.WEBHOOK_RETRY_MAX || '5', 10);
const AUTO_READ         = process.env.AUTO_READ === 'true';
const INCOMING_MEDIA_DIR= process.env.INCOMING_MEDIA_DIR || '';  // empty = don't save
const GROUP_ENABLED     = process.env.GROUP_ENABLED === 'true';
const LOG_LEVEL         = process.env.LOG_LEVEL || 'info';

// ═══════════════════════════════════════════════════════════
//  State
// ═══════════════════════════════════════════════════════════
let sock      = null;
let qrData    = '';
let connected = false;
let curState  = 'init';
let booting   = false;
let timer     = null;
let lastAct   = Date.now();
let qrTries   = 0;
let attempts  = 0;

const stats = {
  sent: 0, received: 0, webhookOk: 0, webhookFail: 0,
  lidResolved: 0, lidFailed: 0, dupSkipped: 0, mediaSaved: 0
};

// LID → PN cache
const lidCache = new Map();              // lid -> { pn, ts }
const LID_CACHE_TTL = 60 * 60 * 1000;    // 1h
const contactCache = new Map();          // phone -> pushName
const processedMsgs = new Set();         // message IDs

// Rate limit buckets
const rateBuckets = new Map();           // ip -> { count, resetAt }

const wait = ms => new Promise(r => setTimeout(r, ms));

const logger = pino({ level: 'silent' });
function log(l, m) {
  const ts = new Date().toISOString().substr(11, 8);
  console.log(`[${ts}] [${l}] ${m}`);
}

// ═══════════════════════════════════════════════════════════
//  Middleware
// ═══════════════════════════════════════════════════════════
function authMw(req, res, next) {
  if (!API_KEY) return next();
  const provided = req.header('x-api-key') || req.query.api_key || '';
  if (provided !== API_KEY) {
    return res.status(401).json({ status: 'error', message: 'Unauthorized' });
  }
  next();
}

function rateMw(req, res, next) {
  if (RATE_LIMIT_RPM <= 0) return next();
  const ip = req.ip || req.socket.remoteAddress || 'unknown';
  const now = Date.now();
  let b = rateBuckets.get(ip);
  if (!b || b.resetAt < now) {
    b = { count: 0, resetAt: now + 60000 };
    rateBuckets.set(ip, b);
  }
  b.count++;
  if (b.count > RATE_LIMIT_RPM) {
    return res.status(429).json({ status: 'error', message: 'Rate limit exceeded' });
  }
  next();
}

// ═══════════════════════════════════════════════════════════
//  Filesystem
// ═══════════════════════════════════════════════════════════
function mkAuth() {
  try { fs.mkdirSync(AUTH, { recursive: true }); } catch {}
}

function wipe() {
  log('INFO', 'Wiping session...');
  connected = false;
  qrData    = '';
  qrTries   = 0;
  curState  = 'wiped';
  try { fs.rmSync(AUTH, { recursive: true, force: true }); } catch {}
  mkAuth();
}

// ═══════════════════════════════════════════════════════════
//  Lifecycle
// ═══════════════════════════════════════════════════════════
function sched(ms) {
  if (timer) return;
  ms = Math.max(ms, 5000);
  log('INFO', 'Restart in ' + Math.round(ms / 1000) + 's');
  timer = setTimeout(() => {
    timer = null;
    boot().catch(() => {});
  }, ms);
}

function unsched() {
  if (timer) { clearTimeout(timer); timer = null; }
}

async function cleanup() {
  if (!sock) return;
  try { sock.ev.removeAllListeners(); } catch {}
  try { sock.ws.close(); } catch {}
  try { sock.end(undefined); } catch {}
  sock = null;
}

async function getVersion() {
  try {
    const v = await fetchLatestBaileysVersion();
    if (v && v.version) {
      log('INFO', 'WA version: ' + v.version.join('.'));
      return v.version;
    }
  } catch (e) {
    log('WARN', 'Version fetch: ' + e.message);
  }
  return undefined;
}

// ═══════════════════════════════════════════════════════════
//  LID resolution
// ═══════════════════════════════════════════════════════════
function cacheLid(lid, pn) {
  if (!lid || !pn) return;
  lidCache.set(lid, { pn, ts: Date.now() });
}

function getCachedPn(lid) {
  const e = lidCache.get(lid);
  if (!e) return null;
  if (Date.now() - e.ts > LID_CACHE_TTL) {
    lidCache.delete(lid);
    return null;
  }
  return e.pn;
}

async function resolveLid(lid, msg) {
  // 1) Cache
  const cached = getCachedPn(lid);
  if (cached) { stats.lidResolved++; return cached; }

  // 2) Alt fields on the message key
  const alt = msg?.key?.remoteJidAlt
           || msg?.key?.senderPn
           || msg?.key?.participantPn
           || msg?.key?.participantAlt;
  if (alt && alt.includes('@s.whatsapp.net')) {
    const pn = alt.split('@')[0];
    cacheLid(lid, pn);
    stats.lidResolved++;
    log('INFO', `LID resolved via alt: ${lid} → ${pn}`);
    return pn;
  }

  // 3) signalRepository mapping (Baileys v7)
  try {
    const pn = await sock?.signalRepository?.lidMapping?.getPNForLID?.(lid);
    if (pn && pn.includes('@s.whatsapp.net')) {
      const num = pn.split('@')[0];
      cacheLid(lid, num);
      stats.lidResolved++;
      log('INFO', `LID resolved via signalRepo: ${lid} → ${num}`);
      return num;
    }
  } catch (e) {
    log('WARN', `signalRepo LID lookup failed: ${e.message}`);
  }

  stats.lidFailed++;
  return null;
}

// ═══════════════════════════════════════════════════════════
//  Webhook queue
// ═══════════════════════════════════════════════════════════
async function enqueueWebhook(payload, attempt = 1) {
  if (!WEBHOOK_URL) return;
  try {
    const headers = { 'Content-Type': 'application/json' };
    if (WEBHOOK_SECRET) headers['x-webhook-secret'] = WEBHOOK_SECRET;

    const resp = await fetch(WEBHOOK_URL, {
      method: 'POST',
      headers,
      body: JSON.stringify(payload),
      signal: AbortSignal.timeout(15000)
    });

    if (!resp.ok) throw new Error(`HTTP ${resp.status}`);
    stats.webhookOk++;
  } catch (e) {
    stats.webhookFail++;
    if (attempt < WEBHOOK_RETRY_MAX) {
      const delay = Math.min(1000 * Math.pow(2, attempt), 60000);
      log('WARN', `Webhook retry ${attempt}/${WEBHOOK_RETRY_MAX} in ${delay}ms (${e.message})`);
      setTimeout(() => enqueueWebhook(payload, attempt + 1).catch(() => {}), delay);
    } else {
      log('ERROR', `Webhook permanently failed after ${attempt} attempts: ${e.message}`);
    }
  }
}

// ═══════════════════════════════════════════════════════════
//  Media helpers
// ═══════════════════════════════════════════════════════════
function getMimetype(msg) {
  const m = msg.message || {};
  return m.imageMessage?.mimetype
      || m.videoMessage?.mimetype
      || m.audioMessage?.mimetype
      || m.documentMessage?.mimetype
      || m.stickerMessage?.mimetype
      || null;
}

function mimeToExt(mt) {
  if (!mt) return 'bin';
  const map = {
    'image/jpeg': 'jpg', 'image/png': 'png', 'image/webp': 'webp', 'image/gif': 'gif',
    'video/mp4': 'mp4', 'video/3gpp': '3gp',
    'audio/ogg': 'ogg', 'audio/mp4': 'm4a', 'audio/mpeg': 'mp3',
    'application/pdf': 'pdf'
  };
  return map[mt] || (mt.split('/')[1] || 'bin');
}

async function saveIncomingMedia(msg, mediaType) {
  if (!INCOMING_MEDIA_DIR) return null;
  try {
    if (!fs.existsSync(INCOMING_MEDIA_DIR)) {
      fs.mkdirSync(INCOMING_MEDIA_DIR, { recursive: true });
    }
    const buffer = await downloadMediaMessage(
      msg, 'buffer', {},
      { logger, reuploadRequest: sock.updateMediaMessage }
    );
    const mt   = getMimetype(msg) || 'application/octet-stream';
    const ext  = mimeToExt(mt);
    const fn   = `${Date.now()}_${crypto.randomBytes(4).toString('hex')}.${ext}`;
    const fp   = path.join(INCOMING_MEDIA_DIR, fn);
    fs.writeFileSync(fp, buffer);
    stats.mediaSaved++;
    return { path: fp, size: buffer.length, mimetype: mt };
  } catch (e) {
    log('WARN', `saveIncomingMedia: ${e.message}`);
    return null;
  }
}

// ═══════════════════════════════════════════════════════════
//  Incoming message handler
// ═══════════════════════════════════════════════════════════
function isDuplicate(id) {
  if (!id) return false;
  if (processedMsgs.has(id)) { stats.dupSkipped++; return true; }
  processedMsgs.add(id);
  if (processedMsgs.size > 2000) {
    const first = processedMsgs.values().next().value;
    processedMsgs.delete(first);
  }
  return false;
}

async function handleIncoming(msg) {
  if (msg.key.fromMe) return;

  const remoteJid = msg.key.remoteJid || '';
  if (remoteJid === 'status@broadcast') return;
  if (!GROUP_ENABLED && remoteJid.includes('@g.us')) return;
  if (remoteJid.includes('@broadcast')) return;

  if (isDuplicate(msg.key.id)) return;

  // Text extraction
  const text = msg.message?.conversation
            || msg.message?.extendedTextMessage?.text
            || msg.message?.imageMessage?.caption
            || msg.message?.videoMessage?.caption
            || msg.message?.documentMessage?.caption
            || '';

  const mediaType = msg.message?.imageMessage   ? 'image'
                  : msg.message?.videoMessage   ? 'video'
                  : msg.message?.audioMessage   ? 'audio'
                  : msg.message?.documentMessage? 'document'
                  : msg.message?.stickerMessage ? 'sticker'
                  : null;

  if (!text && !mediaType) return;

  // Resolve sender
  let sender = null;
  let senderJid = null;

  if (remoteJid.includes('@lid')) {
    sender = await resolveLid(remoteJid, msg);
    senderJid = remoteJid;
    if (!sender) {
      log('WARN', `Skipping LID message (unresolved): ${remoteJid}`);
      return;
    }
  } else if (remoteJid.includes('@s.whatsapp.net')) {
    sender = remoteJid.split('@')[0];
    senderJid = remoteJid;
  } else if (remoteJid.includes('@g.us')) {
    const part = msg.key.participant || msg.key.participantAlt;
    if (part?.includes('@s.whatsapp.net')) {
      sender = part.split('@')[0];
      senderJid = part;
    }
  }

  if (!sender) return;

  if (msg.pushName) contactCache.set(sender, msg.pushName);

  // Quoted message info
  const ctxInfo = msg.message?.extendedTextMessage?.contextInfo
               || msg.message?.imageMessage?.contextInfo
               || msg.message?.videoMessage?.contextInfo;
  const quotedId   = ctxInfo?.stanzaId || null;
  const quotedText = ctxInfo?.quotedMessage?.conversation
                  || ctxInfo?.quotedMessage?.extendedTextMessage?.text
                  || '';

  // Auto-read
  if (AUTO_READ) {
    try { await sock.readMessages([msg.key]); } catch {}
  }

  // Save media
  let mediaInfo = null;
  if (mediaType && INCOMING_MEDIA_DIR) {
    mediaInfo = await saveIncomingMedia(msg, mediaType);
  }

  stats.received++;

  const payload = {
    phone:        sender,
    message:      text.trim(),
    timestamp:    Date.now(),
    pushName:     msg.pushName || contactCache.get(sender) || '',
    messageId:    msg.key.id || '',
    isGroup:      remoteJid.includes('@g.us'),
    chatJid:      remoteJid,
    senderJid,
    mediaType,
    mediaInfo,
    quotedMessageId: quotedId,
    quotedText
  };

  log('INFO', `← ${sender}${mediaType ? ' [' + mediaType + ']' : ''}: ${(text || '(media)').slice(0, 60)}`);
  await enqueueWebhook(payload);
}

// ═══════════════════════════════════════════════════════════
//  Boot
// ═══════════════════════════════════════════════════════════
async function boot() {
  if (booting) return;
  booting = true;
  unsched();
  attempts++;

  if (attempts > 10) {
    log('ERROR', 'Too many attempts. Wait 5 min...');
    attempts = 0;
    booting = false;
    setTimeout(() => boot().catch(() => {}), 300000);
    return;
  }

  try {
    await cleanup();
    await wait(2000);
    curState = 'starting';
    log('INFO', `=== Boot #${attempts} ===`);

    mkAuth();
    const { state, saveCreds } = await useMultiFileAuthState(AUTH);

    const cfg = {
      auth: {
        creds: state.creds,
        keys: makeCacheableSignalKeyStore(state.keys, logger)
      },
      logger,
      printQRInTerminal: false,
      browser: Browsers.windows('Desktop'),
      connectTimeoutMs: 120000,
      qrTimeout: 45000,
      defaultQueryTimeoutMs: 60000,
      keepAliveIntervalMs: 25000,
      retryRequestDelayMs: 250,
      markOnlineOnConnect: false,
      generateHighQualityLinkPreview: false,
      syncFullHistory: false,
      fireInitQueries: false,
      shouldIgnoreJid: jid => {
        if (!jid) return false;
        if (!GROUP_ENABLED && jid.includes('@g.us')) return true;
        if (jid.includes('@broadcast')) return true;
        if (jid === 'status@broadcast') return true;
        return false;
      },
      getMessage: async () => ({ conversation: '' }),
      patchMessageBeforeSending: m => {
        if (m.buttonsMessage || m.listMessage || m.templateMessage) {
          return {
            viewOnceMessage: {
              message: {
                messageContextInfo: { deviceListMetadataVersion: 2, deviceListMetadata: {} },
                ...m
              }
            }
          };
        }
        return m;
      }
    };

    const ver = await getVersion();
    if (ver) cfg.version = ver;

    sock = makeWASocket(cfg);

    sock.ev.on('connection.update', async u => {
      const { qr, connection, lastDisconnect } = u;

      if (qr) {
        qrTries++;
        attempts = 0;
        log('INFO', `QR received (${qrTries}/5)`);
        if (qrTries > 5) { wipe(); sched(10000); return; }
        try {
          qrData = await qrcode.toDataURL(qr, {
            errorCorrectionLevel: 'M', margin: 2, scale: 6
          });
          connected = false;
          curState = 'qr';
        } catch (e) {
          log('ERROR', 'QR gen: ' + e.message);
        }
        return;
      }

      if (connection === 'open') {
        qrData = ''; qrTries = 0; attempts = 0;
        connected = true; curState = 'ready'; lastAct = Date.now();
        log('SUCCESS', 'CONNECTED');
        return;
      }

      if (connection === 'connecting') { curState = 'connecting'; return; }

      if (connection === 'close') {
        connected = false;
        const code = lastDisconnect?.error?.output?.statusCode || 0;
        log('WARN', `Closed: ${code}`);

        if (code === 401 || code === DisconnectReason.loggedOut) {
          wipe(); sched(5000);
        } else if (code === 405) {
          log('WARN', '405 - retry without wipe');
          await cleanup();
          sched(Math.min(attempts * 15000, 120000));
        } else if (code === 403) {
          wipe(); sched(180000);
        } else if (code === 500 || code === DisconnectReason.badSession) {
          wipe(); sched(5000);
        } else if (code === 515 || code === DisconnectReason.restartRequired) {
          sched(3000);
        } else if (code === 408 || code === DisconnectReason.timedOut) {
          sched(5000);
        } else {
          if (attempts >= 5) wipe();
          sched(10000);
        }
      }
    });

    sock.ev.on('creds.update', saveCreds);

    sock.ev.on('messages.upsert', async ({ messages, type }) => {
      lastAct = Date.now();
      if (type !== 'notify') return;
      for (const msg of messages) {
        try {
          await handleIncoming(msg);
        } catch (e) {
          log('ERROR', `Message handler: ${e.message}`);
        }
      }
    });

    curState = 'initializing';
    log('INFO', 'Socket created');

  } catch (err) {
    connected = false; curState = 'error';
    log('ERROR', 'Boot: ' + err.message);
    sched(15000);
  } finally {
    booting = false;
  }
}

// ═══════════════════════════════════════════════════════════
//  Express
// ═══════════════════════════════════════════════════════════
const app = express();
app.use(cors());
app.use(express.json({ limit: '50mb' }));

// ─── Public ────────────────────────────────────────────────
app.get('/', (_, res) => res.json({
  name: 'ABM WhatsApp API',
  version: '2.1.0',
  engine: 'baileys',
  endpoints: [
    'GET  /',
    'GET  /health',
    'GET  /status',
    'GET  /metrics',
    'GET  /qr',
    'GET  /me',
    'POST /check-number',
    'POST /send',
    'POST /reply',
    'POST /typing',
    'POST /read',
    'GET  /logout',
    'GET  /restart',
    'GET  /reset'
  ]
}));

app.get('/health', (_, res) => res.json({ status: 'ok', connected }));

app.get('/status', (_, res) => res.json({
  connected, starting: booting, state: curState, engine: 'baileys',
  qrAvailable: !!qrData, qrRetry: qrTries, connectionAttempts: attempts,
  lastActivity: new Date(lastAct).toISOString(),
  webhook: WEBHOOK_URL ? 'enabled' : 'disabled',
  autoRead: AUTO_READ,
  groupEnabled: GROUP_ENABLED
}));

app.get('/metrics', (_, res) => res.json({
  uptime: process.uptime(),
  connected, state: curState,
  sent: stats.sent, received: stats.received,
  webhookOk: stats.webhookOk, webhookFail: stats.webhookFail,
  lidResolved: stats.lidResolved, lidFailed: stats.lidFailed,
  duplicates: stats.dupSkipped, mediaSaved: stats.mediaSaved,
  lidCacheSize: lidCache.size,
  contactCacheSize: contactCache.size,
  memory: process.memoryUsage(),
  nodeVersion: process.version
}));

app.get('/qr', (_, res) => res.json({
  qr: qrData, state: curState, retry: qrTries
}));

app.get('/me', (_, res) => {
  if (!connected || !sock) return res.status(503).json({ number: null, name: null });
  try {
    const jid    = sock.user?.id || '';
    const number = jid.split(':')[0].split('@')[0];
    const name   = sock.user?.name || '';
    res.json({ number, name, jid });
  } catch (e) {
    res.status(500).json({ number: null, name: null, error: e.message });
  }
});

// ─── Protected ─────────────────────────────────────────────
app.use(['/check-number', '/send', '/reply', '/typing', '/read',
         '/logout', '/restart', '/reset'], authMw, rateMw);

app.post('/check-number', async (req, res) => {
  try {
    if (!connected || !sock)
      return res.status(503).json({ valid: false, exists: false, error: 'Not connected' });
    const num = String(req.body.number || '').replace(/\D/g, '');
    if (num.length < 8 || num.length > 15)
      return res.status(400).json({ valid: false, exists: false, error: 'Invalid length' });
    const jid = num + '@s.whatsapp.net';
    const r = await Promise.race([
      sock.onWhatsApp(jid),
      wait(15000).then(() => { throw new Error('Timeout'); })
    ]);
    lastAct = Date.now();
    res.json({ valid: true, exists: r?.[0]?.exists || false, jid, number: num });
  } catch (e) {
    res.status(500).json({ valid: false, exists: false, error: e.message });
  }
});

app.post('/send', async (req, res) => {
  try {
    if (!connected || !sock)
      return res.status(503).json({ status: 'error', message: 'Not connected' });

    const body = req.body || {};
    const { number, message, media, filename, mediaType, mimetype } = body;
    let type = body.type || 'text';

    if (!number)
      return res.status(400).json({ status: 'error', message: 'No number' });

    const num = String(number).replace(/\D/g, '');
    if (num.length < 8 || num.length > 15)
      return res.status(400).json({ status: 'error', message: 'Invalid number' });

    const jid = num + '@s.whatsapp.net';

    // backward compatibility: infer type from mediaType if media present
    if (type === 'text' && media) {
      type = mediaType === 'image' ? 'image'
           : mediaType === 'video' ? 'video'
           : 'document';
    }

    // existence check (opt-out with check:false)
    if (body.check !== false) {
      try {
        const chk = await Promise.race([
          sock.onWhatsApp(jid),
          wait(10000).then(() => { throw new Error('timeout'); })
        ]);
        if (!chk?.[0]?.exists)
          return res.json({ status: 'error', message: 'Not on WhatsApp' });
      } catch {}
    }

    const buf = typeof media === 'string' ? Buffer.from(media, 'base64') : media;
    let sent;

    switch (type) {
      case 'text':
        sent = await sock.sendMessage(jid, { text: message || '' });
        break;

      case 'image':
        sent = await sock.sendMessage(jid, {
          image: buf, caption: message || '',
          mimetype: mimetype || 'image/jpeg'
        });
        break;

      case 'document':
        sent = await sock.sendMessage(jid, {
          document: buf, caption: message || '',
          mimetype: mimetype || 'application/pdf',
          fileName: filename || 'document.pdf'
        });
        break;

      case 'video':
        sent = await sock.sendMessage(jid, {
          video: buf, caption: message || '',
          mimetype: mimetype || 'video/mp4'
        });
        break;

      case 'audio':
        sent = await sock.sendMessage(jid, {
          audio: buf, mimetype: mimetype || 'audio/mp4',
          ptt: body.ptt !== false
        });
        break;

      case 'location':
        if (body.latitude == null || body.longitude == null)
          return res.status(400).json({ status: 'error', message: 'Missing latitude/longitude' });
        sent = await sock.sendMessage(jid, {
          location: {
            degreesLatitude: Number(body.latitude),
            degreesLongitude: Number(body.longitude),
            name: message || undefined
          }
        });
        break;

      case 'contact':
        if (!body.vcard)
          return res.status(400).json({ status: 'error', message: 'Missing vcard' });
        sent = await sock.sendMessage(jid, {
          contacts: {
            displayName: body.displayName || 'Contact',
            contacts: [{ vcard: body.vcard }]
          }
        });
        break;

      case 'poll':
        if (!Array.isArray(body.values) || body.values.length < 2)
          return res.status(400).json({ status: 'error', message: 'Poll needs >=2 values' });
        sent = await sock.sendMessage(jid, {
          poll: {
            name: message || 'Poll',
            values: body.values,
            selectableCount: body.selectableCount || 1
          }
        });
        break;

      case 'reaction':
        if (!body.key)
          return res.status(400).json({ status: 'error', message: 'Missing reaction key' });
        sent = await sock.sendMessage(jid, {
          react: { text: body.emoji || '👍', key: body.key }
        });
        break;

      default:
        return res.status(400).json({ status: 'error', message: 'Unknown type: ' + type });
    }

    stats.sent++;
    lastAct = Date.now();
    res.json({ status: 'sent', messageId: sent?.key?.id, to: jid, type });

  } catch (e) {
    log('ERROR', 'Send: ' + e.message);
    res.status(500).json({ status: 'error', error: e.message });
  }
});

app.post('/reply', async (req, res) => {
  try {
    if (!connected || !sock)
      return res.status(503).json({ status: 'error', message: 'Not connected' });

    const { number, message, typing = false, read = false, quoted } = req.body || {};
    if (!number || !message)
      return res.status(400).json({ status: 'error', message: 'Missing params' });

    const num = String(number).replace(/\D/g, '');
    if (num.length < 8 || num.length > 15)
      return res.status(400).json({ status: 'error', message: 'Invalid number' });

    const jid = num + '@s.whatsapp.net';

    // Optional: mark incoming message as read
    if (read && quoted?.id) {
      try { await sock.readMessages([{ remoteJid: jid, id: quoted.id, fromMe: false }]); } catch {}
    }

    // Optional: typing indicator
    if (typing) {
      try {
        await sock.sendPresenceUpdate('composing', jid);
        await wait(1200);
        await sock.sendPresenceUpdate('paused', jid);
      } catch {}
    }

    const sent = await sock.sendMessage(jid, { text: message });
    stats.sent++;
    lastAct = Date.now();

    res.json({
      status: 'sent',
      messageId: sent?.key?.id || '',
      to: jid
    });
  } catch (e) {
    log('ERROR', 'Reply: ' + e.message);
    res.status(500).json({ status: 'error', error: e.message });
  }
});

app.post('/typing', async (req, res) => {
  try {
    if (!connected || !sock)
      return res.status(503).json({ status: 'error', message: 'Not connected' });

    const { number, state = 'composing', duration } = req.body || {};
    const num = String(number || '').replace(/\D/g, '');
    if (!num) return res.status(400).json({ status: 'error', message: 'No number' });

    const jid = num + '@s.whatsapp.net';
    const validStates = ['composing', 'paused', 'recording'];
    if (!validStates.includes(state))
      return res.status(400).json({ status: 'error', message: 'Invalid state' });

    await sock.sendPresenceUpdate(state, jid);

    if (duration && state === 'composing') {
      setTimeout(() => {
        sock?.sendPresenceUpdate('paused', jid).catch(() => {});
      }, Math.min(Number(duration) || 3000, 30000));
    }

    res.json({ status: 'ok', state, to: jid });
  } catch (e) {
    res.status(500).json({ status: 'error', error: e.message });
  }
});

app.post('/read', async (req, res) => {
  try {
    if (!connected || !sock)
      return res.status(503).json({ status: 'error', message: 'Not connected' });

    const { keys } = req.body || {};
    if (!Array.isArray(keys) || keys.length === 0)
      return res.status(400).json({ status: 'error', message: 'Missing keys array' });

    await sock.readMessages(keys);
    res.json({ status: 'ok', count: keys.length });
  } catch (e) {
    res.status(500).json({ status: 'error', error: e.message });
  }
});

app.get('/logout', async (_, res) => {
  try {
    if (sock) try { await sock.logout(); } catch {}
    wipe(); await cleanup(); sched(5000);
    res.json({ status: 'logged_out' });
  } catch (e) {
    res.status(500).json({ status: 'error', error: e.message });
  }
});

app.get('/restart', async (_, res) => {
  unsched(); await cleanup(); attempts = 0;
  await wait(1000); boot().catch(() => {});
  res.json({ status: 'restarting' });
});

app.get('/reset', async (_, res) => {
  unsched(); await cleanup(); wipe(); attempts = 0;
  await wait(2000); boot().catch(() => {});
  res.json({ status: 'reset' });
});

// ═══════════════════════════════════════════════════════════
//  Startup
// ═══════════════════════════════════════════════════════════
mkAuth();
wait(1500).then(() => boot().catch(e => log('ERROR', e.message)));

process.on('SIGTERM', async () => {
  log('INFO', 'SIGTERM — shutting down');
  await cleanup();
  process.exit(0);
});
process.on('SIGINT', async () => {
  log('INFO', 'SIGINT — shutting down');
  await cleanup();
  process.exit(0);
});
process.on('uncaughtException',  e => log('ERROR', 'Uncaught: ' + (e?.stack || e)));
process.on('unhandledRejection', e => log('ERROR', 'Unhandled: ' + e));

app.listen(PORT, '0.0.0.0', () =>
  log('INFO', `SERVER_STARTED port=${PORT} version=2.1.0`)
);
