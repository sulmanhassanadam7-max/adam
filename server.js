import http from 'node:http';
import { readFile } from 'node:fs/promises';
import { extname, join, normalize } from 'node:path';
import { fileURLToPath } from 'node:url';

const ROOT = fileURLToPath(new URL('.', import.meta.url));
const PORT = process.env.PORT || 3000;
const { AISSTREAM_API_KEY, OPENSKY_CLIENT_ID, OPENSKY_CLIENT_SECRET } = process.env;

// ---------- الطائرات (OpenSky) ----------
let token = null, tokenExp = 0;
async function openskyHeaders() {
  if (!OPENSKY_CLIENT_ID || !OPENSKY_CLIENT_SECRET) return {};
  if (!token || Date.now() > tokenExp) {
    const r = await fetch('https://auth.opensky-network.org/auth/realms/opensky-network/protocol/openid-connect/token', {
      method: 'POST',
      headers: { 'Content-Type': 'application/x-www-form-urlencoded' },
      body: new URLSearchParams({ grant_type: 'client_credentials', client_id: OPENSKY_CLIENT_ID, client_secret: OPENSKY_CLIENT_SECRET })
    });
    const j = await r.json();
    token = j.access_token; tokenExp = Date.now() + (j.expires_in - 30) * 1000;
  }
  return { Authorization: `Bearer ${token}` };
}
const planeCache = new Map();
async function planes(b) {
  const key = b.map(n => Math.round(n)).join(',');
  const hit = planeCache.get(key);
  if (hit && Date.now() - hit.t < 12000) return hit.data;
  const [s, w, n, e] = b;
  const url = `https://opensky-network.org/api/states/all?lamin=${s}&lomin=${w}&lamax=${n}&lomax=${e}`;
  const r = await fetch(url, { headers: await openskyHeaders() });
  if (!r.ok) throw new Error('OpenSky ' + r.status);
  const j = await r.json();
  const data = (j.states || []).filter(x => x[5] != null && x[6] != null && !x[8]).slice(0, 3000)
    .map(x => ({ id: x[0], call: (x[1] || '').trim(), lon: x[5], lat: x[6], alt: x[7], spd: x[9], hdg: x[10] }));
  planeCache.set(key, { t: Date.now(), data });
  return data;
}

// ---------- السفن (AISStream) ----------
const ships = new Map();
function connectAIS() {
  if (!AISSTREAM_API_KEY) return console.log('AISSTREAM_API_KEY مش موجود: طبقة السفن متوقفة');
  const ws = new WebSocket('wss://stream.aisstream.io/v0/stream');
  ws.onopen = () => ws.send(JSON.stringify({
    APIKey: AISSTREAM_API_KEY,
    BoundingBoxes: [[[-90, -180], [90, 180]]],
    FilterMessageTypes: ['PositionReport']
  }));
  ws.onmessage = async ev => {
    try {
      const m = JSON.parse(typeof ev.data === 'string' ? ev.data : await ev.data.text());
      const md = m.MetaData, pr = m.Message && m.Message.PositionReport;
      if (!md || !pr) return;
      ships.set(md.MMSI, { id: md.MMSI, name: (md.ShipName || '').trim(), lat: md.latitude, lon: md.longitude, hdg: pr.TrueHeading, spd: pr.Sog, t: Date.now() });
    } catch {}
  };
  ws.onclose = () => setTimeout(connectAIS, 5000);
  ws.onerror = () => ws.close();
}
connectAIS();
setInterval(() => { for (const [k, v] of ships) if (Date.now() - v.t > 600000) ships.delete(k); }, 60000);

// ---------- بحث المدن وكاميرات المدن ----------
const { WINDY_API_KEY } = process.env;
const cache = new Map();
async function cached(key, ttl, fn) {
  const h = cache.get(key);
  if (h && Date.now() - h.t < ttl) return h.v;
  const v = await fn();
  cache.set(key, { t: Date.now(), v });
  if (cache.size > 500) cache.delete(cache.keys().next().value);
  return v;
}
// بحث أسماء المدن في العالم كله (Open-Meteo Geocoding، من غير مفتاح)
const geocode = q => cached('g:' + q.toLowerCase(), 3600e3, async () => {
  const r = await fetch(`https://geocoding-api.open-meteo.com/v1/search?name=${encodeURIComponent(q)}&count=8&language=ar&format=json`);
  if (!r.ok) throw new Error('geocode ' + r.status);
  const j = await r.json();
  return (j.results || []).map(x => ({ name: x.name, admin: x.admin1 || '', country: x.country || '', lat: x.latitude, lon: x.longitude }));
});
// كاميرات حوالين نقطة (Windy Webcams API v3). روابط الصور بتنتهي بعد دقايق فالكاش قصير
const webcams = (lat, lon, rad) => cached(`w:${lat.toFixed(2)},${lon.toFixed(2)},${rad}`, 120e3, async () => {
  if (!WINDY_API_KEY) throw Object.assign(new Error('WINDY_API_KEY مش موجود في .env'), { code: 'NOKEY' });
  const r = await fetch(`https://api.windy.com/webcams/api/v3/webcams?nearby=${lat},${lon},${rad}&limit=20&include=images,location,player,urls&lang=ar`, { headers: { 'x-windy-api-key': WINDY_API_KEY } });
  if (!r.ok) throw new Error('Windy ' + r.status);
  const j = await r.json();
  return (j.webcams || []).map(w => ({
    id: w.webcamId, title: w.title, lat: w.location?.latitude, lon: w.location?.longitude,
    city: w.location?.city, country: w.location?.country,
    thumb: w.images?.current?.preview || w.images?.current?.thumbnail || '',
    embed: w.player?.live || w.player?.day || '', page: w.urls?.detail || ''
  }));
});
// حماية بسيطة للمفاتيح: 60 طلب في الدقيقة لكل عنوان
const hits = new Map();
const limited = ip => { const n = Date.now(); const a = (hits.get(ip) || []).filter(t => n - t < 60000); a.push(n); hits.set(ip, a); return a.length > 60; };
setInterval(() => hits.clear(), 600000);

// ---------- إشارات مشاركة الكاميرا (بدون أي مكتبة خارجية) ----------
const rooms = new Map(); // room -> { cam: [msgs], view: [msgs], t }
function room(id) {
  let r = rooms.get(id);
  if (!r) { r = { cam: [], view: [], t: Date.now() }; rooms.set(id, r); }
  r.t = Date.now();
  return r;
}
setInterval(() => { const n = Date.now(); for (const [k, v] of rooms) if (n - v.t > 20 * 60000) rooms.delete(k); }, 60000);

// ---------- تطبيق قابل للتثبيت (PWA) ----------
const ICON192 = Buffer.from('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', 'base64');
const ICON512 = Buffer.from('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', 'base64');
const MANIFEST = JSON.stringify({
  name: 'أرغوس', short_name: 'أرغوس', start_url: '/', scope: '/', display: 'standalone',
  background_color: '#07101f', theme_color: '#07101f', lang: 'ar', dir: 'rtl',
  icons: [
    { src: '/icon-192.png', sizes: '192x192', type: 'image/png', purpose: 'any' },
    { src: '/icon-512.png', sizes: '512x512', type: 'image/png', purpose: 'any' },
    { src: '/icon-512.png', sizes: '512x512', type: 'image/png', purpose: 'maskable' }
  ]
});
const SW = "self.addEventListener('install',e=>self.skipWaiting());self.addEventListener('activate',e=>e.waitUntil(clients.claim()));self.addEventListener('fetch',()=>{});";
const INJECT = '<link rel="manifest" href="/manifest.webmanifest"><meta name="theme-color" content="#07101f"><link rel="icon" href="/icon-192.png"><script>if("serviceWorker" in navigator)navigator.serviceWorker.register("/sw.js")</script>';

// ---------- السيرفر ----------
const types = { '.webmanifest': 'application/manifest+json', '.html': 'text/html; charset=utf-8', '.js': 'text/javascript', '.css': 'text/css', '.json': 'application/json' };
const send = (res, code, body, type = 'application/json') => { res.writeHead(code, { 'Content-Type': type }); res.end(typeof body === 'string' || Buffer.isBuffer(body) ? body : JSON.stringify(body)); };

http.createServer(async (req, res) => {
  const u = new URL(req.url, 'http://x');
  try {
    const ip = String(req.headers['x-forwarded-for'] || req.socket.remoteAddress || '').split(',')[0].trim();
    if (u.pathname === '/api/webcams' && limited(ip)) return send(res, 429, { error: 'طلبات كتير، جرب بعد دقيقة' });
    if (u.pathname === '/manifest.webmanifest') return send(res, 200, MANIFEST, 'application/manifest+json');
    if (u.pathname === '/sw.js') return send(res, 200, SW, 'text/javascript');
    if (u.pathname === '/icon-192.png') return send(res, 200, ICON192, 'image/png');
    if (u.pathname === '/icon-512.png') return send(res, 200, ICON512, 'image/png');
    if (u.pathname === '/health') return send(res, 200, { ok: true, ships: ships.size });
    if (u.pathname === '/api/geocode') {
      const q = (u.searchParams.get('q') || '').trim();
      if (q.length < 2 || q.length > 60) return send(res, 400, { error: 'q' });
      return send(res, 200, await geocode(q));
    }
    if (u.pathname === '/api/webcams') {
      const lat = +u.searchParams.get('lat'), lon = +u.searchParams.get('lon');
      const rad = Math.min(Math.max(+u.searchParams.get('radius') || 40, 5), 250);
      if (!isFinite(lat) || !isFinite(lon) || Math.abs(lat) > 90 || Math.abs(lon) > 180) return send(res, 400, { error: 'lat/lon' });
      return send(res, 200, await webcams(lat, lon, rad));
    }
    if (u.pathname === '/api/signal') {
      const id = (u.searchParams.get('room') || '').trim();
      const role = u.searchParams.get('role');
      if (!/^[a-zA-Z0-9]{4,24}$/.test(id) || !['cam', 'view'].includes(role)) return send(res, 400, { error: 'room/role' });
      if (req.method === 'POST') {
        let body = '';
        req.on('data', c => { body += c; if (body.length > 65536) req.destroy(); });
        req.on('end', () => {
          try { JSON.parse(body); } catch { return send(res, 400, { error: 'json' }); }
          const other = role === 'cam' ? 'view' : 'cam';
          room(id)[other].push(body);
          send(res, 200, { ok: true });
        });
        return;
      }
      const r = room(id);
      const msgs = r[role].splice(0);
      return send(res, 200, msgs.map(m => JSON.parse(m)));
    }
    if (u.pathname === '/api/planes') {
      const b = (u.searchParams.get('bbox') || '-60,-180,75,180').split(',').map(Number);
      if (b.length !== 4 || b.some(isNaN)) return send(res, 400, { error: 'bbox' });
      return send(res, 200, await planes(b));
    }
    if (u.pathname === '/api/ships') {
      const [s, w, n, e] = (u.searchParams.get('bbox') || '-90,-180,90,180').split(',').map(Number);
      const out = [];
      for (const v of ships.values()) { if (v.lat >= s && v.lat <= n && v.lon >= w && v.lon <= e) out.push(v); if (out.length >= 3000) break; }
      return send(res, 200, out);
    }
    if (u.pathname === '/api/cameras') return send(res, 200, await readFile(join(ROOT, 'cameras.json')));
    const p = normalize(u.pathname === '/' ? '/index.html' : u.pathname).replace(/^(\.\.[/\\])+/, '');
    const f = await readFile(join(ROOT, 'public', p));
    if (extname(p) === '.html') return send(res, 200, f.toString('utf-8').replace('</head>', INJECT + '</head>'), types['.html']);
    send(res, 200, f, types[extname(p)] || 'application/octet-stream');
  } catch (err) {
    send(res, err.code === 'ENOENT' ? 404 : err.code === 'NOKEY' ? 503 : 502, { error: String(err.message || err) });
  }
}).listen(PORT, () => console.log(`http://localhost:${PORT}`));
