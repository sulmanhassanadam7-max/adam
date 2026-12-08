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

// ---------- السيرفر ----------
const types = { '.html': 'text/html; charset=utf-8', '.js': 'text/javascript', '.css': 'text/css', '.json': 'application/json' };
const send = (res, code, body, type = 'application/json') => { res.writeHead(code, { 'Content-Type': type }); res.end(typeof body === 'string' || Buffer.isBuffer(body) ? body : JSON.stringify(body)); };

http.createServer(async (req, res) => {
  const u = new URL(req.url, 'http://x');
  try {
    const ip = String(req.headers['x-forwarded-for'] || req.socket.remoteAddress || '').split(',')[0].trim();
    if (u.pathname.startsWith('/api/') && limited(ip)) return send(res, 429, { error: 'طلبات كتير، جرب بعد دقيقة' });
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
    send(res, 200, f, types[extname(p)] || 'application/octet-stream');
  } catch (err) {
    send(res, err.code === 'ENOENT' ? 404 : err.code === 'NOKEY' ? 503 : 502, { error: String(err.message || err) });
  }
}).listen(PORT, () => console.log(`http://localhost:${PORT}`));
