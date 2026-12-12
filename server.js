// Serveur Brawl Asile : sert la page, relaie les salons en direct et garde le chat.
const http = require('http'), fs = require('fs'), path = require('path');
const { WebSocketServer } = require('ws');
const PORT = process.env.PORT || 3000;
const CHAT_FILE = path.join(__dirname, 'chat.json');

// Chat : les 100 derniers messages sont gardés (et sauvegardés toutes les 10 s).
let chat = [];
try { chat = JSON.parse(fs.readFileSync(CHAT_FILE, 'utf8')); } catch (e) {}
let dirty = false;
setInterval(() => { if (dirty) { dirty = false; fs.writeFile(CHAT_FILE, JSON.stringify(chat), () => {}); } }, 10000);

const page = () => fs.readFileSync(path.join(__dirname, 'index.html'));
const srv = http.createServer((q, r) => {
  if (q.url === '/healthz') { r.writeHead(200); return r.end('ok'); }
  r.writeHead(200, { 'Content-Type': 'text/html; charset=utf-8', 'Cache-Control': 'no-cache' });
  r.end(page());
});
const wss = new WebSocketServer({ server: srv, maxPayload: 8192 });

const rooms = new Map(); // nom du salon -> Map(socket -> présence)
const rnd = () => Math.random().toString(36).slice(2, 10);
const out = (ws, o) => { if (ws.readyState === 1) ws.send(JSON.stringify(o)); };
const okName = n => /^[a-z0-9~-]{2,20}$/.test(n);
const clean = (v, n) => String(v == null ? '' : v).replace(/[\u0000-\u001f\u007f<>]/g, ' ').replace(/\s+/g, ' ').trim().slice(0, n);

function peers(n) {
  const r = rooms.get(n); if (!r) return;
  const list = [...r].map(([w, p]) => ({ peer: w.id, presence: p }));
  for (const w of r.keys()) out(w, { t: 'peers', room: n, peers: list });
}
function leave(ws, n) {
  const r = rooms.get(n); if (!r) return;
  r.delete(ws); ws.rs.delete(n);
  if (!r.size) rooms.delete(n); else peers(n);
}

wss.on('connection', ws => {
  ws.id = rnd(); ws.cid = ws.id; ws.rs = new Set(); ws.count = 0; ws.lastChat = 0; ws.lastTxt = '';
  out(ws, { t: 'id', id: ws.id });
  out(ws, { t: 'chat', items: chat.slice(-50) });
  const iv = setInterval(() => { ws.count = 0; }, 1000);

  ws.on('message', buf => {
    if (++ws.count > 150) return; // anti-spam : 150 messages/seconde max
    let m; try { m = JSON.parse(buf); } catch (e) { return; }
    const n = String(m.room || '');
    if (m.t === 'hello') { ws.cid = String(m.cid || ws.id).replace(/[^a-z0-9]/gi, '').slice(0, 24) || ws.id; }
    else if (m.t === 'join' && okName(n)) {
      let r = rooms.get(n); if (!r) rooms.set(n, r = new Map());
      if (!r.has(ws)) { if (r.size >= (n === '~lobby' ? 500 : 8)) return; r.set(ws, {}); ws.rs.add(n); }
      peers(n);
    }
    else if (m.t === 'leave' && okName(n)) leave(ws, n);
    else if (m.t === 'pres' && ws.rs.has(n)) {
      if (!m.p || typeof m.p !== 'object' || JSON.stringify(m.p).length > 600) return;
      rooms.get(n).set(ws, m.p); peers(n);
    }
    else if (m.t === 'emit' && ws.rs.has(n)) {
      const s = JSON.stringify(m.data); if (s && s.length > 4096) return;
      const msg = { t: 'msg', room: n, topic: String(m.topic).slice(0, 12), data: m.data, peer: ws.id };
      for (const w of rooms.get(n).keys()) out(w, msg);
    }
    else if (m.t === 'chat') {
      const now = Date.now(), x = clean(m.x, 200);
      if (!x || now - ws.lastChat < 800 || x === ws.lastTxt) return; // 1 message / 0,8 s, pas de doublon
      ws.lastChat = now; ws.lastTxt = x;
      const item = { n: clean(m.n, 16) || '?', x, c: /^#[0-9a-f]{6}$/i.test(m.c) ? m.c : '#ffffff', t: now };
      chat.push(item); if (chat.length > 100) chat = chat.slice(-100);
      dirty = true;
      wss.clients.forEach(w => out(w, { t: 'chat', add: item }));
    }
  });
  ws.on('close', () => { clearInterval(iv); for (const n of [...ws.rs]) leave(ws, n); });
});

srv.listen(PORT, () => console.log('Brawl Asile sur http://localhost:' + PORT));
