// Serveur Apex Rush : fichiers statiques + relais temps réel (WebSocket) pour les salons.
// Lancer : npm install && npm start   (port par défaut 3000, change avec PORT=8080)
const http = require('http'), fs = require('fs'), path = require('path');
const { WebSocketServer } = require('ws');
const PORT = +process.env.PORT || 3000, PUB = path.join(__dirname, 'public'), MAX_ROOM = 12;
const TYPES = { '.html': 'text/html; charset=utf-8', '.js': 'text/javascript', '.css': 'text/css', '.png': 'image/png', '.svg': 'image/svg+xml', '.ico': 'image/x-icon' };
const server = http.createServer((req, res) => {
  let p = decodeURIComponent((req.url || '/').split('?')[0]); if (p === '/' || p === '') p = '/index.html';
  const f = path.normalize(path.join(PUB, p)); if (!f.startsWith(PUB)) { res.writeHead(403); return res.end(); }
  fs.readFile(f, (err, data) => { if (err) { res.writeHead(404); return res.end('Introuvable'); } res.writeHead(200, { 'Content-Type': TYPES[path.extname(f)] || 'application/octet-stream', 'Cache-Control': 'no-cache' }); res.end(data); });
});
const rooms = new Map(); // nom -> Map(id -> {ws, p})
const wss = new WebSocketServer({ server, path: '/ws', maxPayload: 16 * 1024 });
const send = (ws, o) => { if (ws.readyState === 1) ws.send(JSON.stringify(o)); };
wss.on('connection', ws => {
  let room = null, id = null, bucket = 60, last = Date.now();
  ws.on('message', raw => {
    const now = Date.now(); bucket = Math.min(80, bucket + (now - last) / 12); last = now; if (--bucket < 0) return; // limite de débit
    let m; try { m = JSON.parse(raw); } catch (e) { return; }
    if (!m || typeof m.t !== 'string') return;
    if (m.t === 'join') {
      if (room || typeof m.room !== 'string' || !/^[a-z0-9][a-z0-9_.-]{0,47}$/.test(m.room) || typeof m.id !== 'string' || !/^[A-Za-z0-9]{6,24}$/.test(m.id)) return ws.close();
      let r = rooms.get(m.room); if (!r) rooms.set(m.room, r = new Map());
      if (r.size >= MAX_ROOM) { send(ws, { t: 'full' }); return ws.close(); }
      if (r.has(m.id)) return ws.close();
      room = m.room; id = m.id; const snap = {}; for (const [k, v] of r) snap[k] = v.p;
      r.set(id, { ws, p: {} }); send(ws, { t: 'snap', peers: snap });
    } else if (!room) return;
    else if (m.t === 'p' && m.patch && typeof m.patch === 'object') {
      const r = rooms.get(room), me = r && r.get(id); if (!me) return;
      for (const k in m.patch) { if (k.length > 12) continue; if (m.patch[k] === null) delete me.p[k]; else me.p[k] = m.patch[k]; }
      if (JSON.stringify(me.p).length > 4096) { for (const k in m.patch) delete me.p[k]; return; }
      for (const [k, v] of r) if (k !== id) send(v.ws, { t: 'p', id, patch: m.patch });
    } else if (m.t === 'e' && typeof m.topic === 'string' && m.topic.length < 24) {
      const r = rooms.get(room); if (!r) return; const s = JSON.stringify(m.data || null); if (s.length > 1000) return;
      for (const [, v] of r) send(v.ws, { t: 'e', id, topic: m.topic, data: m.data });
    }
  });
  ws.on('close', () => {
    if (!room) return; const r = rooms.get(room); if (!r) return; r.delete(id);
    if (!r.size) rooms.delete(room); else for (const [, v] of r) send(v.ws, { t: 'left', id });
  });
  ws.on('error', () => {});
});
server.listen(PORT, () => console.log('Apex Rush : http://localhost:' + PORT));
