// שרת המפגש: מחבר בין שני מכשירים לפי קוד. הקבצים עצמם לא עוברים כאן.
const http = require('node:http');
const fs = require('node:fs');
const path = require('node:path');
const crypto = require('node:crypto');

const ROOM_TTL = 10 * 60 * 1000;
const MAX_BODY = 64 * 1024;
const MAX_FAILED_JOINS = 10; // לדקה לכל כתובת, נגד ניחוש קודים

const FILES = {
  '/': ['index.html', 'text/html'],
  '/app.js': ['app.js', 'text/javascript'],
  '/style.css': ['style.css', 'text/css'],
};

function createServer() {
  const rooms = new Map();
  const failures = new Map();

  const send = (res, status, body) => {
    res.writeHead(status, { 'Content-Type': 'application/json; charset=utf-8' });
    res.end(JSON.stringify(body));
  };

  const emit = (peer, msg) => {
    if (peer.stream) peer.stream.write(`data: ${JSON.stringify(msg)}\n\n`);
    else peer.queue.push(msg);
  };

  const newPeer = () => ({ token: crypto.randomUUID(), stream: null, queue: [] });

  const closeRoom = (code) => {
    const room = rooms.get(code);
    if (!room) return;
    rooms.delete(code);
    for (const p of room.peers) p.stream?.end();
  };

  const readJson = (req) => new Promise((resolve, reject) => {
    let data = '';
    req.on('data', (c) => {
      data += c;
      if (data.length > MAX_BODY) { reject(new Error('too large')); req.destroy(); }
    });
    req.on('end', () => { try { resolve(JSON.parse(data || '{}')); } catch (e) { reject(e); } });
    req.on('error', reject);
  });

  const find = (code, token) => {
    const room = rooms.get(code);
    const index = room ? room.peers.findIndex((p) => p.token === token) : -1;
    return index < 0 ? null : { room, me: room.peers[index], other: room.peers[1 - index] };
  };

  const server = http.createServer(async (req, res) => {
    const url = new URL(req.url, 'http://localhost');
    const ip = req.socket.remoteAddress;
    try {
      if (req.method === 'GET' && FILES[url.pathname]) {
        const [file, type] = FILES[url.pathname];
        res.writeHead(200, { 'Content-Type': `${type}; charset=utf-8` });
        return fs.createReadStream(path.join(__dirname, 'public', file)).pipe(res);
      }
      if (req.method === 'POST' && url.pathname === '/api/rooms') {
        if (rooms.size >= 1000) return send(res, 503, { error: 'busy' });
        let code;
        do code = String(crypto.randomInt(0, 10000)).padStart(4, '0'); while (rooms.has(code));
        const peer = newPeer();
        const timer = setTimeout(() => closeRoom(code), ROOM_TTL);
        timer.unref();
        rooms.set(code, { peers: [peer] });
        return send(res, 201, { code, token: peer.token });
      }
      if (req.method === 'POST' && url.pathname === '/api/join') {
        const now = Date.now();
        let f = failures.get(ip);
        if (!f || now > f.reset) f = { count: 0, reset: now + 60000 };
        if (f.count >= MAX_FAILED_JOINS) return send(res, 429, { error: 'slow-down' });
        const { code } = await readJson(req);
        const room = rooms.get(code);
        if (!room || room.peers.length > 1) {
          f.count++;
          failures.set(ip, f);
          return send(res, 404, { error: 'not-found' });
        }
        const peer = newPeer();
        room.peers.push(peer);
        emit(room.peers[0], { type: 'joined' });
        return send(res, 200, { token: peer.token });
      }
      if (req.method === 'POST' && url.pathname === '/api/signal') {
        const { code, token, data } = await readJson(req);
        const found = find(code, token);
        if (!found?.other) return send(res, 404, { error: 'not-found' });
        emit(found.other, { type: 'signal', data });
        return send(res, 200, {});
      }
      if (req.method === 'GET' && url.pathname === '/api/events') {
        const found = find(url.searchParams.get('code'), url.searchParams.get('token'));
        if (!found) return send(res, 404, { error: 'not-found' });
        res.writeHead(200, { 'Content-Type': 'text/event-stream', 'Cache-Control': 'no-cache' });
        res.write(': ok\n\n');
        found.me.stream = res;
        for (const msg of found.me.queue.splice(0)) emit(found.me, msg);
        req.on('close', () => { if (found.me.stream === res) found.me.stream = null; });
        return;
      }
      send(res, 404, { error: 'not-found' });
    } catch {
      if (!res.headersSent) send(res, 400, { error: 'bad-request' });
    }
  });
  server.on('close', () => [...rooms.keys()].forEach(closeRoom));
  return server;
}

module.exports = { createServer };

if (require.main === module) {
  const port = process.env.PORT || 3000;
  createServer().listen(port, () => {
    console.log(`פתוח במחשב: http://localhost:${port}`);
    for (const list of Object.values(require('node:os').networkInterfaces())) {
      for (const a of list) {
        if (a.family === 'IPv4' && !a.internal) console.log(`פתוח בטלפון (אותה רשת): http://${a.address}:${port}`);
      }
    }
  });
}
