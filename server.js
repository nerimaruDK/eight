// 8다리 노계획 - 중계 서버
// 방장(host)이 게임 판정을 하고, 서버는 방 관리와 메시지 전달만 한다.
const http = require('http');
const { WebSocketServer } = require('ws');

const PORT = process.env.PORT || 8080;
const rooms = new Map(); // code -> { host, members: Map(id -> ws), max, pass, started }
let nextId = 1;

const server = http.createServer((req, res) => {
  res.writeHead(200, { 'content-type': 'text/plain; charset=utf-8' });
  res.end(`8다리 노계획 중계 서버 작동 중 · 방 ${rooms.size}개`);
});
const wss = new WebSocketServer({ server, maxPayload: 256 * 1024 });

function send(ws, obj) { if (ws && ws.readyState === 1) ws.send(JSON.stringify(obj)); }
function makeCode() {
  const A = 'ABCDEFGHJKLMNPQRSTUVWXYZ';
  for (;;) {
    let c = '';
    for (let i = 0; i < 4; i++) c += A[Math.floor(Math.random() * A.length)];
    if (!rooms.has(c)) return c;
  }
}

wss.on('connection', (ws) => {
  ws.id = nextId++;
  ws.room = null;
  ws.alive = true;
  ws.on('pong', () => { ws.alive = true; });

  ws.on('message', (raw) => {
    let m;
    try { m = JSON.parse(raw); } catch { return; }
    const room = ws.room ? rooms.get(ws.room) : null;

    if (m.t === 'create') {
      if (ws.room) return;
      const code = makeCode();
      const max = Math.max(2, Math.min(8, m.max | 0 || 4));
      rooms.set(code, { host: ws, members: new Map([[ws.id, ws]]), max, pass: String(m.pass || ''), started: false });
      ws.room = code;
      send(ws, { t: 'created', code, id: ws.id });
    }
    else if (m.t === 'join') {
      const code = String(m.code || '').toUpperCase().trim();
      const r = rooms.get(code);
      if (!r) return send(ws, { t: 'error', msg: '그런 방이 없어요. 방 코드를 확인해 주세요.' });
      if (r.pass && r.pass !== String(m.pass || '')) return send(ws, { t: 'error', msg: '비밀번호가 맞지 않아요.' });
      if (r.started) return send(ws, { t: 'error', msg: '이미 게임이 시작된 방이에요.' });
      if (r.members.size >= r.max) return send(ws, { t: 'error', msg: '방이 꽉 찼어요.' });
      r.members.set(ws.id, ws);
      ws.room = code;
      send(ws, { t: 'joined', code, id: ws.id, hostId: r.host.id });
      send(r.host, { t: 'peer-join', id: ws.id, nick: String(m.nick || '').slice(0, 12) });
    }
    else if (!room) return;
    else if (m.t === 'to-host') {
      send(room.host, { t: 'from', id: ws.id, data: m.data });
    }
    else if (m.t === 'broadcast' && ws === room.host) {
      for (const [id, peer] of room.members) if (peer !== ws) send(peer, { t: 'msg', data: m.data });
    }
    else if (m.t === 'to' && ws === room.host) {
      send(room.members.get(m.id), { t: 'msg', data: m.data });
    }
    else if (m.t === 'started' && ws === room.host) {
      room.started = true;
    }
    else if (m.t === 'kick' && ws === room.host) {
      const peer = room.members.get(m.id);
      if (peer) { send(peer, { t: 'room-closed', msg: '방장이 내보냈어요.' }); peer.close(); }
    }
  });

  ws.on('close', () => {
    const code = ws.room;
    if (!code) return;
    const r = rooms.get(code);
    if (!r) return;
    r.members.delete(ws.id);
    if (r.host === ws) {
      for (const peer of r.members.values()) { send(peer, { t: 'room-closed', msg: '방장이 나가서 방이 닫혔어요.' }); peer.room = null; }
      rooms.delete(code);
    } else {
      send(r.host, { t: 'peer-leave', id: ws.id });
    }
  });
});

// 끊긴 연결 정리 + 무료 서버에서 연결 유지
setInterval(() => {
  for (const ws of wss.clients) {
    if (!ws.alive) { ws.terminate(); continue; }
    ws.alive = false;
    try { ws.ping(); } catch {}
  }
}, 25000);

server.listen(PORT, () => console.log(`relay listening on ${PORT}`));
