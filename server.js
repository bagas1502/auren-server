// Сервер-посредник AUREN: хранит список открытых миров и пересылает пакеты между игроками.
const http = require('http');
const { WebSocketServer } = require('ws');

const rooms = new Map();   // номер мира -> { name, max, peers: Map(id -> ws), next }
const web = http.createServer((req, res) => res.end('AUREN server OK, worlds: ' + rooms.size));
const wss = new WebSocketServer({ server: web, maxPayload: 16 * 1024 * 1024 });
const say = (ws, data) => { if (ws.readyState === 1) ws.send(JSON.stringify(data)); };

wss.on('connection', ws => {
  ws.alive = true;
  ws.on('pong', () => (ws.alive = true));
  ws.on('error', () => {});
  ws.on('message', (data, binary) => {
    const room = rooms.get(ws.room);
    if (binary) {  // [кому: int32][пакет] -> [от кого: int32][пакет]
      if (!room || data.length < 4) return;
      const to = data.readInt32LE(0);
      const out = Buffer.from(data);
      out.writeInt32LE(ws.id, 0);
      for (const [id, other] of room.peers) {
        if (id === ws.id) continue;
        if (ws.id !== 1 && id !== 1) continue;            // гости говорят только с хозяином
        if (to > 0 && id !== to) continue;
        if (to < 0 && id === -to) continue;
        if (other.readyState === 1) other.send(out);
      }
      return;
    }
    let m;
    try { m = JSON.parse(data); } catch { return; }
    if (!m) return;
    if (m.t === 'list') {
      const list = [...rooms].slice(-50).reverse()
        .map(([id, r]) => ({ id, name: r.name, players: r.peers.size, max: r.max }));
      say(ws, { t: 'list', rooms: list });
    } else if (m.t === 'host' && !ws.room && rooms.size < 200) {
      const id = Math.random().toString(36).slice(2, 8).toUpperCase();
      rooms.set(id, { name: String(m.name || 'Мир').slice(0, 24), max: 8, peers: new Map([[1, ws]]), next: 2 });
      ws.room = id; ws.id = 1;
      say(ws, { t: 'ok', id: 1 });
    } else if (m.t === 'name' && room && ws.id === 1) {
      room.name = String(m.name || 'Мир').slice(0, 24);
    } else if (m.t === 'join' && !ws.room) {
      const r = rooms.get(m.room);
      if (!r || r.peers.size >= r.max) return say(ws, { t: 'no', why: r ? 'В мире нет мест' : 'Этот мир уже закрыт' });
      ws.room = m.room; ws.id = r.next++;
      r.peers.set(ws.id, ws);
      say(ws, { t: 'ok', id: ws.id });
      say(ws, { t: 'in', id: 1 });
      say(r.peers.get(1), { t: 'in', id: ws.id });
    } else if (m.t === 'kick' && room && ws.id === 1) {
      const other = room.peers.get(m.id);
      if (other) other.close();
    }
  });
  ws.on('close', () => {
    const room = rooms.get(ws.room);
    if (!room) return;
    room.peers.delete(ws.id);
    if (ws.id === 1) {           // хозяин ушёл: мир закрывается
      rooms.delete(ws.room);
      for (const other of room.peers.values()) other.close();
    } else {
      say(room.peers.get(1), { t: 'out', id: ws.id });
    }
  });
});

setInterval(() => {   // отключаем пропавших
  for (const ws of wss.clients) {
    if (!ws.alive) { ws.terminate(); continue; }
    ws.alive = false;
    ws.ping();
  }
}, 30000);

web.listen(process.env.PORT || 8080, () => console.log('AUREN server started'));
