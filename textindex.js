const { WebSocketServer } = require('ws');
const PORT = process.env.PORT || 10000;
const wss = new WebSocketServer({ port: PORT });
const rooms = new Map();
let nextId = 1;

wss.on('connection', (ws) => {
  ws.id = String(nextId++);
  ws.room = null;
  ws.name = '';
  ws.on('message', (raw) => {
    let msg; try { msg = JSON.parse(raw); } catch { return; }
    if (msg.type === 'join') {
      ws.room = msg.room; ws.name = msg.name || '用户';
      if (!rooms.has(ws.room)) rooms.set(ws.room, new Map());
      const room = rooms.get(ws.room);
      const peers = [...room.values()].map(i => ({ id: i.id, name: i.name }));
      ws.send(JSON.stringify({ type: 'peers', selfId: ws.id, peers }));
      for (const [c] of room) if (c.readyState === 1)
        c.send(JSON.stringify({ type: 'peer-joined', id: ws.id, name: ws.name }));
      room.set(ws, { id: ws.id, name: ws.name });
    }
    if (msg.type === 'signal') {
      const room = rooms.get(ws.room); if (!room) return;
      for (const [c] of room) if (c.id === msg.to && c.readyState === 1) {
        c.send(JSON.stringify({ type: 'signal', from: ws.id, data: msg.data })); return;
      }
    }
  });
  ws.on('close', () => {
    if (!ws.room || !rooms.has(ws.room)) return;
    const room = rooms.get(ws.room); room.delete(ws);
    for (const [c] of room) if (c.readyState === 1)
      c.send(JSON.stringify({ type: 'peer-left', id: ws.id }));
    if (room.size === 0) rooms.delete(ws.room);
  });
});
console.log('信令服务器启动，端口:', PORT);
