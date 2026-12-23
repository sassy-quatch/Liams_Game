const http = require('http'), fs = require('fs'), path = require('path');
const { WebSocketServer } = require('ws');
const server = http.createServer((req, res) => {
  res.writeHead(200, { 'Content-Type': 'text/html; charset=utf-8' });
  fs.createReadStream(path.join(__dirname, 'index.html')).pipe(res);
});
const wss = new WebSocketServer({ server, maxPayload: 1024 });
let nextId = 1;
const send = (from, msg) => wss.clients.forEach(c => {
  if (c !== from && c.readyState === 1) c.send(JSON.stringify(msg));
});
const vec = a => Array.isArray(a) && a.length === 3 && a.every(Number.isFinite);
wss.on('connection', ws => {
  if (wss.clients.size > 20) return ws.close();
  const id = nextId++;
  ws.on('message', data => {
    try {
      const { h, l, r } = JSON.parse(data);
      if (vec(h) && vec(l) && vec(r)) send(ws, { id, h, l, r });
    } catch {}
  });
  ws.on('error', () => {});
  ws.on('close', () => send(ws, { id, gone: true }));
});
server.listen(process.env.PORT || 3000, () => console.log('Summit Scramble running'));
