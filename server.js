// server.js
// Servidor WebSocket que también sirve archivos estáticos (cliente)
// Requisitos: node >= 14, npm install express ws

const express = require('express');
const http = require('http');
const WebSocket = require('ws');
const path = require('path');

const app = express();
const server = http.createServer(app);
const wss = new WebSocket.Server({ server });

app.use(express.static(path.join(__dirname, 'public')));

// Mensajes en memoria (historial). Limitar para no crecer indefinidamente.
const MAX_HISTORY = 200;
const history = []; // { type: 'message'|'system', user, text, ts }

let nextUserId = 1;

// Broadcast helper
function broadcast(obj, exceptSocket = null) {
  const raw = JSON.stringify(obj);
  wss.clients.forEach((client) => {
    if (client.readyState === WebSocket.OPEN && client !== exceptSocket) {
      client.send(raw);
    }
  });
}

wss.on('connection', (ws, req) => {
  // On connect, wait for client to send an init message with optional username
  ws.isAlive = true;

  // assign temporary id for user until client provides a name
  const assignedId = nextUserId++;
  let username = `Usuario_${assignedId}`;

  // send current history right away
  ws.send(JSON.stringify({ type: 'history', data: history }));

  // Announce join to others
  const joinSys = { type: 'system', text: `${username} se ha conectado.`, ts: Date.now() };
  history.push(joinSys);
  if (history.length > MAX_HISTORY) history.shift();
  broadcast(joinSys, null);

  // store username on socket
  ws.username = username;

  ws.on('message', (msgRaw) => {
    let msg;
    try {
      msg = JSON.parse(msgRaw);
    } catch (e) {
      console.warn('Invalid JSON from client:', msgRaw);
      return;
    }

    if (msg.type === 'init') {
      // client can propose a username; if empty, keep assigned
      if (msg.username && typeof msg.username === 'string' && msg.username.trim() !== '') {
        const old = ws.username;
        ws.username = msg.username.trim();
        username = ws.username;
        const sys = { type: 'system', text: `${old} ahora es ${username}.`, ts: Date.now() };
        history.push(sys);
        if (history.length > MAX_HISTORY) history.shift();
        broadcast(sys);
      } else {
        // send back the assigned username so client knows
        ws.send(JSON.stringify({ type: 'assigned-username', username }));
      }
      return;
    }

    if (msg.type === 'message') {
      const text = ('' + (msg.text || '')).trim();
      if (text.length === 0) return;
      const messageObj = {
        type: 'message',
        user: ws.username,
        text,
        ts: Date.now()
      };
      history.push(messageObj);
      if (history.length > MAX_HISTORY) history.shift();
      broadcast(messageObj);
      return;
    }

    // ignore unknown types
  });

  ws.on('close', () => {
    const leave = { type: 'system', text: `${ws.username} se ha desconectado.`, ts: Date.now() };
    history.push(leave);
    if (history.length > MAX_HISTORY) history.shift();
    broadcast(leave);
  });

  ws.on('error', (err) => {
    console.error('Socket error:', err);
  });

  // ping/pong to detect dead connections (simple)
  ws.on('pong', () => { ws.isAlive = true; });
});

// heartbeat to close dead clients
setInterval(() => {
  wss.clients.forEach((ws) => {
    if (ws.isAlive === false) return ws.terminate();
    ws.isAlive = false;
    ws.ping(() => {});
  });
}, 30000);

const PORT = process.env.PORT || 3000;
server.listen(PORT, () => console.log(`Servidor corriendo en http://localhost:${PORT}`));
