'use strict';
const { WebSocketServer } = require('ws');

const PORT = Number(process.env.PORT) || 3000;
const MAX_TEXT = 500;                 // znaków w wiadomości
const MAX_PHOTO = 6 * 1024 * 1024;    // 6 MB na zdjecie
const MAX_FRAME = 8 * 1024 * 1024;    // twardy limit ramki WS
const RATE_BYTES_PER_SEC = 6 * 1024 * 1024;

// Ramka binarna: [typ:1][UUID:16][payload]
// klient -> serwer: UUID = odbiorca; serwer -> klient: UUID = nadawca
const T_AUDIO = 1, T_VIDEO = 2, T_PHOTO = 3;

const clients = new Map(); // uuid(32 hex) -> ws

const normUuid = (s) => {
  if (typeof s !== 'string') return null;
  const u = s.replace(/-/g, '').toLowerCase();
  return /^[0-9a-f]{32}$/.test(u) ? u : null;
};

const sendJson = (ws, obj) => {
  if (ws && ws.readyState === 1) ws.send(JSON.stringify(obj));
};

// Stan rozmowy: ws.call = { peer: uuid, state: 'ringing'|'active', video: bool, caller: bool }
function endCall(ws, notify = true, reason = 'hangup') {
  const call = ws.call;
  if (!call) return;
  ws.call = null;
  const other = clients.get(call.peer);
  if (other && other.call && other.call.peer === ws.id) {
    other.call = null;
    if (notify) sendJson(other, { t: 'ended', from: ws.id, reason });
  }
}

function handleJson(ws, msg) {
  if (msg.t === 'login') {
    const id = normUuid(msg.uuid);
    if (!id) return sendJson(ws, { t: 'err', code: 'bad_uuid' });
    if (ws.id) return;
    const old = clients.get(id);
    if (old) old.close(4000, 'replaced');
    ws.id = id;
    ws.name = String(msg.name || '').slice(0, 16);
    clients.set(id, ws);
    return sendJson(ws, { t: 'ok', uuid: id });
  }

  if (!ws.id) return sendJson(ws, { t: 'err', code: 'not_logged_in' });

  const to = normUuid(msg.to);
  const target = to ? clients.get(to) : null;

  switch (msg.t) {
    case 'lookup': {
      return sendJson(ws, { t: 'presence', uuid: to, online: !!target });
    }
    case 'msg': {
      if (!target) return sendJson(ws, { t: 'err', code: 'offline', to });
      const text = String(msg.text || '').slice(0, MAX_TEXT);
      if (!text) return;
      return sendJson(target, { t: 'msg', from: ws.id, name: ws.name, text, ts: Date.now() });
    }
    case 'call': {
      if (!target || target === ws) return sendJson(ws, { t: 'err', code: 'offline', to });
      if (ws.call || target.call) return sendJson(ws, { t: 'busy', to });
      const video = !!msg.video;
      ws.call = { peer: to, state: 'ringing', video, caller: true };
      target.call = { peer: ws.id, state: 'ringing', video, caller: false };
      return sendJson(target, { t: 'incoming', from: ws.id, name: ws.name, video });
    }
    case 'accept': {
      const c = ws.call;
      if (!c || c.caller || c.state !== 'ringing') return;
      const caller = clients.get(c.peer);
      if (!caller || !caller.call) return endCall(ws, false);
      c.state = 'active';
      caller.call.state = 'active';
      return sendJson(caller, { t: 'accepted', from: ws.id, video: c.video });
    }
    case 'reject': {
      const c = ws.call;
      if (!c || c.caller || c.state !== 'ringing') return;
      return endCall(ws, true, 'rejected');
    }
    case 'hangup': {
      return endCall(ws, true, 'hangup');
    }
    default:
      return sendJson(ws, { t: 'err', code: 'unknown_type' });
  }
}

function handleBinary(ws, buf) {
  if (!ws.id || buf.length < 18) return;

  // limit przepustowości (okno 1 s)
  const now = Date.now();
  if (now - ws.winStart >= 1000) { ws.winStart = now; ws.winBytes = 0; }
  ws.winBytes += buf.length;
  if (ws.winBytes > RATE_BYTES_PER_SEC) return; // odrzuć nadmiar

  const type = buf[0];
  const to = buf.subarray(1, 17).toString('hex');
  const target = clients.get(to);
  if (!target) return;

  if (type === T_AUDIO || type === T_VIDEO) {
    const c = ws.call;
    if (!c || c.state !== 'active' || c.peer !== to) return;
    if (type === T_VIDEO && !c.video) return;
    // backpressure: pomiń klatki, jeśli odbiorca nie nadąża
    if (target.bufferedAmount > 512 * 1024) return;
  } else if (type === T_PHOTO) {
    if (buf.length - 17 > MAX_PHOTO) return;
  } else {
    return;
  }

  // podmień odbiorcę na nadawcę i prześlij dalej
  const out = Buffer.from(buf);
  Buffer.from(ws.id, 'hex').copy(out, 1);
  target.send(out, { binary: true });
}

const wss = new WebSocketServer({ port: PORT, maxPayload: MAX_FRAME });

wss.on('connection', (ws) => {
  ws.id = null;
  ws.name = '';
  ws.call = null;
  ws.alive = true;
  ws.winStart = Date.now();
  ws.winBytes = 0;

  // brak loginu w 10 s -> rozłącz
  const loginTimer = setTimeout(() => { if (!ws.id) ws.close(4001, 'login timeout'); }, 10000);

  ws.on('pong', () => { ws.alive = true; });

  ws.on('message', (data, isBinary) => {
    try {
      if (isBinary) return handleBinary(ws, data);
      handleJson(ws, JSON.parse(data.toString()));
    } catch {
      sendJson(ws, { t: 'err', code: 'bad_message' });
    }
  });

  ws.on('close', () => {
    clearTimeout(loginTimer);
    if (ws.id) {
      endCall(ws, true, 'disconnected');
      if (clients.get(ws.id) === ws) clients.delete(ws.id);
    }
  });

  ws.on('error', () => {});
});

// heartbeat co 30 s
setInterval(() => {
  for (const ws of wss.clients) {
    if (!ws.alive) { ws.terminate(); continue; }
    ws.alive = false;
    ws.ping();
  }
}, 30000);

console.log(`Phone relay nasluchuje na ws://0.0.0.0:${PORT}`);
