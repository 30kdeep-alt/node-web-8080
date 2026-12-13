'use strict';

const http = require('http');
const net = require('net');
const { WebSocketServer } = require('ws');

const PORT = Number(process.env.PORT || 8080);
const UUID = (process.env.UUID || '').trim().toLowerCase();
const WS_PATH = process.env.WS_PATH || '/ws';

function uuidBytes(uuid) {
  const hex = uuid.replace(/-/g, '');
  if (!/^[0-9a-f]{32}$/.test(hex)) return null;
  return Buffer.from(hex, 'hex');
}

const UUID_BUF = uuidBytes(UUID);

function parseNodes() {
  const raw = (process.env.NODES || '').trim();
  if (raw) {
    return raw.split(',').map((item) => {
      const [host, remark] = item.split('|');
      return { host: (host || '').trim(), remark: (remark || '').trim() };
    }).filter((n) => n.host);
  }
  const host = (process.env.RAILWAY_PUBLIC_DOMAIN || '').trim();
  if (!host) return [];
  return [{ host, remark: (process.env.NODE_NAME || host).trim() }];
}

function shareLink(node) {
  const params = new URLSearchParams({
    encryption: 'none',
    security: 'tls',
    type: 'ws',
    host: node.host,
    path: WS_PATH,
    sni: node.host,
  });
  return `vless://${UUID}@${node.host}:443?${params.toString()}#${encodeURIComponent(node.remark)}`;
}

function subscriptionBody() {
  const links = parseNodes().map(shareLink).join('\n');
  return Buffer.from(links, 'utf8').toString('base64');
}

function readAddress(buf, offset, type) {
  if (type === 1) {
    if (buf.length < offset + 4) return null;
    return { host: Array.from(buf.subarray(offset, offset + 4)).join('.'), offset: offset + 4 };
  }
  if (type === 2) {
    if (buf.length < offset + 1) return null;
    const len = buf[offset];
    if (buf.length < offset + 1 + len) return null;
    return { host: buf.subarray(offset + 1, offset + 1 + len).toString('utf8'), offset: offset + 1 + len };
  }
  if (type === 3) {
    if (buf.length < offset + 16) return null;
    const parts = [];
    for (let i = 0; i < 16; i += 2) parts.push(buf.readUInt16BE(offset + i).toString(16));
    return { host: parts.join(':'), offset: offset + 16 };
  }
  return null;
}

function parseVless(buf) {
  if (!UUID_BUF || buf.length < 18) return { error: 'short' };
  if (buf[0] !== 0) return { error: 'version' };
  if (!buf.subarray(1, 17).equals(UUID_BUF)) return { error: 'uuid' };
  const addonLen = buf[17];
  let offset = 18 + addonLen;
  if (buf.length < offset + 4) return { error: 'short' };
  const command = buf[offset];
  offset += 1;
  const port = buf.readUInt16BE(offset);
  offset += 2;
  const atyp = buf[offset];
  offset += 1;
  const addr = readAddress(buf, offset, atyp);
  if (!addr) return { error: 'address' };
  return {
    version: buf[0],
    command,
    port,
    host: addr.host,
    payload: buf.subarray(addr.offset),
  };
}

const server = http.createServer((req, res) => {
  const url = new URL(req.url || '/', 'http://localhost');
  if (req.method === 'GET' && url.pathname === '/') {
    res.writeHead(200, { 'content-type': 'text/plain; charset=utf-8' });
    res.end('ok');
    return;
  }
  if (req.method === 'GET' && url.pathname === '/sub') {
    res.writeHead(200, { 'content-type': 'text/plain; charset=utf-8' });
    res.end(subscriptionBody());
    return;
  }
  res.writeHead(404, { 'content-type': 'text/plain; charset=utf-8' });
  res.end('not found');
});

const wss = new WebSocketServer({ noServer: true });

server.on('upgrade', (req, socket, head) => {
  const url = new URL(req.url || '/', 'http://localhost');
  if (url.pathname !== WS_PATH) {
    socket.destroy();
    return;
  }
  wss.handleUpgrade(req, socket, head, (ws) => wss.emit('connection', ws, req));
});

wss.on('connection', (ws) => {
  let remote = null;
  let ready = false;
  const pending = [];

  const fail = () => {
    try { ws.close(); } catch {}
    if (remote) remote.destroy();
  };

  ws.on('message', (data) => {
    const buf = Buffer.isBuffer(data) ? data : Buffer.from(data);
    if (!ready && !remote) {
      const parsed = parseVless(buf);
      if (parsed.error || parsed.command !== 1) {
        fail();
        return;
      }
      remote = net.connect({ host: parsed.host, port: parsed.port });
      remote.on('connect', () => {
        ready = true;
        ws.send(Buffer.from([parsed.version, 0]));
        if (parsed.payload.length) remote.write(parsed.payload);
        for (const chunk of pending) remote.write(chunk);
        pending.length = 0;
      });
      remote.on('data', (chunk) => {
        if (ws.readyState === ws.OPEN) ws.send(chunk);
      });
      remote.on('error', fail);
      remote.on('close', () => {
        try { ws.close(); } catch {}
      });
      return;
    }
    if (!ready) pending.push(buf);
    else if (remote) remote.write(buf);
  });

  ws.on('close', () => { if (remote) remote.destroy(); });
  ws.on('error', () => { if (remote) remote.destroy(); });
});

server.listen(PORT, '0.0.0.0', () => {
  console.log(`listening on ${PORT}`);
});
