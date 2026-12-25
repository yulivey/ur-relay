// VLESS-over-WebSocket relay entry whose outbound dials through a
// URnetwork hosted HTTPS proxy (TLS to the edge, then CONNECT target).
// Written for this deployment; no third-party relay code.
//
// Env: PORT, UUID, UR_PROXY_HOST, UR_PROXY_PORT, WS_PATH (default /relay)
// Optional EGRESS_PROXY=host:port chains a first CONNECT (local testing
// inside a sandbox with no direct egress); unset in production.
const http = require('http');
const net = require('net');
const tls = require('tls');
const { WebSocketServer } = require('ws');

const PORT = process.env.PORT || 8080;
const UUID = (process.env.UUID || '').replace(/-/g, '').toLowerCase();
const UR_HOST = process.env.UR_PROXY_HOST || '';
const UR_PORT = parseInt(process.env.UR_PROXY_PORT || '7167', 10);
const WS_PATH = process.env.WS_PATH || '/relay';
const EGRESS = process.env.EGRESS_PROXY || '';

if (!UUID || !UR_HOST) {
  console.error('UUID and UR_PROXY_HOST are required');
  process.exit(1);
}

function connectViaEgress(host, port) {
  return new Promise((resolve, reject) => {
    if (!EGRESS) {
      const sock = net.connect(port, host);
      sock.once('connect', () => resolve(sock));
      sock.once('error', reject);
      return;
    }
    const [eh, ep] = EGRESS.split(':');
    const sock = net.connect(parseInt(ep, 10), eh);
    sock.once('error', reject);
    sock.once('connect', () => {
      sock.write(`CONNECT ${host}:${port} HTTP/1.1\r\nHost: ${host}:${port}\r\n\r\n`);
      let buf = Buffer.alloc(0);
      const onData = (chunk) => {
        buf = Buffer.concat([buf, chunk]);
        const idx = buf.indexOf('\r\n\r\n');
        if (idx === -1) return;
        sock.removeListener('data', onData);
        const head = buf.slice(0, idx).toString('latin1');
        if (!head.includes(' 200')) return reject(new Error(head.split('\r\n')[0]));
        resolve(sock);
      };
      sock.on('data', onData);
    });
  });
}

function httpConnect(sock, host, port) {
  return new Promise((resolve, reject) => {
    sock.write(`CONNECT ${host}:${port} HTTP/1.1\r\nHost: ${host}:${port}\r\n\r\n`);
    let buf = Buffer.alloc(0);
    const onData = (chunk) => {
      buf = Buffer.concat([buf, chunk]);
      const idx = buf.indexOf('\r\n\r\n');
      if (idx === -1) return;
      sock.removeListener('data', onData);
      const head = buf.slice(0, idx).toString('latin1');
      if (!head.includes(' 200')) return reject(new Error(head.split('\r\n')[0]));
      const rest = buf.slice(idx + 4);
      if (rest.length) sock.unshift(rest);
      resolve(sock);
    };
    sock.on('data', onData);
    sock.once('error', reject);
  });
}

async function dialTarget(host, port) {
  const raw = await connectViaEgress(UR_HOST, UR_PORT);
  const edge = tls.connect({ socket: raw, servername: UR_HOST });
  await new Promise((resolve, reject) => {
    edge.once('secureConnect', resolve);
    edge.once('error', reject);
  });
  await httpConnect(edge, host, port);
  return edge;
}

function parseVless(buf) {
  if (buf.length < 18) return null;
  const version = buf[0];
  const uuid = buf.slice(1, 17).toString('hex');
  if (uuid !== UUID) return null;
  let off = 17;
  const addonLen = buf[off++];
  off += addonLen;
  const cmd = buf[off++];
  if (cmd !== 1) return null; // TCP only
  const port = buf.readUInt16BE(off); off += 2;
  const addrType = buf[off++];
  let host;
  if (addrType === 1) {
    host = [...buf.slice(off, off + 4)].join('.'); off += 4;
  } else if (addrType === 2) {
    const len = buf[off++];
    host = buf.slice(off, off + len).toString('utf8'); off += len;
  } else if (addrType === 3) {
    const parts = [];
    for (let i = 0; i < 8; i++) parts.push(buf.readUInt16BE(off + i * 2).toString(16));
    host = parts.join(':'); off += 16;
  } else return null;
  return { version, host, port, rest: buf.slice(off) };
}

const server = http.createServer((req, res) => {
  res.writeHead(200, { 'Content-Type': 'text/plain' });
  res.end('ok');
});
const wss = new WebSocketServer({ noServer: true });

server.on('upgrade', (req, socket, head) => {
  const path = (req.url || '').split('?')[0];
  if (path !== WS_PATH) { socket.destroy(); return; }
  wss.handleUpgrade(req, socket, head, (ws) => wss.emit('connection', ws, req));
});

wss.on('connection', (ws) => {
  let target = null;
  let pending = [];
  ws.on('message', async (data) => {
    const buf = Buffer.isBuffer(data) ? data : Buffer.from(data);
    if (target) { target.write(buf); return; }
    if (pending === null) return;
    pending.push(buf);
    const joined = Buffer.concat(pending);
    const parsed = parseVless(joined);
    if (!parsed) {
      if (joined.length > 512) ws.close();
      return;
    }
    pending = null;
    try {
      target = await dialTarget(parsed.host, parsed.port);
    } catch (e) {
      ws.close();
      return;
    }
    ws.send(Buffer.from([parsed.version, 0]));
    if (parsed.rest.length) target.write(parsed.rest);
    target.on('data', (chunk) => { if (ws.readyState === 1) ws.send(chunk); });
    target.on('close', () => ws.close());
    target.on('error', () => ws.close());
  });
  ws.on('close', () => { if (target) target.destroy(); });
  ws.on('error', () => { if (target) target.destroy(); });
});

server.listen(PORT, () => console.log('relay listening on', PORT));
