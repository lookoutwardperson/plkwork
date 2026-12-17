/**
 * lan-share 服务端  v2
 * 零依赖，只用 Node 内置模块。端口 53317 对齐 LocalSend 官方默认端口。
 * v2 新增：部门房间 + PIN 隔离、收件/房间持久化、文件流式写盘。
 * 启动：双击 启动.bat，或 node server.js
 */
const http = require('http');
const fs = require('fs');
const path = require('path');
const os = require('os');
const crypto = require('crypto');

const PORT = Number(process.env.PORT || 53317);
const PUBLIC = path.join(__dirname, 'public');
const UPLOADS = path.join(__dirname, 'uploads');
const DATA = path.join(__dirname, 'data.json');
const LOGS = path.join(__dirname, 'logs');
fs.mkdirSync(UPLOADS, { recursive: true });
fs.mkdirSync(LOGS, { recursive: true });

const OFFLINE_MS = 20 * 1000;               // 20 秒无心跳视为离线
const MAX_BYTES = 1024 * 1024 * 1024;       // 单文件上限 1GB（流式，不再整个读进内存）

const devices = new Map();   // id -> { id, name, room, lastSeen }
const rooms = new Map();     // roomName -> pinHash
const inbox = new Map();     // deviceId -> [ meta ]
const files = new Map();     // token -> { ...meta, disk }
const logBuf = [];           // 最近 300 条操作记录（给页面看），同时落 logs/日期.log

const pinHash = s => crypto.createHash('sha256').update(String(s)).digest('hex');

// ---------- 持久化：房间、收件箱、文件索引重启后还在 ----------
(function load() {
  try {
    const s = JSON.parse(fs.readFileSync(DATA, 'utf8'));
    for (const [k, v] of Object.entries(s.rooms || {})) rooms.set(k, v);
    for (const [k, v] of Object.entries(s.inbox || {})) inbox.set(k, v);
    for (const f of s.files || []) {
      const disk = path.join(UPLOADS, f.token);
      if (fs.existsSync(disk)) files.set(f.token, { ...f, disk });
    }
  } catch (_) { /* 首次启动，没有 data.json 属正常 */ }
})();

function persist() {
  try {
    fs.writeFileSync(DATA, JSON.stringify({
      rooms: Object.fromEntries(rooms),
      inbox: Object.fromEntries(inbox),
      files: [...files.values()].map(({ disk, ...f }) => f),
    }));
  } catch (e) { console.log('  [警告] 保存 data.json 失败: ' + e.message); }
}

function json(res, code, obj) {
  const b = Buffer.from(JSON.stringify(obj));
  res.writeHead(code, {
    'Content-Type': 'application/json; charset=utf-8',
    'Content-Length': b.length,
    'Cache-Control': 'no-store',
  });
  res.end(b);
}

function readBody(req) {
  return new Promise((resolve, reject) => {
    const parts = [];
    let n = 0;
    req.on('data', (c) => {
      n += c.length;
      if (n > 1024 * 1024) { reject(new Error('body too large')); req.destroy(); return; }
      parts.push(c);
    });
    req.on('end', () => resolve(Buffer.concat(parts)));
    req.on('error', reject);
  });
}

/** 文件直接流到磁盘，不再整块读进内存；带背压与 1GB 上限 */
function saveStream(req, disk) {
  return new Promise((resolve, reject) => {
    const ws = fs.createWriteStream(disk);
    let n = 0, done = false;
    const fail = (e) => { if (done) return; done = true; ws.destroy(); reject(e); };
    req.on('data', (c) => {
      n += c.length;
      if (n > MAX_BYTES) { fail(new Error('file too large (max 1GB)')); req.destroy(); return; }
      if (!ws.write(c)) req.pause();
    });
    ws.on('drain', () => req.resume());
    req.on('end', () => ws.end());
    req.on('error', fail);
    ws.on('error', fail);
    ws.on('finish', () => { if (!done) { done = true; resolve(n); } });
  });
}

function prune() {
  const now = Date.now();
  for (const [k, v] of devices) if (now - v.lastSeen > OFFLINE_MS) devices.delete(k);
}

function hdr(req, name) {
  const v = req.headers[name];
  return Array.isArray(v) ? v[0] : (v || '');
}
function dec(s) {
  try { return decodeURIComponent(s || ''); } catch (_) { return s || ''; }
}

// ---------- 日志：控制台 + logs/日期.log + 内存缓冲（页面上的「记录」面板读这个） ----------
const pad2 = n => String(n).padStart(2, '0');
const ymd = t => { const d = new Date(t); return d.getFullYear() + '-' + pad2(d.getMonth() + 1) + '-' + pad2(d.getDate()); };
const hms = t => { const d = new Date(t); return pad2(d.getHours()) + ':' + pad2(d.getMinutes()) + ':' + pad2(d.getSeconds()); };
function fmtSize(n) {
  n = Number(n) || 0;
  return n < 1024 ? n + 'B' : n < 1048576 ? (n / 1024).toFixed(1) + 'KB' : (n / 1048576).toFixed(1) + 'MB';
}
/** 真实来源 IP：走 Cloudflare 隧道时 remoteAddress 是 127.0.0.1，真 IP 在 cf-connecting-ip 头里 */
function clientIp(req) {
  const cf = hdr(req, 'cf-connecting-ip');
  const xf = hdr(req, 'x-forwarded-for');
  let ip = cf || (xf ? String(xf).split(',')[0].trim() : '') || (req.socket && req.socket.remoteAddress) || '';
  ip = String(ip).trim();
  if (ip === '::1') ip = '127.0.0.1';
  return ip.replace(/^::ffff:/, '');
}
/** 记一条操作；同时打控制台、追加到 logs/日期.log、进内存缓冲 */
function logEvent(type, o) {
  o = o || {};
  const at = Date.now();
  const rec = {
    at,
    type,
    room: String(o.room || '').slice(0, 30),
    who: String(o.who || '').slice(0, 40),
    to: String(o.to || '').slice(0, 40),
    file: String(o.file || '').slice(0, 120),
    size: Number(o.size) || 0,
    ip: String(o.ip || ''),
    ok: o.ok !== false,
    note: String(o.note || ''),
  };
  logBuf.push(rec);
  if (logBuf.length > 300) logBuf.splice(0, logBuf.length - 300);

  const bits = [
    rec.room && ('部门=' + rec.room),
    rec.who,
    rec.to && ('→ ' + rec.to),
    rec.file && ('文件=' + rec.file),
    rec.size && ('大小=' + fmtSize(rec.size)),
    rec.ip && ('来源=' + rec.ip),
    rec.note,
    rec.ok ? '' : '！失败',
  ].filter(Boolean);
  const line = ymd(at) + ' ' + hms(at) + '  [' + type + ']  ' + bits.join('  ');
  console.log('  ' + line);
  try { fs.appendFileSync(path.join(LOGS, ymd(at) + '.log'), line + '\n'); } catch (_) {}
}
/** 校验房间 PIN；房间不存在时返回 false */
function roomOk(room, pin) {
  const r = String(room || '').trim();
  const h = rooms.get(r);
  return !!h && h === pinHash(String(pin || '').trim());
}
/** 加入或创建房间；返回 'ok' | 'wrong_pin' | 'bad' */
function enterRoom(room, pin) {
  room = String(room || '').trim().slice(0, 30);
  pin = String(pin || '').trim().slice(0, 30);
  if (!room || !pin) return { code: 'bad', room };
  if (!rooms.has(room)) { rooms.set(room, pinHash(pin)); persist(); return { code: 'ok', room }; }
  return { code: roomOk(room, pin) ? 'ok' : 'wrong_pin', room };
}

const MIME = {
  '.html': 'text/html; charset=utf-8',
  '.js': 'text/javascript; charset=utf-8',
  '.css': 'text/css; charset=utf-8',
  '.svg': 'image/svg+xml',
  '.ico': 'image/x-icon',
  '.png': 'image/png',
};

const server = http.createServer(async (req, res) => {
  let u;
  try { u = new URL(req.url, 'http://localhost'); }
  catch (_) { return json(res, 400, { error: 'bad url' }); }
  const p = u.pathname;

  try {
    // ---------- 房间 ----------
    if (p === '/api/rooms' && req.method === 'GET') {
      return json(res, 200, { rooms: [...rooms.keys()] });
    }

    // ---------- 设备注册 / 心跳 ----------
    if (p === '/api/join' && req.method === 'POST') {
      const body = JSON.parse((await readBody(req)).toString('utf8') || '{}');
      const ip = clientIp(req);
      const name = String(body.name || '未命名设备').slice(0, 40);
      const existed = rooms.has(String(body.room || '').trim());
      const e = enterRoom(body.room, body.pin);
      if (e.code === 'bad') {
        logEvent('进入失败', { who: name, ip, ok: false, note: '部门或 PIN 没填' });
        return json(res, 400, { error: '部门名和 PIN 都要填' });
      }
      if (e.code === 'wrong_pin') {
        logEvent('进入失败', { room: e.room, who: name, ip, ok: false, note: 'PIN 不对' });
        return json(res, 403, { error: '这个部门的 PIN 不对' });
      }
      const id = body.id || crypto.randomUUID();
      devices.set(id, { id, name, room: e.room, lastSeen: Date.now() });
      logEvent('进入', { room: e.room, who: name, ip, note: existed ? '' : '新建了这个部门' });
      return json(res, 200, { id, name, room: e.room });
    }

    if (p === '/api/heartbeat' && req.method === 'POST') {
      const body = JSON.parse((await readBody(req)).toString('utf8') || '{}');
      if (!body.id) return json(res, 400, { error: 'missing id' });
      const e = enterRoom(body.room, body.pin);   // 服务重启后也能凭 PIN 恢复
      if (e.code !== 'ok') return json(res, 403, { error: '部门或 PIN 失效，请重新进入' });
      devices.set(body.id, {
        id: body.id,
        name: String(body.name || '未命名设备').slice(0, 40),
        room: e.room,
        lastSeen: Date.now(),
      });
      return json(res, 200, { ok: true, room: e.room });
    }

    if (p === '/api/devices' && req.method === 'GET') {
      const room = (u.searchParams.get('room') || '').trim();
      const pin = (u.searchParams.get('pin') || '').trim();
      if (!roomOk(room, pin)) return json(res, 403, { error: '部门或 PIN 不对' });
      prune();
      return json(res, 200, {
        devices: [...devices.values()].filter(d => d.room === room).map(d => ({ id: d.id, name: d.name })),
        serverTime: Date.now(),
      });
    }

    // ---------- 发送 / 收件 ----------
    if (p === '/api/send' && req.method === 'POST') {
      const fromId = dec(hdr(req, 'x-from-id'));
      const from = dec(hdr(req, 'x-from'));
      const to = dec(hdr(req, 'x-to'));
      const filename = dec(hdr(req, 'x-filename')) || 'unnamed';
      const ip = clientIp(req);
      const t0 = Date.now();
      const fromDev = devices.get(fromId);
      const toDev = devices.get(to);
      if (!fromDev || !toDev) {
        logEvent('发送失败', { who: from, file: filename, ip, ok: false, note: '对方不在线' });
        return json(res, 404, { error: '发送方或接收方不在线' });
      }
      if (fromDev.room !== toDev.room) {
        logEvent('发送失败', { room: fromDev.room, who: fromDev.name, to: toDev.name, file: filename, ip, ok: false, note: '跨部门被拦' });
        return json(res, 403, { error: '不能跨部门发送' });
      }

      const token = crypto.randomBytes(12).toString('hex');
      const disk = path.join(UPLOADS, token);
      let size;
      try {
        size = await saveStream(req, disk);
      } catch (e) {
        try { fs.unlinkSync(disk); } catch (_) {}
        logEvent('发送失败', { room: fromDev.room, who: fromDev.name, to: toDev.name, file: filename, ip, ok: false, note: e.message });
        return json(res, 413, { error: '文件太大或上传中断（上限 1GB）' });
      }
      const meta = { token, filename, size, from: from || fromDev.name, at: Date.now(), room: toDev.room };
      files.set(token, { ...meta, disk });
      if (!inbox.has(to)) inbox.set(to, []);
      inbox.get(to).push(meta);
      persist();
      logEvent('发送', { room: toDev.room, who: fromDev.name, to: toDev.name, file: filename, size, ip, note: (Date.now() - t0) + 'ms' });
      return json(res, 200, { ok: true, token, size });
    }

    if (p === '/api/inbox' && req.method === 'GET') {
      const id = u.searchParams.get('id') || '';
      return json(res, 200, { files: inbox.get(id) || [] });
    }

    // ---------- 操作记录（按部门隔离，只能看自己部门的） ----------
    if (p === '/api/logs' && req.method === 'GET') {
      const room = (u.searchParams.get('room') || '').trim();
      const pin = (u.searchParams.get('pin') || '').trim();
      if (!roomOk(room, pin)) return json(res, 403, { error: '部门或 PIN 不对' });
      const limit = Math.max(1, Math.min(Number(u.searchParams.get('limit')) || 100, 300));
      const list = logBuf.filter(x => x.room === room).slice(-limit).reverse();
      return json(res, 200, { logs: list });
    }

    if (p === '/api/download' && req.method === 'GET') {
      const f = files.get(u.searchParams.get('token') || '');
      const who = devices.get(u.searchParams.get('from') || '');
      if (!f || !fs.existsSync(f.disk)) {
        logEvent('下载失败', { who: who ? who.name : '', ip: clientIp(req), ok: false, note: '文件不存在' });
        return json(res, 404, { error: 'not found' });
      }
      logEvent('下载', { room: f.room, who: who ? who.name : '（未识别）', file: f.filename, size: f.size, ip: clientIp(req) });
      res.writeHead(200, {
        'Content-Type': 'application/octet-stream',
        'Content-Length': f.size,
        'Content-Disposition': "attachment; filename*=UTF-8''" + encodeURIComponent(f.filename),
      });
      return fs.createReadStream(f.disk).pipe(res);
    }

    // ---------- 静态页面 ----------
    const rel = p === '/' ? '/index.html' : p;
    const full = path.resolve(PUBLIC, '.' + rel);
    if (!full.startsWith(path.resolve(PUBLIC))) return json(res, 403, { error: 'forbidden' });
    if (!fs.existsSync(full) || !fs.statSync(full).isFile()) return json(res, 404, { error: 'not found' });
    res.writeHead(200, {
      'Content-Type': MIME[path.extname(full).toLowerCase()] || 'application/octet-stream',
      'Cache-Control': 'no-store',
    });
    return fs.createReadStream(full).pipe(res);
  } catch (e) {
    return json(res, 500, { error: String(e.message || e) });
  }
});

server.listen(PORT, '0.0.0.0', () => {
  console.log('');
  console.log('  局域网互传 v2 已启动（部门房间 + PIN）');
  console.log('  本机打开:   http://localhost:' + PORT);
  const nets = os.networkInterfaces();
  for (const k of Object.keys(nets)) {
    for (const n of nets[k] || []) {
      if (n.family === 'IPv4' && !n.internal) {
        console.log('  同事打开:   http://' + n.address + ':' + PORT + '   (' + k + ')');
      }
    }
  }
  console.log('  已有部门:   ' + (rooms.size ? [...rooms.keys()].join('、') : '（还没有，第一个进来的人创建）'));
  console.log('');
  console.log('  这个窗口别关，关掉服务就停了。');
  console.log('  操作记录：页面上点「记录」，或看 logs 文件夹里按天分的 .log');
  console.log('');
  logEvent('启动', { note: '端口 ' + PORT });
});

// 端口被占 = 本来就有服务在跑。给一句人话，别甩 node 堆栈吓人
server.on('error', (err) => {
  if (err && err.code === 'EADDRINUSE') {
    console.log('');
    console.log('  ================================================');
    console.log('  端口 ' + PORT + ' 已经被占了 —— 说明服务本来就在跑。');
    console.log('  不是坏了，是你多开了一个，它抢不到同一个端口就退了。');
    console.log('');
    console.log('  直接用这个:  http://localhost:' + PORT);
    console.log('  这个窗口可以直接关掉，不用管它。');
    console.log('  ================================================');
    console.log('');
    process.exit(0);
  }
  console.log('');
  console.log('  启动失败: ' + (err && err.message ? err.message : String(err)));
  console.log('');
  process.exit(1);
});
