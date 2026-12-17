/**
 * lan-share 服务端  v3.2
 * 零依赖，只用 Node 内置模块。端口 53317 对齐 LocalSend 官方默认端口。
 *
 * v3 相对 v2 的改动：
 *   1. 单文件上限 1GB → 10GB（可用环境变量 MAX_FILE_GB 覆盖），并关掉 Node 默认 5 分钟的请求超时
 *   2. 上传改成「分片追加 + 断点续传」：断了从断点接着传，不用重来
 *   3. 接收方能看到「谁正在给我发文件、传了多少」的实时进度
 *   4. 接收方下载完成的那一刻，服务器上的副本立刻删除（服务器只做中转，不做仓库）
 *   5. 磁盘剩余空间预检，快写满时提前拒绝，不把服务器撑爆
 *
 * v3.1 新增：
 *   6. 发出后 24 小时没人接收，服务器自动清理这份暂存（EXPIRE_HOURS 可改，0 = 永不自动清理）
 *      —— 防止「A 发了，B 一直不来收」的文件把服务器磁盘永久占住
 *
 * v3.2 新增：
 *   7. 接收方收好之后不再立刻删服务器副本：文件一直保留到过期（at + EXPIRE_HOURS），
 *      期间收件方可以「重新下载」，或点「打开」直接在浏览器里预览（/api/open）
 *      —— 下载失败可以重来，不用翻下载文件夹找文件；到点仍由 sweep 自动清理
 *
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
const PARTS = path.join(UPLOADS, '.parts');
const DATA = path.join(__dirname, 'data.json');
const LOGS = path.join(__dirname, 'logs');
for (const d of [UPLOADS, PARTS, LOGS]) fs.mkdirSync(d, { recursive: true });

const GB = 1024 * 1024 * 1024;
const MAX_GB = Math.max(1, Math.min(Number(process.env.MAX_FILE_GB) || 10, 200));
const MAX_BYTES = Math.round(MAX_GB * GB);            // 单文件上限，默认 10GB
const CHUNK_BYTES = Math.round(Math.min(Math.max(Number(process.env.CHUNK_MB) || 8, 1), 64) * 1024 * 1024);
const RESERVE_BYTES = 1.5 * GB;                       // 磁盘永远留 1.5GB，不够就不收
const OFFLINE_MS = 20 * 1000;                         // 20 秒无心跳视为离线
const PART_TTL_MS = 24 * 3600 * 1000;                 // 半截文件 24 小时没人续传就清掉
// 完整文件在服务器上保留多久（从发出时间算）：没接收的到点清掉；已接收的到点后不能再重新下载/打开。
// 默认 24 小时；设 0 表示永不自动清理。
const EXPIRE_HOURS = process.env.EXPIRE_HOURS === undefined ? 24 : Math.max(0, Number(process.env.EXPIRE_HOURS) || 0);
const EXPIRE_MS = EXPIRE_HOURS * 3600 * 1000;
const SWEEP_MS = Math.max(2000, Number(process.env.SWEEP_MS) || 10 * 60 * 1000);  // 打扫间隔，测试时可调小

const devices = new Map();   // id -> { id, name, room, lastSeen }
const rooms = new Map();     // roomName -> pinHash
const inbox = new Map();     // deviceId -> [ token ]
const files = new Map();     // token -> { token, filename, size, from, fromId, to, toName, at, room, delivered, disk, sent }
const parts = new Map();     // key -> { key, name, size, to, toName, from, fromId, room, at, received, disk }
const expired = new Map();   // token -> { at, filename } 过期记录，留 24 小时好让发件人看到「已过期」而不是「不见了」
const logBuf = [];           // 最近 300 条操作记录（给页面看），同时落 logs/日期.log

const pinHash = s => crypto.createHash('sha256').update(String(s)).digest('hex');

// ---------- 持久化：房间、收件箱、文件索引、半截上传，重启后都还在 ----------
let migrated = false;
(function load() {
  let s;
  try { s = JSON.parse(fs.readFileSync(DATA, 'utf8')); }
  catch (_) { return; }   // 首次启动，没有 data.json 属正常

  for (const [k, v] of Object.entries(s.rooms || {})) rooms.set(k, v);

  // files：v2 存的是纯 meta，v3 多一个 delivered 标记
  const byToken = new Map();
  for (const f of s.files || []) {
    if (!f || !f.token) continue;
    const disk = path.join(UPLOADS, f.token);
    const hasDisk = fs.existsSync(disk);
    // 旧版「收好即删」的 delivered 记录磁盘上已经没有文件了，disk 留 null（界面上不再给重下/打开按钮）
    if (f.delivered || hasDisk) byToken.set(f.token, { ...f, disk: hasDisk ? disk : null });
  }

  // inbox：v2 存的是整条 meta 数组，v3 只存 token。两种都能吃
  for (const [devId, arr] of Object.entries(s.inbox || {})) {
    const toks = [];
    for (const x of arr || []) {
      if (typeof x === 'string') { if (byToken.has(x)) toks.push(x); continue; }
      if (!x || !x.token) continue;
      migrated = true;
      if (!byToken.has(x.token)) {
        const disk = path.join(UPLOADS, x.token);
        if (!fs.existsSync(disk)) continue;
        byToken.set(x.token, { ...x, delivered: false, disk });
      }
      toks.push(x.token);
    }
    if (toks.length) inbox.set(devId, toks);
  }
  for (const [t, f] of byToken) files.set(t, f);

  // parts：半截上传，received 以磁盘实际大小为准
  for (const [k, p] of Object.entries(s.parts || {})) {
    if (!p || !p.key) continue;
    const disk = path.join(PARTS, p.key);
    let have = 0;
    try { have = fs.statSync(disk).size; } catch (_) { continue; }
    parts.set(k, { ...p, received: have, live: have, disk });
  }
})();

function persist() {
  try {
    const out = {
      v: 3,
      rooms: Object.fromEntries(rooms),
      inbox: Object.fromEntries(inbox),
      files: [...files.values()].map(({ disk, sent, ...f }) => f),
      parts: [...parts.values()].map(({ disk, busy, received, live, ...p }) => p),
    };
    fs.writeFileSync(DATA, JSON.stringify(out));
  } catch (e) { console.log('  [警告] 保存 data.json 失败: ' + e.message); }
}
if (migrated) {
  try { fs.copyFileSync(DATA, DATA + '.bak-v2'); } catch (_) {}
  persist();
  console.log('  [提示] data.json 已从 v2 格式升级到 v3，旧文件备份在 data.json.bak-v2');
}

function json(res, code, obj) {
  if (res.headersSent) { try { res.end(); } catch (_) {} return; }
  const b = Buffer.from(JSON.stringify(obj));
  res.writeHead(code, {
    'Content-Type': 'application/json; charset=utf-8',
    'Content-Length': b.length,
    'Cache-Control': 'no-store',
  });
  res.end(b);
}

function readBody(req, max) {
  return new Promise((resolve, reject) => {
    const parts_ = [];
    let n = 0;
    req.on('data', (c) => {
      n += c.length;
      if (n > (max || 1024 * 1024)) { reject(new Error('body too large')); req.destroy(); return; }
      parts_.push(c);
    });
    req.on('end', () => resolve(Buffer.concat(parts_)));
    req.on('error', reject);
  });
}

/** 把一个分片追加到磁盘，带背压；onData 用来实时算进度（不等整块写完） */
function appendChunk(req, disk, maxBytes, onData) {
  return new Promise((resolve, reject) => {
    const ws = fs.createWriteStream(disk, { flags: 'a' });
    let n = 0, done = false;
    const fail = (e) => { if (done) return; done = true; ws.destroy(); reject(e); };
    req.on('data', (c) => {
      n += c.length;
      if (n > maxBytes) { fail(new Error('这一块比约定的还大')); try { req.destroy(); } catch (_) {} return; }
      if (onData) { try { onData(n); } catch (_) {} }
      if (!ws.write(c)) req.pause();
    });
    ws.on('drain', () => req.resume());
    req.on('end', () => ws.end());
    req.on('error', fail);
    ws.on('error', fail);
    ws.on('finish', () => { if (!done) { done = true; resolve(n); } });
  });
}

function freeBytes() {
  try {
    const s = fs.statfsSync(UPLOADS);
    return Number(s.bavail) * Number(s.bsize);
  } catch (_) { return -1; }
}

function prune() {
  const now = Date.now();
  for (const [k, v] of devices) if (now - v.lastSeen > OFFLINE_MS) devices.delete(k);
}

/** 定期打扫：半截上传、到期文件（含已接收的）、过期记录、收件箱长度 */
function sweep() {
  const now = Date.now();
  let dirty = false;

  // 1) 传到一半就没人续了
  for (const [k, p] of parts) {
    if (p.busy) continue;
    if (now - p.at > PART_TTL_MS) {
      try { fs.unlinkSync(p.disk); } catch (_) {}
      parts.delete(k); dirty = true;
      logEvent('清理', { room: p.room, file: p.name, note: '半截上传过期' });
    }
  }

  // 2) 到点清理：没接收的过期删掉（并提醒发件人）；已接收的也删，只是之后不能再重新下载/打开
  for (const [t, f] of files) {
    syncSent(f);
    if (dlActive(f)) continue;                  // 对方正在下载（含重新下载），这一轮先不动它
    if (!EXPIRE_MS || now - (f.at || 0) <= EXPIRE_MS) continue;
    try { if (f.disk) fs.unlinkSync(f.disk); } catch (_) {}
    files.delete(t);
    const arr = inbox.get(f.to);
    if (arr) inbox.set(f.to, arr.filter(x => x !== t));
    dirty = true;
    if (f.delivered) {
      logEvent('清理', {
        room: f.room, who: f.toName, file: f.filename, size: f.size,
        note: '保留 ' + EXPIRE_HOURS + ' 小时到期，服务器副本已删除',
      });
    } else {
      expired.set(t, { at: now, filename: f.filename, from: f.from, fromId: f.fromId, to: f.to, size: f.size, room: f.room, reason: 'expire' });
      logEvent('过期清理', {
        room: f.room, who: f.from, to: f.toName, file: f.filename, size: f.size,
        note: EXPIRE_HOURS + ' 小时没人接收，服务器暂存已删除',
      });
    }
  }

  // 3) 过期记录本身也别无限攒
  for (const [t, x] of expired) if (now - x.at > PART_TTL_MS) expired.delete(t);

  // 4) 收件箱长度兜底
  for (const [devId, arr] of inbox) {
    if (arr.length > 200) { inbox.set(devId, arr.slice(-200)); dirty = true; }
  }
  if (dirty) persist();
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
  if (n < 1024) return n + 'B';
  if (n < 1048576) return (n / 1024).toFixed(1) + 'KB';
  if (n < GB) return (n / 1048576).toFixed(1) + 'MB';
  return (n / GB).toFixed(2) + 'GB';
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

/** 下载是否「还在进行」：20 秒没有新字节推出去，就当这条连接已经废了 */
function dlActive(f) {
  return f.sent > 0 && Date.now() - (f.dlAt || 0) < 20000;
}
/** 把僵死的下载状态清掉，避免一直显示「对方正在接收」 */
function syncSent(f) {
  if (!f.delivered && f.sent && !dlActive(f)) { f.sent = 0; f.dlAt = 0; }
}

/** 给前端看的实时进度：优先用「正在写盘」的字节数，比按块跳更顺滑 */
const liveOf = p => Math.max(0, Math.min(Number(p.live || p.received || 0), Number(p.size || 0)));
/** 给前端看的文件状态：ready 等对方接收 / delivering 对方正在下 / done 对方收好了 */
function metaOut(f) {
  syncSent(f);
  const phase = f.delivered ? 'done' : (f.sent ? 'delivering' : 'ready');
  const pct = f.sent ? Math.min(100, Math.round(f.sent / (f.size || 1) * 100)) : 0;
  const available = !!f.disk;   // 服务器上还有副本；旧版「收好即删」的 delivered 记录没有
  return {
    token: f.token,
    filename: f.filename,
    size: f.size,
    from: f.from,
    at: f.at,
    delivered: !!f.delivered,
    phase,
    pct,
    available,
    openable: !!openMime(f.filename),   // 浏览器能直接打开预览（PDF / 图片 / 文本 / 音视频）
    tried: !!f.tried,                   // 点过下载；失败后按钮显示「重新下载」
    // 0 表示不限时（旧版已删除的文件，或管理员关掉了自动清理）
    expiresAt: (available && EXPIRE_MS) ? (f.at || 0) + EXPIRE_MS : 0,
  };
}
/** 服务器上暂存了多少（含已接收、还没到期的） */
function storageInfo() {
  let used = 0;
  for (const f of files.values()) if (f.disk) used += f.size || 0;
  for (const p of parts.values()) used += p.received || 0;
  return { used, free: freeBytes(), max: MAX_BYTES, maxGb: MAX_GB, chunk: CHUNK_BYTES, reserve: RESERVE_BYTES, expireHours: EXPIRE_HOURS, expireMs: EXPIRE_MS };
}

const MIME = {
  '.html': 'text/html; charset=utf-8',
  '.js': 'text/javascript; charset=utf-8',
  '.css': 'text/css; charset=utf-8',
  '.svg': 'image/svg+xml',
  '.ico': 'image/x-icon',
  '.png': 'image/png',
};

// 「打开」按钮能在浏览器里直接预览的格式。html / svg 故意不放：同源内联渲染有脚本执行风险。
const VIEW_MIME = {
  '.txt': 'text/plain; charset=utf-8',
  '.log': 'text/plain; charset=utf-8',
  '.md': 'text/plain; charset=utf-8',
  '.csv': 'text/plain; charset=utf-8',
  '.json': 'text/plain; charset=utf-8',
  '.xml': 'text/plain; charset=utf-8',
  '.ini': 'text/plain; charset=utf-8',
  '.pdf': 'application/pdf',
  '.png': 'image/png',
  '.jpg': 'image/jpeg',
  '.jpeg': 'image/jpeg',
  '.gif': 'image/gif',
  '.webp': 'image/webp',
  '.bmp': 'image/bmp',
  '.ico': 'image/x-icon',
  '.mp4': 'video/mp4',
  '.m4v': 'video/mp4',
  '.webm': 'video/webm',
  '.ogv': 'video/ogg',
  '.mov': 'video/quicktime',
  '.mp3': 'audio/mpeg',
  '.wav': 'audio/wav',
  '.ogg': 'audio/ogg',
  '.m4a': 'audio/mp4',
  '.aac': 'audio/aac',
  '.flac': 'audio/flac',
};
/** 浏览器能不能直接打开这个文件；能就返回 Content-Type，不能返回 null */
function openMime(name) {
  return VIEW_MIME[path.extname(String(name || '')).toLowerCase()] || null;
}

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
      return json(res, 200, { id, name, room: e.room, maxGb: MAX_GB, chunk: CHUNK_BYTES });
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
      // 心跳顺便把「谁正在给我发」的实时进度带回去，省一次请求
      const live = [...parts.values()]
        .filter(x => x.to === body.id)
        .map(x => ({ key: x.key, name: x.name, size: x.size, from: x.from, received: liveOf(x), pct: Math.round(liveOf(x) / (x.size || 1) * 100) }));
      return json(res, 200, { ok: true, room: e.room, live, storage: storageInfo() });
    }

    if (p === '/api/devices' && req.method === 'GET') {
      const room = (u.searchParams.get('room') || '').trim();
      const pin = (u.searchParams.get('pin') || '').trim();
      if (!roomOk(room, pin)) return json(res, 403, { error: '部门或 PIN 不对' });
      prune();
      return json(res, 200, {
        devices: [...devices.values()].filter(d => d.room === room).map(d => ({ id: d.id, name: d.name })),
        serverTime: Date.now(),
        storage: storageInfo(),
      });
    }

    // ---------- 分片上传：开始 / 传一块 / 收尾 / 取消 ----------
    if (p === '/api/send/init' && req.method === 'POST') {
      const body = JSON.parse((await readBody(req)).toString('utf8') || '{}');
      const fromDev = devices.get(String(body.fromId || ''));
      const toDev = devices.get(String(body.to || ''));
      if (!fromDev || !toDev) return json(res, 404, { error: '发送方或接收方不在线' });
      if (fromDev.room !== toDev.room) return json(res, 403, { error: '不能跨部门发送' });

      const name = String(body.name || 'unnamed').slice(0, 200);
      const size = Math.floor(Number(body.size));
      if (!Number.isFinite(size) || size <= 0) return json(res, 400, { error: '空文件不能发' });
      if (size > MAX_BYTES) {
        return json(res, 413, { error: '文件 ' + fmtSize(size) + '，超过上限 ' + MAX_GB + 'GB' });
      }

      // 指纹由客户端给（设备 id + 目标 + 文件名 + 大小 + 修改时间），服务端再压成 24 位 key。
      // 同一个文件重传时指纹一致，就能接着上次的断点传。
      const fp = String(body.fp || '').slice(0, 400);
      if (!fp) return json(res, 400, { error: '缺少文件指纹' });
      const key = crypto.createHash('sha1').update(fp).digest('hex').slice(0, 24);

      let part = parts.get(key);
      let have = 0;
      if (part) {
        try { have = fs.statSync(part.disk).size; } catch (_) { have = 0; }
        if (part.size !== size || part.to !== body.to || part.fromId !== body.fromId) {
          // 指纹撞了（或客户端换了文件），旧半截作废
          try { fs.unlinkSync(part.disk); } catch (_) {}
          parts.delete(key);
          part = null;
          have = 0;
        }
      }
      if (!part) {
        part = {
          key,
          name,
          size,
          to: body.to,
          toName: toDev.name,
          from: fromDev.name,
          fromId: fromDev.id,
          room: toDev.room,
          at: Date.now(),
          received: 0,
          live: 0,
          disk: path.join(PARTS, key),
        };
        parts.set(key, part);
      }
      part.name = name;
      part.at = Date.now();
      part.received = have;
      part.live = have;

      const need = size - have;
      if (need > 0) {
        const free = freeBytes();
        if (free >= 0 && free - need < RESERVE_BYTES) {
          return json(res, 507, {
            error: '服务器磁盘不够：这个文件还需要 ' + fmtSize(need) + '，但只剩 ' + fmtSize(free) +
                   '（服务器要留 1.5GB 余量）。等旧文件过期自动清理，或清理服务器磁盘。',
          });
        }
      }
      persist();
      return json(res, 200, { key, received: have, chunk: CHUNK_BYTES, maxGb: MAX_GB });
    }

    if (p === '/api/send/chunk' && req.method === 'PUT') {
      const key = (u.searchParams.get('key') || '').trim();
      const offset = Math.floor(Number(u.searchParams.get('offset')));
      const part = parts.get(key);
      if (!part) return json(res, 404, { error: '上传会话不存在，请重新开始' });

      let have = 0;
      try { have = fs.statSync(part.disk).size; } catch (_) { have = 0; }
      part.received = have;

      if (!Number.isFinite(offset) || offset !== have) {
        return json(res, 409, { error: '位置对不上', received: have });
      }
      if (part.busy) return json(res, 429, { error: '上一块还在写，稍等', received: have });

      const room = part.size - have;
      if (room <= 0) return json(res, 200, { received: have });

      part.busy = true;
      try {
        const n = await appendChunk(req, part.disk, Math.min(room, CHUNK_BYTES + 64 * 1024), (got) => {
          part.live = have + got;   // 给接收方看的实时进度，不参与续传计算
        });
        part.received = have + n;
        part.live = part.received;
        part.at = Date.now();
        if (part.received > part.size) {
          // 客户端越界写了，截回去，别污染文件
          try { fs.truncateSync(part.disk, part.size); } catch (_) {}
          part.received = part.size;
        }
        return json(res, 200, { received: part.received });
      } catch (e) {
        // 这一块失败：截回写入前的长度，保证下次 offset 还对得上
        try { fs.truncateSync(part.disk, have); } catch (_) {}
        part.received = have;
        part.live = have;
        return json(res, 400, { error: '这一块没写成功：' + e.message, received: have });
      } finally {
        part.busy = false;
      }
    }

    if (p === '/api/send/done' && req.method === 'POST') {
      const body = JSON.parse((await readBody(req)).toString('utf8') || '{}');
      const part = parts.get(String(body.key || ''));
      if (!part) return json(res, 404, { error: '上传会话不存在，请重新开始' });
      let have = 0;
      try { have = fs.statSync(part.disk).size; } catch (_) { have = 0; }
      if (have !== part.size) {
        return json(res, 400, { error: '还没传完：' + fmtSize(have) + ' / ' + fmtSize(part.size), received: have });
      }
      const token = crypto.randomBytes(12).toString('hex');
      const disk = path.join(UPLOADS, token);
      try { fs.renameSync(part.disk, disk); }
      catch (e) { return json(res, 500, { error: '落盘失败：' + e.message }); }
      parts.delete(part.key);

      const f = {
        token,
        filename: part.name,
        size: part.size,
        from: part.from,
        fromId: part.fromId,
        to: part.to,
        toName: part.toName,
        at: Date.now(),
        room: part.room,
        delivered: false,
        disk,
        sent: 0,
      };
      files.set(token, f);
      if (!inbox.has(part.to)) inbox.set(part.to, []);
      inbox.get(part.to).push(token);
      persist();
      logEvent('发送', { room: part.room, who: part.from, to: part.toName, file: part.name, size: part.size, ip: clientIp(req) });
      return json(res, 200, { ok: true, token, size: part.size });
    }

    if (p === '/api/send/abort' && req.method === 'POST') {
      const body = JSON.parse((await readBody(req)).toString('utf8') || '{}');
      const part = parts.get(String(body.key || ''));
      if (part) {
        try { fs.unlinkSync(part.disk); } catch (_) {}
        parts.delete(part.key);
        persist();
      }
      return json(res, 200, { ok: true });
    }

    /** 撤回：发件人把还没被接收的文件从服务器删掉，别让备份一直占着盘 */
    if (p === '/api/send/revoke' && req.method === 'POST') {
      const body = JSON.parse((await readBody(req)).toString('utf8') || '{}');
      const f = files.get(String(body.token || ''));
      if (!f) return json(res, 404, { error: '文件已经不在了' });
      if (f.fromId !== body.fromId) return json(res, 403, { error: '只能撤回自己发的文件' });
      if (f.delivered) return json(res, 400, { error: '对方已经收好了，撤不回' });
      if (f.sent) return json(res, 400, { error: '对方正在接收，等这一份传完再撤' });
      try { if (f.disk) fs.unlinkSync(f.disk); } catch (_) {}
      files.delete(f.token);
      const arr = inbox.get(f.to);
      if (arr) inbox.set(f.to, arr.filter(x => x !== f.token));
      persist();
      logEvent('撤回', { room: f.room, who: f.from, to: f.toName, file: f.filename, size: f.size, note: '服务器副本已删除' });
      return json(res, 200, { ok: true });
    }

    // ---------- 收件箱 / 发送状态 ----------
    if (p === '/api/inbox' && req.method === 'GET') {
      const id = u.searchParams.get('id') || '';
      const list = (inbox.get(id) || []).map(t => files.get(t)).filter(Boolean).map(metaOut);
      const live = [...parts.values()]
        .filter(x => x.to === id)
        .map(x => ({ key: x.key, name: x.name, size: x.size, from: x.from, received: liveOf(x), pct: Math.round(liveOf(x) / (x.size || 1) * 100) }));
      return json(res, 200, { files: list, live, storage: storageInfo() });
    }

    if (p === '/api/status' && req.method === 'GET') {
      const from = u.searchParams.get('from') || '';
      const toks = String(u.searchParams.get('tokens') || '').split(',').filter(Boolean).slice(0, 100);
      const list = toks.map(t => {
        const f = files.get(t);
        // 发件人查自己发的，收件人也可以查自己收的，别人查不到
        if (!f) {
          const ex = expired.get(t);
          // 过期了要明说，别让发件人以为文件凭空消失
          if (ex && (!from || ex.fromId === from || ex.to === from)) return { token: t, phase: 'expired', pct: 0, expiresAt: 0 };
          return { token: t, phase: 'gone', pct: 0, expiresAt: 0 };
        }
        if (from && f.fromId !== from && f.to !== from) return { token: t, phase: 'gone', pct: 0, expiresAt: 0 };
        syncSent(f);
        return {
          token: t,
          phase: f.delivered ? 'done' : (f.sent ? 'delivering' : 'ready'),
          pct: f.sent ? Math.min(100, Math.round(f.sent / (f.size || 1) * 100)) : 0,
          expiresAt: (f.disk && EXPIRE_MS) ? (f.at || 0) + EXPIRE_MS : 0,
        };
      });
      return json(res, 200, { list });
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

    // ---------- 下载：第一次收好记「交付」，之后还能重复下载，直到文件过期 ----------
    if (p === '/api/download' && req.method === 'GET') {
      const token = u.searchParams.get('token') || '';
      const f = files.get(token);
      const who = devices.get(u.searchParams.get('from') || '');
      if (!f) {
        const ex = expired.get(token);
        logEvent('下载失败', { who: who ? who.name : '', ip: clientIp(req), ok: false, note: ex ? '文件已过期清理' : '文件不存在或已被清理' });
        return json(res, 410, {
          error: ex
            ? '这个文件发出后 ' + EXPIRE_HOURS + ' 小时一直没人接收，服务器已经自动清理了。让同事重新发一次吧。'
            : '这个文件已经过期清理（或已被撤回），服务器上没有副本了。让同事重新发一次吧。',
        });
      }
      if (!f.disk || !fs.existsSync(f.disk)) {
        logEvent('下载失败', { who: who ? who.name : '', file: f.filename, ip: clientIp(req), ok: false, note: '服务器上没有副本' });
        return json(res, 410, { error: '这个文件是旧版接收的，服务器上的副本已经删掉了，没法重新下载' });
      }

      const again = !!f.delivered;                 // 之前已经收好过 → 这次是重新下载
      logEvent('下载', {
        room: f.room, who: who ? who.name : (f.toName || '接收方'), file: f.filename, size: f.size, ip: clientIp(req),
        note: again ? '重新下载' : '',
      });
      if (!f.tried) { f.tried = true; persist(); } // 让收件箱按钮从「接收」变成「重新下载」
      f.sent = 0;
      f.dlAt = Date.now();
      res.writeHead(200, {
        'Content-Type': 'application/octet-stream',
        'Content-Length': f.size,
        'Content-Disposition': "attachment; filename*=UTF-8''" + encodeURIComponent(f.filename),
        'Cache-Control': 'no-store',
      });

      const rs = fs.createReadStream(f.disk);
      let settled = false;
      rs.on('data', (c) => {
        // 已经判定结束（收完了 / 断开了）就别再动状态：
        // 断开后读流还可能吐出已缓冲的几块，会把刚清零的进度又写回去，
        // 界面就会一直卡在「对方正在接收」。
        if (settled) return;
        if (f.sent < f.size) f.sent = Math.min(f.size, f.sent + c.length);
        f.dlAt = Date.now();
      });
      res.on('finish', () => {
        if (settled) return;
        settled = true;
        // v3.2：不再删服务器副本，留到过期，收件方可以重新下载 / 直接打开
        if (!f.delivered) {
          f.delivered = true;
          f.deliveredAt = Date.now();
          f.sent = f.size;
          logEvent('交付', { room: f.room, who: f.toName, file: f.filename, size: f.size, note: '对方已收好，服务器保留到过期，期间可重新下载/打开' });
        } else {
          f.sent = 0;                              // 重新下载完，进度归零
        }
        f.dlAt = 0;
        persist();
      });
      res.on('close', () => {
        if (settled) return;
        settled = true;
        rs.destroy();
        // 没走到 finish 就是没传完（关页面 / 断网 / 连接假死）→ 文件留下，按钮变成「重新下载」
        f.sent = 0;
        f.dlAt = 0;
        logEvent('下载中断', {
          room: f.room, who: f.toName, file: f.filename, size: f.size, ip: clientIp(req), ok: false,
          note: again ? '重新下载没完成，副本还在，可再点一次' : '没传完，文件保留可重试',
        });
      });
      rs.on('error', () => { try { res.destroy(); } catch (_) {} });
      return rs.pipe(res);
    }

    // ---------- 打开预览：在浏览器里直接看（不下载、不算接收；文件仍保留到过期） ----------
    if (p === '/api/open' && req.method === 'GET') {
      const token = u.searchParams.get('token') || '';
      const f = files.get(token);
      const who = devices.get(u.searchParams.get('from') || '');
      if (!f || !f.disk || !fs.existsSync(f.disk)) {
        const ex = expired.get(token);
        logEvent('打开失败', { who: who ? who.name : '', ip: clientIp(req), ok: false, note: ex ? '文件已过期清理' : '服务器上没有副本' });
        return json(res, 410, { error: '这个文件已经过期清理（或服务器上没有副本），没法打开。让同事重新发一次吧。' });
      }
      const mime = openMime(f.filename);
      if (!mime) return json(res, 415, { error: '这种格式浏览器不能直接打开，请重新下载后用本机程序打开' });
      let size;
      try { size = fs.statSync(f.disk).size; } catch (_) { return json(res, 404, { error: '文件已丢失' }); }

      logEvent('打开', { room: f.room, who: who ? who.name : (f.toName || '接收方'), file: f.filename, size, ip: clientIp(req) });

      // 支持 Range：视频拖进度、PDF 翻页、大文本分段读都靠它
      let start = 0, end = size - 1, code = 200;
      const m = /^bytes=(\d*)-(\d*)$/.exec(String(hdr(req, 'range') || '').trim());
      if (m && (m[1] !== '' || m[2] !== '')) {
        if (m[1] === '') start = Math.max(0, size - Number(m[2]));
        else {
          start = Number(m[1]);
          if (m[2] !== '') end = Math.min(size - 1, Number(m[2]));
        }
        if (!(start >= 0) || !(end >= start) || start >= size) {
          res.writeHead(416, { 'Content-Range': 'bytes */' + size });
          return res.end();
        }
        code = 206;
      }
      const head = {
        'Content-Type': mime,
        'Content-Length': end - start + 1,
        'Content-Disposition': "inline; filename*=UTF-8''" + encodeURIComponent(f.filename),
        'Accept-Ranges': 'bytes',
        'Cache-Control': 'no-store',
        'X-Content-Type-Options': 'nosniff',
      };
      if (code === 206) head['Content-Range'] = 'bytes ' + start + '-' + end + '/' + size;
      res.writeHead(code, head);
      const rs = fs.createReadStream(f.disk, { start, end });
      rs.on('error', () => { try { res.destroy(); } catch (_) {} });
      return rs.pipe(res);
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

// 关键：Node 默认 5 分钟收不到完整请求体就掐断连接。10GB 在百兆网上要传十几分钟，
// 不关掉这个超时，大文件永远传不完。
server.requestTimeout = 0;
server.headersTimeout = 60 * 1000;
server.keepAliveTimeout = 65 * 1000;
server.timeout = 0;

server.listen(PORT, '0.0.0.0', () => {
  console.log('');
  console.log('  局域网互传 v3.2 已启动（部门房间 + PIN + 断点续传）');
  console.log('  单文件上限: ' + MAX_GB + 'GB    分片大小: ' + fmtSize(CHUNK_BYTES));
  console.log('  文件保留:   ' + (EXPIRE_MS ? EXPIRE_HOURS + ' 小时（到期自动清理；期间可重新下载/直接打开）' : '不限时（EXPIRE_HOURS=0）'));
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
  const st = storageInfo();
  console.log('  磁盘剩余:   ' + fmtSize(st.free) + '（服务器暂存 ' + fmtSize(st.used) + '，到期自动清理）');
  console.log('');
  console.log('  这个窗口别关，关掉服务就停了。');
  console.log('  操作记录：页面上点「记录」，或看 logs 文件夹里按天分的 .log');
  console.log('');
  logEvent('启动', { note: '端口 ' + PORT + ' · 上限 ' + MAX_GB + 'GB · 文件保留 ' + (EXPIRE_MS ? EXPIRE_HOURS + ' 小时' : '不限时') });
  setInterval(sweep, SWEEP_MS);
  sweep();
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

process.on('uncaughtException', (e) => {
  console.log('  [未捕获异常] ' + (e && e.stack ? e.stack : e));
});
