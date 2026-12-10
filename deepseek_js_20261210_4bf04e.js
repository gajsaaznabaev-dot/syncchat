// ================================================================
//  SyncChat v2 — мессенджер + совместная музыка, всё в одном файле
// ================================================================
const express = require('express');
const http = require('http');
const { Server } = require('socket.io');
const multer = require('multer');
const crypto = require('crypto');
const fs = require('fs');
const path = require('path');

// ---------- Persistence ----------
const DB_PATH = path.join(__dirname, 'db.json');
const UPLOAD_DIR = path.join(__dirname, 'uploads');
if (!fs.existsSync(UPLOAD_DIR)) fs.mkdirSync(UPLOAD_DIR, { recursive: true });

let db = {
  users: {},
  sessions: {},
  messages: {},
  music: {},
  tracks: [
    { id: 'seed1', title: 'SoundHelix 1', artist: 'T. Schürger', url: 'https://www.soundhelix.com/examples/mp3/SoundHelix-Song-1.mp3' },
    { id: 'seed2', title: 'SoundHelix 2', artist: 'T. Schürger', url: 'https://www.soundhelix.com/examples/mp3/SoundHelix-Song-2.mp3' },
    { id: 'seed3', title: 'SoundHelix 3', artist: 'T. Schürger', url: 'https://www.soundhelix.com/examples/mp3/SoundHelix-Song-3.mp3' }
  ]
};
if (fs.existsSync(DB_PATH)) {
  try { db = Object.assign(db, JSON.parse(fs.readFileSync(DB_PATH, 'utf8'))); } catch (e) { console.error('db load', e); }
}
let saveTimer = null;
function saveDb() {
  if (saveTimer) return;
  saveTimer = setTimeout(() => {
    saveTimer = null;
    fs.writeFile(DB_PATH, JSON.stringify(db), (e) => e && console.error('db save', e));
  }, 200);
}

// ---------- Auth ----------
function hashPw(pw, salt) { return crypto.scryptSync(pw, Buffer.from(salt, 'hex'), 64).toString('hex'); }
function createSession(name) {
  const t = crypto.randomBytes(32).toString('hex');
  db.sessions[t] = { name, ts: Date.now() };
  saveDb();
  return t;
}
const getSession = (t) => t && db.sessions[t];

// ---------- Express ----------
const app = express();
app.use(express.json());
app.use('/uploads', express.static(UPLOAD_DIR));

const upload = multer({
  storage: multer.diskStorage({
    destination: UPLOAD_DIR,
    filename: (r, f, cb) => {
      const ext = path.extname(f.originalname).toLowerCase() || '.mp3';
      cb(null, crypto.randomBytes(8).toString('hex') + ext);
    }
  }),
  limits: { fileSize: 40 * 1024 * 1024 },
  fileFilter: (r, f, cb) => {
    if (/^audio\//.test(f.mimetype) || /\.(mp3|ogg|wav|m4a|aac|flac)$/i.test(f.originalname)) cb(null, true);
    else cb(new Error('Только аудио-файлы'));
  }
});

app.post('/api/register', (req, res) => {
  const { name, password } = req.body || {};
  if (!name || !password) return res.status(400).json({ error: 'Заполните все поля' });
  if (name.length < 2 || name.length > 20) return res.status(400).json({ error: 'Имя: 2–20 символов' });
  if (password.length < 4) return res.status(400).json({ error: 'Пароль минимум 4 символа' });
  if (db.users[name]) return res.status(400).json({ error: 'Имя уже занято' });
  const salt = crypto.randomBytes(16).toString('hex');
  db.users[name] = { salt, hash: hashPw(password, salt), ts: Date.now() };
  saveDb();
  res.json({ token: createSession(name), name });
});

app.post('/api/login', (req, res) => {
  const { name, password } = req.body || {};
  const u = db.users[name];
  if (!u || hashPw(password || '', u.salt) !== u.hash) return res.status(400).json({ error: 'Неверные имя или пароль' });
  res.json({ token: createSession(name), name });
});

app.post('/api/guest', (req, res) => {
  const base = ((req.body && req.body.name) || 'Guest').trim().slice(0, 20) || 'Guest';
  const name = base + '#' + crypto.randomBytes(2).toString('hex');
  res.json({ token: createSession(name), name, guest: true });
});

app.post('/api/upload', upload.single('file'), (req, res) => {
  if (!req.file) return res.status(400).json({ error: 'Файл не получен' });
  const track = {
    id: 'u' + crypto.randomBytes(6).toString('hex'),
    title: (req.body.title || req.file.originalname).replace(/\.[^.]+$/, '').slice(0, 80),
    artist: (req.body.artist || 'Загружено').slice(0, 60),
    url: '/uploads/' + req.file.filename
  };
  db.tracks.push(track);
  if (db.tracks.length > 200) db.tracks = db.tracks.slice(-200);
  saveDb();
  io.emit('tracks:update', db.tracks);
  res.json(track);
});

// ---------- Socket.IO ----------
const server = http.createServer(app);
const io = new Server(server, { maxHttpBufferSize: 2e7 });

io.use((socket, next) => {
  const sess = getSession(socket.handshake.auth && socket.handshake.auth.token);
  if (!sess) return next(new Error('unauthorized'));
  socket.data.name = sess.name;
  next();
});

const roomUsers = new Map();  // roomId -> Set<socketId>
const voiceUsers = new Map(); // roomId -> Set<socketId>

function roomState(roomId) {
  const m = db.music[roomId];
  if (!m) return null;
  const time = m.isPlaying ? m.baseTime + (Date.now() - m.updatedAt) / 1000 : m.baseTime;
  return { track: m.track, isPlaying: m.isPlaying, time };
}

io.on('connection', (socket) => {
  const name = socket.data.name;
  let roomId = null;

  socket.emit('me', { name });
  socket.emit('tracks:update', db.tracks);

  socket.on('join', ({ room }) => {
    if (!room || typeof room !== 'string') return;
    if (roomId) leaveRoom();

    roomId = room.slice(0, 40);
    if (!roomUsers.has(roomId)) roomUsers.set(roomId, new Set());
    roomUsers.get(roomId).add(socket.id);
    socket.join(roomId);

    socket.emit('room:state', {
      messages: db.messages[roomId] || [],
      music: roomState(roomId),
      users: [...roomUsers.get(roomId)],
      tracks: db.tracks
    });
    io.to(roomId).emit('users', [...roomUsers.get(roomId)]);
  });

  socket.on('message', ({ text }) => {
    if (!roomId || !text || !text.trim()) return;
    const msg = {
      id: crypto.randomBytes(8).toString('hex'),
      user: name,
      text: String(text).slice(0, 4000),
      ts: Date.now(),
      reactions: {}
    };
    (db.messages[roomId] = db.messages[roomId] || []).push(msg);
    if (db.messages[roomId].length > 1000) db.messages[roomId].shift();
    saveDb();
    io.to(roomId).emit('message', msg);
  });

  socket.on('message:edit', ({ id, text }) => {
    if (!roomId || !text || !text.trim()) return;
    const m = (db.messages[roomId] || []).find(x => x.id === id && x.user === name);
    if (!m) return;
    m.text = String(text).slice(0, 4000);
    m.edited = true;
    saveDb();
    io.to(roomId).emit('message:edit', { id, text: m.text, edited: true });
  });

  socket.on('message:delete', ({ id }) => {
    if (!roomId) return;
    const arr = db.messages[roomId] || [];
    const i = arr.findIndex(x => x.id === id && x.user === name);
    if (i === -1) return;
    arr.splice(i, 1);
    saveDb();
    io.to(roomId).emit('message:delete', { id });
  });

  socket.on('message:react', ({ id, emoji }) => {
    if (!roomId || !emoji || typeof emoji !== 'string') return;
    const m = (db.messages[roomId] || []).find(x => x.id === id);
    if (!m) return;
    emoji = emoji.slice(0, 8);
    m.reactions = m.reactions || {};
    if (!m.reactions[emoji]) m.reactions[emoji] = [];
    const i = m.reactions[emoji].indexOf(name);
    if (i === -1) m.reactions[emoji].push(name);
    else m.reactions[emoji].splice(i, 1);
    if (!m.reactions[emoji].length) delete m.reactions[emoji];
    saveDb();
    io.to(roomId).emit('message:react', { id, reactions: m.reactions });
  });

  socket.on('typing', ({ active }) => {
    if (!roomId) return;
    socket.to(roomId).emit('typing', { user: name, active: !!active });
  });

  // ---- Music sync ----
  socket.on('music:play', ({ track, time }) => {
    if (!roomId || !track || !track.url) return;
    db.music[roomId] = { track, isPlaying: true, baseTime: +time || 0, updatedAt: Date.now() };
    saveDb();
    socket.to(roomId).emit('music:play', { track, time: +time || 0 });
  });
  socket.on('music:pause', ({ time }) => {
    if (!roomId) return;
    const cur = db.music[roomId];
    if (!cur) return;
    cur.isPlaying = false;
    cur.baseTime = +time || 0;
    cur.updatedAt = Date.now();
    saveDb();
    socket.to(roomId).emit('music:pause', { time: cur.baseTime });
  });
  socket.on('music:seek', ({ time }) => {
    if (!roomId || !db.music[roomId]) return;
    db.music[roomId].baseTime = +time || 0;
    db.music[roomId].updatedAt = Date.now();
    saveDb();
    socket.to(roomId).emit('music:seek', { time: +time || 0 });
  });
  socket.on('music:track', ({ track }) => {
    if (!roomId || !track || !track.url) return;
    db.music[roomId] = { track, isPlaying: true, baseTime: 0, updatedAt: Date.now() };
    saveDb();
    socket.to(roomId).emit('music:track', { track });
  });
  socket.on('music:syncRequest', () => {
    if (!roomId) return;
    const st = roomState(roomId);
    if (st) socket.emit('music:sync', st);
  });

  // ---- Voice signaling ----
  socket.on('voice:join', () => {
    if (!roomId) return;
    if (!voiceUsers.has(roomId)) voiceUsers.set(roomId, new Set());
    const peers = [...voiceUsers.get(roomId)];
    voiceUsers.get(roomId).add(socket.id);
    socket.emit('voice:peers', { peers });
    socket.to(roomId).emit('voice:peerJoin', { sid: socket.id, name });
  });
  socket.on('voice:leave', () => {
    if (!roomId) return;
    const set = voiceUsers.get(roomId);
    if (set) set.delete(socket.id);
    socket.to(roomId).emit('voice:peerLeave', { sid: socket.id });
  });
  socket.on('voice:offer', ({ to, sdp }) => {
    if (to) io.to(to).emit('voice:offer', { from: socket.id, sdp, name });
  });
  socket.on('voice:answer', ({ to, sdp }) => {
    if (to) io.to(to).emit('voice:answer', { from: socket.id, sdp });
  });
  socket.on('voice:ice', ({ to, candidate }) => {
    if (to) io.to(to).emit('voice:ice', { from: socket.id, candidate });
  });

  function leaveRoom() {
    if (!roomId) return;
    const set = roomUsers.get(roomId);
    if (set) { set.delete(socket.id); if (!set.size) roomUsers.delete(roomId); }
    const vset = voiceUsers.get(roomId);
    if (vset) vset.delete(socket.id);
    socket.to(roomId).emit('voice:peerLeave', { sid: socket.id });
    socket.leave(roomId);
    io.to(roomId).emit('users', [...(roomUsers.get(roomId) || [])]);
    roomId = null;
  }

  socket.on('disconnect', leaveRoom);
});

// ================================================================
//                         FRONTEND
// ================================================================
const HTML = `<!DOCTYPE html>
<html lang="ru">
<head>
<meta charset="UTF-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<title>SyncChat</title>
<style>
*{box-sizing:border-box;margin:0;padding:0}
:root{
  --bg:#17212b;--panel:#0e1621;--accent:#3390ec;--accent-h:#4a9ee8;
  --text:#fff;--muted:#7f91a3;--input:#242f3d;--bubble-in:#182533;
  --bubble-out:#2b5278;--border:#101921;
}
html,body{height:100%;font-family:-apple-system,BlinkMacSystemFont,'Segoe UI',Roboto,sans-serif;
  background:var(--bg);color:var(--text);overflow:hidden}
.hidden{display:none!important}
.screen{height:100vh;display:flex;flex-direction:column}

/* ---- Auth ---- */
#auth{align-items:center;justify-content:center;
  background:radial-gradient(circle at 30% 20%,#1e3a5f,#0a0e14 60%)}
.auth-card{background:var(--panel);padding:36px;border-radius:16px;width:100%;max-width:380px;
  box-shadow:0 20px 60px rgba(0,0,0,.55);display:flex;flex-direction:column;gap:12px}
.auth-card h1{font-size:26px}
.tagline{color:var(--muted);font-size:13px;margin-bottom:6px}
.auth-tabs{display:flex;background:var(--input);border-radius:10px;padding:4px}
.auth-tab{flex:1;padding:8px;border:none;background:transparent;color:var(--muted);
  cursor:pointer;border-radius:8px;font-size:13px;font-weight:600;transition:.15s}
.auth-tab.active{background:var(--panel);color:var(--text)}
.auth-card input{background:var(--input);border:1px solid transparent;color:var(--text);
  padding:12px 14px;border-radius:10px;font-size:14px;outline:none;transition:border .15s}
.auth-card input:focus{border-color:var(--accent)}
.auth-error{color:#f67;font-size:12px;min-height:16px}
button.primary{background:var(--accent);color:#fff;border:none;padding:12px;border-radius:10px;
  font-size:15px;font-weight:600;cursor:pointer;transition:background .15s}
button.primary:hover{background:var(--accent-h)}
button.secondary{background:var(--input);color:var(--text);border:none;padding:10px;
  border-radius:10px;font-size:13px;cursor:pointer;transition:background .15s}
button.secondary:hover{background:#2c3a4a}

/* ---- Chat layout ---- */
#chat{display:grid;grid-template-rows:auto 1fr auto auto auto}
header{display:flex;align-items:center;justify-content:space-between;
  padding:10px 16px;background:var(--panel);border-bottom:1px solid var(--border)}
.room-info{display:flex;gap:10px;align-items:center;min-width:0}
.avatar{width:40px;height:40px;border-radius:50%;
  background:linear-gradient(135deg,#3390ec,#6b9bd8);display:flex;align-items:center;
  justify-content:center;font-weight:600;font-size:16px;flex-shrink:0}
.room-name{font-weight:600;font-size:15px;white-space:nowrap;overflow:hidden;text-overflow:ellipsis}
.room-sub{font-size:12px;color:var(--muted);margin-top:2px}
.header-actions{display:flex;gap:2px}
.icon-btn{background:transparent;border:none;color:var(--muted);font-size:17px;
  cursor:pointer;width:36px;height:36px;border-radius:50%;display:flex;align-items:center;
  justify-content:center;transition:background .15s,color .15s}
.icon-btn:hover{background:var(--input);color:var(--text)}
.icon-btn.active{background:var(--accent);color:#fff}

/* ---- Messages ---- */
#messages{min-height:0;overflow-y:auto;padding:14px 16px;display:flex;flex-direction:column;gap:4px}
#messages::-webkit-scrollbar{width:6px}
#messages::-webkit-scrollbar-thumb{background:#2a3a4d;border-radius:3px}
.msg{max-width:72%;padding:8px 12px;border-radius:14px;background:var(--bubble-in);
  align-self:flex-start;font-size:14px;line-height:1.4;position:relative;
  word-wrap:break-word;animation:msgIn .15s ease-out;transition:box-shadow .15s}
.msg.out{align-self:flex-end;background:var(--bubble-out)}
.msg:hover{box-shadow:0 2px 8px rgba(0,0,0,.25)}
.msg .author{font-size:12px;color:#6ab3f3;font-weight:600;margin-bottom:3px}
.msg .body{white-space:pre-wrap;word-break:break-word}
.msg .meta{display:flex;justify-content:flex-end;margin-top:2px}
.msg .time{font-size:10px;color:var(--muted)}
.msg .actions{display:none;position:absolute;top:-14px;right:6px;background:var(--panel);
  border-radius:18px;padding:2px;box-shadow:0 4px 12px rgba(0,0,0,.5);z-index:5}
.msg:hover .actions{display:flex}
.reaction-btn{background:transparent;border:none;font-size:15px;cursor:pointer;
  width:28px;height:28px;border-radius:50%;display:flex;align-items:center;justify-content:center;
  transition:background .1s}
.reaction-btn:hover{background:var(--input)}
.reactions{display:flex;flex-wrap:wrap;gap:4px;margin-top:6px}
.reaction{background:rgba(255,255,255,.08);border:1px solid transparent;padding:2px 8px;
  border-radius:12px;font-size:12px;cursor:pointer;user-select:none;transition:.15s}
.reaction.mine{background:rgba(51,144,236,.25);border-color:var(--accent)}
.reaction:hover{background:rgba(255,255,255,.15)}
.edit-input{background:var(--input);border:1px solid var(--accent);color:var(--text);
  padding:4px 8px;border-radius:6px;font-size:14px;outline:none;width:100%;min-width:180px}
@keyframes msgIn{from{opacity:0;transform:translateY(4px)}to{opacity:1;transform:none}}

/* ---- Typing ---- */
.typing{height:20px;padding:0 20px;font-size:12px;color:var(--muted);
  font-style:italic;overflow:hidden;white-space:nowrap}

/* ---- Player ---- */
.player{background:var(--panel);border-top:1px solid var(--border);padding:10px 16px;
  display:grid;grid-template-columns:minmax(0,1fr) auto minmax(0,2fr);gap:14px;align-items:center}
.track-info{min-width:0}
.track-title{font-weight:600;font-size:14px;white-space:nowrap;overflow:hidden;text-overflow:ellipsis}
.track-sub{color:var(--muted);font-size:12px;white-space:nowrap;overflow:hidden;
  text-overflow:ellipsis;margin-top:2px}
.play-btn{width:42px;height:42px;border-radius:50%;background:var(--accent);border:none;
  color:#fff;cursor:pointer;display:flex;align-items:center;justify-content:center;
  font-size:16px;transition:background .15s;flex-shrink:0}
.play-btn:hover{background:var(--accent-h)}
.progress-wrap{display:flex;align-items:center;gap:8px;font-size:11px;color:var(--muted);min-width:0}
.progress{flex:1;height:4px;background:#2a3a4d;border-radius:2px;cursor:pointer;position:relative}
.progress:hover{height:6px}
.progress-fill{height:100%;background:var(--accent);border-radius:2px;width:0;pointer-events:none}

/* ---- Composer ---- */
.composer{display:flex;gap:8px;padding:10px 16px 14px;background:var(--bg)}
.composer input{flex:1;background:var(--input);border:none;border-radius:20px;
  padding:11px 16px;color:var(--text);font-size:14px;outline:none}
.composer input::placeholder{color:var(--muted)}
.composer button{background:var(--accent);color:#fff;border:none;border-radius:20px;
  width:42px;font-size:18px;font-weight:600;cursor:pointer;transition:background .15s}
.composer button:hover{background:var(--accent-h)}

/* ---- Panels ---- */
.panel{position:fixed;top:60px;right:14px;width:340px;max-height:calc(100vh - 160px);
  background:var(--panel);border-radius:14px;box-shadow:0 16px 50px rgba(0,0,0,.6);
  display:flex;flex-direction:column;z-index:20;border:1px solid var(--border)}
.panel-header{display:flex;justify-content:space-between;align-items:center;
  padding:12px 16px;border-bottom:1px solid var(--border)}
.panel-header h3{font-size:14px;font-weight:600}
.panel-body{overflow-y:auto;padding:12px 14px;display:flex;flex-direction:column;gap:10px}
.panel-body input{background:var(--input);border:1px solid transparent;color:var(--text);
  padding:9px 12px;border-radius:8px;font-size:13px;outline:none}
.panel-body input:focus{border-color:var(--accent)}
.list{list-style:none;display:flex;flex-direction:column;gap:2px}
.list li{padding:9px 10px;border-radius:8px;cursor:pointer;transition:background .12s}
.list li:hover{background:var(--input)}
.list li.active{background:rgba(51,144,236,.18)}
.track-name{font-size:13px;font-weight:500}
.track-artist{font-size:11px;color:var(--muted);margin-top:1px}
.search-hit{padding:10px;border-radius:8px;background:var(--input);font-size:12px}
.search-hit .hit-user{color:#6ab3f3;font-weight:600}
.search-hit .hit-text{margin-top:3px;word-break:break-word}
.search-hit .hit-time{color:var(--muted);font-size:10px;margin-top:3px}

/* ---- Voice ---- */
#voice-status{font-size:13px;color:var(--muted);text-align:center;padding:10px}
#voice-peers{display:flex;flex-direction:column;gap:6px;margin-top:8px}
.voice-peer{background:var(--input);padding:8px 12px;border-radius:8px;font-size:13px;
  display:flex;align-items:center;gap:8px}
.voice-dot{width:8px;height:8px;border-radius:50%;background:#4caf50;box-shadow:0 0 8px #4caf50}

@media(max-width:640px){
  .player{grid-template-columns:auto 1fr auto;gap:8px}
  .track-info{grid-column:1/-1}
  .msg{max-width:88%}
  .panel{right:8px;left:8px;width:auto}
}
</style>
</head>
<body>

<div id="auth" class="screen">
  <div class="auth-card">
    <h1>SyncChat</h1>
    <p class="tagline">Мессенджер + синхронная музыка</p>
    <div class="auth-tabs">
      <button class="auth-tab active" data-mode="login">Вход</button>
      <button class="auth-tab" data-mode="register">Регистрация</button>
    </div>
    <input id="auth-name" placeholder="Имя" maxlength="20" autocomplete="username">
    <input id="auth-pw" type="password" placeholder="Пароль" autocomplete="current-password">
    <input id="auth-room" placeholder="Комната" maxlength="40" value="general">
    <div id="auth-error" class="auth-error"></div>
    <button id="auth-submit" class="primary">Войти</button>
    <button id="auth-guest" class="secondary">Войти как гость</button>
  </div>
</div>

<div id="chat" class="screen hidden">
  <header>
    <div class="room-info">
      <div class="avatar" id="room-avatar">#</div>
      <div style="min-width:0">
        <div class="room-name" id="room-name">#general</div>
        <div class="room-sub" id="room-sub">0 онлайн</div>
      </div>
    </div>
    <div class="header-actions">
      <button class="icon-btn" id="btn-voice" title="Голосовой чат">🎤</button>
      <button class="icon-btn" id="btn-search" title="Поиск">🔍</button>
      <button class="icon-btn" id="btn-playlist" title="Плейлист">♪</button>
      <button class="icon-btn" id="btn-logout" title="Выйти">⏻</button>
    </div>
  </header>

  <main id="messages"></main>
  <div class="typing" id="typing"></div>

  <div class="player" id="player">
    <div class="track-info">
      <div class="track-title" id="track-title">Выберите трек</div>
      <div class="track-sub" id="track-sub">Откройте плейлист ♪</div>
    </div>
    <button id="play-pause" class="play-btn">▶</button>
    <div class="progress-wrap">
      <span id="time-cur">0:00</span>
      <div class="progress" id="progress"><div class="progress-fill" id="progress-fill"></div></div>
      <span id="time-total">0:00</span>
    </div>
  </div>

  <div class="composer">
    <input id="msg-input" placeholder="Сообщение..." maxlength="4000" autocomplete="off">
    <button id="send-btn">→</button>
  </div>

  <aside class="panel hidden" id="panel-playlist">
    <div class="panel-header">
      <h3>Плейлист</h3>
      <button class="icon-btn" data-close="panel-playlist">✕</button>
    </div>
    <div class="panel-body">
      <input type="file" id="upload-file" accept="audio/*" style="display:none">
      <button class="secondary" id="upload-btn">📁 Загрузить трек</button>
      <ul id="playlist-items" class="list"></ul>
    </div>
  </aside>

  <aside class="panel hidden" id="panel-search">
    <div class="panel-header">
      <h3>Поиск по истории</h3>
      <button class="icon-btn" data-close="panel-search">✕</button>
    </div>
    <div class="panel-body">
      <input id="search-input" placeholder="Введите запрос...">
      <div id="search-results" class="list"></div>
    </div>
  </aside>

  <aside class="panel hidden" id="panel-voice">
    <div class="panel-header">
      <h3>Голосовой чат</h3>
      <button class="icon-btn" data-close="panel-voice">✕</button>
    </div>
    <div class="panel-body">
      <div id="voice-status">Не подключён</div>
      <button id="voice-toggle" class="primary">Подключиться</button>
      <div id="voice-peers"></div>
    </div>
  </aside>
</div>

<audio id="audio"></audio>
<div id="toast"></div>

<script src="/socket.io/socket.io.js"></script>
<script>
(function () {
  'use strict';

  var $ = function (id) { return document.getElementById(id); };

  var S = {
    token: localStorage.getItem('token'),
    name: localStorage.getItem('name'),
    room: localStorage.getItem('room') || 'general',
    authMode: 'login',
    socket: null,
    audio: document.getElementById('audio'),
    currentTrack: null,
    messages: [],
    tracks: [],
    users: [],
    typingMap: {},
    voice: { active: false, peers: {}, localStream: null, selfSid: null }
  };
  S.audio.preload = 'auto';

  // ============================================================
  //  Auth UI
  // ============================================================
  document.querySelectorAll('.auth-tab').forEach(function (tab) {
    tab.addEventListener('click', function () {
      document.querySelectorAll('.auth-tab').forEach(function (t) { t.classList.remove('active'); });
      tab.classList.add('active');
      S.authMode = tab.dataset.mode;
      $('auth-submit').textContent = S.authMode === 'login' ? 'Войти' : 'Зарегистрироваться';
    });
  });

  function authErr(msg) { $('auth-error').textContent = msg || ''; }

  function onLoggedIn(token, name, room) {
    S.token = token;
    S.name = name;
    S.room = room || 'general';
    localStorage.setItem('token', token);
    localStorage.setItem('name', name);
    localStorage.setItem('room', S.room);
    $('auth').classList.add('hidden');
    $('chat').classList.remove('hidden');
    $('room-name').textContent = '#' + S.room;
    $('room-avatar').textContent = S.room.charAt(0).toUpperCase() || '#';
    initApp();
  }

  function logout() {
    localStorage.removeItem('token');
    localStorage.removeItem('name');
    if (S.socket) S.socket.disconnect();
    location.reload();
  }

  $('auth-submit').addEventListener('click', function () {
    var name = $('auth-name').value.trim();
    var pw = $('auth-pw').value;
    var room = $('auth-room').value.trim() || 'general';
    authErr('');
    if (!name || !pw) return authErr('Заполните имя и пароль');
    var url = S.authMode === 'login' ? '/api/login' : '/api/register';
    fetch(url, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ name: name, password: pw })
    }).then(function (r) { return r.json().then(function (d) { return { ok: r.ok, d: d }; }); })
      .then(function (res) {
        if (!res.ok) return authErr(res.d.error || 'Ошибка');
        onLoggedIn(res.d.token, res.d.name, room);
      }).catch(function () { authErr('Сеть недоступна'); });
  });

  $('auth-guest').addEventListener('click', function () {
    var name = $('auth-name').value.trim() || 'Guest';
    var room = $('auth-room').value.trim() || 'general';
    fetch('/api/guest', {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ name: name })
    }).then(function (r) { return r.json(); })
      .then(function (d) { onLoggedIn(d.token, d.name, room); })
      .catch(function () { authErr('Сеть недоступна'); });
  });

  ['auth-name', 'auth-pw', 'auth-room'].forEach(function (id) {
    $(id).addEventListener('keydown', function (e) {
      if (e.key === 'Enter') $('auth-submit').click();
    });
  });

  // ============================================================
  //  Init after login
  // ============================================================
  function initApp() {
    connectSocket();
    setupPlayer();
    setupComposer();
    setupPanels();
    setupVoice();
    $('btn-logout').addEventListener('click', logout);
  }

  // ============================================================
  //  Socket
  // ============================================================
  function connectSocket() {
    S.socket = io({ auth: { token: S.token } });
    S.socket.on('connect_error', function () {
      localStorage.removeItem('token');
      location.reload();
    });
    S.socket.on('connect', function () {
      S.voice.selfSid = S.socket.id;
      S.socket.emit('join', { room: S.room });
    });

    S.socket.on('me', function (d) { S.name = d.name; localStorage.setItem('name', d.name); });

    S.socket.on('room:state', function (st) {
      S.messages = st.messages || [];
      S.tracks = st.tracks || [];
      S.users = st.users || [];
      renderMessages();
      renderPlaylist();
      updateUsers(st.users || []);
      if (st.music && st.music.track) {
        loadTrack(st.music.track, st.music.time, false, st.music.isPlaying);
      }
    });

    S.socket.on('users', updateUsers);

    S.socket.on('message', function (m) {
      S.messages.push(m);
      if (S.messages.length > 1000) S.messages.shift();
      appendMessage(m);
    });

    S.socket.on('message:edit', function (d) {
      var m = S.messages.find(function (x) { return x.id === d.id; });
      if (m) { m.text = d.text; m.edited = true; }
      var el = document.querySelector('.msg[data-id="' + d.id + '"] .body');
      if (el) el.textContent = d.text;
      var time = document.querySelector('.msg[data-id="' + d.id + '"] .time');
      if (time && time.dataset.ts) {
        time.textContent = fmtTime(+time.dataset.ts) + ' · ред.';
      }
    });

    S.socket.on('message:delete', function (d) {
      S.messages = S.messages.filter(function (x) { return x.id !== d.id; });
      var el = document.querySelector('.msg[data-id="' + d.id + '"]');
      if (el) el.remove();
    });

    S.socket.on('message:react', function (d) {
      var m = S.messages.find(function (x) { return x.id === d.id; });
      if (m) m.reactions = d.reactions;
      var msg = S.messages.find(function (x) { return x.id === d.id; });
      if (msg) reRenderMessage(msg);
    });

    S.socket.on('typing', function (d) {
      if (d.active) {
        S.typingMap[d.user] = Date.now();
      } else {
        delete S.typingMap[d.user];
      }
      renderTyping();
    });

    S.socket.on('tracks:update', function (list) {
      S.tracks = list;
      renderPlaylist();
    });

    S.socket.on('music:play', function (d) {
      if (!S.currentTrack || S.currentTrack.id !== d.track.id) loadTrack(d.track, d.time, false, true);
      else { S.audio.currentTime = d.time; S.audio.play().catch(autoplayHint); }
    });
    S.socket.on('music:pause', function (d) {
      S.audio.pause();
      S.audio.currentTime = d.time;
    });
    S.socket.on('music:seek', function (d) { S.audio.currentTime = d.time; });
    S.socket.on('music:track', function (d) { loadTrack(d.track, 0, false, true); });
    S.socket.on('music:sync', function (st) {
      if (!S.currentTrack || !st || !st.track || st.track.id !== S.currentTrack.id) return;
      if (!st.isPlaying || S.audio.paused) return;
      var drift = Math.abs(S.audio.currentTime - st.time);
      if (drift > 0.8) S.audio.currentTime = st.time;
    });

    // ---- Voice ----
    S.socket.on('voice:peers', function (d) {
      (d.peers || []).forEach(function (sid) { startOffer(sid); });
    });
    S.socket.on('voice:peerJoin', function (d) {
      showToast(d.name + ' подключился к голосу');
      renderVoicePeers();
    });
    S.socket.on('voice:peerLeave', function (d) {
      closePeer(d.sid);
      renderVoicePeers();
    });
    S.socket.on('voice:offer', async function (d) {
      await handleOffer(d);
    });
    S.socket.on('voice:answer', async function (d) {
      var p = S.voice.peers[d.from];
      if (p) await p.pc.setRemoteDescription(d.sdp);
    });
    S.socket.on('voice:ice', async function (d) {
      var p = S.voice.peers[d.from];
      if (p) { try { await p.pc.addIceCandidate(d.candidate); } catch (e) {} }
    });

    // Drift sync every 12s
    setInterval(function () {
      if (S.socket && S.currentTrack && !S.audio.paused) {
        S.socket.emit('music:syncRequest');
      }
    }, 12000);
  }

  // ============================================================
  //  Messages
  // ============================================================
  function fmtTime(ts) {
    var d = new Date(ts);
    return (d.getHours() < 10 ? '0' : '') + d.getHours() + ':' + (d.getMinutes() < 10 ? '0' : '') + d.getMinutes();
  }
  function fmtSec(s) {
    if (!isFinite(s) || s < 0) return '0:00';
    var m = Math.floor(s / 60), sec = Math.floor(s % 60);
    return m + ':' + (sec < 10 ? '0' : '') + sec;
  }

  function scrollIfNearBottom() {
    var el = $('messages');
    return el.scrollHeight - el.scrollTop - el.clientHeight < 140;
  }

  function renderMessages() {
    var el = $('messages');
    el.innerHTML = '';
    S.messages.forEach(function (m) { el.appendChild(buildMessage(m)); });
    el.scrollTop = el.scrollHeight;
  }

  function appendMessage(m) {
    var el = $('messages');
    var near = scrollIfNearBottom();
    el.appendChild(buildMessage(m));
    if (near) el.scrollTop = el.scrollHeight;
  }

  function reRenderMessage(m) {
    var old = document.querySelector('.msg[data-id="' + m.id + '"]');
    if (!old) return;
    var fresh = buildMessage(m);
    old.replaceWith(fresh);
  }

  function buildMessage(m) {
    var div = document.createElement('div');
    div.className = 'msg' + (m.user === S.name ? ' out' : '');
    div.dataset.id = m.id;

    if (m.user !== S.name) {
      var author = document.createElement('div');
      author.className = 'author';
      author.textContent = m.user;
      div.appendChild(author);
    }

    var body = document.createElement('div');
    body.className = 'body';
    body.textContent = m.text;
    div.appendChild(body);

    var meta = document.createElement('div');
    meta.className = 'meta';
    var time = document.createElement('span');
    time.className = 'time';
    time.dataset.ts = m.ts;
    time.textContent = fmtTime(m.ts) + (m.edited ? ' · ред.' : '');
    meta.appendChild(time);
    div.appendChild(meta);

    var reactions = m.reactions || {};
    var keys = Object.keys(reactions);
    if (keys.length) {
      var bar = document.createElement('div');
      bar.className = 'reactions';
      keys.forEach(function (emoji) {
        var chip = document.createElement('span');
        var mine = reactions[emoji].indexOf(S.name) !== -1;
        chip.className = 'reaction' + (mine ? ' mine' : '');
        chip.textContent = emoji + ' ' + reactions[emoji].length;
        chip.addEventListener('click', function () {
          S.socket.emit('message:react', { id: m.id, emoji: emoji });
        });
        bar.appendChild(chip);
      });
      div.appendChild(bar);
    }

    var actions = document.createElement('div');
    actions.className = 'actions';
    ['👍', '❤️', '😂', '😮', '🔥'].forEach(function (emoji) {
      var btn = document.createElement('button');
      btn.className = 'reaction-btn';
      btn.textContent = emoji;
      btn.addEventListener('click', function (e) {
        e.stopPropagation();
        S.socket.emit('message:react', { id: m.id, emoji: emoji });
      });
      actions.appendChild(btn);
    });
    if (m.user === S.name) {
      var ed = document.createElement('button');
      ed.className = 'reaction-btn';
      ed.title = 'Редактировать';
      ed.textContent = '✎';
      ed.addEventListener('click', function (e) { e.stopPropagation(); startEdit(m); });
      actions.appendChild(ed);

      var dl = document.createElement('button');
      dl.className = 'reaction-btn';
      dl.title = 'Удалить';
      dl.textContent = '🗑';
      dl.addEventListener('click', function (e) {
        e.stopPropagation();
        if (confirm('Удалить сообщение?')) S.socket.emit('message:delete', { id: m.id });
      });
      actions.appendChild(dl);
    }
    div.appendChild(actions);
    return div;
  }

  function startEdit(m) {
    var body = document.querySelector('.msg[data-id="' + m.id + '"] .body');
    if (!body) return;
    var original = m.text;
    body.textContent = '';
    var input = document.createElement('input');
    input.type = 'text';
    input.value = original;
    input.className = 'edit-input';
    body.appendChild(input);
    input.focus();
    input.select();

    var done = false;
    function finish(save) {
      if (done) return;
      done = true;
      var v = input.value.trim();
      if (save && v && v !== original) {
        S.socket.emit('message:edit', { id: m.id, text: v });
      } else {
        body.textContent = original;
      }
    }
    input.addEventListener('keydown', function (e) {
      if (e.key === 'Enter') { e.preventDefault(); finish(true); }
      else if (e.key === 'Escape') { finish(false); }
    });
    input.addEventListener('blur', function () { finish(true); });
  }

  // ============================================================
  //  Typing
  // ============================================================
  var typingTimer = null;
  function renderTyping() {
    var now = Date.now();
    var names = Object.keys(S.typingMap).filter(function (n) { return now - S.typingMap[n] < 3500; });
    $('typing').textContent = names.length ? names.join(', ') + (names.length > 1 ? ' печатают…' : ' печатает…') : '';
  }
  setInterval(renderTyping, 800);

  // ============================================================
  //  Composer
  // ============================================================
  function setupComposer() {
    var input = $('msg-input');
    var send = function () {
      var text = input.value.trim();
      if (!text) return;
      S.socket.emit('message', { text: text });
      input.value = '';
      S.socket.emit('typing', { active: false });
      if (typingTimer) { clearTimeout(typingTimer); typingTimer = null; }
    };
    $('send-btn').addEventListener('click', send);
    input.addEventListener('keydown', function (e) {
      if (e.key === 'Enter' && !e.shiftKey) { e.preventDefault(); send(); }
    });
    input.addEventListener('input', function () {
      if (!S.socket) return;
      if (!typingTimer) S.socket.emit('typing', { active: true });
      if (typingTimer) clearTimeout(typingTimer);
      typingTimer = setTimeout(function () {
        S.socket.emit('typing', { active: false });
        typingTimer = null;
      }, 2500);
    });
  }

  // ============================================================
  //  Player
  // ============================================================
  function setupPlayer() {
    $('play-pause').addEventListener('click', function () {
      if (!S.currentTrack) { showToast('Выберите трек в плейлисте ♪'); return; }
      if (S.audio.paused) {
        S.audio.play().catch(autoplayHint);
        S.socket.emit('music:play', { track: S.currentTrack, time: S.audio.currentTime });
      } else {
        S.audio.pause();
        S.socket.emit('music:pause', { time: S.audio.currentTime });
      }
    });

    $('progress').addEventListener('click', function (e) {
      if (!S.audio.duration) return;
      var r = e.currentTarget.getBoundingClientRect();
      var frac = Math.max(0, Math.min(1, (e.clientX - r.left) / r.width));
      var t = frac * S.audio.duration;
      S.audio.currentTime = t;
      S.socket.emit('music:seek', { time: t });
    });

    S.audio.addEventListener('play', updatePlayBtn);
    S.audio.addEventListener('pause', updatePlayBtn);
    S.audio.addEventListener('timeupdate', updateProgress);
    S.audio.addEventListener('loadedmetadata', updateProgress);
    S.audio.addEventListener('ended', function () {
      if (S.currentTrack) S.socket.emit('music:pause', { time: S.audio.duration || 0 });
    });
    setInterval(function () { if (!S.audio.paused) updateProgress(); }, 400);
    updatePlayBtn();
    updateProgress();
  }

  function updatePlayBtn() { $('play-pause').textContent = S.audio.paused ? '▶' : '⏸'; }
  function updateProgress() {
    var dur = S.audio.duration || 0, cur = S.audio.currentTime || 0;
    var pct = dur > 0 ? (cur / dur) * 100 : 0;
    $('progress-fill').style.width = pct + '%';
    $('time-cur').textContent = fmtSec(cur);
    $('time-total').textContent = fmtSec(dur);
  }

  function loadTrack(track, time, emit, autoplay) {
    var changed = !S.currentTrack || S.currentTrack.id !== track.id;
    S.currentTrack = track;
    updateTrackUI();
    updatePlaylistActive();
    if (changed) {
      S.audio.src = track.url;
      S.audio.load();
      S.audio.addEventListener('loadedmetadata', function () {
        S.audio.currentTime = time || 0;
        if (autoplay !== false) S.audio.play().catch(autoplayHint);
      }, { once: true });
    } else {
      S.audio.currentTime = time || 0;
      if (autoplay !== false && S.audio.paused) S.audio.play().catch(autoplayHint);
    }
    if (emit) S.socket.emit('music:track', { track: track });
  }

  function updateTrackUI() {
    if (S.currentTrack) {
      $('track-title').textContent = S.currentTrack.title;
      $('track-sub').textContent = S.currentTrack.artist || '';
    } else {
      $('track-title').textContent = 'Выберите трек';
      $('track-sub').textContent = 'Откройте плейлист ♪';
    }
  }

  // ============================================================
  //  Playlist
  // ============================================================
  function setupPanels() {
    $('btn-playlist').addEventListener('click', function () {
      togglePanel('panel-playlist');
    });
    $('btn-search').addEventListener('click', function () {
      togglePanel('panel-search');
    });
    $('btn-voice').addEventListener('click', function () {
      togglePanel('panel-voice');
    });
    document.querySelectorAll('[data-close]').forEach(function (btn) {
      btn.addEventListener('click', function () { $(btn.dataset.close).classList.add('hidden'); });
    });
    document.addEventListener('keydown', function (e) {
      if (e.key === 'Escape') {
        document.querySelectorAll('.panel').forEach(function (p) { p.classList.add('hidden'); });
      }
    });

    $('upload-btn').addEventListener('click', function () { $('upload-file').click(); });
    $('upload-file').addEventListener('change', function () {
      var f = this.files[0];
      if (!f) return;
      var fd = new FormData();
      fd.append('file', f);
      fd.append('title', f.name.replace(/\.[^.]+$/, ''));
      showToast('Загрузка…');
      fetch('/api/upload', { method: 'POST', body: fd })
        .then(function (r) { return r.json(); })
        .then(function (t) {
          if (t.error) return showToast(t.error);
          showToast('Трек загружен: ' + t.title);
          selectTrackForEveryone(t);
        }).catch(function () { showToast('Ошибка загрузки'); });
      this.value = '';
    });

    $('search-input').addEventListener('input', function () {
      var q = this.value.trim().toLowerCase();
      var res = $('search-results');
      res.innerHTML = '';
      if (!q) return;
      S.messages.forEach(function (m) {
        if (m.text.toLowerCase().indexOf(q) === -1) return;
        var hit = document.createElement('div');
        hit.className = 'search-hit';
        var user = document.createElement('div');
        user.className = 'hit-user';
        user.textContent = m.user;
        var text = document.createElement('div');
        text.className = 'hit-text';
        text.textContent = m.text;
        var time = document.createElement('div');
        time.className = 'hit-time';
        time.textContent = fmtTime(m.ts);
        hit.appendChild(user); hit.appendChild(text); hit.appendChild(time);
        hit.addEventListener('click', function () {
          $('panel-search').classList.add('hidden');
          var el = document.querySelector('.msg[data-id="' + m.id + '"]');
          if (el) {
            el.scrollIntoView({ behavior: 'smooth', block: 'center' });
            el.style.transition = 'background .8s';
            var oldBg = el.style.background;
            el.style.background = 'rgba(51,144,236,.35)';
            setTimeout(function () { el.style.background = oldBg; }, 1200);
          }
        });
        res.appendChild(hit);
      });
      if (!res.children.length) res.innerHTML = '<div style="color:#7f91a3;font-size:12px;padding:8px">Ничего не найдено</div>';
    });
  }

  function togglePanel(id) {
    var p = $(id);
    var isOpen = !p.classList.contains('hidden');
    document.querySelectorAll('.panel').forEach(function (x) { x.classList.add('hidden'); });
    if (!isOpen) p.classList.remove('hidden');
  }

  function renderPlaylist() {
    var ul = $('playlist-items');
    ul.innerHTML = '';
    if (!S.tracks.length) {
      ul.innerHTML = '<li style="color:#7f91a3;font-size:12px;cursor:default">Плейлист пуст</li>';
      return;
    }
    S.tracks.forEach(function (t) {
      var li = document.createElement('li');
      li.dataset.id = t.id;
      var nm = document.createElement('div');
      nm.className = 'track-name';
      nm.textContent = t.title;
      var ar = document.createElement('div');
      ar.className = 'track-artist';
      ar.textContent = t.artist || '';
      li.appendChild(nm); li.appendChild(ar);
      li.addEventListener('click', function () { selectTrackForEveryone(t); });
      ul.appendChild(li);
    });
    updatePlaylistActive();
  }

  function updatePlaylistActive() {
    document.querySelectorAll('#playlist-items li').forEach(function (li) {
      li.classList.toggle('active', !!S.currentTrack && li.dataset.id === S.currentTrack.id);
    });
  }

  function selectTrackForEveryone(t) {
    loadTrack(t, 0, true, true);
    $('panel-playlist').classList.add('hidden');
  }

  // ============================================================
  //  Users
  // ============================================================
  function updateUsers(users) {
    S.users = users;
    $('room-sub').textContent = users.length + (users.length === 1 ? ' участник' : ' участников');
  }

  // ============================================================
  //  Voice (WebRTC mesh)
  // ============================================================
  function setupVoice() {
    $('voice-toggle').addEventListener('click', toggleVoice);
    renderVoicePeers();
  }

  async function toggleVoice() {
    if (S.voice.active) { await stopVoice(); return; }
    try {
      var stream = await navigator.mediaDevices.getUserMedia({ audio: true, video: false });
      S.voice.localStream = stream;
      S.voice.active = true;
      S.socket.emit('voice:join');
      $('btn-voice').classList.add('active');
      $('voice-toggle').textContent = 'Отключиться';
      $('voice-status').textContent = 'В голосовом чате';
      renderVoicePeers();
    } catch (e) {
      showToast('Не удалось получить доступ к микрофону');
    }
  }

  async function stopVoice() {
    S.socket.emit('voice:leave');
    Object.keys(S.voice.peers).forEach(function (sid) { closePeer(sid); });
    if (S.voice.localStream) {
      S.voice.localStream.getTracks().forEach(function (t) { t.stop(); });
      S.voice.localStream = null;
    }
    S.voice.active = false;
    $('btn-voice').classList.remove('active');
    $('voice-toggle').textContent = 'Подключиться';
    $('voice-status').textContent = 'Не подключён';
    renderVoicePeers();
  }

  function renderVoicePeers() {
    var box = $('voice-peers');
    box.innerHTML = '';
    Object.keys(S.voice.peers).forEach(function (sid) {
      var p = S.voice.peers[sid];
      var el = document.createElement('div');
      el.className = 'voice-peer';
      var dot = document.createElement('span'); dot.className = 'voice-dot';
      var nm = document.createElement('span'); nm.textContent = p.name || 'Peer';
      el.appendChild(dot); el.appendChild(nm);
      box.appendChild(el);
    });
  }

  function createPeer(sid, name) {
    if (S.voice.peers[sid]) return S.voice.peers[sid];
    var pc = new RTCPeerConnection({ iceServers: [{ urls: 'stun:stun.l.google.com:19302' }] });
    var peer = { pc: pc, name: name, audioEl: null };
    if (S.voice.localStream) {
      S.voice.localStream.getTracks().forEach(function (t) { pc.addTrack(t, S.voice.localStream); });
    }
    pc.onicecandidate = function (e) {
      if (e.candidate) S.socket.emit('voice:ice', { to: sid, candidate: e.candidate });
    };
    pc.ontrack = function (e) {
      if (!peer.audioEl) {
        peer.audioEl = new Audio();
        peer.audioEl.autoplay = true;
        document.body.appendChild(peer.audioEl);
      }
      peer.audioEl.srcObject = e.streams[0];
    };
    pc.onconnectionstatechange = function () {
      if (pc.connectionState === 'failed' || pc.connectionState === 'closed') closePeer(sid);
    };
    S.voice.peers[sid] = peer;
    renderVoicePeers();
    return peer;
  }

  async function startOffer(sid) {
    var peer = createPeer(sid);
    var offer = await peer.pc.createOffer();
    await peer.pc.setLocalDescription(offer);
    S.socket.emit('voice:offer', { to: sid, sdp: offer });
  }

  async function handleOffer(d) {
    var peer = createPeer(d.from, d.name);
    peer.name = d.name;
    await peer.pc.setRemoteDescription(d.sdp);
    var ans = await peer.pc.createAnswer();
    await peer.pc.setLocalDescription(ans);
    S.socket.emit('voice:answer', { to: d.from, sdp: ans });
  }

  function closePeer(sid) {
    var p = S.voice.peers[sid];
    if (!p) return;
    try { p.pc.close(); } catch (e) {}
    if (p.audioEl) p.audioEl.remove();
    delete S.voice.peers[sid];
    renderVoicePeers();
  }

  // ============================================================
  //  Helpers
  // ============================================================
  var toastTimer = null;
  function showToast(text) {
    var t = $('toast');
    t.textContent = text;
    t.classList.add('show');
    clearTimeout(toastTimer);
    toastTimer = setTimeout(function () { t.classList.remove('show'); }, 3500);
  }
  function autoplayHint() {
    showToast('Браузер блокирует автозапуск — нажмите ▶');
  }

  // CSS for toast
  var toastStyle = document.createElement('style');
  toastStyle.textContent = '#toast{position:fixed;bottom:180px;left:50%;transform:translateX(-50%) translateY(20px);background:rgba(0,0,0,.9);color:#fff;padding:10px 18px;border-radius:10px;font-size:13px;opacity:0;pointer-events:none;transition:all .25s;z-index:100;max-width:80%;text-align:center}' +
    '#toast.show{opacity:1;transform:translateX(-50%) translateY(0)}';
  document.head.appendChild(toastStyle);

  // ============================================================
  //  Boot
  // ============================================================
  if (S.token && S.name) {
    $('auth').classList.add('hidden');
    $('chat').classList.remove('hidden');
    $('room-name').textContent = '#' + S.room;
    $('room-avatar').textContent = S.room.charAt(0).toUpperCase() || '#';
    initApp();
  }
})();
</script>
</body>
</html>`;

app.get('/', (req, res) => res.type('html').send(HTML));

const PORT = process.env.PORT || 3000;
server.listen(PORT, () => console.log('SyncChat v2: http://localhost:' + PORT));