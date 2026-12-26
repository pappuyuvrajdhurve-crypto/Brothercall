const express = require('express');
const http = require('http');
const crypto = require('crypto');
const { Server } = require('socket.io');

// ---- Render ke Environment mein ye values daalni hain ----
// ROOM_PASSWORD  : room ka password (code mein kabhi mat likhna)
// TURN_URLS      : jaise turn:host:3478,turns:host:5349 (comma se alag)
// TURN_USERNAME  : TURN ka username
// TURN_CREDENTIAL: TURN ka password
const ROOM_PASSWORD = process.env.ROOM_PASSWORD || '@05555'; // fallback set by owner request; prefer Render env ROOM_PASSWORD
const TURN_URLS = (process.env.TURN_URLS || '').split(',').map((s) => s.trim()).filter(Boolean);
const TURN_USERNAME = process.env.TURN_USERNAME || '';
const TURN_CREDENTIAL = process.env.TURN_CREDENTIAL || '';
const MAX_PEOPLE = 5;
const RING_TIMEOUT_MS = 30000;
const TOKEN_LIFE_MS = 12 * 60 * 60 * 1000;

if (!process.env.ROOM_PASSWORD) console.log('CHETAVNI: ROOM_PASSWORD env set nahi hai, fallback password chal raha hai. Render env mein strong password set karo.');
if (!TURN_URLS.length) console.log('CHETAVNI: TURN set nahi hai, alag network par call fail ho sakti hai.');

const app = express();
const server = http.createServer(app);
const io = new Server(server);

app.use(express.static(__dirname));
app.get('/health', (req, res) => res.send('ok'));

// Browser ko ICE servers ki list yahin se milti hai, secrets code mein nahi
app.get('/ice', (req, res) => {
  const token = String(req.query.t || '');
  if (!tokens.has(token) || tokens.get(token).exp < Date.now()) {
    res.status(401).json({ error: 'session khatam' });
    return;
  }
  const iceServers = [{ urls: 'stun:stun.l.google.com:19302' }];
  if (TURN_URLS.length) {
    iceServers.push({ urls: TURN_URLS, username: TURN_USERNAME, credential: TURN_CREDENTIAL });
  }
  res.json({ iceServers, turnConfigured: TURN_URLS.length > 0 });
});

// ---- password ka rate limit ----
const attempts = new Map(); // ip -> { count, first, blockedUntil }
function tooMany(ip) {
  const now = Date.now();
  const a = attempts.get(ip);
  return !!(a && a.blockedUntil && a.blockedUntil > now);
}
function noteFail(ip) {
  const now = Date.now();
  let a = attempts.get(ip);
  if (!a || now - a.first > 10 * 60 * 1000) a = { count: 0, first: now, blockedUntil: 0 };
  a.count += 1;
  if (a.count >= 5) a.blockedUntil = now + 10 * 60 * 1000;
  attempts.set(ip, a);
}
function passwordOk(given) {
  if (!ROOM_PASSWORD) return false;
  const a = crypto.createHash('sha256').update(String(given)).digest();
  const b = crypto.createHash('sha256').update(ROOM_PASSWORD).digest();
  return crypto.timingSafeEqual(a, b);
}

// ---- chhote samay ke session token ----
const tokens = new Map(); // token -> { exp, name }
function newToken(name) {
  const t = crypto.randomBytes(24).toString('hex');
  tokens.set(t, { exp: Date.now() + TOKEN_LIFE_MS, name });
  return t;
}
setInterval(() => {
  const now = Date.now();
  for (const [t, v] of tokens) if (v.exp < now) tokens.delete(t);
}, 10 * 60 * 1000);

// ---- logon ki state ----
// people: socketId -> { name, admitted, state, callWith, ringTimer }
// state: online, ringing, busy, in-call (offline = list mein hai hi nahi)
const people = new Map();
const everSeen = new Map(); // naam -> aakhri baar kab dikha

function admittedList() {
  return [...people.entries()]
    .filter(([, p]) => p.admitted)
    .map(([id, p]) => ({ id, name: p.name, state: p.state }));
}

function sendList() {
  const list = admittedList();
  for (const [id, p] of people) {
    if (p.admitted) io.to(id).emit('online-list', list);
  }
}

function clearRing(p) {
  if (p && p.ringTimer) { clearTimeout(p.ringTimer); p.ringTimer = null; }
}

function endCallFor(id, reason) {
  const p = people.get(id);
  if (!p) return;
  clearRing(p);
  const other = p.callWith;
  p.callWith = null;
  if (p.admitted) p.state = 'online';
  if (other) {
    const o = people.get(other);
    if (o && o.callWith === id) {
      clearRing(o);
      o.callWith = null;
      o.state = 'online';
      io.to(other).emit('call-ended', { from: id, reason });
    }
  }
}

io.on('connection', (socket) => {
  const ip = socket.handshake.headers['x-forwarded-for']
    ? String(socket.handshake.headers['x-forwarded-for']).split(',')[0].trim()
    : socket.handshake.address;

  socket.on('join', ({ name, password }) => {
    if (tooMany(ip)) {
      socket.emit('join-error', 'Bahut koshish ho gayi. 10 minute baad dobara try karein.');
      return;
    }
    if (!passwordOk(password)) {
      noteFail(ip);
      socket.emit('join-error', 'Password galat hai');
      return;
    }
    const cleanName = String(name || 'Dost').trim().slice(0, 20) || 'Dost';

    // ek hi naam se do session: purane ko hata do, naye ko alag pehchaan do
    for (const [id, p] of people) {
      if (p.name.toLowerCase() === cleanName.toLowerCase() && id !== socket.id) {
        endCallFor(id, 'duplicate');
        io.to(id).emit('join-error', 'Isi naam se doosre phone par login ho gaya');
        people.delete(id);
        io.emit('peer-left', id);
      }
    }

    const token = newToken(cleanName);
    const admittedCount = admittedList().length;

    if (admittedCount === 0) {
      people.set(socket.id, { name: cleanName, admitted: true, state: 'online', callWith: null, ringTimer: null });
      everSeen.set(cleanName, Date.now());
      socket.emit('admitted', { you: socket.id, peers: [], token });
      sendList();
      return;
    }
    if (admittedCount >= MAX_PEOPLE) {
      socket.emit('join-error', 'Room bhar gaya hai');
      return;
    }
    people.set(socket.id, { name: cleanName, admitted: false, state: 'waiting', callWith: null, ringTimer: null });
    socket.emit('waiting', { token });
    for (const [id, p] of people) {
      if (p.admitted) io.to(id).emit('join-request', { id: socket.id, name: cleanName });
    }
  });

  socket.on('accept', (id) => {
    const me = people.get(socket.id);
    const them = people.get(id);
    if (!me || !me.admitted || !them || them.admitted) return;
    if (admittedList().length >= MAX_PEOPLE) return;
    them.admitted = true;
    them.state = 'online';
    everSeen.set(them.name, Date.now());
    const peers = admittedList().filter((p) => p.id !== id);
    io.to(id).emit('admitted', { you: id, peers });
    sendList();
  });

  socket.on('reject', (id) => {
    const me = people.get(socket.id);
    if (!me || !me.admitted) return;
    io.to(id).emit('join-error', 'Aapki request reject ho gayi');
    people.delete(id);
  });

  // ---- calling: ring, answer, decline, cancel ----
  socket.on('call-user', (payload) => {
    const to = typeof payload === 'string' ? payload : payload && payload.to;
    const callType = payload && payload.callType === 'audio' ? 'audio' : 'video';
    const me = people.get(socket.id);
    const them = people.get(to);
    if (!me || !me.admitted || !them || !them.admitted || to === socket.id) return;

    // dono ek saath ek doosre ko call karein: seedha jod do, duplicate mat banao
    if (me.state === 'ringing' && me.callWith === to && them.state === 'ringing' && them.callWith === socket.id) {
      clearRing(me); clearRing(them);
      me.state = 'in-call'; them.state = 'in-call';
      io.to(socket.id).emit('call-connected', { with: to, name: them.name, initiator: true, callType: me.callType || callType });
      io.to(to).emit('call-connected', { with: socket.id, name: me.name, initiator: false, callType: me.callType || callType });
      sendList();
      return;
    }
    if (me.state !== 'online') {
      socket.emit('call-failed', 'Aap pehle se kisi call mein hain');
      return;
    }
    if (them.state !== 'online') {
      socket.emit('call-failed', them.name + ' abhi busy hain');
      return;
    }
    me.state = 'ringing'; me.callWith = to; me.callType = callType;
    them.state = 'ringing'; them.callWith = socket.id; them.callType = callType;
    io.to(to).emit('incoming-call', { from: socket.id, name: me.name, callType });
    me.ringTimer = setTimeout(() => {
      if (me.state === 'ringing' && me.callWith === to) {
        io.to(socket.id).emit('call-failed', them.name + ' ne jawab nahi diya');
        io.to(to).emit('call-ended', { from: socket.id, reason: 'timeout' });
        endCallFor(socket.id, 'timeout');
        sendList();
      }
    }, RING_TIMEOUT_MS);
    sendList();
  });

  socket.on('answer-call', (from) => {
    const me = people.get(socket.id);
    const caller = people.get(from);
    if (!me || !caller) return;
    if (me.state !== 'ringing' || me.callWith !== from || caller.callWith !== socket.id) return;
    clearRing(me); clearRing(caller);
    me.state = 'in-call'; caller.state = 'in-call';
    io.to(from).emit('call-connected', { with: socket.id, name: me.name, initiator: true, callType: caller.callType || 'video' });
    io.to(socket.id).emit('call-connected', { with: from, name: caller.name, initiator: false, callType: caller.callType || 'video' });
    sendList();
  });

  socket.on('decline-call', (from) => {
    const me = people.get(socket.id);
    if (!me || me.callWith !== from) return;
    io.to(from).emit('call-failed', me.name + ' ne call kaat di');
    endCallFor(socket.id, 'declined');
    sendList();
  });

  socket.on('cancel-call', () => {
    const me = people.get(socket.id);
    if (!me || me.state !== 'ringing') return;
    endCallFor(socket.id, 'cancelled');
    sendList();
  });

  socket.on('hang-up', () => {
    endCallFor(socket.id, 'hangup');
    sendList();
  });

  // WebRTC ka sandesh seedha doosre tak
  socket.on('signal', ({ to, data }) => {
    const me = people.get(socket.id);
    if (!me || !me.admitted) return;
    io.to(to).emit('signal', { from: socket.id, name: me.name, data });
  });

  // location sirf tab jaati hai jab vyakti khud button dabaye
  socket.on('location', ({ lat, lng }) => {
    const me = people.get(socket.id);
    if (!me || !me.admitted) return;
    if (typeof lat !== 'number' || typeof lng !== 'number') return;
    for (const [id, p] of people) {
      if (p.admitted && id !== socket.id) {
        io.to(id).emit('location', { id: socket.id, name: me.name, lat, lng });
      }
    }
  });

  socket.on('disconnect', () => {
    endCallFor(socket.id, 'left');
    people.delete(socket.id);
    io.emit('peer-left', socket.id);
    sendList();
  });
});

const PORT = process.env.PORT || 3000;
server.listen(PORT, () => console.log('Chal raha hai: ' + PORT));
