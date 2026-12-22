const express = require('express');
const http = require('http');
const { Server } = require('socket.io');

const ROOM_PASSWORD = '805555';
const MAX_PEOPLE = 5;

const app = express();
const server = http.createServer(app);
const io = new Server(server);

app.use(express.static(__dirname));

// id -> { name, admitted }
const people = new Map();

function admittedList() {
  return [...people.entries()]
    .filter(([, p]) => p.admitted)
    .map(([id, p]) => ({ id, name: p.name }));
}

function sendList() {
  const list = admittedList();
  for (const [id, p] of people) {
    if (p.admitted) io.to(id).emit('online-list', list);
  }
}

io.on('connection', (socket) => {
  socket.on('join', ({ name, password }) => {
    if (password !== ROOM_PASSWORD) {
      socket.emit('join-error', 'Password galat hai');
      return;
    }
    const cleanName = String(name || 'Dost').slice(0, 20);
    const admittedCount = admittedList().length;

    if (admittedCount === 0) {
      // pehla vyakti seedha andar
      people.set(socket.id, { name: cleanName, admitted: true });
      socket.emit('admitted', { you: socket.id, peers: [] });
      sendList();
      return;
    }
    if (admittedCount >= MAX_PEOPLE) {
      socket.emit('join-error', 'Room bhar gaya hai');
      return;
    }
    // baaki logon ko andar wale accept karte hain
    people.set(socket.id, { name: cleanName, admitted: false });
    socket.emit('waiting');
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
    people.delete(socket.id);
    io.emit('peer-left', socket.id);
    sendList();
  });
});

const PORT = process.env.PORT || 3000;
server.listen(PORT, () => console.log('Chal raha hai: ' + PORT));
