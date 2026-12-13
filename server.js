const express = require("express");
const http = require("http");
const path = require("path");
const { Server } = require("socket.io");

const app = express();
const server = http.createServer(app);
const io = new Server(server, { maxHttpBufferSize: 4096 });

app.get("/", (_req, res) => res.sendFile(path.join(__dirname, "index.html")));
app.get("/health", (_req, res) => res.send("ok"));

const MAX_LEN = 500;
let waiting = null; // socket waiting for a partner
const partnerOf = new Map(); // socket.id -> partner socket

function broadcastOnline() {
  io.emit("online", io.engine.clientsCount);
}

function unpair(socket, reason) {
  const p = partnerOf.get(socket.id);
  partnerOf.delete(socket.id);
  if (p) {
    partnerOf.delete(p.id);
    p.emit("ended", reason);
  }
}

function findPartner(socket) {
  if (partnerOf.has(socket.id)) return;
  if (waiting && waiting.id !== socket.id && waiting.connected) {
    const other = waiting;
    waiting = null;
    partnerOf.set(socket.id, other);
    partnerOf.set(other.id, socket);
    socket.emit("matched");
    other.emit("matched");
  } else {
    waiting = socket;
    socket.emit("waiting");
  }
}

io.on("connection", (socket) => {
  broadcastOnline();
  let last = 0;
  let burst = 0;

  socket.on("find", () => {
    unpair(socket, "skip");
    findPartner(socket);
  });

  socket.on("stop", () => {
    if (waiting === socket) waiting = null;
    unpair(socket, "skip");
  });

  socket.on("msg", (text) => {
    if (typeof text !== "string") return;
    text = text.trim().slice(0, MAX_LEN);
    if (!text) return;
    // simple flood guard: at most 5 messages per 3 seconds
    const now = Date.now();
    if (now - last > 3000) { burst = 0; last = now; }
    if (++burst > 5) return socket.emit("slow");
    const p = partnerOf.get(socket.id);
    if (p) p.emit("msg", text);
  });

  socket.on("typing", (on) => {
    const p = partnerOf.get(socket.id);
    if (p) p.emit("typing", !!on);
  });

  socket.on("disconnect", () => {
    if (waiting === socket) waiting = null;
    unpair(socket, "left");
    broadcastOnline();
  });
});

const PORT = process.env.PORT || 3000;
server.listen(PORT, () => console.log("Ghariban running on port " + PORT));
