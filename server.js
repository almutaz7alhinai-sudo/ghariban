const express = require("express");
const http = require("http");
const path = require("path");
const { Server } = require("socket.io");

const app = express();
const server = http.createServer(app);
const io = new Server(server, { maxHttpBufferSize: 64000 });

app.get("/", (_req, res) => res.sendFile(path.join(__dirname, "index.html")));
app.get("/video", (_req, res) => res.sendFile(path.join(__dirname, "video.html")));
// app files (PWA): manifest, service worker and icons
for (const f of ["manifest.json", "sw.js", "icon-192.png", "icon-512.png", "apple-touch-icon.png"]) {
  app.get("/" + f, (_req, res) => res.sendFile(path.join(__dirname, f)));
}
app.get("/health", (_req, res) => res.send("ok"));

const MAX_LEN = 500;
const waiting = { text: null, video: null }; // one waiting socket per mode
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
  const m = socket.data.mode;
  const w = waiting[m];
  if (w && w.id !== socket.id && w.connected) {
    waiting[m] = null;
    partnerOf.set(socket.id, w);
    partnerOf.set(w.id, socket);
    socket.emit("matched", { init: true });
    w.emit("matched", { init: false });
  } else {
    waiting[m] = socket;
    socket.emit("waiting");
  }
}

io.on("connection", (socket) => {
  socket.data.mode = socket.handshake.query.mode === "video" ? "video" : "text";
  broadcastOnline();
  let last = 0;
  let burst = 0;

  socket.on("find", () => {
    unpair(socket, "skip");
    findPartner(socket);
  });

  socket.on("stop", () => {
    if (waiting[socket.data.mode] === socket) waiting[socket.data.mode] = null;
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

  // WebRTC signalling for video mode: relay offer/answer/ICE to the partner only
  socket.on("signal", (d) => {
    if (!d || typeof d !== "object") return;
    if (JSON.stringify(d).length > 60000) return;
    const p = partnerOf.get(socket.id);
    if (p) p.emit("signal", d);
  });

  socket.on("typing", (on) => {
    const p = partnerOf.get(socket.id);
    if (p) p.emit("typing", !!on);
  });

  socket.on("disconnect", () => {
    if (waiting[socket.data.mode] === socket) waiting[socket.data.mode] = null;
    unpair(socket, "left");
    broadcastOnline();
  });
});

const PORT = process.env.PORT || 3000;
server.listen(PORT, () => console.log("Ghariban running on port " + PORT));
