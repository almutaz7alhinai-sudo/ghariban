const express = require("express");
const http = require("http");
const path = require("path");
const { Server } = require("socket.io");
const geoip = require("fast-geoip");

const app = express();
const server = http.createServer(app);
const io = new Server(server, { maxHttpBufferSize: 64000 });

const send = (f) => (_req, res) => res.sendFile(path.join(__dirname, f));
app.get("/", send("index.html"));
app.get("/video", (_req, res) => res.redirect("/#video")); // old video link opens video mode
// app files (PWA): manifest, service worker and icons
for (const f of ["manifest.json", "sw.js", "icon-192.png", "icon-512.png", "apple-touch-icon.png"]) {
  app.get("/" + f, send(f));
}
// country flags served from our own server (flag-icons package)
const FLAG_DIR = path.join(path.dirname(require.resolve("flag-icons/package.json")), "flags", "4x3");
app.get("/flags/:cc", (req, res) => {
  const m = /^([a-z]{2})\.svg$/.exec(req.params.cc);
  if (!m) return res.sendStatus(404);
  res.set("Cache-Control", "public, max-age=604800");
  res.sendFile(path.join(FLAG_DIR, m[1] + ".svg"), (err) => err && !res.headersSent && res.sendStatus(404));
});
app.get("/health", (_req, res) => res.send("ok"));

const MAX_LEN = 500;
const MODES = ["text", "video"];
const waiting = { text: null, video: null }; // one waiting socket per mode
const partnerOf = new Map(); // socket.id -> partner socket

// Reports: 3 different people reporting the same IP within a day blocks it for an hour
const REPORTS_TO_BLOCK = 3;
const BLOCK_MS = 60 * 60 * 1000;
const reports = new Map(); // ip -> { by: Set<ip>, first: ms, until: ms }

function clientIp(socket) {
  const xf = socket.handshake.headers["x-forwarded-for"];
  const ip = xf ? xf.split(",")[0] : socket.handshake.address || "";
  return ip.trim().replace(/^::ffff:/, "");
}
function isPrivate(ip) {
  return !ip || /^(127\.|10\.|192\.168\.|172\.(1[6-9]|2\d|3[01])\.|::1$|fc|fd|fe80)/i.test(ip);
}
function blockedUntil(ip) {
  const r = reports.get(ip);
  return r && r.until > Date.now() ? r.until : 0;
}
setInterval(() => {
  const now = Date.now();
  for (const [ip, r] of reports) if (r.until < now && now - r.first > 24 * 3600 * 1000) reports.delete(ip);
}, 30 * 60 * 1000).unref();

function broadcastOnline() {
  io.emit("online", io.engine.clientsCount);
}
function dequeue(socket) {
  for (const m of MODES) if (waiting[m] === socket) waiting[m] = null;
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
    // country comes from the server's IP lookup only, so nobody can fake it
    socket.emit("matched", { init: true, country: w.data.country });
    w.emit("matched", { init: false, country: socket.data.country });
  } else {
    waiting[m] = socket;
    socket.emit("waiting");
  }
}

io.on("connection", (socket) => {
  socket.data.ip = clientIp(socket);
  socket.data.mode = "text";
  socket.data.country = null;
  let last = 0;
  let burst = 0;

  socket.on("find", (mode) => {
    const until = blockedUntil(socket.data.ip);
    if (until) return socket.emit("blocked", { minutes: Math.ceil((until - Date.now()) / 60000) });
    socket.data.mode = MODES.includes(mode) ? mode : "text";
    dequeue(socket);
    unpair(socket, "skip");
    findPartner(socket);
  });

  socket.on("stop", () => {
    dequeue(socket);
    unpair(socket, "skip");
  });

  socket.on("msg", (text) => {
    if (typeof text !== "string") return;
    text = text.trim().slice(0, MAX_LEN);
    if (!text) return;
    // flood guard: at most 5 messages per 3 seconds
    const now = Date.now();
    if (now - last > 3000) { burst = 0; last = now; }
    if (++burst > 5) return socket.emit("slow");
    const p = partnerOf.get(socket.id);
    if (p) p.emit("msg", text);
  });

  socket.on("report", () => {
    const p = partnerOf.get(socket.id);
    if (!p) return;
    const ip = p.data.ip;
    const r = reports.get(ip) || { by: new Set(), first: Date.now(), until: 0 };
    r.by.add(socket.data.ip);
    if (r.by.size >= REPORTS_TO_BLOCK) {
      r.until = Date.now() + BLOCK_MS;
      r.by.clear();
    }
    reports.set(ip, r);
    unpair(socket, "skip");
    if (r.until > Date.now()) {
      dequeue(p);
      p.emit("blocked", { minutes: 60 });
    }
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
    dequeue(socket);
    unpair(socket, "left");
    broadcastOnline();
  });

  broadcastOnline();
  // look up the visitor's country from their IP (after handlers are in place)
  if (!isPrivate(socket.data.ip)) {
    geoip.lookup(socket.data.ip).then((g) => {
      if (g && /^[A-Z]{2}$/.test(g.country)) socket.data.country = g.country;
    }).catch(() => {}).finally(() => socket.emit("me", { country: socket.data.country }));
  } else {
    socket.emit("me", { country: null });
  }
});

const PORT = process.env.PORT || 3000;
server.listen(PORT, () => console.log("777chat running on port " + PORT));
