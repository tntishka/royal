const http = require("http");
const WebSocket = require("ws");

const PORT = process.env.PORT || 3000;

const server = http.createServer((req, res) => {
  res.writeHead(200, { "Content-Type": "text/plain; charset=utf-8" });
  res.end("Coolesh Royal Relay Server OK");
});

const wss = new WebSocket.Server({ server });
const rooms = new Map();

function safeSend(ws, obj) {
  if (ws && ws.readyState === WebSocket.OPEN) {
    ws.send(JSON.stringify(obj));
  }
}

function cleanupClient(ws) {
  const code = ws.roomCode;
  if (!code || !rooms.has(code)) return;
  const room = rooms.get(code);

  if (room.host === ws) {
    safeSend(room.guest, { type: "PEER_LEFT" });
    if (room.guest) room.guest.roomCode = null;
    rooms.delete(code);
  } else if (room.guest === ws) {
    room.guest = null;
    safeSend(room.host, { type: "PEER_LEFT" });
  }
}

wss.on("connection", (ws) => {
  ws.on("message", (raw) => {
    let msg;
    try { msg = JSON.parse(raw.toString()); } catch { return; }
    if (!msg || typeof msg !== "object") return;

    if (msg.type === "CREATE_ROOM") {
      const code = String(msg.roomCode || "").trim();
      if (!/^\d{4}$/.test(code)) return;
      cleanupClient(ws);
      ws.roomCode = code;
      rooms.set(code, { host: ws, guest: null });
      safeSend(ws, { type: "ROOM_CREATED", roomCode: code });
      return;
    }

    if (msg.type === "JOIN_ROOM") {
      const code = String(msg.roomCode || "").trim();
      const room = rooms.get(code);
      if (!room || !room.host || room.host.readyState !== WebSocket.OPEN) {
        safeSend(ws, { type: "ROOM_NOT_FOUND" });
        return;
      }
      if (room.guest && room.guest.readyState === WebSocket.OPEN) {
        safeSend(ws, { type: "ROOM_FULL" });
        return;
      }
      cleanupClient(ws);
      ws.roomCode = code;
      room.guest = ws;
      safeSend(ws, { type: "JOINED_OK", roomCode: code });
      safeSend(room.host, { type: "PEER_JOINED", roomCode: code });
      return;
    }

    if (msg.type === "ROOM_MSG") {
      const code = ws.roomCode;
      if (!code || !rooms.has(code)) return;
      const room = rooms.get(code);
      const target = room.host === ws ? room.guest : room.host;
      safeSend(target, { type: "ROOM_MSG", payload: msg.payload });
    }
  });

  ws.on("close", () => cleanupClient(ws));
  ws.on("error", () => cleanupClient(ws));
});

server.listen(PORT, () => console.log("Server running on port", PORT));