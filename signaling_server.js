const http = require("http");
const { WebSocketServer } = require("ws");

const PORT = Number(process.env.PORT || 9555);

const server = http.createServer((_req, res) => {
  res.writeHead(200, { "Content-Type": "text/plain" });
  res.end("Rivo Signaling Server OK");
});

const wss = new WebSocketServer({ server });

// deviceId (digits only) -> { ws, deviceId, hostName }
const hosts = new Map();
// sessionId -> { viewerWs, hostWs }
const sessions = new Map();

let nextSessionSeq = 1;

function cleanId(id) {
  return String(id || "").replace(/\s+/g, "");
}

function safeSend(ws, obj, dropIfBusy = false) {
  if (!ws || ws.readyState !== 1) return;
  if (dropIfBusy && ws.bufferedAmount > 65536) return;
  ws.send(JSON.stringify(obj));
}

wss.on("connection", (ws) => {
  let role = null;
  let registeredHostId = null;

  ws.on("message", (raw, isBinary) => {
    if (isBinary && Buffer.isBuffer(raw) && raw.length > 22 && raw[0] === 0x52) {
      const sid = raw.subarray(6, 22).toString("ascii").replace(/\0/g, "");
      const sess = sid ? sessions.get(sid) : null;
      if (sess && sess.viewerWs && sess.viewerWs.readyState === 1 && sess.viewerWs.bufferedAmount < 262144) {
        sess.viewerWs.send(raw, { binary: true });
      }
      return;
    }

    let msg;
    try {
      msg = JSON.parse(raw.toString());
    } catch {
      return;
    }

    if (msg.type === "ping") {
      safeSend(ws, { type: "pong", ts: msg.ts });
      return;
    }

    if (msg.type === "register_host") {
      const id = cleanId(msg.deviceId);
      if (!id) return;
      role = "host";
      registeredHostId = id;
      hosts.set(id, {
        ws,
        deviceId: msg.deviceId,
        hostName: msg.hostName || "Windows Host",
      });
      safeSend(ws, { type: "host_registered", deviceId: msg.deviceId });
      return;
    }

    if (msg.type === "connect_viewer") {
      role = "viewer";
      const targetId = cleanId(msg.deviceId);
      const host = hosts.get(targetId);
      if (!host || host.ws.readyState !== 1) {
        safeSend(ws, {
          type: "auth_result",
          ok: false,
          recoverable: true,
          error: `Device ${msg.deviceId} is offline or reconnecting`,
        });
        return;
      }

      const sessionId = `s_${nextSessionSeq++}`;
      sessions.set(sessionId, { viewerWs: ws, hostWs: host.ws });

      safeSend(host.ws, {
        type: "viewer_auth_request",
        sessionId,
        password: msg.password,
      });
      return;
    }

    const sess = msg.sessionId ? sessions.get(msg.sessionId) : null;
    if (!sess) return;

    if (ws === sess.hostWs) {
      safeSend(sess.viewerWs, msg, msg.type === "frame");
      if (msg.type === "auth_result" && !msg.ok) {
        sessions.delete(msg.sessionId);
      }
      if (msg.type === "session_closed") {
        sessions.delete(msg.sessionId);
      }
    } else if (ws === sess.viewerWs) {
      safeSend(sess.hostWs, msg);
      if (msg.type === "disconnect") {
        sessions.delete(msg.sessionId);
      }
    }
  });

  ws.on("close", () => {
    if (role === "host" && registeredHostId) {
      const entry = hosts.get(registeredHostId);
      if (entry && entry.ws === ws) {
        hosts.delete(registeredHostId);
      }
    }
    for (const [sid, sess] of sessions.entries()) {
      if (sess.hostWs === ws) {
        safeSend(sess.viewerWs, {
          type: "session_closed",
          sessionId: sid,
          recoverable: true,
          reason: "Host network changed (reconnecting...)",
        });
        sessions.delete(sid);
      } else if (sess.viewerWs === ws) {
        safeSend(sess.hostWs, { type: "disconnect", sessionId: sid });
        sessions.delete(sid);
      }
    }
  });
});

server.listen(PORT, "0.0.0.0", () => {
  console.log(`Rivo Signaling Server listening on 0.0.0.0:${PORT}`);
});
