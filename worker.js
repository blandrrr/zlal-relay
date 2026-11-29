// Zlal Douar room-code relay (Cloudflare Worker + Durable Object).
// GET  /create            -> {"code":"7D3K"}   (makes a new empty room)
// WS   /join?code=7D3K    -> WebSocket into that room (first one in = host)
// Messages are JSON. Add "to": <peerId> to send to one player, otherwise it goes to everyone else.

const ALPHABET = "23456789ABCDEFGHJKMNPQRSTUVWXYZ"; // no 0/O, 1/I/L
const MAX_PLAYERS = 4;
const MAX_MSG = 4096;

function randomCode() {
  const b = new Uint8Array(4);
  crypto.getRandomValues(b);
  return Array.from(b, (x) => ALPHABET[x % ALPHABET.length]).join("");
}

function json(obj, status = 200) {
  return new Response(JSON.stringify(obj), {
    status,
    headers: { "content-type": "application/json", "access-control-allow-origin": "*" },
  });
}

export default {
  async fetch(request, env) {
    const url = new URL(request.url);

    if (url.pathname === "/create") {
      for (let i = 0; i < 8; i++) {
        const code = randomCode();
        const stub = env.ROOMS.get(env.ROOMS.idFromName(code));
        const r = await stub.fetch("https://room/init");
        if (r.status === 200) return json({ code });
      }
      return json({ error: "busy" }, 503);
    }

    if (url.pathname === "/join") {
      const code = (url.searchParams.get("code") || "").toUpperCase();
      if (!/^[A-Z0-9]{4}$/.test(code)) return json({ error: "bad code" }, 400);
      const stub = env.ROOMS.get(env.ROOMS.idFromName(code));
      return stub.fetch(request);
    }

    return json({ ok: true, service: "zlal-relay" });
  },
};

export class Room {
  constructor(ctx, env) {
    this.ctx = ctx;
  }

  async fetch(request) {
    const url = new URL(request.url);

    if (url.pathname === "/init") {
      if (await this.ctx.storage.get("created")) return new Response("taken", { status: 409 });
      await this.ctx.storage.put("created", Date.now());
      return new Response("ok");
    }

    if (url.pathname === "/join") {
      if (!(await this.ctx.storage.get("created"))) return json({ error: "no such room" }, 404);
      if (request.headers.get("Upgrade") !== "websocket") return json({ error: "websocket required" }, 426);
      const sockets = this.ctx.getWebSockets();
      if (sockets.length >= MAX_PLAYERS) return json({ error: "room full" }, 403);

      const taken = new Set(sockets.map((s) => s.deserializeAttachment().id));
      let id = 1;
      while (taken.has(id)) id++;
      const hasHost = sockets.some((s) => s.deserializeAttachment().host);
      const isHost = !hasHost;

      const pair = new WebSocketPair();
      const [client, server] = Object.values(pair);
      this.ctx.acceptWebSocket(server);
      server.serializeAttachment({ id, host: isHost });
      server.send(JSON.stringify({ type: "welcome", id, host: isHost, peers: [...taken] }));
      this.broadcast({ type: "peer_joined", id }, server);
      return new Response(null, { status: 101, webSocket: client });
    }

    return new Response("not found", { status: 404 });
  }

  broadcast(obj, except) {
    const text = JSON.stringify(obj);
    for (const s of this.ctx.getWebSockets()) {
      if (s !== except) {
        try { s.send(text); } catch (e) {}
      }
    }
  }

  webSocketMessage(ws, message) {
    if (typeof message !== "string" || message.length > MAX_MSG) return;
    let msg;
    try { msg = JSON.parse(message); } catch (e) { return; }
    if (typeof msg !== "object" || msg === null) return;
    msg.from = ws.deserializeAttachment().id;
    const text = JSON.stringify(msg);
    if (typeof msg.to === "number") {
      for (const s of this.ctx.getWebSockets()) {
        if (s.deserializeAttachment().id === msg.to) { try { s.send(text); } catch (e) {} }
      }
    } else {
      for (const s of this.ctx.getWebSockets()) {
        if (s !== ws) { try { s.send(text); } catch (e) {} }
      }
    }
  }

  async webSocketClose(ws) {
    await this.leave(ws);
  }

  async webSocketError(ws) {
    await this.leave(ws);
  }

  async leave(ws) {
    const me = ws.deserializeAttachment();
    const rest = this.ctx.getWebSockets().filter((s) => s !== ws);
    if (me) this.broadcast({ type: "peer_left", id: me.id }, ws);
    if (rest.length === 0) {
      await this.ctx.storage.deleteAll();
      return;
    }
    if (me && me.host) {
      rest.sort((a, b) => a.deserializeAttachment().id - b.deserializeAttachment().id);
      const nh = rest[0];
      const att = nh.deserializeAttachment();
      nh.serializeAttachment({ id: att.id, host: true });
      this.broadcast({ type: "host_changed", id: att.id });
    }
  }
}
