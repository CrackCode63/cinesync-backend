import Fastify from "fastify";
import { Server } from "socket.io";
import { randomBytes, randomInt, randomUUID } from "node:crypto";
import { position } from "./timeline.js";
import { AccessToken } from "livekit-server-sdk";
import { readFile } from "node:fs/promises";
import { pathToFileURL } from "node:url";
const alphabet = "ABCDEFGHJKLMNPQRSTUVWXYZ23456789";
const now = () => Math.round(performance.now());
const clean = (x, n) => (typeof x === "string" ? x.trim().slice(0, n) : "");
export async function serve(
  port = 4173,
  host = "127.0.0.1",
  grace = 60000,
  infra = null,
) {
  const tls = process.env.CINESYNC_TLS_KEY
    ? {
        https: {
          key: await readFile(process.env.CINESYNC_TLS_KEY),
          cert: await readFile(process.env.CINESYNC_TLS_CERT),
        },
      }
    : {};
  const cloud = process.env.CINESYNC_CLOUD === "1";
  const app = Fastify(tls),
    rooms = new Map();
  const io = new Server(app.server, {
    maxHttpBufferSize: 48000,
    serveClient: false,
    allowRequest: (req, cb) => {
      try {
        cb(
          null,
          !req.headers.origin ||
            new URL(req.headers.origin).host === req.headers.host ||
            /^http:\/\/127\.0\.0\.1:\d+$/.test(req.headers.origin),
        );
      } catch {
        cb(null, false);
      }
    },
  });
  app.get("/cloud-config.js", async (req, res) => {
    let origin = "";
    if (!cloud) try { const config = JSON.parse(await readFile(new URL("./cloud-config.json", import.meta.url), "utf8")); const u = new URL(config.origin); if (u.protocol === "https:" && !u.username && !u.password && u.pathname === "/" && !u.search && !u.hash) origin = u.origin; } catch {}
    return res.type("text/javascript").header("Cache-Control", "no-store").send("window.CINESYNC_CLOUD_URL=" + JSON.stringify(origin) + ";");
  });
  app.get("/healthz", async () => ({ ok: true, cloud, callingConfigured: Boolean(process.env.LIVEKIT_URL && process.env.LIVEKIT_API_KEY && process.env.LIVEKIT_API_SECRET) }));
  app.get("/*", async (req, res) => {
    const p = req.params["*"] || "index.html";
    if (!/^(index\.html|assets\/[\w.-]+\.(js|css))$/.test(p))
      return res.code(404).send();
    res.header(
      "Content-Security-Policy",
      "default-src 'self'; script-src 'self'; style-src 'self' 'unsafe-inline'; connect-src 'self' https: http://127.0.0.1:* wss: ws://127.0.0.1:* ws://localhost:*; img-src 'self' data: blob:; media-src 'self' blob:;; worker-src 'self' blob:; object-src 'none'; frame-ancestors 'none'",
    );
    return res
      .type(
        p.endsWith("js")
          ? "text/javascript"
          : p.endsWith("css")
            ? "text/css"
            : "text/html",
      )
      .send(await readFile(new URL("./dist/" + p, import.meta.url)));
  });
  function publish(r) {
    const { roomKey, ...publicRoom } = r;
    io.to(r.code).emit("state", {
      ...publicRoom,
      people: [...r.people.values()].map(
        ({ token, timer, socket, owned, ...publicPart }) => publicPart,
      ),
      time: now(),
    });
  }
  function depart(r, p, reserve) {
    p.socket = null;
    p.direct = false;
    p.ready = false;
    for (const u of r.people.values())
      if (u.socket) u.socket.emit("peerLeft", p.id);
    const drop = () => {
      r.people.delete(p.id);
      if (!r.people.size) rooms.delete(r.code);
      else publish(r);
    };
    clearTimeout(p.timer);
    if (r.host === p.id)
      r.host = [...r.people.values()].find((x) => x.socket)?.id || null;
    p.online = false;
    if (reserve) {
      p.timer = setTimeout(drop, grace);
      p.timer.unref();
      publish(r);
    } else drop();
  }
  io.on("connection", (s) => {
    let r,
      p,
      limit = 0,
      reset = 0;
    const active = () => p?.socket === s;
    s.on("disconnect", () => {
      if (active()) depart(r, p, true);
    });
    s.on("cmd", async (m, cb) => {
      if (typeof cb !== "function" || !m) return;
      const fail = (error) => cb({ error });
      const t = now();
      if (t >= reset) {
        limit = 0;
        reset = t + 1000;
      }
      if (++limit > 30) return fail("Slow down");
      if (m.op === "clock") return cb({ time: t });
      if (["create", "join", "resume"].includes(m.op)) {
        if (active()) return fail("Already joined");
        let code = clean(m.code, 6).toUpperCase();
        if (m.op === "create") {
          if (rooms.size >= 100) return fail("Server capacity reached");
          do {
            code = Array.from(
              { length: 6 },
              () => alphabet[randomInt(alphabet.length)],
            ).join("");
          } while (rooms.has(code));
          rooms.set(code, {
            code,
            roomKey: cloud ? randomBytes(32).toString("hex") : undefined,
            people: new Map(),
            locked: false,
            epoch: randomUUID(),
            seq: 0,
            play: false,
            speed: 1,
            pos: 0,
            at: t,
            started: false,
            queue: [],
            marks: [],
            ratings: {},
            media: null,
          });
        }
        r = rooms.get(code);
        if (!r) return fail("Room unavailable");
        if (m.op === "resume") {
          p = [...r.people.values()].find(
            (x) => x.token === m.token && !x.online,
          );
          if (!p) return fail("Session expired");
          clearTimeout(p.timer);
        } else {
          if (r.locked || r.people.size >= 5)
            return fail("Room locked or full");
          p = {
            id: randomUUID(),
            name: clean(m.name, 28) || "Guest",
            ready: false,
            duration: 0,
            avatar: /^data:image\/jpeg;base64,[a-zA-Z0-9+/=]{1,16000}$/.test(
              m.avatar,
            )
              ? m.avatar
              : "",
            token: randomBytes(32).toString("hex"),
          };
          r.people.set(p.id, p);
        }
        p.socket = s;
        p.online = true;
        r.host ??= p.id;
        s.join(code);
        cb({ id: p.id, token: p.token, code, ...(cloud ? { roomKey: r.roomKey } : {}) });
        publish(r);
        return;
      }
      if (!active()) return fail("Join a room first");
      const host = p.id === r.host;
      if (m.op === "leave") {
        s.leave(r.code);
        depart(r, p, false);
        return cb({});
      }
      if (m.op === "direct") {
        p.direct = !!m.enabled;
        const peers = [...r.people.values()].filter(
          (x) => x.direct && x.online && x !== p,
        );
        if (!p.direct) for (const x of peers) x.socket.emit("peerLeft", p.id);
        publish(r);
        return cb({
          peers: peers.map((x) => x.id),
          iceServers: process.env.CINESYNC_TURN_URL
            ? [
                {
                  urls: process.env.CINESYNC_TURN_URL,
                  username: process.env.CINESYNC_TURN_USER,
                  credential: process.env.CINESYNC_TURN_PASS,
                },
              ]
            : [],
        });
      }
      if (m.op === "signal") {
        const target = r.people.get(m.to);
        if (!p.direct || !target?.direct || !target.socket || target === p)
          return fail("Peer unavailable");
        target.socket.emit("signal", { from: p.id, data: m.data });
        return cb({});
      }
      if (m.op === "moderate") {
        const target = r.people.get(m.id);
        if (!host || !target || target === p) return fail("Host only");
        if (m.action === "mute") target.socket?.emit("mutedByHost");
        else if (m.action === "remove") {
          const conn = target.socket;
          conn?.leave(r.code);
          conn?.emit("removed");
          depart(r, target, false);
        }
        return cb({});
      }
      if (m.op === "away") {
        p.away = !!m.value;
        publish(r);
        return cb({});
      }
      if (m.op === "mark") {
        if (r.marks.length >= 100) return fail("Bookmark limit reached");
        r.marks.push({
          id: randomUUID(),
          media: r.media,
          at: position(r, t),
          name: p.name,
        });
        publish(r);
        return cb({});
      }
      if (
        m.op === "rate" &&
        Number.isInteger(m.value) &&
        m.value >= 1 &&
        m.value <= 5
      ) {
        const group = (r.ratings[r.media ?? "lobby"] ??= {});
        group[p.id] = m.value;
        publish(r);
        return cb({});
      }
      if (m.op === "edit") {
        const saved = p.owned?.get(m.id);
        if (!saved) return fail("Message unavailable");
        const edit = { id: m.id, text: clean(m.text, 500) };
        if (saved.to) {
          s.emit("edit", edit);
          r.people.get(saved.to)?.socket?.emit("edit", edit);
        } else io.to(r.code).emit("edit", edit);
        if (!edit.text) p.owned.delete(m.id);
        return cb({});
      }
      if (m.op === "call") {
        let {
          LIVEKIT_URL: url,
          LIVEKIT_API_KEY: key,
          LIVEKIT_API_SECRET: secret,
        } = process.env;
        if (!url && !key && !secret && infra) {
          try {
            const local = await infra.credentials();
            url = s.request.headers.host.startsWith("127.0.0.1:")
              ? local.url
              : local.publicUrl;
            key = local.key;
            secret = local.secret;
          } catch (e) {
            return fail(e.message);
          }
        }
        if (!url || !key || !secret)
          return fail("No SFU on this server. Select Direct on all devices.");
        try {
          const a = new AccessToken(key, secret, {
            identity: p.id,
            name: p.name,
            ttl: "2m",
          });
          a.addGrant({
            roomJoin: true,
            room: r.epoch,
            canPublish: true,
            canSubscribe: true,
          });
          return cb({ url, token: await a.toJwt() });
        } catch {
          return fail("Cannot issue call token");
        }
      }
      if (["chat", "reaction"].includes(m.op)) {
        const text = clean(m.text, m.op === "chat" ? 500 : 8);
        if (!text) return fail("Empty message");
        const target = m.to ? r.people.get(m.to)?.socket : null;
        if (m.to && !target) return fail("Recipient unavailable");
        const msg = {
          sender: p.id,
          id: randomUUID(),
          name: p.name,
          text,
          private: !!target,
          at: Date.now(),
          pos: position(r, t),
          reaction: m.op === "reaction",
        };
        if (!msg.reaction) {
          p.owned ??= new Map();
          p.owned.set(msg.id, { to: m.to });
          if (p.owned.size > 100) p.owned.delete(p.owned.keys().next().value);
        }
        if (target) {
          s.emit("message", msg);
          if (target !== s) target.emit("message", msg);
        } else io.to(r.code).emit("message", msg);
        return cb({});
      }
      function select(id) {
        Object.assign(r, {
          media: id,
          started: false,
          play: false,
          pos: 0,
          at: t,
          seq: r.seq + 1,
        });
        for (const u of r.people.values()) {
          u.duration = 0;
          u.ready = false;
        }
      }
      switch (m.op) {
        case "lock":
          if (!host) return fail("Host only");
          r.locked = !r.locked;
          break;
        case "add":
          if (r.queue.length >= 50) return fail("Queue full");
          r.queue.push({
            id: randomUUID(),
            label: clean(m.label, 40) || "Movie " + (r.queue.length + 1),
          });
          if (!r.media) select(r.queue[0].id);
          break;
        case "select":
        case "remove":
        case "up": {
          const i = r.queue.findIndex((x) => x.id === m.id);
          if (i < 0) return fail("Missing entry");
          if (m.op === "select") select(m.id);
          if (m.op === "remove") {
            r.queue.splice(i, 1);
            if (r.media === m.id) select(null);
          }
          if (m.op === "up" && i)
            r.queue.splice(i - 1, 0, r.queue.splice(i, 1)[0]);
          break;
        }
        case "file":
          if (
            !Number.isFinite(m.duration) ||
            m.duration < 0 ||
            m.media !== r.media
          )
            return fail("Invalid file");
          p.duration = m.duration;
          p.ready = false;
          break;
        case "ready":
          p.ready = !p.ready;
          break;
        case "play":
        case "pause":
        case "seek":
        case "speed":
        case "end": {
          if (
            !r.media ||
            m.epoch !== r.epoch ||
            m.media !== r.media ||
            m.seq !== r.seq
          )
            return fail("Timeline changed. Retry.");
          if (
            m.op === "play" &&
            !r.started &&
            (![...r.people.values()].some((x) => x.duration && x.online) ||
              [...r.people.values()].some((x) => !x.ready || !x.online))
          )
            return fail("Load a movie and wait for everyone to be ready");
          if (
            m.op === "speed" &&
            ![0.5, 0.75, 1, 1.25, 1.5, 2].includes(m.value)
          )
            return fail("Invalid speed");
          if (
            m.op === "seek" &&
            (!Number.isFinite(m.value) || m.value < 0 || m.value > 86400)
          )
            return fail("Invalid position");
          const seq = r.seq;
          const before = r,
            actor = p;
          if (!host) await new Promise((resolve) => setTimeout(resolve, 100));
          if (!active() || before !== r || actor !== p || seq !== r.seq)
            return fail("Another command took priority");
          const at = now();
          r.pos = position(r, at);
          r.at = Math.max(at, r.at);
          r.seq++;
          if (m.op === "play") {
            if (!r.started) r.at = at + 3000;
            r.started = r.play = true;
          }
          if (m.op === "pause") {
            r.play = false;
            r.at = at;
          }
          if (m.op === "speed") r.speed = m.value;
          if (m.op === "seek") r.pos = m.value;
          if (m.op === "end") select(null);
          r.by = p.name;
          r.action = m.op;
          break;
        }
        default:
          return fail("Unknown command");
      }
      publish(r);
      cb({});
    });
  });
  const address = await app.listen({ port, host });
  return { address, close: () => new Promise((resolve) => io.close(resolve)) };
}
if (process.argv[1] && import.meta.url === pathToFileURL(process.argv[1]).href)
  console.log(
    (
      await serve(
        Number(process.env.PORT || 4173),
        process.env.HOST || "127.0.0.1",
      )
    ).address,
  );
