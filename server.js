"use strict";
const http = require("node:http");
const fs = require("node:fs");
const path = require("node:path");
const crypto = require("node:crypto");
const { Server } = require("socket.io");

const PORT = Number(process.env.PORT || 3000);
const HOST = "0.0.0.0";
const PUBLIC_DIR = path.join(__dirname, "public");
const MAX_PLAYERS = 4;
const UPDATE_MIN_INTERVAL_MS = 45;
const CHAT_MIN_INTERVAL_MS = 450;
const ROOM_CODE_RE = /^[A-Z0-9]{6}$/;
const AREAS = new Set(["forest", "house", "cave", "isolated", "village", "mountain", "summit", "bamboo", "snow", "ravine"]);
const SWORD_MOTIONS = new Set(["horizontal", "vertical", "rising", "falling", "overhead", "thrust", "reverse", "double", "hook", "crescent", "spin", "wave", "figure8"]);
const rooms = new Map();
const sockets = new Map();
let globalCooldownBypass = false;
let globalCooldownTimer = null;
const GLOBAL_COOLDOWN_DURATION_MS = 2 * 60 * 1000;
function disableGlobalCooldownBypass() {
  if (!globalCooldownBypass) return;
  globalCooldownBypass = false;
  if (globalCooldownTimer) clearTimeout(globalCooldownTimer);
  globalCooldownTimer = null;
  io.emit("cooldown:global-unlock", { enabled: false, expired: true });
  console.log("Cooldown global reativado automaticamente após 2 minutos.");
}

// A versão global de reset precisa ficar em um Railway Volume montado em /data.
const SAVE_RESET_FILE = process.env.SAVE_RESET_FILE || "/data/save-reset.json";
let saveResetEpoch = 1;
function persistSaveResetEpoch() {
  const dir = path.dirname(SAVE_RESET_FILE);
  fs.mkdirSync(dir, { recursive: true });
  const temp = SAVE_RESET_FILE + ".tmp-" + process.pid;
  fs.writeFileSync(temp, JSON.stringify({ epoch: saveResetEpoch, updatedAt: new Date().toISOString() }), "utf8");
  fs.renameSync(temp, SAVE_RESET_FILE);
}
try {
  const stored = JSON.parse(fs.readFileSync(SAVE_RESET_FILE, "utf8"));
  if (Number.isSafeInteger(stored.epoch) && stored.epoch >= 1) saveResetEpoch = stored.epoch;
} catch (err) {
  if (err.code !== "ENOENT") throw err;
  persistSaveResetEpoch();
}


// Contas Google e saves persistentes dos jogadores (Railway Volume em /data).
const GOOGLE_CLIENT_ID = process.env.GOOGLE_CLIENT_ID || "";
const PLAYER_SAVE_FILE = process.env.PLAYER_SAVE_FILE || "/data/player-saves.json";
const SESSION_SECRET_FILE = process.env.SESSION_SECRET_FILE || "/data/session-secret.key";
let sessionSecret = process.env.SESSION_SECRET || "";
if (!sessionSecret) {
  try { sessionSecret = fs.readFileSync(SESSION_SECRET_FILE, "utf8").trim(); }
  catch (err) {
    if (err.code !== "ENOENT") throw err;
    sessionSecret = crypto.randomBytes(48).toString("base64url");
    fs.mkdirSync(path.dirname(SESSION_SECRET_FILE), { recursive: true });
    fs.writeFileSync(SESSION_SECRET_FILE, sessionSecret, { mode: 0o600 });
  }
}
let playerSaves = {};
try {
  const stored = JSON.parse(fs.readFileSync(PLAYER_SAVE_FILE, "utf8"));
  if (stored && typeof stored === "object" && !Array.isArray(stored)) playerSaves = stored;
} catch (err) {
  if (err.code !== "ENOENT") throw err;
}
function persistPlayerSaves() {
  const dir = path.dirname(PLAYER_SAVE_FILE);
  fs.mkdirSync(dir, { recursive: true });
  const temp = PLAYER_SAVE_FILE + ".tmp-" + process.pid;
  fs.writeFileSync(temp, JSON.stringify(playerSaves), "utf8");
  fs.renameSync(temp, PLAYER_SAVE_FILE);
}
function b64url(value) { return Buffer.from(value).toString("base64url"); }
function createSession(user) {
  const now = Math.floor(Date.now() / 1000);
  const head = b64url(JSON.stringify({ alg: "HS256", typ: "JWT" }));
  const body = b64url(JSON.stringify({ sub: user.sub, email: user.email, name: user.name, picture: user.picture || "", iat: now, exp: now + 60 * 60 * 24 * 30 }));
  const input = head + "." + body;
  const sig = crypto.createHmac("sha256", sessionSecret).update(input).digest("base64url");
  return input + "." + sig;
}
function verifySession(token) {
  try {
    const parts = String(token || "").split(".");
    if (parts.length !== 3) return null;
    const input = parts[0] + "." + parts[1];
    const expected = crypto.createHmac("sha256", sessionSecret).update(input).digest();
    const supplied = Buffer.from(parts[2], "base64url");
    if (expected.length !== supplied.length || !crypto.timingSafeEqual(expected, supplied)) return null;
    const payload = JSON.parse(Buffer.from(parts[1], "base64url").toString("utf8"));
    if (!payload.sub || !payload.exp || payload.exp < Math.floor(Date.now() / 1000)) return null;
    return payload;
  } catch { return null; }
}
function requestUser(req) {
  const auth = String(req.headers.authorization || "");
  return auth.startsWith("Bearer ") ? verifySession(auth.slice(7)) : null;
}
function readRequestBody(req, maxBytes = 2 * 1024 * 1024) {
  return new Promise((resolve, reject) => {
    let size = 0, chunks = [];
    req.on("data", chunk => {
      size += chunk.length;
      if (size > maxBytes) { reject(Object.assign(new Error("payload_too_large"), { status: 413 })); req.destroy(); return; }
      chunks.push(chunk);
    });
    req.on("end", () => {
      try { resolve(JSON.parse(Buffer.concat(chunks).toString("utf8") || "{}")); }
      catch { reject(Object.assign(new Error("invalid_json"), { status: 400 })); }
    });
    req.on("error", reject);
  });
}
async function verifyGoogleCredential(idToken) {
  if (!GOOGLE_CLIENT_ID) throw Object.assign(new Error("google_not_configured"), { status: 503 });
  if (typeof idToken !== "string" || idToken.length > 12000) throw Object.assign(new Error("invalid_google_credential"), { status: 400 });
  const response = await fetch("https://oauth2.googleapis.com/tokeninfo?id_token=" + encodeURIComponent(idToken));
  if (!response.ok) throw Object.assign(new Error("google_token_rejected"), { status: 401 });
  const info = await response.json();
  if (info.aud !== GOOGLE_CLIENT_ID || !info.sub || info.email_verified !== "true" || !info.email) {
    throw Object.assign(new Error("google_identity_not_verified"), { status: 401 });
  }
  return { sub: String(info.sub), email: String(info.email).slice(0, 254), name: cleanText(info.name || info.given_name || "Caçador", 80), picture: /^https:\/\//.test(info.picture || "") ? String(info.picture).slice(0, 1000) : "" };
}

function json(res, status, body) {
  const data = Buffer.from(JSON.stringify(body));
  res.writeHead(status, { "content-type": "application/json; charset=utf-8", "content-length": data.length, "cache-control": "no-store" });
  res.end(data);
}
function contentType(file) {
  const ext = path.extname(file).toLowerCase();
  return ({ ".html": "text/html; charset=utf-8", ".js": "text/javascript; charset=utf-8", ".css": "text/css; charset=utf-8", ".json": "application/json; charset=utf-8", ".png": "image/png", ".webp": "image/webp", ".svg": "image/svg+xml" })[ext] || "application/octet-stream";
}
const server = http.createServer(async (req, res) => {
  const url = new URL(req.url || "/", `http://${req.headers.host || "localhost"}`);
  if (url.pathname === "/health" && (req.method === "GET" || req.method === "HEAD")) return json(res, 200, { status: "ok", service: "destino-dos-cacadores", uptimeSeconds: Math.floor(process.uptime()), activeRooms: rooms.size, connectedPlayers: io.engine.clientsCount });
  if (url.pathname === "/api/status" && (req.method === "GET" || req.method === "HEAD")) return json(res, 200, { status: "online", maxPlayersPerRoom: MAX_PLAYERS, activeRooms: rooms.size, connectedPlayers: io.engine.clientsCount });
  if (url.pathname === "/api/account/config" && (req.method === "GET" || req.method === "HEAD")) return json(res, 200, { googleClientId: GOOGLE_CLIENT_ID, configured: !!GOOGLE_CLIENT_ID });
  if (url.pathname === "/api/auth/google" && req.method === "POST") {
    try {
      const body = await readRequestBody(req, 20000);
      const user = await verifyGoogleCredential(body.credential);
      const existing = playerSaves[user.sub];
      const profile = { sub: user.sub, email: user.email, name: user.name, picture: user.picture };
      if (existing) existing.profile = profile;
      const token = createSession(user);
      return json(res, 200, { token, profile, hasSave: !!existing?.save, updatedAt: existing?.updatedAt || null });
    } catch (err) {
      console.error("Falha no login Google:", err.message);
      return json(res, err.status || 500, { error: err.message || "authentication_failed" });
    }
  }
  if (url.pathname === "/api/save" && req.method === "GET") {
    const user = requestUser(req);
    if (!user) return json(res, 401, { error: "unauthorized" });
    const record = playerSaves[user.sub];
    return json(res, 200, { save: record?.save || null, profile: record?.profile || { sub: user.sub, email: user.email, name: user.name }, updatedAt: record?.updatedAt || null });
  }
  if (url.pathname === "/api/save" && req.method === "PUT") {
    const user = requestUser(req);
    if (!user) return json(res, 401, { error: "unauthorized" });
    try {
      const body = await readRequestBody(req, 2 * 1024 * 1024);
      if (!body.save || typeof body.save !== "object" || !body.save.player || typeof body.save.player !== "object") return json(res, 400, { error: "invalid_save" });
      const previous = playerSaves[user.sub];
      playerSaves[user.sub] = {
        profile: previous?.profile || { sub: user.sub, email: user.email, name: user.name },
        save: body.save,
        updatedAt: new Date().toISOString()
      };
      try { persistPlayerSaves(); }
      catch (err) {
        if (previous) playerSaves[user.sub] = previous; else delete playerSaves[user.sub];
        console.error("Falha ao persistir save:", err);
        return json(res, 500, { error: "save_storage_failed" });
      }
      return json(res, 200, { ok: true, updatedAt: playerSaves[user.sub].updatedAt });
    } catch (err) {
      return json(res, err.status || 400, { error: err.message || "invalid_request" });
    }
  }
  if (req.method !== "GET" && req.method !== "HEAD") return json(res, 405, { error: "method_not_allowed" });
  let decoded;
  try { decoded = decodeURIComponent(url.pathname); } catch { return json(res, 400, { error: "invalid_path" }); }
  const relative = decoded === "/" ? "index.html" : decoded.replace(/^\/+/, "");
  const file = path.resolve(PUBLIC_DIR, relative);
  if (!file.startsWith(PUBLIC_DIR + path.sep) && file !== path.join(PUBLIC_DIR, "index.html")) return json(res, 403, { error: "forbidden" });
  fs.readFile(file, (err, data) => {
    if (err) return json(res, err.code === "ENOENT" ? 404 : 500, { error: err.code === "ENOENT" ? "not_found" : "read_error" });
    res.writeHead(200, { "content-type": contentType(file), "content-length": data.length, "cache-control": file.endsWith("index.html") ? "no-cache" : "public, max-age=3600" });
    if (req.method === "HEAD") return res.end();
    res.end(data);
  });
});
const io = new Server(server, {
  serveClient: true,
  maxHttpBufferSize: 160 * 1024,
  pingInterval: 25000,
  pingTimeout: 20000
});

function cleanText(value, max = 36) { return String(value ?? "").replace(/[\u0000-\u001f\u007f]/g, " ").replace(/\s+/g, " ").trim().slice(0, max); }
function cleanNumber(value, fallback = 0, min = -100000, max = 100000) {
  const n = Number(value);
  if (!Number.isFinite(n)) return fallback;
  return Math.max(min, Math.min(max, n));
}
function cleanHex(value, fallback) { const s = String(value || ""); return /^#[0-9a-f]{6}$/i.test(s) ? s : fallback; }
function sanitizePlayer(input, previous = null) {
  const s = input && typeof input === "object" ? input : {};
  const area = AREAS.has(s.area) ? s.area : (previous?.area || "forest");
  const maxX = area === "forest" ? 3200 : 1920;
  const maxY = area === "forest" ? 2000 : 1200;
  const oldX = previous?.x ?? 570, oldY = previous?.y ?? 455;
  let x = cleanNumber(s.x, oldX, 24, maxX - 24);
  let y = cleanNumber(s.y, oldY, 24, maxY - 24);
  // Limit client-side teleporting while allowing ordinary knockback and dashes.
  if (previous && previous.area === area) {
    const elapsed = Math.max(0.05, Math.min(1, (Date.now() - (previous.updatedAt || Date.now())) / 1000));
    const dx = x - previous.x, dy = y - previous.y, dist = Math.hypot(dx, dy), maxDist = 270 * elapsed + 24;
    if (dist > maxDist) { const k = maxDist / dist; x = previous.x + dx * k; y = previous.y + dy * k; }
  }
  const visual = s.visual && typeof s.visual === "object" ? s.visual : {};
  return {
    name: cleanText(s.name, 36) || "Caçador",
    gender: s.gender === "female" ? "female" : "male",
    breathingId: cleanText(s.breathingId, 24) || "water",
    rank: cleanText(s.rank, 24) || "Mizunoto",
    level: Math.round(cleanNumber(s.level, 1, 1, 999)),
    isOni: !!s.isOni,
    area,
    x, y,
    faceX: cleanNumber(s.faceX, 1, -1, 1), faceY: cleanNumber(s.faceY, 0, -1, 1), dir: cleanNumber(s.dir, 1, -1, 1),
    walking: !!s.walking,
    hp: cleanNumber(s.hp, 100, 0, 10000), inv: cleanNumber(s.inv, 0, 0, 5), endurance: cleanNumber(s.endurance, 5, 1, 100), waterDepth: cleanNumber(s.waterDepth, 0, 0, 2),
    visual: {
      hair: cleanHex(visual.hair, "#302b2c"), robe: cleanHex(visual.robe, "#46515a"), trim: cleanHex(visual.trim, "#c1b7a7"),
      pattern: cleanHex(visual.pattern, "#ffffff"), breath: cleanHex(visual.breath, "#58b4ed"), ornament: cleanText(visual.ornament, 20) || "plain"
    },
    swordAnim: cleanNumber(s.swordAnim, 0, 0, 3), swordAnimDuration: cleanNumber(s.swordAnimDuration, 0.9, 0.05, 3),
    swordAnimKind: cleanText(s.swordAnimKind, 16), swordFormId: Math.round(cleanNumber(s.swordFormId, 0, 0, 7)),
    swordMotion: SWORD_MOTIONS.has(s.swordMotion) ? s.swordMotion : "horizontal",
    swordMotionOffset: cleanNumber(s.swordMotionOffset, 0, -2, 2), swordMotionPower: cleanNumber(s.swordMotionPower, 1, 0.5, 1.5),
    combatAnim: cleanNumber(s.combatAnim, 0, 0, 3), combatDuration: cleanNumber(s.combatDuration, 0, 0, 3),
    combatKind: cleanText(s.combatKind, 16), combatDirX: cleanNumber(s.combatDirX, 0, -1, 1), combatDirY: cleanNumber(s.combatDirY, 0, -1, 1),
    formAnim: cleanNumber(s.formAnim, 0, 0, 2), formId: Math.round(cleanNumber(s.formId, 0, 0, 7)),
    dodge: cleanNumber(s.dodge, 0, 0, 2), atk: cleanNumber(s.atk, 0, 0, 2), updatedAt: Date.now()
  };
}
function createCode() {
  let code;
  do { code = crypto.randomBytes(4).toString("base64url").replace(/[^A-Z0-9]/gi, "").toUpperCase().slice(0, 6); }
  while (code.length !== 6 || rooms.has(code));
  return code;
}
function roomPlayers(room) { return [...room.players.values()].map(p => ({ id: p.id, ...p.state })); }
function broadcastRoster(room) { io.to(room.code).emit("room:players", { hostId: room.hostId, players: roomPlayers(room) }); }
function detachSocket(socket, notify = true) {
  const code = socket.data.roomCode;
  if (!code) return;
  const room = rooms.get(code);
  socket.data.roomCode = null;
  if (!room) return;
  room.players.delete(socket.id);
  socket.leave(code);
  sockets.delete(socket.id);
  if (room.players.size === 0) {
    rooms.delete(code);
    return;
  }
  if (room.hostId === socket.id) {
    const next = room.players.keys().next().value;
    room.hostId = next;
    const host = room.players.get(next);
    io.to(code).emit("room:host", { hostId: next, name: host?.state?.name || "Caçador" });
  }
  if (notify) io.to(code).emit("player:left", { id: socket.id });
  broadcastRoster(room);
}
function addToRoom(socket, room, rawState, ack) {
  if (socket.data.roomCode) detachSocket(socket, true);
  if (room.players.size >= MAX_PLAYERS) return ack?.({ ok: false, error: "Sala cheia. O limite é de 4 jogadores." });
  const state = sanitizePlayer(rawState);
  const record = { id: socket.id, state, joinedAt: Date.now() };
  room.players.set(socket.id, record);
  socket.data.roomCode = room.code;
  socket.data.lastUpdate = 0;
  socket.data.lastChat = 0;
  sockets.set(socket.id, socket);
  socket.join(room.code);
  ack?.({ ok: true, code: room.code, hostId: room.hostId, players: roomPlayers(room), world: room.world || null, maxPlayers: MAX_PLAYERS });
  broadcastRoster(room);
}

io.on("connection", (socket) => {
  socket.data.roomCode = null;
  socket.emit("save:epoch", { epoch: saveResetEpoch });
  if (globalCooldownBypass) socket.emit("cooldown:global-unlock", { enabled: true });
  socket.on("admin:reset-players", (payload, ack) => {
    const now = Date.now();
    if (now - (socket.data.lastAdminResetAttempt || 0) > 60000) socket.data.adminResetAttempts = 0;
    socket.data.lastAdminResetAttempt = now;
    socket.data.adminResetAttempts = (socket.data.adminResetAttempts || 0) + 1;
    if (socket.data.adminResetAttempts > 5) return ack?.({ ok: false, error: "Muitas tentativas. Aguarde um minuto." });
    const expected = Buffer.from(String(process.env.ADMIN_RESET_CODE || ""));
    const supplied = Buffer.from(String(payload?.code || ""));
    if (expected.length < 12) return ack?.({ ok: false, error: "O código administrativo ainda não foi configurado no Railway." });
    if (supplied.length !== expected.length || !crypto.timingSafeEqual(supplied, expected)) {
      return ack?.({ ok: false, error: "Código administrativo incorreto." });
    }
    const previousSaves = playerSaves;
    saveResetEpoch += 1;
    playerSaves = {};
    try {
      persistSaveResetEpoch();
      persistPlayerSaves();
    } catch (err) {
      saveResetEpoch -= 1;
      playerSaves = previousSaves;
      try { persistSaveResetEpoch(); persistPlayerSaves(); } catch (rollbackErr) { console.error("Falha ao restaurar dados após erro no reset:", rollbackErr); }
      console.error("Falha ao persistir o reset global:", err);
      return ack?.({ ok: false, error: "Não foi possível gravar o reset global. Verifique o Volume /data no Railway." });
    }
    io.emit("save:epoch", { epoch: saveResetEpoch });
    ack?.({ ok: true, epoch: saveResetEpoch });
  });
  socket.on("cooldown:global-unlock", (payload, ack) => {
    const now = Date.now();
    if (now - (socket.data.lastGlobalCooldownUnlock || 0) < 5000) return ack?.({ ok: false, error: "Aguarde antes de repetir o comando." });
    socket.data.lastGlobalCooldownUnlock = now;
    if (globalCooldownBypass) return ack?.({ ok: true, alreadyEnabled: true });
    globalCooldownBypass = true;
    if (globalCooldownTimer) clearTimeout(globalCooldownTimer);
    io.emit("cooldown:global-unlock", { enabled: true, activatedAt: now, durationMs: GLOBAL_COOLDOWN_DURATION_MS });
    globalCooldownTimer = setTimeout(disableGlobalCooldownBypass, GLOBAL_COOLDOWN_DURATION_MS);
    if (typeof globalCooldownTimer.unref === "function") globalCooldownTimer.unref();
    console.log("Cooldown global desativado por 2 minutos.");
    ack?.({ ok: true });
  });
  socket.on("room:create", (payload, ack) => {
    const room = { code: createCode(), hostId: socket.id, players: new Map(), world: null, createdAt: Date.now() };
    rooms.set(room.code, room);
    addToRoom(socket, room, payload?.player, ack);
  });
  socket.on("room:join", (payload, ack) => {
    const code = cleanText(payload?.code, 6).toUpperCase();
    if (!ROOM_CODE_RE.test(code)) return ack?.({ ok: false, error: "Código inválido." });
    const room = rooms.get(code);
    if (!room) return ack?.({ ok: false, error: "Sala não encontrada. Confira o código ou peça ao líder para criar outra." });
    addToRoom(socket, room, payload?.player, ack);
  });
  socket.on("player:update", (payload) => {
    const code = socket.data.roomCode, room = rooms.get(code);
    if (!room) return;
    const now = Date.now();
    if (now - (socket.data.lastUpdate || 0) < UPDATE_MIN_INTERVAL_MS) return;
    socket.data.lastUpdate = now;
    const record = room.players.get(socket.id);
    if (!record) return;
    record.state = sanitizePlayer(payload, record.state);
    io.to(code).except(socket.id).emit("player:update", { id: socket.id, ...record.state });
  });
  socket.on("world:snapshot", (payload) => {
    const code = socket.data.roomCode, room = rooms.get(code);
    if (!room || room.hostId !== socket.id || !payload || typeof payload !== "object") return;
    let serialized;
    try { serialized = JSON.stringify(payload); } catch { return; }
    if (serialized.length > 135000) return;
    let snapshot;
    try { snapshot = JSON.parse(serialized); } catch { return; }
    if (Array.isArray(snapshot.enemies)) snapshot.enemies = snapshot.enemies.slice(0, 90);
    if (Array.isArray(snapshot.bloodArts)) snapshot.bloodArts = snapshot.bloodArts.slice(0, 35);
    room.world = snapshot;
    io.to(code).except(socket.id).emit("world:snapshot", snapshot);
  });
  socket.on("enemy:damage", (payload) => {
    const code = socket.data.roomCode, room = rooms.get(code);
    if (!room || socket.id === room.hostId || !payload) return;
    const enemyId = cleanText(payload.enemyId, 64);
    const damage = cleanNumber(payload.damage, 1, 1, 250);
    if (!enemyId) return;
    io.to(room.hostId).emit("enemy:damage", { enemyId, damage, attackerId: socket.id });
  });
  socket.on("enemy:hit", (payload) => {
    const code = socket.data.roomCode, room = rooms.get(code);
    if (!room || room.hostId !== socket.id || !payload) return;
    const targetId = cleanText(payload.targetId, 64);
    if (!room.players.has(targetId) || targetId === socket.id) return;
    const source = payload.source && typeof payload.source === "object" ? payload.source : {};
    io.to(targetId).emit("enemy:hit", {
      damage: cleanNumber(payload.damage, 1, 1, 250),
      source: { name: cleanText(source.name, 48), type: cleanText(source.type, 32), tier: cleanText(source.tier, 16), rank: cleanText(source.rank, 32), isKizuki: !!source.isKizuki },
      description: cleanText(payload.description, 100) || "Um oni acertou"
    });
  });
  socket.on("world:kill", (payload) => {
    const code = socket.data.roomCode, room = rooms.get(code);
    if (!room || room.hostId !== socket.id || !payload) return;
    io.to(code).except(socket.id).emit("world:kill", { enemyId: cleanText(payload.enemyId, 64), name: cleanText(payload.name, 56) || "Oni", isKizuki: !!payload.isKizuki });
  });
  socket.on("chat:send", (payload) => {
    const code = socket.data.roomCode, room = rooms.get(code);
    if (!room) return;
    const now = Date.now();
    if (now - (socket.data.lastChat || 0) < CHAT_MIN_INTERVAL_MS) return;
    socket.data.lastChat = now;
    const text = cleanText(payload?.text, 180);
    if (!text) return;
    const state = room.players.get(socket.id)?.state;
    io.to(code).emit("chat:message", { id: socket.id, name: state?.name || "Caçador", text, time: now });
  });
  socket.on("room:leave", () => detachSocket(socket, true));
  socket.on("disconnect", () => detachSocket(socket, true));
});

server.listen(PORT, HOST, () => {
  console.log(`Destino dos Caçadores online em http://${HOST}:${PORT}`);
});
function shutdown(signal) {
  console.log(`${signal}: encerrando servidor...`);
  io.close(() => server.close(() => process.exit(0)));
  setTimeout(() => process.exit(0), 8000).unref();
}
process.on("SIGTERM", () => shutdown("SIGTERM"));
process.on("SIGINT", () => shutdown("SIGINT"));
