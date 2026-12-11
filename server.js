"use strict";
const http = require("node:http");
const fs = require("node:fs");
const path = require("node:path");
const crypto = require("node:crypto");
const { Server } = require("socket.io");
const { Pool } = require("pg");
const { promisify } = require("node:util");
const scryptAsync = promisify(crypto.scrypt);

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
const pvpInvites = new Map();
const pvpMatches = new Map();
function pvpEnd(matchId, winnerId = null, reason = 'Duelo encerrado') {
  const match = pvpMatches.get(matchId); if (!match) return;
  pvpMatches.delete(matchId);
  for (const id of match.players.keys()) {
    const peer = io.sockets.sockets.get(id);
    if (peer) { peer.data.pvpMatchId = null; peer.emit('pvp:ended', { winnerId, reason }); }
  }
}

let globalCooldownBypass = false;
let globalCooldownTimer = null;
const GLOBAL_COOLDOWN_DURATION_MS = 2 * 60 * 1000;
const COOLDOWN_ADMIN_CODE = String(process.env.COOLDOWN_ADMIN_CODE || "");
function verifyCooldownAdmin(socket, suppliedCode) {
  const now = Date.now();
  if (now - (socket.data.lastCooldownAdminAttempt || 0) > 60000) socket.data.cooldownAdminAttempts = 0;
  socket.data.lastCooldownAdminAttempt = now;
  socket.data.cooldownAdminAttempts = (socket.data.cooldownAdminAttempts || 0) + 1;
  if (socket.data.cooldownAdminAttempts > 5) return { ok: false, error: "Muitas tentativas. Aguarde um minuto." };
  const expected = Buffer.from(COOLDOWN_ADMIN_CODE);
  const supplied = Buffer.from(String(suppliedCode || ""));
  if (expected.length < 5) return { ok: false, error: "Senha administrativa de cooldown não configurada no Railway." };
  if (supplied.length !== expected.length || !crypto.timingSafeEqual(supplied, expected)) {
    return { ok: false, error: "Senha administrativa incorreta." };
  }
  return { ok: true };
}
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


// Contas locais e saves persistentes no PostgreSQL.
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
// PostgreSQL é a fonte oficial dos saves. O JSON legado permanece como backup.
const DATABASE_URL = process.env.DATABASE_URL || "";
if (!DATABASE_URL) throw new Error("DATABASE_URL não configurada no serviço DemonS.");
const dbPool = new Pool({
  connectionString: DATABASE_URL,
  max: Number(process.env.PG_POOL_MAX || 10),
  connectionTimeoutMillis: 10000,
  idleTimeoutMillis: 30000,
  ssl: process.env.PGSSL === "true" ? { rejectUnauthorized: false } : undefined
});
async function initializeDatabase() {
  await dbPool.query(`
    CREATE TABLE IF NOT EXISTS accounts (
      google_sub TEXT PRIMARY KEY,
      email TEXT NOT NULL,
      display_name TEXT NOT NULL DEFAULT 'Caçador',
      picture TEXT NOT NULL DEFAULT '',
      created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
      updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
    );
    CREATE TABLE IF NOT EXISTS player_saves (
      google_sub TEXT PRIMARY KEY REFERENCES accounts(google_sub) ON DELETE CASCADE,
      save_data JSONB NOT NULL,
      updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
    );
    CREATE TABLE IF NOT EXISTS game_accounts (
      id BIGSERIAL PRIMARY KEY, username TEXT NOT NULL UNIQUE, password_hash TEXT NOT NULL,
      created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(), updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
    );
    CREATE TABLE IF NOT EXISTS game_saves (
      account_id BIGINT PRIMARY KEY REFERENCES game_accounts(id) ON DELETE CASCADE,
      save_data JSONB NOT NULL, updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
    );
    CREATE INDEX IF NOT EXISTS player_saves_updated_at_idx ON player_saves(updated_at);
    CREATE INDEX IF NOT EXISTS game_saves_updated_at_idx ON game_saves(updated_at);
  `);
  await migrateLegacyJsonSaves();
  console.log("PostgreSQL conectado; tabelas verificadas e migração legada concluída.");
}
async function migrateLegacyJsonSaves() {
  let legacy = {};
  try {
    const raw = JSON.parse(fs.readFileSync(PLAYER_SAVE_FILE, "utf8"));
    if (raw && typeof raw === "object" && !Array.isArray(raw)) legacy = raw;
  } catch (err) {
    if (err.code !== "ENOENT") throw err;
  }
  const entries = Object.entries(legacy).filter(([sub, record]) =>
    typeof sub === "string" && sub.length > 0 && record && typeof record === "object" &&
    record.save && typeof record.save === "object"
  );
  if (!entries.length) return;
  const client = await dbPool.connect();
  let imported = 0;
  try {
    await client.query("BEGIN");
    for (const [sub, record] of entries) {
      const profile = record.profile && typeof record.profile === "object" ? record.profile : {};
      const email = String(profile.email || "unknown@legacy.invalid").slice(0,254);
      const name = String(profile.name || "Caçador").slice(0,80);
      const picture = /^https:\/\//.test(profile.picture || "") ? String(profile.picture).slice(0,1000) : "";
      await client.query(
        "INSERT INTO accounts (google_sub,email,display_name,picture) VALUES ($1,$2,$3,$4) ON CONFLICT (google_sub) DO NOTHING",
        [sub,email,name,picture]
      );
      const result = await client.query(
        "INSERT INTO player_saves (google_sub,save_data,updated_at) VALUES ($1,$2::jsonb,COALESCE($3::timestamptz,NOW())) ON CONFLICT (google_sub) DO NOTHING",
        [sub,JSON.stringify(record.save),record.updatedAt || null]
      );
      if (result.rowCount) imported++;
    }
    await client.query("COMMIT");
    console.log(`Migração JSON: ${imported} save(s) importado(s); backup preservado em ${PLAYER_SAVE_FILE}.`);
  } catch (err) {
    await client.query("ROLLBACK");
    throw err;
  } finally {
    client.release();
  }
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
function normalizeUsername(value) {
  const username=String(value||"").trim().toLowerCase();
  if(!/^[a-z0-9_]{3,20}$/.test(username)) throw Object.assign(new Error("username_invalid"),{status:400});
  return username;
}
async function hashPassword(password) {
  if(typeof password!=="string"||password.length<8||password.length>128) throw Object.assign(new Error("password_invalid"),{status:400});
  const salt=crypto.randomBytes(16), hash=Buffer.from(await scryptAsync(password,salt,64));
  return "scrypt$"+salt.toString("base64url")+"$"+hash.toString("base64url");
}
async function verifyPassword(password,stored) {
  try { const p=String(stored).split("$"); if(p.length!==3||p[0]!=="scrypt")return false;
    const salt=Buffer.from(p[1],"base64url"), expected=Buffer.from(p[2],"base64url");
    if(!salt.length||expected.length!==64)return false;
    const actual=Buffer.from(await scryptAsync(password,salt,64));return crypto.timingSafeEqual(actual,expected);
  } catch{return false;}
}
function accountSession(username){return createSession({sub:username,name:username,email:"",picture:""});}
async function loadGameSave(id){const r=await dbPool.query("SELECT save_data,updated_at FROM game_saves WHERE account_id=$1",[id]);return r.rows[0]||null;}
async function saveGameData(id,save){const r=await dbPool.query("INSERT INTO game_saves(account_id,save_data,updated_at) VALUES($1,$2::jsonb,NOW()) ON CONFLICT(account_id) DO UPDATE SET save_data=EXCLUDED.save_data,updated_at=NOW() RETURNING updated_at",[id,JSON.stringify(save)]);return r.rows[0].updated_at;}
async function importLegacySave(account,legacyToken,clientSave){
  let save=clientSave&&typeof clientSave==="object"?clientSave:null;
  const legacy=legacyToken?verifySession(legacyToken):null;
  if(legacy?.sub){const old=await dbPool.query("SELECT save_data FROM player_saves WHERE google_sub=$1",[legacy.sub]);if(old.rows[0]?.save_data)save=old.rows[0].save_data;}
  if(save?.player&&typeof save.player==="object")await dbPool.query("INSERT INTO game_saves(account_id,save_data) VALUES($1,$2::jsonb) ON CONFLICT(account_id) DO NOTHING",[account.id,JSON.stringify(save)]);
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
  if(url.pathname==="/api/auth/register"&&req.method==="POST"){
    try{
      const body=await readRequestBody(req,2*1024*1024), username=normalizeUsername(body.username), passwordHash=await hashPassword(body.password);
      const result=await dbPool.query("INSERT INTO game_accounts(username,password_hash) VALUES($1,$2) RETURNING id,username",[username,passwordHash]);
      const account=result.rows[0]; await importLegacySave(account,body.legacyToken,body.save);
      const saved=await loadGameSave(account.id);
      return json(res,201,{token:accountSession(username),profile:{username},hasSave:!!saved,updatedAt:saved?.updated_at||null});
    }catch(err){return json(res,err.code==="23505"?409:(err.status||400),{error:err.code==="23505"?"username_taken":(err.message||"registration_failed")});}
  }
  if(url.pathname==="/api/auth/login"&&req.method==="POST"){
    try{
      const body=await readRequestBody(req,20000),username=normalizeUsername(body.username);
      if(typeof body.password!=="string"||body.password.length>128)return json(res,401,{error:"invalid_credentials"});
      const r=await dbPool.query("SELECT id,username,password_hash FROM game_accounts WHERE username=$1",[username]),a=r.rows[0];
      if(!a||!(await verifyPassword(body.password,a.password_hash)))return json(res,401,{error:"invalid_credentials"});
      const saved=await loadGameSave(a.id);
      return json(res,200,{token:accountSession(username),profile:{username},hasSave:!!saved,updatedAt:saved?.updated_at||null});
    }catch(err){return json(res,err.status||400,{error:err.message||"login_failed"});}
  }
  if(url.pathname==="/api/save"&&req.method==="GET"){
    const user=requestUser(req);if(!user)return json(res,401,{error:"unauthorized"});
    try{const a=await dbPool.query("SELECT id,username FROM game_accounts WHERE username=$1",[user.sub]);if(!a.rows[0])return json(res,401,{error:"unauthorized"});
      const saved=await loadGameSave(a.rows[0].id);return json(res,200,{save:saved?.save_data||null,profile:{username:a.rows[0].username},updatedAt:saved?.updated_at||null});
    }catch(err){console.error("Falha ao carregar save:",err);return json(res,503,{error:"save_database_unavailable"});}
  }
  if(url.pathname==="/api/save"&&req.method==="PUT"){
    const user=requestUser(req);if(!user)return json(res,401,{error:"unauthorized"});
    try{const body=await readRequestBody(req,2*1024*1024);if(!body.save||typeof body.save!=="object"||!body.save.player||typeof body.save.player!=="object")return json(res,400,{error:"invalid_save"});
      const a=await dbPool.query("SELECT id FROM game_accounts WHERE username=$1",[user.sub]);if(!a.rows[0])return json(res,401,{error:"unauthorized"});
      const updatedAt=await saveGameData(a.rows[0].id,body.save);return json(res,200,{ok:true,updatedAt});
    }catch(err){console.error("Falha ao salvar:",err);return json(res,err.status||400,{error:err.message||"save_failed"});}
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
    familyId: cleanText(s.familyId, 24) || "common",
    familyName: cleanText(s.familyName, 36) || "Família comum",
    breathingId: cleanText(s.breathingId, 24) || "water",
    rank: cleanText(s.rank, 24) || "Mizunoto",
    level: Math.round(cleanNumber(s.level, 1, 1, 999)),
    isOni: !!s.isOni,
    sunBurning: !!s.sunBurning,
    area,
    x, y,
    faceX: cleanNumber(s.faceX, 1, -1, 1), faceY: cleanNumber(s.faceY, 0, -1, 1), dir: cleanNumber(s.dir, 1, -1, 1),
    walking: !!s.walking,
    hp: cleanNumber(s.hp, 100, 0, 10000), maxHp: cleanNumber(s.maxHp, 100, 1, 10000), st: cleanNumber(s.st, 100, 0, 10000), maxSt: cleanNumber(s.maxSt, 100, 1, 10000), inv: cleanNumber(s.inv, 0, 0, 5), endurance: cleanNumber(s.endurance, 5, 1, 100), waterDepth: cleanNumber(s.waterDepth, 0, 0, 2),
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

io.use(async (socket, next) => {
  try {
    const token = String(socket.handshake.auth?.token || "");
    const user = verifySession(token);
    if (!user?.sub) return next(new Error("unauthorized"));
    const result = await dbPool.query("SELECT id, username FROM game_accounts WHERE username = $1", [user.sub]);
    if (!result.rows[0]) return next(new Error("unauthorized"));
    socket.data.accountId = String(result.rows[0].id);
    socket.data.username = result.rows[0].username;
    next();
  } catch (err) {
    console.error("Falha ao autenticar conexão multiplayer:", err);
    next(new Error("authentication_unavailable"));
  }
});

io.on("connection", (socket) => {
  socket.data.roomCode = null;
  socket.data.pvpMatchId = null;
  socket.emit("save:epoch", { epoch: saveResetEpoch });
  socket.on("pvp:invite", (payload, ack) => {
    const username = cleanText(payload?.username, 20).toLowerCase();
    if (!username || username === String(socket.data.username || "").toLowerCase()) return ack?.({ ok: false, error: "Informe outro nome de usuário." });
    if (socket.data.pvpMatchId) return ack?.({ ok: false, error: "Você já está em um duelo." });
    const target = [...io.sockets.sockets.values()].find(peer => String(peer.data.username || "").toLowerCase() === username && peer.connected);
    if (!target) return ack?.({ ok: false, error: "Esse jogador não está online." });
    if (target.data.pvpMatchId) return ack?.({ ok: false, error: "Esse jogador já está em um duelo." });
    const inviteId = crypto.randomBytes(12).toString("hex");
    const senderState = sanitizePlayer(payload?.player);
    pvpInvites.set(inviteId, { fromId: socket.id, toId: target.id, fromName: socket.data.username, fromState: senderState, expiresAt: Date.now() + 60000 });
    target.emit("pvp:invited", { inviteId, fromName: socket.data.username, fromState: senderState });
    ack?.({ ok: true, message: "Convite enviado." });
  });
  socket.on("pvp:respond", (payload, ack) => {
    const invite = pvpInvites.get(String(payload?.inviteId || ""));
    if (!invite || invite.toId !== socket.id || invite.expiresAt < Date.now()) return ack?.({ ok: false, error: "Esse convite expirou." });
    pvpInvites.delete(String(payload.inviteId));
    const sender = io.sockets.sockets.get(invite.fromId);
    if (!sender || !sender.connected) return ack?.({ ok: false, error: "O desafiante desconectou." });
    if (payload?.accept !== true) { sender.emit("pvp:invite-result", { accepted: false, username: socket.data.username }); return ack?.({ ok: true }); }
    if (socket.data.pvpMatchId || sender.data.pvpMatchId) return ack?.({ ok: false, error: "Um dos jogadores já está em duelo." });
    const matchId = crypto.randomBytes(10).toString("hex");
    const challenger = { id: sender.id, username: sender.data.username, state: invite.fromState, hp: invite.fromState.maxHp, maxHp: invite.fromState.maxHp, lastAttack: 0, invUntil: 0 };
    const opponentState = sanitizePlayer(payload?.player);
    const opponent = { id: socket.id, username: socket.data.username, state: opponentState, hp: opponentState.maxHp, maxHp: opponentState.maxHp, lastAttack: 0, invUntil: 0 };
    challenger.state.hp = challenger.hp; opponent.state.hp = opponent.hp;
    const match = { id: matchId, players: new Map([[sender.id, challenger], [socket.id, opponent]]), createdAt: Date.now() };
    pvpMatches.set(matchId, match); sender.data.pvpMatchId = matchId; socket.data.pvpMatchId = matchId;
    const [a,b] = [...match.players.values()];
    sender.emit("pvp:started", { matchId, opponent: { id: b.id, ...b.state, username: b.username, hp: b.hp, maxHp: b.maxHp }, spawn: { x: 820, y: 760 } });
    socket.emit("pvp:started", { matchId, opponent: { id: a.id, ...a.state, username: a.username, hp: a.hp, maxHp: a.maxHp }, spawn: { x: 1120, y: 760 } });
    ack?.({ ok: true });
  });
  socket.on("pvp:move", payload => {
    const match = pvpMatches.get(socket.data.pvpMatchId); if (!match) return;
    const own = match.players.get(socket.id); if (!own) return;
    const state = sanitizePlayer({ ...payload, area: "forest" }, own.state);
    own.state = state; own.hp = Math.max(0, Math.min(own.maxHp, own.hp));
    for (const [id] of match.players) if (id !== socket.id) io.to(id).emit("pvp:state", { id: socket.id, ...state, hp: own.hp, maxHp: own.maxHp, username: own.username });
  });
  socket.on("pvp:attack", payload => {
    const match = pvpMatches.get(socket.data.pvpMatchId); if (!match) return;
    const own = match.players.get(socket.id), target = match.players.get(String(payload?.targetId || ""));
    if (!own || !target || target.id === own.id) return;
    const now = Date.now(); if (now - own.lastAttack < 280) return;
    const range = cleanNumber(payload?.range, 100, 20, 230);
    const distance = Math.hypot(own.state.x - target.state.x, own.state.y - target.state.y);
    if (distance > range) return;
    if (target.invUntil > now) return;
    own.lastAttack = now;
    const damage = cleanNumber(payload?.damage, 1, 1, 180);
    target.hp = Math.max(0, target.hp - damage); target.invUntil = now + 220;
    const targetSocket = io.sockets.sockets.get(target.id);
    targetSocket?.emit("pvp:hit", { hp: target.hp, maxHp: target.maxHp, damage, attacker: own.state.name });
    io.to(own.id).emit("pvp:hit-confirmed", { targetId: target.id, hp: target.hp, maxHp: target.maxHp, damage });
    if (target.hp <= 0) pvpEnd(match.id, own.id, "Nocaute");
  });
  socket.on("pvp:leave", () => { const id = socket.data.pvpMatchId; if (id) pvpEnd(id, null, "Duelo encerrado por um participante"); });

  if (globalCooldownBypass) socket.emit("cooldown:global-unlock", { enabled: true });
  socket.on("admin:reset-players", async (payload, ack) => {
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
    const previousEpoch = saveResetEpoch;
    saveResetEpoch += 1;
    try {
      persistSaveResetEpoch();
      await dbPool.query("DELETE FROM player_saves");
      await dbPool.query("DELETE FROM game_saves");
    } catch (err) {
      saveResetEpoch = previousEpoch;
      try { persistSaveResetEpoch(); } catch (rollbackErr) { console.error("Falha ao restaurar época após erro no reset:", rollbackErr); }
      console.error("Falha ao executar reset global no PostgreSQL:", err);
      return ack?.({ ok: false, error: "Não foi possível limpar os saves no PostgreSQL. O reset não foi confirmado." });
    }
    io.emit("save:epoch", { epoch: saveResetEpoch });
    ack?.({ ok: true, epoch: saveResetEpoch });
  });
  socket.on("cooldown:admin-authorize", (payload, ack) => {
    const result = verifyCooldownAdmin(socket, payload?.code);
    if (result.ok) socket.data.cooldownAdminUntil = Date.now() + 5 * 60 * 1000;
    ack?.(result);
  });
  socket.on("cooldown:global-unlock", (payload, ack) => {
    const authorization = verifyCooldownAdmin(socket, payload?.code);
    if (!authorization.ok) return ack?.(authorization);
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
  socket.on("disconnect", () => { const matchId = socket.data.pvpMatchId; if (matchId) pvpEnd(matchId, null, "O outro jogador desconectou"); for (const [id, invite] of pvpInvites) if (invite.fromId === socket.id || invite.toId === socket.id) { pvpInvites.delete(id); const other = io.sockets.sockets.get(invite.fromId === socket.id ? invite.toId : invite.fromId); other?.emit("pvp:invite-result", { accepted: false, username: socket.data.username, reason: "O jogador desconectou." }); } detachSocket(socket, true); });
});

initializeDatabase().then(() => {
  server.listen(PORT, HOST, () => {
    console.log(`Destino dos Caçadores online em http://${HOST}:${PORT}`);
  });
}).catch(err => {
  console.error("Não foi possível inicializar o PostgreSQL. Servidor não será iniciado:", err);
  process.exit(1);
});
function shutdown(signal) {
  console.log(`${signal}: encerrando servidor...`);
  io.close(() => server.close(() => process.exit(0)));
  setTimeout(() => process.exit(0), 8000).unref();
}
process.on("SIGTERM", () => shutdown("SIGTERM"));
process.on("SIGINT", () => shutdown("SIGINT"));
