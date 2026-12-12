'use strict';
/* MySpace en línea — servidor sin dependencias (solo "pg" si usas Postgres).
   Variables de entorno: PORT, DATABASE_URL, DATA_DIR, ADMIN_PASSWORD, INVITE_CODE, PGSSL */
const http = require('http'), fs = require('fs'), path = require('path'), crypto = require('crypto'), util = require('util');
const scrypt = util.promisify(crypto.scrypt);
const PORT = +process.env.PORT || 3000;
const DATA_DIR = process.env.DATA_DIR || path.join(__dirname, 'data');
const DB_URL = process.env.DATABASE_URL || '';
const ADMIN_PW = process.env.ADMIN_PASSWORD || '';
const INVITE = process.env.INVITE_CODE || '';
const INDEX = path.join(__dirname, 'public', 'index.html');
const E = (status, msg) => Object.assign(new Error(msg), { status });
const NAME_RE = /^(?=.{2,24}$)[\p{L}\p{N}._-]+(?: [\p{L}\p{N}._-]+)*$/u;
const ID_RE = /^[a-z0-9]{4,40}$/;
const COLLS = ['profiles', 'comments', 'photos', 'blog', 'msgs', 'groups', 'seen'];
const MAX_UPLOAD = 15 * 1024 * 1024, MAX_USER_BLOBS = 120 * 1024 * 1024;

/* ---------- Almacenamiento ---------- */
class FileStore {
  constructor(dir) { this.dir = dir; this.file = path.join(dir, 'db.json'); this.bdir = path.join(dir, 'blobs'); this.t = null; }
  async init() {
    fs.mkdirSync(this.bdir, { recursive: true });
    let j = {}; try { j = JSON.parse(fs.readFileSync(this.file, 'utf8')); } catch (e) {}
    this.docs = Object.assign(Object.create(null), j.docs || {}); this.meta = Object.assign(Object.create(null), j.blobs || {});
  }
  put(p, o) { this.docs[p] = o; this.sched(); }
  del(p) { delete this.docs[p]; this.sched(); }
  sched() { if (this.t) return; this.t = setTimeout(() => { this.t = null; this.flush(); }, 300); }
  flush() { const tmp = this.file + '.tmp'; fs.writeFileSync(tmp, JSON.stringify({ docs: this.docs, blobs: this.meta })); fs.renameSync(tmp, this.file); }
  async putBlob(id, m, buf) { this.meta[id] = m; fs.writeFileSync(path.join(this.bdir, id), buf); this.sched(); }
  async getBlob(id) { const m = this.meta[id]; if (!m) return null; try { return { meta: m, buf: fs.readFileSync(path.join(this.bdir, id)) }; } catch (e) { return null; } }
  async delBlob(id) { delete this.meta[id]; try { fs.unlinkSync(path.join(this.bdir, id)); } catch (e) {} this.sched(); }
  async close() { if (this.t) { clearTimeout(this.t); this.t = null; } this.flush(); }
}
class PgStore {
  constructor(url) {
    const { Pool } = require('pg');
    const ssl = (/\.render\.com|sslmode=require/.test(url) || process.env.PGSSL === 'require') ? { rejectUnauthorized: false } : false;
    this.pool = new Pool({ connectionString: url, ssl, max: 5 });
    this.pool.on('error', e => console.error('pg error:', e.message));
    this.q = Promise.resolve();
  }
  async init() {
    await this.pool.query('create table if not exists kv(path text primary key, data jsonb not null)');
    await this.pool.query('create table if not exists blobs(id text primary key, meta jsonb not null, data bytea not null)');
    this.docs = Object.create(null); this.meta = Object.create(null);
    (await this.pool.query('select path, data from kv')).rows.forEach(r => { this.docs[r.path] = r.data; });
    (await this.pool.query('select id, meta from blobs')).rows.forEach(r => { this.meta[r.id] = r.meta; });
  }
  enq(fn) { this.q = this.q.then(fn).catch(e => console.error('db error:', e.message)); return this.q; }
  put(p, o) { this.docs[p] = o; this.enq(() => this.pool.query('insert into kv(path, data) values($1, $2) on conflict(path) do update set data = excluded.data', [p, JSON.stringify(o)])); }
  del(p) { delete this.docs[p]; this.enq(() => this.pool.query('delete from kv where path = $1', [p])); }
  async putBlob(id, m, buf) { this.meta[id] = m; await this.pool.query('insert into blobs(id, meta, data) values($1, $2, $3)', [id, JSON.stringify(m), buf]); }
  async getBlob(id) { const m = this.meta[id]; if (!m) return null; const r = await this.pool.query('select data from blobs where id = $1', [id]); return r.rows[0] ? { meta: m, buf: r.rows[0].data } : null; }
  async delBlob(id) { delete this.meta[id]; await this.pool.query('delete from blobs where id = $1', [id]); }
  async close() { await this.q; await this.pool.end(); }
}
let store, docs, meta;
const names = new Map(); // nombre en minúsculas -> uid
const clients = new Set(); // conexiones SSE

/* ---------- Utilidades ---------- */
const sh = t => crypto.createHash('sha256').update(t).digest('hex');
const safeEq = (a, b) => { const x = crypto.createHash('sha256').update(String(a)).digest(), y = crypto.createHash('sha256').update(String(b)).digest(); return crypto.timingSafeEqual(x, y); };
const rid = n => crypto.randomBytes(n).toString('hex');
function clean(v, d = 0) {
  if (d > 6) return null;
  if (v === null || typeof v === 'boolean') return v;
  if (typeof v === 'number') return Number.isFinite(v) ? v : 0;
  if (typeof v === 'string') return v.length > 400000 ? v.slice(0, 400000) : v;
  if (Array.isArray(v)) return v.slice(0, 600).map(x => clean(x, d + 1));
  if (typeof v === 'object') { const o = {}; let n = 0; for (const k of Object.keys(v)) { if (k === '__proto__' || k === 'constructor' || k === 'prototype') continue; if (++n > 80) break; o[k] = clean(v[k], d + 1); } return o; }
  return null;
}
const rl = new Map();
function hit(key, max, ms) { const n = Date.now(); let e = rl.get(key); if (!e || e.t < n) { e = { c: 0, t: n + ms }; rl.set(key, e); } e.c++; return e.c <= max; }
setInterval(() => { const n = Date.now(); for (const [k, e] of rl) if (e.t < n) rl.delete(k); }, 60000).unref();
const ipOf = req => { const x = req.headers['x-forwarded-for']; return (x ? String(x).split(',')[0].trim() : req.socket.remoteAddress) || '?'; };
const isHttps = req => req.headers['x-forwarded-proto'] === 'https' || !!req.socket.encrypted;
function secHeaders(req) {
  const h = {
    'Content-Security-Policy': "default-src 'self'; script-src 'self' 'unsafe-inline'; style-src 'self' 'unsafe-inline'; img-src 'self' data: blob:; media-src 'self' blob:; connect-src 'self'; font-src 'self' data:; object-src 'none'; base-uri 'none'; form-action 'self'; frame-ancestors 'none'",
    'X-Content-Type-Options': 'nosniff', 'X-Frame-Options': 'DENY', 'Referrer-Policy': 'same-origin'
  };
  if (isHttps(req)) h['Strict-Transport-Security'] = 'max-age=31536000';
  return h;
}
function sendJson(req, res, status, obj, headers) {
  const b = Buffer.from(JSON.stringify(obj));
  res.writeHead(status, Object.assign({ 'Content-Type': 'application/json; charset=utf-8', 'Content-Length': b.length, 'Cache-Control': 'no-store' }, secHeaders(req), headers || {}));
  res.end(b);
}
function readBody(req, limit) {
  return new Promise((ok, no) => {
    const ch = []; let n = 0;
    req.on('data', c => { n += c.length; if (n > limit) { no(E(413, 'El contenido es demasiado grande')); req.destroy(); return; } ch.push(c); });
    req.on('end', () => ok(Buffer.concat(ch))); req.on('error', no);
  });
}
async function jsonBody(req, limit = 20000) {
  const b = await readBody(req, limit); let j;
  try { j = JSON.parse(b.toString('utf8') || '{}'); } catch (e) { throw E(400, 'Solicitud no válida'); }
  if (!j || typeof j !== 'object' || Array.isArray(j)) throw E(400, 'Solicitud no válida');
  return j;
}
function csrf(req) {
  if (req.headers['x-requested-with'] !== 'fetch') throw E(403, 'Solicitud no permitida');
  const o = req.headers.origin; if (o) { let h = ''; try { h = new URL(o).host; } catch (e) {} if (h !== req.headers.host) throw E(403, 'Origen no permitido'); }
}
const cookies = req => { const o = {}; (req.headers.cookie || '').split(';').forEach(p => { const i = p.indexOf('='); if (i > 0) o[p.slice(0, i).trim()] = p.slice(i + 1).trim(); }); return o; };

/* ---------- Contraseñas y sesiones ---------- */
const hashPw = async (pw, salt) => (await scrypt(pw, Buffer.from(salt, 'hex'), 64)).toString('hex');
async function setPw(uid, pw) { const salt = rid(16); store.put('_auth/' + uid, { salt, hash: await hashPw(pw, salt) }); }
async function checkPw(uid, pw) {
  const a = docs['_auth/' + uid];
  if (!a) { await hashPw(pw, '00'.repeat(16)); return false; }
  const h = Buffer.from(await hashPw(pw, a.salt), 'hex'), b = Buffer.from(a.hash, 'hex');
  return h.length === b.length && crypto.timingSafeEqual(h, b);
}
function newSession(uid, admin, remember) {
  const tok = rid(32), h = sh(tok), exp = Date.now() + (remember ? 30 : 1) * 864e5;
  store.put('_sess/' + h, { uid: uid || null, admin: !!admin, exp, remember: !!remember });
  return { tok, h, exp, remember };
}
function cookieFor(req, tok, remember) {
  return 'sid=' + tok + '; Path=/; HttpOnly; SameSite=Lax' + (remember ? '; Max-Age=' + 30 * 86400 : '') + (isHttps(req) ? '; Secure' : '');
}
const clearCookie = req => 'sid=; Path=/; HttpOnly; SameSite=Lax; Max-Age=0' + (isHttps(req) ? '; Secure' : '');
function getSess(req) {
  const c = cookies(req).sid; if (!c || !/^[a-f0-9]{64}$/.test(c)) return null;
  const h = sh(c), s = docs['_sess/' + h]; if (!s) return null;
  if (s.exp < Date.now()) { store.del('_sess/' + h); return null; }
  return Object.assign({ h }, s);
}
const saveSess = (h, o) => store.put('_sess/' + h, { uid: o.uid || null, admin: !!o.admin, exp: o.exp, remember: !!o.remember });
function dropSessionsOf(uid, exceptAdmin) { for (const p of Object.keys(docs)) if (p.startsWith('_sess/') && docs[p].uid === uid && !(exceptAdmin && docs[p].admin)) store.del(p); }
function cleanSessions() { const n = Date.now(); for (const p of Object.keys(docs)) if (p.startsWith('_sess/') && docs[p].exp < n) store.del(p); }

/* ---------- Lectura y escritura con reglas ---------- */
function canRead(s, coll, d) {
  if (!s) return false;
  if (coll === 'msgs') {
    if (!s.uid) return false;
    if (d.from === s.uid || d.to === s.uid) return true;
    if (d.g) { const g = docs['groups/' + d.g]; return !!g && g.members.includes(s.uid); }
    return false;
  }
  if (coll === 'groups') return !!s.uid && Array.isArray(d.members) && d.members.includes(s.uid);
  return true;
}
const str = (v, min, max) => typeof v === 'string' && v.trim().length >= min && v.length <= max;
const profileExists = id => typeof id === 'string' && !!docs['profiles/' + id];
const IMG_RE = /^data:image\/(png|jpe?g|gif|webp);base64,[A-Za-z0-9+/=]+$/;
function cleanProfile(d, uid) {
  d = clean(d);
  if (!d || typeof d !== 'object' || Array.isArray(d)) throw E(400, 'Perfil no válido');
  if (JSON.stringify(d).length > 420000) throw E(413, 'El perfil es demasiado grande');
  d.name = typeof d.name === 'string' ? d.name.trim() : '';
  if (!NAME_RE.test(d.name)) throw E(400, 'Nombre no válido: 2 a 24 letras, números o . _ -');
  const ex = names.get(d.name.toLowerCase()); if (ex && ex !== uid) throw E(409, 'Ese nombre ya está en uso');
  for (const k of ['friends', 'favs', 'blocked']) { d[k] = Array.isArray(d[k]) ? d[k].filter(x => typeof x === 'string' && x.length <= 40) : []; if (k === 'friends' && d[k].length > 100) throw E(400, 'Máximo 100 amigos'); d[k] = d[k].slice(0, 500); }
  if (!['f', 'm', 'o'].includes(d.gender)) d.gender = 'o';
  if (d.photo && !(typeof d.photo === 'string' && IMG_RE.test(d.photo))) d.photo = '';
  if (Array.isArray(d.tracks)) d.tracks = d.tracks.slice(0, 8).filter(t => t && /^[0-9a-f]{32}$/.test(t.id || '')).map(t => ({ t: String(t.t || '').slice(0, 60), id: t.id }));
  return d;
}
function validMembers(ms, ownerId) {
  if (!Array.isArray(ms) || !ms.length || ms.length > 50) throw E(400, 'Un grupo necesita entre 1 y 50 miembros');
  const u = [...new Set(ms)]; if (!u.every(profileExists)) throw E(400, 'Hay miembros que no existen');
  if (ownerId && !u.includes(ownerId)) throw E(400, 'La persona que administra el grupo debe ser miembro');
  return u;
}
/* devuelve el documento final (o null si es borrado) */
function authorize(s, op, coll, id, old, patch) {
  if (!s || (!s.uid && !s.admin)) throw E(401, 'Inicia sesión');
  const me = s.uid, adm = !!s.admin, now = Date.now();
  const mine = who => me && who === me;
  if (!COLLS.includes(coll) || coll === 'seen') throw E(403, 'No permitido');
  if (op === 'delete') {
    if (!old) return null;
    if (coll === 'profiles') throw E(403, 'Usa «Eliminar mi perfil» en la pestaña Ayuda');
    if (coll === 'comments' && (mine(old.from) || mine(old.to) || adm)) return null;
    if ((coll === 'photos' || coll === 'blog') && (mine(old.owner) || adm)) return null;
    if (coll === 'msgs' && (mine(old.from) || adm)) return null;
    if (coll === 'groups' && (mine(old.owner) || adm || (old.members.length === 1 && mine(old.members[0])))) return null;
    throw E(403, 'No tienes permiso para borrar esto');
  }
  if (!me) throw E(403, 'Entra como un usuario para hacer esto');
  const d = op === 'update' ? Object.assign({}, old || {}, clean(patch)) : clean(patch);
  if (!d || typeof d !== 'object') throw E(400, 'Datos no válidos');
  switch (coll) {
    case 'profiles':
      if (id !== me) throw E(403, 'No puedes editar el perfil de otra persona');
      if (!old) throw E(404, 'Perfil inexistente');
      return cleanProfile(d, me);
    case 'comments':
      if (old) throw E(403, 'Los comentarios no se editan');
      if (!mine(d.from) || !profileExists(d.to) || !str(d.text, 1, 300)) throw E(400, 'Comentario no válido');
      return { from: me, to: d.to, text: d.text.trim(), ts: now };
    case 'photos':
      if (old) throw E(403, 'Las fotos no se editan');
      if (!mine(d.owner) || typeof d.data !== 'string' || d.data.length > 420000 || !IMG_RE.test(d.data)) throw E(400, 'Foto no válida');
      if (Object.keys(docs).filter(p => p.startsWith('photos/') && docs[p].owner === me).length >= 300) throw E(400, 'Llegaste al máximo de 300 fotos');
      return { owner: me, data: d.data, cap: String(d.cap || '').slice(0, 80), ts: now };
    case 'blog':
      if (old) throw E(403, 'Las entradas no se editan');
      if (!mine(d.owner) || !str(d.title, 1, 80) || !str(d.text, 1, 2000)) throw E(400, 'Entrada no válida');
      return { owner: me, title: d.title.trim(), text: d.text.trim(), ts: now };
    case 'msgs': {
      if (old) throw E(403, 'Los mensajes no se editan');
      if (!mine(d.from) || !str(d.text, 1, 600)) throw E(400, 'Mensaje no válido');
      if (d.g) { const g = docs['groups/' + d.g]; if (!g || !g.members.includes(me)) throw E(403, 'No eres miembro de ese grupo'); return { from: me, g: d.g, text: d.text.trim(), ts: now }; }
      if (!profileExists(d.to) || d.to === me) throw E(400, 'Destinatario no válido');
      return { from: me, to: d.to, text: d.text.trim(), ts: now };
    }
    case 'groups': {
      if (!old) {
        if (!mine(d.owner) || !str(d.name, 1, 40)) throw E(400, 'Grupo no válido');
        return { name: d.name.trim(), owner: me, members: validMembers(d.members, me), ts: now };
      }
      if (mine(old.owner) || adm) {
        if (!str(d.name, 1, 40)) throw E(400, 'Nombre no válido');
        const members = validMembers(d.members); if (!members.includes(d.owner)) throw E(400, 'El administrador debe ser miembro');
        return { name: d.name.trim(), owner: d.owner, members, ts: old.ts };
      }
      if (old.members.includes(me) && Array.isArray(d.members) && d.members.every(x => old.members.includes(x)) && !d.members.includes(me) && d.members.length >= 1 && d.name === old.name && d.owner === old.owner)
        return { name: old.name, owner: old.owner, members: d.members, ts: old.ts };
      throw E(403, 'No tienes permiso para cambiar este grupo');
    }
  }
  throw E(403, 'No permitido');
}

/* ---------- Difusión en tiempo real ---------- */
const sessOf = c => { const s = docs['_sess/' + c.h]; return s && s.exp > Date.now() ? s : null; };
function send(c, ev) { try { c.res.write('data: ' + JSON.stringify(ev) + '\n\n'); } catch (e) {} }
function broadcast(ev) { const line = 'data: ' + JSON.stringify(ev) + '\n\n'; for (const c of clients) { try { c.res.write(line); } catch (e) {} } }
const groupMsgs = gid => Object.keys(docs).filter(p => p.startsWith('msgs/') && docs[p].g === gid);
function bcSet(path_, data, old) {
  const [coll, id] = path_.split('/');
  for (const c of clients) {
    const s = sessOf(c); if (!s) continue;
    if (coll === 'groups') {
      const was = !!(old && s.uid && old.members.includes(s.uid)), is = !!(s.uid && data.members.includes(s.uid));
      if (is) { send(c, { t: 'set', path: path_, data }); if (!was) groupMsgs(id).forEach(p => send(c, { t: 'set', path: p, data: docs[p] })); }
      else if (was) { send(c, { t: 'del', path: path_ }); groupMsgs(id).forEach(p => send(c, { t: 'del', path: p })); }
    } else if (canRead(s, coll, data)) send(c, { t: 'set', path: path_, data });
  }
}
function bcDel(path_, old) {
  const coll = path_.split('/')[0];
  for (const c of clients) { const s = sessOf(c); if (s && canRead(s, coll, old)) send(c, { t: 'del', path: path_ }); }
}
function commitSet(p, data) {
  const old = docs[p]; store.put(p, data);
  if (p.startsWith('profiles/')) { const uid = p.slice(9); if (old && old.name.toLowerCase() !== data.name.toLowerCase()) names.delete(old.name.toLowerCase()); names.set(data.name.toLowerCase(), uid); }
  bcSet(p, data, old);
}
function commitDel(p) {
  const old = docs[p]; if (!old) return;
  if (p.startsWith('groups/')) groupMsgs(p.slice(7)).forEach(m => { const o = docs[m]; store.del(m); bcDel(m, o); });
  store.del(p); bcDel(p, old);
}
function onlineList() { const s = new Set(); for (const c of clients) { const x = sessOf(c); if (x && x.uid && !x.admin) s.add(x.uid); } return [...s].sort(); }
let presT = null, lastPres = '';
function schedPres() { clearTimeout(presT); presT = setTimeout(() => { const o = onlineList(), k = o.join(','); if (k === lastPres) return; lastPres = k; broadcast({ t: 'pres', online: o }); }, 250); }
function touchSeen(uid) { if (uid && docs['profiles/' + uid]) commitSet('seen/' + uid, { ts: Date.now() }); }

/* ---------- Eliminar cuentas ---------- */
async function purge(uid) {
  for (const p of Object.keys(docs)) {
    const [coll] = p.split('/'), d = docs[p]; if (!d) continue;
    if (coll === 'comments' && (d.from === uid || d.to === uid)) commitDel(p);
    else if ((coll === 'photos' || coll === 'blog') && d.owner === uid) commitDel(p);
    else if (coll === 'msgs' && (d.from === uid || d.to === uid)) commitDel(p);
    else if (coll === 'groups' && d.members.includes(uid)) {
      const mem = d.members.filter(x => x !== uid);
      if (!mem.length) commitDel(p); else commitSet(p, Object.assign({}, d, { members: mem, owner: d.owner === uid ? mem[0] : d.owner }));
    } else if (coll === 'profiles' && p !== 'profiles/' + uid) {
      const u = Object.assign({}, d); let ch = false;
      for (const k of ['friends', 'favs', 'blocked']) if ((d[k] || []).includes(uid)) { u[k] = d[k].filter(x => x !== uid); ch = true; }
      if (ch) commitSet(p, u);
    }
  }
  const prof = docs['profiles/' + uid]; if (prof) names.delete(prof.name.toLowerCase());
  commitDel('profiles/' + uid); commitDel('seen/' + uid); store.del('_auth/' + uid);
  for (const p of Object.keys(docs)) if (p.startsWith('_sess/') && docs[p].uid === uid) { const s = docs[p]; if (s.admin) saveSess(p.slice(6), Object.assign({}, s, { uid: null })); else store.del(p); }
  for (const id of Object.keys(meta)) if (meta[id].owner === uid) await store.delBlob(id);
  for (const c of clients) { const s = sessOf(c); if (!s || (!s.uid && !s.admin)) { send(c, { t: 'bye' }); try { c.res.end(); } catch (e) {} } }
  schedPres();
}

/* ---------- Rutas ---------- */
const POST = {};
POST['/api/ping'] = async (req, res) => sendJson(req, res, 200, { ok: true });
POST['/api/register'] = async (req, res) => {
  const ip = ipOf(req);
  if (!hit('reg:' + ip, 8, 3600e3) || !hit('reg:all', 80, 3600e3)) throw E(429, 'Demasiados registros. Inténtalo más tarde.');
  const b = await jsonBody(req, 450000);
  if (INVITE && !safeEq(b.code || '', INVITE)) throw E(403, 'El código de invitación no es correcto');
  const name = typeof b.name === 'string' ? b.name.trim() : '', pw = typeof b.password === 'string' ? b.password : '';
  if (!NAME_RE.test(name)) throw E(400, 'Nombre no válido: 2 a 24 letras, números o . _ -');
  if (pw.length < 6 || pw.length > 100) throw E(400, 'La contraseña necesita entre 6 y 100 caracteres');
  if (names.has(name.toLowerCase())) throw E(409, 'Ese nombre ya está en uso');
  const uid = 'u' + rid(8), prof = cleanProfile(Object.assign({}, b.profile || {}, { name, friends: [], favs: [], blocked: [], gender: b.gender }), uid);
  await setPw(uid, pw);
  if (names.has(name.toLowerCase())) { store.del('_auth/' + uid); throw E(409, 'Ese nombre ya está en uso'); }
  commitSet('profiles/' + uid, prof); touchSeen(uid);
  const s = newSession(uid, false, true);
  sendJson(req, res, 200, { uid }, { 'Set-Cookie': cookieFor(req, s.tok, true) });
};
POST['/api/login'] = async (req, res) => {
  const b = await jsonBody(req), name = typeof b.name === 'string' ? b.name.trim() : '', pw = typeof b.password === 'string' ? b.password : '';
  const k = 'lg:' + name.toLowerCase();
  if (!hit('lgip:' + ipOf(req), 60, 900e3) || !hit(k, 10, 900e3)) throw E(429, 'Demasiados intentos. Espera unos minutos.');
  const uid = names.get(name.toLowerCase()), ok = uid ? await checkPw(uid, pw) : (await checkPw('x', pw), false);
  if (!ok) throw E(401, 'Nombre o contraseña incorrectos');
  const rem = !!b.remember, s = newSession(uid, false, rem); touchSeen(uid);
  sendJson(req, res, 200, { uid }, { 'Set-Cookie': cookieFor(req, s.tok, rem) });
};
POST['/api/logout'] = async (req, res) => {
  const s = getSess(req); if (s) { store.del('_sess/' + s.h); for (const c of clients) if (c.h === s.h) { try { c.res.end(); } catch (e) {} } }
  sendJson(req, res, 200, { ok: true }, { 'Set-Cookie': clearCookie(req) });
};
POST['/api/passwd'] = async (req, res) => {
  const s = getSess(req); if (!s || !s.uid) throw E(401, 'Inicia sesión');
  const b = await jsonBody(req);
  if (!hit('pw:' + s.uid, 10, 900e3)) throw E(429, 'Demasiados intentos');
  if (!(await checkPw(s.uid, String(b.old || '')))) throw E(403, 'La contraseña actual no es correcta');
  const n = String(b.new || ''); if (n.length < 6 || n.length > 100) throw E(400, 'La contraseña nueva necesita entre 6 y 100 caracteres');
  await setPw(s.uid, n); dropSessionsOf(s.uid, true); const k = newSession(s.uid, s.admin, s.remember); store.del('_sess/' + s.h);
  sendJson(req, res, 200, { ok: true }, { 'Set-Cookie': cookieFor(req, k.tok, s.remember) });
  for (const c of clients) if (c.h === s.h) c.h = k.h;
};
POST['/api/delete-account'] = async (req, res) => {
  const s = getSess(req); if (!s || !s.uid) throw E(401, 'Inicia sesión');
  const b = await jsonBody(req);
  if (!hit('del:' + s.uid, 6, 900e3)) throw E(429, 'Demasiados intentos');
  if (!(await checkPw(s.uid, String(b.password || '')))) throw E(403, 'Contraseña incorrecta');
  await purge(s.uid); store.del('_sess/' + s.h);
  sendJson(req, res, 200, { ok: true }, { 'Set-Cookie': clearCookie(req) });
};
POST['/api/admin/login'] = async (req, res) => {
  if (!ADMIN_PW) throw E(404, 'La administración no está activada');
  if (!hit('adm:' + ipOf(req), 8, 900e3) || !hit('adm:all', 40, 900e3)) throw E(429, 'Demasiados intentos. Espera unos minutos.');
  const b = await jsonBody(req);
  if (!safeEq(b.password || '', ADMIN_PW)) { await new Promise(r => setTimeout(r, 600)); throw E(401, 'Clave incorrecta'); }
  let s = getSess(req), hdr = {};
  if (s) saveSess(s.h, Object.assign({}, s, { admin: true })); else { const k = newSession(null, true, false); hdr = { 'Set-Cookie': cookieFor(req, k.tok, false) }; }
  sendJson(req, res, 200, { ok: true }, hdr);
};
const needAdmin = req => { const s = getSess(req); if (!s || !s.admin) throw E(403, 'Solo para la administradora'); return s; };
POST['/api/admin/enter'] = async (req, res) => {
  const s = needAdmin(req), b = await jsonBody(req);
  if (!profileExists(b.id)) throw E(404, 'Ese usuario no existe');
  saveSess(s.h, Object.assign({}, s, { uid: b.id })); sendJson(req, res, 200, { ok: true });
};
POST['/api/admin/reset'] = async (req, res) => {
  needAdmin(req); const b = await jsonBody(req);
  if (!profileExists(b.id)) throw E(404, 'Ese usuario no existe');
  const pw = String(b.password || ''); if (pw.length < 6 || pw.length > 100) throw E(400, 'La clave necesita entre 6 y 100 caracteres');
  await setPw(b.id, pw); dropSessionsOf(b.id, true); sendJson(req, res, 200, { ok: true });
};
POST['/api/admin/delete'] = async (req, res) => {
  needAdmin(req); const b = await jsonBody(req);
  if (!profileExists(b.id)) throw E(404, 'Ese usuario no existe');
  await purge(b.id); sendJson(req, res, 200, { ok: true });
};
POST['/api/admin/logout'] = async (req, res) => {
  const s = getSess(req); if (s) { store.del('_sess/' + s.h); for (const c of clients) if (c.h === s.h) { try { c.res.end(); } catch (e) {} } }
  sendJson(req, res, 200, { ok: true }, { 'Set-Cookie': clearCookie(req) });
};
POST['/api/write'] = async (req, res) => {
  const s = getSess(req); if (!s) throw E(401, 'Inicia sesión');
  if (!hit('wr:' + s.h, 240, 60e3)) throw E(429, 'Vas demasiado rápido. Espera un momento.');
  const b = await jsonBody(req, 450000);
  if (!['set', 'update', 'delete'].includes(b.op) || typeof b.path !== 'string') throw E(400, 'Solicitud no válida');
  const parts = b.path.split('/'); if (parts.length !== 2 || !ID_RE.test(parts[1])) throw E(400, 'Ruta no válida');
  const [coll, id] = parts, old = docs[b.path];
  const out = authorize(s, b.op, coll, id, old, b.data);
  if (b.op === 'delete') commitDel(b.path); else commitSet(b.path, out);
  sendJson(req, res, 200, { ok: true });
};
const SNIFF = [
  ['image/png', b => b[0] === 0x89 && b[1] === 0x50], ['image/jpeg', b => b[0] === 0xff && b[1] === 0xd8], ['image/gif', b => b.slice(0, 4).toString() === 'GIF8'],
  ['image/webp', b => b.slice(0, 4).toString() === 'RIFF' && b.slice(8, 12).toString() === 'WEBP'],
  ['audio/*', b => b.slice(0, 3).toString() === 'ID3' || (b[0] === 0xff && (b[1] & 0xe0) === 0xe0) || b.slice(0, 4).toString() === 'OggS' || b.slice(4, 8).toString() === 'ftyp' || (b.slice(0, 4).toString() === 'RIFF' && b.slice(8, 12).toString() === 'WAVE') || (b[0] === 0x1a && b[1] === 0x45) || b.slice(0, 4).toString() === 'fLaC']
];
POST['/api/upload'] = async (req, res) => {
  const s = getSess(req); if (!s || !s.uid) throw E(401, 'Inicia sesión');
  if (!hit('up:' + s.uid, 30, 3600e3)) throw E(429, 'Demasiadas subidas. Espera un rato.');
  const type = String(req.headers['content-type'] || '').split(';')[0].trim().toLowerCase();
  const isImg = /^image\/(png|jpe?g|gif|webp)$/.test(type), isAud = /^audio\/[a-z0-9.+-]+$/.test(type);
  if (!isImg && !isAud) throw E(415, 'Solo se permiten imágenes (png, jpg, gif, webp) y audio');
  const buf = await readBody(req, MAX_UPLOAD);
  if (buf.length < 16) throw E(400, 'El archivo está vacío');
  const okMagic = SNIFF.some(([t, f]) => (isAud ? t === 'audio/*' : t === (type === 'image/jpg' ? 'image/jpeg' : type)) && f(buf));
  if (!okMagic) throw E(415, 'El archivo no parece ser del tipo indicado');
  const used = Object.values(meta).filter(m => m.owner === s.uid).reduce((a, m) => a + m.size, 0);
  if (used + buf.length > MAX_USER_BLOBS) throw E(413, 'Superaste tu espacio de archivos (120 MB)');
  const id = rid(16); await store.putBlob(id, { type: isAud ? 'audio/' + type.slice(6) : type, owner: s.uid, size: buf.length, ts: Date.now() }, buf);
  sendJson(req, res, 200, { id, url: '/blob/' + id });
};
POST['/api/blob/remove'] = async (req, res) => {
  const s = getSess(req); if (!s) throw E(401, 'Inicia sesión'); const b = await jsonBody(req), m = meta[b.id];
  if (m && (m.owner === s.uid || s.admin)) await store.delBlob(b.id);
  sendJson(req, res, 200, { ok: true });
};
function apiMe(req, res) {
  const s = getSess(req), p = s && s.uid ? docs['profiles/' + s.uid] : null;
  sendJson(req, res, 200, { uid: p ? s.uid : null, admin: !!(s && s.admin), name: p ? p.name : null, adminEnabled: !!ADMIN_PW, invite: !!INVITE });
}
function apiStream(req, res) {
  const s = getSess(req); if (!s) { res.writeHead(401); return res.end(); }
  if (clients.size > 400) { res.writeHead(503); return res.end(); }
  res.writeHead(200, Object.assign({ 'Content-Type': 'text/event-stream', 'Cache-Control': 'no-store', Connection: 'keep-alive', 'X-Accel-Buffering': 'no' }, secHeaders(req)));
  res.write('retry: 3000\n\n');
  const c = { res, h: s.h }; clients.add(c);
  const dd = {}; for (const co of COLLS) dd[co] = [];
  for (const p of Object.keys(docs)) { const [co, id] = p.split('/'); if (dd[co] && canRead(s, co, docs[p])) dd[co].push([id, docs[p]]); }
  send(c, { t: 'init', docs: dd, online: onlineList() });
  schedPres();
  const hb = setInterval(() => { try { res.write(': hb\n\n'); } catch (e) {} }, 20000);
  req.on('close', () => {
    clearInterval(hb); clients.delete(c);
    const x = docs['_sess/' + c.h]; if (x && x.uid && !x.admin && !onlineList().includes(x.uid)) touchSeen(x.uid);
    schedPres();
  });
}
async function apiBlob(req, res, id) {
  const s = getSess(req); if (!s) throw E(401, 'Inicia sesión');
  if (!/^[0-9a-f]{32}$/.test(id)) throw E(404, 'No encontrado');
  const b = await store.getBlob(id); if (!b) throw E(404, 'No encontrado');
  const total = b.buf.length, h = Object.assign({ 'Content-Type': b.meta.type, 'Accept-Ranges': 'bytes', 'Cache-Control': 'private, max-age=86400', 'Content-Security-Policy': "sandbox; default-src 'none'" }, { 'X-Content-Type-Options': 'nosniff' });
  const m = /^bytes=(\d*)-(\d*)$/.exec(req.headers.range || '');
  if (m && (m[1] || m[2])) {
    let a = m[1] ? +m[1] : total - +m[2], z = m[1] && m[2] ? +m[2] : total - 1;
    if (a > z || a >= total) { res.writeHead(416, { 'Content-Range': 'bytes */' + total }); return res.end(); }
    z = Math.min(z, total - 1);
    res.writeHead(206, Object.assign(h, { 'Content-Range': `bytes ${a}-${z}/${total}`, 'Content-Length': z - a + 1 })); return res.end(b.buf.subarray(a, z + 1));
  }
  res.writeHead(200, Object.assign(h, { 'Content-Length': total })); res.end(b.buf);
}
let indexHtml = null;
function serveIndex(req, res) {
  if (!indexHtml) indexHtml = fs.readFileSync(INDEX);
  res.writeHead(200, Object.assign({ 'Content-Type': 'text/html; charset=utf-8', 'Cache-Control': 'no-cache' }, secHeaders(req))); res.end(indexHtml);
}
async function route(req, res) {
  const p = new URL(req.url, 'http://x').pathname;
  if (req.method === 'GET') {
    if (p === '/' || p === '/index.html') return serveIndex(req, res);
    if (p === '/healthz') { res.writeHead(200, { 'Content-Type': 'text/plain' }); return res.end('ok'); }
    if (p === '/favicon.ico') { res.writeHead(204); return res.end(); }
    if (p === '/api/me') return apiMe(req, res);
    if (p === '/api/stream') return apiStream(req, res);
    if (p.startsWith('/blob/')) return apiBlob(req, res, p.slice(6));
  } else if (req.method === 'POST' && p.startsWith('/api/')) {
    csrf(req); const fn = POST[p]; if (!fn) throw E(404, 'No existe'); return fn(req, res);
  }
  throw E(404, 'No encontrado');
}
const server = http.createServer(async (req, res) => {
  try { await route(req, res); }
  catch (e) {
    if (res.headersSent) { try { res.end(); } catch (x) {} return; }
    const st = e.status || 500; if (st === 500) console.error(e);
    sendJson(req, res, st, { error: st === 500 ? 'Error del servidor' : e.message });
  }
});
server.keepAliveTimeout = 65000;

async function main() {
  store = DB_URL ? new PgStore(DB_URL) : new FileStore(DATA_DIR);
  await store.init(); docs = store.docs; meta = store.meta;
  for (const p of Object.keys(docs)) if (p.startsWith('profiles/')) names.set(docs[p].name.toLowerCase(), p.slice(9));
  cleanSessions(); setInterval(cleanSessions, 3600e3).unref();
  if (!DB_URL && process.env.RENDER) console.warn('⚠ Sin DATABASE_URL en Render: los datos se perderán al reiniciar. Conecta una base de datos Postgres.');
  if (!ADMIN_PW) console.warn('ℹ ADMIN_PASSWORD no está definida: el modo administradora está desactivado.');
  server.listen(PORT, () => console.log(`MySpace en línea escuchando en el puerto ${PORT} (${DB_URL ? 'Postgres' : 'archivos en ' + DATA_DIR})`));
  const stop = async () => { try { server.close(); await store.close(); } catch (e) {} process.exit(0); };
  process.on('SIGTERM', stop); process.on('SIGINT', stop);
}
main().catch(e => { console.error('No se pudo iniciar:', e); process.exit(1); });
