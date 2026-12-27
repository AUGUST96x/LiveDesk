// LiveDesk server — real TikTok LIVE data for one creator at a time.
// Node 20+. One process, one socket per creator, JSON snapshot for the page.
//
// Data path:
//   1. TikTok's public room endpoint tells us whether the creator is live and carries
//      the room numbers (viewers, likes, comments, start time).
//   2. The LIVE socket (via tiktok-live-connector) carries the event stream:
//      gifts, chat, joins, follows, and live viewer-count updates.
//   The socket is only opened once step 1 says the creator is actually live, because the
//   connector can report "connected" for a room that is not streaming.

import http from 'node:http';
import { readFile } from 'node:fs/promises';
import { TikTokLiveConnection, SignConfig } from 'tiktok-live-connector';

const PORT = Number(process.env.PORT || 7860);
const HTML_URL = new URL('./index.html', import.meta.url);

const UA = 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36';
const IDLE_DISCONNECT_MS = 90 * 1000;   // drop the socket when nobody is looking
const RECONNECT_MIN_MS = 3 * 1000;      // first retry after a drop
const RECONNECT_MAX_MS = 60 * 1000;     // cap for the exponential backoff
const KEEP_SNAPSHOT_MS = 30 * 60 * 1000;
const TICK_MS = 8 * 1000;               // housekeeping + room refresh
const SAMPLE_MS = 10 * 1000;
const MAX_SERIES = 360;
const MAX_EVENTS = 30;
const MAX_SESSIONS = 12;
const DIAMOND_USD = 0.005;       // what the creator is paid per diamond
const COIN_USD = 0.01;           // what a fan pays per coin: 30,000 coins = $300
const CREATOR_SHARE = 0.5;       // TikTok keeps half: 30,000 coins -> creator receives $150

let html = null;
const sessions = new Map();

// giftId -> { name, diamonds }. TikTok's public gift catalog, fetched once per process.
const giftCatalog = new Map();
let giftCatalogAt = 0;

function log(...a) { console.log(new Date().toISOString(), ...a); }

// Euler Stream signing key, when the deployment has one. Set once at module load, so it is
// in place before the first TikTokLiveConnection is ever constructed. Unset means the library
// runs exactly as it does without a key: no warning, no behaviour change.
// The key is never logged, printed or written anywhere, not even partly.
const EULER_API_KEY = String(process.env.EULER_API_KEY || '').trim();
if (EULER_API_KEY) {
  try {
    SignConfig.apiKey = EULER_API_KEY;
    log('Euler Stream signing key applied');
  } catch (e) {
    log('Euler Stream signing key could not be applied:', (e && e.message) || 'unknown error');
  }
}

function normHandle(raw) {
  if (raw == null) return null;
  let s = String(raw).trim();
  const m = s.match(/tiktok\.com\/@?([A-Za-z0-9_.]+)/i);
  if (m) s = m[1];
  s = s.replace(/^@+/, '').replace(/[^A-Za-z0-9_.]/g, '');
  if (s.length < 2 || s.length > 30) return null;
  return s;
}

// Walk an object for the first usable value under any of these key names.
// Keeps us working when TikTok reshuffles the room payload.
function deepFind(obj, names, maxDepth = 6) {
  const want = new Set(names);
  let found = null;
  const seen = new Set();
  (function walk(node, depth) {
    if (found !== null || depth > maxDepth || node == null || typeof node !== 'object') return;
    if (seen.has(node)) return;
    seen.add(node);
    if (Array.isArray(node)) {
      for (const v of node) walk(v, depth + 1);
      return;
    }
    for (const [k, v] of Object.entries(node)) {
      if (want.has(k) && v !== null && v !== undefined && v !== '' && typeof v !== 'object') {
        if (found === null) found = v;
      }
    }
    if (found !== null) return;
    for (const v of Object.values(node)) {
      if (v && typeof v === 'object') walk(v, depth + 1);
      if (found !== null) return;
    }
  })(obj, 0);
  return found;
}

function toNum(v) {
  if (v === null || v === undefined) return null;
  const n = Number(v);
  return Number.isFinite(n) ? n : null;
}

function newSession(handle) {
  return {
    handle,
    conn: null,
    state: 'connecting',
    mode: 'basic',
    error: null,
    profile: { name: null, followers: null, avatar: null },
    room: { id: null, title: null, startedAt: null },
    viewers: null,
    peak: 0,
    peakAt: null,
    likes: 0,
    comments: 0,
    shares: 0,
    follows: 0,
    diamonds: 0,
    gifts: 0,
    gifters: new Map(),
    ownerId: null,
    battle: null,
    battleNames: {},
    battleSeen: 0,
    series: [],
    events: [],
    firstSeen: Date.now(),
    lastPoll: Date.now(),
    updatedAt: 0,
    lastCheck: 0,
    lastConnect: 0,
    lastJoinEvent: 0,
    socketEvents: 0,
    lastSocketEvent: 0,
    probed: false,
    unknownGifts: 0,
    combo: new Map(),
    connecting: false,
    connAttempts: 0,
    nextConnectAt: 0,
    pausedAt: null,
    feedSince: 0,
    raw: null,
  };
}

// ---- room check (unsigned public endpoint) -------------------------------------------

async function checkRoom(s) {
  s.lastCheck = Date.now();
  let d;
  try {
    const url = 'https://www.tiktok.com/api-live/user/room/?aid=1988&uniqueId=' + encodeURIComponent(s.handle) + '&sourceType=54';
    const r = await fetch(url, {
      headers: {
        'User-Agent': UA,
        'Accept': 'application/json',
        'Referer': 'https://www.tiktok.com/',
        'Accept-Language': 'en-US,en;q=0.9',
      },
    });
    if (!r.ok) { s.error = 'TikTok answered ' + r.status; return; }
    d = await r.json();
  } catch (e) {
    s.error = 'room check failed: ' + (e && e.message);
    return;
  }

  if (!d || !d.data) { s.state = 'notfound'; s.updatedAt = Date.now(); return; }
  s.raw = d.data;
  absorb(s, d.data);

  const status = toNum(deepFind(d.data.liveRoom || {}, ['status'])) ?? toNum(deepFind(d.data, ['status']));
  const wasLive = s.state === 'live';
  const socketFresh = s.conn && Date.now() - (s.lastSocketEvent || 0) < 120000;
  if (status === 2) {
    s.state = 'live';
    // keep a socket error visible: the room endpoint answering does not explain why the
    // event feed is down, and wiping it here hid the reason every 8 seconds.
    if (s.error && !/^socket:/.test(s.error)) s.error = null;
  } else if (!socketFresh) {
    s.state = 'offline';
    s.error = null;
  }
  if (wasLive && s.state !== 'live' && s.conn) dropSocket(s, true);
  s.updatedAt = Date.now();
  pushSample(s);
}

function absorb(s, data) {
  const user = data.user || data.owner || (data.room && data.room.owner) || {};
  if (user.nickname) s.profile.name = user.nickname;
  if (user.id) s.ownerId = String(user.id);
  const foll = toNum(user.followInfo && user.followInfo.followerCount) ?? toNum(data.stats && data.stats.followerCount);
  if (foll !== null && foll > 0) s.profile.followers = foll;
  const av = user.avatarThumb || user.avatarMedium || user.avatarLarge;
  if (av) s.profile.avatar = (Array.isArray(av.urlList) && av.urlList[0]) || av.url || null;

  const live = data.liveRoom || {};
  if (live.title) s.room.title = String(live.title);
  if (live.roomId) s.room.id = String(live.roomId);
  if (data.user && data.user.roomId && !s.room.id) s.room.id = String(data.user.roomId);

  const start = toNum(live.startTime) ?? toNum(data.startTime);
  if (start && start > 1000000000) s.room.startedAt = start * 1000;

  const viewers = toNum(deepFind(live.liveRoomStats || live, ['userCount', 'viewerCount', 'totalUser']))
    ?? toNum(deepFind(data.stats || {}, ['totalUser', 'userCount', 'viewerCount']));
  if (viewers !== null && viewers >= 0) s.viewers = viewers;

  const likes = toNum(deepFind(data.stats || {}, ['likeCount', 'totalLikeCount']));
  if (likes !== null) s.likes = Math.max(s.likes, likes);

  const comments = toNum(deepFind(data.stats || {}, ['commentCount']));
  if (comments !== null) s.comments = Math.max(s.comments, comments);

  const shares = toNum(deepFind(data.stats || {}, ['shareCount']));
  if (shares !== null) s.shares = Math.max(s.shares, shares);

  const diamonds = toNum(deepFind(data.stats || {}, ['diamondCount', 'totalDiamondCount']));
  if (diamonds !== null) s.diamonds = Math.max(s.diamonds, diamonds);

  const gifters = toNum(deepFind(data.stats || {}, ['giftUVCount', 'gifterCount']));
  if (gifters !== null && s.gifters.size === 0) s.reportedGifters = gifters;
}

function pushSample(s) {
  const v = s.viewers;
  if (v === null || v === undefined) return;
  const now = Date.now();
  const last = s.series[s.series.length - 1];
  if (last && now - last.t < SAMPLE_MS * 0.8) return;
  s.series.push({ t: now, v });
  if (s.series.length > MAX_SERIES) s.series.shift();
  if (v > s.peak) { s.peak = v; s.peakAt = now; }
}

function pushEvent(s, ev) {
  s.updatedAt = Date.now();
  s.events.unshift(ev);
  if (s.events.length > MAX_EVENTS) s.events.pop();
}

// ---- socket ---------------------------------------------------------------------------

function listen(conn, ev, fn) {
  try { conn.on(ev, fn); } catch (e) { log('listener failed', ev, e && e.message); }
}

function userOf(m) {
  const u = (m && m.user) || {};
  const name = u.nickname || u.displayId || u.uniqueId || 'someone';
  const key = u.uniqueId || u.displayId || u.id || name;
  // TikTok ships the account's own gifter level in payGrade (level, name, score,
  // upgradeNeedConsume) and the fan club level in fansClub.data.level. Pass them
  // through untouched: no level is ever derived from diamonds.
  const pg = (u.payGrade && typeof u.payGrade === 'object') ? u.payGrade : {};
  const fc = (u.fansClub && u.fansClub.data) ? u.fansClub.data : null;
  return {
    name,
    key,
    level: Number(pg.level) || 0,
    levelName: pg.name || '',
    score: Number(pg.score) || 0,
    upgradeNeed: Number(pg.upgradeNeedConsume) || 0,
    fansClub: fc ? (Number(fc.level) || 0) : 0,
  };
}

function onGift(s, m) {
  s.socketEvents += 1; s.lastSocketEvent = Date.now();
  const g = m.gift || {};
  const ext = m.extendedGiftInfo || {};
  const u = userOf(m);
  const repeat = toNum(m.repeatCount) || 1;

  // TikTok re-sends a combo as it grows (repeatCount 1, 2, 3 ...). Count only the new units.
  const comboKey = String(m.groupId || (u.key + ':' + (m.giftId || '')));
  const prev = s.combo.get(comboKey) || 0;
  const units = repeat > prev ? repeat - prev : 0;
  s.combo.set(comboKey, Math.max(prev, repeat));
  if (s.combo.size > 400) s.combo.clear();
  if (!units) return;

  const known = giftCatalog.get(String(m.giftId || g.id || ''));
  const per = toNum(g.diamondCount) ?? toNum(ext.diamond_count) ?? toNum(ext.diamondCount)
    ?? toNum(m.diamondCount) ?? (known ? known.diamonds : 0);
  const total = per * units;
  const giftName = g.name || ext.name || m.giftName || (known && known.name) || ('Gift ' + (m.giftId || ''));
  if (!per) s.unknownGifts += units;

  s.diamonds += total;
  s.gifts += units;
  if (u.key) {
    const cur = s.gifters.get(u.key) || { name: u.name, diamonds: 0, count: 0, top: '', level: 0, levelName: '', score: 0, upgradeNeed: 0, fansClub: 0 };
    cur.diamonds += total;
    cur.count += 1;
    cur.name = u.name || cur.name;
    cur.top = (units > 1 ? units + '\u00d7 ' : '') + giftName;
    if (u.level) { cur.level = u.level; cur.levelName = u.levelName; }
    if (u.score) cur.score = u.score;
    if (u.upgradeNeed) cur.upgradeNeed = u.upgradeNeed;
    if (u.fansClub) cur.fansClub = u.fansClub;
    s.gifters.set(u.key, cur);
  }
  pushEvent(s, {
    t: Date.now(),
    type: 'gift',
    user: u.name,
    level: u.level || 0,
    fansClub: u.fansClub || 0,
    label: ' sent ' + (units > 1 ? units + '\u00d7 ' : '') + giftName,
    diamonds: total,
  });
}

function onChat(s, m) {
  s.socketEvents += 1; s.lastSocketEvent = Date.now();
  s.comments += 1;
  const u = userOf(m);
  const text = String(m.content || '').slice(0, 140);
  if (!text) return;
  pushEvent(s, { t: Date.now(), type: 'chat', user: u.name, level: u.level || 0, fansClub: u.fansClub || 0, label: ': ' + text, diamonds: 0 });
}

function onLike(s, m) {
  s.socketEvents += 1; s.lastSocketEvent = Date.now(); s.updatedAt = Date.now();
  const total = toNum(m.total);
  if (total !== null) s.likes = Math.max(s.likes, total);
  else s.likes += toNum(m.count) || 0;
}

function onMember(s, m) {
  s.socketEvents += 1; s.lastSocketEvent = Date.now();
  const action = toNum(m.action);
  if (action !== null && action !== 1) return;
  const now = Date.now();
  if (now - s.lastJoinEvent < 8000) return;
  s.lastJoinEvent = now;
  const u = userOf(m);
  pushEvent(s, { t: now, type: 'join', user: u.name, label: ' joined the room', diamonds: 0 });
}

function onSocial(s, m) {
  s.socketEvents += 1; s.lastSocketEvent = Date.now();
  const follows = toNum(m.followCount) || 0;
  const shares = toNum(m.shareCount) || 0;
  if (shares > 0) s.shares += shares;
  const u = userOf(m);
  if (shares > 0 && follows === 0) {
    pushEvent(s, { t: Date.now(), type: 'join', user: u.name, label: ' shared the live', diamonds: 0 });
    return;
  }
  if (follows > 0) {
    s.follows += 1;
    pushEvent(s, { t: Date.now(), type: 'follow', user: u.name, label: ' started following', diamonds: 0 });
  }
}

function onRoomUser(s, m) {
  s.socketEvents += 1; s.lastSocketEvent = Date.now();
  const v = toNum(m.total) ?? toNum(m.totalUser);
  if (v !== null && v >= 0) {
    s.viewers = v;
    pushSample(s);
    s.updatedAt = Date.now();
  }
}

// ---- PK battle -----------------------------------------------------------------------

function avatarOf(img) {
  if (!img) return null;
  if (Array.isArray(img.urlList) && img.urlList.length) return img.urlList[0];
  return img.url || null;
}

function ensureBattle(s, id) {
  if (!id) return null;
  if (!s.battle || s.battle.id !== id) {
    s.battle = { id, status: 1, startedAt: null, endsAt: null, durationSec: null, sides: [], winnerId: null, finishedAt: null, updatedAt: Date.now() };
  }
  s.battleSeen = Date.now();
  s.battle.updatedAt = Date.now();
  return s.battle;
}

function battleSide(s, hostId) {
  if (!s.battle || !hostId) return null;
  let side = s.battle.sides.find((x) => x.hostId === hostId);
  if (!side) {
    side = { hostId, name: s.battleNames[hostId] || null, avatar: null, score: null, donors: [] };
    s.battle.sides.push(side);
  }
  return side;
}

function applyBattleSettings(s, bs) {
  if (!bs || !s.battle) return;
  const start = toNum(bs.startTimeMs);
  if (start && start > 1000000000) s.battle.startedAt = start;
  const dur = toNum(bs.duration);
  if (dur && dur > 0) s.battle.durationSec = dur;
  const end = toNum(bs.endTimeMs);
  if (end && end > 1000000000) s.battle.endsAt = end;
  const st = toNum(bs.status);
  if (st !== null) s.battle.status = st;
}

// linkMicBattle carries the two hosts (anchorsInfo) and, when a round ends, the result.
function onBattle(s, m) {
  s.socketEvents += 1; s.lastSocketEvent = Date.now();
  const bs = m.battleSettings || {};
  const b = ensureBattle(s, String(m.battleId || bs.battleId || ''));
  if (!b) return;
  const anchors = Array.isArray(m.anchorsInfo) ? m.anchorsInfo : [];
  for (const a of anchors) {
    if (!a || !a.key) continue;
    const side = battleSide(s, String(a.key));
    const u = a.value && a.value.user;
    if (side && u) {
      if (u.nickName) { side.name = u.nickName; s.battleNames[side.hostId] = u.nickName; }
      const av = avatarOf(u.avatarThumb);
      if (av) side.avatar = av;
    }
  }
  applyBattleSettings(s, bs);
  const result = m.battleResult || {};
  for (const [hid, r] of Object.entries(result)) {
    const side = battleSide(s, String(hid));
    if (!side) continue;
    const sc = toNum(r && r.score);
    if (sc !== null) side.score = sc;
    if (r && toNum(r.result) === 1) b.winnerId = String(hid);
  }
  if (b.status >= 2) {
    b.finishedAt = b.finishedAt || Date.now();
    finishBattleEvent(s, b);
  }
}

// linkMicArmies carries the running score, roughly once a second while a round runs.
function onArmies(s, m) {
  s.socketEvents += 1; s.lastSocketEvent = Date.now();
  const bs = m.battleSettings || {};
  const b = ensureBattle(s, String(m.battleId || bs.battleId || ''));
  if (!b) return;
  applyBattleSettings(s, bs);
  const armies = m.armies || {};
  for (const [hid, a] of Object.entries(armies)) {
    if (!a) continue;
    const side = battleSide(s, String(hid));
    if (!side) continue;
    const sc = toNum(a.hostscore);
    if (sc !== null) side.score = sc;
    const list = Array.isArray(a.userArmies) ? a.userArmies : [];
    side.donors = list
      .map((u) => ({ name: u.nickname || 'someone', score: toNum(u.score) || 0 }))
      .sort((x, y) => y.score - x.score)
      .slice(0, 3);
  }
}

function onBattleTask(s, m) {
  s.socketEvents += 1; s.lastSocketEvent = Date.now();
  ensureBattle(s, String(m.battleId || ''));
}

function finishBattleEvent(s, b) {
  if (!b || b.logged) return;
  const sides = b.sides.filter((x) => x.score !== null);
  if (sides.length < 2) return;
  b.logged = true;
  const mine = s.ownerId ? sides.find((x) => x.hostId === s.ownerId) : null;
  const other = mine ? sides.find((x) => x.hostId !== s.ownerId) : sides[1];
  const label = (mine ? (b.winnerId === mine.hostId ? ' won the PK vs ' : ' lost the PK vs ') : ' PK vs ')
    + (other && other.name ? other.name : 'opponent')
    + ' · ' + (mine ? mine.score : sides[0].score) + '–' + (other ? other.score : sides[1].score);
  pushEvent(s, { t: Date.now(), type: 'pk', user: mine && mine.name ? mine.name : s.profile.name || s.handle, label, diamonds: 0 });
}

function battleSnapshot(s) {
  const b = s.battle;
  if (!b) return null;
  const now = Date.now();
  const endsAt = b.endsAt || (b.startedAt && b.durationSec ? b.startedAt + b.durationSec * 1000 : null);
  let live = b.status < 2;
  if (endsAt && now > endsAt + 20000) live = false;
  if (!live && b.finishedAt && now - b.finishedAt > 120000) return null;
  if (!live && !b.finishedAt) b.finishedAt = now;
  const sides = b.sides
    .filter((x) => x.score !== null || x.name)
    .map((x) => ({
      hostId: x.hostId,
      name: x.name,
      avatar: x.avatar,
      score: x.score,
      isCreator: !!(s.ownerId && x.hostId === s.ownerId),
      donors: x.donors || [],
    }));
  if (sides.length === 0) return null;
  sides.sort((x, y) => (y.isCreator ? 1 : 0) - (x.isCreator ? 1 : 0) || (y.score || 0) - (x.score || 0));
  const total = sides.reduce((a, x) => a + (x.score || 0), 0);
  return {
    id: b.id,
    live,
    status: b.status,
    startedAt: b.startedAt,
    endsAt,
    durationSec: b.durationSec,
    winnerId: b.winnerId,
    updatedAt: b.updatedAt,
    totalScore: total,
    sides: sides.map((x) => ({ ...x, share: total > 0 ? (x.score || 0) / total : 0 })),
  };
}

function supportersSnapshot(s) {
  const list = [...s.gifters.values()].sort((a, b) => b.diamonds - a.diamonds);
  return {
    total: list.length,
    diamonds: s.diamonds,
    fansPaid: s.diamonds * COIN_USD,
    creatorNet: s.diamonds * DIAMOND_USD,
    truncated: list.length > 300,
    rows: list.slice(0, 300).map((g) => ({
      name: g.name,
      diamonds: g.diamonds,
      count: g.count,
      top: g.top,
      level: g.level || 0,
      levelName: g.levelName || '',
      score: g.score || 0,
      upgradeNeed: g.upgradeNeed || 0,
      fansClub: g.fansClub || 0,
      fansPaid: g.diamonds * COIN_USD,
      creatorNet: g.diamonds * DIAMOND_USD,
    })),
  };
}

// Bounded exponential backoff: 3s, 6s, 12s, 24s, 48s, then 60s.
function scheduleReconnect(s, why) {
  s.connAttempts = Math.min((s.connAttempts || 0) + 1, 6);
  const base = Math.min(RECONNECT_MAX_MS, RECONNECT_MIN_MS * Math.pow(2, s.connAttempts - 1));
  s.nextConnectAt = Date.now() + base + Math.floor(Math.random() * 800);
  if (s.state === 'live' && !s.pausedAt) {
    s.pausedAt = Date.now();
    log(s.handle, 'live feed paused', why || '');
  }
}

async function dropSocket(s, keepSnapshot) {
  const c = s.conn;
  s.conn = null;
  s.mode = 'basic';
  if (!keepSnapshot) s.state = 'connecting';
  if (c) {
    try {
      await Promise.race([c.disconnect(), new Promise((r) => setTimeout(r, 4000))]);
    } catch (e) {}
  }
}

async function loadGiftCatalog(conn) {
  if (Date.now() - giftCatalogAt < 10 * 60 * 1000 && giftCatalog.size) return;
  try {
    const g = await conn.fetchAvailableGifts();
    const list = Array.isArray(g) ? g : [];
    for (const it of list) {
      const id = String(it.id || it.giftId || '');
      if (!id) continue;
      giftCatalog.set(id, { name: it.name || it.giftName || '', diamonds: toNum(it.diamond_count ?? it.diamondCount) || 0 });
    }
    giftCatalogAt = Date.now();
    log('gift catalog', giftCatalog.size);
  } catch (e) {
    log('gift catalog failed', (e && e.message || '').slice(0, 120));
  }
}

async function connectSocket(s) {
  if (s.connecting || s.conn) return;
  s.connecting = true;
  s.lastConnect = Date.now();
  const conn = new TikTokLiveConnection(s.handle, {
    fetchRoomInfoOnConnect: false,
    processInitialData: true,
    enableExtendedGiftInfo: false,
  });
  s.conn = conn;

  listen(conn, 'gift', (m) => onGift(s, m));
  listen(conn, 'chat', (m) => onChat(s, m));
  listen(conn, 'like', (m) => onLike(s, m));
  listen(conn, 'member', (m) => onMember(s, m));
  listen(conn, 'social', (m) => onSocial(s, m));
  listen(conn, 'roomUser', (m) => onRoomUser(s, m));
  listen(conn, 'linkMicBattle', (m) => onBattle(s, m));
  listen(conn, 'linkMicArmies', (m) => onArmies(s, m));
  listen(conn, 'linkMicBattleTask', (m) => onBattleTask(s, m));
  listen(conn, 'linkMicBattlePunishFinish', (m) => onBattleTask(s, m));
  listen(conn, 'streamEnd', () => { log(s.handle, 'stream ended'); s.state = 'offline'; s.pausedAt = null; dropSocket(s, true); });
  listen(conn, 'disconnected', () => {
    if (s.conn === conn) {
      s.conn = null;
      s.mode = 'basic';
      if (s.state === 'live') scheduleReconnect(s, 'socket closed');
    }
  });
  listen(conn, 'error', (e) => { s.error = (e && e.message) ? String(e.message).slice(0, 160) : null; });

  try {
    await conn.connect();
    s.mode = 'full';
    s.error = null;
    s.lastSocketEvent = Date.now();
    s.connAttempts = 0;
    s.nextConnectAt = 0;
    if (s.pausedAt) log(s.handle, 'live feed resumed after ' + Math.round((Date.now() - s.pausedAt) / 1000) + 's');
    s.pausedAt = null;
    s.feedSince = Date.now();
    log(s.handle, 'socket open');
    loadGiftCatalog(conn);
  } catch (e) {
    const msg = String((e && e.message) || e);
    log(s.handle, 'socket failed', (e && e.name) || '', msg.slice(0, 160));
    s.error = 'socket: ' + msg.slice(0, 140);
    try { await conn.disconnect(); } catch (err) {}
    if (s.conn === conn) s.conn = null;
    s.mode = 'basic';
    if (/rate.?limit/i.test(msg)) s.lastConnect = Date.now() + 60 * 1000;
    scheduleReconnect(s, 'connect failed');
    // the sign server sends retry-after; waiting that long stops the retries from burning
    // the same quota that is already exhausted.
    const wait = Number(e && e.retryAfter);
    if (Number.isFinite(wait) && wait > 0) s.nextConnectAt = Date.now() + Math.min(wait, 15 * 60 * 1000);
  } finally {
    s.connecting = false;
    s.updatedAt = Date.now();
  }
}

// ---- session loop ---------------------------------------------------------------------

async function tick(s) {
  const now = Date.now();
  const idle = now - s.lastPoll;

  if (idle > IDLE_DISCONNECT_MS && s.conn) {
    log('idle disconnect', s.handle);
    await dropSocket(s, true);
  }

  if (now - s.lastCheck > TICK_MS) await checkRoom(s);

  if (s.state === 'live' && !s.conn && !s.connecting && now >= (s.nextConnectAt || 0)) {
    await connectSocket(s);
  }

  // The public room endpoint sometimes reports a live creator as offline. Ask the socket
  // once per session: if it connects, the creator is live and the endpoint was stale.
  if (s.state !== 'live' && !s.conn && !s.connecting && !s.probed && now - s.firstSeen > 4000) {
    s.probed = true;
    const before = s.error;
    await connectSocket(s);
    if (s.conn) { s.state = 'live'; s.error = null; } else { s.error = before; }
  }
  if (s.state !== 'live' && s.conn) await dropSocket(s, true);
}

setInterval(() => {
  for (const s of sessions.values()) {
    tick(s).catch((e) => log('tick error', s.handle, e && e.message));
  }
  const now = Date.now();
  for (const [h, s] of sessions) {
    if (now - s.lastPoll > KEEP_SNAPSHOT_MS && !s.conn) sessions.delete(h);
  }
  if (sessions.size > MAX_SESSIONS) {
    const list = [...sessions.values()].sort((a, b) => a.lastPoll - b.lastPoll);
    while (sessions.size > MAX_SESSIONS) {
      const victim = list.shift();
      if (!victim) break;
      dropSocket(victim, true);
      sessions.delete(victim.handle);
      log('evicted', victim.handle);
    }
  }
}, TICK_MS).unref();

function snapshot(s) {
  const now = Date.now();
  const gifters = [...s.gifters.values()].sort((a, b) => b.diamonds - a.diamonds);
  const durationMs = s.room.startedAt ? now - s.room.startedAt : (s.state === 'live' ? now - s.firstSeen : null);
  return {
    handle: s.handle,
    state: s.state,
    mode: s.mode,
    error: s.error,
    updatedAt: s.updatedAt || now,
    // socket false while the room is live means the event feed is down: the page must
    // show the gift and comment numbers as frozen, never as current.
    feed: {
      socket: !!s.conn,
      pausedAt: s.pausedAt || null,
      pausedForMs: s.pausedAt ? now - s.pausedAt : null,
      lastEventAt: s.lastSocketEvent || null,
      since: s.feedSince || null,
      attempts: s.connAttempts || 0,
      nextRetryAt: s.nextConnectAt || null,
    },
    profile: { name: s.profile.name, avatar: s.profile.avatar, followers: s.profile.followers },
    room: { id: s.room.id, title: s.room.title, startedAt: s.room.startedAt },
    metrics: {
      viewers: s.viewers,
      peak: s.peak,
      peakAt: s.peakAt,
      likes: s.likes,
      comments: s.comments,
      shares: s.shares,
      follows: s.follows,
      diamonds: (s.gifts > 0 && s.unknownGifts === s.gifts) ? null : s.diamonds,
      gifts: s.gifts,
      gifters: Math.max(s.gifters.size, toNum(s.reportedGifters) || 0),
      topGifter: gifters.length ? gifters[0].name : null,
      durationMs: durationMs && durationMs > 0 ? durationMs : null,
      earnings: (s.gifts > 0 && s.unknownGifts === s.gifts) ? null : s.diamonds * DIAMOND_USD,
      fansPaid: (s.gifts > 0 && s.unknownGifts === s.gifts) ? null : s.diamonds * COIN_USD,
      creatorNet: (s.gifts > 0 && s.unknownGifts === s.gifts) ? null : s.diamonds * DIAMOND_USD,
    },
    money: { coinUsd: COIN_USD, diamondUsd: DIAMOND_USD, creatorShare: CREATOR_SHARE },
    supporters: supportersSnapshot(s),
    battle: battleSnapshot(s),
    battleSeenAt: s.battleSeen || null,
    series: s.series.slice(-MAX_SERIES),
    events: s.events.slice(0, 6),
    topGifters: gifters.slice(0, 5),
  };
}

function send(res, code, body, type) {
  res.writeHead(code, {
    'Content-Type': type || 'text/plain; charset=utf-8',
    'Cache-Control': 'no-store',
    'Access-Control-Allow-Origin': '*',
  });
  res.end(body);
}

const server = http.createServer(async (req, res) => {
  const u = new URL(req.url, 'http://' + (req.headers.host || 'localhost'));
  const path = u.pathname;

  if (path === '/api/health') {
    return send(res, 200, JSON.stringify({ ok: true, sessions: sessions.size, uptime: Math.round(process.uptime()) }), 'application/json');
  }

  if (path === '/api/debug') {
    const h = normHandle(u.searchParams.get('handle'));
    const s = h ? sessions.get(h) : null;
    return send(res, 200, JSON.stringify({
      handle: h,
      state: s && s.state,
      mode: s && s.mode,
      socket: !!(s && s.conn),
      socketEvents: s && s.socketEvents,
      pausedAt: s && s.pausedAt,
      pausedForMs: s && s.pausedAt ? Date.now() - s.pausedAt : null,
      attempts: s && s.connAttempts,
      nextRetryAt: s && s.nextConnectAt,
      lastEventAt: s && s.lastSocketEvent,
      error: s && s.error,
      room: s && s.raw,
    }, null, 1), 'application/json');
  }

  if (path === '/api/live') {
    const h = normHandle(u.searchParams.get('handle'));
    if (!h) return send(res, 400, JSON.stringify({ error: 'bad handle' }), 'application/json');

    let s = sessions.get(h);
    if (!s) {
      s = newSession(h);
      sessions.set(h, s);
      log('new session', h);
      await checkRoom(s);
    }
    s.lastPoll = Date.now();
    if (u.searchParams.get('reset') === '1') {
      await dropSocket(s, false);
      s.series = []; s.events = []; s.gifters.clear();
      s.diamonds = 0; s.gifts = 0; s.comments = 0; s.likes = 0; s.peak = 0; s.peakAt = null;
      s.unknownGifts = 0; s.combo.clear();
      s.battle = null; s.battleSeen = 0; s.battleNames = {};
      s.lastCheck = 0; s.lastConnect = 0;
    }
    return send(res, 200, JSON.stringify(snapshot(s)), 'application/json');
  }

  if (path === '/' || path === '/index.html') {
    try {
      if (!html) html = await readFile(HTML_URL, 'utf8');
      return send(res, 200, html, 'text/html; charset=utf-8');
    } catch (e) {
      return send(res, 500, 'index.html missing');
    }
  }

  return send(res, 404, 'not found');
});

server.listen(PORT, '0.0.0.0', () => log('LiveDesk listening on ' + PORT));

process.on('unhandledRejection', (e) => log('unhandledRejection', e && e.message));
process.on('uncaughtException', (e) => log('uncaughtException', e && e.message));
