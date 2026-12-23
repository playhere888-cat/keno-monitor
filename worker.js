// 彩球網頁版個人版：公開即時監控 + 每位訪客各自的通知設定與管道串接
// 資料由既有 monitor.py（單一真相來源）每 2 分鐘推瘦身狀態到 KV；
// 本 Worker 只做顯示與逐訂閱者比對發送，不重算 streak。
// 擁有者既有連7＋專屬 Discord（空間版/本機 hook）與本檔完全分開，不共用憑證。
// 個人識別：伺服器產生的個人碼（只存 SHA-256 雜湊當 KV key），存瀏覽器＋個人連結。
// 憑證存 KV、UI 遮罩、API 永不回明文。無下注連結、不代下單。

export const MIN_THRESHOLD = 7;
export const MAX_THRESHOLD = 12;
export const DEFAULT_DAILY_CAP = 20;
export const PERSONAL_DAILY_CAP = 50;
export const TEST_COOLDOWN_MS = 30_000;

export const STREAM_CATALOG = [
  ["oregon.sum.size", "Oregon Keno 總和大小"], ["oregon.sum.parity", "Oregon Keno 總和單雙"],
  ["oregon.super.size", "Oregon Keno BullsEye大小"], ["oregon.super.parity", "Oregon Keno BullsEye單雙"],
  ["taiwan.super.size", "台灣賓果賓果 超級獎號大小"], ["taiwan.super.parity", "台灣賓果賓果 超級獎號單雙"],
  ["taiwan.sum.size", "台灣賓果賓果 總和大小"], ["taiwan.sum.parity", "台灣賓果賓果 總和單雙"],
  ["greece.sum.size", "希臘基諾彩 總和大小"], ["greece.sum.parity", "希臘基諾彩 總和單雙"],
  ["greece.super.size", "希臘基諾彩 BullsEye大小"], ["greece.super.parity", "希臘基諾彩 BullsEye單雙"],
  ["canada_w.sum.size", "加拿大西部基諾彩 總和大小"], ["canada_w.sum.parity", "加拿大西部基諾彩 總和單雙"],
  ["slovakia.sum.size", "斯洛伐克基諾彩 總和大小"], ["slovakia.sum.parity", "斯洛伐克基諾彩 總和單雙"],
];
const STREAM_IDS = new Set(STREAM_CATALOG.map(([id]) => id));
export const CHANNELS = ["discord", "line", "telegram", "whatsapp"];

// ---- Telegram 訂閱（第一階段，行為不變） ----
export function normalizeSettings(s = {}) {
  const t = Number.isInteger(s.threshold) ? s.threshold : 9;
  return {
    threshold: Math.min(MAX_THRESHOLD, Math.max(MIN_THRESHOLD, t)),
    modeSame: s.modeSame !== false,
    modeAlt: s.modeAlt !== false,
    continueNotify: s.continueNotify === true,
    dailyCap: Math.min(50, Math.max(1, Number.isInteger(s.dailyCap) ? s.dailyCap : DEFAULT_DAILY_CAP)),
    streams: Array.isArray(s.streams) ? s.streams.filter(x => typeof x === "string") : null,
  };
}

export function evaluateSubscriber(settings, state, prevPeriods, sentKeys, todayCount) {
  const cfg = normalizeSettings(settings);
  const out = [];
  if (todayCount >= cfg.dailyCap) return out;
  for (const [id, st] of Object.entries(state.streams || {})) {
    const game = id.split(".")[0];
    if (prevPeriods && prevPeriods[game] === state.periods?.[game]) continue;
    if (cfg.streams && !cfg.streams.includes(id)) continue;
    const checks = [];
    if (cfg.modeSame) checks.push(["連續一樣", st.same]);
    if (cfg.modeAlt) checks.push(["連續交替", st.alt]);
    for (const [mode, len] of checks) {
      const hit = cfg.continueNotify ? len >= cfg.threshold : len === cfg.threshold;
      if (!hit) continue;
      const key = `${id}|${mode}|${state.periods?.[game]}`;
      if (sentKeys.has(key)) continue;
      out.push({ stream: id, name: st.name, mode, length: len, last: st.last, key });
      if (todayCount + out.length >= cfg.dailyCap) return out;
    }
  }
  return out;
}

export function parseCommand(text) {
  const [cmd, arg] = String(text || "").trim().split(/\s+/, 2);
  switch ((cmd || "").toLowerCase().split("@")[0]) {
    case "/start": return { type: "start" };
    case "/stop": return { type: "stop" };
    case "/help": return { type: "help" };
    case "/status": return { type: "status" };
    case "/threshold": {
      const n = parseInt(arg, 10);
      if (!Number.isInteger(n) || n < MIN_THRESHOLD || n > MAX_THRESHOLD)
        return { type: "error", message: `門檻請用 ${MIN_THRESHOLD}–${MAX_THRESHOLD}，例如 /threshold 9` };
      return { type: "set", patch: { threshold: n } };
    }
    case "/mode":
      if (!["both", "same", "alt"].includes(arg)) return { type: "error", message: "用法：/mode both|same|alt" };
      return { type: "set", patch: { modeSame: arg !== "alt", modeAlt: arg !== "same" } };
    case "/continue":
      if (!["on", "off"].includes(arg)) return { type: "error", message: "用法：/continue on|off（預設 off，只通知首次觸發）" };
      return { type: "set", patch: { continueNotify: arg === "on" } };
    case "/cap": {
      const n = parseInt(arg, 10);
      if (!Number.isInteger(n) || n < 1 || n > 50) return { type: "error", message: "每日上限請用 1–50，例如 /cap 20" };
      return { type: "set", patch: { dailyCap: n } };
    }
    default: return { type: "help" };
  }
}

const HELP = [
  "🎱 彩球 streak 通知訂閱",
  "/start 訂閱（預設連9期、首次觸發、每日上限20）",
  "/threshold 7–12 設定門檻（公開版下限連7）",
  "/mode both|same|alt 一樣/交替模式",
  "/continue on|off 延續每期通知（預設 off）",
  "/cap 1–50 每日通知上限",
  "/status 看目前設定",
  "/stop 退訂（刪除你的設定）",
  "",
  "18+。本服務僅供統計娛樂，回測顯示連期無正期望規律，不提供下注建議。",
].join("\n");

// ---- 個人版 ----
export function normalizePersonal(s = {}) {
  const t = Number.isInteger(s.threshold) ? s.threshold : MIN_THRESHOLD;
  const sn = Number.isInteger(s.strategyN) ? s.strategyN : MIN_THRESHOLD;
  return {
    enabled: s.enabled !== false,
    threshold: Math.min(MAX_THRESHOLD, Math.max(MIN_THRESHOLD, t)),
    modeSame: s.modeSame !== false,
    modeAlt: s.modeAlt !== false,
    continueNotify: s.continueNotify !== false, // 個人版預設達門檻後每期通知
    dailyCap: Math.min(200, Math.max(1, Number.isInteger(s.dailyCap) ? s.dailyCap : PERSONAL_DAILY_CAP)),
    streams: Array.isArray(s.streams) ? s.streams.filter(x => STREAM_IDS.has(x)) : null, // null=全部16種
    strategyEnabled: s.strategyEnabled === true,
    strategyN: Math.min(MAX_THRESHOLD, Math.max(MIN_THRESHOLD, sn)),
  };
}

// 個人版判定：去重靠 sentKeys（stream|mode|period），不靠 prevPeriod，
// 派送失敗的管道下一輪 collector 推送可重試；建立/儲存時 seed 當下命中避免補發舊訊號。
export function evaluatePersonal(settings, state, sentKeys, todayCount) {
  const cfg = normalizePersonal(settings);
  const out = [];
  if (!cfg.enabled || todayCount >= cfg.dailyCap) return out;
  for (const [id, st] of Object.entries(state.streams || {})) {
    if (!STREAM_IDS.has(id)) continue;
    if (cfg.streams && !cfg.streams.includes(id)) continue;
    const game = id.split(".")[0];
    const period = state.periods?.[game];
    if (!period) continue;
    const checks = [];
    if (cfg.modeSame) checks.push(["連續一樣", st.same]);
    if (cfg.modeAlt) checks.push(["連續交替", st.alt]);
    for (const [mode, len] of checks) {
      const hit = cfg.continueNotify ? len >= cfg.threshold : len === cfg.threshold;
      if (hit) {
        const key = `${id}|${mode}|${period}`;
        if (!sentKeys.has(key))
          out.push({ stream: id, name: st.name, mode, length: len, last: st.last, key });
      }
      if (cfg.strategyEnabled && len === cfg.strategyN) {
        const key = `strategy|${id}|${mode}|${period}`;
        if (!sentKeys.has(key))
          out.push({ stream: id, name: st.name, mode, length: len, last: st.last, key, strategy: true });
      }
      if (todayCount + out.length >= cfg.dailyCap) return out;
    }
  }
  return out;
}

export function formatHits(hits) {
  const lines = hits.map(h => h.strategy
    ? `📊 策略訊號（模擬）：${h.name} ${h.mode} ${h.length} 期觸發，追打上限 6 手，僅模擬不下注（最新 ${h.last}）`
    : `${h.name}：${h.mode} ${h.length} 期（最新 ${h.last}）`);
  return "🎱 彩球 streak 通知\n" + lines.join("\n") +
    "\n18+ 統計娛樂，無正期望規律，不提供下注建議。";
}

const VALIDATORS = {
  discord: c => /^https:\/\/(discord\.com|discordapp\.com)\/api\/webhooks\/\d+\/[\w-]+$/.test(c.webhook || ""),
  line: c => /^U[0-9a-f]{32}$/.test(c.userId || "") && (c.token || "").length >= 20,
  telegram: c => /^-?\d+$/.test(String(c.chatId || "")) &&
    (!c.botToken || /^\d+:[\w-]{30,}$/.test(c.botToken)),
  whatsapp: c => /^\+?\d{8,15}$/.test(c.phone || "") && (c.apikey || "").length >= 4,
};
const SECRET_FIELDS = {
  discord: ["webhook"], line: ["userId", "token"],
  telegram: ["chatId", "botToken"], whatsapp: ["phone", "apikey"],
};

export function channelConfigured(name, cfg = {}) {
  return VALIDATORS[name] ? VALIDATORS[name](cfg) : false;
}

function mask(v) {
  if (!v) return null;
  const s = String(v);
  return "••••" + s.slice(-4);
}

// 回給前端的個人資料：憑證只給 configured + 遮罩尾碼，永不回明文。
export function publicProfile(profile) {
  const channels = {};
  for (const name of CHANNELS) {
    const c = profile.channels?.[name] || {};
    channels[name] = {
      enabled: c.enabled === true,
      configured: channelConfigured(name, c),
      masked: Object.fromEntries(SECRET_FIELDS[name].map(f => [f, mask(c[f])])),
      status: c.status || null,
    };
  }
  return { settings: normalizePersonal(profile.settings), channels,
           createdAt: profile.createdAt || null };
}

// 合併前端送來的管道設定：空字串=保留原值、null=清除、非空=更新（驗證格式）。
export function mergeChannels(existing = {}, incoming = {}) {
  const out = {};
  for (const name of CHANNELS) {
    const prev = existing[name] || {};
    const inc = incoming[name] || {};
    const merged = { ...prev, enabled: inc.enabled === true };
    for (const f of SECRET_FIELDS[name]) {
      if (inc[f] === null) delete merged[f];
      else if (typeof inc[f] === "string" && inc[f].trim()) merged[f] = inc[f].trim();
    }
    if (merged.enabled && !channelConfigured(name, merged))
      return { error: `${name} 憑證格式不完整或不正確` };
    out[name] = merged;
  }
  return { channels: out };
}

async function sha256hex(text) {
  const buf = await crypto.subtle.digest("SHA-256", new TextEncoder().encode(text));
  return [...new Uint8Array(buf)].map(b => b.toString(16).padStart(2, "0")).join("");
}

export function generateCode() {
  const bytes = crypto.getRandomValues(new Uint8Array(16));
  return "k" + [...bytes].map(b => b.toString(16).padStart(2, "0")).join("");
}

async function profileKey(code) {
  if (!/^k[0-9a-f]{32}$/.test(code || "")) return null;
  return "me:" + await sha256hex(code);
}

function taipeiDate(d = new Date()) {
  return new Intl.DateTimeFormat("en-CA", { timeZone: "Asia/Taipei" }).format(d);
}

// ---- 各管道發送（固定官方端點，webhook 主機已驗證） ----
async function sendDiscord(cfg, text) {
  const r = await fetch(cfg.webhook, { method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify({ content: text }) });
  return { ok: r.ok, status: r.status, error: r.ok ? null : `discord_http_${r.status}` };
}
async function sendLine(cfg, text) {
  const r = await fetch("https://api.line.me/v2/bot/message/push", { method: "POST",
    headers: { "Content-Type": "application/json", Authorization: `Bearer ${cfg.token}` },
    body: JSON.stringify({ to: cfg.userId, messages: [{ type: "text", text }] }) });
  return { ok: r.ok, status: r.status, error: r.ok ? null : `line_http_${r.status}` };
}
async function sendTelegramCfg(env, cfg, text) {
  const token = cfg.botToken || env.TG_BOT_TOKEN;
  if (!token) return { ok: false, error: "bot_not_configured" };
  const r = await fetch(`https://api.telegram.org/bot${token}/sendMessage`, { method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify({ chat_id: cfg.chatId, text }) });
  const body = await r.json().catch(() => ({}));
  return { ok: r.ok && body.ok === true, status: r.status, error: body.description || null };
}
async function sendWhatsapp(cfg, text) {
  const q = new URLSearchParams({ phone: cfg.phone, text, apikey: cfg.apikey });
  const r = await fetch(`https://api.callmebot.com/whatsapp.php?${q}`);
  const body = await r.text().catch(() => "");
  const ok = r.ok && !(/error/i.test(body) && !/queued/i.test(body));
  return { ok, status: r.status, error: ok ? null : "callmebot_failed" };
}
const SENDERS = { discord: (env, c, t) => sendDiscord(c, t), line: (env, c, t) => sendLine(c, t),
                  telegram: sendTelegramCfg, whatsapp: (env, c, t) => sendWhatsapp(c, t) };

async function tgSend(env, chatId, text) {
  return sendTelegramCfg(env, { chatId }, text);
}

// 逐個人訂閱者派送：每管道獨立去重與狀態，失敗不影響他人/他管道。
async function dispatchPersonal(env, state) {
  const today = taipeiDate();
  let profiles = 0, notified = 0;
  const list = await env.KV.list({ prefix: "me:" });
  for (const k of list.keys) {
    const profile = await env.KV.get(k.name, "json");
    if (!profile?.settings?.enabled) continue;
    profiles++;
    const count = profile.countDate === today ? (profile.count || 0) : 0;
    const allSent = new Set(profile.sentKeys || []);
    const hits = evaluatePersonal(profile.settings, state, allSent, count);
    if (!hits.length) continue;
    const text = formatHits(hits);
    let anyOk = false, dirty = false;
    profile.sentByChannel = profile.sentByChannel || {};
    for (const name of CHANNELS) {
      const cfg = profile.channels?.[name];
      if (!cfg?.enabled || !channelConfigured(name, cfg)) continue;
      const sentCh = new Set(profile.sentByChannel[name] || []);
      const pending = hits.filter(h => !sentCh.has(h.key));
      if (!pending.length) continue;
      let res;
      try { res = await SENDERS[name](env, cfg, formatHits(pending)); }
      catch (e) { res = { ok: false, error: String(e).slice(0, 120) }; }
      cfg.status = { ok: res.ok, error: res.ok ? null : (res.error || "send_failed"),
                     at: new Date().toISOString() };
      dirty = true;
      if (res.ok) {
        anyOk = true;
        profile.sentByChannel[name] = [...sentCh, ...pending.map(h => h.key)].slice(-300);
      }
    }
    if (anyOk) {
      notified++;
      profile.sentKeys = [...allSent, ...hits.map(h => h.key)].slice(-300);
      profile.countDate = today;
      profile.count = count + hits.length;
      dirty = true;
    }
    if (dirty) await env.KV.put(k.name, JSON.stringify(profile));
  }
  return { profiles, notified };
}

async function handleCollector(request, env) {
  const auth = request.headers.get("Authorization") || "";
  if (!env.COLLECTOR_TOKEN || auth !== `Bearer ${env.COLLECTOR_TOKEN}`)
    return Response.json({ ok: false, error: "unauthorized" }, { status: 401 });
  const state = await request.json().catch(() => null);
  if (!state || !state.streams || !state.periods)
    return Response.json({ ok: false, error: "bad_state" }, { status: 400 });
  const prev = await env.KV.get("state", "json");
  await env.KV.put("state", JSON.stringify(state));
  const today = taipeiDate();
  let notified = 0, subs = 0;
  const list = await env.KV.list({ prefix: "sub:" });
  for (const k of list.keys) {
    const sub = await env.KV.get(k.name, "json");
    if (!sub) continue;
    subs++;
    const sent = new Set(sub.sentKeys || []);
    const count = sub.countDate === today ? (sub.count || 0) : 0;
    const hits = evaluateSubscriber(sub.settings, state, prev?.periods, sent, count);
    if (!hits.length) continue;
    const res = await tgSend(env, sub.chatId, formatHits(hits) + "\n/stop 退訂");
    if (res.ok) {
      notified++;
      sub.sentKeys = [...sent, ...hits.map(h => h.key)].slice(-200);
      sub.countDate = today; sub.count = count + hits.length;
      await env.KV.put(k.name, JSON.stringify(sub));
    } else if (res.status === 403) {
      await env.KV.delete(k.name);
    }
  }
  const personal = await dispatchPersonal(env, state);
  return Response.json({ ok: true, subs, notified, personal, updated_at: state.updated_at });
}

async function handleTelegram(request, env) {
  if (env.TG_WEBHOOK_SECRET &&
      request.headers.get("X-Telegram-Bot-Api-Secret-Token") !== env.TG_WEBHOOK_SECRET)
    return new Response("unauthorized", { status: 401 });
  const update = await request.json().catch(() => null);
  const msg = update?.message;
  if (!msg?.chat?.id || typeof msg.text !== "string") return Response.json({ ok: true });
  const chatId = msg.chat.id;
  const key = `sub:${chatId}`;
  const cmd = parseCommand(msg.text);
  if (cmd.type === "start") {
    const existing = await env.KV.get(key, "json");
    if (!existing) await env.KV.put(key, JSON.stringify(
      { chatId, settings: normalizeSettings({}), sentKeys: [], count: 0, countDate: taipeiDate() }));
    await tgSend(env, chatId, "訂閱完成。\n" + HELP);
  } else if (cmd.type === "stop") {
    await env.KV.delete(key);
    await tgSend(env, chatId, "已退訂，設定已刪除。");
  } else if (cmd.type === "set") {
    const sub = await env.KV.get(key, "json") ||
      { chatId, settings: normalizeSettings({}), sentKeys: [], count: 0, countDate: taipeiDate() };
    sub.settings = normalizeSettings({ ...sub.settings, ...cmd.patch });
    await env.KV.put(key, JSON.stringify(sub));
    await tgSend(env, chatId, `設定已更新：${JSON.stringify(sub.settings)}`);
  } else if (cmd.type === "status") {
    const sub = await env.KV.get(key, "json");
    await tgSend(env, chatId, sub ? `目前設定：${JSON.stringify(normalizeSettings(sub.settings))}` : "尚未訂閱，傳 /start 訂閱。");
  } else if (cmd.type === "error") {
    await tgSend(env, chatId, cmd.message);
  } else {
    await tgSend(env, chatId, HELP);
  }
  return Response.json({ ok: true });
}

// ---- 個人 API ----
async function loadProfile(request, env) {
  const code = request.headers.get("X-Personal-Code") || "";
  const key = await profileKey(code);
  if (!key) return { error: "bad_code", status: 401 };
  const profile = await env.KV.get(key, "json");
  if (!profile) return { error: "not_found", status: 404 };
  return { key, profile };
}

async function seedBaseline(env, profile) {
  const state = await env.KV.get("state", "json");
  if (!state) return;
  const hits = evaluatePersonal(profile.settings, state, new Set(profile.sentKeys || []), 0);
  if (hits.length)
    profile.sentKeys = [...(profile.sentKeys || []), ...hits.map(h => h.key)].slice(-300);
}

async function handlePersonalCreate(request, env) {
  const ip = request.headers.get("CF-Connecting-IP") || "unknown";
  const ipKey = "ipcreate:" + (await sha256hex(ip)).slice(0, 16) + ":" + taipeiDate();
  const made = Number(await env.KV.get(ipKey)) || 0;
  if (made >= 5) return Response.json({ ok: false, error: "too_many_profiles_today" }, { status: 429 });
  const code = generateCode();
  const key = await profileKey(code);
  const profile = { settings: normalizePersonal({}), channels: {},
                    sentKeys: [], sentByChannel: {}, count: 0,
                    countDate: taipeiDate(), createdAt: new Date().toISOString() };
  await seedBaseline(env, profile);
  await env.KV.put(key, JSON.stringify(profile));
  await env.KV.put(ipKey, String(made + 1), { expirationTtl: 90000 });
  return Response.json({ ok: true, code, profile: publicProfile(profile) });
}

async function handlePersonal(request, env, url) {
  if (url.pathname === "/api/me/create" && request.method === "POST")
    return handlePersonalCreate(request, env);
  const loaded = await loadProfile(request, env);
  if (loaded.error)
    return Response.json({ ok: false, error: loaded.error }, { status: loaded.status });
  const { key, profile } = loaded;
  if (url.pathname === "/api/me" && request.method === "GET")
    return Response.json({ ok: true, profile: publicProfile(profile) });
  if (url.pathname === "/api/me" && request.method === "PUT") {
    const body = await request.json().catch(() => null);
    if (!body) return Response.json({ ok: false, error: "bad_json" }, { status: 400 });
    const merged = mergeChannels(profile.channels, body.channels || {});
    if (merged.error) return Response.json({ ok: false, error: merged.error }, { status: 400 });
    profile.settings = normalizePersonal(body.settings || {});
    profile.channels = merged.channels;
    await seedBaseline(env, profile);
    await env.KV.put(key, JSON.stringify(profile));
    return Response.json({ ok: true, profile: publicProfile(profile) });
  }
  if (url.pathname === "/api/me" && request.method === "DELETE") {
    await env.KV.delete(key);
    return Response.json({ ok: true, deleted: true });
  }
  if (url.pathname === "/api/me/test" && request.method === "POST") {
    const body = await request.json().catch(() => ({}));
    const name = body.channel;
    if (!CHANNELS.includes(name))
      return Response.json({ ok: false, error: "bad_channel" }, { status: 400 });
    const cfg = profile.channels?.[name];
    if (!cfg || !channelConfigured(name, cfg))
      return Response.json({ ok: false, error: "not_configured" }, { status: 400 });
    const now = Date.now();
    profile.lastTestAt = profile.lastTestAt || {};
    if (now - (profile.lastTestAt[name] || 0) < TEST_COOLDOWN_MS)
      return Response.json({ ok: false, error: "rate_limited_30s" }, { status: 429 });
    profile.lastTestAt[name] = now;
    let res;
    try {
      res = await SENDERS[name](env, cfg,
        "🎱 彩球監測測試通知：你的管道已串接。18+ 統計娛樂，無正期望規律。");
    } catch (e) { res = { ok: false, error: String(e).slice(0, 120) }; }
    cfg.status = { ok: res.ok, error: res.ok ? null : (res.error || "send_failed"),
                   at: new Date().toISOString(), test: true };
    await env.KV.put(key, JSON.stringify(profile));
    return Response.json({ ok: res.ok, channel: name, error: res.ok ? null : cfg.status.error },
      { status: res.ok ? 200 : 502 });
  }
  return Response.json({ ok: false, error: "not_found" }, { status: 404 });
}

const PAGE = `<!doctype html><html lang="zh-Hant"><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<title>彩球監測通知站</title>
<meta name="description" content="16 種大小單雙 streak 即時監控，每個人各自設定通知門檻並串接自己的 Discord/LINE/Telegram/WhatsApp。18+ 統計娛樂，無正期望規律。">
<style>
*{box-sizing:border-box}body{font-family:system-ui,-apple-system,"Noto Sans TC",sans-serif;background:#0b1220;color:#e8eef7;margin:0;padding:14px}
.wrap{max-width:960px;margin:auto}h1{font-size:22px;margin:4px 0}.sub{color:#9fb0c7;font-size:14px;line-height:1.6}
.tabs{display:flex;gap:8px;margin:14px 0}.tabs button{flex:1;padding:12px 4px;border:0;border-radius:999px;background:#1c2a44;color:#9fb0c7;font-size:15px;font-weight:700;white-space:nowrap}
.tabs button.on{background:#e8eef7;color:#0b1220}
.grid{display:grid;grid-template-columns:repeat(auto-fill,minmax(200px,1fr));gap:12px}
.card{background:#141f33;border-radius:14px;padding:14px;box-shadow:0 1px 4px rgba(20,40,80,.08);margin-bottom:12px}
.card b{font-size:15px}.big{font-size:26px;font-weight:800}.warn{color:#c0392b}
.bar{height:8px;background:#1c2a44;border-radius:4px;overflow:hidden;display:flex;margin-top:8px}
.bar i{display:block;height:100%}.meta{color:#9fb0c7;font-size:13px;margin-top:6px;line-height:1.6}
label{display:block;font-size:14px;font-weight:700;margin:12px 0 4px}
input,select{width:100%;padding:11px;border:1px solid #2c3d5c;border-radius:10px;font-size:16px;background:#0f1930;color:#e8eef7}
.row{display:flex;gap:10px;flex-wrap:wrap}.row>*{flex:1;min-width:140px}
.chk{display:flex;align-items:center;gap:8px;font-weight:600;margin:8px 0}.chk input{width:22px;height:22px;flex:none}
.streams{display:grid;grid-template-columns:1fr 1fr;gap:2px 10px}
@media(max-width:560px){.streams{grid-template-columns:1fr}}
.btn{padding:12px 18px;border:0;border-radius:999px;background:#1a56db;color:#fff;font-size:16px;font-weight:700;margin:10px 6px 0 0}
.btn.alt{background:#1c2a44;color:#e8eef7}.btn.danger{background:#c0392b}
.msg{font-size:14px;margin-top:10px;line-height:1.6}.ok{color:#137333}.err{color:#c0392b}
footer{color:#9fb0c7;font-size:13px;line-height:1.8;margin-top:22px;background:transparent;border-radius:14px;padding:14px}
a{color:#7db3ff}.warncard{background:#3a1414;border-radius:14px;padding:14px;line-height:1.7;font-size:14px;margin:12px 0}.warncard b{color:#ff5a5a}.refresh{float:right}.table{width:100%;border-collapse:collapse;font-size:13px}.table td,.table th{padding:7px 4px;border-bottom:1px solid #22314e;text-align:right}.table td:first-child,.table th:first-child{text-align:left}.hidden{display:none}
</style></head><body><div class="wrap">
<div class="sub">16 種大小單雙・通知門檻每人可在通知設定自訂・後台每 2 分鐘刷新（即時監控頁每 60 秒）・時間皆台北時間<br><span id="upd">載入中…</span></div>
<div style="text-align:right"><button class="btn" id="btn-refresh" style="margin-top:6px">立即刷新</button></div>
<div class="warncard"><b>18+ 警語</b> 未滿 18 歲請勿使用。本站僅供開獎資料監測、統計與模擬，不提供投注或下單服務；每期開獎獨立隨機，過去連續與回測結果不代表未來，任何策略均不保證獲利。<a href="#footer">完整聲明</a></div>
<div class="tabs"><button id="tab-live" class="on">即時監控</button><button id="tab-stats">統計</button><button id="tab-analysis">分析</button><button id="tab-me">通知設定</button></div>

<section id="view-live"><div class="grid" id="kpi" style="grid-template-columns:repeat(auto-fit,minmax(150px,1fr));margin-bottom:12px"></div><div class="card"><b>5 遊戲最新期號</b><div id="games" class="meta">載入中…</div></div><div class="card"><b>16 種 streak（依最長排序）</b><div id="sorted" class="meta">載入中…</div></div><div class="grid" id="grid"></div></section>
<section id="view-stats" class="hidden"><div class="card"><b>統計（近 300 期分布與最長連期）</b><div id="stats-body" class="meta">載入中…</div></div></section>
<section id="view-analysis" class="hidden"><div class="card"><b>分析（回測：達連期後下一期反轉率）</b><div id="analysis-body" class="meta">載入中…</div></div></section>

<section id="view-me" class="hidden">
<div class="card" id="me-start">
<b>我的通知</b>
<div class="meta">每個人各自一份，所有管道都能串接</div>
<div class="meta">不用帳號：建立後會給你一組個人碼，設定存在伺服器，換手機用個人連結就能找回。個人碼等同鑰匙，不要傳給別人。</div>
<button class="btn" id="btn-create">建立我的通知</button>
<label>已有個人碼？貼上找回</label>
<div class="row"><input id="input-code" placeholder="k 開頭的個人碼" autocomplete="off"><button class="btn alt" id="btn-restore" style="flex:none">找回設定</button></div>
<div class="msg" id="start-msg"></div>
</div>

<form class="card hidden" id="me-form">
<b>通知條件</b>
<label class="chk"><input type="checkbox" id="f-enabled">開啟我的通知</label>
<div class="row">
<div><label>門檻（連幾期，下限 7）</label><select id="f-threshold"></select></div>
<div><label>每日上限</label><input id="f-cap" type="number" min="1" max="200"></div>
</div>
<label class="chk"><input type="checkbox" id="f-same">連續一樣</label>
<label class="chk"><input type="checkbox" id="f-alt">連續交替</label>
<label class="chk"><input type="checkbox" id="f-continue">達門檻後每期都通知（關閉＝只通知首次觸發）</label>
<label class="chk"><input type="checkbox" id="f-strategy">策略訊號（模擬，追打上限 6 手，僅模擬不下注）</label>
<div><label>策略觸發門檻</label><select id="f-strategyN"></select></div>
<label>要盯的種別（全不勾＝全部 16 種）</label>
<div class="streams" id="f-streams"></div>

<b style="display:block;margin-top:18px">串接自己的管道</b>
<div class="meta">密鑰只填在自己這頁、存伺服器、畫面只顯示遮罩尾碼。填完先儲存，再按測試通知，收到才算完成。</div>

<label class="chk"><input type="checkbox" id="c-discord-on">Discord（自己的 webhook）</label>
<input id="c-discord-webhook" type="password" placeholder="https://discord.com/api/webhooks/…" autocomplete="off">
<div class="meta" id="st-discord"></div><button type="button" class="btn alt" data-test="discord">測試 Discord</button>

<label class="chk"><input type="checkbox" id="c-line-on">LINE（自己官方帳號 userId＋token）</label>
<div class="meta">LINE push 約 200 則/月免費額度，延續通知會耗額度，請斟酌門檻。</div>
<input id="c-line-userId" type="password" placeholder="userId（U 開頭 33 碼）" autocomplete="off">
<input id="c-line-token" type="password" placeholder="channel access token" autocomplete="off" style="margin-top:8px">
<div class="meta" id="st-line"></div><button type="button" class="btn alt" data-test="line">測試 LINE</button>

<label class="chk"><input type="checkbox" id="c-telegram-on">Telegram（自己的 chat，可用共用 bot 或自己的 bot）</label>
<div class="meta" id="tg-hint"></div>
<input id="c-telegram-chatId" type="password" placeholder="chat_id（數字）" autocomplete="off">
<input id="c-telegram-botToken" type="password" placeholder="自己的 bot token（選填，留空用共用 bot）" autocomplete="off" style="margin-top:8px">
<div class="meta" id="st-telegram"></div><button type="button" class="btn alt" data-test="telegram">測試 Telegram</button>

<label class="chk"><input type="checkbox" id="c-whatsapp-on">WhatsApp（自己號碼＋CallMeBot apikey）</label>
<div class="meta">CallMeBot 為第三方免費服務，穩定性不保證。</div>
<input id="c-whatsapp-phone" type="password" placeholder="國碼＋號碼，例 +8869xxxxxxxx" autocomplete="off">
<input id="c-whatsapp-apikey" type="password" placeholder="CallMeBot apikey" autocomplete="off" style="margin-top:8px">
<div class="meta" id="st-whatsapp"></div><button type="button" class="btn alt" data-test="whatsapp">測試 WhatsApp</button>

<div><button type="submit" class="btn">儲存我的設定</button>
<button type="button" class="btn alt" id="btn-link">複製我的個人連結</button>
<button type="button" class="btn danger" id="btn-delete">刪除我的設定</button></div>
<div class="msg" id="me-msg"></div>
</form>
</section>

<footer id="footer"><b style="color:#e8eef7;font-size:16px">警語聲明與著作財產權</b>
<p><b>警語聲明</b>：本網站僅供 18 歲以上使用者統計與娛樂參考。開獎每期獨立，回測顯示連續開出同方向不改變下一期機率，無正期望規律；本站不提供下注建議、不代下單、不連結博彩網站。請理性娛樂、量力而為，未滿 18 歲請勿使用。</p>
<p>資料來源為公開開獎資訊彙整，僅供參考，可能有延遲或錯誤，以官方開獎為準。</p>
<p>© 2026 彩球監測通知站。網站原創內容（版面、統計呈現、文字）之著作財產權屬本站所有，未經授權不得重製、改作、散布或作商業使用；開獎號碼與遊戲名稱之權利屬原權利人。</p>
</footer></div>
<script>
const $=id=>document.getElementById(id);
const CATALOG=${JSON.stringify(STREAM_CATALOG)};
let botUsername=null;
function esc(s){return String(s??'').replace(/[&<>"']/g,c=>({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c]))}
async function load(){
  try{
    const r=await fetch('/api/state'); const s=await r.json();
    botUsername=s.bot_username;
    $('upd').textContent=s.updated_at?('更新於 '+s.updated_at.replace('T',' ').slice(0,16)+' 台北'):'尚無資料';
    $('tg-hint').innerHTML=botUsername?('共用 bot：<a href="https://t.me/'+esc(botUsername)+'">@'+esc(botUsername)+'</a>，先對它傳 /start，再填你的 chat_id。'):'共用 bot 尚未設定，請填自己的 bot token＋chat_id。';
    const all=CATALOG.map(([id,name])=>{const st=(s.streams||{})[id]||{};return{name:st.name||name,len:Math.max(st.same||0,st.alt||0),same:st.same||0,alt:st.alt||0,last:st.last}}).sort((a,b)=>b.len-a.len);
    const kpi=[['通知中（連7+）',all.filter(x=>x.len>=7).length],['接近門檻（連6）',all.filter(x=>x.len===6).length],['目前最長 streak',(all[0]?.len||0)+' 期'],['資料更新',(s.updated_at||'—').replace('T',' ').slice(5,16)]];
    $('kpi').innerHTML=kpi.map(([k,v])=>'<div class="card" style="margin:0"><div class="meta">'+k+'</div><div class="big">'+esc(v)+'</div></div>').join('');
    $('sorted').innerHTML=all.map(x=>'<div style="display:flex;justify-content:space-between;padding:5px 0;border-bottom:1px solid #22314e"><span>'+esc(x.name)+'・最新 '+esc(x.last)+'</span><b class="'+(x.len>=7?'warn':'')+'">'+x.len+'/7</b></div>').join('');
    const gn={oregon:'Oregon Keno',taiwan:'台灣賓果賓果',greece:'希臘基諾彩',canada_w:'加拿大西部基諾彩',slovakia:'斯洛伐克基諾彩'};
    $('games').innerHTML=Object.entries(s.latest||{}).map(([k,v])=>'<div style="padding:5px 0;border-bottom:1px solid #22314e">'+esc(gn[k]||k)+'・期號 '+esc(v.period)+(v.time?'・'+esc(String(v.time).slice(0,5)):'')+(v.super!=null?'・超級/BullsEye '+esc(v.super):'')+'<br>'+esc((v.numbers||[]).join(' '))+'</div>').join('')||'尚無資料';
    const g=$('grid'); g.innerHTML='';
    for(const [id,name] of CATALOG){
      const st=(s.streams||{})[id]||{name,same:0,alt:0,last:'—',recent:[]};
      const len=Math.max(st.same||0,st.alt||0);
      const pct=st.stats100?.pct||{}; const vals=Object.entries(pct);
      const d=document.createElement('div'); d.className='card'; d.style.marginBottom='0';
      d.innerHTML='<b>'+esc(st.name||name)+'</b><div class="big '+(len>=7?'warn':'')+'">'+len+' 期</div>'+
        '<div class="meta">連續一樣 '+(st.same||0)+'・交替 '+(st.alt||0)+'・最新 '+esc(st.last)+'</div>'+
        (vals.length?'<div class="bar">'+vals.map(([k,v],i)=>'<i style="width:'+Number(v)+'%;background:'+(i?'#8fb3e8':'#1a56db')+'"></i>').join('')+'</div>'+
        '<div class="meta">近100期 '+vals.map(([k,v])=>esc(k)+' '+Number(v)+'%').join('／')+'</div>':'')+
        '<div class="meta">近15期 '+esc((st.recent||[]).join(' '))+'</div>';
      g.appendChild(d);
    }
    const rows=CATALOG.map(([id,name])=>{const st=(s.streams||{})[id]||{};const p=st.stats300?.pct||{};
      return '<tr><td>'+esc(st.name||name)+'</td><td>'+Object.entries(p).map(([k,v])=>esc(k)+' '+Number(v)+'%').join('／')+'</td><td>'+(st.stats300?.longest_same??'—')+'</td><td>'+(st.stats300?.longest_alt??'—')+'</td><td>'+(st.history_n??'—')+'</td></tr>'}).join('');
    $('stats-body').innerHTML='<table class="table"><tr><th>種別</th><th>近300期分布</th><th>最長一樣</th><th>最長交替</th><th>樣本期數</th></tr>'+rows+'</table>';
    const bt=s.backtest||{};
    const brows=[5,6,7,8,9].map(n=>{const b=bt[n]||{};
      return '<tr><td>連 '+n+' 期</td><td>'+(b.same?.reversal_pct??'—')+'%（'+(b.same?.triggers??0)+' 次）</td><td>'+(b.alt?.reversal_pct??'—')+'%（'+(b.alt?.triggers??0)+' 次）</td></tr>'}).join('');
    $('analysis-body').innerHTML='<table class="table"><tr><th>門檻</th><th>連續一樣後反轉</th><th>連續交替後反轉</th></tr>'+brows+'</table><div class="meta" style="margin-top:8px">每期獨立，連期不改變下一期機率；反轉率接近 50%，回測顯示無正期望規律，任何策略均不保證獲利。</div>';
  }catch(e){ $('upd').textContent='載入失敗，稍後自動重試'; }
}
function show(tab){
  for(const t of ['live','stats','analysis','me']){
    $('view-'+t).classList.toggle('hidden',tab!==t);
    $('tab-'+t).classList.toggle('on',tab===t);
  }
}
for(const t of ['live','stats','analysis','me']) $('tab-'+t).onclick=()=>show(t);
$('btn-refresh').onclick=()=>load();
for(const sel of ['f-threshold','f-strategyN'])
  for(let n=7;n<=12;n++){const o=document.createElement('option');o.value=n;o.textContent='連 '+n+' 期';$(sel).appendChild(o)}
$('f-streams').innerHTML=CATALOG.map(([id,name])=>
  '<label class="chk"><input type="checkbox" class="f-stream" value="'+id+'">'+esc(name)+'</label>').join('');

const codeKey='keno-personal-code';
let code=new URLSearchParams(location.search).get('code')||localStorage.getItem(codeKey)||'';
if(code) localStorage.setItem(codeKey,code);
async function api(path,opts={}){
  const r=await fetch(path,{...opts,headers:{'Content-Type':'application/json','X-Personal-Code':code,...(opts.headers||{})}});
  const body=await r.json().catch(()=>({}));
  return {status:r.status,body};
}
function fillForm(p){
  const s=p.settings;
  $('f-enabled').checked=s.enabled; $('f-threshold').value=s.threshold; $('f-cap').value=s.dailyCap;
  $('f-same').checked=s.modeSame; $('f-alt').checked=s.modeAlt; $('f-continue').checked=s.continueNotify;
  $('f-strategy').checked=s.strategyEnabled; $('f-strategyN').value=s.strategyN;
  document.querySelectorAll('.f-stream').forEach(cb=>cb.checked=!!(s.streams&&s.streams.includes(cb.value)));
  for(const name of ['discord','line','telegram','whatsapp']){
    const c=p.channels[name];
    $('c-'+name+'-on').checked=c.enabled;
    const st=c.status?((c.status.ok?'上次送出成功':'上次失敗：'+(c.status.error||''))+'（'+String(c.status.at||'').slice(0,16).replace('T',' ')+'）'):'尚未測試';
    $('st-'+name).textContent=(c.configured?'已串接（遮罩 '+Object.values(c.masked).filter(Boolean).join(' / ')+'）・':'未串接・')+st;
  }
  $('me-start').classList.add('hidden'); $('me-form').classList.remove('hidden');
}
async function loadMe(){
  if(!code) return;
  const {status,body}=await api('/api/me');
  if(status===200) fillForm(body.profile);
  else $('start-msg').innerHTML='<span class="err">個人碼無效或設定已刪除，請重新建立。</span>';
}
$('btn-create').onclick=async()=>{
  const {status,body}=await api('/api/me/create',{method:'POST',body:'{}'});
  if(status===200){ code=body.code; localStorage.setItem(codeKey,code); fillForm(body.profile);
    $('me-msg').innerHTML='<span class="ok">建立完成，預設連 7 期。請按「複製我的個人連結」存好，換手機靠它找回。</span>'; }
  else $('start-msg').innerHTML='<span class="err">建立失敗：'+esc(body.error||status)+'</span>';
};
$('btn-restore').onclick=async()=>{
  code=$('input-code').value.trim(); localStorage.setItem(codeKey,code); await loadMe();
};
$('me-form').onsubmit=async(e)=>{
  e.preventDefault();
  const picked=[...document.querySelectorAll('.f-stream:checked')].map(cb=>cb.value);
  const payload={settings:{enabled:$('f-enabled').checked,threshold:Number($('f-threshold').value),
    dailyCap:Number($('f-cap').value),modeSame:$('f-same').checked,modeAlt:$('f-alt').checked,
    continueNotify:$('f-continue').checked,strategyEnabled:$('f-strategy').checked,
    strategyN:Number($('f-strategyN').value),streams:picked.length?picked:null},
    channels:{discord:{enabled:$('c-discord-on').checked,webhook:$('c-discord-webhook').value},
      line:{enabled:$('c-line-on').checked,userId:$('c-line-userId').value,token:$('c-line-token').value},
      telegram:{enabled:$('c-telegram-on').checked,chatId:$('c-telegram-chatId').value,botToken:$('c-telegram-botToken').value},
      whatsapp:{enabled:$('c-whatsapp-on').checked,phone:$('c-whatsapp-phone').value,apikey:$('c-whatsapp-apikey').value}}};
  const {status,body}=await api('/api/me',{method:'PUT',body:JSON.stringify(payload)});
  if(status===200){ fillForm(body.profile);
    document.querySelectorAll('input[type=password]').forEach(i=>i.value='');
    $('me-msg').innerHTML='<span class="ok">已儲存。再按各管道「測試」確認收到。</span>'; }
  else $('me-msg').innerHTML='<span class="err">儲存失敗：'+esc(body.error||status)+'</span>';
};
document.querySelectorAll('[data-test]').forEach(btn=>btn.onclick=async()=>{
  const name=btn.dataset.test;
  $('me-msg').textContent='測試 '+name+' 中…';
  const {status,body}=await api('/api/me/test',{method:'POST',body:JSON.stringify({channel:name})});
  $('me-msg').innerHTML=body.ok?'<span class="ok">'+name+' 測試已送出，請確認收到。</span>'
    :'<span class="err">'+name+' 測試失敗：'+esc(body.error||status)+'（先儲存設定；30 秒內只能測一次）</span>';
  loadMe();
});
$('btn-link').onclick=async()=>{
  const link=location.origin+location.pathname+'?code='+code;
  try{ await navigator.clipboard.writeText(link); $('me-msg').innerHTML='<span class="ok">個人連結已複製，存到自己的備忘錄，不要傳給別人。</span>'; }
  catch(e){ $('me-msg').textContent='你的個人連結：'+link; }
};
$('btn-delete').onclick=async()=>{
  if(!confirm('刪除你的個人設定與所有串接密鑰？')) return;
  await api('/api/me',{method:'DELETE'}); code=''; localStorage.removeItem(codeKey);
  $('me-form').classList.add('hidden'); $('me-start').classList.remove('hidden');
};
load(); setInterval(load,60000); loadMe();
const qt=new URLSearchParams(location.search).get('tab'); if(['stats','analysis','me'].includes(qt)) show(qt);
</script></body></html>`;

export default {
  async fetch(request, env) {
    const url = new URL(request.url);
    if (url.pathname === "/" && request.method === "GET")
      return new Response(PAGE, { headers: { "Content-Type": "text/html; charset=utf-8", "Cache-Control": "public, max-age=60" } });
    if (url.pathname === "/api/state" && request.method === "GET") {
      const state = await env.KV.get("state", "json") || { streams: {}, periods: {} };
      return Response.json({ ...state, bot_username: env.TG_BOT_USERNAME || null },
        { headers: { "Cache-Control": "public, max-age=30" } });
    }
    if (url.pathname === "/api/collector/state" && request.method === "POST") return handleCollector(request, env);
    if (url.pathname === "/tg/webhook" && request.method === "POST") return handleTelegram(request, env);
    if (url.pathname.startsWith("/api/me")) return handlePersonal(request, env, url);
    if (url.pathname === "/health") return Response.json({ ok: true, bot_configured: !!env.TG_BOT_TOKEN });
    return new Response("not found", { status: 404 });
  },
};
