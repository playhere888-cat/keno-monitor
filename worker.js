// 彩球網頁版個人版：與空間版（cai-qiu-jian-ce-tong-zhi-zhan）同一模式
// 四分頁即時監控／統計／分析（回測·策略·模擬）／通知設定＋頁尾健康檢查。
// 資料由既有 monitor.py（單一真相來源）每 2 分鐘推彙總狀態到 KV
// （push_state.py slim()：live 與 analysis 分拆，gzip 傳輸）；
// 本 Worker 只做顯示與逐訂閱者比對發送，不重算 streak。
// 唯一保留差異：裝置自動身分（無帳號入口）、每人串自己管道，不顯示擁有者摘要/憑證。
// 憑證存 KV、UI 遮罩、API 永不回明文。無下注連結、不代下單。
// collector 認領制：POST /api/collector/claim 僅 CLAIM_OPEN=1 且 KV 無 hash 時
// 接受一次，只存 SHA-256 hash；auth 只比 KV hash，env COLLECTOR_TOKEN 不再使用。

const MIN_THRESHOLD = 3;
const MAX_THRESHOLD = 12;
const DEFAULT_THRESHOLD = 7;
const DEFAULT_DAILY_CAP = 20;
const PERSONAL_DAILY_CAP = 50;
const TEST_COOLDOWN_MS = 30_000;

const STREAM_CATALOG = [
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
const CHANNELS = ["inapp", "discord", "line", "telegram", "whatsapp"];
const STRATEGY_VARIANTS = [
  ["flat1", "平注單發", 1], ["flat_chase5", "平注追打≤5手", 5],
  ["mart3", "倍投≤3手", 3], ["mart4", "倍投≤4手", 4],
  ["mart5", "倍投≤5手", 5], ["mart6", "倍投≤6手", 6],
];
export function strategyCap(variant) {
  const v = STRATEGY_VARIANTS.find(([id]) => id === variant);
  return v ? v[2] : 6;
}
const OPPOSITE = { "大": "小", "小": "大", "單": "雙", "雙": "單" };


// ---- 資料層：D1 優先、KV 備援（2026-12-24 額度優化）----
// KV write/list 免費各 1,000/日太緊；D1 免費寫入 100,000/日。kv_store 表以
// key-value 形式存原 KV 資料（state/analysis/訂閱者/推播/VAPID 全同格式），
// 讀不到 D1 時回退讀 KV 並回填，舊訂閱者零遷移遺失；delete 寫墓碑防 KV 復活。
let d1Ready = null;
// KV 節流（2026-12-26 KV 50% 警告）：D1 上線後 KV 只剩舊資料遷移備援。
// 新 key（views/viewed/space 等）從未寫過 KV，D1 miss 不回退；舊 key miss
// 記負快取 6 小時，同 isolate 不重複打 KV read；list 只在 D1 全空（種子化）
// 時才打 KV list（免費 list 1,000/日），避免每次 list 都燒額度。
const KV_LEGACY = /^(me:|sub:|idx:|state$|analysis$|vapid|collector)/;
const kvMissCache = new Map();
function store(env) {
  if (!env.DB) return env.KV;
  const db = env.DB;
  const ready = () => d1Ready || (d1Ready = db.prepare(
    "CREATE TABLE IF NOT EXISTS kv_store (k TEXT PRIMARY KEY, v TEXT, exp INTEGER)").run()
    .catch(e => { d1Ready = null; throw e; })); // 失敗不快取，下個請求重試
  const parse = (raw, type) => type === "json" ? JSON.parse(raw) : raw;
  return {
    async get(key, type) {
      await ready();
      const row = await db.prepare("SELECT v, exp FROM kv_store WHERE k = ?").bind(key).first();
      if (row) {
        if (row.exp === -1) return null; // 墓碑：已刪除，不回退 KV
        if (row.exp && row.exp * 1000 < Date.now()) return null;
        return parse(row.v, type);
      }
      if (env.KV && KV_LEGACY.test(key) && (kvMissCache.get(key) || 0) < Date.now()) {
        const raw = await env.KV.get(key);
        if (raw == null) kvMissCache.set(key, Date.now() + 6 * 3600e3);
        if (raw != null) {
          await db.prepare("INSERT OR IGNORE INTO kv_store (k, v, exp) VALUES (?, ?, NULL)")
            .bind(key, raw).run();
          return parse(raw, type);
        }
      }
      return null;
    },
    async put(key, value, opts = {}) {
      await ready();
      const exp = opts.expirationTtl ? Math.floor(Date.now() / 1000) + opts.expirationTtl : null;
      await db.prepare("INSERT INTO kv_store (k, v, exp) VALUES (?, ?, ?) " +
        "ON CONFLICT(k) DO UPDATE SET v = excluded.v, exp = excluded.exp")
        .bind(key, String(value), exp).run();
    },
    // 計數器加一。加一和上限在同一句完成，同時來很多個請求也不會少算或超過；到上限回 null 且不寫入
    async bump(key, { expirationTtl, cap = Number.MAX_SAFE_INTEGER } = {}) {
      await ready();
      const exp = expirationTtl ? Math.floor(Date.now() / 1000) + expirationTtl : null;
      const row = await db.prepare("INSERT INTO kv_store (k, v, exp) VALUES (?, '1', ?) " +
        "ON CONFLICT(k) DO UPDATE SET v = CAST(CAST(kv_store.v AS INTEGER) + 1 AS TEXT), exp = excluded.exp " +
        "WHERE CAST(kv_store.v AS INTEGER) < ? RETURNING v").bind(key, exp, cap).first();
      return row ? Number(row.v) : null;
    },
    async delete(key) {
      await ready();
      await db.prepare("INSERT INTO kv_store (k, v, exp) VALUES (?, '', -1) " +
        "ON CONFLICT(k) DO UPDATE SET v = '', exp = -1").bind(key).run();
    },
    async list({ prefix = "" } = {}) {
      await ready();
      const { results } = await db.prepare(
        "SELECT k, exp FROM kv_store WHERE k LIKE ?").bind(prefix + "%").all();
      const now = Math.floor(Date.now() / 1000);
      const names = new Set(results.filter(r => r.exp !== -1 && !(r.exp && r.exp < now)).map(r => r.k));
      const tomb = new Set(results.filter(r => r.exp === -1).map(r => r.k));
      if (env.KV && names.size === 0 && tomb.size === 0) {
        const kvList = await env.KV.list({ prefix });
        for (const { name } of kvList.keys) {
          if (names.has(name) || tomb.has(name)) continue;
          const raw = await env.KV.get(name);
          if (raw != null) {
            await db.prepare("INSERT OR IGNORE INTO kv_store (k, v, exp) VALUES (?, ?, NULL)")
              .bind(name, raw).run();
            names.add(name);
          }
        }
      }
      return { keys: [...names].map(name => ({ name })) };
    },
  };
}
export { store as _storeForTest };

// ---- Telegram 訂閱（第一階段，門檻範圍與空間一致 3–12） ----
export function normalizeSettings(s = {}) {
  const t = Number.isInteger(s.threshold) ? s.threshold : DEFAULT_THRESHOLD;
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
        return { type: "error", message: `門檻請用 ${MIN_THRESHOLD}–${MAX_THRESHOLD}，例如 /threshold 7` };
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
  "/start 訂閱（預設連7期、首次觸發、每日上限20）",
  "/threshold 3–12 設定門檻",
  "/mode both|same|alt 一樣/交替模式",
  "/continue on|off 延續每期通知（預設 off）",
  "/cap 1–50 每日通知上限",
  "/status 看目前設定",
  "/stop 退訂（刪除你的設定）",
  "",
  "18+。本服務僅供統計娛樂，回測顯示連期無正期望規律，不提供下注建議。",
].join("\n");

// ---- 個人版（欄位與空間版「我的通知」一致＋每日上限/延續防洗版） ----
const STREAM_MODES = ["both", "display", "notify", "off"];
export function normalizePersonal(s = {}) {
  const t = Number.isInteger(s.threshold) ? s.threshold : DEFAULT_THRESHOLD;
  const threshold = Math.min(MAX_THRESHOLD, Math.max(MIN_THRESHOLD, t));
  const nearRaw = Number.isInteger(s.nearThreshold) ? s.nearThreshold : 6;
  const sn = Number.isInteger(s.strategyN) ? s.strategyN : DEFAULT_THRESHOLD;
  // 每種顯示/通知模式；舊版 streams 陣列（通知篩選）轉換：選中=兩者、未選=只顯示
  const streamModes = {};
  for (const [id] of STREAM_CATALOG) {
    const m = s.streamModes?.[id];
    if (STREAM_MODES.includes(m)) streamModes[id] = m;
    else if (Array.isArray(s.streams))
      streamModes[id] = s.streams.includes(id) ? "both" : "display";
    else streamModes[id] = "both";
  }
  const notifyStreams = STREAM_CATALOG.map(([id]) => id)
    .filter(id => streamModes[id] === "both" || streamModes[id] === "notify");
  return {
    enabled: s.enabled !== false,
    threshold,
    nearThreshold: Math.min(Math.max(2, nearRaw), Math.max(2, threshold - 1)),
    modeSame: s.modeSame !== false,
    modeAlt: s.modeAlt !== false,
    continueNotify: s.continueNotify !== false, // 預設達門檻後每期通知（同空間）
    dailyCap: Math.min(200, Math.max(1, Number.isInteger(s.dailyCap) ? s.dailyCap : PERSONAL_DAILY_CAP)),
    streamModes,
    streams: notifyStreams.length === STREAM_CATALOG.length ? null : notifyStreams,
    strategyEnabled: s.strategyEnabled === true,
    strategyN: Math.min(9, Math.max(3, sn)),
    strategyVariant: STRATEGY_VARIANTS.some(([id]) => id === s.strategyVariant)
      ? s.strategyVariant : "mart6",
    lineBackup: s.lineBackup === true, // LINE 只當手機推播的備援，省免費則數
  };
}

// 個人版判定：去重靠 sentKeys（stream|mode|period），不靠 prevPeriod，
// 派送失敗的管道下一輪 collector 推送可重試；建立/儲存時 seed 當下命中避免補發舊訊號。
// 策略訊號同空間：連 N 期一樣押反邊進場、延續標追打手數、追滿上限停。
export function evaluatePersonal(settings, state, sentKeys, todayCount) {
  const cfg = normalizePersonal(settings);
  const out = [];
  if (!cfg.enabled || todayCount >= cfg.dailyCap) return out;
  const cap = strategyCap(cfg.strategyVariant);
  for (const [id, st] of Object.entries(state.streams || {})) {
    if (!STREAM_IDS.has(id)) continue;
    const mode = cfg.streamModes[id];
    if (mode !== "both" && mode !== "notify") continue;
    const game = id.split(".")[0];
    const period = state.periods?.[game];
    if (!period) continue;
    const checks = [];
    if (cfg.modeSame) checks.push(["連續一樣", st.same]);
    if (cfg.modeAlt) checks.push(["連續交替", st.alt]);
    for (const [modeName, len] of checks) {
      const hit = cfg.continueNotify ? len >= cfg.threshold : len === cfg.threshold;
      if (hit) {
        const key = `${id}|${modeName}|${period}`;
        if (!sentKeys.has(key))
          out.push({ stream: id, name: st.name, mode: modeName, length: len,
                     last: st.last, period, key });
      }
      if (todayCount + out.length >= cfg.dailyCap) return out;
    }
    // 策略定版：連期進場反邊、輸加倍、贏停手、等下一次連期；交替買中斷邊
    if (cfg.strategyEnabled && st.last) {
      const altMode = !(st.same >= cfg.strategyN) && (st.alt || 0) >= cfg.strategyN;
      const streak = altMode ? st.alt : st.same;
      if (streak >= cfg.strategyN) {
        const hand = streak - cfg.strategyN + 1;
        if (hand <= cap) {
          const key = `strategy|${id}|${period}`;
          if (!sentKeys.has(key))
            out.push({ stream: id, name: st.name, mode: "策略訊號",
                       length: streak, last: st.last, period, key, strategy: true,
                       altMode, hand, cap,
                       betUnits: cfg.strategyVariant.startsWith("mart") ? 2 ** (hand - 1) : 1,
                       direction: altMode ? st.last : (OPPOSITE[st.last] || ""),
                       variant: cfg.strategyVariant });
        }
        if (todayCount + out.length >= cfg.dailyCap) return out;
      }
    }
  }
  return out;
}

// 精簡文案（2026-12-24 使用者：刪除多餘的字）：一行看完，警語最短一句。
export function formatHitLine(h) {
  if (h.text) return h.text;
  const meta = h.period ? `（期別${h.period}）` : "";
  if (h.strategy)
    return `🎱 ${h.name}｜${h.altMode ? "交替" : "連" + h.last} ${h.length}期・策略第${h.hand}/${h.cap}手，注碼${h.betUnits || 1}單位，買${h.direction}${meta}`;
  if (h.mode === "連續交替")
    return `🎱 ${h.name}｜交替 ${h.length}期，最新${h.last}${meta}`;
  return `🎱 ${h.name}｜連${h.last} ${h.length}期${meta}`;
}

export function formatHits(hits) {
  return hits.map(formatHitLine).join("\n") + "\n僅統計，不提供下注建議。";
}

const VALIDATORS = {
  inapp: () => true,
  discord: c => /^https:\/\/(discord\.com|discordapp\.com)\/api\/webhooks\/\d+\/[\w-]+$/.test(c.webhook || ""),
  line: c => /^U[0-9a-f]{32}$/.test(c.userId || "") && (c.token || "").length >= 20,
  telegram: c => /^-?\d+$/.test(String(c.chatId || "")) &&
    (!c.botToken || /^\d+:[\w-]{30,}$/.test(c.botToken)),
  whatsapp: c => /^\+?\d{8,15}$/.test(c.phone || "") && (c.apikey || "").length >= 4,
};
const SECRET_FIELDS = {
  inapp: [], discord: ["webhook"], line: ["userId", "token"],
  telegram: ["chatId", "botToken"], whatsapp: ["phone", "apikey"],
};

const CRED_LABEL = { discord: "Discord Webhook 網址", line: "LINE userId 與 channel access token",
  telegram: "Telegram chat id（bot token 可留空）", whatsapp: "WhatsApp 號碼與 CallMeBot apikey" };
export function credError(name, cfg = {}) {
  const missing = SECRET_FIELDS[name].filter(f => !(cfg[f] || "").toString().trim());
  if (name === "telegram" && missing.includes("chatId"))
    return "Telegram 還缺 chat id：對 bot 傳 /start 後取得數字 chat id 貼上再儲存";
  if (missing.length && name !== "telegram")
    return `${CRED_LABEL[name]}還沒填完整：缺 ${missing.join("、")}，填好再按儲存`;
  const fmt = { discord: "Discord Webhook 網址格式不對：要 https://discord.com/api/webhooks/數字/英數 這種完整網址，請重新複製貼上",
    line: "LINE 憑證格式不對：userId 要 U 開頭加 32 位英數、token 至少 20 字，請確認貼的是 Messaging API 的值",
    telegram: "Telegram 憑證格式不對：chat id 要數字，bot token 要「數字:英數」格式（可留空用共用 bot）",
    whatsapp: "WhatsApp 憑證格式不對：號碼要含國碼 8–15 位數字、apikey 至少 4 字" };
  return fmt[name] || `${name} 憑證格式不正確`;
}
export function channelConfigured(name, cfg = {}) {
  return VALIDATORS[name] ? VALIDATORS[name](cfg) : false;
}
// 站內紀錄預設開、其他管道預設關
const channelEnabled = (name, cfg = {}) =>
  name === "inapp" ? cfg.enabled !== false : cfg.enabled === true;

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
      enabled: channelEnabled(name, c),
      configured: channelConfigured(name, c),
      masked: Object.fromEntries(SECRET_FIELDS[name].map(f => [f, mask(c[f])])),
      status: c.status || null,
    };
  }
  return { settings: normalizePersonal(profile.settings), channels,
           deliveries: (profile.deliveries || []).slice(0, 30),
           createdAt: profile.createdAt || null,
           pushSubs: Array.isArray(profile.pushSubs) ? profile.pushSubs.length : 0,
           lastPush: profile.lastPush || null };
}

// 合併前端送來的管道設定：空字串=保留原值、null=清除、非空=更新（驗證格式）。
export function mergeChannels(existing = {}, incoming = {}) {
  const out = {};
  for (const name of CHANNELS) {
    const prev = existing[name] || {};
    const inc = incoming[name] || {};
    const merged = { ...prev, enabled: channelEnabled(name, inc) };
    for (const f of SECRET_FIELDS[name]) {
      if (inc[f] === null) delete merged[f];
      else if (typeof inc[f] === "string" && inc[f].trim()) merged[f] = inc[f].trim();
    }
    // 管道開啟但還沒填憑證 = 待串接，不是錯誤，照常儲存（派送時未串接自動跳過）。
    // 只有「有填但格式不對/只填一半」才擋下，並講清缺什麼。
    const typed = SECRET_FIELDS[name].some(f => typeof inc[f] === "string" && inc[f].trim());
    if (merged.enabled && typed && !channelConfigured(name, merged))
      return { error: credError(name, merged) };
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
  const normalized = String(code || "").trim().toLowerCase();
  if (!/^k[0-9a-f]{32}$/.test(normalized)) return null;
  return "me:" + await sha256hex(normalized);
}

function taipeiDate(d = new Date()) {
  return new Intl.DateTimeFormat("en-CA", { timeZone: "Asia/Taipei" }).format(d);
}

// ---- 各管道發送（固定官方端點，webhook 主機已驗證） ----
// 每個請求都有逾時，單一管道卡住不拖累其他管道。retry=true 表示暫時性失敗、值得補送；
// 憑證錯誤等 4xx 重送也沒用，不補送。
const SEND_TIMEOUT_MS = 8000;
const sleep = ms => new Promise(res => setTimeout(res, ms));
async function sendRequest(tag, url, init = {}, timeout = SEND_TIMEOUT_MS) {
  try {
    const r = await fetch(url, { ...init, signal: AbortSignal.timeout(timeout) });
    const text = await r.text().catch(() => "");
    let body = {};
    try { body = JSON.parse(text) || {}; } catch {}
    const after = Number(r.headers.get("Retry-After") ?? body.retry_after ?? body.parameters?.retry_after);
    return { ok: r.ok, status: r.status, text, body, error: r.ok ? null : `${tag}_http_${r.status}`,
             retry: r.status === 429 || r.status >= 500, waitMs: after > 0 ? after * 1000 : 500 };
  } catch (e) {
    const timedOut = e?.name === "TimeoutError";
    return { ok: false, status: 0, text: "", body: {}, retry: true, timedOut, waitMs: 500,
             error: `${tag}_${timedOut ? "timeout" : "network"}` };
  }
}
// 暫時性失敗馬上補送一次；要等太久或已逾時就留到下次推送再補。
async function withRetry(send) {
  const started = Date.now();
  const res = await send();
  if (res.ok || !res.retry || res.timedOut || res.waitMs > 3000 || Date.now() - started > 4000) return res;
  await sleep(res.waitMs);
  return send();
}
const jsonPost = (body, headers = {}) => ({ method: "POST",
  headers: { "Content-Type": "application/json", ...headers }, body: JSON.stringify(body) });
const sendDiscord = (cfg, text) => sendRequest("discord", cfg.webhook, jsonPost({ content: text }));
// X-Line-Retry-Key：同一則重送時 LINE 只會收一次（409 = 先前已收下），不重複扣則數
async function sendLine(cfg, text, id = crypto.randomUUID()) {
  const res = await sendRequest("line", "https://api.line.me/v2/bot/message/push",
    jsonPost({ to: cfg.userId, messages: [{ type: "text", text }] },
      { Authorization: `Bearer ${cfg.token}`, "X-Line-Retry-Key": id }));
  if (res.status === 409) return { ...res, ok: true, error: null, retry: false };
  if (res.status === 429 && /monthly limit/i.test(res.body.message || ""))
    return { ...res, error: "line_monthly_limit", retry: false };
  return res;
}
async function sendTelegramCfg(env, cfg, text) {
  const token = cfg.botToken || env.TG_BOT_TOKEN;
  if (!token) return { ok: false, error: "bot_not_configured" };
  const res = await sendRequest("telegram", `https://api.telegram.org/bot${token}/sendMessage`,
    jsonPost({ chat_id: cfg.chatId, text }));
  const ok = res.ok && res.body.ok === true;
  return { ...res, ok, error: ok ? null : res.body.description || res.error };
}
// CallMeBot 回應慢且無法去重：等久一點，逾時不補送以免重複
async function sendWhatsapp(cfg, text) {
  const q = new URLSearchParams({ phone: cfg.phone, text, apikey: cfg.apikey });
  const res = await sendRequest("callmebot", `https://api.callmebot.com/whatsapp.php?${q}`, {}, 12000);
  const ok = res.ok && !(/error/i.test(res.text) && !/queued/i.test(res.text));
  return { ...res, ok, error: ok ? null : "callmebot_failed", retry: res.retry && !res.timedOut };
}
const SENDERS = { discord: (env, c, t) => sendDiscord(c, t), line: (env, c, t, id) => sendLine(c, t, id),
                  telegram: sendTelegramCfg, whatsapp: (env, c, t) => sendWhatsapp(c, t) };

async function tgSend(env, chatId, text) {
  return sendTelegramCfg(env, { chatId }, text);
}

// ---- Web Push（PWA 手機跳通知）：VAPID + RFC8291 aes128gcm ----
// VAPID 私鑰只存 KV（push:vapid），由 collector 認證端點寫入，不進 repo/聊天。
const VAPID_KV_KEY = "push:vapid";
export function b64urlEncode(bytes) {
  let s = ""; for (const b of new Uint8Array(bytes)) s += String.fromCharCode(b);
  return btoa(s).replace(/\+/g, "-").replace(/\//g, "_").replace(/=+$/, "");
}
export function b64urlDecode(str) {
  const s = String(str).replace(/-/g, "+").replace(/_/g, "/");
  const bin = atob(s + "=".repeat((4 - s.length % 4) % 4));
  return Uint8Array.from(bin, c => c.charCodeAt(0));
}
async function hkdf(ikm, salt, info, len) {
  const key = await crypto.subtle.importKey("raw", ikm, "HKDF", false, ["deriveBits"]);
  return new Uint8Array(await crypto.subtle.deriveBits(
    { name: "HKDF", hash: "SHA-256", salt, info: new TextEncoder().encode(info) }, key, len * 8));
}
export async function encryptPushPayload(subscription, payloadText) {
  const receiverPub = b64urlDecode(subscription.keys.p256dh);
  const auth = b64urlDecode(subscription.keys.auth);
  const eph = await crypto.subtle.generateKey({ name: "ECDH", namedCurve: "P-256" }, true, ["deriveBits"]);
  const senderPub = new Uint8Array(await crypto.subtle.exportKey("raw", eph.publicKey));
  const receiverKey = await crypto.subtle.importKey("raw", receiverPub,
    { name: "ECDH", namedCurve: "P-256" }, false, []);
  const shared = new Uint8Array(await crypto.subtle.deriveBits(
    { name: "ECDH", public: receiverKey }, eph.privateKey, 256));
  const info = new Uint8Array([...new TextEncoder().encode("WebPush: info\0"),
    ...receiverPub, ...senderPub]);
  const ikmKey = await crypto.subtle.importKey("raw", shared, "HKDF", false, ["deriveBits"]);
  const ikm = new Uint8Array(await crypto.subtle.deriveBits(
    { name: "HKDF", hash: "SHA-256", salt: auth, info }, ikmKey, 256));
  const salt = crypto.getRandomValues(new Uint8Array(16));
  const cek = await hkdf(ikm, salt, "Content-Encoding: aes128gcm\0", 16);
  const nonce = await hkdf(ikm, salt, "Content-Encoding: nonce\0", 12);
  const plain = new Uint8Array([...new TextEncoder().encode(payloadText), 2]);
  const aesKey = await crypto.subtle.importKey("raw", cek, "AES-GCM", false, ["encrypt"]);
  const cipher = new Uint8Array(await crypto.subtle.encrypt(
    { name: "AES-GCM", iv: nonce }, aesKey, plain));
  const header = new Uint8Array(16 + 4 + 1 + senderPub.length);
  header.set(salt, 0);
  new DataView(header.buffer).setUint32(16, 4096);
  header[20] = senderPub.length;
  header.set(senderPub, 21);
  return new Uint8Array([...header, ...cipher]);
}
let vapidCache = null;
async function vapidJwt(env, endpoint) {
  const vapid = vapidCache || (vapidCache = await store(env).get(VAPID_KV_KEY, "json"));
  if (!vapid?.publicKey || !vapid?.privateJwk) return null;
  const enc = o => b64urlEncode(new TextEncoder().encode(JSON.stringify(o)));
  const unsigned = enc({ typ: "JWT", alg: "ES256" }) + "." + enc({
    aud: new URL(endpoint).origin,
    exp: Math.floor(Date.now() / 1000) + 12 * 3600,
    sub: "https://keno-monitor.playhere888.workers.dev/",
  });
  const key = await crypto.subtle.importKey("jwk", vapid.privateJwk,
    { name: "ECDSA", namedCurve: "P-256" }, false, ["sign"]);
  const sig = await crypto.subtle.sign({ name: "ECDSA", hash: "SHA-256" }, key,
    new TextEncoder().encode(unsigned));
  return { jwt: unsigned + "." + b64urlEncode(sig), publicKey: vapid.publicKey };
}
export async function sendWebPush(env, subscription, payload) {
  const v = await vapidJwt(env, subscription.endpoint);
  if (!v) return { ok: false, status: 0, error: "vapid_not_configured" };
  const body = await encryptPushPayload(subscription, JSON.stringify(payload));
  const res = await sendRequest("push", subscription.endpoint, { method: "POST", body,
    headers: { "Authorization": `vapid t=${v.jwt}, k=${v.publicKey}`,
      "Content-Encoding": "aes128gcm", "Content-Type": "application/octet-stream",
      "TTL": "3600", "Urgency": "high" } });
  return { ...res, gone: res.status === 404 || res.status === 410 };
}
// 對個人訂閱的所有裝置同時發 Web Push；失效訂閱（404/410）自動清理。
// retry：沒有任何裝置送達、且有裝置是暫時性失敗。
export function pushHostKind(endpoint) {
  try { const h = new URL(endpoint).hostname;
    if (h.endsWith("push.apple.com")) return "apple";
    if (h.includes("googleapis.com") || h.includes("fcm.googleapis.com")) return "google";
    if (h.includes("mozilla.com")) return "mozilla";
    return "other"; } catch { return "other"; }
}
export async function sendPushToProfile(env, profile, payload) {
  const subs = Array.isArray(profile.pushSubs) ? profile.pushSubs : [];
  const results = await Promise.all(subs.map(sub => withRetry(() => sendWebPush(env, sub, payload))
    .catch(e => ({ ok: false, status: 0, error: String(e).slice(0, 80) }))));
  profile.pushSubs = subs.filter((_, i) => !results[i].gone);
  const sent = results.filter(r => r.ok).length;
  // 逐裝置診斷（遮罩：只留推播服務類型與 HTTP 狀態，不留 endpoint/金鑰）
  const devices = subs.map((sub, i) => ({ kind: pushHostKind(sub.endpoint),
    status: results[i].status || 0, ok: !!results[i].ok,
    error: results[i].ok ? null : (results[i].error || "send_failed") }));
  profile.lastPush = { at: new Date().toISOString(), sent, subs: subs.length, devices };
  return { sent, failed: subs.length - sent, subs: subs.length, devices,
           removed: subs.length - profile.pushSubs.length,
           retry: !sent && results.some(r => r.retry) };
}
export function validPushSubscription(sub) {
  try {
    const u = new URL(sub?.endpoint || "");
    return u.protocol === "https:" &&
      b64urlDecode(sub.keys.p256dh).length === 65 &&
      b64urlDecode(sub.keys.auth).length >= 16;
  } catch { return false; }
}

// KV 免費額度：list/write 各 1,000/日（帳號共用）。collector 每 2 分鐘推送若每次
// list me:/sub:（2×720=1,440/日）必爆 list；改索引 key 維護名單，派送只讀索引。
// 索引不存在時 list 一次種子化，之後建立/刪除時同步更新索引。
async function getIndex(env, idxKey, prefix) {
  const idx = await store(env).get(idxKey, "json");
  if (Array.isArray(idx)) return idx;
  const list = await store(env).list({ prefix });
  const keys = list.keys.map(k => k.name);
  await store(env).put(idxKey, JSON.stringify(keys));
  return keys;
}
async function indexAdd(env, idxKey, key) {
  const idx = await store(env).get(idxKey, "json");
  if (!Array.isArray(idx) || idx.includes(key)) return; // 未種子化時下次派送 list 會含新 key
  await store(env).put(idxKey, JSON.stringify([...idx, key]));
}
async function indexRemove(env, idxKey, key) {
  const idx = await store(env).get(idxKey, "json");
  if (!Array.isArray(idx) || !idx.includes(key)) return;
  await store(env).put(idxKey, JSON.stringify(idx.filter(k => k !== key)));
}

// 對單一訂閱者派送：所有管道同時送，互不等待。
// 去重：新命中靠 sentKeys；某管道暫時失敗時把完整命中記進 profile.retry，下次推送
// 只補送那個管道。進下一期/連續中斷也不放棄（2026-12-24 對帳：舊版只補仍成立的
// 命中，2–5 分鐘後新期一到就丟棄＝漏發）；上限 6 次/60 分鐘，逾期標 failed 留紀錄。
// 舊資料沒有 retry 欄位，所以上線當下不會重送歷史通知。
// 一次性提醒（2026-12-24 使用者：改完跳一次提醒給有訂閱的人）：
// 只發給公告時刻前已建立的訂閱者，sentKeys 去重只發一次，失敗走既有 retry。
export const ANNOUNCE = {
  key: "announce|unified-public-20261224",
  cutoff: "2026-12-24T15:15:00+08:00",
  text: "🎱 通知已統一公用版，各自設定各自收到",
};
export function announceHit(profile) {
  if (!profile?.settings?.enabled) return null;
  if ((profile.sentKeys || []).includes(ANNOUNCE.key)) return null;
  if (profile.createdAt && profile.createdAt >= ANNOUNCE.cutoff) return null;
  return { key: ANNOUNCE.key, name: "通知統一公用版", mode: "公告",
           length: 0, last: "", period: "", text: ANNOUNCE.text };
}

// 通知補送退避（2026-12-25 修正補足）：失敗後 1→2→4→8→16 分鐘再補，
// 上限 6 次/60 分鐘不變；退避期內 collector 推送不重打管道。
export const RETRY_BACKOFF_MS = [60e3, 120e3, 240e3, 480e3, 960e3];
export function retryNextAttemptAt(attempts, now = Date.now()) {
  return now + RETRY_BACKOFF_MS[Math.min(attempts, RETRY_BACKOFF_MS.length - 1)];
}
async function dispatchProfile(env, key, state, today) {
  const profile = await store(env).get(key, "json");
  if (!profile) return { gone: true };
  if (!profile.settings?.enabled) return {};
  const count = profile.countDate === today ? (profile.count || 0) : 0;
  const ann = announceHit(profile);
  const fresh = [...(ann ? [ann] : []),
    ...evaluatePersonal(profile.settings, state, new Set(profile.sentKeys || []), count)];
  const retry = profile.retry || {}, hadRetry = Object.keys(retry).length > 0;
  if (!fresh.length && !hadRetry) return { active: true };
  const current = new Map(hadRetry ? evaluatePersonal({ ...profile.settings, dailyCap: 200 },
    state, new Set(), 0).map(h => [h.key, h]) : []);
  const retryExpired = name => {
    const r = retry[name];
    return r && ((r.attempts || 0) >= 6 ||
      (r.since && Date.now() - r.since > 3600000));
  };

  const send = async (name, cfg, hits, id) => {
    if (name === "inapp") {
      const push = await sendPushToProfile(env, profile, {
        title: "🎱 彩球通知",
        body: hits.map(formatHitLine).join("\n"),
        url: "/?tab=notify", tag: "keno-" + hits[0].key,
      });
      return { ok: true, retry: push.retry, result: push.sent ? "sent" : "recorded" };
    }
    const res = await withRetry(() => SENDERS[name](env, cfg, formatHits(hits), id))
      .catch(e => ({ ok: false, error: String(e).slice(0, 120) }));
    return { ...res, result: res.ok ? "sent" : "failed" };
  };
  const jobs = [], subsBefore = profile.pushSubs || [];
  let phone = null; // 這批新命中的手機推播結果
  for (const name of CHANNELS) { // inapp 排第一，LINE 備援才等得到它
    const cfg = profile.channels?.[name] || {};
    if (!channelEnabled(name, cfg) || !channelConfigured(name, cfg)) continue;
    const stored = new Map((retry[name]?.hits || []).map(h => [h.key, h]));
    const backingOff = retry[name]?.nextAttemptAt && Date.now() < retry[name].nextAttemptAt;
    const again = retryExpired(name) || backingOff ? []
      : (retry[name]?.keys || []).map(k => stored.get(k) || current.get(k)).filter(Boolean);
    const sentCh = new Set(profile.sentByChannel?.[name] || []);
    const pending = fresh.filter(h => !sentCh.has(h.key));
    if (again.length) {
      const id = again.length === retry[name].keys.length ? retry[name].id : crypto.randomUUID();
      jobs.push({ name, hits: again, id, again: true, res: send(name, cfg, again, id) });
    }
    if (!pending.length) continue;
    const id = crypto.randomUUID();
    let res;
    if (name === "line" && profile.settings.lineBackup && phone)
      res = phone.then(p => p.result === "sent" ? { ok: true, result: "saved" } : send(name, cfg, pending, id));
    else res = send(name, cfg, pending, id);
    if (name === "inapp") phone = res;
    jobs.push({ name, hits: pending, id, res });
  }
  if (!jobs.length && !hadRetry) return { active: true };
  // retry 逾期/次數用完：清掉並在紀錄標 failed，不無限重送也不無聲消失
  const expiredNames = CHANNELS.filter(n => retry[n] && retryExpired(n));
  for (const job of jobs) job.res = await job.res;

  // 送出期間使用者可能改了設定或取消訂閱：重讀後只併入派送欄位，不覆蓋設定、不復活已刪除
  const live = await store(env).get(key, "json");
  if (!live) return { gone: true };
  const at = new Date().toISOString(), firsts = jobs.filter(j => !j.again);
  const removed = new Set(subsBefore.filter(x => !profile.pushSubs.includes(x)).map(x => x.endpoint));
  if (removed.size) live.pushSubs = (live.pushSubs || []).filter(x => !removed.has(x.endpoint));
  if (profile.lastPush) live.lastPush = profile.lastPush;
  live.sentByChannel = live.sentByChannel || {};
  live.deliveries = live.deliveries || [];
  delete live.retry;
  for (const name of CHANNELS)  // 退避中未嘗試的補送原樣保留，不被本輪清掉
    if (retry[name] && !retryExpired(name) && retry[name].nextAttemptAt &&
        Date.now() < retry[name].nextAttemptAt &&
        !jobs.some(j => j.name === name && j.again))
      (live.retry = live.retry || {})[name] = retry[name];
  for (const { name, hits, id, again, res } of jobs) {
    const keys = hits.map(h => h.key);
    if (res.ok) live.sentByChannel[name] =
      [...new Set([...(live.sentByChannel[name] || []), ...keys])].slice(-300);
    if (res.retry && (name === "inapp" || !res.ok)) {
      live.retry = live.retry || {};
      const other = live.retry[name];
      const prevRetry = retry[name] || {};
      live.retry[name] = {
        id: other ? crypto.randomUUID() : id,
        keys: [...new Set([...(other?.keys || []), ...keys])],
        hits: [...(other?.hits || []), ...hits.filter(h => !(other?.keys || []).includes(h.key))],
        attempts: again ? (prevRetry.attempts || 0) + 1 : (other?.attempts || 0),
        since: prevRetry.since || other?.since || Date.now(),
        nextAttemptAt: retryNextAttemptAt(
          again ? (prevRetry.attempts || 0) + 1 : (other?.attempts || 0)),
      };
    }
    if (name !== "inapp" && res.result !== "saved" && live.channels?.[name])
      live.channels[name].status = { ok: res.ok, error: res.ok ? null : (res.error || "send_failed"), at };
    if (again) for (const d of live.deliveries) // 補送成功：更新原本那筆紀錄
      if (hits.some(h => h.name === d.name && h.mode === d.mode && h.period === d.period))
        d.results = { ...d.results, [name]: res.result };
  }
  if (firsts.length) {
    live.sentKeys = [...new Set([...(live.sentKeys || []), ...fresh.map(h => h.key)])].slice(-300);
    const results = Object.fromEntries(firsts.map(j => [j.name, j.res.result]));
    live.deliveries = [...fresh.map(h => ({
      at, name: h.name, mode: h.mode, length: h.length, last: h.last,
      period: h.period, strategy: !!h.strategy, results,
    })), ...live.deliveries].slice(0, 50);
    if (firsts.some(j => j.res.ok)) { live.countDate = today; live.count = count + fresh.length; }
  }
  for (const name of expiredNames) {
    for (const d of live.deliveries)
      if ((retry[name].keys || []).some(k => k.endsWith("|" + d.period)) &&
          d.results?.[name] === "failed")
        d.results = { ...d.results, [name]: "failed_expired" };
    if (live.channels?.[name])
      live.channels[name].status = { ok: false, error: "retry_expired", at };
  }
  await store(env).put(key, JSON.stringify(live));
  return { active: true, notified: jobs.some(j => j.res.ok), expired: expiredNames.length,
           retryPending: Object.keys(live.retry || {}).length };
}
// 訂閱者每 5 人一批同時派送（Workers 同時對外連線上限 6 條，全部一起開會排隊拖到逾時）。
async function dispatchPersonal(env, state) {
  const today = taipeiDate(), alive = [];
  let profiles = 0, notified = 0, expired = 0;
  const keys = await getIndex(env, "idx:me", "me:");
  for (let i = 0; i < keys.length; i += 5) {
    const batch = keys.slice(i, i + 5);
    const done = await Promise.all(batch.map(k => dispatchProfile(env, k, state, today)
      .catch(e => { console.error("dispatch_failed", String(e)); return {}; })));
    done.forEach((r, j) => {
      if (!r.gone) alive.push(batch[j]);
      if (r.active) profiles++;
      if (r.notified) notified++;
      expired += r.expired || 0;
    });
  }
  if (alive.length !== keys.length)
    await store(env).put("idx:me", JSON.stringify(alive));
  return { profiles, notified, expired };
}


// ---- 瀏覽人數（2026-12-24 使用者追加）----
// 定義：今日瀏覽人數＝台北日期內不重複裝置數；累計瀏覽人數＝不重複裝置總數。
// 前端隨機裝置碼只送 SHA-256 雜湊後存去重標記，不存 IP/UA/個資；
// 計數器只存總數。網頁版與空間版共用同一池（CORS 開放此端點）。
// 每天最多記 VIEW_DAILY_CAP 台新裝置（每台約寫 4～6 列），之後只讀不寫，
// 資料庫每日免費寫入額度才會留給開獎資料和通知。人數停在上限，隔天重算。
export const VIEW_DAILY_CAP = 2000;
async function bumpCounter(env, key, current, opts = {}) {
  const s = store(env);
  if (s.bump) return s.bump(key, opts);
  if (opts.cap && current >= opts.cap) return null; // 沒有 D1 時退回讀後寫
  await s.put(key, String(current + 1), opts.expirationTtl ? { expirationTtl: opts.expirationTtl } : {});
  return current + 1;
}
const VIEW_CORS = { "Access-Control-Allow-Origin": "*",
  "Access-Control-Allow-Methods": "GET,POST,OPTIONS",
  "Access-Control-Allow-Headers": "Content-Type" };
export async function handleView(request, env) {
  const today = taipeiDate();
  const readCounts = async () => ({
    today: Number(await store(env).get("views:day:" + today)) || 0,
    total: Number(await store(env).get("views:total")) || 0,
    date: today,
  });
  if (request.method === "GET")
    return Response.json({ ok: true, ...(await readCounts()) }, { headers: VIEW_CORS });
  const body = await request.json().catch(() => null);
  const vid = String(body?.vid || "");
  if (!/^[A-Za-z0-9_-]{8,64}$/.test(vid))
    return Response.json({ ok: false, error: "bad_vid" }, { status: 400, headers: VIEW_CORS });
  const hash = (await sha256hex("view:" + vid)).slice(0, 32);
  const dayMark = `viewed:${today}:${hash}`, everMark = `viewed:ever:${hash}`;
  const [seenDay, seenEver] = await Promise.all([
    store(env).get(dayMark), store(env).get(everMark)]);
  const counts = await readCounts();
  if (!seenDay && counts.today < VIEW_DAILY_CAP) {
    const todayN = await bumpCounter(env, "views:day:" + today, counts.today,
      { expirationTtl: 172800, cap: VIEW_DAILY_CAP });
    if (todayN != null) {
      counts.today = todayN;
      await store(env).put(dayMark, "1", { expirationTtl: 172800 });
      if (!seenEver) {
        await store(env).put(everMark, "1");
        counts.total = await bumpCounter(env, "views:total", counts.total);
      }
    }
  }
  return Response.json({ ok: true, ...counts }, { headers: VIEW_CORS });
}

// ---- collector 認領（claim-on-first-use，消除兩邊對字串） ----
// KV 只存 token 的 SHA-256 hash；認領成功後 KV 有 hash 即永久拒絕再認領。
// CLAIM_OPEN var 只在部署認領窗口短暫開 1，認領後推 0 關閉（雙保險）。
const COLLECTOR_HASH_KEY = "collector:token_hash";
const CLAIM_MAX_ATTEMPTS = 5; // 每 IP 每 10 分鐘

function timingSafeEqual(a, b) {
  if (typeof a !== "string" || typeof b !== "string" || a.length !== b.length) return false;
  let diff = 0;
  for (let i = 0; i < a.length; i++) diff |= a.charCodeAt(i) ^ b.charCodeAt(i);
  return diff === 0;
}

export function validCollectorToken(t) {
  return typeof t === "string" && t.length >= 32 && t.length <= 256 &&
    /^[A-Za-z0-9_-]+$/.test(t);
}

async function collectorAuthorized(request, env) {
  const m = /^Bearer\s+(\S+)$/.exec(request.headers.get("Authorization") || "");
  if (!m || !validCollectorToken(m[1])) return false;
  const stored = await store(env).get(COLLECTOR_HASH_KEY);
  if (!stored) return false;
  return timingSafeEqual(await sha256hex(m[1]), stored);
}

async function handleCollectorClaim(request, env) {
  if (String(env.CLAIM_OPEN) !== "1")
    return Response.json({ ok: false, error: "claim_closed" }, { status: 403 });
  if (await store(env).get(COLLECTOR_HASH_KEY))
    return Response.json({ ok: false, error: "already_claimed" }, { status: 409 });
  const body = await request.json().catch(() => null);
  if (!validCollectorToken(body?.token))
    return Response.json({ ok: false, error: "bad_token" }, { status: 400 });
  const ip = request.headers.get("CF-Connecting-IP") || "unknown";
  const bucket = Math.floor(Date.now() / 600000);
  const attemptKey = "claimattempt:" + (await sha256hex(ip)).slice(0, 16) + ":" + bucket;
  const attempts = Number(await store(env).get(attemptKey)) || 0;
  if (attempts >= CLAIM_MAX_ATTEMPTS)
    return Response.json({ ok: false, error: "too_many_claim_attempts" }, { status: 429 });
  await store(env).put(attemptKey, String(attempts + 1), { expirationTtl: 900 });
  // 認領前再查一次，縮小並發窗口（KV 無 CAS，窗口靠 CLAIM_OPEN 短暫開啟控制）
  if (await store(env).get(COLLECTOR_HASH_KEY))
    return Response.json({ ok: false, error: "already_claimed" }, { status: 409 });
  await store(env).put(COLLECTOR_HASH_KEY, await sha256hex(body.token));
  return Response.json({ ok: true, claimed: true });
}

async function handleCollector(request, env) {
  if (!(await collectorAuthorized(request, env)))
    return Response.json({ ok: false, error: "unauthorized" }, { status: 401 });
  let state = null;
  try {
    if ((request.headers.get("Content-Encoding") || "").includes("gzip")) {
      const stream = request.body.pipeThrough(new DecompressionStream("gzip"));
      state = JSON.parse(await new Response(stream).text());
    } else {
      state = await request.json();
    }
  } catch { state = null; }
  if (!state || !state.streams || !state.periods)
    return Response.json({ ok: false, error: "bad_state" }, { status: 400 });
  const prev = await store(env).get("state", "json");
  const analysis = state.analysis || null;
  delete state.analysis;
  // 資料沒變（期號與 streak 全同）不寫 KV、不重派送，省 write 額度；
  // 新期一到 periods 必變，通知即時性不受影響。
  const fingerprint = st => JSON.stringify([st?.periods, st?.streams, st?.latest]);
  const unchanged = prev && fingerprint(prev) === fingerprint(state);
  let analysisHash = prev?.analysisHash || null;
  if (analysis) {
    const { computed_at, ...rest } = analysis;
    analysisHash = await sha256hex(JSON.stringify(rest));
    if (analysisHash !== prev?.analysisHash)
      await store(env).put("analysis", JSON.stringify(analysis));
  }
  if (unchanged) {
    if (analysisHash !== prev.analysisHash) // 只補存 hash，避免下次重寫 analysis
      await store(env).put("state", JSON.stringify({ ...prev, analysisHash }));
    // 資料沒變也要跑派送補 retry，否則暫時失敗要等下一期、舊版還會被丟棄
    const personal = await dispatchPersonal(env, prev);
    return Response.json({ ok: true, unchanged: true, personal, updated_at: prev.updated_at });
  }
  if (analysisHash) state.analysisHash = analysisHash;
  await store(env).put("state", JSON.stringify(state));
  const [tg, personal] = await Promise.all([dispatchTelegram(env, state, prev), dispatchPersonal(env, state)]);
  return Response.json({ ok: true, ...tg, personal, updated_at: state.updated_at });
}

async function dispatchTelegram(env, state, prev) {
  const today = taipeiDate();
  let notified = 0, subs = 0;
  const subKeys = await getIndex(env, "idx:sub", "sub:");
  for (const name of subKeys) {
    const sub = await store(env).get(name, "json");
    if (!sub) continue;
    subs++;
    const sent = new Set(sub.sentKeys || []);
    const count = sub.countDate === today ? (sub.count || 0) : 0;
    const ann = sent.has(ANNOUNCE.key) ? null
      : { key: ANNOUNCE.key, name: "通知統一公用版", mode: "公告", length: 0, last: "", period: "", text: ANNOUNCE.text };
    const hits = [...(ann ? [ann] : []),
      ...evaluateSubscriber(sub.settings, state, prev?.periods, sent, count)];
    if (!hits.length) continue;
    const res = await tgSend(env, sub.chatId, formatHits(hits) + "\n/stop 退訂");
    if (res.ok) {
      notified++;
      sub.sentKeys = [...sent, ...hits.map(h => h.key)].slice(-200);
      sub.countDate = today; sub.count = count + hits.length;
      await store(env).put(name, JSON.stringify(sub));
    } else if (res.status === 403) {
      await store(env).delete(name);
      await indexRemove(env, "idx:sub", name);
    }
  }
  return { subs, notified };
}

async function handleTelegram(request, env) {
  // 沒設定 TG_WEBHOOK_SECRET 就一律不收
  if (!env.TG_WEBHOOK_SECRET ||
      !timingSafeEqual(request.headers.get("X-Telegram-Bot-Api-Secret-Token"), env.TG_WEBHOOK_SECRET))
    return new Response("unauthorized", { status: 401 });
  const update = await request.json().catch(() => null);
  const msg = update?.message;
  if (!msg?.chat?.id || typeof msg.text !== "string") return Response.json({ ok: true });
  const chatId = msg.chat.id;
  const key = `sub:${chatId}`;
  const cmd = parseCommand(msg.text);
  if (cmd.type === "start") {
    const existing = await store(env).get(key, "json");
    if (!existing) {
      await store(env).put(key, JSON.stringify(
        { chatId, settings: normalizeSettings({}), sentKeys: [], count: 0, countDate: taipeiDate() }));
      await indexAdd(env, "idx:sub", key);
    }
    await tgSend(env, chatId, "訂閱完成。\n" + HELP);
  } else if (cmd.type === "stop") {
    await store(env).delete(key);
    await indexRemove(env, "idx:sub", key);
    await tgSend(env, chatId, "已退訂，設定已刪除。");
  } else if (cmd.type === "set") {
    const sub = await store(env).get(key, "json") ||
      { chatId, settings: normalizeSettings({}), sentKeys: [], count: 0, countDate: taipeiDate() };
    sub.settings = normalizeSettings({ ...sub.settings, ...cmd.patch });
    await store(env).put(key, JSON.stringify(sub));
    await indexAdd(env, "idx:sub", key);
    await tgSend(env, chatId, `設定已更新：${JSON.stringify(sub.settings)}`);
  } else if (cmd.type === "status") {
    const sub = await store(env).get(key, "json");
    await tgSend(env, chatId, sub ? `目前設定：${JSON.stringify(normalizeSettings(sub.settings))}` : "尚未訂閱，傳 /start 訂閱。");
  } else if (cmd.type === "error") {
    await tgSend(env, chatId, cmd.message);
  } else {
    await tgSend(env, chatId, HELP);
  }
  return Response.json({ ok: true });
}

// ---- 健康檢查（偵測程式，只讀不改資料；同空間版頁尾入口） ----
export function classifySum(metric, kind, sum, superNum) {
  if (metric === "sum") {
    if (sum === 810 || sum == null) return null;
    return kind === "size" ? (sum > 810 ? "大" : "小") : (sum % 2 ? "單" : "雙");
  }
  if (superNum == null) return null;
  return kind === "size" ? (superNum >= 41 ? "大" : "小") : (superNum % 2 ? "單" : "雙");
}
export function streaksOf(seq) {
  let same = 0, alt = 0, prev = null;
  for (const v of seq) {
    if (v == null) { same = 0; alt = 0; }
    else if (prev == null) { same = 1; alt = 1; }
    else if (v === prev) { same += 1; alt = 1; }
    else { same = 1; alt += 1; }
    prev = v;
  }
  return [same, alt];
}
// decodeEpisodes／simulateEpisodes 會原樣嵌進頁面給前端用（見 PAGE），
// 函式內不得引用外部變數或宣告具名內部函式。
export function decodeEpisodes(text) {
  const alphabet = "0123456789abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ";
  return [...(text || "")].map(ch => {
    const v = alphabet.indexOf(ch);
    return { losses: Math.floor(v / 3), end: ["w", "t", "o"][v % 3] };
  });
}
export function simulateEpisodes(eps, base, bankroll, payout, cap) {
  let bal = bankroll, minBal = bankroll, pnl = 0, wagered = 0;
  let settled = 0, wins = 0, busts = 0, ties = 0, opens = 0, ruinAt = null, worst = 0;
  let maxBet = 0, consec = 0, maxConsec = 0;
  const curve = [bal];
  for (let i = 0; i < eps.length; i++) {
    const { losses, end } = eps[i];
    if (end === "o" && losses < cap) { opens++; continue; }
    let ep = 0, done = false;
    for (let k = 1; k <= cap; k++) {
      const bet = base * 2 ** (k - 1);
      if (k <= losses) {
        if (bal < bet) { ruinAt = i + 1; break; }
        bal -= bet; ep -= bet; wagered += bet; maxBet = Math.max(maxBet, bet);
        consec++; maxConsec = Math.max(maxConsec, consec);
        minBal = Math.min(minBal, bal);
        if (k === cap) { busts++; done = true; }
      } else if (end === "w") {
        if (bal < bet) { ruinAt = i + 1; break; }
        bal += bet * (payout - 1); ep += bet * (payout - 1); wagered += bet;
        maxBet = Math.max(maxBet, bet); consec = 0;
        wins++; done = true; break;
      } else if (end === "t") { ties++; done = true; break; }
      else break;
    }
    minBal = Math.min(minBal, bal);
    if (ruinAt !== null) { pnl += ep; curve.push(bal); break; }
    if (done) { settled++; pnl += ep; worst = Math.min(worst, ep); curve.push(bal); }
    else opens++;
  }
  let peak = curve[0] ?? bankroll, dd = 0;
  for (const c of curve) { peak = Math.max(peak, c); dd = Math.max(dd, peak - c); }
  return { triggers: eps.length, settled, wins, busts, ties, open: opens,
           wagered, pnl, bankrollStart: bankroll, bankrollEnd: bal,
           bankrollMin: minBal, maxDrawdown: dd, worstEpisode: worst,
           ruin: ruinAt !== null, ruinAtTrigger: ruinAt, curve,
           maxBet, maxConsecLosing: maxConsec,
           winPct: wins + busts ? Math.round(wins * 100 / (wins + busts) * 100) / 100 : null,
           roiPct: wagered ? Math.round(pnl * 100 / wagered * 100) / 100 : null };
}

async function handleHealthCheck(env) {
  const checks = [];
  const add = (id, label, ok, detail, warnOnly = false) =>
    checks.push({ id, label, status: ok ? "pass" : warnOnly ? "warn" : "fail", detail });
  const boundary = [
    ["總和810大小=和", classifySum("sum", "size", 810, null), null],
    ["總和810單雙=和", classifySum("sum", "parity", 810, null), null],
    ["總和811=大", classifySum("sum", "size", 811, null), "大"],
    ["總和809=小", classifySum("sum", "size", 809, null), "小"],
    ["超級40=小", classifySum("super", "size", null, 40), "小"],
    ["超級41=大", classifySum("super", "size", null, 41), "大"],
    ["超級缺號=null", classifySum("super", "size", null, null), null],
  ];
  const bad = boundary.filter(([, got, want]) => got !== want).map(([n]) => n);
  add("classify", "大小單雙判定邊界", bad.length === 0,
      bad.length ? `不符：${bad.join("、")}` : "810 和、811 大、809 小、超級 40 小/41 大皆正確");
  const streakCases = [
    [Array(9).fill("大"), 9, 1],
    [["大", "小", "大", "小", "大", "小"], 1, 6],
    [["大", "大", null, "大"], 1, 1],
    [["大", "大", null], 0, 0],
  ];
  const streakBad = streakCases.filter(([seq, s, a]) => {
    const [gs, ga] = streaksOf(seq); return gs !== s || ga !== a;
  });
  add("streak", "streak 計算（含和中斷）", streakBad.length === 0,
      streakBad.length ? "streak 計算不符" : "連9、交替6、和中斷、最新和歸零皆正確");
  const ep = decodeEpisodes("0123456789aB");
  add("episode-codec", "episode 編解碼往返",
      ep.length === 12 && ep[11].losses === 12 && ep[1].end === "t",
      "連輸手數（0–12）+結尾 w/t/o 往返一致");
  const sim = simulateEpisodes([{ losses: 6, end: "w" }], 100, 10000, 1.95, 6);
  add("simulate-known", "模擬下單已知案例", sim.busts === 1 && sim.pnl === -6300,
      `連輸6手追滿應爆倉 -6,300，實得損益 ${sim.pnl}、爆倉 ${sim.busts} 次`);
  const sanitized = normalizePersonal({ threshold: 99, nearThreshold: 99,
    streamModes: { "oregon.sum.size": "notify", "taiwan.sum.size": "bogus" },
    strategyN: 99, strategyVariant: "bogus" });
  add("settings-sanitize", "通知設定防呆",
      sanitized.threshold === 12 && sanitized.nearThreshold === 11 &&
      sanitized.streamModes["oregon.sum.size"] === "notify" &&
      sanitized.streamModes["taiwan.sum.size"] === "both" &&
      sanitized.strategyN === 9 && sanitized.strategyVariant === "mart6",
      "超界門檻夾回 3–12、接近警示 < 門檻、每種模式與策略防呆");
  const [state, analysis] = await Promise.all(
    [store(env).get("state", "json"), store(env).get("analysis", "json")]);
  const streamCount = Object.keys(state?.streams || {}).length;
  add("collector-state", "collector 推送狀態", streamCount === 16,
      streamCount === 16 ? `16 種即時資料已推送，更新於 ${state.updated_at || "未知"}`
                         : `目前 ${streamCount} 種（推送未接通或中斷時顯示尚無資料）`,
      streamCount === 0);
  if (state?.updated_at) {
    const ageMin = Math.round((Date.now() - new Date(state.updated_at)) / 60000);
    add("freshness", "資料新鮮度", ageMin <= 10,
        ageMin <= 10 ? `資料 ${ageMin} 分鐘前更新（每 2 分鐘推送）`
                     : `資料已 ${ageMin} 分鐘未更新，推送可能中斷`, ageMin > 10);
  }
  for (const [gid, name] of [["oregon", "Oregon Keno"], ["taiwan", "台灣賓果賓果"],
      ["greece", "希臘基諾彩"], ["canada_w", "加拿大西部基諾彩"], ["slovakia", "斯洛伐克基諾彩"]]) {
    const l = state?.latest?.[gid];
    const numsOk = !!l && Array.isArray(l.numbers) && l.numbers.length === 20 &&
      new Set(l.numbers).size === 20 && l.numbers.every(n => n >= 1 && n <= 80);
    // 各彩種停更判定：整體 freshness 只看 collector 推送，單一來源停更
    // （如斯洛伐克 2026-12-24 停 5 小時多）原本仍報 pass，改 warn 揭露。
    let staleMin = null;
    if (l?.time) {
      const nowTpe = new Date(Date.now() + 8 * 3600e3);
      const nowMin = nowTpe.getUTCHours() * 60 + nowTpe.getUTCMinutes();
      if (/^\d{10,}$/.test(String(l.time))) {  // 希臘 epoch ms
        staleMin = Math.round((Date.now() - Number(l.time)) / 60000);
      } else if (gid === "slovakia" && /^\d{12}$/.test(String(l.period || ""))) {
        // 斯洛伐克期號 YYYYMMDDHHMM 為中歐時間 (UTC+1)，time 欄已是台北
        // HH:MM（期號 21:54 → time 04:54 次日）；用期號算跨日停更分鐘，
        // 只看 HH:MM 會跨日少算、再 +4 小時更錯（2026-12-25 實查修正）。
        const p = String(l.period);
        const epoch = Date.UTC(+p.slice(0, 4), +p.slice(4, 6) - 1, +p.slice(6, 8),
          +p.slice(8, 10) - 1, +p.slice(10, 12));
        staleMin = Math.round((Date.now() - epoch) / 60000);
      } else if (/^\d{1,2}:\d{2}$/.test(String(l.time))) {
        const [hh, mm] = String(l.time).split(":").map(Number);
        const latestMin = hh * 60 + mm;  // time 欄已是台北時間
        staleMin = nowMin - latestMin;
        if (staleMin < 0) staleMin += 1440;
      }
    }
    const stale = staleMin !== null && staleMin > 30;
    add(`data-${gid}`, `${name} 資料`, numsOk && !stale,
        l ? `最新期號 ${l.period}，號碼${numsOk ? "20 個不重複 1–80" : "異常"}` +
            (stale ? `，來源停更約 ${staleMin} 分鐘` : "")
          : "尚無資料（推送未接通）", !l || (numsOk && stale));
  }
  add("analysis", "分析彙總（回測/策略/模擬）",
      !!(analysis?.windows?.length && analysis?.strategy && analysis?.simulator),
      analysis ? `窗口 ${analysis.windows?.length || 0} 個、期數快選 ${analysis.periodWindows?.length || 0} 檔，計算於 ${analysis.computed_at || "未知"}`
               : "分析彙總尚未推送（統計/分析分頁顯示尚無資料）", !analysis);
  try {
    const meKeys = await getIndex(env, "idx:me", "me:");
    let retryPending = 0, pushDevices = 0, failedExpired = 0, nextRetryAt = null;
    for (const k of meKeys) {
      const prof = await store(env).get(k, "json");
      if (!prof) continue;
      retryPending += Object.keys(prof.retry || {}).length;
      for (const r of Object.values(prof.retry || {}))
        if (r.nextAttemptAt && (!nextRetryAt || r.nextAttemptAt < nextRetryAt))
          nextRetryAt = r.nextAttemptAt;
      pushDevices += (prof.pushSubs || []).length;
      failedExpired += (prof.deliveries || []).filter(d =>
        Object.values(d.results || {}).includes("failed_expired")).length;
    }
    add("dispatch", "推播派送/漏發偵測", retryPending === 0,
        `訂閱者 ${meKeys.length} 人、手機推播裝置 ${pushDevices} 台、` +
        `待補送管道 ${retryPending} 個、補送逾期失敗 ${failedExpired} 筆` +
        (nextRetryAt ? `、下次補送 ${new Date(nextRetryAt).toISOString()}` : "") +
        `（退避 1→2→4→8→16 分鐘、上限 6 次/60 分鐘）`,
        retryPending > 0);
  } catch (e) {
    add("dispatch", "推播派送/漏發偵測", false, `讀取失敗：${String(e).slice(0, 80)}`, true);
  }
  // 各層最後成功/下次檢查（看門狗快照隨 collector 推送；空間心跳獨立存）
  const wd = state?.watchdog;
  if (wd?.layers) {
    const parts = Object.values(wd.layers).map(l =>
      `${l.label}：${l.state === "ok" ? "正常" : l.state === "stalled" ? "停擺" : "未知"}` +
      `，最後成功 ${l.last_success_at || "—"}，下次檢查 ${l.next_check_at || "—"}`);
    const stalled = Object.values(wd.layers).filter(l => l.state === "stalled");
    add("watchdog", "看門狗各層心跳", stalled.length === 0,
        parts.join("；") + (wd.collector_next_retry_at
          ? `；collector 下次重試 ${wd.collector_next_retry_at}` : ""),
        stalled.length > 0);
  }
  try {
    const hb = await store(env).get("space:heartbeat", "json");
    const ageSec = hb?.last_success_ts ? Math.round(Date.now() / 1000 - hb.last_success_ts) : null;
    add("space-refresh", "空間刷新排程（2分）", ageSec !== null && ageSec <= 600,
        ageSec === null ? "尚無心跳（空間刷新尚未回報）"
          : `最後成功 ${new Date(hb.last_success_ts * 1000).toISOString()}（${ageSec} 秒前），` +
            `下次預期 ${new Date((hb.last_success_ts + 120) * 1000).toISOString()}` +
            (ageSec > 600 ? "，逾 10 分鐘未刷新，排程可能停擺" : ""),
        true);
  } catch (e) {
    add("space-refresh", "空間刷新排程（2分）", false, `讀取失敗：${String(e).slice(0, 80)}`, true);
  }
  const counts = { pass: 0, warn: 0, fail: 0 };
  for (const c of checks) counts[c.status]++;
  return Response.json({ ok: true, checkedAt: new Date().toISOString(),
                         ...counts, checks });
}

// ---- 個人 API ----
async function loadProfile(request, env) {
  const code = request.headers.get("X-Personal-Code") ||
    decodeURIComponent((request.headers.get("Cookie") || "")
      .match(/(?:^|; )keno-personal-code=([^;]*)/)?.[1] || "");
  const key = await profileKey(code);
  if (!key) return { error: "bad_code", status: 401 };
  const profile = await store(env).get(key, "json");
  if (!profile) return { error: "not_found", status: 404 };
  return { key, profile };
}

async function seedBaseline(env, profile) {
  const state = await store(env).get("state", "json");
  if (!state) return;
  const hits = evaluatePersonal(profile.settings, state, new Set(profile.sentKeys || []), 0);
  if (hits.length)
    profile.sentKeys = [...(profile.sentKeys || []), ...hits.map(h => h.key)].slice(-300);
}

async function handlePersonalCreate(request, env) {
  const ip = request.headers.get("CF-Connecting-IP") || "unknown";
  const ipKey = "ipcreate:" + (await sha256hex(ip)).slice(0, 16) + ":" + taipeiDate();
  const made = Number(await store(env).get(ipKey)) || 0;
  // 自動裝置身分：同網路多裝置共用額度，放寬但仍防濫建
  if (made >= 20) return Response.json({ ok: false, error: "too_many_profiles_today" }, { status: 429 });
  const code = generateCode();
  const key = await profileKey(code);
  const profile = { settings: normalizePersonal({}),
                    channels: { inapp: { enabled: true } },
                    sentKeys: [], sentByChannel: {}, deliveries: [], count: 0,
                    countDate: taipeiDate(), createdAt: new Date().toISOString() };
  await seedBaseline(env, profile);
  await store(env).put(key, JSON.stringify(profile));
  await indexAdd(env, "idx:me", key);
  await store(env).put(ipKey, String(made + 1), { expirationTtl: 90000 });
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
    await store(env).put(key, JSON.stringify(profile));
    return Response.json({ ok: true, profile: publicProfile(profile) });
  }
  if (url.pathname === "/api/me" && request.method === "DELETE") {
    await store(env).delete(key);
    await indexRemove(env, "idx:me", key);
    return Response.json({ ok: true, deleted: true });
  }
  if (url.pathname === "/api/me/push" && request.method === "POST") {
    const body = await request.json().catch(() => null);
    if (!validPushSubscription(body?.subscription))
      return Response.json({ ok: false, error: "bad_subscription" }, { status: 400 });
    const sub = { endpoint: body.subscription.endpoint,
      keys: { p256dh: body.subscription.keys.p256dh, auth: body.subscription.keys.auth },
      at: new Date().toISOString() };
    profile.pushSubs = [sub, ...(profile.pushSubs || [])
      .filter(x => x.endpoint !== sub.endpoint)].slice(0, 5);
    await store(env).put(key, JSON.stringify(profile));
    // 同一裝置只綁目前身分：清掉其他身分上的同一 endpoint，避免重複推/送錯身分
    for (const otherKey of await getIndex(env, "idx:me", "me:")) {
      if (otherKey === key) continue;
      const other = await store(env).get(otherKey, "json");
      if (other?.pushSubs?.some(x => x.endpoint === sub.endpoint)) {
        other.pushSubs = other.pushSubs.filter(x => x.endpoint !== sub.endpoint);
        await store(env).put(otherKey, JSON.stringify(other));
      }
    }
    return Response.json({ ok: true, pushSubs: profile.pushSubs.length });
  }
  if (url.pathname === "/api/me/push" && request.method === "DELETE") {
    const body = await request.json().catch(() => ({}));
    profile.pushSubs = (profile.pushSubs || []).filter(x => x.endpoint !== body?.endpoint);
    await store(env).put(key, JSON.stringify(profile));
    return Response.json({ ok: true, pushSubs: profile.pushSubs.length });
  }
  if (url.pathname === "/api/me/line-quota" && request.method === "GET") {
    // 只回 LINE 官方數字；讀不到就回錯誤，不推估
    const cfg = profile.channels?.line || {};
    if (!channelConfigured("line", cfg))
      return Response.json({ ok: false, error: "not_configured" }, { status: 400 });
    const get = path => sendRequest("line", "https://api.line.me/v2/bot/message/quota" + path,
      { headers: { Authorization: `Bearer ${cfg.token}` } });
    const [quota, usage] = await Promise.all([get(""), get("/consumption")]);
    const { type, value } = quota.body, used = usage.body.totalUsage;
    if (!quota.ok || !usage.ok || !Number.isFinite(used) || (type === "limited" ? !Number.isFinite(value) : type !== "none"))
      return Response.json({ ok: false, error: quota.error || usage.error || "bad_response" }, { status: 502 });
    return Response.json({ ok: true, limit: type === "limited" ? value : null, used, at: new Date().toISOString() });
  }
  if (url.pathname === "/api/me/test" && request.method === "POST") {
    const body = await request.json().catch(() => ({}));
    const name = body.channel;
    if (!CHANNELS.includes(name))
      return Response.json({ ok: false, error: "bad_channel" }, { status: 400 });
    profile.channels = profile.channels || {};
    const cfg = profile.channels[name] || (name === "inapp" ? { enabled: true } : null);
    if (!cfg || !channelConfigured(name, cfg))
      return Response.json({ ok: false, error: "not_configured" }, { status: 400 });
    const now = Date.now();
    profile.lastTestAt = profile.lastTestAt || {};
    if (now - (profile.lastTestAt[name] || 0) < TEST_COOLDOWN_MS)
      return Response.json({ ok: false, error: "rate_limited_30s" }, { status: 429 });
    profile.lastTestAt[name] = now;
    let res, push = null;
    if (name === "inapp") {
      push = await sendPushToProfile(env, profile, {
        title: "🎱 彩球測試通知",
        body: "手機跳通知已開啟。僅統計，不提供下注建議。",
        url: "/?tab=notify", tag: "keno-test-" + now,
      });
      res = { ok: true };
      profile.deliveries = [{ at: new Date().toISOString(), name: "測試通知",
        mode: "站內測試", length: 0, last: "", period: "",
        results: { inapp: push.sent > 0 ? "sent" : "recorded" } },
        ...(profile.deliveries || [])].slice(0, 50);
    } else {
      res = await SENDERS[name](env, cfg,
        "🎱 彩球測試通知：管道已串接。僅統計，不提供下注建議。");
    }
    cfg.status = { ok: res.ok, error: res.ok ? null : (res.error || "send_failed"),
                   at: new Date().toISOString(), test: true };
    profile.channels[name] = cfg;
    await store(env).put(key, JSON.stringify(profile));
    return Response.json({ ok: res.ok, channel: name, push,
      error: res.ok ? null : cfg.status.error }, { status: res.ok ? 200 : 502 });
  }
  return Response.json({ ok: false, error: "not_found" }, { status: 404 });
}

const GAMES_META = [
  { id: "oregon", name: "Oregon Keno", intervalMin: 4, superLabel: "BullsEye",
    sourceName: "988cp 公開開獎頁", sourceUrl: "https://m.988cp.net/history?g=OREKeno",
    sourceOnce: "一次近 100 期", sourceDepth: "日期查詢只給當日最後 20 期，無法回補連續歷史，靠刷新累積" },
  { id: "taiwan", name: "台灣賓果賓果", intervalMin: 5, superLabel: "超級獎號",
    sourceName: "988cp 公開開獎頁", sourceUrl: "https://m.988cp.net/history?g=BingoBingo",
    sourceOnce: "一次近 100 期", sourceDepth: "日期查詢只給當日最後 20 期，無法回補連續歷史，靠刷新累積" },
  { id: "greece", name: "希臘基諾彩", intervalMin: 5, superLabel: "BullsEye",
    sourceName: "luckyplay.gr（OPAP 資料）", sourceUrl: "https://www.luckyplay.gr/en/opap-draws/kino",
    sourceOnce: "一次近 100 期，另可逐日查詢整天 288 期", sourceDepth: "逐日回溯實測至少 2 年，已回補半年" },
  { id: "canada_w", name: "加拿大西部基諾彩", intervalMin: 5, superLabel: null,
    sourceName: "kenospots 公開開獎頁", sourceUrl: "https://kenospots.com/provinces/wclc-keno/results/",
    sourceOnce: "一次近 10 期", sourceDepth: "無歷史查詢，靠刷新累積" },
  { id: "slovakia", name: "斯洛伐克基諾彩", intervalMin: 2, superLabel: null,
    sourceName: "988cp 公開開獎頁", sourceUrl: "https://m.988cp.net/history?g=SKKeno",
    sourceOnce: "一次近 100 期", sourceDepth: "日期查詢只給當日最後 20 期，無法回補連續歷史，靠刷新累積" },
];


const SW_JS = `
// sw-version: 2 (2026-12-24 renotify + subscriptionchange 自動重訂)
self.addEventListener("install", e => { self.skipWaiting(); });
self.addEventListener("activate", e => { e.waitUntil(self.clients.claim()); });
self.addEventListener("push", e => {
  let d = { title: "彩球監測通知", body: "", url: "/?tab=notify" };
  try { d = { ...d, ...e.data.json() }; } catch {}
  e.waitUntil(self.registration.showNotification(d.title, {
    body: d.body, icon: "/icon-192.png", badge: "/icon-192.png",
    tag: d.tag || "keno", renotify: true, silent: false,
    data: { url: d.url || "/?tab=notify" },
  }));
});
self.addEventListener("pushsubscriptionchange", e => {
  e.waitUntil((async () => {
    try {
      const key = e.oldSubscription?.options?.applicationServerKey;
      const sub = await self.registration.pushManager.subscribe(
        { userVisibleOnly: true, applicationServerKey: key });
      await fetch("/api/me/push", { method: "POST", credentials: "same-origin",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ subscription: sub.toJSON() }) });
    } catch {}
  })());
});
self.addEventListener("notificationclick", e => {
  e.notification.close();
  const url = (e.notification.data && e.notification.data.url) || "/?tab=notify";
  e.waitUntil(clients.matchAll({ type: "window", includeUncontrolled: true }).then(list => {
    for (const c of list) if ("focus" in c) { c.navigate(url); return c.focus(); }
    return clients.openWindow(url);
  }));
});
`;
const ICONS = {
  "/icon-192.png": "iVBORw0KGgoAAAANSUhEUgAAAMAAAADACAIAAADdvvtQAAAFhUlEQVR42u3dPW4UQRCG4XWLhBSBc7BESIzFBRDn4BpEXINzIC6AnBNassgti5SUgHTnZ6equvurer/Q9vZ6up+pntmZnr169eb9iZCjaXQBARABEAEQARAhACIAIgAiACIEQARABEAEQIQAiACIAIgAiBAAEQARABEAEQARAiACIAIgUifP6IL/eXy4u+jvr29u6bTT6XRVc2nzpVwgBaAQNGBKDqgnmpqYcgKawU0RSdkAzUknMaM8gOank5JRBkBadJIx0gakSycNI1VAOegkYKQHKB8daUYNPWxgiQqUno5oKWroYZOTAyqoR2jDp57CytIRms4aeihFCQGhR6VDGp2FoVSA0KPVOY0OwlASQOhR7KhGp2BIHhB6dDut0REYEgaEHvUObOjBkCVJljZ///j87M8//fg7/H/78uHP2Z9//fkiQc8Pu5jqst8suZlB0pKbIEmjLriOAWTXs59Of0b76fgyGmKo1dFjeWG0HssLxx4M6T0fyIgg1JARgd1QfkDGvcRl+IMMuQy/sZH+RahV0xNkyLF4aBmSmcLch9yxQfepR2gu6wfIsmcETTouzQYNtqXZnkWIh2wSBUATlh+XxkPnGokiRAUi0wPioumQ9On22StQh8+OD79Fh3Ol+U/HWo79gIzqfI6ByMSAKD/pixAViMwKiPJToQhRgQiASD5AXmWzw02oh9+iw13xXm8RN4tRgQiACIBGzWLGxkNnMYmFYyGAOIGvczKvMYUFFSGXZoPqhMq6VZljIHdDjg26D7bQqmelg2jHIXfn6DjkWmvm/Zc2Rx8A2e8Q2tSztEZ4c9Pst+9E63Ff/qx3Gm8sHusvv765Xeni9d/ah1/xeR2SnwMdNrTywk0cO//yMALRp73oTWHHprPNwuO+pZ0f7zJqCtMGtClpT62y9OmejZ3qAVMAmq5Di3/deEPPbEMSGvcB4mIqAdDoyiH9xe8AIgDSP5YsW4SoQARABEAEQARAhACIAIgAaO64XxIquxCFCkQANLpmVF4HRwUiMwEqeHNM8RvKknxn6tvPT2d/fv/t5ebwR9/Sev/u9fn/+dfvBD2vfUvrkptLJUXcVL/kZqwk7om+mM5ORpf27Mpm7qfTnxELC4/rWX/h48PdTvrrf3lMj+WFnIV10rPn5es4NpEZESgaCvna77hZzKhn/8H1wOGPm8sizpGVKpCXHt+m3IuHVh1qBfW4N+g+5EKGWk09js0GDbaKoRBAlddJTZugQRGoQEHlx6Xx0DohUYS4mEoARPIB8ppxQ+cv41t0mGK83iLuqJQKRABEUgLiZD73CTwViEwPiCKUu/xQgcj0gChCicuPQAWKuHHH6y063IQ6/433Lcd+QEZ1O8dARAGQZW8IncWMjYdOMZbGu1V9KhARATRhEXJpNqgISZQfpQrkbsixQXdDQqueuwIy7hmOQ+7O0XHIjU11PuftXYFmMBQ0IboY0tIjeRBtHP7Qczrj8Cs+r2MAIPtechhBh8+1DyOw6xnygW3I0uY9cVn+7PV4l5BK2ffxLqM+7h8G6OS6hP7wA6YGSnKcsAZeLEryhLIZoGQ6stE4iOYia4JubJU3Hj0ZTuMxJN11jY5AjzwgDOl2V6NT0JMEEIYUu6jRQehJBQhDWt3S6Cz0JASEIZWuGHkxdWcqf53b/HtRoxPZ8OSAahpS2WSBKazadKa1tzQ6lw0sVIESlyLRfUMVUCZG0mVVG5A6owQzcgZAiozSHMzlAaTCKNl5QDZAMzNKeQqZE9BUknJ/9JAc0ChMdT46LwQoGlPNa3ZFAdlJcbcJgIhDeMgmARABEAEQARAhACIAIgAiACIEQARABEAEQIQAiACIAIgAiBAAEQARABEAEQARAiACIAIgUij/APvMWpgliLGpAAAAAElFTkSuQmCC",
  "/icon-512.png": "iVBORw0KGgoAAAANSUhEUgAAAgAAAAIACAIAAAB7GkOtAAANyklEQVR42u3dPW4USxeA4R7LCSlinDOWHBKPxQYQ62AbRGyDdSA2gJwTWrLILYuUlIAEkBHt6ema8/M88dUn99yq81b12N/dbHf7CYB+znwEAAIAgAAAIAAACAAAAgCAAAAgAAAIAAACAIAAACAAAAgAAAIAgAAAIAAACAAAAgCAAAAgAAAIAAACAIAAACAAAAIAgAAAIAAACAAAAgCAAAAgAAAIAAACAIAAACAAAAgAAAIAgAAAIAAACAAAAgCAAAAgAAAIAAACAIAAACAAAAIAgAAAIAAACAAAAgCAAAAgAAAIAAACAIAAACAAAAgAAAIAgAAAIAAACAAAAgCAAAAgAAAIAAACAIAAACAAAEzTdO4joJ77u5uj/29eXF77YClms93tfQqY8tqAAIBZrwoIABj3koAAgKEvBggAmPh6gACAoS8GCACY+0qAAIC5rwQIAOY+SoAAYO6jBAgA5j5KgABg7qMECABGPzKAAGDuowQIAEY/MoAAYPQjAwgARj8ygABg7qMECABGPzKAAGD0IwP835mPwPTHAsANADsfVwEEAKMfGUAAMPqRAQQAox8ZoA5fApv+YNm4AWAPg6uAAGD0gwyU5xWQ6Q8WlRsAdim4CrgBYPqDZeYGgD0JrgJuAJj+YOEJADYhWH7ZeQVk78FSXge5AWD6Y0EiANhsWJaE5xWQPQbH5HWQGwCmPxYqAoBNheVKSF4B2UuwFq+D3AAw/bGAEQBsHixjBADbBosZAcCGwZJGALBVsLAZxW8B2SEwlF8NcgPA9MdSRwCwJbDgEQCbASx7BMA2AIsfAbABwBZAACx9sBEQAIsebAcEwHIHmwIBsNDB1kAALHGwQRAAixtsEwTAsgabBQGwoMGWEQAsZbBxBAAAAcApBmwfAcDyBZtIALBwwVYSACxZsKEEAIsVbCsBsEx9CGBzCQAAAuCEAthiAmBpAjZaBJvtbu9TsCgf9enNs5n/5NvPP6yBwd6//j7zn/zw5Xm9x7+4vLYGBEAATjb0xSDy0C8fAwEQANM/ytAXg8hDv2oMNEAATP+go18GIo/+MhnQAAEw/eOOfhmIPPprZEADBEAAQo9+GYg8+rNnQAAEwPRPMPplIPLoT50BDTiYvwMw/bv/MKZ/5B+m6kXcDcD0N21dBUJP21xXAfcANwCSnbWbXwWCn7XTXQUQAMf/ZOO1bQNSjNdEDfAiSAAsspSDtWEDEg1WDSjMdwAFV1jeedrhK4G871VSfCXgmwA3ANM/q/JXgdRv1VP88C4BAmBhga2KADRT4ARd+BJQ4Jdq/F6QADhTGJ0epO/o9CJIADA0PU7fg7N7gAA4/huXHqrvuIz/UC4BAmAZgc2LANRV+FvTAo9W+G2JF0EC4ARhRHrAviPSiyABAEAAHP+djj1mm+O/S4AAACAAjv/OxR622fHfJUAAABAAx38nYo/c8vcjXQIEwPQHbG0BwFm464O3/fMofxcmAM4IgA0uAAAIgNMBYJsLAEu1/QIgxeM3fw/uawABAEAAXAwBm10AABAAJ4LDNf8CIPiH4A14og/BJUAAAATA8R+w8QUAAAFwCgBsfwEAQAAAEAAXQMAQEAAABED5AaNAAAAQAAAEwKUPMBAEAAABYIa3n3/4EMJ+CB++PPdvx4cgAK57gLEgAAAIAAAC4KJ3uOZfAwR//OZvwLM/fsO3QG4AAG4AAAhAVX7/BzAi3AASa/s1QIoHb/s1gL8AEAAABMDlziWg6yM3PAtXeuRWb4HcAADcAHAi9rBOxB5WAOrx+z+AceEG4FzsMZ2LPSYCACAAOB17QKdjDygABdV+o1e4AQUerfCIrD39m3wN4AYA4AaAk7KHclJ2/BcAjEuPY1ya/gKAoelBDE3TXwByavUnYAVGZ+HvtAuMzlbTv8PocAMAcAPAJcAP7wTt+N/JZrvbu8eV9OnNM6M/rPevvxv98V1cXguA6a8BRab/nP08bM1kaUDzg3/tBgiABhSf/ks28NrrJ34DvPYRAAHQgHzT/7j7dr2FFLkBpr8ACIAMtB79PTNg9DcJgN8C6iLUt6wr/TAXl9erbtf1/vdDDVzTvw83AFeBIqO/xtI67VXA6O92A6gcANM/VAYyvvM51QIbnwGjv2cDBEAGjP7WGTD6BUAAZCDZ6A+1LVddaetlwOgXAAHgyDEY821ztD05ZrEtj4GhLwACwJFjMPhXjGJuyMHrbX4MDH0BEADsRksOAfiDvwPAVjQpaKpsAJzFTH8/JIaJGwCmvx8VBAAAAcDx3w+MAIBh6sdGAAAQAHCOdglAAAAQAHCCdglAACLzV2CAkeIGgLOzBwEBAEAAABAAIir22sRbIAQAAAEAQAAAEACYpqJvzH0NgAAAIAAACAAAAgCAAAAgAAAIAAACAIAAACAAAAgAAAJAIiX/+6v+O9UIAAACAIAAACAAME3l3pj7AgABAEAAABAAeFSZ1ybe/yAAQ/nvrwJGihsAzs4eAQQAAAHACdoPDwIAIADgHO34jwCAYWr6IwAACAA4Uzv+IwDx+VswDfBDYpi4AaABfjx4xLmPgH+5evcw85+8/fhi5JCNeSIbPP1vX72c++/x6zeLmUdttru90yIHDP3TxiBaA8YstvlDXwwKLzYBEIBYQ/8kMYizLVddacuHvhgIgAAwdPSPyUCEnbneMltv9MuAAAiA0T9UvQxkH/0yIACVA6ABQUb/gAyM36IrLa3xo18G2k5/ATD6ZcDol4G+AfB3AKZ/nR/m/u5m1eSv978fZ/pH+2FwA3ADqDP6x1wFjn5wq/S631XADUAATP/6DVi+gddeP/HP2hogAAJg+uduwJM287A1k+VNS/MGCIAGmP51GhDleVO9Z2/bgPL/n5L+v4CM/kA/c4cMZPyK9dfP7HVQPX4LyPT3w5v+9X94BACATgFo9V+GKXCCLnwJKHCCbnUJ6DA63ABMfw9idGqAGwCGpscxNDVAADAuPZRxqQECAIAApFX7y5zC35oWeLTCJ+Xal4AmvzziBmBEekAj0gO6AQAgADgde0ynY48pAEW0+nMwwLgQAOdiD+tc7GERAADaBqDSta7V8T/dIzc8EVd65Favi90AANwAcBb24M7CHlwAqvK7QIAR4QYA4AYAgAC44sXX9guAFI/f/D149sdv+IrYDQDADQAAAajN7wIBxoIbQDLNvwAI/iH4RXgfggAAIACue4CBIAAACAAAAuDSBxgFAgCAACg/YAgIAAACAIAAuAACtr8AACAATgGAjS8AAAhArbPA7ccX/mWF/RCuvn7zbyfLh+D4LwAAAoATAdjsAgCAABBR868Bgj9+868BfAsiAC6GgG0uAAAIgNMBYIMLAEu1/RogxYO3fQ/uCwABcEYAbG0BsFBcAro+csOzcPxHNv0FAAABcAlw/HcJcPwXAB8BgADgEuAxXQIc/wUAAAFwCXA69oAuAY7/AoAR6dE0oEveBAAnCLB5BcAyclL2UE7KeR7K9BeARoo1oNjjFGuAlz8C4BJgaHqQjkMzxYM4/guAe4BHMDo9AgLgTAG2KgJQfmGlPkGX/7OG1CdoL3/qOfcR1PNrjF69ezD6w47R21cvjX7cAFwCjNSO/3mDRCM10Y/q+C8AFlmywdr2v3CZYrCa/gJAYsHHa9vpn2K8evNT3ma72/sUDnB/d5Ns1gT7SqD56P/70wj2lUC60e/47wZgwaUZuKZ/5IFr+rsBUPMecPKrgNEf+SqQ8Z2P6b+EXwPtN2JO9EuiRv/8ETw+A173uwHQ5RIw+DZg9Ee+DaQe/Y7/AqABcTNg9EfOQPZTv+kvABoQLgaGfuQYlHnVY/ofhe8A+Of4nh8DQ39Qnn8b3/Nj4P0+bgAuAVCE4/+x+DsAixJsNAHA0gRbTAAAEACcUMDmEgAsU7CtBACLFWwoAcCSBVtJALBwwSYSACxfsH0EAAABcIoBbBwBsJQBW0YALGjAZhEAyxpsEwTA4gYbBAGwxMHWQAAsdLApEADLHWwHBMCiBxsBAbD0wRZAAGwAsPgRANsALHsEwGYACx4BsCXAUu9ss93tfQqh3N/d+BAw+nEDsEnAwkYAbBWwpBEAGwYsZgTAtgHLGAGwecAC5in8FlAOfjUIox83ANsJLFcEwKYCC5UFvALKx+sgjH7cAGwzsCwRAJsNLEieyCug3LwOwujHDcD2A8sPAbAJwcJjBq+A6vA6CKMfNwDbEiwz3ABcBcDoxw3ARgWLCjcAVwEw+hEAGQCjvyuvgGxjsGzcAHAVAKNfAJABjH4EABnA6EcAkAGMfgrxJbDNjwWAGwCuAhj9CAAygNGPAKAEmPsIADKA0Y8AIAMY/QgAMoDRjwCgBJj7CAAygNGPAKAEmPsIAEqAuY8AoASY+wgASoC5jwCgBJj7CABKYO6DACAGhj4IAHpg4oMAIAaGPggAkmDcgwCgCmY9CADaYMqDAADwtzMfAYAAACAAAAgAAAIAgAAAIAAACAAAAgCAAAAgAAAIAAACAIAAACAAAAgAAAIAgAAAIAAACAAAAgCAAAAgAAAIAIAAACAAAAgAAAIAgAAAIAAACAAAAgCAAAAgAAAIAAACAIAAACAAAAgAAAIAgAAAIAAACAAAAgCAAAAgAAAIAIAAACAAAAgAAAIAgAAAIAAACAAAAgCAAAAgAAAIAAACAIAAACAAAAgAAAIAgAAAIAAACAAAAgCAAAAgAAAIAADTNP0EC4z1Po0E3wMAAAAASUVORK5CYII=",
  "/apple-touch-icon.png": "iVBORw0KGgoAAAANSUhEUgAAALQAAAC0CAIAAACyr5FlAAAFF0lEQVR42u2dMW4UQRBF7ZYTUgTOwRIhMRYXQJyDaxBxDc6BuAByTmjJIrcQKSkpErvD9FRV96+u90Jrablr3v4qz04vl89fvrkAOEWjBIAcgByAHIAcgByAHIAcgByAHIAcAMgByAHIAcgByAHIAcgByAHIAcgBgByAHIAcEMBVzW0/Ptx1vf765rZglS4rnHjrVQFdFpcjQohqoqwmx0gnlrdkETnmOrGqJenlUNNiJUUSy6GsxRqKpJQjixbZFUkmR0Yt8iqSRo7sWmRUpGEG28maHItpkStCGmawwXxyLG+G/jYV20oRLfRbTMMMNp5DjrJmaG6/URr8UJcDMwRL0SgHfujKgRmyZWmUAD8U5cAM8RI1zMAPLTkwI0W5Eh9q+vLuycmfv//6e8rv8/Htr5M///TtadIKT/hsxfg+OOfELEvOOeFuyfgPX9qqZvS+ONqM3hcrNJehyWHZnuVKR0SI5UpbImRkfuR4TNCYAe4RYswA4z9fUI7DseFyaR39cLm0hxcZ2VxaBTMcl3J80+v7wZe3wFQ5FGLDZUH3WUE8PHSTI+gP0cPLBk2RysNpk40NmF5YZg6YJIfOtGFcPDT8ZScPkgNmyMG0kX3yIDlguBzExgLhQXIAcoCIHPSUNTqLaHKEPuF3YPHQ50BlHzKlrcBAOegpy3QW3eQI6iyHlw0Kf+WDC9Jtxd0P44LuF1L8SAszB4ySw73zOYaHy1KO73X32HAvvvO5laBp1P4J/rYZ/x4G2d6I/RP8oIbie6olhxwXMYea9pTy3I5mHWpCDjdFNgJjfx03NtWrSPQE6itHsoG0a27YCIyuIm68vutipztunyw59qRI73jhtTuFr2DQbSsp7o3GybHABkvf5zAWrtr/S90wAz+QA5ADkGNiO6jTWUgOQA5ADkAOQA5AjgE43vmu8wQ1yQHIAcgR3Q5KncqplRzGS1vtvJbn/7dyfXM7snyvPvw8+fP7z8+mlPL+9YvTv+f3H8N+h9LPkG44sd+SYxU8t7VzTkyxpPQzpPvN2Hjx48Ndl8Qbr99vRu+LFUiTHF1aOEaIixbDIqRiW7GYsWcQ6T3UZM+AID/KyWE3w3dQ9eoOEX5IzxzuD8J4meG1lOPc4D6CuBefO6SQUw7H2HBZ0P29Lv73S6tjhnHZoAup7Ie/HNVO/ogQUXZmDsgmR1BPObx4aPjLdpYQOegsC/QU2gogB0jJQWfJ3lNIDpgkB+GROjZIDpgnx2GvQ58DPbB46BN+hxePzmaSA+bJweSRt7C6yRHUWQ4vG9RZRh5cUJRDZ/IwLuh+IWWnDWYO0JBDITxclnIMD/HYGJocc/1wlMzFD30z0rQV46V1n12MfigPoX/jfG7lvxgPtvQ+pxN9qLr3OR2jFoPvC4xODuP2ui72gOP2XRc7lxkTksMlP7ZTZMmvYJhyL/HqIi2zJMg+SagPpNxTT1GuVm3DmJHjT1n8EC9Rq7x5zJCWAz+Uy9IoBGZIy4EfmqVoFAUzEsiBH2rbbxSIjZ9jzmcre6jzReOy74dGydhmPjkq+CG+Qd22snaLSeF9o5RsJ3dyLBMhuSxPJkdeRTKGX0o5cimStycmlkNfkeyjUno5NBVZY4JeRA4RSxb7q2o1OaZYsurNumXliBalwt39EnLYdan5WXFROWAPfHkLIAcgByAHIAcgByAHIAcgByAHIAcAcgByAHIAcgByAHIAcgByAHIAcgAgByAHIAdE8AdtTS6AMzubBwAAAABJRU5ErkJggg==",
};
const PAGE = `<!doctype html><html lang="zh-Hant"><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<link rel="manifest" href="/manifest.webmanifest">
<meta name="theme-color" content="#152238">
<meta name="mobile-web-app-capable" content="yes">
<meta name="apple-mobile-web-app-capable" content="yes">
<meta name="apple-mobile-web-app-status-bar-style" content="black-translucent">
<meta name="apple-mobile-web-app-title" content="彩球監測">
<link rel="apple-touch-icon" href="/apple-touch-icon.png">
<link rel="icon" type="image/png" href="/icon-192.png">
<title>彩球監測通知站</title>
<meta name="description" content="16 種大小單雙 streak 即時監控、統計、回測策略模擬，每個人各自設定通知門檻並串接自己的 Discord/LINE/Telegram/WhatsApp。18+ 統計娛樂，無正期望規律。">
<style>
:root{color-scheme:light dark;--bg:#f3f6fb;--surface:#fff;--surface-alt:#eef2f8;--text:#152238;--dim:#64748f;--border:#e1e8f2;--accent:#1d5fd6;--on-accent:#fff;--radius:16px;--good:#0e8a5f;--bad:#d92d20;--big:#d92d20;--small:#2563eb;--odd:#b54708;--even:#7c3aed;--alert:#d92d20;--alert-bg:#fef1f0;--ball:#1d2a3d;--ball-text:#fff}
@media(prefers-color-scheme:dark){:root{--bg:#0d1420;--surface:#16202f;--surface-alt:#1d2a3d;--text:#eaf0f8;--dim:#93a5bc;--border:#263449;--accent:#4d8dff;--good:#2fbf8f;--bad:#ff5a4e;--big:#ff5a4e;--small:#5b9bff;--odd:#ffb224;--even:#b78cff;--alert:#ff3b30;--alert-bg:#2b1416;--ball:#e8eef6;--ball-text:#131c28}}
*{box-sizing:border-box}body{font-family:"Noto Sans TC","PingFang TC","Microsoft JhengHei",system-ui,sans-serif;background:var(--bg);color:var(--text);margin:0;font-variant-numeric:tabular-nums}
main{max-width:1024px;margin:auto;padding:0 16px 48px}
button,select,summary,input:not([type=checkbox]){min-height:36px}
button{font:inherit;cursor:pointer}button:disabled{opacity:.5;cursor:default}
.head{display:flex;flex-wrap:wrap;align-items:center;gap:8px 12px;padding-top:16px}
.head p{font-size:14px;color:var(--dim);margin:0}
.head .right{margin-left:auto;display:flex;align-items:center;gap:8px}
.status{font-size:12px;color:var(--dim)}
.btn{border:0;border-radius:999px;background:var(--accent);color:var(--on-accent);padding:6px 16px;font-size:14px;font-weight:700}
.btn.alt{background:var(--surface-alt);color:var(--text)}
.btn.danger{background:var(--alert);color:#fff}
.warncard{margin-top:12px;border-radius:var(--radius);background:var(--alert-bg);padding:8px 12px;font-size:13px;line-height:1.7}
.warncard b{color:var(--alert);font-weight:900;margin-right:4px}
.warncard button{background:none;border:0;font-weight:700;text-decoration:underline;text-underline-offset:2px;color:var(--text);padding:0;min-height:0}
.tabs{position:sticky;top:8px;z-index:20;margin-top:12px;display:grid;grid-template-columns:repeat(4,1fr);gap:6px;border-radius:var(--radius);background:var(--bg);padding:4px}
.tabs button{border:0;border-radius:999px;padding:8px 8px;font-size:14px;font-weight:700;background:var(--surface);color:var(--dim);box-shadow:0 1px 2px rgba(0,0,0,.06);white-space:nowrap}
.tabs button.on{background:var(--text);color:var(--bg)}
.card{margin-top:12px;border-radius:var(--radius);background:var(--surface);padding:16px;box-shadow:0 1px 3px rgba(0,0,0,.07)}
@media(min-width:640px){.card{padding:16px 20px}}
.card>h2{font-size:16px;font-weight:900;margin:0}
.card>h2 .sub{display:block;font-size:14px;font-weight:400;color:var(--dim)}
@media(min-width:640px){.card>h2 .sub{display:inline;margin-left:8px}}
.kpis{margin-top:16px;display:grid;grid-template-columns:repeat(2,1fr);gap:12px}
@media(min-width:1024px){.kpis{grid-template-columns:repeat(4,1fr)}}
.kpi{border-radius:var(--radius);background:var(--surface);padding:16px;box-shadow:0 1px 3px rgba(0,0,0,.07)}
.kpi .l{font-size:12px;font-weight:700;letter-spacing:.02em;color:var(--dim);margin:0}
.kpi .v{margin-top:4px;font-size:20px;font-weight:900;line-height:1.25;overflow-wrap:anywhere}
@media(min-width:640px){.kpi .v{font-size:24px}}
.kpi .n{margin-top:6px;font-size:12px;line-height:1.45;color:var(--dim)}
.kpistrip{margin-top:12px;display:flex;flex-wrap:wrap;gap:4px 12px;border-radius:var(--radius);background:var(--surface);padding:8px 14px;box-shadow:0 1px 3px rgba(0,0,0,.07);font-size:12px;color:var(--dim)}
.kpistrip b{color:var(--text);font-size:14px;font-weight:900}
.kpistrip .hot{color:var(--alert)}
.sec-head{margin:4px 0 0;font-size:13px;font-weight:900;letter-spacing:.04em;color:var(--accent)}
.seg{display:flex;flex-wrap:wrap;gap:6px}
.seg button,.chip{border:0;border-radius:999px;padding:6px 14px;font-size:14px;font-weight:700;background:var(--surface-alt);color:var(--dim)}
.seg button.on,.chip.on{background:var(--text);color:var(--bg)}
.chip .s{margin-left:6px;font-size:12px;font-weight:400;opacity:.8}
.ball{display:inline-flex;flex:none;align-items:center;justify-content:center;border-radius:999px;font-weight:900;color:#fff;width:36px;height:36px;font-size:16px}
.ball.sm{width:28px;height:28px;font-size:12px}.ball.lg{width:48px;height:48px;font-size:20px}
.progress{height:8px;overflow:hidden;border-radius:999px;background:var(--surface-alt)}
.progress i{display:block;height:100%;border-radius:999px;transition:width .5s}
.revbar{position:relative;height:10px;width:100%;overflow:hidden;border-radius:999px;background:var(--surface-alt)}
.revbar .ci{position:absolute;top:0;height:100%;background:var(--dim);opacity:.3}
.revbar .mid{position:absolute;left:50%;top:0;height:100%;width:1px;background:var(--text);opacity:.5}
.revbar .pt{position:absolute;top:0;height:100%;width:3px;transform:translateX(-50%);border-radius:2px;background:var(--accent)}
table{width:100%;border-collapse:collapse;font-size:14px}
th,td{padding:10px 8px;text-align:left;vertical-align:top}
thead th{background:var(--surface-alt);color:var(--dim);font-weight:700}
tbody tr{border-top:1px solid var(--border)}
tr.sel{background:var(--surface-alt)}tr.clickable{cursor:pointer}
.tblwrap{margin-top:16px;overflow:hidden;border-radius:var(--radius);border:1px solid var(--border)}
.hide-sm{display:none}@media(min-width:640px){.hide-sm{display:table-cell}}
.hide-md{display:none}@media(min-width:768px){.hide-md{display:table-cell}}
.meta{color:var(--dim);font-size:13px;line-height:1.65}
.small{font-size:12px;color:var(--dim);line-height:1.65}
.badge{display:inline-block;border-radius:999px;padding:2px 8px;font-size:12px;font-weight:700;color:#fff;vertical-align:middle;margin-left:8px}
.badge.alert{background:var(--alert)}.badge.near{background:var(--odd)}.badge.strat{background:var(--accent);color:var(--on-accent)}.badge.dim{background:var(--surface-alt);color:var(--dim)}
ul.rows{list-style:none;margin:8px 0 0;padding:0}
ul.rows>li{padding:10px 0;border-top:1px solid var(--border)}
ul.rows>li:first-child{border-top:0}
#notify-records{scroll-margin-top:76px}
ul.rows>li.flash{background:var(--surface-alt);border-radius:12px;padding-left:10px;padding-right:10px;box-shadow:inset 0 0 0 2px var(--good)}
.flex{display:flex;flex-wrap:wrap;align-items:center;gap:6px 10px}
.ml-auto{margin-left:auto}
.grid2{display:grid;gap:24px}@media(min-width:1024px){.grid2{grid-template-columns:1fr 1fr}}
.grid24{display:grid;grid-template-columns:repeat(2,1fr);gap:12px}@media(min-width:1024px){.grid24{grid-template-columns:repeat(4,1fr)}}
.altbox{border-radius:var(--radius);background:var(--surface-alt);padding:12px}
h3.sec{font-size:14px;font-weight:900;margin:0}
details>summary{cursor:pointer;font-weight:900}
input[type=text],input[type=password],input[type=number],select{width:100%;border:1px solid var(--border);border-radius:12px;background:var(--surface);color:var(--text);padding:8px 12px;font-size:16px;font-weight:700;outline:none}
input:focus,select:focus{border-color:var(--accent)}
label.f{display:block;font-size:14px;font-weight:700}
label.f input,label.f select{margin-top:4px}
.formgrid{display:grid;grid-template-columns:repeat(2,1fr);gap:12px;margin-top:12px}
@media(min-width:640px){.formgrid{grid-template-columns:repeat(3,1fr)}}
footer{margin-top:40px;border-top:1px solid var(--border);padding-top:16px;scroll-margin-top:16px}
footer h2{font-size:14px;font-weight:900;margin:0}
footer ul{margin:8px 0 0;padding-left:20px;font-size:14px;line-height:1.75;color:var(--dim)}
footer li{margin-top:6px}footer strong{color:var(--text)}
.linkbtn{background:none;border:0;font-size:12px;font-weight:700;color:var(--dim);text-decoration:underline;text-underline-offset:4px}
.hidden{display:none!important}
.numballs{display:flex;flex-wrap:wrap;gap:6px}
.numball{display:flex;height:36px;width:36px;align-items:center;justify-content:center;border-radius:999px;font-size:14px;font-weight:900;background:var(--ball);color:var(--ball-text)}
.numball.super{box-shadow:0 0 0 3px var(--alert)}
.road{display:flex;flex-wrap:wrap;gap:4px;margin-top:12px}
.road span{display:flex;height:24px;width:24px;align-items:center;justify-content:center;border-radius:999px;font-size:12px;font-weight:700;color:#fff;opacity:.85}
.road span.last{opacity:1;box-shadow:0 0 0 2px var(--surface),0 0 0 4px var(--text)}
.streamgrid{display:grid;grid-template-columns:1fr;gap:12px;margin-top:12px}
@media(min-width:640px){.streamgrid{grid-template-columns:1fr 1fr}}
.streamcard{border-radius:var(--radius);background:var(--surface);padding:16px;box-shadow:0 1px 3px rgba(0,0,0,.07)}
.streamcard.alerting{border:2px solid var(--alert)}
.stickybar{position:sticky;bottom:8px;z-index:20;margin-top:16px;display:flex;flex-wrap:wrap;align-items:center;gap:8px;border-radius:var(--radius);background:var(--surface);padding:10px 12px;box-shadow:0 8px 24px rgba(0,0,0,.16)}
.stickybar[hidden]{display:none}
.toast{position:fixed;left:50%;transform:translateX(-50%);bottom:16px;z-index:60;width:max-content;max-width:min(92vw,560px);box-sizing:border-box;border-radius:14px;background:var(--text);color:var(--bg);padding:10px 16px;font-size:14px;font-weight:700;line-height:1.5;box-shadow:0 10px 28px rgba(0,0,0,.28);text-align:center}
.toast.err{background:var(--alert);color:#fff}
.ok{color:var(--good)}.err{color:var(--alert)}
svg.chart{display:block;margin:0 auto;width:100%;max-width:672px}
.ratiobar{position:relative;margin-top:4px;display:flex;height:16px;overflow:hidden;border-radius:999px}
.ratiobar .mid{position:absolute;left:50%;top:0;height:100%;width:1px;background:var(--surface);opacity:.8}
.anchorrow{margin-top:16px;display:flex;flex-wrap:wrap;align-items:center;gap:6px}
.anchorrow .t{margin-right:4px;font-size:14px;font-weight:700;color:var(--dim)}
.anchorrow button{border:0;border-radius:999px;background:var(--surface);padding:6px 16px;font-size:14px;font-weight:700;color:var(--dim);box-shadow:0 1px 2px rgba(0,0,0,.06)}
section.anchor{scroll-margin-top:80px}
h2.big{margin-top:32px;font-size:18px;font-weight:900}
.gamehead{display:flex;flex-wrap:wrap;align-items:baseline;gap:4px 12px;margin-top:24px}
.gamehead h2{font-size:18px;font-weight:900;margin:0}
.errbox{margin-top:8px;border-radius:var(--radius);background:var(--alert-bg);padding:8px 12px;font-size:14px;color:var(--alert)}
.center{text-align:center;padding:64px 0;color:var(--dim)}
</style></head><body><main>
<div class="head">
<p id="head-sub">16 種大小單雙 · 開獎後即時刷新 · 台北時間</p>
<div class="right"><span class="status" id="head-status" role="status"></span>
<button type="button" class="btn" id="btn-refresh">立即刷新</button></div>
</div>
<p class="warncard" role="note" aria-label="警語"><b>18+ 警語</b>未滿 18 歲請勿使用。本站僅供開獎資料監測、統計與模擬，不提供投注或下單服務；每期開獎獨立隨機，過去連續與回測結果不代表未來，任何策略均不保證獲利。 <button type="button" id="btn-disclaimer">完整聲明</button></p>
<nav class="tabs" aria-label="儀表板分頁" id="tabs"></nav>
<div id="view-live"></div>
<div id="view-stats" class="hidden"></div>
<div id="view-analysis" class="hidden"></div>
<div id="view-notify" class="hidden"></div>
<div id="view-health" class="hidden"></div>
<footer id="disclaimer">
<h2>警語聲明與著作財產權</h2>
<ul>
<li><strong>年齡與法規：</strong>未滿 18 歲請勿使用本站。使用者應遵守所在地相關法規；本站不鼓勵任何博彩行為。</li>
<li><strong>本站性質：</strong>本站僅彙整公開開獎資料，提供監測、統計、回測、模擬與條件通知，不經營博彩，不接受投注、下單或代下注，也不提供保證獲利或投資建議。通知與策略訊號僅為資料條件觸發的提示，不構成投注建議。</li>
<li><strong>風險警語：</strong>每期開獎均為獨立隨機事件，過去的連續、交替與回測勝率不代表未來結果，連續多期也不代表下一期較容易反轉；倍投與追打可能快速放大虧損甚至爆倉。請自行評估並量力而為，切勿借貸或投入無法承受損失的資金。如博彩已影響生活或財務，請停止並尋求專業協助。</li>
<li><strong>資料正確性：</strong>開獎資料來自公開開獎頁彙整，可能延遲、缺期或有誤，開獎倒數亦為估算；實際結果以各遊戲官方公告為準，使用前請自行核對。因依賴本站資料所生之損失，由使用者自行承擔。</li>
<li><strong>著作財產權：</strong>本站程式、介面版面、文字、圖表及統計整理成果之著作財產權，歸本站權利人所有。未經事前書面同意，不得重製、改作、散布、公開傳輸、公開播送或作商業利用；本站內容僅供個人瀏覽與非商業學習研究。</li>
<li><strong>第三方權利：</strong>開獎號碼等事實資料，以及各遊戲、業者名稱與商標，歸原權利人所有。本站與相關彩券、遊戲或博彩業者無隸屬、合作或背書關係。</li>
</ul>
<p style="margin-top:12px;font-size:14px;font-weight:700">© <span id="year"></span> 彩球監測通知站．著作權所有，保留一切權利。</p>
<div style="margin-top:16px;text-align:center"><button type="button" class="linkbtn" id="btn-health">健康檢查</button></div>
</footer>
</main>
<script>
const CATALOG = ${JSON.stringify(STREAM_CATALOG)};
const GAMES = ${JSON.stringify(GAMES_META)};
const VARIANTS = ${JSON.stringify(STRATEGY_VARIANTS)};
const CHANNELS = ${JSON.stringify(CHANNELS)};
const LENGTHS = [3,4,5,6,7,8,9];
const $ = id => document.getElementById(id);
const esc = s => String(s ?? "").replace(/[&<>"']/g, c => ({"&":"&amp;","<":"&lt;",">":"&gt;",'"':"&quot;","'":"&#39;"}[c]));
const num = x => Number(x || 0).toLocaleString("zh-TW", { maximumFractionDigits: 2 });
const signed = x => (x > 0 ? "+" : "") + num(x);
const compactN = n => n >= 10000 ? (n / 1000).toFixed(1).replace(/\\.0$/, "") + "k" : num(n);
function fmtTime(iso) {
  if (!iso) return "—";
  return new Date(iso).toLocaleString("zh-TW", { timeZone: "Asia/Taipei",
    month: "numeric", day: "numeric", hour: "2-digit", minute: "2-digit", hour12: false });
}
function valueColor(v) {
  return v === "大" ? "var(--big)" : v === "小" ? "var(--small)" :
         v === "單" ? "var(--odd)" : v === "雙" ? "var(--even)" : "var(--dim)";
}
const OPP = ${JSON.stringify(OPPOSITE)};
function wilson(part, n) {
  if (!n) return null;
  const z = 1.96, p = part / n, d = 1 + z * z / n;
  const c = (p + z * z / (2 * n)) / d;
  const h = z * Math.sqrt(p * (1 - p) / n + z * z / (4 * n * n)) / d;
  return [Math.max(0, (c - h) * 100), Math.min(100, (c + h) * 100)];
}
// cell = [decided, reversal, continuation, tie]
const cellN = c => (c ? c[0] : 0);
const cellRev = c => (c ? c[1] : 0);
const pctOf = (part, n) => n > 0 ? (part / n * 100).toFixed(1) + "%" : "—";
function ciText(c) {
  const ci = wilson(cellRev(c), cellN(c));
  return ci ? ci[0].toFixed(0) + "–" + ci[1].toFixed(0) + "%" : "—";
}
function ball(v, size) {
  return '<span class="ball ' + (size || "") + '" style="background:' + valueColor(v) + '">' + esc(v || "和") + "</span>";
}
function progress(v, max, alert, warn) {
  const color = alert ? "var(--alert)" : warn ? "var(--odd)" : "var(--accent)";
  return '<div class="progress" aria-hidden="true"><i style="width:' +
    Math.min(100, max ? v / max * 100 : 0) + "%;background:" + color + '"></i></div>';
}
function revBar(c) {
  const n = cellN(c), ci = wilson(cellRev(c), n);
  return '<div class="revbar" aria-hidden="true">' +
    (ci ? '<div class="ci" style="left:' + ci[0] + "%;width:" + Math.max(1, ci[1] - ci[0]) + '%"></div>' : "") +
    '<div class="mid"></div>' +
    (n ? '<div class="pt" style="left:' + (cellRev(c) / n * 100) + '%"></div>' : "") + "</div>";
}
function card(title, sub, body, id) {
  return '<section class="card"' + (id ? ' id="' + id + '"' : "") + ">" +
    (title ? "<h2>" + esc(title) + (sub ? '<span class="sub">' + esc(sub) + "</span>" : "") + "</h2>" : "") +
    body + "</section>";
}
function kpi(label, value, note, tone) {
  return '<div class="kpi"><p class="l">' + esc(label) + '</p><p class="v"' +
    (tone ? ' style="color:' + tone + '"' : "") + ">" + esc(value) + "</p>" +
    (note ? '<p class="n">' + esc(note) + "</p>" : "") + "</div>";
}
function seg(label, options, value, attr) {
  return '<div class="seg" role="group" aria-label="' + esc(label) + '">' +
    options.map(([k, t]) => '<button type="button" aria-pressed="' + (String(k) === String(value)) +
      '" class="' + (String(k) === String(value) ? "on" : "") + '" data-' + attr + '="' + esc(k) + '">' +
      esc(t) + "</button>").join("") + "</div>";
}
function chip(label, sub, on, attr, val) {
  return '<button type="button" aria-pressed="' + !!on + '" aria-label="' + esc(label) +
    '" class="chip' + (on ? " on" : "") + '" data-' + attr + '="' + esc(val ?? label) + '">' +
    (on ? "✓ " : "") + esc(label) + (sub ? '<span class="s">' + esc(sub) + "</span>" : "") + "</button>";
}
function curveSvg(points) {
  if (!points || points.length < 2) return "";
  const min = Math.min(...points), max = Math.max(...points), span = max - min || 1;
  const W = 400, H = 170, padL = 52, padR = 14, padT = 16, padB = 24;
  const x = i => padL + i / (points.length - 1) * (W - padL - padR);
  const y = v => padT + (1 - (v - min) / span) * (H - padT - padB);
  const pts = points.map((v, i) => x(i).toFixed(1) + "," + y(v).toFixed(1)).join(" ");
  const last = points[points.length - 1], first = points[0];
  const stroke = last >= first ? "var(--good)" : "var(--bad)";
  let h = '<svg viewBox="0 0 ' + W + " " + H + '" class="chart" role="img" aria-label="資金曲線，起點 ' +
    signed(first) + "，終點 " + signed(last) + "，最低 " + signed(min) + "，最高 " + signed(max) + '">';
  for (const t of [max, (max + min) / 2, min]) {
    h += '<line x1="' + padL + '" x2="' + (W - padR) + '" y1="' + y(t) + '" y2="' + y(t) +
      '" stroke="var(--border)"/><text x="' + (padL - 5) + '" y="' + (y(t) + 4) +
      '" text-anchor="end" font-size="11" fill="var(--dim)">' + num(Math.round(t)) + "</text>";
  }
  if (min < 0 && max > 0)
    h += '<line x1="' + padL + '" x2="' + (W - padR) + '" y1="' + y(0) + '" y2="' + y(0) +
      '" stroke="var(--dim)" stroke-dasharray="4 3"/>';
  h += '<polygon points="' + x(0) + "," + y(first) + " " + pts + " " + x(points.length - 1) + "," +
    (H - padB) + " " + x(0) + "," + (H - padB) + '" fill="' + stroke + '" opacity="0.12"/>';
  h += '<polyline points="' + pts + '" fill="none" stroke="' + stroke +
    '" stroke-width="2.5" stroke-linejoin="round"/>';
  h += '<circle cx="' + x(points.length - 1) + '" cy="' + y(last) + '" r="4" fill="' + stroke + '"/>';
  h += '<text x="' + x(points.length - 1) + '" y="' + Math.max(12, y(last) - 8) +
    '" text-anchor="end" font-size="12" font-weight="bold" fill="' + stroke + '">' +
    signed(Math.round(last * 100) / 100) + "</text>";
  h += '<text x="' + padL + '" y="' + (H - 6) + '" font-size="11" fill="var(--dim)">第 1 次觸發</text>';
  h += '<text x="' + (W - padR) + '" y="' + (H - 6) +
    '" text-anchor="end" font-size="11" fill="var(--dim)">第 ' + num(points.length) + " 次</text></svg>";
  return h;
}
function revRateChart(cells, modeWord, selectedLen) {
  const data = cells.map((c, i) => ({ len: LENGTHS[i], c,
    pct: cellN(c) ? cellRev(c) / cellN(c) * 100 : null, ci: wilson(cellRev(c), cellN(c)) }))
    .filter(d => d.pct !== null && d.ci);
  if (data.length < 2) return '<p class="meta" style="margin-top:12px">樣本不足，尚無折線圖。</p>';
  let lo = Math.min(50, ...data.map(d => d.ci[0])), hi = Math.max(50, ...data.map(d => d.ci[1]));
  const pad = Math.max(1.5, (hi - lo) * 0.18);
  lo = Math.max(0, Math.floor((lo - pad) * 2) / 2);
  hi = Math.min(100, Math.ceil((hi + pad) * 2) / 2);
  if (hi - lo < 6) { lo = Math.max(0, lo - (6 - (hi - lo)) / 2); hi = lo + 6; }
  const W = 400, H = 230, padL = 40, padR = 14, padT = 22, padB = 38;
  const x = i => padL + i / (data.length - 1) * (W - padL - padR);
  const y = v => padT + (1 - (v - lo) / (hi - lo)) * (H - padT - padB);
  const line = data.map((d, i) => x(i).toFixed(1) + "," + y(d.pct).toFixed(1)).join(" ");
  const band = data.map((d, i) => x(i).toFixed(1) + "," + y(d.ci[1]).toFixed(1)).join(" ") + " " +
    [...data].reverse().map((d, i) => x(data.length - 1 - i).toFixed(1) + "," + y(d.ci[0]).toFixed(1)).join(" ");
  let h = '<svg viewBox="0 0 ' + W + " " + H + '" class="chart" role="img" aria-label="' +
    esc(modeWord) + '反轉率折線圖，灰藍帶為 95% 信賴區間，虛線為 50%">';
  for (const t of [lo, lo + (hi - lo) / 2, hi]) {
    h += '<line x1="' + padL + '" x2="' + (W - padR) + '" y1="' + y(t) + '" y2="' + y(t) +
      '" stroke="var(--border)"/><text x="' + (padL - 5) + '" y="' + (y(t) + 4) +
      '" text-anchor="end" font-size="11" fill="var(--dim)">' + t.toFixed(0) + "%</text>";
  }
  h += '<polygon points="' + band + '" fill="var(--accent)" opacity="0.16"/>';
  h += '<line x1="' + padL + '" x2="' + (W - padR) + '" y1="' + y(50) + '" y2="' + y(50) +
    '" stroke="var(--alert)" stroke-width="1.2" stroke-dasharray="5 4"/>';
  h += '<text x="' + (W - padR) + '" y="' + (y(50) - 5) +
    '" text-anchor="end" font-size="11" fill="var(--alert)">50%（擲硬幣）</text>';
  h += '<polyline points="' + line + '" fill="none" stroke="var(--accent)" stroke-width="2.5" stroke-linejoin="round"/>';
  data.forEach((d, i) => {
    h += '<circle cx="' + x(i) + '" cy="' + y(d.pct) + '" r="' + (d.len === selectedLen ? 6 : 4) +
      '" fill="var(--surface)" stroke="var(--accent)" stroke-width="' +
      (d.len === selectedLen ? 3.5 : 2.5) + '" style="cursor:pointer" data-btlen="' + d.len +
      '"><title>連 ' + d.len + " 期：反轉 " + d.pct.toFixed(1) + "%（CI " + ciText(d.c) +
      "），樣本 " + num(cellN(d.c)) + "</title></circle>";
    h += '<text x="' + x(i) + '" y="' + Math.max(12, y(d.pct) - 11) +
      '" text-anchor="middle" font-size="11.5" font-weight="bold" fill="var(--text)">' +
      d.pct.toFixed(1) + "</text>";
    h += '<text x="' + x(i) + '" y="' + (H - 20) + '" text-anchor="middle" font-size="11.5" fill="var(--text)">連' + d.len + "</text>";
    h += '<text x="' + x(i) + '" y="' + (H - 6) + '" text-anchor="middle" font-size="10" fill="var(--dim)">n=' + compactN(cellN(d.c)) + "</text>";
  });
  return h + "</svg>";
}
function ratioBars(totals) {
  return [["大", "小"], ["單", "雙"]].map(([a, b]) => {
    const na = totals[a] || 0, nb = totals[b] || 0, total = na + nb;
    const pa = total ? na / total * 100 : 50;
    return '<div style="margin-top:12px"><div class="flex" style="font-size:14px">' +
      '<span style="font-weight:900;color:' + valueColor(a) + '">' + a + " " + pa.toFixed(2) + "%</span>" +
      '<span class="small">' + num(na) + ' 次</span><span class="small ml-auto">' + num(nb) + " 次</span>" +
      '<span style="font-weight:900;color:' + valueColor(b) + '">' + b + " " + (100 - pa).toFixed(2) + "%</span></div>" +
      '<div class="ratiobar" role="img" aria-label="' + a + " " + pa.toFixed(2) + "%（" + num(na) +
      " 次），" + b + " " + (100 - pa).toFixed(2) + "%（" + num(nb) + " 次），樣本 " + num(total) + '">' +
      '<div style="width:' + pa + "%;background:" + valueColor(a) + '"></div>' +
      '<div style="width:' + (100 - pa) + "%;background:" + valueColor(b) + '"></div>' +
      '<div class="mid"></div></div></div>';
  }).join("");
}
function streakDist(cells, modeWord, selectedLen, clickable) {
  const data = cells.map((c, i) => ({ len: LENGTHS[i], n: cellN(c) }));
  const maxN = Math.max(...data.map(d => d.n), 1);
  const W = 400, H = 200, padL = 14, padR = 14, padT = 24, padB = 34;
  const slot = (W - padL - padR) / data.length, barW = Math.min(38, slot * 0.62);
  const bh = n => n > 0 ? Math.max(3, Math.log10(n + 1) / Math.log10(maxN + 1) * (H - padT - padB)) : 0;
  let h = '<svg viewBox="0 0 ' + W + " " + H + '" class="chart" role="img" aria-label="' +
    esc(modeWord) + ' streak 分布（對數刻度）">';
  h += '<line x1="' + padL + '" x2="' + (W - padR) + '" y1="' + (H - padB) + '" y2="' + (H - padB) +
    '" stroke="var(--border)" stroke-width="1.5"/>';
  data.forEach((d, i) => {
    const cx = padL + slot * i + slot / 2, height = bh(d.n);
    h += '<rect x="' + (cx - barW / 2) + '" y="' + (H - padB - height) + '" width="' + barW +
      '" height="' + height + '" rx="4" fill="var(--accent)" opacity="' +
      (selectedLen === undefined ? 0.85 : d.len === selectedLen ? 1 : 0.45) + '"' +
      (clickable ? ' style="cursor:pointer" data-btlen="' + d.len + '"' : "") +
      "><title>" + esc(modeWord) + "連 " + d.len + " 期：" + num(d.n) + " 次</title></rect>";
    h += '<text x="' + cx + '" y="' + (H - padB - height - 6) +
      '" text-anchor="middle" font-size="11" font-weight="bold" fill="var(--text)">' + compactN(d.n) + "</text>";
    h += '<text x="' + cx + '" y="' + (H - 18) + '" text-anchor="middle" font-size="11.5" fill="var(--text)">連' + d.len + "</text>";
    h += '<text x="' + cx + '" y="' + (H - 4) + '" text-anchor="middle" font-size="10" fill="var(--dim)">期</text>';
  });
  return h + "</svg>";
}

// ---- 全域狀態 ----
let S = null;            // /api/state（live）
let VIEWS = null;        // 瀏覽人數（今日/累計不重複裝置）
let recordsExpanded = false; // 通知紀錄超過5則縮放（預設只顯示最新5則）
let A = null;            // /api/analysis（懶載）
let profile = null;      // 個人設定（publicProfile）
let botUsername = null;
let tab = "live";
let monitorFilter = "all";
const statsSel = { scope: "today", streakMode: "same" };
const btSel = { scopeMode: "time", days: 183, periods: 1000, mode: "same", len: 5, customMsg: "" };
const stratSel = { n: 5, variant: "flat1", payout: "1.95" };
const simSel = { base: "100", bankroll: "10000", payout: "1.95", entryN: 5, cap: 6, scope: "merged" };
function mySettings() {
  return profile?.settings || { threshold: 7, nearThreshold: 6, modeSame: true, modeAlt: true,
    strategyEnabled: false, strategyN: 7, strategyVariant: "mart6", streamModes: {} };
}
function streamMode(id) { return mySettings().streamModes?.[id] || "both"; }
function displayEnabled(id) { const m = streamMode(id); return m === "both" || m === "display"; }
function notifyEnabled(id) { const m = streamMode(id); return m === "both" || m === "notify"; }
function streamOf(id) {
  const st = (S?.streams || {})[id] || {};
  const name = st.name || (CATALOG.find(([x]) => x === id) || [])[1] || id;
  const same = st.same || 0, alt = st.alt || 0;
  const cfg = mySettings();
  const alert = notifyEnabled(id) &&
    ((cfg.modeSame && same >= cfg.threshold) || (cfg.modeAlt && alt >= cfg.threshold));
  const length = cfg.modeSame && same >= cfg.threshold ? same : alt;
  let signal = null;
  if (cfg.strategyEnabled && st.last && (same >= cfg.strategyN || alt >= cfg.strategyN)) {
    const cap = (VARIANTS.find(([v]) => v === cfg.strategyVariant) || [])[2] || 6;
    const altMode = !(same >= cfg.strategyN);
    const streak = altMode ? alt : same;
    const hand = streak - cfg.strategyN + 1;
    signal = { hand, cap, capped: hand > cap, altMode,
      betUnits: cfg.strategyVariant.startsWith("mart") ? 2 ** (Math.min(hand, cap) - 1) : 1,
      direction: altMode ? st.last : OPP[st.last], streak };
  }
  return { id, name, game: id.split(".")[0], same, alt, last: st.last || null,
           recent: st.recent || [],
           stats100: st.stats100, stats300: st.stats300,
           alert, length, signal, best: Math.max(same, alt) };
}
const allStreams = () => CATALOG.map(([id]) => streamOf(id));
function gameMeta(id) { return GAMES.find(g => g.id === id); }
function latestOf(gid) {
  const l = (S?.latest || {})[gid];
  if (!l) return null;
  const numbers = l.numbers || [];
  // 時間欄統一台北 HH:MM：希臘 epoch ms 轉台北；其餘（含斯洛伐克，
  // 期號中歐 21:54 → time 04:54 次日）來源已是台北，不再加時差。
  let time = "";
  const raw = String(l.time || "");
  if (/^\\d{12,}$/.test(raw)) {
    time = new Date(Number(raw)).toLocaleTimeString("zh-TW",
      { timeZone: "Asia/Taipei", hour: "2-digit", minute: "2-digit", hour12: false });
  } else if (/^\\d{1,2}:\\d{2}$/.test(raw)) {
    const parts = raw.split(":").map(Number);
    time = String(parts[0]).padStart(2, "0") + ":" + String(parts[1]).padStart(2, "0");
  }
  return { period: l.period, time,
           numbers, sum: numbers.reduce((a, b) => a + b, 0), superNum: l.super ?? null };
}
function sumLabels(sum) {
  if (sum === 810) return ["和", "和"];
  return [sum > 810 ? "大" : "小", sum % 2 ? "單" : "雙"];
}
function superLabels(n) { return [n >= 41 ? "大" : "小", n % 2 ? "單" : "雙"]; }
function colored(v) { return '<b style="color:' + valueColor(v) + '">' + esc(v) + "</b>"; }

function streamBadges(s) {
  return (s.signal && !s.signal.capped
    ? '<span class="badge strat">策略' + (s.signal.hand === 1 ? "進場" : "追打第" + s.signal.hand + "手") +
      "押" + esc(s.signal.direction) + "</span>" : "") +
    (!notifyEnabled(s.id) ? '<span class="badge dim">只顯示不通知</span>' : "");
}

// ---- 即時監控 ----
let countdownTimer = null;
// 最新一期開獎時刻（台北 HH:MM → epoch ms）；來源無時間欄回 null
function lastDrawMs(g) {
  const m = /^(\\d{2}):(\\d{2})$/.exec(latestOf(g.id)?.time || "");
  if (!m) return null;
  const now = Date.now(), DAY = 86400000, TZ = 8 * 3600000;
  const midnight = Math.floor((now + TZ) / DAY) * DAY - TZ;
  const t = midnight + (Number(m[1]) * 60 + Number(m[2])) * 60000;
  return t > now + g.intervalMin * 60000 ? t - DAY : t;
}
function countdownSec(g) {
  const intervalMs = g.intervalMin * 60000, now = Date.now();
  const base = lastDrawMs(g) ?? (S?.updated_at ? new Date(S.updated_at).getTime() : now);
  return Math.ceil((intervalMs - Math.max(0, now - base) % intervalMs) / 1000);
}
const fmtCountdown = sec => String(Math.floor(sec / 60)).padStart(2, "0") + ":" +
  String(sec % 60).padStart(2, "0");
function renderLive() {
  const el = $("view-live");
  if (!S || !Object.keys(S.streams || {}).length) {
    el.innerHTML = '<div class="card" style="text-align:center;padding:40px 16px">' +
      '<p style="font-weight:700;margin:0">尚無監測資料</p>' +
      '<p class="meta">collector 尚未推送或推送中斷，資料進來後這裡會自動顯示 16 種即時監控。通知設定仍可先建立。</p>' +
      '<button type="button" class="btn" data-act="refresh">重新載入</button></div>';
    return;
  }
  const cfg = mySettings(), TH = cfg.threshold, NEAR = cfg.nearThreshold;
  const ranked = allStreams().sort((a, b) => b.best - a.best);
  const displayed = ranked.filter(s => displayEnabled(s.id));
  const alerting = ranked.filter(s => s.alert);
  const near = displayed.filter(s => !s.alert && notifyEnabled(s.id) && s.best >= NEAR);
  const top = displayed[0];
  const kpiHtml = '<div class="kpistrip" id="kpi-strip">' +
    '<span>通知中 <b class="' + (alerting.length ? "hot" : "") + '">' + alerting.length + " 種</b></span>" +
    '<span>接近' + TH + '期 <b>' + near.length + " 種</b></span>" +
    '<span>最長 <b>' + (top ? top.best + " 期" : "—") + "</b>" +
    (top ? " " + esc(top.name) : "") + "</span>" +
    '<span>今日瀏覽 <b>' + (VIEWS ? VIEWS.today : "—") + ' 人</b></span>' +
    '<span>累計 <b>' + (VIEWS ? VIEWS.total : "—") + ' 人</b></span>' +
    '<span class="ml-auto">更新 <b>' + (S.updated_at ? fmtTime(S.updated_at) : "—") + "</b></span></div>";
  // 策略訊號卡
  const stratN = cfg.strategyN, variantLabel =
    (VARIANTS.find(([v]) => v === cfg.strategyVariant) || [])[1] || "";
  const signals = ranked.filter(s => s.signal);
  let sigBody;
  if (!cfg.strategyEnabled)
    sigBody = '<p class="meta" style="margin-top:8px">策略訊號目前關閉。到「通知設定」開啟後，任一種連到 ' +
      stratN + " 期一樣會在這裡顯示進場／追打訊號（僅模擬，不下注）。</p>";
  else if (!signals.length)
    sigBody = '<p class="meta" style="margin-top:8px">目前沒有種別連到 ' + stratN + " 期，暫無進場訊號。</p>";
  else
    sigBody = '<ul class="rows">' + signals.map(s => {
      const sig = s.signal;
      return '<li class="flex" style="font-size:14px">' + ball(sig.direction, "sm") +
        '<span style="font-weight:700">' + esc(s.name) + '</span><span class="meta">' +
        (sig.altMode ? "交替 " : "連" + esc(s.last) + " ") + sig.streak + ' 期</span><span class="ml-auto" style="font-weight:900;color:' +
        (sig.capped ? "var(--dim)" : "var(--accent)") + '">' +
        (sig.capped ? "已追滿 " + sig.cap + " 手"
          : sig.hand === 1 ? "第1手注碼" + sig.betUnits + "單位買" + sig.direction
          : "第" + sig.hand + "/" + sig.cap + "手注碼" + sig.betUnits + "單位買" + sig.direction) + "</span></li>";
    }).join("") + "</ul>";
  const sigCard = signals.length ? card("策略訊號", "連 " + stratN + " 期押反邊進場 · " + variantLabel, sigBody) : "";
  // 5 遊戲最新期號
  const gamesBody = '<ul class="rows">' + GAMES.map(g => {
    const l = latestOf(g.id), err = (S.errors || {})[g.id];
    let line;
    if (l) {
      const [sv, pv] = sumLabels(l.sum);
      line = '<span>期號 <b>' + esc(l.period) + "</b>" +
        (l.time ? ' <span class="meta">· ' + esc(l.time) + "</span>" : "") + "</span>" +
        '<span class="ml-auto">總和 <b>' + l.sum + "</b> " + colored(sv) + "·" + colored(pv) +
        (l.superNum !== null && g.superLabel
          ? "  " + esc(g.superLabel) + " <b>" + String(l.superNum).padStart(2, "0") + "</b> " +
            colored(superLabels(l.superNum)[0]) + "·" + colored(superLabels(l.superNum)[1]) : "") +
        "</span>";
    } else line = '<span class="meta">尚無資料</span>';
    const sec = countdownSec(g);
    const nextClock = new Date(Date.now() + sec * 1000).toLocaleTimeString("zh-TW",
      { timeZone: "Asia/Taipei", hour: "2-digit", minute: "2-digit", hour12: false });
    // 來源停更逾 30 分鐘不顯示假倒數，改標停更（斯洛伐克停開實例）
    const lastMs = lastDrawMs(g);
    const staleMin = lastMs === null ? null : Math.round((Date.now() - lastMs) / 60000);
    const countdownLine = staleMin !== null && staleMin > 30
      ? '<p class="small" style="color:var(--alert);margin:4px 0 0">來源停更約 ' + staleMin +
        " 分鐘（可能停開或來源延遲，恢復後自動跟上）</p>"
      : '<p class="small" style="margin:4px 0 0">下期開獎倒數（估算） <b style="font-size:14px;color:var(--text)" data-countdown="' +
        g.id + '">' + fmtCountdown(sec) + "</b>（約 " + nextClock + "，每 " + g.intervalMin +
        " 分鐘一期，到時自動刷新）</p>";
    return '<li style="font-size:14px"><div class="flex" style="align-items:baseline">' +
      '<span style="font-weight:700">' + esc(g.name) + "</span>" + line + "</div>" +
      countdownLine +
      (err ? '<p class="small" style="color:var(--alert);margin:4px 0 0">這次抓取失敗（' + esc(err) + "），顯示上次資料</p>" : "") +
      "</li>";
  }).join("") + '</ul><button type="button" class="btn" data-act="refresh" style="margin-top:12px">即時刷新</button>';
  const gamesCard = card("5 遊戲最新期號", null, gamesBody);
  // streak 排行
  let rankBody;
  if (!displayed.length)
    rankBody = '<p class="meta" style="margin-top:8px">目前沒有設為顯示的種別（只通知的仍會通知並進通知紀錄），到通知設定可調整每種模式。</p>';
  else
    rankBody = '<ul class="rows">' + displayed.map(s => {
      const warn = !s.alert && notifyEnabled(s.id) && s.best >= NEAR;
      return '<li class="flex" style="align-items:center;gap:12px' +
        (s.alert ? ";background:var(--alert-bg);border-radius:8px;padding-left:8px;padding-right:8px" : "") + '">' +
        ball(s.last) + '<div style="min-width:0;flex:1"><p style="margin:0;font-size:14px;font-weight:700;line-height:1.45">' +
        esc(s.name) +
        (s.alert ? '<span class="badge alert">通知中 ' + s.length + " 期</span>" : "") +
        (warn ? '<span class="badge near">接近 ' + TH + " 期</span>" : "") +
        streamBadges(s) +
        '</p><p class="small" style="margin:0">連續' + esc(s.last || "和") + " " + s.same +
        " 期 · 連續交替 " + s.alt + ' 期</p><div style="margin-top:6px">' +
        progress(s.best, TH, s.alert, warn) + "</div></div>" +
        '<span style="flex:none;font-size:18px;font-weight:900' +
        (s.alert ? ";color:var(--alert)" : warn ? ";color:var(--odd)" : "") + '">' + s.best +
        '<span style="font-size:14px;font-weight:400;color:var(--dim)">/' + TH + "</span></span></li>";
    }).join("") + "</ul>";
  const rankCard = card(displayed.length + " 種目前 streak",
            "依最長排序 · 紅色通知中 · 橘色接近警示", rankBody, "streak-rank");
  // 16 種目前 streak 移到最上面（使用者 2026-12-24 定版）：第一眼看到，KPI/策略/期號在後。
  let h = rankCard + kpiHtml + sigCard + gamesCard;
  // 監測卡摺疊
  h += '<details style="margin-top:16px" id="monitor-details" data-d="monitor"><summary class="card" style="margin-top:0;font-size:16px">監測卡' +
    '<span style="margin-left:8px;font-size:14px;font-weight:400;color:var(--dim)">16 種卡片、通知紀錄、判定與來源（點開展開）</span></summary>' +
    '<div id="monitor-body"></div></details>';
  // 重繪前記住使用者展開的區塊，刷新後不收合
  const opened = [...el.querySelectorAll("details[open]")].map(d => d.dataset.d);
  el.innerHTML = h;
  renderMonitor();
  for (const d of el.querySelectorAll("details")) if (opened.includes(d.dataset.d)) d.open = true;
  clearInterval(countdownTimer);
  countdownTimer = setInterval(() => {
    if (document.hidden || tab !== "live") return;
    document.querySelectorAll("[data-countdown]").forEach(node => {
      const g = gameMeta(node.dataset.countdown);
      if (g) node.textContent = fmtCountdown(countdownSec(g));
    });
  }, 1000);
}
function streamCard(s) {
  const cfg = mySettings(), TH = cfg.threshold, NEAR = cfg.nearThreshold;
  const warn = !s.alert && notifyEnabled(s.id) && s.best >= NEAR;
  const metricLabel = s.name.replace(/^.*\\s/, "");
  const winRow = (w, label) => {
    if (!w) return "";
    const counts = w.counts || {};
    const parts = Object.entries(counts).filter(([k]) => k !== "和")
      .map(([k, v]) => '<span><b style="color:' + valueColor(k) + '">' + esc(k) + "</b> " + v +
        "（" + (w.n ? Math.round(v / w.n * 100) : 0) + "%）</span>").join(" ");
    return '<p class="flex" style="margin:6px 0 0;font-size:14px"><span style="font-weight:700">' +
      label + (w.n < w.window ? "（" + w.n + "）" : "") + "</span>" + parts +
      (counts["和"] ? '<span class="meta">和 ' + counts["和"] + "</span>" : "") +
      '<span class="small ml-auto">最長 連' + esc(w.longest_same_val || "—") + " " +
      (w.longest_same ?? "—") + " · 交替 " + (w.longest_alt ?? "—") + "</span></p>";
  };
  return '<article class="streamcard' + (s.alert ? " alerting" : "") + '" aria-label="' + esc(s.name) + '">' +
    '<div class="flex" style="align-items:flex-start;gap:12px">' + ball(s.last, "lg") +
    '<div style="min-width:0;flex:1"><h3 style="margin:0;font-weight:900;font-size:16px">' + esc(metricLabel) +
    (s.alert ? '<span class="badge alert">通知中 ' +
      (s.same >= s.alt ? "連續" + esc(s.last) : "連續交替") + " " + s.length + " 期</span>" : "") +
    streamBadges(s) + "</h3>" +
    '<p class="meta" style="margin:2px 0 0">' +
    (s.last ? '連續<b style="color:' + valueColor(s.last) + '"> ' + esc(s.last) + " " + s.same +
      ' 期</b> · 交替 <b style="color:var(--text)">' + s.alt + "</b> 期"
      : "最新一期和（總和 810），連續中斷") + "</p>" +
    '<div style="margin-top:8px">' + progress(s.best, TH, s.alert, warn) + "</div></div>" +
    '<span style="flex:none;font-size:18px;font-weight:900">' + s.best +
    '<span style="font-size:14px;font-weight:400;color:var(--dim)">/' + TH + "</span></span></div>" +
    '<div style="margin-top:12px">' + winRow(s.stats100, "近 100 期") + winRow(s.stats300, "近 300 期") + "</div>" +
    '<div class="road" aria-label="' + esc(s.name) + " 近 " + s.recent.length + ' 期路單（舊到新）">' +
    (s.recent.length ? s.recent.map((v, i) =>
      '<span class="' + (i === s.recent.length - 1 ? "last" : "") + '" style="background:' +
      valueColor(v) + '">' + esc(v || "和") + "</span>").join("")
      : '<span class="meta" style="background:none;color:var(--dim);width:auto">尚無資料</span>') +
    "</div></article>";
}
function renderMonitor() {
  const el = $("monitor-body");
  if (!el || !S) return;
  const cfg = mySettings(), TH = cfg.threshold, NEAR = cfg.nearThreshold;
  const streams = allStreams();
  const alerting = streams.filter(s => s.alert);
  const displayCount = streams.filter(s => displayEnabled(s.id)).length;
  const nearCount = streams.filter(s => displayEnabled(s.id) && notifyEnabled(s.id) && s.best >= NEAR).length;
  const strategyCount = streams.filter(s => s.signal).length;
  const visible = gid => streams.filter(s => {
    if (s.game !== gid) return false;
    if (monitorFilter === "alert") return s.alert;
    if (monitorFilter === "strategy") return !!s.signal;
    if (!displayEnabled(s.id)) return false;
    if (monitorFilter === "near") return notifyEnabled(s.id) && s.best >= NEAR;
    return true;
  });
  const options = [["all", "顯示中 " + displayCount + " 種"],
                   ["alert", "通知中 " + alerting.length],
                   ["near", "接近（≥" + NEAR + " 期）" + nearCount]];
  if (cfg.strategyEnabled) options.push(["strategy", "策略訊號 " + strategyCount]);
  let h = '<div style="margin-top:16px">' + seg("篩選種別", options, monitorFilter, "mfilter") + "</div>";
  let anyVisible = false;
  for (const g of GAMES) {
    const list = visible(g.id);
    if (monitorFilter !== "all" && !list.length) continue;
    anyVisible = true;
    const l = latestOf(g.id), err = (S.errors || {})[g.id];
    const cov = (S.coverage || {})[g.id] || {};
    h += '<section aria-label="' + esc(g.name) + '"><div class="gamehead"><h2>' + esc(g.name) + "</h2>" +
      '<span class="meta">每 ' + g.intervalMin + " 分鐘一期</span>" +
      (l ? '<span class="meta">最新期號 ' + esc(l.period) + (l.time ? " · " + esc(l.time) : "") + "</span>" : "") +
      '<span class="small ml-auto">已累積 ' + num(cov.history_n || 0) + " 期（≈" +
      (cov.approx_days ?? "—") + ' 天） · <a href="' + esc(g.sourceUrl) +
      '" target="_blank" rel="noreferrer" style="color:inherit">' + esc(g.sourceName) + "</a></span></div>";
    if (err) h += '<p class="errbox">' + esc(g.name) + " 這次抓取失敗（" + esc(err) + "），以下為上次資料。</p>";
    if (l) {
      const [sv, pv] = sumLabels(l.sum);
      h += '<div class="card" style="margin-top:12px"><div class="numballs" aria-label="' +
        esc(g.name) + ' 最新開獎號碼">' +
        l.numbers.map(n => '<span class="numball' +
          (l.superNum !== null && n === l.superNum ? " super" : "") + '">' +
          String(n).padStart(2, "0") + "</span>").join("") + "</div>" +
        '<p style="margin:12px 0 0;font-size:14px">總和 <b style="font-size:16px">' + l.sum + "</b> " +
        colored(sv) + "·" + colored(pv) +
        (l.superNum !== null && g.superLabel
          ? "   " + esc(g.superLabel) + ' <b style="font-size:16px">' +
            String(l.superNum).padStart(2, "0") + "</b> " + colored(superLabels(l.superNum)[0]) +
            "·" + colored(superLabels(l.superNum)[1]) + ' <span class="meta">（紅圈）</span>' : "") +
        "</p></div>";
    } else {
      h += '<p class="card meta" style="margin-top:12px">尚無開獎資料，按「立即刷新」抓取。</p>';
    }
    if (!list.length) {
      h += '<p class="meta" style="margin-top:12px">本遊戲的種別已設為只通知或都不，不顯示卡片（到通知設定可改）。</p>';
    } else {
      const open = monitorFilter !== "all";
      h += '<details style="margin-top:12px" data-d="' + g.id + '"' + (open ? " open" : "") +
        '><summary class="meta" style="font-weight:700">' + list.length +
        " 種卡片（目前連續、近 100／300 期、路單）</summary>" +
        '<div class="streamgrid">' + list.map(streamCard).join("") + "</div></details>";
    }
    h += "</section>";
  }
  if (monitorFilter !== "all" && !anyVisible) {
    h += '<p class="center">' + (monitorFilter === "alert" ? "目前沒有通知中的種別。"
      : monitorFilter === "strategy" ? "目前沒有策略訊號。"
      : "目前沒有連到 " + NEAR + " 期以上的種別。") + "</p>";
  }
  // 通知紀錄（個人）
  const deliveries = profile?.deliveries || [];
  h += card(null, null,
    '<details data-d="records"><summary style="font-size:16px">通知紀錄</summary>' +
    (deliveries.length
      ? '<ul class="rows">' + (recordsExpanded ? deliveries : deliveries.slice(0, 5)).map(d =>
          '<li class="flex" style="font-size:14px">' + ball(d.last, "sm") +
          '<span style="font-weight:700">' + esc(d.name) + '</span><span style="color:var(--alert)">' +
          esc(d.mode) + (d.length ? " " + d.length + " 期" : "") + '</span><span class="meta">期號 ' +
          esc(d.period) + '</span><span class="meta ml-auto">' + fmtTime(d.at) + "</span></li>").join("") + "</ul>" +
        (deliveries.length > 5
          ? '<button type="button" class="btn alt" data-act="records-toggle" style="margin-top:8px">' +
            (recordsExpanded ? "收起（只顯示最新 5 則）" : "展開全部 " + deliveries.length + " 則") + "</button>"
          : "")
      : '<p class="meta" style="margin-top:8px">' +
        (profile ? "尚無通知紀錄。任一種連到 " + TH + " 期一樣或交替時會出現在這裡，延續每期各記一筆直到中斷。"
                 : "建立「我的通知」後，達你的門檻的通知會記在這裡。") + "</p>") +
    "</details>");
  h += card(null, null,
    '<details data-d="rules"><summary style="font-size:16px">判定與來源</summary>' +
    '<div class="meta" style="margin-top:8px">' +
    "<p>判定：總和 &gt;810 大、&lt;810 小、=810 和（大小與單雙皆中斷）；超級獎號／BullsEye 01–40 小、41–80 大；單雙看奇偶。連續 " +
    TH + " 期一樣或連續 " + TH + " 期交替就通知，之後每期延續就持續通知，直到中斷。每 2 分鐘自動刷新開獎。</p>" +
    "<p>歷史保留半年：希臘來源可逐日回溯（實測至少 2 年）已回補半年；其餘遊戲來源一次給約 100 期（加拿大約 10 期）、日期查詢只給當日最後 20 期，無法回補連續歷史，靠每 2 分鐘刷新累積，一週／一個月／3 個月／半年統計與回測隨覆蓋補滿（進度見統計頁）。</p>" +
    "<p>開獎資料來自公開開獎頁（各遊戲標示於即時監控下方監測卡）。本頁只做統計監測與模擬計算，不下注。</p>" +
    "</div></details>");
  el.innerHTML = h;
}

// ---- 統計 ----
function ratioTotals(streamStats) {
  const totals = { "大": 0, "小": 0, "單": 0, "雙": 0 };
  for (const id of Object.keys(streamStats || {})) {
    const counts = streamStats[id]?.counts || {};
    for (const v of Object.keys(totals)) totals[v] += counts[v] || 0;
  }
  return totals;
}
function gameCountBars(rows) {
  const max = Math.max(...rows.map(r => r.count), 1);
  return '<ul class="rows" style="margin-top:8px">' + rows.map(r =>
    '<li style="border:0;padding:6px 0"><div class="flex" style="font-size:14px;align-items:baseline">' +
    '<span style="font-weight:700">' + esc(r.name) + '</span><span class="ml-auto" style="font-weight:900">' +
    num(r.count) + ' 期</span>' + (r.note ? '<span class="small">' + esc(r.note) + "</span>" : "") + "</div>" +
    '<div style="margin-top:4px;height:12px;overflow:hidden;border-radius:999px;background:var(--surface-alt)" role="img" aria-label="' +
    esc(r.name) + " " + num(r.count) + ' 期"><div style="height:100%;border-radius:999px;background:var(--accent);width:' +
    (r.count / max * 100) + '%"></div></div></li>').join("") + "</ul>";
}
function streamStatsList(streamStats, label) {
  const ids = CATALOG.map(([id]) => id).filter(id => streamStats?.[id]);
  if (!ids.length) return "";
  return '<details style="margin-top:16px"><summary style="font-size:14px">16 種明細 · ' +
    esc(label) + '次數比例與最長連續</summary><ul class="rows">' + ids.map(id => {
      const st = streamStats[id], name = streamOf(id).name;
      const counts = Object.entries(st.counts || {}).filter(([k]) => k !== "和");
      return '<li><div class="flex" style="font-size:14px;align-items:baseline">' +
        '<span style="font-weight:700">' + esc(name) + '</span><span class="meta">' + esc(label) +
        " " + num(st.n) + ' 期</span><span class="small ml-auto">最長 連' +
        esc(st.longest_same_val || "—") + " " + (st.longest_same ?? "—") + " · 交替 " +
        (st.longest_alt ?? "—") + ((st.counts?.["和"]) ? " · 和 " + st.counts["和"] : "") + "</span></div>" +
        '<div style="margin-top:6px;display:flex;height:10px;overflow:hidden;border-radius:999px;background:var(--surface-alt)" aria-hidden="true">' +
        counts.map(([k, v]) => '<div style="width:' + (st.n ? v / st.n * 100 : 0) +
          "%;background:" + valueColor(k) + '"></div>').join("") + "</div>" +
        '<p class="small" style="margin:4px 0 0">' +
        counts.map(([k, v]) => esc(k) + " " + num(v) + " 次（" + pctOf(v, st.n) + "）").join(" · ") +
        "</p></li>";
    }).join("") + "</ul></details>";
}
function renderStats() {
  const el = $("view-stats");
  const today = S?.today;
  const windows = A?.windows || [];
  const scope = statsSel.scope;
  const win = scope === "today" ? null : windows.find(w => w.days === scope);
  const label = scope === "today" ? "當日" : (win?.label || "");
  const streamStats = scope === "today" ? today?.streamStats : win?.streamStats;
  const [, tm = "", td = ""] = (today?.date || "").split("-");
  let h = "";
  if (!today && !windows.length) {
    h += '<div class="card" style="text-align:center;padding:40px 16px"><p style="font-weight:700;margin:0">尚無統計資料</p>' +
      '<p class="meta">collector 尚未推送彙總，資料進來後這裡會顯示當日／一週／一個月統計。</p></div>';
  } else {
    const totals = ratioTotals(streamStats);
    const gameRows = scope === "today"
      ? (today?.games || []).map(g => ({ name: g.name, count: g.count,
          note: g.count > 0 ? (g.estimated ? "約 · " : "") + g.firstTime + "–" + g.lastTime
                            : "當日尚無開獎" }))
      : GAMES.map(g => {
          const ids = CATALOG.map(([id]) => id).filter(id => id.startsWith(g.id + "."));
          const count = Math.max(0, ...ids.map(id => streamStats?.[id]?.n || 0));
          return { name: g.name, count, note: "已累積" };
        });
    const streakCells = scope === "today"
      ? (statsSel.streakMode === "same" ? today?.streakSame : today?.streakAlt) || []
      : (statsSel.streakMode === "same" ? win?.combinedSame : win?.combinedAlt) || [];
    const computedAt = scope === "today" ? today?.computedAt : A?.computed_at;
    h += card(scope === "today" ? "當日統計 · 16 種" : "期間統計 · 16 種",
      scope === "today" ? "台北日期 " + Number(tm) + "/" + Number(td) + " 00:00 起 · 次數比例與最長連續"
                        : "次數比例與最長連續",
      '<div style="margin-top:12px">' +
      seg("統計期間", [["today", "當日"], [7, "一週"], [30, "一個月"]], scope, "statscope") + "</div>" +
      '<div class="grid2" style="margin-top:16px"><div><h3 class="sec">' + esc(label) + "大小／單雙比例</h3>" +
      ratioBars(totals) +
      '<p class="small" style="margin-top:8px">樣本：大小 ' + num(totals["大"] + totals["小"]) +
      " 次、單雙 " + num(totals["單"] + totals["雙"]) +
      " 次（不含和；16 種合併計數，同遊戲相關、非獨立樣本）。中線為 50%。</p></div>" +
      '<div><h3 class="sec">' + esc(label) + "各遊戲期數</h3>" + gameCountBars(gameRows) +
      '<p class="small" style="margin-top:8px">' +
      (scope === "today"
        ? "當日以台北日期 00:00 起算、隨開獎即時累計；加拿大無開獎時間，期數以抓取時刻估算（約）。歷史未累積滿當日的遊戲只算已抓到的期數。"
        : "覆蓋未滿 " + esc(label) + " 的遊戲只算已累積期數，隨刷新補滿。") + "</p></div></div>" +
      '<div style="margin-top:24px"><div class="flex"><h3 class="sec">' + esc(label) + " streak 分布</h3>" +
      seg("streak 分布模式", [["same", "連續一樣"], ["alt", "連續交替"]], statsSel.streakMode, "streakmode") +
      "</div>" + streakDist(streakCells, statsSel.streakMode === "same" ? "連續一樣" : "連續交替") +
      '<p class="small" style="margin-top:4px">連到 L 期且下一期可判定的事件數（對數刻度；與回測同一事件定義' +
      (scope === "today" ? "，跨午夜的連續只算當日內的部分" : "") + "）。樣本由連 3 期 " +
      num(cellN(streakCells[0])) + " 次遞減到連 9 期 " + num(cellN(streakCells[streakCells.length - 1])) +
      " 次 · 來源：公開開獎頁彙整 · 計算於 " + fmtTime(computedAt) + "（台北）</p></div>" +
      streamStatsList(streamStats, label) +
      '<p class="small" style="margin-top:12px">近 100／300 期統計在即時監控下方監測卡上；連期反轉率與策略回測在分析分頁。</p>');
  }
  // 覆蓋
  const covRows = GAMES.map(g => {
    const c = (S?.coverage || {})[g.id] || {};
    const days = c.approx_days ?? 0;
    return '<li style="border:0;padding:8px 0"><div class="flex" style="font-size:14px;align-items:baseline">' +
      '<span style="font-weight:700">' + esc(g.name) + "</span><span>" + num(c.history_n || 0) +
      " 期 ≈ " + days + ' 天<span class="meta"> / 183 天</span></span>' +
      '<span class="small ml-auto">來源' + esc(g.sourceOnce) + " · " + esc(g.sourceDepth) + "</span></div>" +
      '<div style="margin-top:6px">' + progress(days, 183, false, false) + "</div></li>";
  }).join("");
  h += card("數據能提供多久 · 目前覆蓋", "歷史保留半年",
    '<ul class="rows" style="margin-top:12px">' + covRows + "</ul>" +
    '<p class="small" style="margin-top:12px">覆蓋未滿的期間只用已累積期數，合併數字目前以已補滿半年的希臘為主；其餘遊戲隨每 2 分鐘刷新累積，一週／一個月統計與 3 個月／半年回測依序補滿。回測是歷史頻率，不代表下一期機率。</p>');
  el.innerHTML = h;
}

// ---- 分析 ----
function renderAnalysis() {
  const el = $("view-analysis");
  const sources = [...new Set(GAMES.map(g => g.sourceName))].join("／");
  let h = '<div class="anchorrow" role="group" aria-label="分析段落"><span class="t">分析</span>' +
    [["analysis-backtest", "回測"], ["analysis-strategy", "策略"], ["analysis-simulator", "模擬"]]
      .map(([id, t]) => '<button type="button" data-jump="' + id + '">' + t + "</button>").join("") +
    '<span class="small">連期押反邊：先看回測，再看策略，最後模擬下單</span></div>' +
    '<p class="small" style="margin-top:8px">資料來源：公開開獎頁彙整（' + esc(sources) +
    "）· 開獎更新於 " + fmtTime(S?.updated_at) + "（台北）· 回測計算於 " +
    fmtTime(A?.computed_at) + " · 圖表皆標樣本數，CI 為 Wilson 95% 信賴區間</p>";
  if (!A) {
    h += '<div class="card" style="text-align:center;padding:40px 16px"><p style="font-weight:700;margin:0">尚無分析資料</p>' +
      '<p class="meta">collector 尚未推送回測／策略／模擬彙總，資料進來後這裡會自動顯示。</p></div>';
    el.innerHTML = h;
    return;
  }
  h += '<section id="analysis-backtest" aria-label="回測" class="anchor">' + backtestHtml() + "</section>";
  h += '<section id="analysis-strategy" aria-label="策略" class="anchor"><h2 class="big">策略</h2>' +
    strategyHtml() + "</section>";
  h += '<section id="analysis-simulator" aria-label="模擬" class="anchor"><h2 class="big">模擬</h2>' +
    simulatorHtml() + "</section>";
  el.innerHTML = h;
}
function currentBtWindow() {
  if (!A) return null;
  return btSel.scopeMode === "time"
    ? (A.windows.find(w => w.days === btSel.days) || A.windows[A.windows.length - 1])
    : (A.periodWindows || []).find(w => w.periods === btSel.periods);
}
function backtestHtml() {
  const win = currentBtWindow();
  const modeWord = btSel.mode === "same" ? "連續一樣" : "連續交替";
  const combined = win ? (btSel.mode === "same" ? win.combinedSame : win.combinedAlt) : [];
  const li = LENGTHS.indexOf(btSel.len);
  let controls = '<div class="flex" style="margin-top:12px;align-items:center">' +
    seg("回測範圍方式", [["time", "依期間"], ["periods", "依期數"]], btSel.scopeMode, "btscope") +
    (btSel.scopeMode === "time"
      ? seg("回測期間", A.windows.map(w => [w.days, w.label]), btSel.days, "btdays")
      : seg("回測期數", (A.periodWindows || []).map(w => [w.periods, "近 " + num(w.periods) + " 期"]),
            btSel.periods, "btperiods")) +
    seg("回測模式", [["same", "連續一樣"], ["alt", "連續交替"]], btSel.mode, "btmode") + "</div>";
  if (btSel.scopeMode === "periods") {
    controls += '<form id="bt-custom" class="flex" style="margin-top:10px;align-items:center">' +
      '<label for="bt-custom-periods" style="font-size:14px;font-weight:700">自訂期數</label>' +
      '<input id="bt-custom-periods" aria-label="自訂回測期數" inputmode="numeric" placeholder="50–150,000" ' +
      'style="width:144px" type="text">' +
      '<button type="submit" class="btn alt">套用期數</button>' +
      '<span class="small">每種各取最近 N 期，歷史未滿只算已累積（網頁版由 collector 預算快選檔位，自訂值若與快選相同直接套用）</span>' +
      (btSel.customMsg ? '<span role="alert" style="font-size:14px;font-weight:700;color:var(--alert)">' +
        esc(btSel.customMsg) + "</span>" : "") + "</form>";
  }
  let body = '<p class="meta" style="margin-top:4px">連續一樣（或交替）剛好連到 L 期時看下一期：反轉、延續或和（總和 810，中斷不算反轉）。藍點是反轉率、灰帶 95% 信賴區間、中線 50%——灰帶跨中線就是和擲硬幣分不出來。</p>' +
    controls;
  if (!win) {
    body += '<p class="center">此範圍尚無回測資料。</p>';
    return card("連幾期，下一期反轉率", "16 種合併", body);
  }
  body += '<div style="margin-top:16px">' + revRateChart(combined, modeWord, btSel.len) +
    '<p class="small" style="text-align:center;margin-top:4px">' + modeWord +
    "反轉率折線＋95% CI 區間 · " + esc(win.label) +
    " · 16 種合併 · 樣本 n 見各點下方 · 來源：公開開獎頁彙整 · 計算於 " +
    fmtTime(A.computed_at) + "（台北）· 點圖上的點切換下方明細期數</p></div>";
  body += '<div class="tblwrap"><table><thead><tr><th style="padding-left:12px">' + modeWord +
    '</th><th>樣本</th><th>下一期反轉</th><th class="hide-sm">95%CI</th><th style="padding-right:12px">延續</th></tr></thead><tbody>' +
    combined.map((c, i) => {
      const L = LENGTHS[i];
      return '<tr class="clickable' + (L === btSel.len ? " sel" : "") + '" data-btrow="' + L + '">' +
        '<td style="white-space:nowrap;padding-left:12px;font-weight:900">' +
        '<button type="button" aria-pressed="' + (L === btSel.len) + '" aria-label="看連 ' + L +
        " 期方向別與個別，樣本 " + cellN(c) + "，反轉率 " + pctOf(cellRev(c), cellN(c)) +
        '" data-btlen="' + L + '" style="background:none;border:0;font-weight:900;color:var(--text);padding:0">連 ' +
        L + " 期</button></td><td>" + num(cellN(c)) + '</td><td style="min-width:112px">' +
        '<span style="font-weight:900">' + pctOf(cellRev(c), cellN(c)) + "</span>" +
        (c[3] > 0 ? '<span class="small" style="margin-left:4px">和 ' + c[3] + "</span>" : "") +
        '<div style="margin-top:4px">' + revBar(c) + '</div></td><td class="hide-sm meta" style="white-space:nowrap">' +
        ciText(c) + '</td><td style="padding-right:12px">' + pctOf(c[2], cellN(c)) + "</td></tr>";
    }).join("") + "</tbody></table></div>" +
    '<p class="small" style="margin-top:8px">點任一列，下方方向別與 16 種個別切到該期數（目前連 ' + btSel.len + " 期）。</p>";
  let h = card("連幾期，下一期反轉率",
    "16 種合併 · " + win.label + " · 更新於 " + fmtTime(A.computed_at), body);
  if (btSel.mode === "same") {
    h += card("長大／長小／長單／長雙 · 連 " + btSel.len + " 期反轉", null,
      '<div class="grid24" style="margin-top:12px">' +
      ["大", "小", "單", "雙"].map(v => {
        const c = win.byDir?.[v]?.[li] || [0, 0, 0, 0];
        return '<div class="altbox"><p class="flex" style="margin:0;font-weight:900;gap:6px">' +
          ball(v, "sm") + "長" + v + "連 " + btSel.len + '</p><p style="margin:8px 0 0;font-size:24px;font-weight:900;line-height:1">' +
          pctOf(cellRev(c), cellN(c)) + '</p><div style="margin-top:8px">' + revBar(c) + "</div>" +
          '<p class="small" style="margin-top:6px">樣本 ' + num(cellN(c)) + " · CI " + ciText(c) + "</p></div>";
      }).join("") + "</div>");
  }
  const totals = ratioTotals(win.streamStats);
  h += card("分布與比例", win.label + " · 16 種合併",
    '<div class="grid2" style="margin-top:12px"><div><h3 class="sec">大小／單雙比例</h3>' +
    ratioBars(totals) +
    '<p class="small" style="margin-top:8px">樣本：大小 ' + num(totals["大"] + totals["小"]) +
    " 次、單雙 " + num(totals["單"] + totals["雙"]) +
    " 次（不含和；16 種合併計數，同遊戲大小/單雙相關、非獨立樣本）。中線為 50%。</p></div>" +
    '<div><h3 class="sec">' + modeWord + " streak 分布</h3>" +
    streakDist(combined, modeWord, btSel.len, true) +
    '<p class="small" style="margin-top:4px">連到 L 期且下一期可判定的事件數（對數刻度，長龍稀有才看得見尾端；深色為目前選的連 ' +
    btSel.len + " 期，點長條可切換）。樣本由連 3 期 " + num(cellN(combined[0])) +
    " 次遞減到連 9 期 " + num(cellN(combined[combined.length - 1])) + " 次。</p></div></div>" +
    '<p class="small" style="margin-top:12px">來源：公開開獎頁彙整 · ' + esc(win.label) +
    " · 計算於 " + fmtTime(A.computed_at) + "（台北）</p>");
  // 16 種個別
  const per = btSel.mode === "same" ? win.perStreamSame : win.perStreamAlt;
  const rows = CATALOG.map(([id]) => ({ id, name: streamOf(id).name,
      c: per?.[id]?.[li] || [0, 0, 0, 0], stat: win.streamStats?.[id] }))
    .sort((a, b) => (cellN(b.c) ? cellRev(b.c) / cellN(b.c) : -1) -
                    (cellN(a.c) ? cellRev(a.c) / cellN(a.c) : -1));
  h += card(null, null,
    '<details><summary style="font-size:16px">16 種個別 · ' + esc(win.label) + " · " +
    modeWord + "連 " + btSel.len + ' 期</summary><ul class="rows">' +
    rows.map(r => '<li><div class="flex" style="font-size:14px;align-items:baseline">' +
      '<span style="font-weight:700">' + esc(r.name) + '</span><span style="font-weight:900">反轉 ' +
      pctOf(cellRev(r.c), cellN(r.c)) + '</span><span class="meta">樣本 ' + num(cellN(r.c)) +
      " · CI " + ciText(r.c) + "</span>" +
      (r.stat ? '<span class="small ml-auto">' + esc(win.label) + " " + num(r.stat.n) + " 期 · " +
        Object.entries(r.stat.counts || {}).filter(([k]) => k !== "和")
          .map(([k, v]) => esc(k) + " " + pctOf(v, r.stat.n)).join(" / ") +
        (r.stat.counts?.["和"] ? " / 和 " + r.stat.counts["和"] : "") +
        " · 最長 連" + esc(r.stat.longest_same_val || "—") + " " + (r.stat.longest_same ?? "—") +
        " · 交替 " + (r.stat.longest_alt ?? "—") + "</span>" : "") +
      '</div><div style="margin-top:6px">' + revBar(r.c) + "</div></li>").join("") +
    "</ul></details>");
  return h;
}
// 策略摘要陣列序（同 push_state.py）：[episodes,settled,open,winPct,theory,
// wagered,pnl,roi,dd,maxConsec,worst,sessClosed,sl,tp,curve]
function stratSummary(n, variant, payout) {
  return A?.strategy?.merged?.[n]?.[variant]?.[payout] || null;
}
function strategyHtml() {
  const { n, variant, payout } = stratSel;
  let h = '<div class="kpis">' +
    kpi("結論", "無正期望打法", "每期獨立，連龍不改變下一期機率") +
    kpi("損益兩平賠率", "2.00", "總賠率含本金；總和押單 1.9912／押雙 2.0089（和退款）") +
    kpi("賠率 1.95 的 EV", "-2.5%", "每單位注額；倍投不改 EV，只改分布", "var(--bad)") +
    kpi("倍投的代價", "-15 / -31 / -63", "≤4／≤5／≤6 手追滿全輸的單位數") + "</div>";
  const rows = LENGTHS.map(x => {
    const s = stratSummary(x, variant, payout);
    if (!s) return '<tr><td style="padding-left:12px;font-weight:900">連 ' + x +
      '</td><td colspan="5" class="meta">樣本不足</td></tr>';
    return '<tr class="' + (x === n ? "sel" : "") + '"><td style="white-space:nowrap;padding-left:12px;font-weight:900">連 ' +
      x + " 期</td><td>" + num(s[1]) + '</td><td style="white-space:nowrap"><b>' +
      (s[3] !== null ? s[3] + "%" : "—") + '</b><span class="small" style="margin-left:4px">理論 ' +
      s[4] + '%</span></td><td style="font-weight:700;color:' +
      (s[6] >= 0 ? "var(--good)" : "var(--bad)") + '">' + signed(s[6]) +
      '</td><td class="hide-sm">' + (s[7] !== null ? signed(s[7]) + "%" : "—") +
      '</td><td class="hide-md meta" style="padding-right:12px">回撤 ' + num(s[8]) + "</td></tr>";
  }).join("");
  const sel = stratSummary(n, variant, payout);
  let detail = "";
  if (sel) {
    detail = '<div class="flex" style="margin-top:12px;align-items:center"><span style="font-size:14px;font-weight:700">看連幾期明細</span>' +
      seg("進場門檻", LENGTHS.map(x => [x, "連" + x]), n, "stratn") + "</div>" +
      '<div class="altbox" style="margin-top:12px"><p class="meta" style="margin:0">連 ' + n +
      " 期 · 觸發 " + num(sel[0]) + " 次（未結算 " + sel[2] + " 不進損益）· 總注額 " + num(sel[5]) +
      " 單位 · 最差單次 " + signed(sel[10]) + " · 最大連輸 " + sel[9] +
      " 注 · 停損/停利分段（-20/+10）關閉 " + sel[11] + " 段（停損 " + sel[12] +
      "／停利 " + sel[13] + "，只切分不改 EV）</p>" +
      '<div style="margin-top:8px">' + curveSvg(sel[14]) + "</div>" +
      '<p class="small">資金曲線（累計損益，單位注 = 1）· 結算樣本 ' + num(sel[1]) +
      " 次 · 來源：公開開獎頁彙整 · 計算於 " + fmtTime(A.computed_at) +
      "（台北）。episode 串接（非即時曝險，同時觸發會疊加），虛線為損益 0，回撤僅供量級參考。</p></div>";
  }
  const dirCards = ["長大押反邊", "長小押反邊", "長單押反邊", "長雙押反邊"].map(label => {
    const s = A.strategy.direction?.[label]?.[n]?.[variant]?.[payout];
    const v = label[1];
    return '<div class="altbox" style="font-size:14px"><p class="flex" style="margin:0;font-weight:900;gap:6px">' +
      ball(v, "sm") + esc(label) + '</p><p style="margin:6px 0 0">勝率 <b>' +
      (s && s[1] !== null ? s[1] + "%" : "—") + "</b> · 結算 " + num(s?.[0] || 0) + "</p>" +
      '<p style="margin:0;font-weight:700;color:' + ((s?.[2] || 0) >= 0 ? "var(--good)" : "var(--bad)") +
      '">損益 ' + signed(s?.[2] || 0) + " 單位</p></div>";
  }).join("");
  const perRows = CATALOG.map(([id]) => {
    const p = A.strategy.per_stream?.[id];
    const s = p?.by_n?.[n]?.[variant]?.[payout];
    return '<li class="flex" style="font-size:14px"><span style="font-weight:700">' +
      esc(p?.name || streamOf(id).name) + '</span><span class="meta">結算 ' + num(s?.[0] || 0) +
      " · 勝率 " + (s && s[1] !== null ? s[1] + "%" : "—") + '</span>' +
      '<span class="ml-auto" style="font-weight:700;color:' +
      ((s?.[2] || 0) >= 0 ? "var(--good)" : "var(--bad)") + '">' + signed(s?.[2] || 0) +
      " 單位</span></li>";
  }).join("");
  h += card("策略回測 · 連 N 期押反邊", "單位注 = 1 · 16 種合併",
    '<div class="flex" style="margin-top:12px">' +
    seg("總賠率", [["1.95", "賠率 1.95"], ["2.0", "賠率 2.00"]], payout, "stratpayout") +
    seg("打法", VARIANTS.map(([id, label]) => [id, label]), variant, "stratvariant") + "</div>" +
    '<div class="tblwrap"><table><thead><tr><th style="padding-left:12px">進場</th><th>結算</th>' +
    '<th>episode 勝率</th><th>損益（單位）</th><th class="hide-sm">ROI/注額</th>' +
    '<th class="hide-md" style="padding-right:12px">最大回撤</th></tr></thead><tbody>' + rows +
    "</tbody></table></div>" + detail +
    '<details style="margin-top:12px"><summary style="font-size:14px">方向別與 16 種個別（連 ' + n +
    ' 期）</summary><div class="grid24" style="margin-top:8px">' + dirCards + "</div>" +
    '<ul class="rows">' + perRows + "</ul></details>" +
    '<p class="small" style="margin-top:12px">假設：和局退款（站內規則未核對，若判輸 EV 再低約 0.44%/注）；合併含同遊戲大小/單雙相關、非獨立樣本，且目前希臘長歷史主導，正損益格子多為樣本波動與多重比較，不可當獲利證據。娛樂最小傷害版：平注單發、只等連 7–9、單位 ≤ 本金 0.5%、停損停利 ±5 單位、不倍投。</p>');
  return h;
}
// 模擬與後端健康檢查共用同一份函式
const decodeEpisodes = ${decodeEpisodes};
const simulateEpisodes = ${simulateEpisodes};
function simBacktest(eps, base, bankroll, payout, cap) {
  const r = simulateEpisodes(eps, base, bankroll, payout, cap);
  for (const k of ["wagered", "pnl", "bankrollEnd", "bankrollMin", "maxDrawdown", "worstEpisode"])
    r[k] = Math.round(r[k] * 100) / 100;
  if (r.curve.length > 400) {
    const step = Math.ceil(r.curve.length / 400);
    r.curve = r.curve.filter((_, i) => i % step === 0 || i === r.curve.length - 1);
  }
  return r;
}
function simulatorHtml() {
  const baseN = Math.max(0, Number(simSel.base) || 0);
  const bankrollN = Math.max(0, Number(simSel.bankroll) || 0);
  const payoutN = Number(simSel.payout) || 0;
  const valid = baseN > 0 && bankrollN > 0 && payoutN >= 1 && payoutN <= 3;
  const cap = simSel.cap;
  const rows = Array.from({ length: cap }, (_, i) => {
    const bet = baseN * 2 ** i, cum = baseN * (2 ** (i + 1) - 1);
    return { hand: i + 1, bet, cum, winGross: bet * payoutN,
             winNet: bet * payoutN - cum, afterLoss: bankrollN - cum,
             affordable: cum <= bankrollN };
  });
  const maxHands = rows.filter(x => x.affordable).length;
  const totalRisk = rows[rows.length - 1]?.cum || 0;
  const negFrom = rows.find(x => x.winNet < 0)?.hand;
  const ev = rows.reduce((a, x) => a + 0.5 ** x.hand * x.winNet, 0) + 0.5 ** cap * -totalRisk;
  const scopeName = simSel.scope === "merged" ? "16 種合併" : streamOf(simSel.scope).name;
  let result = "";
  if (valid) {
    const text = simSel.scope === "merged"
      ? A.simulator?.episodes_merged?.[simSel.entryN]
      : A.simulator?.episodes_per_stream?.[simSel.scope]?.[simSel.entryN];
    const r = simBacktest(decodeEpisodes(text), baseN, bankrollN, payoutN, cap);
    result = '<div class="kpis" style="margin-top:12px">' +
      kpi("觸發 / 結算", num(r.triggers) + " / " + num(r.settled),
          "贏 " + num(r.wins) + " · 追滿爆 " + num(r.busts) + " · 和退款 " + num(r.ties) +
          " · 未結算 " + num(r.open)) +
      kpi("episode 勝率", r.winPct !== null ? r.winPct + "%" : "—",
          "理論 " + ((1 - 0.5 ** cap) * 100).toFixed(2) + "%") +
      kpi("損益 / ROI", signed(r.pnl),
          "總注額 " + num(r.wagered) + " · ROI " + (r.roiPct !== null ? signed(r.roiPct) + "%" : "—"),
          r.pnl >= 0 ? "var(--good)" : "var(--bad)") +
      kpi("本金起訖", num(r.bankrollStart) + " → " + num(r.bankrollEnd),
          r.ruin ? "第 " + r.ruinAtTrigger + " 次觸發爆倉停算"
                 : "最低 " + num(r.bankrollMin) + " · 最大回撤 " + num(r.maxDrawdown) +
                   " · 最大注碼 " + num(r.maxBet) + " · 最大連輸 " + r.maxConsecLosing + " 手" +
                   " · 最差單次 " + signed(r.worstEpisode),
          r.ruin ? "var(--bad)" : null) + "</div>" +
      '<div class="altbox" style="margin-top:12px">' + curveSvg(r.curve) +
      '<p class="small">本金曲線（episode 串接）· 觸發樣本 ' + num(r.triggers) +
      " 次、結算 " + num(r.settled) + " 次 · 來源：公開開獎頁彙整 · 計算於 " +
      fmtTime(A.computed_at) + "（台北）。本金不足下下一手即爆倉停算；和局退款、未結算不進損益。合併含同遊戲相關性且希臘長歷史主導，獲利數字不可當證據。</p></div>";
  }
  return card("模擬下單計算", "連期進場反邊、輸加倍、贏停手等下一次連期 · 只模擬不下注",
    '<div class="formgrid">' +
    '<label class="f">起始注<input aria-label="起始注" inputmode="decimal" type="text" data-sim="base" value="' + esc(simSel.base) + '"></label>' +
    '<label class="f">本金<input aria-label="本金" inputmode="decimal" type="text" data-sim="bankroll" value="' + esc(simSel.bankroll) + '"></label>' +
    '<label class="f">總賠率（含本金）<input aria-label="總賠率" inputmode="decimal" type="text" data-sim="payout" value="' + esc(simSel.payout) + '"></label>' +
    '<label class="f">連幾期進場<select aria-label="連幾期進場" data-sim="entryN">' +
      LENGTHS.map(x => '<option value="' + x + '"' + (x === simSel.entryN ? " selected" : "") +
        ">連 " + x + " 期</option>").join("") + "</select></label>" +
    '<label class="f">倍投上限<select aria-label="倍投上限手數" data-sim="cap">' +
      [1,2,3,4,5,6,7,8,9,10].map(x => '<option value="' + x + '"' + (x === cap ? " selected" : "") +
        ">" + x + " 手</option>").join("") + "</select></label>" +
    '<label class="f">回測範圍<select aria-label="回測範圍" data-sim="scope">' +
      '<option value="merged"' + (simSel.scope === "merged" ? " selected" : "") + ">16 種合併</option>" +
      CATALOG.map(([id]) => '<option value="' + id + '"' + (simSel.scope === id ? " selected" : "") +
        ">" + esc(streamOf(id).name) + "</option>").join("") + "</select></label></div>" +
    (!valid ? '<p style="margin-top:8px;font-size:14px;color:var(--alert)">起始注與本金要大於 0，賠率介於 1–3。</p>' : "") +
    '<div class="kpis" style="margin-top:16px">' +
    kpi("本金最多追幾手", maxHands + " 手",
        maxHands < cap ? "第 " + (maxHands + 1) + " 手累計超過本金，下不了（爆倉點）" : "上限手數都下得了",
        maxHands < cap ? "var(--bad)" : null) +
    kpi("追滿全輸", num(totalRisk), bankrollN ? "佔本金 " + (totalRisk / bankrollN * 100).toFixed(1) + "%" : null) +
    kpi("理論勝率 / 爆倉率", ((1 - 0.5 ** cap) * 100).toFixed(2) + "%",
        "爆倉率 " + (0.5 ** cap * 100).toFixed(3) + "% · EV " + signed(Math.round(ev * 100) / 100) + "/次進場") +
    kpi("贏也虧", negFrom ? "第 " + negFrom + " 手起" : "無",
        negFrom ? "賠率 < 2 追越深贏回越少" : "賠率 ≥ 2 每手贏都淨賺",
        negFrom ? "var(--bad)" : null) + "</div>" +
    '<div class="tblwrap"><table><thead><tr><th style="padding-left:12px">手</th><th>注額</th>' +
    '<th>累計投入</th><th class="hide-sm">這手贏回</th><th>贏淨損益</th>' +
    '<th class="hide-md" style="padding-right:12px">輸到這手本金剩</th></tr></thead><tbody>' +
    rows.map(x => '<tr' + (x.affordable ? "" : ' style="background:var(--alert-bg);color:var(--alert)"') +
      '><td style="padding-left:12px;font-weight:900">第 ' + x.hand + " 手" +
      (x.affordable ? "" : "（下不了）") + "</td><td>" + num(x.bet) + "</td><td>" + num(x.cum) +
      '</td><td class="hide-sm">' + num(Math.round(x.winGross * 100) / 100) +
      '</td><td style="font-weight:700;color:' + (x.winNet >= 0 ? "var(--good)" : "var(--bad)") + '">' +
      signed(Math.round(x.winNet * 100) / 100) + '</td><td class="hide-md" style="padding-right:12px">' +
      num(x.afterLoss) + "</td></tr>").join("") + "</tbody></table></div>" +
    '<h3 style="margin-top:20px;font-weight:900">回測實際觸發<span class="meta" style="margin-left:8px;font-weight:400">' +
    esc(scopeName) + " · 連 " + simSel.entryN + " 期進場</span></h3>" + result);
}

// ---- 通知設定（我的通知：裝置自動身分、串自己管道） ----
const codeKey = "keno-personal-code";
const normCode = v => { const c = String(v || "").trim().toLowerCase();
  return /^k[0-9a-f]{32}$/.test(c) ? c : ""; };
const cookieCode = () =>
  normCode((document.cookie.match(/(?:^|; )keno-personal-code=([^;]*)/) || [])[1]);
function storeCode(c) { localStorage.setItem(codeKey, c);
  document.cookie = codeKey + "=" + encodeURIComponent(c) +
    "; Max-Age=31536000; Path=/; SameSite=Lax; Secure"; }
function clearCode() { localStorage.removeItem(codeKey);
  document.cookie = codeKey + "=; Max-Age=0; Path=/; SameSite=Lax; Secure"; }
const storedCode = normCode(localStorage.getItem(codeKey)) || cookieCode();
const urlCode = normCode(new URLSearchParams(location.search).get("code"));
// 網址碼未驗證前不覆寫本機好碼；驗證成功才存（見 init）
let code = urlCode || storedCode;
let draft = null;         // 編輯中的個人設定草稿
let draftChannels = null; // 管道開關草稿
let creds = {};           // 待送憑證輸入（不回填明文）
let clears = {};          // 清除已存憑證標記
let notifyMsg = "", notifyErr = "", confirmDelete = false, startMsg = "", flashRecord = false;
let savedSnapshot = "", msgTimer = null, errTimer = null;
let lastLoadStatus = 0, profileLoading = false, autoSaveTimer = null, saving = false;
// 儲存/測試訊息短暫顯示後自動消失（只移除 toast，不重繪打斷輸入）
function setNotifyMsg(msg, ms = 3500) {
  notifyMsg = msg; clearTimeout(msgTimer);
  if (msg) msgTimer = setTimeout(() => { notifyMsg = "";
    document.querySelector(".toast.ok")?.remove(); }, ms);
}
function setNotifyErr(msg, ms = 8000) {
  notifyErr = msg; clearTimeout(errTimer);
  if (msg) errTimer = setTimeout(() => { notifyErr = "";
    document.querySelector(".toast.err")?.remove(); }, ms);
}
function isDirty() {
  if (!draft || !draftChannels) return false;
  const cap = Number(document.getElementById("f-cap")?.value);
  const d = cap ? { ...draft, dailyCap: cap } : draft;
  return JSON.stringify({ d, c: draftChannels }) !== savedSnapshot || credsPending();
}
function syncSaveBar() {
  const bar = document.getElementById("save-bar");
  if (bar) bar.hidden = !isDirty();
  const label = document.getElementById("save-bar-label");
  if (label && typeof saveBarText === "function") label.textContent = saveBarText();
}
async function api(path, opts = {}) {
  const r = await fetch(path, { ...opts, headers: { "Content-Type": "application/json",
    "X-Personal-Code": code, ...(opts.headers || {}) } });
  return { status: r.status, body: await r.json().catch(() => ({})) };
}
function resetDraft() {
  if (!profile) { draft = null; draftChannels = null; savedSnapshot = ""; return; }
  draft = JSON.parse(JSON.stringify(profile.settings));
  draftChannels = {};
  for (const name of CHANNELS)
    draftChannels[name] = !!profile.channels[name]?.enabled;
  creds = {}; clears = {}; confirmDelete = false;
  savedSnapshot = JSON.stringify({ d: draft, c: draftChannels });
}
async function loadMe() {
  if (!code) { profile = null; resetDraft(); return false; }
  // KV 最終一致/暫時錯誤會短暫 404：重試，且永遠不因讀不到就清掉本機裝置身分
  let status = 0;
  for (let attempt = 0; attempt < 3; attempt++) {
    try {
      const r = await api("/api/me"); status = r.status;
      if (status === 200) { profile = r.body.profile; startMsg = "";
        lastLoadStatus = 200; resetDraft(); return true; }
    } catch { status = 0; }
    if (attempt < 2) await new Promise(res => setTimeout(res, 600 * (attempt + 1)));
  }
  profile = null; lastLoadStatus = status;
  startMsg = (status === 404 || status === 401)
    ? "這台裝置的舊設定已不存在，將自動準備一份新的。"
    : "暫時讀不到這台裝置的設定，請重試。";
  resetDraft(); return false;
}
// 公開版無帳號入口：第一次打開通知設定，自動建立這台裝置的身分與設定
async function ensureProfile() {
  if (profile || profileLoading) return;
  profileLoading = true; renderNotify();
  try {
    if (code && await loadMe()) { storeCode(code); return; }
    if (code && lastLoadStatus !== 404 && lastLoadStatus !== 401) return; // 暫時錯誤不另建，避免遺失原設定/推播
    const { status, body } = await api("/api/me/create", { method: "POST", body: "{}" });
    if (status === 200) {
      code = body.code; storeCode(code);
      profile = body.profile; resetDraft(); startMsg = "";
    } else {
      startMsg = body.error === "too_many_profiles_today"
        ? "今天這個網路新增的裝置太多，請明天再試。"
        : "通知設定準備失敗，請重試。";
    }
  } catch { startMsg = "通知設定準備失敗，請重試。"; }
  finally { profileLoading = false;
    if (profile) await refreshPushState().catch(() => {});
    renderNotify(); renderLive(); }
}
const credsPending = () =>
  Object.values(creds).some(v => String(v || "").trim()) ||
  Object.values(clears).some(Boolean);
// 管道開啟但還沒串接（沒存過憑證、也還沒貼上）= 待串接：不自動儲存、不跳錯誤，
// 等使用者慢慢貼好再按儲存。打字/貼上途中絕不被自動儲存重繪打斷。
const channelWaiting = name => name !== "inapp" && !!draftChannels?.[name] &&
  !profile?.channels?.[name]?.configured && !clears[name] &&
  !(CH_FIELDS[name] || []).some(([f]) => String(creds[name + "." + f] || "").trim());
const anyWaiting = () => CHANNELS.some(channelWaiting);
const credFocused = () => !!document.activeElement?.dataset?.cred;
function saveBarText() {
  if (credsPending()) return "憑證填好按儲存";
  if (anyWaiting()) return "待串接：貼上憑證後按儲存";
  return "有變更，自動儲存中…";
}
function scheduleAutoSave() {
  if (!profile || saving || !isDirty() || credsPending() || anyWaiting() || credFocused()) return;
  clearTimeout(autoSaveTimer);
  autoSaveTimer = setTimeout(() => {
    if (isDirty() && !credsPending() && !anyWaiting() && !credFocused()) saveNotify(true);
  }, 700);
}
const CH_LABEL = { inapp: "站內紀錄", discord: "Discord", line: "LINE",
                   telegram: "Telegram", whatsapp: "WhatsApp" };
const CH_HELP = {
  inapp: "在哪收到：紀錄在這頁下方「我的通知紀錄」看；開啟下方「手機跳通知」並加入主畫面後，鎖屏也會像 App 一樣跳通知。不會傳到 Muse 聊天。免填憑證。",
  discord: "在哪收到：手機 Discord 跳通知。要串你自己的：在你的 Discord 伺服器 → 伺服器設定 → 整合 → Webhook → 新增 Webhook → 選接收頻道 → 複製 Webhook 網址貼到這裡，儲存後按「送一則測試」確認。已串接時留空不變更。",
  line: "在哪收到：手機 LINE 跳通知。要串你自己的 LINE 官方帳號（OA）：先加 OA 為好友並傳一則訊息，從 OA 的 Messaging API 取得你的 userId，再把 userId 與 channel access token 貼到這裡，儲存後按「送一則測試」確認。LINE 免費方案每月 200 則、不能加購，用完當月就收不到。已串接時留空不變更。",
  telegram: "在哪收到：手機 Telegram 跳通知。要串你自己的：先用 BotFather 建自己的 bot 取得 bot token，再對你的 bot 傳 /start 取得 chat id，兩個一起貼到這裡，儲存後按「送一則測試」確認。已串接時留空不變更。",
  whatsapp: "在哪收到：手機 WhatsApp 跳通知。要串你自己的：依 CallMeBot 啟用步驟用你的 WhatsApp 傳啟用訊息、取得本人 apikey，再把含國碼號碼與 apikey 貼到這裡，儲存後按「送一則測試」確認。CallMeBot 是第三方免費服務，穩定性不保證。已串接時留空不變更。",
};
const CH_FIELDS = {
  discord: [["webhook", "我的 Discord Webhook 網址", "https://discord.com/api/webhooks/…", true]],
  line: [["userId", "我的 LINE userId", "U 開頭加 32 位英數", false],
         ["token", "我的 LINE channel access token", "Messaging API 的 channel access token", true]],
  telegram: [["botToken", "我的 Telegram bot token", "數字:英數（BotFather 給的 token）", true],
             ["chatId", "我的 Telegram chat id", "數字 chat id（對 bot 傳 /start 後取得）", false]],
  whatsapp: [["phone", "我的 WhatsApp 號碼（含國碼）", "例：8869xxxxxxxx", false],
             ["apikey", "我的 CallMeBot apikey", "CallMeBot 回覆的 apikey", true]],
};
let pushState = { supported: "serviceWorker" in navigator && "PushManager" in window &&
    "Notification" in window,
  permission: ("Notification" in window) ? Notification.permission : "unsupported",
  subscribed: false, busy: false };
let installPrompt = null;
window.addEventListener("beforeinstallprompt", e => { e.preventDefault(); installPrompt = e; });
const isStandalone = () => matchMedia("(display-mode: standalone)").matches ||
  navigator.standalone === true;
const isIOS = () => /iPhone|iPad|iPod/.test(navigator.userAgent);
const isInApp = () => /Line[/]|FBAN|FBAV|Instagram|Telegram|MicroMessenger/i.test(navigator.userAgent);
const vapidKeyBytes = b64 => Uint8Array.from(atob(b64.replace(/-/g, "+").replace(/_/g, "/") +
  "=".repeat((4 - b64.length % 4) % 4)), c => c.charCodeAt(0));
async function refreshPushState() {
  if (!pushState.supported) return;
  pushState.permission = Notification.permission;
  try {
    // 每次開啟都註冊並強制檢查 SW 更新，避免舊 SW 卡住收不到/不顯示
    const reg = await navigator.serviceWorker.register("/sw.js", { scope: "/" });
    reg.update().catch(() => {});
    let sub = await reg.pushManager.getSubscription();
    // 訂閱綁的 VAPID 公鑰與伺服器現行不一致時，推播會被拒（403）：自動換訂
    if (sub) {
      const { body } = await api("/api/push/vapid-public").catch(() => ({ body: {} }));
      const cur = sub.options?.applicationServerKey;
      if (body.publicKey && cur) {
        const want = vapidKeyBytes(body.publicKey), have = new Uint8Array(cur);
        if (want.length !== have.length || want.some((b, i) => b !== have[i])) {
          await sub.unsubscribe().catch(() => {}); sub = null;
        }
      }
    }
    // 權限已允許但訂閱消失（失效/被系統清掉）：自動重訂，不用使用者再按
    if (!sub && Notification.permission === "granted") {
      const { body } = await api("/api/push/vapid-public").catch(() => ({ body: {} }));
      if (body.publicKey) sub = await reg.pushManager.subscribe(
        { userVisibleOnly: true, applicationServerKey: vapidKeyBytes(body.publicKey) })
        .catch(() => null);
    }
    pushState.subscribed = !!sub;
    // 主畫面 App 與 Safari 是不同身分：這台已有訂閱就綁回目前身分，
    // 避免測試只寫紀錄、推播送到另一個身分。綁定失敗要顯示，不可默默吞掉。
    if (sub && profile) {
      const r = await api("/api/me/push",
        { method: "POST", body: JSON.stringify({ subscription: sub.toJSON() }) })
        .catch(() => ({ status: 0, body: {} }));
      pushState.bound = r.status === 200;
      pushState.bindError = r.status === 200 ? "" : ("綁定失敗（" + (r.body.error || r.status) + "）");
      if (r.status === 200 && profile) profile.pushSubs = r.body.pushSubs;
    } else { pushState.bound = false; pushState.bindError = ""; }
  } catch (e) { pushState.bindError = "推播狀態讀取失敗：" + e.message; }
  return pushState;
}
function pwaGuideHtml() {
  if (isStandalone())
    return '<p class="small" style="margin-top:8px;color:var(--good);font-weight:700">已加入主畫面（App 模式開啟中）。</p>';
  let steps;
  if (isInApp())
    steps = "你現在在 App 內建瀏覽器，不能加入主畫面。請複製網址，改用 Safari（iPhone）或 Chrome（Android）打開，再照下面步驟加入。";
  else if (isIOS())
    steps = "iPhone 加入主畫面：用 Safari 開這頁 → 按下方「分享」→「加入主畫面」→ 加入。之後從主畫面圖示打開，再回來開「手機跳通知」；iPhone 只有加入主畫面後才能跳通知。";
  else
    steps = "加入主畫面：按瀏覽器選單（⋮）→「安裝應用程式」或「加入主畫面」。之後從主畫面圖示打開，像 App 一樣用。";
  return '<div style="margin-top:8px"><p class="small">' + esc(steps) + "</p>" +
    (installPrompt ? '<button type="button" class="btn alt" data-act="install" style="margin-top:6px">加入主畫面</button>' : "") +
    "</div>";
}
function pushControlHtml() {
  if (isIOS() && !isStandalone())
    return '<p class="small" style="margin-top:8px;color:var(--alert);font-weight:700">你現在用 Safari 分頁開，手機跳通知只在主畫面 App 裡有效，這裡測不會跳。請關掉分頁，從主畫面「彩球監測」圖示打開，再到通知設定送測試；打開後會自動把這台綁回目前身分。</p>';
  if (!pushState.supported)
    return '<p class="small" style="margin-top:8px;color:var(--alert)">這台裝置/瀏覽器不支援手機跳通知（Web Push）。iPhone 請先用 Safari 加入主畫面，再從主畫面圖示打開這頁開啟。</p>';
  const label = pushState.subscribed && pushState.permission !== "granted"
      ? "手機跳通知：訂閱在，但通知權限被關閉，手機不會跳。iPhone：設定 → 通知 → 彩球監測 → 開啟「允許通知」；Android：設定 → 應用程式 → 彩球監測 → 通知 → 開啟。開好回來再送測試。"
    : pushState.subscribed ? "手機跳通知：已開啟（這台裝置）"
    : pushState.permission === "denied" ? "手機跳通知：被擋下。iPhone：設定 → 通知 → 彩球監測 → 開啟「允許通知」；Android：設定 → 應用程式 → 彩球監測 → 通知 → 開啟。開好回來按下方開啟。"
    : "手機跳通知：尚未開啟";
  const lp = profile?.lastPush;
  const lpHtml = lp ? '<p class="small" style="margin-top:6px">上次推播送出（' +
    esc(fmtTime(lp.at)) + "）：綁定裝置 " + lp.subs + " 台、推播服務接受 " + lp.sent + " 台" +
    (lp.devices?.length ? "（" + lp.devices.map(d =>
      esc(d.kind) + " " + (d.ok ? "成功" : "失敗 " + (d.status || d.error || ""))).join("、") + "）" : "") +
    (lp.sent > 0 ? "。服務已接受但手機沒跳，多半是通知權限/專注模式擋下，或 App 在前景只進通知中心。" : "") +
    "</p>" : "";
  return '<div style="margin-top:8px"><p class="small" style="font-weight:700">' + esc(label) + "</p>" +
    '<button type="button" class="btn ' + (pushState.subscribed ? "alt" : "") +
    '" data-act="' + (pushState.subscribed ? "push-off" : "push-on") + '"' +
    (pushState.busy ? " disabled" : "") + ' style="margin-top:6px">' +
    (pushState.busy ? "處理中…" : pushState.subscribed ? "關閉這台的手機跳通知" : "開啟手機跳通知（鎖屏也跳）") +
    "</button>" +
    '<button type="button" class="btn alt" data-act="push-repair" style="margin-top:6px;margin-left:6px"' +
    (pushState.busy ? " disabled" : "") + ">一鍵修復綁定</button>" +
    '<p class="small" style="margin-top:6px">目前身分綁定裝置：' + (profile?.pushSubs ?? 0) +
    " 台；這台訂閱：" + (pushState.subscribed ? "有" : "無") +
    "；權限：" + esc(pushState.permission) +
    (pushState.bindError ? '；<span style="color:var(--alert)">' + esc(pushState.bindError) + "</span>" : "") +
    "</p>" + lpHtml + "</div>";
}
async function enablePush() {
  pushState.busy = true; renderNotify();
  try {
    const perm = await Notification.requestPermission();
    pushState.permission = perm;
    if (perm !== "granted") { setNotifyErr("通知權限未允許，手機不會跳。iPhone：設定 → 通知 → 彩球監測 → 開啟「允許通知」，回來再按一鍵修復綁定。"); return; }
    const reg = await navigator.serviceWorker.register("/sw.js", { scope: "/" });
    await navigator.serviceWorker.ready;
    const { body } = await api("/api/push/vapid-public");
    if (!body.publicKey) { setNotifyErr("伺服器推播金鑰尚未設定，請稍後再試。"); return; }
    const key = Uint8Array.from(atob(body.publicKey.replace(/-/g, "+").replace(/_/g, "/") +
      "=".repeat((4 - body.publicKey.length % 4) % 4)), c => c.charCodeAt(0));
    let sub = await reg.pushManager.getSubscription();
    if (!sub) sub = await reg.pushManager.subscribe(
      { userVisibleOnly: true, applicationServerKey: key });
    const { status, body: res } = await api("/api/me/push",
      { method: "POST", body: JSON.stringify({ subscription: sub.toJSON() }) });
    if (status !== 200) { setNotifyErr("訂閱存入失敗：" + (res.error || status)); return; }
    pushState.subscribed = true; setNotifyErr("");
    setNotifyMsg("手機跳通知已開啟。按「送一則測試」確認手機有跳出來。");
  } catch (e) { setNotifyErr("開啟手機跳通知失敗：" + e.message); }
  finally { pushState.busy = false; renderNotify(); }
}
async function disablePush() {
  pushState.busy = true; renderNotify();
  try {
    const reg = await navigator.serviceWorker.getRegistration("/");
    const sub = reg ? await reg.pushManager.getSubscription() : null;
    if (sub) { await api("/api/me/push", { method: "DELETE",
      body: JSON.stringify({ endpoint: sub.endpoint }) }); await sub.unsubscribe(); }
    pushState.subscribed = false;
    setNotifyMsg("這台裝置的手機跳通知已關閉，站內紀錄仍會保留。");
  } catch (e) { setNotifyErr("關閉失敗：" + e.message); }
  finally { pushState.busy = false; renderNotify(); }
}
let lineQuota = null; // { at, ok, limit, used }；null = 還沒查
function lineQuotaText() {
  if (!lineQuota) return "LINE 本月則數：查詢中…";
  if (!lineQuota.ok) return "LINE 本月則數：資料不足（讀不到 LINE 官方數字）";
  return "LINE 本月已用 " + num(lineQuota.used) + (lineQuota.limit === null ? " 則（此方案無上限）"
    : "／" + num(lineQuota.limit) + " 則，剩 " + num(Math.max(0, lineQuota.limit - lineQuota.used)) + " 則") +
    "，LINE 官方數字，" + fmtTime(lineQuota.at) + " 查詢";
}
async function loadLineQuota() {
  if (!profile?.channels.line?.configured || !draftChannels?.line) return;
  if (lineQuota && Date.now() - lineQuota.t < 5 * 60000) return;
  lineQuota = { ...lineQuota, t: Date.now() };
  const r = await api("/api/me/line-quota").catch(() => ({ body: {} }));
  lineQuota = { t: Date.now(), ok: false, ...r.body };
  const el = $("line-quota");
  if (el) el.textContent = lineQuotaText();
}
const SEND_ERR = { line_monthly_limit: "LINE 本月免費則數已用完，下個月恢復", line_timeout: "LINE 沒有回應",
  discord_http_404: "這個 Webhook 已被刪除，請重新建立", discord_timeout: "Discord 沒有回應",
  telegram_timeout: "Telegram 沒有回應" };
function channelCard(name) {
  const c = profile.channels[name] || {};
  const on = !!draftChannels[name];
  const configured = !!c.configured;
  const hint = Object.values(c.masked || {}).filter(Boolean).join(" / ");
  let h = '<div class="altbox"><div class="flex">' +
    chip(CH_LABEL[name], on ? "開啟" : "關閉", on, "channel", name) +
    '<span style="font-size:12px;font-weight:700;color:' +
    (configured ? "var(--good)" : "var(--dim)") + '">' +
    (name === "inapp" ? (pushState.subscribed ? "免串接・手機跳通知已開啟" : "免串接・紀錄在這頁，開啟下方手機跳通知才會跳")
      : configured ? "已串接・手機會跳通知" + (hint ? "（" + esc(hint) + "）" : "") : "待串接・串好手機才會跳") + "</span>" +
    '<button type="button" class="btn alt ml-auto" data-test="' + name +
    '" aria-label="送測試通知到我的 ' + CH_LABEL[name] + '">送一則測試</button></div>';
  if (on) {
    h += '<details style="margin-top:8px"><summary style="cursor:pointer;font-size:12px;font-weight:700;color:var(--dim)">串接說明</summary>' +
      '<p class="small" style="margin-top:6px">' + esc(CH_HELP[name]) + "</p></details>";
    if (name === "inapp") h += pwaGuideHtml() + pushControlHtml();
    if (name === "telegram" && botUsername)
      h += '<p class="small">共用 bot：<a href="https://t.me/' + esc(botUsername) + '">@' +
        esc(botUsername) + "</a>，先對它傳 /start，再填你的 chat_id（bot token 可留空）。</p>";
    if (name === "line") h += '<div class="flex" style="margin-top:8px">' +
      chip("只當手機推播的備援", draft.lineBackup ? "省則數" : "每次都送", draft.lineBackup, "toggle", "lineBackup") +
      '</div><p class="small" style="margin-top:6px">開啟後，手機推播送出時不送 LINE，推播沒送出才由 LINE 補上；沒開「手機跳通知」時照樣送 LINE。</p>' +
      (configured ? '<p class="small" id="line-quota">' + esc(lineQuotaText()) + "</p>" : "");
    for (const [field, label, placeholder, secret] of CH_FIELDS[name] || []) {
      h += '<div style="margin-top:8px"><label class="f" for="cred-' + name + "-" + field + '">' +
        esc(label) + '</label><input id="cred-' + name + "-" + field + '" type="' +
        (secret ? "password" : "text") + '" autocomplete="off" placeholder="' + esc(placeholder) +
        '" data-cred="' + name + "." + field + '" value="' + esc(creds[name + "." + field] || "") +
        '" style="margin-top:4px"></div>';
    }
    if (name !== "inapp" && configured && !clears[name])
      h += '<button type="button" class="btn alt" data-clear="' + name +
        '" aria-label="清除已存的 ' + CH_LABEL[name] +
        ' 憑證" style="margin-top:8px;color:var(--alert)">清除已存憑證</button>';
    if (clears[name])
      h += '<p style="margin-top:8px;font-size:12px;font-weight:700;color:var(--alert)">儲存後將清除已存的 ' +
        CH_LABEL[name] + " 憑證。</p>";
    const st = c.status;
    if (st) h += '<p class="small" style="margin-top:6px">' +
      (st.ok ? (name === "inapp" ? "上次寫入紀錄成功" : "上次送出成功") : "上次失敗：" + esc(SEND_ERR[st.error] || st.error || "")) +
      "（" + fmtTime(st.at) + "）</p>";
  }
  return h + "</div>";
}
function renderNotify() {
  const el = $("view-notify");
  if (!profile) {
    el.innerHTML = card("我的通知", "這台裝置的設定，別人看不到也改不了",
      '<p class="small" style="margin-top:4px">' +
      (profileLoading ? "正在準備你的通知設定，不用註冊、不用建立帳號…"
        : startMsg || "正在準備你的通知設定…") + "</p>" +
      (startMsg && !profileLoading
        ? '<button type="button" class="btn" data-act="retry-profile" style="margin-top:12px">' +
          (startMsg.startsWith("已取消") ? "重新開啟通知設定" : "重試") + "</button>" : ""));
    return;
  }
  const d = draft;
  const notifyIds = CATALOG.map(([id]) => id)
    .filter(id => d.streamModes[id] === "both" || d.streamModes[id] === "notify");
  const displayCount = CATALOG.filter(([id]) =>
    d.streamModes[id] === "both" || d.streamModes[id] === "display").length;
  const grouped = GAMES.map(g => {
    const items = CATALOG.filter(([id]) => id.startsWith(g.id + "."));
    const row = (kind, label) => '<div class="flex" style="align-items:center">' +
      '<span style="width:40px;flex:none;font-size:12px;font-weight:700;color:var(--dim)">' + label + "</span>" +
      items.map(([id, name]) => chip(name.replace(g.name + " ", ""), null,
        kind === "stream" ? notifyIds.includes(id)
          : d.streamModes[id] === "both" || d.streamModes[id] === "display",
        kind, id)).join("") + "</div>";
    return '<div style="display:grid;gap:6px">' +
      '<div class="flex" style="align-items:center"><span style="font-size:14px;font-weight:900">' +
      esc(g.name) + '</span><button type="button" class="chip" data-gameall="' + g.id +
      '" aria-label="' + esc(g.name) + ' 全部通知與顯示">全選</button></div>' +
      row("stream", "通知") + row("streamdisplay", "顯示") + "</div>";
  }).join("");
  let h = card("我的通知", "這台裝置的設定，別人看不到也改不了",
    '<p class="small" style="margin-top:4px">打開直接改、自動儲存；憑證遮罩保存，不要貼到聊天或公開處。</p>' +
    '<div style="margin-top:12px;display:grid;gap:16px">' +
    '<p class="sec-head">① 門檻與模式</p>' +
    '<div class="flex">' + chip("接收個人通知", d.enabled ? "開啟中" : "關閉", d.enabled, "toggle", "enabled") + "</div>" +
    '<div><p style="margin:0 0 6px;font-size:14px;font-weight:700">通知門檻（連續幾期）</p>' +
    seg("我的通知門檻期數", [3,4,5,6,7,8,9,10,11,12].map(x => [x, "連 " + x + " 期"]), d.threshold, "threshold") + "</div>" +
    '<div><p style="margin:0 0 6px;font-size:14px;font-weight:700">接近警示（幾期起標橘色）</p>' +
    seg("接近警示期數",
        Array.from({ length: Math.max(1, d.threshold - 2) }, (_, i) => i + 2)
          .map(x => [x, "≥" + x + " 期"]),
        Math.min(d.nearThreshold, Math.max(2, d.threshold - 1)), "near") + "</div>" +
    '<div><p style="margin:0 0 6px;font-size:14px;font-weight:700">通知模式</p><div class="flex">' +
    chip("連續一樣", "連 " + d.threshold + " 期同方向", d.modeSame, "toggle", "modeSame") +
    chip("連續交替", "連 " + d.threshold + " 期大小/單雙交替", d.modeAlt, "toggle", "modeAlt") +
    chip("策略訊號", d.strategyEnabled ? "連 " + d.strategyN + " 期進場" : "關閉",
         d.strategyEnabled, "toggle", "strategyEnabled") + "</div>" +
    (d.strategyEnabled
      ? '<div style="margin-top:12px;display:grid;gap:12px">' +
        '<div><p style="margin:0 0 6px;font-size:14px;font-weight:700">策略連幾期進場</p>' +
        seg("我的策略進場期數", LENGTHS.map(x => [x, "連 " + x + " 期"]), d.strategyN, "strategyn") + "</div>" +
        '<div><p style="margin:0 0 6px;font-size:14px;font-weight:700">策略打法（追打上限）</p>' +
        seg("我的策略打法", VARIANTS.map(([id, label]) => [id, label]), d.strategyVariant, "strategyvariant") +
        "</div></div>"
      : "") +
    (!d.modeSame && !d.modeAlt && !d.strategyEnabled
      ? '<p style="margin-top:6px;font-size:14px;color:var(--alert)">兩種模式都關閉且策略訊號未開：你不會收到任何通知。</p>' : "") +
    "</div>" +
    '<p class="sec-head">② 種別（通知 ' + notifyIds.length + '/16 · 顯示 ' + displayCount + '/16）</p>' +
    '<div><div class="flex" style="margin-bottom:8px">' +
    '<button type="button" class="chip" data-allmode="both" aria-label="全部種別通知與顯示">全部通知+顯示</button>' +
    '<button type="button" class="chip" data-allmode="notify" aria-label="全部種別只通知">全部只通知</button>' +
    '<button type="button" class="chip" data-allmode="display" aria-label="全部種別只顯示">全部只顯示</button>' +
    '<button type="button" class="chip" data-allmode="off" aria-label="全部種別關閉">全關</button></div>' +
    '<div style="display:grid;gap:14px">' + grouped + "</div>" +
    (notifyIds.length === 0
      ? '<p style="margin-top:6px;font-size:14px;color:var(--alert)">目前沒有選任何通知種別：你不會收到任何通知。</p>' : "") +
    (displayCount === 0
      ? '<p style="margin-top:6px;font-size:14px;color:var(--alert)">目前沒有任何種別顯示在即時監控。</p>' : "") +
    "</div>" +
    '<div style="border-top:1px solid var(--border);padding-top:12px;display:grid;gap:10px">' +
    '<p class="sec-head">③ 接收管道</p>' +
    '<p style="margin:0;font-size:14px;font-weight:700">選在哪收到</p>' +
    CHANNELS.map(channelCard).join("") +
    (Object.values(draftChannels).every(v => !v)
      ? '<p style="font-size:14px;color:var(--alert)">沒有開啟任何接收管道：達門檻也不會送到任何地方（紀錄仍會保留供查詢）。</p>' : "") +
    "</div></div>");
  // 換手機備份/取消訂閱：藏進階摺疊，不擋主要流程
  h += card(null, null,
    '<details id="notify-advanced"' + (confirmDelete ? " open" : "") + '><summary style="cursor:pointer;font-size:14px;font-weight:700;color:var(--dim)">④ 進階：每日上限／延續／換手機備份／取消訂閱</summary>' +
    '<div class="flex" style="align-items:center;margin-top:10px"><label class="f" for="f-cap">每日上限（防洗版）</label>' +
    '<input id="f-cap" type="number" min="1" max="200" value="' + d.dailyCap + '" style="width:110px">' +
    chip("達門檻後每期都通知", d.continueNotify ? "延續每期" : "只首次觸發",
         d.continueNotify, "toggle", "continueNotify") + "</div>" +
    '<p class="small" style="margin-top:8px">換手機前複製備份連結到新手機開啟，接回這份設定。連結不要傳給別人。</p>' +
    '<div class="flex" style="margin-top:8px">' +
    '<button type="button" class="btn alt" data-act="link">複製備份連結（換手機用）</button>' +
    (confirmDelete
      ? '<span style="font-size:14px;font-weight:700;color:var(--alert)">確定取消訂閱？各管道已存憑證與紀錄會一併刪除。</span>' +
        '<button type="button" class="btn danger" data-act="delete-confirm">確定取消訂閱</button>' +
        '<button type="button" class="btn alt" data-act="delete-cancel">先不要</button>'
      : '<button type="button" class="btn alt" data-act="delete">取消訂閱（刪除這台裝置的設定）</button>') +
    "</div></details>");
  // 儲存列：只有未儲存變更時才出現，儲存成功自動收起
  h += '<div class="stickybar" id="save-bar"' + (isDirty() ? "" : " hidden") + '>' +
    '<span id="save-bar-label" style="font-size:14px;font-weight:700">' +
    saveBarText() + "</span>" +
    '<button type="button" class="btn" data-act="save" style="padding:8px 20px">儲存我的通知</button>' +
    '<button type="button" class="btn alt" data-act="discard">還原</button>' +
    "</div>" +
    (notifyMsg ? '<div class="toast ok" role="status">' + esc(notifyMsg) + "</div>" : "") +
    (notifyErr ? '<div class="toast err" role="alert">' + esc(notifyErr) + "</div>" : "");
  const deliveries = profile.deliveries || [];
  const resultText = results => Object.entries(results || {}).map(([c, r]) =>
    (CH_LABEL[c] || c) + " " + (r === "sent" ? "已送出" : r === "recorded" ? "已記錄" :
      r === "saved" ? "未送（手機推播已送出，省則數）" : "送出失敗")
  ).join(" · ");
  h += card(null, null,
    '<p style="margin:0 0 6px;font-size:14px;font-weight:700">我的通知紀錄</p>' +
    '<p class="small" style="margin:0 0 6px">只在這裡看，不會推到 Muse 聊天；開著頁面即時更新。</p>' +
    (deliveries.length
      ? '<ul class="rows">' + (recordsExpanded ? deliveries : deliveries.slice(0, 5)).map((x, i) =>
          '<li' + (flashRecord && i === 0 ? ' class="flash"' : "") +
          ' style="font-size:14px"><span style="font-weight:700">' + esc(x.name) + "</span> " +
          (flashRecord && i === 0 ? '<span class="badge" style="background:var(--good)">剛收到</span> ' : "") +
          esc(x.mode) + (x.length ? " " + x.length + " 期（最新 " + esc(x.last) + "）" : "") +
          ' <span class="small">期號 ' + esc(x.period) + '</span><span class="small" style="display:block">' +
          fmtTime(x.at) + "（台北）· " + esc(resultText(x.results)) + "</span></li>").join("") + "</ul>" +
        (deliveries.length > 5
          ? '<button type="button" class="btn alt" data-act="records-toggle" style="margin-top:8px">' +
            (recordsExpanded ? "收起（只顯示最新 5 則）" : "展開全部 " + deliveries.length + " 則") + "</button>"
          : "")
      : '<p class="meta">尚無紀錄。達你的門檻時會出現在這裡，延續每期各記一筆直到中斷。</p>'),
    "notify-records");
  // 重繪不打斷輸入：記住正在打的欄位、內容與游標，重繪後原樣還原焦點
  const ae = document.activeElement;
  const focusKey = ae?.dataset?.cred || (ae?.id === "f-cap" ? "f-cap" : null);
  const focusVal = focusKey ? ae.value : null;
  const selStart = focusKey ? ae.selectionStart : null;
  const selEnd = focusKey ? ae.selectionEnd : null;
  el.innerHTML = h;
  if (focusKey) {
    const t = focusKey === "f-cap" ? document.getElementById("f-cap")
      : document.querySelector('[data-cred="' + focusKey + '"]');
    if (t) { t.value = focusVal; t.focus({ preventScroll: true });
      try { t.setSelectionRange(selStart, selEnd); } catch {} }
  }
  scheduleAutoSave();
  loadLineQuota();
}
const CLIENT_VALIDATORS = {
  discord: c => /^https:\\/\\/(discord\.com|discordapp\.com)\\/api\\/webhooks\\/\\d+\\/[\\w-]+$/.test(c.webhook || ""),
  line: c => /^U[0-9a-f]{32}$/.test(c.userId || "") && (c.token || "").length >= 20,
  telegram: c => /^-?\\d+$/.test(String(c.chatId || "")) &&
    (!c.botToken || /^\\d+:[\\w-]{30,}$/.test(c.botToken)),
  whatsapp: c => /^\\+?\\d{8,15}$/.test(c.phone || "") && (c.apikey || "").length >= 4,
};
function typedCredError() {
  for (const name of CHANNELS) {
    if (name === "inapp" || !draftChannels[name] || clears[name]) continue;
    const typed = {}, any = (CH_FIELDS[name] || []).some(([f]) => {
      typed[f] = String(creds[name + "." + f] || "").trim(); return typed[f];
    });
    if (!any) continue; // 還沒填 = 待串接，不算錯誤
    const merged = { ...typed };
    if (!CLIENT_VALIDATORS[name](merged) && !profile.channels[name]?.configured)
      return name === "discord"
        ? "Discord Webhook 網址格式不對：要 https://discord.com/api/webhooks/數字/英數 的完整網址，請重新複製貼上再儲存"
        : CH_LABEL[name] + " 憑證還沒填完整或格式不對，填好再按儲存（串接說明有格式範例）";
    if (!CLIENT_VALIDATORS[name](merged) && profile.channels[name]?.configured &&
        (CH_FIELDS[name] || []).every(([f]) => typed[f]))
      return CH_LABEL[name] + " 新憑證格式不對，請確認完整貼上再儲存（留空 = 不變更已存憑證）";
  }
  return "";
}
async function saveNotify(auto = false) {
  if (saving || !draft) return;
  if (!auto) {
    const err = typedCredError();
    if (err) { setNotifyMsg(""); setNotifyErr(err); syncSaveBar(); return; }
  }
  saving = true; clearTimeout(autoSaveTimer);
  draft.dailyCap = Number($("f-cap")?.value) || draft.dailyCap;
  const sent = JSON.stringify({ d: draft, c: draftChannels });
  const sentCreds = JSON.stringify({ creds, clears });
  const channels = {};
  for (const name of CHANNELS) {
    channels[name] = { enabled: !!draftChannels[name] };
    for (const [field] of CH_FIELDS[name] || [])
      channels[name][field] = clears[name] ? null : (creds[name + "." + field] || "");
  }
  const { status, body } = await api("/api/me", { method: "PUT",
    body: JSON.stringify({ settings: draft, channels }) });
  if (status === 200) {
    const cur = { draft, draftChannels, creds, clears };
    profile = body.profile; resetDraft();
    if (JSON.stringify({ d: cur.draft, c: cur.draftChannels }) !== sent ||
        JSON.stringify({ creds: cur.creds, clears: cur.clears }) !== sentCreds) {
      const snap = savedSnapshot;  // 儲存途中又改了：保留新變更，操作列繼續顯示
      draft = cur.draft; draftChannels = cur.draftChannels;
      creds = cur.creds; clears = cur.clears; savedSnapshot = snap;
    }
    setNotifyErr("");
    const waiting = CHANNELS.filter(channelWaiting).map(n => CH_LABEL[n]);
    setNotifyMsg(auto ? "已自動儲存 ✓"
      : waiting.length ? "已儲存 ✓ " + waiting.join("、") + " 待串接：貼上憑證按儲存後才會送到那裡"
      : draft.enabled ? "已儲存 ✓ 達門檻會送到已串接的管道"
      : "已儲存 ✓ 個人通知目前關閉", auto ? 1600 : 3500);
  } else {
    setNotifyMsg(""); setNotifyErr("儲存失敗：" + (body.error || status));
  }
  saving = false;
  renderNotify(); renderLive();
}

// ---- 健康檢查 ----
let healthData = null;
async function renderHealth() {
  const el = $("view-health");
  el.innerHTML = '<p class="center">偵測中…</p>';
  try {
    const r = await fetch("/api/health-check");
    healthData = await r.json();
  } catch (e) {
    el.innerHTML = card("偵測程式 · 健康檢查", null,
      '<p style="text-align:center;color:var(--alert)">偵測失敗：' + esc(e.message) + "</p>");
    return;
  }
  const overflow = document.documentElement.scrollWidth - window.innerWidth;
  const brokenImgs = [...document.images].filter(i => i.complete && i.naturalWidth === 0).length;
  const unnamed = [...document.querySelectorAll("button")]
    .filter(b => !(b.getAttribute("aria-label") || b.textContent.trim())).length;
  const clientChecks = [
    { label: "版面吃字/橫向溢出", ok: overflow <= 0,
      detail: overflow <= 0 ? "目前寬度無橫向溢出、文字未被裁切" : "橫向溢出 " + overflow + "px" },
    { label: "圖片載入（卡圖）", ok: brokenImgs === 0,
      detail: document.images.length === 0 ? "本頁無圖片（號碼球為 CSS 繪製，不會卡圖）"
                                           : "破圖 " + brokenImgs + " 張" },
    { label: "按鍵可辨識名稱", ok: unnamed === 0,
      detail: unnamed === 0 ? "所有按鍵都有文字或 aria-label" : unnamed + " 個按鍵無名稱" },
    { label: "分頁與功能入口",
      ok: Object.keys(S?.streams || {}).length === 16,
      detail: "即時監控（含監測卡）/統計/分析（回測·策略·模擬）/通知設定 4 分頁＋頁尾健康檢查；5 遊戲 × 16 種" },
  ];
  const badge = st => st === "pass"
    ? '<span class="badge" style="background:var(--good);margin:0">通過</span>'
    : st === "warn" ? '<span class="badge near" style="margin:0">警告</span>'
    : '<span class="badge alert" style="margin:0">失敗</span>';
  const row = (st, label, detail) =>
    '<li class="flex" style="align-items:flex-start;font-size:14px"><span style="flex:none;margin-top:2px">' +
    badge(st) + '</span><div style="min-width:0"><p style="margin:0;font-weight:700">' + esc(label) +
    '</p><p class="meta" style="margin:0">' + esc(detail) + "</p></div></li>";
  el.innerHTML =
    '<div class="kpis" style="grid-template-columns:repeat(3,1fr)">' +
    kpi("通過", healthData.pass + " 項", null, "var(--good)") +
    kpi("警告", healthData.warn + " 項", null, healthData.warn ? "var(--odd)" : null) +
    kpi("失敗", healthData.fail + " 項", null, healthData.fail ? "var(--alert)" : null) + "</div>" +
    card("偵測程式 · 健康檢查",
      "檢查於 " + fmtTime(healthData.checkedAt) + "（台北）· 只讀不改資料",
      '<button type="button" class="btn" data-act="health-rerun" style="margin-top:12px;padding:8px 20px">重新執行偵測</button>' +
      '<ul class="rows">' +
      healthData.checks.map(c => row(c.status, c.label, c.detail)).join("") +
      clientChecks.map(c => row(c.ok ? "pass" : "warn", c.label + "（前端）", c.detail)).join("") +
      "</ul>") +
    card("操作與排版建議", "對照常見路單/監控腳本，本次已套用與可再加的",
      '<div style="margin-top:8px;display:grid;gap:12px;font-size:14px;line-height:1.7">' +
      '<div><p style="margin:0;font-weight:900">本次已套用</p><ul style="margin:4px 0 0;padding-left:20px;color:var(--dim)">' +
      "<li>分頁合併為 4 個（即時監控含監測卡／統計／分析含回測·策略·模擬／通知設定），健康檢查收頁尾；分頁列吸頂、手機一列等寬。</li>" +
      "<li>通知設定儲存列只在有未儲存變更時出現，儲存後自動收起不擋畫面。</li>" +
      "<li>警示色統一：紅=通知中、橘=接近、藍=一般（進度條與徽章一致）。</li>" +
      "<li>時間全站統一台北時間並標明，不再和開獎時間差 8 小時。</li>" +
      "<li>回測列的「連 L 期」改真按鍵，鍵盤/輔助工具也能操作。</li></ul></div>" +
      '<div><p style="margin:0;font-weight:900">可再加（等你點頭，不自行加玩法）</p><ul style="margin:4px 0 0;padding-left:20px;color:var(--dim)">' +
      "<li>百家樂式大路/珠盤路：16 種各一張路單圖，看龍與跳的形狀比數字直覺。</li>" +
      "<li>即時監控加「只看接近/通知中」一鍵篩選，16 種不用整列掃。</li>" +
      "<li>開獎倒數到時震動/聲音提醒（手機需授權，預設關閉）。</li>" +
      "<li>把健康檢查排程每日自動跑，失敗才通知，平常不吵。</li></ul></div>" +
      '<p class="small">不建議照抄一般投注腳本的「必勝公式/自動下注」呈現：回測已證實押反邊勝率約 50%，本站定位維持監測＋統計＋模擬，結論寫在分析頁策略段。</p></div>');
}

// ---- 分頁與載入 ----
const TABS = [["live", "即時監控"], ["stats", "統計"], ["analysis", "分析"], ["notify", "通知設定"]];
function show(next) {
  tab = next;
  for (const [k] of TABS) {
    $("view-" + k).classList.toggle("hidden", tab !== k);
    document.querySelector('#tabs button[data-tab="' + k + '"]')
      ?.classList.toggle("on", tab === k);
    document.querySelector('#tabs button[data-tab="' + k + '"]')
      ?.setAttribute("aria-pressed", tab === k);
  }
  $("view-health").classList.toggle("hidden", tab !== "health");
  $("btn-health").textContent = tab === "health" ? "返回即時監控" : "健康檢查";
  if (tab === "stats" || tab === "analysis") ensureAnalysis();
  if (tab === "notify") ensureProfile();
  if (tab === "health") renderHealth();
  window.scrollTo({ top: 0 });
}
async function ensureAnalysis() {
  if (A) { if (tab === "stats") renderStats(); if (tab === "analysis") renderAnalysis(); return; }
  try {
    const r = await fetch("/api/analysis");
    const body = await r.json();
    A = body.analysis || null;
  } catch { A = null; }
  if (tab === "stats") renderStats();
  if (tab === "analysis") renderAnalysis();
}
let refreshing = false;
async function load(manual, pending) {
  if (refreshing) return;
  refreshing = true;
  const btn = $("btn-refresh");
  btn.disabled = true; btn.textContent = "刷新中…";
  if (manual) $("head-status").textContent = "刷新開獎中…";
  try {
    const r = await (pending || fetch("/api/state"));
    S = await r.json();
    botUsername = S.bot_username;
    const stale = S.updated_at && Date.now() - new Date(S.updated_at) > 10 * 60000;
    $("head-status").textContent = S.updated_at
      ? "更新於 " + fmtTime(S.updated_at) + "（台北）" + (stale ? " · 資料可能中斷" : "")
      : "尚無資料（推送未接通）";
    $("head-sub").textContent = "16 種大小單雙 · 門檻連 " + mySettings().threshold +
      " 期 · 開獎後即時刷新 · 台北時間";
    renderLive();
    if (tab === "stats") renderStats();
  } catch (e) {
    $("head-status").textContent = "這次刷新失敗，顯示上次資料";
    if (!S) { S = { streams: {}, periods: {} }; renderLive(); }
  } finally {
    refreshing = false;
    btn.disabled = false; btn.textContent = "立即刷新";
  }
}
$("tabs").innerHTML = TABS.map(([k, t]) =>
  '<button type="button" data-tab="' + k + '" aria-pressed="' + (k === "live") +
  '" class="' + (k === "live" ? "on" : "") + '">' + t + "</button>").join("");
$("year").textContent = new Date().getFullYear();
$("btn-refresh").onclick = () => load(true);
$("btn-disclaimer").onclick = () =>
  $("disclaimer").scrollIntoView({ behavior: "smooth" });
$("btn-health").onclick = () => show(tab === "health" ? "live" : "health");
document.addEventListener("click", async e => {
  const t = e.target.closest("button");
  if (!t) return;
  const ds = t.dataset;
  if (ds.tab) return show(ds.tab);
  if (ds.jump) return $(ds.jump)?.scrollIntoView({ behavior: "smooth", block: "start" });
  if (ds.act === "refresh") return load(true);
  if (ds.act === "records-toggle") { recordsExpanded = !recordsExpanded;
    return tab === "notify" ? renderNotify() : renderLive(); }
  if (ds.act === "health-rerun") return renderHealth();
  if (ds.mfilter) { monitorFilter = ds.mfilter; renderMonitor();
    $("monitor-details").open = true; return; }
  if (ds.statscope) { statsSel.scope = ds.statscope === "today" ? "today" : Number(ds.statscope);
    return renderStats(); }
  if (ds.streakmode) { statsSel.streakMode = ds.streakmode; return renderStats(); }
  if (ds.btscope) { btSel.scopeMode = ds.btscope; btSel.customMsg = ""; return renderAnalysis(); }
  if (ds.btdays) { btSel.days = Number(ds.btdays); return renderAnalysis(); }
  if (ds.btperiods) { btSel.periods = Number(ds.btperiods); btSel.customMsg = ""; return renderAnalysis(); }
  if (ds.btmode) { btSel.mode = ds.btmode; return renderAnalysis(); }
  if (ds.btlen) { btSel.len = Number(ds.btlen); return renderAnalysis(); }
  if (ds.stratn) { stratSel.n = Number(ds.stratn); return renderAnalysis(); }
  if (ds.stratvariant) { stratSel.variant = ds.stratvariant; return renderAnalysis(); }
  if (ds.stratpayout) { stratSel.payout = ds.stratpayout; return renderAnalysis(); }
  // 通知設定
  if (ds.act === "install") {
    if (installPrompt) { installPrompt.prompt(); await installPrompt.userChoice; installPrompt = null; }
    return renderNotify();
  }
  if (ds.act === "push-on" || ds.act === "push-repair") return enablePush();
  if (ds.act === "push-off") return disablePush();
  if (ds.act === "retry-profile") { startMsg = ""; return ensureProfile(); }
  if (!draft) return;
  if (ds.toggle) { draft[ds.toggle] = !draft[ds.toggle]; return renderNotify(); }
  if (ds.threshold) { draft.threshold = Number(ds.threshold);
    draft.nearThreshold = Math.min(draft.nearThreshold, Math.max(2, draft.threshold - 1));
    return renderNotify(); }
  if (ds.near) { draft.nearThreshold = Number(ds.near); return renderNotify(); }
  if (ds.strategyn) { draft.strategyN = Number(ds.strategyn); return renderNotify(); }
  if (ds.strategyvariant) { draft.strategyVariant = ds.strategyvariant; return renderNotify(); }
  if (ds.stream) {
    const id = ds.stream, m = draft.streamModes[id];
    draft.streamModes[id] = (m === "both" || m === "notify")
      ? (m === "both" ? "display" : "off") : (m === "display" ? "both" : "notify");
    return renderNotify();
  }
  if (ds.streamdisplay) {
    const id = ds.streamdisplay, m = draft.streamModes[id];
    draft.streamModes[id] = (m === "both" || m === "display")
      ? (m === "both" ? "notify" : "off") : (m === "notify" ? "both" : "display");
    return renderNotify();
  }
  if (ds.gameall) {
    for (const [id] of CATALOG)
      if (id.startsWith(ds.gameall + ".")) draft.streamModes[id] = "both";
    return renderNotify();
  }
  if (ds.allmode) {
    for (const [id] of CATALOG) draft.streamModes[id] = ds.allmode;
    return renderNotify();
  }
  if (ds.channel) { draftChannels[ds.channel] = !draftChannels[ds.channel]; return renderNotify(); }
  if (ds.clear) { clears[ds.clear] = true; return renderNotify(); }
  if (ds.test) {
    const name = ds.test;
    if (name !== "inapp" && !profile.channels[name]?.configured) {
      const typedAny = (CH_FIELDS[name] || []).some(([f]) =>
        String(creds[name + "." + f] || "").trim());
      setNotifyMsg("");
      setNotifyErr(typedAny
        ? CH_LABEL[name] + " 憑證還沒儲存：先按「儲存我的通知」，存好再送測試"
        : CH_LABEL[name] + " 還沒串接：先貼上憑證按儲存，再送測試");
      syncSaveBar(); return;
    }
    if (name === "inapp") await refreshPushState().catch(() => {}); // 測試前先自動綁回目前身分
    setNotifyMsg("測試 " + name + " 中…"); setNotifyErr(""); renderNotify();
    const { status, body } = await api("/api/me/test",
      { method: "POST", body: JSON.stringify({ channel: name }) });
    if (body.ok) {
      setNotifyMsg(name === "inapp"
        ? (body.push?.sent > 0
          ? "測試已送出：綁定 " + body.push.subs + " 台、推播服務接受 " + body.push.sent +
            " 台（" + (body.push.devices || []).map(d => d.kind + " " + d.status).join("、") +
            "）。請回主畫面或鎖屏看有沒有跳；App 在前景時可能只進通知中心不跳橫幅。若鎖屏也沒跳，查 iPhone 設定 → 通知 → 彩球監測 → 允許通知，並關閉專注模式再測。"
          : body.push?.subs > 0
          ? "測試送出失敗：綁定 " + body.push.subs + " 台但推播服務全拒（" +
            (body.push.devices || []).map(d => d.kind + " " + (d.status || d.error)).join("、") +
            "）。訂閱可能已失效，請按「關閉這台的手機跳通知」再按「開啟手機跳通知」重新訂閱。"
          : "測試結果：這次只寫入站內紀錄、沒有送手機推播：目前這個身分沒有綁到推播裝置。請從主畫面圖示打開（不要用 Safari 分頁），確認顯示「手機跳通知：已開啟」再測；若顯示尚未開啟，按開啟並允許通知。")
        : CH_LABEL[name] + " 測試已送出，請確認收到。");
      setNotifyErr(""); flashRecord = name === "inapp";
    }
    else {
      setNotifyMsg("");
      setNotifyErr(CH_LABEL[name] + " 測試失敗：" + (body.error || status) +
        "（先儲存設定；30 秒內只能測一次）");
    }
    // 重新載入紀錄/狀態，但保留未儲存的草稿變更不被洗掉
    const keep = { draft, draftChannels, creds, clears };
    await loadMe();
    if (profile) { const snap = savedSnapshot;
      draft = keep.draft; draftChannels = keep.draftChannels;
      creds = keep.creds; clears = keep.clears; savedSnapshot = snap; }
    renderNotify();
    if (flashRecord) $("notify-records")?.scrollIntoView({ behavior: "smooth", block: "start" });
    return;
  }
  if (ds.act === "save") return saveNotify();
  if (ds.act === "discard") { resetDraft(); setNotifyMsg("已還原為上次儲存的設定"); return renderNotify(); }
  if (ds.act === "link") {
    const link = location.origin + location.pathname + "?code=" + code + "&tab=notify";
    try { await navigator.clipboard.writeText(link);
      setNotifyMsg("備份連結已複製，換手機時用它開啟，不要傳給別人。"); setNotifyErr(""); }
    catch { setNotifyMsg("你的備份連結：" + link, 20000); setNotifyErr(""); }
    return renderNotify();
  }
  if (ds.act === "delete") { confirmDelete = true; return renderNotify(); }
  if (ds.act === "delete-cancel") { confirmDelete = false; return renderNotify(); }
  if (ds.act === "delete-confirm") {
    await api("/api/me", { method: "DELETE" });
    code = ""; clearCode();
    profile = null; resetDraft(); setNotifyMsg(""); setNotifyErr("");
    startMsg = "已取消這台裝置的通知設定，推播也已停止。";
    renderNotify(); renderLive(); return;
  }
});
document.addEventListener("click", e => {
  // 表格列與圖上的點／長條（非 button，不走上面的處理）
  const hit = e.target.closest("tr[data-btrow],svg [data-btlen]");
  if (hit && !e.target.closest("button")) {
    btSel.len = Number(hit.dataset.btrow || hit.dataset.btlen); renderAnalysis();
  }
});
document.addEventListener("input", e => {
  const t = e.target;
  if (t.dataset.cred) { creds[t.dataset.cred] = t.value;
    if (notifyErr) { setNotifyErr(""); document.querySelector(".toast.err")?.remove(); }
    syncSaveBar(); }
  if (t.id === "f-cap" && draft) { draft.dailyCap = Number(t.value) || draft.dailyCap; syncSaveBar(); scheduleAutoSave(); }
  if (t.dataset.sim) {
    simSel[t.dataset.sim] = t.value;
    clearTimeout(window.__simT);
    window.__simT = setTimeout(() => { if (tab === "analysis") renderAnalysis(); }, 350);
  }
});
document.addEventListener("change", e => {
  const t = e.target;
  if (t.dataset.sim) {
    simSel[t.dataset.sim] = ["entryN", "cap"].includes(t.dataset.sim)
      ? Number(t.value) : t.value;
    if (tab === "analysis") renderAnalysis();
  }
});
document.addEventListener("submit", e => {
  if (e.target.id !== "bt-custom") return;
  e.preventDefault();
  const value = Number($("bt-custom-periods").value.replace(/,/g, "").trim());
  if (!Number.isInteger(value) || value < 50 || value > 150000) {
    btSel.customMsg = "請輸入 50–150,000 之間的整數期數";
  } else if ((A.periodWindows || []).some(w => w.periods === value)) {
    btSel.periods = value; btSel.customMsg = "";
  } else {
    btSel.customMsg = "網頁版回測由 collector 預算快選檔位（100／300／1,000／3,000／10,000／30,000 期），請選最接近的檔位";
  }
  renderAnalysis();
});
// ---- 倒數刷新：平常 60 秒；預計新一期資料上線時起短刷（前 2 次隔 5 秒，之後隔 10 秒，
// 每期上限 8 次），刷到新期停；頁面沒在看（hidden）暫停，回到前景立即刷一次。 ----
// 各來源開獎後多久才有資料差很多（約 40 秒到 2 分半），依上一期實際延遲決定何時開始刷。
const waits = {}; // 遊戲 → { last: 最新一期時刻, lag: 開獎到上線延遲, n: 已短刷次數 }
let refreshTimer = null;
function nextRefreshMs() {
  const now = Date.now();
  let delay = 60000;
  for (const g of GAMES) {
    const last = lastDrawMs(g);
    // 無時間欄（加拿大）或超過 30 分鐘沒新期（停開/來源故障）不驅動短刷
    if (last === null || now - last > 30 * 60000) continue;
    const w = waits[g.id] ||= { last, lag: 14000, n: 0 };
    if (w.last !== last) {
      w.lag = Math.min(150000, Math.max(10000, new Date(S.updated_at) - last)) + 2000;
      w.last = last; w.n = 0;
    }
    const ms = last + g.intervalMin * 60000 + w.lag - now;
    if (ms > 0) delay = Math.min(delay, ms);
    else if (w.n < 8) delay = Math.min(delay, ++w.n <= 2 ? 5000 : 10000);
  }
  return Math.max(1000, delay);
}
function scheduleRefresh() {
  clearTimeout(refreshTimer);
  if (document.hidden) return;
  refreshTimer = setTimeout(async () => {
    if (document.hidden) return;
    if (tab === "live") await load(false);
    scheduleRefresh();
  }, nextRefreshMs());
}
(async () => {
  const stateReq = fetch("/api/state"); // 與個人設定同時抓，不排隊等
  stateReq.catch(() => {});             // 失敗由 load() 處理
  if (!(await loadMe()) && urlCode && storedCode && urlCode !== storedCode) {
    code = storedCode;
    if (await loadMe())
      startMsg = "備份連結已失效，已改用這台裝置原本的設定。";
  }
  if (profile && code) storeCode(code);
  await refreshPushState();
  renderNotify();
  (async () => { // 瀏覽人數：隨機裝置碼本機存，伺服器只存雜湊去重
    try {
      let vid = localStorage.getItem("keno_vid");
      if (!vid) { vid = Math.random().toString(36).slice(2) + Date.now().toString(36);
        localStorage.setItem("keno_vid", vid); }
      const r = await fetch("/api/view", { method: "POST",
        headers: { "Content-Type": "application/json" }, body: JSON.stringify({ vid }) });
      const d = await r.json();
      if (d.ok) { VIEWS = d; if (tab === "live") renderLive(); }
    } catch {}
  })();
  await load(false, stateReq);
  const qt = new URLSearchParams(location.search).get("tab");
  if (["stats", "analysis", "notify", "health", "me"].includes(qt)) show(qt === "me" ? "notify" : qt);
  scheduleRefresh();
  document.addEventListener("visibilitychange", () => {
    if (!document.hidden && tab === "live") { load(false); scheduleRefresh(); }
    if (!document.hidden && tab === "notify" && profile)
      refreshPushState().then(() => renderNotify()).catch(() => {});
  });
})();
</script></body></html>`;

let pageTag = null;
export default {
  async fetch(request, env, ctx) {
    const url = new URL(request.url);
    if (url.pathname === "/" && request.method === "GET") {
      // 頁面沒改版就回 304，重開不用再下載整頁
      pageTag ||= (await sha256hex(PAGE)).slice(0, 16);
      const headers = { "Content-Type": "text/html; charset=utf-8",
        "Cache-Control": "public, max-age=60", "ETag": `"${pageTag}"` };
      return (request.headers.get("If-None-Match") || "").includes(pageTag)
        ? new Response(null, { status: 304, headers }) : new Response(PAGE, { headers });
    }
    if (url.pathname === "/api/state" && request.method === "GET") {
      // 原始 JSON 字串直接轉出（不解析再序列化）＋ETag：沒新期回 304 省流量
      const raw = await store(env).get("state");
      const tag = raw ? (await sha256hex(raw)).slice(0, 16) : "empty";
      const headers = { "Content-Type": "application/json",
        "Cache-Control": "public, max-age=5", "ETag": `"${tag}"` };
      if ((request.headers.get("If-None-Match") || "").includes(tag))
        return new Response(null, { status: 304, headers });
      const body = raw
        ? raw.slice(0, -1) + `,"bot_username":${JSON.stringify(env.TG_BOT_USERNAME || null)}}`
        : JSON.stringify({ streams: {}, periods: {}, bot_username: env.TG_BOT_USERNAME || null });
      return new Response(body, { headers });
    }
    if (url.pathname === "/api/analysis" && request.method === "GET") {
      // 約 280KB，直接轉出已存的 JSON 字串，不解析再序列化（省 CPU 額度）
      const raw = await store(env).get("analysis");
      return new Response(`{"ok":${!!raw},"analysis":${raw || null}}`,
        { headers: { "Content-Type": "application/json", "Cache-Control": "public, max-age=60" } });
    }
    if (url.pathname === "/api/view" && request.method === "OPTIONS")
      return new Response(null, { status: 204, headers: VIEW_CORS });
    if (url.pathname === "/api/view" && ["GET", "POST"].includes(request.method))
      return handleView(request, env);
    if (url.pathname === "/api/health-check" && request.method === "GET")
      return handleHealthCheck(env);
    if (url.pathname === "/api/space-heartbeat" && request.method === "POST") {
      // 空間 refreshDraws 成功後回報；只存時間戳，60 秒內重複不重寫省 D1 寫入
      const prev = await store(env).get("space:heartbeat", "json");
      const nowSec = Math.floor(Date.now() / 1000);
      if (!prev?.last_success_ts || nowSec - prev.last_success_ts >= 60)
        await store(env).put("space:heartbeat", JSON.stringify({ last_success_ts: nowSec }));
      return Response.json({ ok: true, last_success_ts: nowSec });
    }
    if (url.pathname === "/api/space-heartbeat" && request.method === "GET") {
      const hb = await store(env).get("space:heartbeat", "json");
      return Response.json({ ok: true, last_success_ts: hb?.last_success_ts || null });
    }
    if (url.pathname === "/manifest.webmanifest" && request.method === "GET")
      return Response.json({ name: "彩球監測通知站", short_name: "彩球監測",
        description: "16 種大小單雙 streak 監控與個人通知。18+ 統計娛樂，無正期望規律。",
        lang: "zh-Hant", start_url: "/?tab=live", scope: "/", display: "standalone",
        background_color: "#0d1420", theme_color: "#152238",
        icons: [{ src: "/icon-192.png", sizes: "192x192", type: "image/png", purpose: "any" },
                { src: "/icon-512.png", sizes: "512x512", type: "image/png", purpose: "any" }] },
        { headers: { "Content-Type": "application/manifest+json" } });
    if (url.pathname === "/sw.js" && request.method === "GET")
      return new Response(SW_JS, { headers: {
        "Content-Type": "application/javascript; charset=utf-8",
        "Cache-Control": "no-cache", "Service-Worker-Allowed": "/" } });
    if (ICONS[url.pathname] && request.method === "GET")
      return new Response(Uint8Array.from(atob(ICONS[url.pathname]), c => c.charCodeAt(0)),
        { headers: { "Content-Type": "image/png", "Cache-Control": "public, max-age=604800" } });
    if (url.pathname === "/api/push/vapid-public" && request.method === "GET") {
      const vapid = await store(env).get(VAPID_KV_KEY, "json");
      return Response.json({ ok: !!vapid?.publicKey, publicKey: vapid?.publicKey || null });
    }
    if (url.pathname === "/api/collector/vapid" && request.method === "POST") {
      if (!(await collectorAuthorized(request, env)))
        return Response.json({ ok: false, error: "unauthorized" }, { status: 401 });
      const body = await request.json().catch(() => null);
      try {
        if (b64urlDecode(body?.publicKey || "").length !== 65) throw new Error("bad_public");
        await crypto.subtle.importKey("jwk", body.privateJwk,
          { name: "ECDSA", namedCurve: "P-256" }, false, ["sign"]);
      } catch { return Response.json({ ok: false, error: "bad_vapid" }, { status: 400 }); }
      await store(env).put(VAPID_KV_KEY, JSON.stringify(
        { publicKey: body.publicKey, privateJwk: body.privateJwk }));
      return Response.json({ ok: true });
    }
    if (url.pathname === "/api/collector/push-diag" && request.method === "POST") {
      if (!(await collectorAuthorized(request, env)))
        return Response.json({ ok: false, error: "unauthorized" }, { status: 401 });
      const keys = await getIndex(env, "idx:me", "me:");
      const profiles = [];
      for (const key of keys) {
        const p = await store(env).get(key, "json");
        if (!p) continue;
        profiles.push({ createdAt: p.createdAt || null,
          enabled: !!p.settings?.enabled,
          inapp: channelEnabled("inapp", p.channels?.inapp || {}),
          threshold: p.settings?.threshold ?? null,
          strategyN: p.settings?.strategyN ?? null,
          pushSubs: (p.pushSubs || []).map(x => ({ kind: pushHostKind(x.endpoint), at: x.at || null })),
          lastPush: p.lastPush || null, lastTestAt: p.lastTestAt || null });
      }
      return Response.json({ ok: true, profiles });
    }
    if (url.pathname === "/api/collector/claim" && request.method === "POST") return handleCollectorClaim(request, env);
    if (url.pathname === "/api/collector/state" && request.method === "POST") {
      const job = handleCollector(request, env);
      ctx?.waitUntil?.(job.catch(() => {})); // 推送端先斷線也把通知送完
      return job;
    }
    if (url.pathname === "/tg/webhook" && request.method === "POST") return handleTelegram(request, env);
    if (url.pathname.startsWith("/api/me")) return handlePersonal(request, env, url);
    if (url.pathname === "/health") return Response.json({ ok: true, bot_configured: !!(env.TG_BOT_TOKEN && env.TG_WEBHOOK_SECRET), storage: env.DB ? "d1" : "kv" });
    return new Response("not found", { status: 404 });
  },
};
