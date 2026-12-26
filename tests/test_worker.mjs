import assert from "node:assert";
import worker, { normalizeSettings, evaluateSubscriber, parseCommand,
  normalizePersonal, evaluatePersonal, mergeChannels, publicProfile,
  channelConfigured, decodeEpisodes, simulateEpisodes, formatHits, formatHitLine,
  encryptPushPayload, b64urlEncode, b64urlDecode } from "../worker.js";
import { gzipSync } from "node:zlib";

// ---- 第一階段 TG 訂閱（行為不變）----
assert.equal(normalizeSettings({ threshold: 5 }).threshold, 5); // 空間一致 3–12
assert.equal(normalizeSettings({ threshold: 2 }).threshold, 3);
assert.equal(normalizeSettings({}).threshold, 7); // 預設連7
assert.equal(normalizeSettings({ threshold: 99 }).threshold, 12);
assert.equal(normalizeSettings({}).dailyCap, 20);
assert.equal(normalizeSettings({}).continueNotify, false);

const state = { periods: { oregon: "2", taiwan: "9" }, streams: {
  "oregon.sum.size": { name: "Oregon 總和大小", same: 7, alt: 1, last: "大" },
  "taiwan.sum.size": { name: "台灣 總和大小", same: 9, alt: 1, last: "小" },
}};
let hits = evaluateSubscriber({ threshold: 7 }, state, { oregon: "1", taiwan: "8" }, new Set(), 0);
assert.deepEqual(hits.map(h => h.stream), ["oregon.sum.size"]);
hits = evaluateSubscriber({ threshold: 7 }, state, { oregon: "2", taiwan: "8" }, new Set(), 0);
assert.equal(hits.length, 0);
hits = evaluateSubscriber({ threshold: 7, continueNotify: true }, state, { oregon: "1", taiwan: "8" }, new Set(), 0);
assert.equal(hits.length, 2);
hits = evaluateSubscriber({ threshold: 7, dailyCap: 1 }, state, { oregon: "1", taiwan: "8" }, new Set(), 1);
assert.equal(hits.length, 0);
hits = evaluateSubscriber({ threshold: 7 }, state, { oregon: "1", taiwan: "8" },
  new Set(["oregon.sum.size|連續一樣|2"]), 0);
assert.equal(hits.length, 0);
assert.equal(parseCommand("/threshold 2").type, "error");
assert.deepEqual(parseCommand("/threshold 5"), { type: "set", patch: { threshold: 5 } });
assert.deepEqual(parseCommand("/threshold 8"), { type: "set", patch: { threshold: 8 } });
assert.equal(parseCommand("/start").type, "start");
assert.equal(parseCommand("/stop").type, "stop");

// ---- 個人版設定 ----
assert.equal(normalizePersonal({}).threshold, 7);           // 預設連7
assert.equal(normalizePersonal({ threshold: 3 }).threshold, 3); // 空間一致下限連3
assert.equal(normalizePersonal({ threshold: 99 }).threshold, 12);
assert.equal(normalizePersonal({ threshold: 7, nearThreshold: 99 }).nearThreshold, 6);
assert.equal(normalizePersonal({ strategyN: 99 }).strategyN, 9);
assert.equal(normalizePersonal({ strategyVariant: "bogus" }).strategyVariant, "mart6");
assert.equal(normalizePersonal({}).continueNotify, true);
assert.deepEqual(normalizePersonal({ streams: ["oregon.sum.size", "bogus"] }).streams,
  ["oregon.sum.size"]);                                      // 舊 streams 轉 streamModes
assert.equal(normalizePersonal({ streams: ["oregon.sum.size"] })
  .streamModes["taiwan.sum.size"], "display");
assert.equal(normalizePersonal({ streams: null }).streams, null);
assert.equal(normalizePersonal({ streamModes: { "oregon.sum.size": "off" } })
  .streams.includes("oregon.sum.size"), false);

// 門檻比對：連7達門檻、延續每期、去重、篩選、策略訊號、每日上限
hits = evaluatePersonal({ threshold: 7 }, state, new Set(), 0);
assert.deepEqual(hits.map(h => h.stream).sort(), ["oregon.sum.size", "taiwan.sum.size"]);
hits = evaluatePersonal({ threshold: 7, streams: ["taiwan.sum.size"] }, state, new Set(), 0);
assert.deepEqual(hits.map(h => h.stream), ["taiwan.sum.size"]);
hits = evaluatePersonal({ threshold: 7, continueNotify: false }, state, new Set(), 0);
assert.deepEqual(hits.map(h => h.stream), ["oregon.sum.size"]); // 只首次
hits = evaluatePersonal({ threshold: 7 }, state,
  new Set(["oregon.sum.size|連續一樣|2", "taiwan.sum.size|連續一樣|9"]), 0);
assert.equal(hits.length, 0);                                     // 去重
hits = evaluatePersonal({ threshold: 7, strategyEnabled: true, strategyN: 7 }, state, new Set(), 0);
assert.equal(hits.filter(h => h.strategy).length, 2);             // 連7/連9 皆進場/追打
assert.equal(hits.find(h => h.strategy && h.stream.startsWith("taiwan")).hand, 3);
assert.equal(hits.find(h => h.strategy).direction, "小");          // 連大押小
// 追滿上限停：mart3 連12（hand 6 > cap 3）不出策略訊號
const stateLong = { periods: { oregon: "5" }, streams: {
  "oregon.sum.size": { name: "Oregon", same: 12, alt: 1, last: "大" } } };
hits = evaluatePersonal({ threshold: 12, strategyEnabled: true, strategyN: 7,
  strategyVariant: "mart3" }, stateLong, new Set(), 0);
assert.equal(hits.filter(h => h.strategy).length, 0);
// 只顯示不通知
hits = evaluatePersonal({ threshold: 7,
  streamModes: { "oregon.sum.size": "display", "taiwan.sum.size": "notify" } },
  state, new Set(), 0);
assert.deepEqual(hits.map(h => h.stream), ["taiwan.sum.size"]);
hits = evaluatePersonal({ threshold: 7, dailyCap: 1 }, state, new Set(), 1);
assert.equal(hits.length, 0);                                     // 每日上限
hits = evaluatePersonal({ threshold: 7, enabled: false }, state, new Set(), 0);
assert.equal(hits.length, 0);

// 憑證驗證與遮罩不回明文
const webhook = "https://discord.com/api/webhooks/123456789/abcdef-token_xyz";
assert.equal(channelConfigured("discord", { webhook }), true);
assert.equal(channelConfigured("discord", { webhook: "https://evil.example/hook" }), false);
assert.equal(channelConfigured("line", { userId: "U" + "a".repeat(32), token: "t".repeat(30) }), true);
assert.equal(channelConfigured("telegram", { chatId: "12345" }), true);
assert.equal(channelConfigured("whatsapp", { phone: "+886912345678", apikey: "123456" }), true);
const prof = { settings: {}, channels: { discord: { enabled: true, webhook } } };
const pub = JSON.stringify(publicProfile(prof));
assert.ok(!pub.includes("abcdef-token"), "API 不得回明文 webhook");
assert.ok(pub.includes("••••"));
const bad = mergeChannels({}, { discord: { enabled: true, webhook: "nope" } });
assert.ok(bad.error, "格式錯誤應擋下");
const kept = mergeChannels({ discord: { enabled: true, webhook } },
  { discord: { enabled: true, webhook: "" } });
assert.equal(kept.channels.discord.webhook, webhook);   // 空字串保留原值
// 開啟但未填憑證 = 待串接，不是錯誤（2026-12-24 使用者截圖：自動儲存跳儲存失敗）
const waiting = mergeChannels({}, { discord: { enabled: true, webhook: "" },
  line: { enabled: true, userId: "", token: "" },
  telegram: { enabled: true, chatId: "", botToken: "" },
  whatsapp: { enabled: true, phone: "", apikey: "" } });
assert.ok(!waiting.error && waiting.channels.discord.enabled, "待串接應照常儲存不報錯");
const partial = mergeChannels({}, { line: { enabled: true, userId: "U"+"a".repeat(32), token: "" } });
assert.ok(/缺 token/.test(partial.error), "只填一半要講清缺什麼: " + partial.error);
assert.ok(/完整網址/.test(bad.error), "格式錯要講清正確格式: " + bad.error);

// ---- 個人 API CRUD + 隔離 + 測試限流（假 KV、stub fetch）----
const store = new Map();
const kvOps = { get: 0, put: 0, delete: 0, list: 0 };
const KV = {
  async get(k, type) { kvOps.get++; const v = store.get(k); return v == null ? null : (type === "json" ? JSON.parse(v) : v); },
  async put(k, v) { kvOps.put++; store.set(k, v); },
  async delete(k) { kvOps.delete++; store.delete(k); },
  async list({ prefix }) { kvOps.list++; return { keys: [...store.keys()].filter(k => k.startsWith(prefix)).map(name => ({ name })) }; },
};
const COLLECTOR = "test-collector-token-" + "a".repeat(20);
const env = { KV, CLAIM_OPEN: "1", TG_BOT_TOKEN: "111:shared-bot-token-aaaaaaaaaaaaaaaaaaaa" };
await KV.put("state", JSON.stringify(state));
const sent = [];
const realFetch = globalThis.fetch;
globalThis.fetch = async (url, opts) => {
  sent.push({ url: String(url), body: opts?.body });
  return new Response(JSON.stringify({ ok: true }), { status: 200 });
};
const req = (path, method, code, body) => new Request("https://x" + path, {
  method, headers: { "Content-Type": "application/json", ...(code ? { "X-Personal-Code": code } : {}) },
  body: body ? JSON.stringify(body) : undefined,
});
try {
  // collector 認領制：窗口關閉拒、短 token 拒、認領一次、二次拒、KV 只存 hash
  const closedEnv = { ...env, CLAIM_OPEN: "0" };
  assert.equal((await worker.fetch(req("/api/collector/claim", "POST", null,
    { token: COLLECTOR }), closedEnv)).status, 403);
  assert.equal((await worker.fetch(req("/api/collector/claim", "POST", null,
    { token: "short" }), env)).status, 400);
  const claim = await worker.fetch(req("/api/collector/claim", "POST", null,
    { token: COLLECTOR }), env);
  assert.equal(claim.status, 200);
  assert.ok(!(await KV.get("collector:token_hash")).includes(COLLECTOR), "KV 只存 hash");
  assert.equal((await worker.fetch(req("/api/collector/claim", "POST", null,
    { token: "other-token-" + "b".repeat(24) }), env)).status, 409);
  // 錯誤 token 推 collector 擋下
  assert.equal((await worker.fetch(new Request("https://x/api/collector/state", {
    method: "POST", headers: { Authorization: "Bearer " + "wrong-token-" + "c".repeat(24),
      "Content-Type": "application/json" }, body: JSON.stringify(state),
  }), env)).status, 401);
  // 建立兩位訪客
  const a = await (await worker.fetch(req("/api/me/create", "POST", null, {}), env)).json();
  const b = await (await worker.fetch(req("/api/me/create", "POST", null, {}), env)).json();
  assert.ok(a.code && b.code && a.code !== b.code);
  assert.equal(a.profile.settings.threshold, 7);
  // KV key 不含個人碼明文
  assert.ok(![...store.keys()].some(k => k.includes(a.code)));
  // A 存 Discord、門檻連8；回應遮罩
  const put = await worker.fetch(req("/api/me", "PUT", a.code, {
    settings: { threshold: 8, streams: ["oregon.sum.size"] },
    channels: { discord: { enabled: true, webhook } },
  }), env);
  const putBody = await put.json();
  assert.equal(put.status, 200);
  assert.ok(!JSON.stringify(putBody).includes("abcdef-token"));
  assert.equal(putBody.profile.channels.discord.configured, true);
  // B 看不到 A 的設定（隔離）
  const bGet = await (await worker.fetch(req("/api/me", "GET", b.code), env)).json();
  assert.equal(bGet.profile.settings.threshold, 7);
  assert.equal(bGet.profile.channels.discord.configured, false);
  // 錯誤個人碼擋下
  assert.equal((await worker.fetch(req("/api/me", "GET", "k" + "0".repeat(32)), env)).status, 404);
  // 個人碼貼上容錯：大寫＋前後空白仍可找回
  assert.equal((await worker.fetch(req("/api/me", "GET",
    " " + a.code.toUpperCase() + " "), env)).status, 200);
  // 測試通知 + 30 秒限流
  const t1 = await worker.fetch(req("/api/me/test", "POST", a.code, { channel: "discord" }), env);
  assert.equal(t1.status, 200);
  assert.equal(sent.filter(s => s.url.includes("discord.com")).length, 1);
  const t2 = await worker.fetch(req("/api/me/test", "POST", a.code, { channel: "discord" }), env);
  assert.equal(t2.status, 429);
  // collector 派送：A 門檻8、oregon 連7 未達 → 不發；改門檻7 後新期觸發
  await worker.fetch(req("/api/me", "PUT", a.code, {
    settings: { threshold: 7, streams: ["oregon.sum.size"] },
    channels: { discord: { enabled: true, webhook: "" } },
  }), env);
  const state2 = { periods: { oregon: "3", taiwan: "9" }, streams: {
    "oregon.sum.size": { name: "Oregon 總和大小", same: 8, alt: 1, last: "大" },
    "taiwan.sum.size": { name: "台灣 總和大小", same: 9, alt: 1, last: "小" } } };
  const col = await worker.fetch(new Request("https://x/api/collector/state", {
    method: "POST", headers: { Authorization: "Bearer " + COLLECTOR + "", "Content-Type": "application/json" },
    body: JSON.stringify(state2),
  }), env);
  const colBody = await col.json();
  assert.equal(colBody.personal.notified, 2); // A Discord + B 站內紀錄（inapp 預設開）
  // 同狀態再推一次：去重不重發
  const before = sent.length;
  await worker.fetch(new Request("https://x/api/collector/state", {
    method: "POST", headers: { Authorization: "Bearer " + COLLECTOR + "", "Content-Type": "application/json" },
    body: JSON.stringify(state2),
  }), env);
  assert.equal(sent.length, before);
  // collector 無 token 擋下
  assert.equal((await worker.fetch(req("/api/collector/state", "POST", null, state2), env)).status, 401);
  // 刪除
  assert.equal((await worker.fetch(req("/api/me", "DELETE", b.code), env)).status, 200);
  assert.equal((await worker.fetch(req("/api/me", "GET", b.code), env)).status, 404);
  // 首頁含個人版與警語、無下注連結字樣
  const page = await (await worker.fetch(req("/", "GET"), env)).text();
  assert.ok(page.includes("我的通知") && page.includes("未滿 18 歲") && page.includes("著作財產權"));
  assert.ok(page.includes("站內紀錄") && page.includes("不會推到 Muse 聊天"),
    "站內管道須標明只記本頁、不推 Muse 聊天");
  assert.ok(!page.includes("站內／Muse 聊天"), "不得再標「站內／Muse 聊天」誤導");
  assert.ok(!page.includes("建立我的通知") && !page.includes("個人碼") &&
    page.includes("ensureProfile") && page.includes("④ 進階"),
    "公開版無帳號入口：自動裝置身分、備份藏進階");
  assert.ok(!page.includes("localStorage.removeItem(codeKey);\n    startMsg"),
    "loadMe 不得因讀不到就清掉本機裝置身分");
  assert.ok(!page.includes("彩球顯示／通知選擇") && page.includes("streamdisplay") &&
    page.includes("④ 進階"), "種別顯示/通知合併一處、進階摺疊");
  assert.ok(page.includes("records-toggle") && page.includes("deliveries.slice(0, 5)") &&
    page.includes("展開全部") && page.includes("今日瀏覽") && !page.includes("擁有者"),
    "紀錄超過5則縮放、瀏覽人數、無擁有者區塊");
  assert.ok(page.includes("notify-records") && page.includes("scrollIntoView"),
    "站內測試後須捲到紀錄區讓使用者當下確認");
  assert.ok(!page.includes("sp6688"), "無投注站連結");
  // client script 語法防回歸（PAGE 模板跳脫錯誤曾致整頁空白）
  const clientScript = page.split("<script>")[1].split("</" + "script>")[0];
  assert.doesNotThrow(() => new Function(clientScript), "client script 語法");
  for (const block of ["即時監控", "統計", "分析", "通知設定", "健康檢查",
      "策略訊號", "5 遊戲最新期號", "監測卡", "當日統計", "數據能提供多久",
      "連幾期，下一期反轉率", "策略回測", "模擬下單計算", "資金曲線",
      "我的通知紀錄", "判定與來源", "警語聲明與著作財產權"])
    assert.ok(page.includes(block), "頁面缺區塊：" + block);
  // gzip collector + analysis 分拆
  const gzState = { periods: { oregon: "9" }, streams: {
      "oregon.sum.size": { name: "Oregon", same: 1, alt: 1, last: "大" } },
    analysis: { windows: [{ label: "半年", days: 183 }], computed_at: "x" } };
  const gz = await worker.fetch(new Request("https://x/api/collector/state", {
    method: "POST",
    headers: { Authorization: "Bearer " + COLLECTOR + "", "Content-Type": "application/json",
               "Content-Encoding": "gzip" },
    body: gzipSync(JSON.stringify(gzState)),
  }), env);
  assert.equal(gz.status, 200);
  const analysis = await (await worker.fetch(req("/api/analysis", "GET"), env)).json();
  assert.equal(analysis.analysis.windows[0].label, "半年");
  assert.deepEqual(await (await worker.fetch(req("/api/analysis", "GET"), { KV: { get: async () => null } })).json(),
    { ok: false, analysis: null }, "尚無分析資料");
  const liveState = await (await worker.fetch(req("/api/state", "GET"), env)).json();
  assert.equal(liveState.analysis, undefined, "live 不夾帶 analysis");
  // KV 額度：同狀態重推不寫不 list（索引取代 list、unchanged 跳過）
  const opsBefore = { ...kvOps };
  const again = await (await worker.fetch(new Request("https://x/api/collector/state", {
    method: "POST", headers: { Authorization: "Bearer " + COLLECTOR,
      "Content-Type": "application/json" },
    body: JSON.stringify(gzState),
  }), env)).json();
  assert.equal(again.unchanged, true, "同狀態應 unchanged");
  assert.equal(kvOps.put, opsBefore.put, "unchanged 不得寫 KV");
  assert.equal(kvOps.list, opsBefore.list, "派送不得再 list（用索引）");
  // 新期推送：只寫 state（analysis 相同不重寫）、不 list
  const ops2 = { ...kvOps };
  const gzState2 = { ...gzState, periods: { oregon: "10" } };
  await worker.fetch(new Request("https://x/api/collector/state", {
    method: "POST", headers: { Authorization: "Bearer " + COLLECTOR,
      "Content-Type": "application/json" },
    body: JSON.stringify(gzState2),
  }), env);
  assert.equal(kvOps.list, ops2.list, "新期派送不 list");
  assert.ok(kvOps.put - ops2.put <= 2, "新期寫入應 ≤2（state＋至多一 profile）");
  // 健康檢查端點
  const health = await (await worker.fetch(req("/api/health-check", "GET"), env)).json();
  assert.ok(health.pass >= 5 && health.checks.some(c => c.id === "classify"));
  // 單一來源停更 >30 分鐘：健康檢查該彩種 warn（不是 pass 掩蓋）
  await worker.fetch(new Request("https://x/api/collector/state", {
    method: "POST", headers: { Authorization: "Bearer " + COLLECTOR,
      "Content-Type": "application/json" },
    body: JSON.stringify({ ...gzState2, updated_at: new Date().toISOString(),
      latest: { greece: { period: "1", time: String(Date.now() - 3600e3),
        numbers: Array.from({ length: 20 }, (_, i) => i + 1), super: 1 } } }),
  }), env);
  const health2 = await (await worker.fetch(req("/api/health-check", "GET"), env)).json();
  const greeceCheck = health2.checks.find(c => c.id === "data-greece");
  assert.equal(greeceCheck.status, "warn", "停更彩種應 warn");
  assert.ok(greeceCheck.detail.includes("停更"), "停更分鐘數應揭露");
  // 斯洛伐克跨日停更：期號中歐時間 2 天前，分鐘數不可只算當日時鐘
  const skPeriod = (() => { const d = new Date(Date.now() - 2 * 86400e3 + 3600e3);
    const p = n => String(n).padStart(2, "0");
    return "" + d.getUTCFullYear() + p(d.getUTCMonth() + 1) + p(d.getUTCDate()) +
      p(d.getUTCHours()) + p(d.getUTCMinutes()); })();
  await worker.fetch(new Request("https://x/api/collector/state", {
    method: "POST", headers: { Authorization: "Bearer " + COLLECTOR,
      "Content-Type": "application/json" },
    body: JSON.stringify({ ...gzState2, updated_at: new Date().toISOString(),
      latest: { slovakia: { period: skPeriod, time: "04:54",
        numbers: Array.from({ length: 20 }, (_, i) => i + 1), super: null } } }),
  }), env);
  const health3 = await (await worker.fetch(req("/api/health-check", "GET"), env)).json();
  const skCheck = health3.checks.find(c => c.id === "data-slovakia");
  assert.equal(skCheck.status, "warn", "斯洛伐克停更應 warn");
  const skMin = Number((skCheck.detail.match(/停更約 (\d+) 分鐘/) || [])[1]);
  assert.ok(skMin > 2800 && skMin < 2950, "跨日停更分鐘應約 2880，實得 " + skMin);
  // inapp 測試 + 紀錄
  const inappTest = await worker.fetch(req("/api/me/test", "POST", a.code,
    { channel: "inapp" }), env);
  assert.equal(inappTest.status, 200);
  const aAfter = await (await worker.fetch(req("/api/me", "GET", a.code), env)).json();
  assert.ok(aAfter.profile.deliveries.length >= 1, "站內紀錄應有測試/通知");
  assert.equal(aAfter.profile.deliveries[0].mode, "站內測試");
  assert.equal(aAfter.profile.deliveries[0].results.inapp, "recorded");
  assert.equal(aAfter.profile.channels.inapp.enabled, true);
  // ---- PWA manifest / SW / icon ----
  const manifest = await (await worker.fetch(req("/manifest.webmanifest", "GET"), env)).json();
  assert.equal(manifest.display, "standalone");
  assert.ok(manifest.icons.length >= 2 && manifest.name.includes("彩球"));
  const sw = await (await worker.fetch(req("/sw.js", "GET"), env)).text();
  assert.ok(sw.includes("showNotification") && sw.includes("notificationclick"));
  assert.ok(sw.includes("renotify: true") && sw.includes("pushsubscriptionchange") && sw.includes("sw-version: 2"), "SW 應 renotify+自動重訂");
  const icon = await worker.fetch(req("/icon-192.png", "GET"), env);
  assert.equal(icon.status, 200);
  assert.equal(icon.headers.get("Content-Type"), "image/png");
  // ---- Web Push：VAPID 設定需 collector 認證、訂閱綁個人碼、測試發送 ----
  const vapidKeys = await crypto.subtle.generateKey(
    { name: "ECDSA", namedCurve: "P-256" }, true, ["sign", "verify"]);
  const vapidPub = b64urlEncode(await crypto.subtle.exportKey("raw", vapidKeys.publicKey));
  const vapidPriv = await crypto.subtle.exportKey("jwk", vapidKeys.privateKey);
  assert.equal((await worker.fetch(req("/api/collector/vapid", "POST", null,
    { publicKey: vapidPub, privateJwk: vapidPriv }), env)).status, 401);
  const setVapid = await worker.fetch(new Request("https://x/api/collector/vapid", {
    method: "POST", headers: { Authorization: "Bearer " + COLLECTOR,
      "Content-Type": "application/json" },
    body: JSON.stringify({ publicKey: vapidPub, privateJwk: vapidPriv }) }), env);
  assert.equal(setVapid.status, 200);
  const pubRes = await (await worker.fetch(req("/api/push/vapid-public", "GET"), env)).json();
  assert.equal(pubRes.publicKey, vapidPub);
  const recv = await crypto.subtle.generateKey(
    { name: "ECDH", namedCurve: "P-256" }, true, ["deriveBits"]);
  const recvPub = b64urlEncode(await crypto.subtle.exportKey("raw", recv.publicKey));
  const authSecret = crypto.getRandomValues(new Uint8Array(16));
  const subscription = { endpoint: "https://push.example.com/sub/abc",
    keys: { p256dh: recvPub, auth: b64urlEncode(authSecret) } };
  // 加密往返：用接收端私鑰解回 payload
  const encBody = await encryptPushPayload(subscription,
    JSON.stringify({ title: "t", body: "hello" }));
  {
    const salt = encBody.slice(0, 16), idLen = encBody[20];
    const senderPub = encBody.slice(21, 21 + idLen), cipher = encBody.slice(21 + idLen);
    const senderKey = await crypto.subtle.importKey("raw", senderPub,
      { name: "ECDH", namedCurve: "P-256" }, false, []);
    const shared = new Uint8Array(await crypto.subtle.deriveBits(
      { name: "ECDH", public: senderKey }, recv.privateKey, 256));
    const hkdf = async (ikm, salt2, info, len) => {
      const k = await crypto.subtle.importKey("raw", ikm, "HKDF", false, ["deriveBits"]);
      return new Uint8Array(await crypto.subtle.deriveBits(
        { name: "HKDF", hash: "SHA-256", salt: salt2,
          info: typeof info === "string" ? new TextEncoder().encode(info) : info }, k, len * 8));
    };
    const info = new Uint8Array([...new TextEncoder().encode("WebPush: info\0"),
      ...b64urlDecode(recvPub), ...senderPub]);
    const ikm = await hkdf(shared, authSecret, info, 32);
    const cek = await hkdf(ikm, salt, "Content-Encoding: aes128gcm\0", 16);
    const nonce = await hkdf(ikm, salt, "Content-Encoding: nonce\0", 12);
    const aesKey = await crypto.subtle.importKey("raw", cek, "AES-GCM", false, ["decrypt"]);
    const plain = new Uint8Array(await crypto.subtle.decrypt(
      { name: "AES-GCM", iv: nonce }, aesKey, cipher));
    assert.equal(new TextDecoder().decode(plain.slice(0, -1)),
      JSON.stringify({ title: "t", body: "hello" }));
    assert.equal(plain[plain.length - 1], 2);
  }
  const c = await (await worker.fetch(req("/api/me/create", "POST", null, {}), env)).json();
  assert.equal((await worker.fetch(req("/api/me/push", "POST", c.code,
    { subscription: { endpoint: "http://bad", keys: {} } }), env)).status, 400);
  const subRes = await worker.fetch(req("/api/me/push", "POST", c.code, { subscription }), env);
  assert.equal(subRes.status, 200);
  assert.equal((await subRes.json()).pushSubs, 1);
  const beforePush = sent.length;
  const pushTest = await worker.fetch(req("/api/me/test", "POST", c.code,
    { channel: "inapp" }), env);
  const pushTestBody = await pushTest.json();
  assert.equal(pushTest.status, 200);
  assert.equal(pushTestBody.push.sent, 1, "站內測試應發 Web Push");
  assert.equal(pushTestBody.push.devices[0].ok, true, "逐裝置狀態應回報");
  assert.ok(!JSON.stringify(pushTestBody.push.devices).includes("push.example.com"), "診斷不得洩 endpoint");
  const diag = await (await worker.fetch(new Request("https://x/api/collector/push-diag", {
    method: "POST", headers: { Authorization: "Bearer " + COLLECTOR } }), env)).json();
  assert.ok(diag.profiles.some(p => p.pushSubs.length === 1 && p.lastPush?.sent === 1), "push-diag 應看到綁定與上次送出");
  assert.ok(!JSON.stringify(diag).includes("push.example.com"), "push-diag 不得洩 endpoint");
  assert.equal((await worker.fetch(req("/api/collector/push-diag", "POST", null, {}), env)).status, 401);
  assert.ok(sent.slice(beforePush).some(x => x.url === subscription.endpoint));
  const unsub = await worker.fetch(req("/api/me/push", "DELETE", c.code,
    { endpoint: subscription.endpoint }), env);
  assert.equal((await unsub.json()).pushSubs, 0);
} finally {
  globalThis.fetch = realFetch;
}
console.log("PUBLIC WORKER TESTS PASS (TG + personal)");

// episode 編解碼 + 模擬已知案例（圖表資料形狀）
assert.deepEqual(decodeEpisodes("012"), [
  { losses: 0, end: "w" }, { losses: 0, end: "t" }, { losses: 0, end: "o" }]);
const simKnown = simulateEpisodes([{ losses: 6, end: "w" }], 100, 10000, 1.95, 6);
assert.equal(simKnown.busts, 1); assert.equal(simKnown.pnl, -6300);
console.log("EXTRA TESTS PASS (threshold 3-12, strategy, inapp, gzip, health)");

// ---- D1 資料層 shim：KV 回退回填、墓碑防復活、TTL、list 合併 ----
{
  const { _storeForTest } = await import("../worker.js");
  const rows = new Map();
  const DB = { prepare(sql) { let args = []; return {
    bind(...a) { args = a; return this; },
    async run() {
      if (sql.startsWith("CREATE")) return {};
      if (sql.includes("INSERT OR IGNORE")) { if (!rows.has(args[0])) rows.set(args[0], { v: args[1], exp: null }); }
      else if (sql.includes("VALUES (?, '', -1)")) rows.set(args[0], { v: "", exp: -1 });
      else rows.set(args[0], { v: args[1], exp: args[2] });
      return {};
    },
    async first() { const r = rows.get(args[0]); return r ? { v: r.v, exp: r.exp } : null; },
    async all() { const pre = args[0].replace(/%$/, "");
      return { results: [...rows.entries()].filter(([k]) => k.startsWith(pre))
        .map(([k, r]) => ({ k, exp: r.exp })) }; },
  }; } };
  const kvData = new Map([["me:old", JSON.stringify({ settings: { threshold: 7 } })],
                          ["state", JSON.stringify({ periods: {} })]]);
  const KV2 = { async get(k) { return kvData.get(k) ?? null; },
    async list({ prefix }) { return { keys: [...kvData.keys()].filter(k => k.startsWith(prefix)).map(name => ({ name })) }; } };
  const st = _storeForTest({ DB, KV: KV2 });
  assert.equal((await st.get("me:old", "json")).settings.threshold, 7, "KV 舊訂閱回退讀取");
  assert.ok(rows.has("me:old"), "回退後回填 D1");
  await st.put("me:new", JSON.stringify({ a: 1 }));
  assert.equal((await st.get("me:new", "json")).a, 1);
  await st.delete("me:old");
  assert.equal(await st.get("me:old", "json"), null, "墓碑防 KV 復活");
  await st.put("tmp", "x", { expirationTtl: -10 });
  assert.equal(await st.get("tmp"), null, "TTL 過期回 null");
  assert.equal(await _storeForTest({ DB }).get("no-kv"), null, "只綁 D1 也能讀");
  const names = (await st.list({ prefix: "me:" })).keys.map(k => k.name);
  assert.deepEqual(names, ["me:new"], "list 合併且排除墓碑");
  console.log("D1 STORE TESTS PASS");
}

// ---- 倒數刷新 + 時間欄轉台北（2026-12-24 即時性）----
{
  const page = await (await worker.fetch(req("/"), env)).text();
  assert.ok(page.includes("function scheduleRefresh()"), "倒數刷新排程存在");
  assert.ok(page.includes("visibilitychange"), "hidden 暫停/回前景刷新");
  assert.ok(!page.includes("parts[0] + 4"), "斯洛伐克 time 已是台北，不可再 +4h");
  assert.ok(page.includes("開獎後即時刷新"), "頁首文案更新");
  const stRes = await worker.fetch(req("/api/state"), env);
  assert.equal(stRes.headers.get("Cache-Control"), "public, max-age=5",
    "state 快取 5 秒配合短刷");
  // PAGE 是模板字串：正規式少跳脫一層會變成 /^(d{1,2})…/ 靜默失效（倒數曾因此算錯）
  const js = page.split("<script>")[1].split("</" + "script>")[0];
  assert.ok(js.includes("/^(\\d{2}):(\\d{2})$/"), "開獎時刻正規式跳脫正確");
  assert.ok(!/[/(^]d\{\d/.test(js), "client 不得有掉了反斜線的 \\d");
  assert.ok(js.includes("s.name.replace(/^.*\\s/"), "監測卡名稱去遊戲名正規式");
  // 倒數：台灣 09:30 開、每 5 分鐘 → 09:36:16 時剩 03:44
  const realNow = Date.now;
  try {
    Date.now = () => Date.UTC(2026, 11, 24, 1, 36, 16);
    const grab = (from, to) => js.slice(js.indexOf(from), js.indexOf(to));
    const times = { taiwan: "09:30", slovakia: "08:55", midnight: "23:58" };
    const S = { updated_at: "2026-12-24T09:34:59+08:00" };
    const { countdownSec, nextRefreshMs } = new Function("S", "GAMES", "latestOf",
      grab("function lastDrawMs", "const fmtCountdown") +
      grab("const waits", "function scheduleRefresh") +
      "return { countdownSec, nextRefreshMs };")(
      S,
      ["taiwan", "slovakia", "canada_w"].map(id => ({ id, intervalMin: id === "slovakia" ? 2 : 5 })),
      id => ({ time: times[id] || "" }));
    assert.equal(countdownSec({ id: "taiwan", intervalMin: 5 }), 224);
    assert.equal(countdownSec({ id: "midnight", intervalMin: 5 }), 104, "跨日往回推一天");
    assert.equal(countdownSec({ id: "canada_w", intervalMin: 5 }), 223, "無時間欄用更新時刻估");
    // 09:35 那期還沒進來：先 5 秒、再 10 秒短刷，最多 8 次後回 60 秒；停開（斯洛伐克）不驅動
    assert.deepEqual(Array.from({ length: 9 }, nextRefreshMs),
      [5000, 5000, 10000, 10000, 10000, 10000, 10000, 10000, 60000]);
    times.taiwan = "09:35";                      // 刷到新期：停短刷
    S.updated_at = "2026-12-24T09:36:10+08:00"; // 這期開獎後 70 秒才上線
    assert.equal(nextRefreshMs(), 60000);
    Date.now = () => Date.UTC(2026, 11, 24, 1, 40, 30);
    assert.equal(nextRefreshMs(), 42000, "下一期照上次延遲 70 秒＋2 秒，09:41:12 才開始刷");
  } finally { Date.now = realNow; }
  // ETag：沒改版回 304、不送內容
  const first = await worker.fetch(req("/"), env), tag = first.headers.get("ETag");
  const cached = await worker.fetch(new Request("https://x/",
    { headers: { "If-None-Match": "W/" + tag } }), env);
  assert.equal(cached.status, 304);
  assert.equal(await cached.text(), "");
  // /api/state ETag：沒新期回 304、bot_username 仍注入
  const st1 = await worker.fetch(req("/api/state"), env);
  const stTag = st1.headers.get("ETag");
  assert.ok(stTag, "state 有 ETag");
  assert.ok("bot_username" in await st1.json(), "state 帶 bot_username");
  const st2 = await worker.fetch(new Request("https://x/api/state",
    { headers: { "If-None-Match": stTag } }), env);
  assert.equal(st2.status, 304, "state 沒變回 304");
  console.log("COUNTDOWN REFRESH TESTS PASS");
}

// ---- 即時派送：同時送、逐管道補送、LINE 省則數（2026-12-24）----
{
  const realFetch = globalThis.fetch, realTimeout = AbortSignal.timeout;
  AbortSignal.timeout = () => realTimeout.call(AbortSignal, 150); // 測試不等真的 8 秒
  const TOKEN = "dispatch-token-" + "d".repeat(24);
  const HASH = Buffer.from(await crypto.subtle.digest("SHA-256", new TextEncoder().encode(TOKEN))).toString("hex");
  const vk = await crypto.subtle.generateKey({ name: "ECDSA", namedCurve: "P-256" }, true, ["sign", "verify"]);
  const vapid = { publicKey: b64urlEncode(await crypto.subtle.exportKey("raw", vk.publicKey)),
    privateJwk: await crypto.subtle.exportKey("jwk", vk.privateKey) };
  const rk = await crypto.subtle.generateKey({ name: "ECDH", namedCurve: "P-256" }, true, ["deriveBits"]);
  const phoneSub = { endpoint: "https://push.example.com/p1", keys: {
    p256dh: b64urlEncode(await crypto.subtle.exportKey("raw", rk.publicKey)),
    auth: b64urlEncode(new Uint8Array(16)) } };
  const LINE = { enabled: true, userId: "U" + "a".repeat(32), token: "t".repeat(30) };
  const DISCORD = { enabled: true, webhook };
  const TG = { enabled: true, chatId: "9", botToken: "1:" + "x".repeat(32) };
  const st = (oregon, taiwan, same = 7) => ({ updated_at: "t" + oregon + taiwan, periods: { oregon, taiwan }, streams: {
    "oregon.sum.size": { name: "Oregon", same, alt: 1, last: "大" },
    "taiwan.sum.size": { name: "台灣", same: 1, alt: 1, last: "小" } } });
  // 建一個環境：handler 依主機決定回應，calls 記錄每次對外呼叫
  function setup(profile, handler) {
    const kv = new Map([["collector:token_hash", HASH], ["push:vapid", JSON.stringify(vapid)],
      ["idx:me", '["me:u"]'], ["idx:sub", "[]"], ["state", JSON.stringify(st("1", "1", 6))],
      ["me:u", JSON.stringify({ sentKeys: [], sentByChannel: {}, deliveries: [], count: 0,
        createdAt: "2026-12-24T16:00:00+08:00", ...profile,
        settings: { enabled: true, ...profile.settings } })]]);
    const env = { KV: { get: async (k, t) => { const v = kv.get(k) ?? null; return v && t === "json" ? JSON.parse(v) : v; },
      put: async (k, v) => { kv.set(k, v); }, delete: async k => { kv.delete(k); }, list: async () => ({ keys: [] }) } };
    const calls = [];
    globalThis.fetch = async (url, o = {}) => {
      const u = String(url), host = new URL(u).host.replace(/^api\.|\.(com|me|org)$/g, "").split(".")[0];
      const call = { host, url: u, start: performance.now(), id: o.headers?.["X-Line-Retry-Key"] };
      calls.push(call);
      const [status, body, wait = 0, headers] = handler(host, calls.filter(c => c.host === host).length, u) || [200, { ok: true }];
      await new Promise((res, rej) => { const t = setTimeout(res, wait);
        o.signal?.addEventListener("abort", () => { clearTimeout(t); rej(o.signal.reason); }); });
      return new Response(JSON.stringify(body ?? {}), { status, headers });
    };
    const push = async (state, ctx) => (await worker.fetch(new Request("https://x/api/collector/state", { method: "POST",
      headers: { Authorization: "Bearer " + TOKEN }, body: JSON.stringify(state) }), env, ctx)).json();
    const prof = () => kv.has("me:u") ? JSON.parse(kv.get("me:u")) : null;
    const retryDue = () => { const p = prof(); if (p?.retry)
      for (const r of Object.values(p.retry)) r.nextAttemptAt = 0;
      if (p) kv.set("me:u", JSON.stringify(p)); };
    const count = h => calls.filter(c => c.host === h).length;
    return { kv, env, calls, push, prof, count, retryDue };
  }
  try {
    const all = { inapp: { enabled: true }, discord: DISCORD, line: LINE, telegram: TG };
    // 1. Discord 暫時失敗：只補送 Discord，其他管道不重送、次數不重算、紀錄更新
    let down = true;
    let t = setup({ channels: all }, h => h === "discord" && down ? [500, {}] : null);
    await t.push(st("2", "1"));
    assert.deepEqual([t.count("discord"), t.count("line"), t.count("telegram")], [2, 1, 1], "失敗馬上補一次");
    assert.equal(t.prof().deliveries[0].results.discord, "failed");
    assert.deepEqual(t.prof().retry.discord.keys, ["oregon.sum.size|連續一樣|2"]);
    // 退避未到期：collector 再推也不重打 Discord
    assert.ok(t.prof().retry.discord.nextAttemptAt > Date.now(), "補送排程退避 1 分鐘");
    await t.push(st("2", "2"));
    assert.equal(t.count("discord"), 2, "退避期內不補送");
    assert.ok(t.prof().retry.discord, "退避中補送保留不遺失");
    down = false; t.retryDue();
    await t.push(st("2", "2")); // 台灣開新期，Oregon 那次命中仍成立
    assert.deepEqual([t.count("discord"), t.count("line"), t.count("telegram")], [3, 1, 1], "只補送失敗的管道");
    assert.equal(t.prof().deliveries.length, 1);
    assert.equal(t.prof().deliveries[0].results.discord, "sent");
    assert.equal(t.prof().count, 1);
    assert.equal(t.prof().retry, undefined);
    await t.push(st("2", "3"));
    assert.equal(t.calls.length, 5, "補送成功後不再送");
    // 2. 連續已中斷/進下一期：仍補送舊命中（2026-12-24 漏發修復，不再丟棄）
    down = true;
    t = setup({ channels: { discord: DISCORD } }, h => h === "discord" && down ? [500, {}] : null);
    await t.push(st("2", "1")); const n = t.calls.length;
    down = false; t.retryDue();
    await t.push(st("3", "1", 1));
    assert.equal(t.calls.length, n + 1, "中斷後仍補送");
    assert.equal(t.prof().retry, undefined);
    assert.equal(t.prof().deliveries[0].results.discord, "sent");
    // 2b. 資料沒變的 collector 推送也要補 retry（心跳觸發）
    down = true;
    t = setup({ channels: { discord: DISCORD } }, h => h === "discord" && down ? [500, {}] : null);
    await t.push(st("2", "1")); const n2 = t.calls.length;
    down = false; t.retryDue();
    const hb = await t.push(st("2", "1")); // 同 state = unchanged
    assert.equal(hb.unchanged, true);
    assert.equal(t.calls.length, n2 + 1, "unchanged 心跳補送 retry");
    assert.equal(t.prof().retry, undefined);
    // 3. 上線前的歷史（無 retry 欄位）不重送
    t = setup({ channels: all, sentKeys: ["oregon.sum.size|連續一樣|2"] }, () => null);
    await t.push(st("2", "1")); assert.equal(t.calls.length, 0, "歷史通知不重送");
    // 4. 永久錯誤（Webhook 已刪、LINE 月額度用完）不補送
    t = setup({ channels: { discord: DISCORD, line: LINE } }, h => h === "discord" ? [404, {}]
      : [429, { message: "You have reached your monthly limit." }]);
    await t.push(st("2", "1")); await t.push(st("2", "2"));
    assert.deepEqual([t.count("discord"), t.count("line")], [1, 1]);
    assert.equal(t.prof().channels.line.status.error, "line_monthly_limit");
    assert.equal(t.prof().retry, undefined);
    // 5. 同時送：慢的（逾時）Discord 不拖住 LINE／Telegram
    t = setup({ channels: all }, h => h === "discord" ? [200, {}, 5000] : null);
    await t.push(st("2", "1"));
    const start = h => t.calls.find(c => c.host === h).start;
    assert.ok(Math.max(start("line"), start("telegram")) - start("discord") < 100, "管道同時開始");
    assert.equal(t.prof().channels.discord.status.error, "discord_timeout");
    assert.equal(t.count("discord"), 1, "逾時留到下次推送再補");
    assert.ok(t.prof().retry.discord);
    // 6. LINE 重送沿用同一把 key；409 = 先前已收下
    t = setup({ channels: { line: LINE } }, (h, i) => i <= 2 ? [500, {}] : [409, { message: "The retry key is already accepted." }]);
    await t.push(st("2", "1")); t.retryDue(); await t.push(st("2", "2"));
    assert.equal(new Set(t.calls.map(c => c.id)).size, 1);
    assert.match(t.calls[0].id, /^[0-9a-f-]{36}$/);
    assert.equal(t.prof().channels.line.status.ok, true);
    // 7. 省 LINE：手機推播送出就不送 LINE；推播失敗、沒裝置、沒開省則數都照送
    const line = { inapp: { enabled: true }, line: LINE };
    t = setup({ settings: { lineBackup: true }, channels: line, pushSubs: [phoneSub] }, () => null);
    await t.push(st("2", "1"));
    assert.deepEqual([t.count("push"), t.count("line")], [1, 0]);
    assert.equal(t.prof().deliveries[0].results.line, "saved");
    t = setup({ settings: { lineBackup: true }, channels: line, pushSubs: [phoneSub] }, h => h === "push" ? [503, {}] : null);
    await t.push(st("2", "1"));
    assert.deepEqual([t.count("push"), t.count("line")], [2, 1], "推播沒送出由 LINE 補上");
    t = setup({ settings: { lineBackup: true }, channels: line }, () => null);
    await t.push(st("2", "1")); assert.equal(t.count("line"), 1, "沒開手機推播照送 LINE");
    t = setup({ channels: line, pushSubs: [phoneSub] }, () => null);
    await t.push(st("2", "1")); assert.deepEqual([t.count("push"), t.count("line")], [1, 1], "預設每次都送");
    // 8. 送出途中改設定不被蓋掉；取消訂閱不復活
    t = setup({ channels: { discord: DISCORD } }, () => { const p = t.prof(); p.settings.threshold = 9;
      t.kv.set("me:u", JSON.stringify(p)); return null; });
    await t.push(st("2", "1"));
    assert.equal(t.prof().settings.threshold, 9); assert.equal(t.prof().deliveries.length, 1);
    t = setup({ channels: { discord: DISCORD } }, () => { t.kv.delete("me:u"); return null; });
    await t.push(st("2", "1")); assert.equal(t.prof(), null);
    // 9. 推送端斷線也送完
    t = setup({ channels: { discord: DISCORD } }, () => null);
    let waited = 0; await t.push(st("2", "1"), { waitUntil: () => { waited++; } });
    assert.equal(waited, 1);
    // 10. LINE 則數只回官方數字
    const quota = async handler => { const code = "k" + "1".repeat(32);
      const q = setup({}, handler);
      const key = "me:" + Buffer.from(await crypto.subtle.digest("SHA-256", new TextEncoder().encode(code))).toString("hex");
      q.kv.set(key, JSON.stringify({ settings: {}, channels: { line: LINE } }));
      return (await worker.fetch(new Request("https://x/api/me/line-quota", { headers: { "X-Personal-Code": code } }), q.env)).json(); };
    let q = await quota((h, i, u) => [200, u.endsWith("consumption") ? { totalUsage: 87 } : { type: "limited", value: 200 }]);
    assert.deepEqual([q.ok, q.limit, q.used], [true, 200, 87]);
    q = await quota((h, i, u) => [200, u.endsWith("consumption") ? { totalUsage: 5 } : { type: "none" }]);
    assert.deepEqual([q.ok, q.limit], [true, null]);
    assert.equal((await quota(() => [401, {}])).ok, false);
    assert.equal((await quota(() => [200, {}])).ok, false, "缺欄位不推估");
  } finally { globalThis.fetch = realFetch; AbortSignal.timeout = realTimeout; }
  console.log("DISPATCH TESTS PASS");
}

// 精簡通知文案（2026-12-24）：一行看完、警語最短一句、無長串/來源/空間字樣
const fh = formatHits([
  { name: "Oregon Keno 總和大小", mode: "策略訊號", strategy: true, length: 9,
    last: "小", hand: 3, cap: 6, betUnits: 4, direction: "大", period: "3771985" },
  { name: "Oregon Keno BullsEye單雙", mode: "連續交替", length: 7, last: "雙", period: "3771985" },
]);
assert.equal(fh.split("\n")[0],
  "🎱 Oregon Keno 總和大小｜連小 9期・策略第3/6手，注碼4單位，買大（期別3771985）");
assert.equal(fh.split("\n")[1],
  "🎱 Oregon Keno BullsEye單雙｜交替 7期，最新雙（期別3771985）");
assert.equal(fh.split("\n")[2], "僅統計，不提供下注建議。");
assert.ok(!/最近值|monitor\.py|空間|streak 通知/.test(fh));
assert.ok(formatHitLine({ name: "希臘基諾彩 總和大小", mode: "連續一樣",
  length: 7, last: "大", period: "1" }).length <= 60);
console.log("formatHits concise PASS");

// 一次性公告 + 瀏覽人數（2026-12-24）
{
  const { announceHit, ANNOUNCE, handleView } = await import("../worker.js");
  const old = { settings: { enabled: true }, sentKeys: [], createdAt: "2026-12-24T10:00:00+08:00" };
  assert.equal(announceHit(old).key, ANNOUNCE.key);
  assert.equal(announceHit({ ...old, sentKeys: [ANNOUNCE.key] }), null, "只發一次");
  assert.equal(announceHit({ ...old, createdAt: "2026-12-24T16:00:00+08:00" }), null, "公告後新訂閱不發");
  assert.equal(announceHit({ ...old, settings: { enabled: false } }), null);
  assert.ok(!/https?:/.test(formatHits([announceHit(old)])), "公告不附連結");
  const kv = new Map();
  const env = { KV: { get: async k => kv.get(k) ?? null,
    put: async (k, v) => { kv.set(k, v); }, delete: async k => { kv.delete(k); },
    list: async () => ({ keys: [] }) } };
  const post = vid => handleView(new Request("https://x/api/view", { method: "POST",
    headers: { "Content-Type": "application/json" }, body: JSON.stringify({ vid }) }), env)
    .then(r => r.json());
  assert.deepEqual([(await post("device-aaaa")).today, (await post("device-aaaa")).total], [1, 1], "同裝置去重");
  const v2 = await post("device-bbbb");
  assert.deepEqual([v2.today, v2.total], [2, 2]);
  const bad = await handleView(new Request("https://x/api/view", { method: "POST",
    body: JSON.stringify({ vid: "x" }) }), env);
  assert.equal(bad.status, 400);
  console.log("ANNOUNCE+VIEW TESTS PASS");
}

// 瀏覽人數每日上限、Telegram 入口要密鑰（2026-12-26），用真的 SQLite 模擬 D1
{
  const { handleView, VIEW_DAILY_CAP, _storeForTest, default: worker } = await import("../worker.js?limits");
  const { DatabaseSync } = await import("node:sqlite");
  const sql = new DatabaseSync(":memory:");
  let writes = 0;
  const prepare = (q, args = []) => ({
    bind: (...a) => prepare(q, a),
    first: async () => { const x = sql.prepare(q).all(...args)[0] ?? null; if (x && /^INSERT/.test(q)) writes++; return x; },
    all: async () => ({ results: sql.prepare(q).all(...args) }),
    run: async () => { if (/^INSERT/.test(q)) writes++; return sql.prepare(q).run(...args); },
  });
  const env = { DB: { prepare } };
  const view = vid => handleView(new Request("https://x/api/view", { method: "POST",
    headers: { "Content-Type": "application/json" }, body: JSON.stringify({ vid }) }), env).then(r => r.json());
  assert.deepEqual([(await view("device-0000")).today, (await view("device-0000")).total], [1, 1]);
  await Promise.all(Array.from({ length: 50 }, (_, i) => view("burst-dev-" + i)));
  assert.equal((await view("device-0000")).today, 51, "同時開也不會少算");
  const { date } = await view("device-0000");
  await _storeForTest(env).put("views:day:" + date, String(VIEW_DAILY_CAP - 5), { expirationTtl: 172800 });
  const total = (await view("device-0000")).total;
  await Promise.all(Array.from({ length: 40 }, (_, i) => view("over-cap-" + i)));
  const end = await view("device-0000");
  assert.deepEqual([end.today, end.total], [VIEW_DAILY_CAP, total + 5], "同時湧入也停在上限");
  writes = 0;
  for (let i = 0; i < 100; i++) assert.equal((await view("later-dev-" + i)).ok, true);
  assert.equal(writes, 0, "到上限後只讀不寫");

  const tg = (secret, e) => worker.fetch(new Request("https://x/tg/webhook", { method: "POST",
    headers: { "Content-Type": "application/json", ...(secret ? { "X-Telegram-Bot-Api-Secret-Token": secret } : {}) },
    body: JSON.stringify({ message: { chat: { id: 1 }, text: "/unknown" } }) }), { ...env, ...e }).then(r => r.status);
  const f = globalThis.fetch; globalThis.fetch = async () => new Response('{"ok":true}');
  try {
    assert.equal(await tg(null, {}), 401);
    assert.equal(await tg("anything", { TG_BOT_TOKEN: "t" }), 401, "沒設密鑰一律拒收");
    assert.equal(await tg(null, { TG_BOT_TOKEN: "t", TG_WEBHOOK_SECRET: "s1" }), 401);
    assert.equal(await tg("s2", { TG_BOT_TOKEN: "t", TG_WEBHOOK_SECRET: "s1" }), 401);
    assert.equal(await tg("s1", { TG_BOT_TOKEN: "t", TG_WEBHOOK_SECRET: "s1" }), 200);
  } finally { globalThis.fetch = f; }
  console.log("VIEW CAP + TG SECRET TESTS PASS");
}
