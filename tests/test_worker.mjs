import assert from "node:assert";
import worker, { normalizeSettings, evaluateSubscriber, parseCommand,
  normalizePersonal, evaluatePersonal, mergeChannels, publicProfile,
  channelConfigured, decodeEpisodes, simulateEpisodes,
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
    page.includes("ensureProfile") && page.includes("進階：換手機備份"),
    "公開版無帳號入口：自動裝置身分、備份藏進階");
  assert.ok(!page.includes("localStorage.removeItem(codeKey);\n    startMsg"),
    "loadMe 不得因讀不到就清掉本機裝置身分");
  assert.ok(page.includes("notify-records") && page.includes("scrollIntoView"),
    "站內測試後須捲到紀錄區讓使用者當下確認");
  assert.ok(!page.includes("sp6688"), "無投注站連結");
  // client script 語法防回歸（PAGE 模板跳脫錯誤曾致整頁空白）
  const clientScript = page.split("<script>")[1].split("</" + "script>")[0];
  assert.doesNotThrow(() => new Function(clientScript), "client script 語法");
  for (const block of ["即時監控", "統計", "分析", "通知設定", "健康檢查",
      "策略訊號", "5 遊戲最新期號", "監測卡", "當日統計", "數據能提供多久",
      "連幾期，下一期反轉率", "策略回測", "模擬下單計算", "資金曲線",
      "彩球顯示／通知選擇", "我的通知紀錄", "判定與來源", "警語聲明與著作財產權"])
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
  assert.ok(page.includes("parts[0] + 4"), "斯洛伐克時間 +4h 轉台北");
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
    // 09:35 那期還沒進來：5 秒短刷最多 6 次，之後回 60 秒；停開（斯洛伐克）不驅動
    assert.deepEqual(Array.from({ length: 7 }, nextRefreshMs),
      [5000, 5000, 5000, 5000, 5000, 5000, 60000]);
    times.taiwan = "09:35";                      // 刷到新期：停短刷
    S.updated_at = "2026-12-24T09:36:10+08:00"; // 這期開獎後 70 秒才上線
    assert.equal(nextRefreshMs(), 60000);
    Date.now = () => Date.UTC(2026, 11, 24, 1, 40, 30);
    assert.equal(nextRefreshMs(), 40000, "下一期照上次延遲 70 秒，09:41:10 才開始刷");
  } finally { Date.now = realNow; }
  // ETag：沒改版回 304、不送內容
  const first = await worker.fetch(req("/"), env), tag = first.headers.get("ETag");
  const cached = await worker.fetch(new Request("https://x/",
    { headers: { "If-None-Match": "W/" + tag } }), env);
  assert.equal(cached.status, 304);
  assert.equal(await cached.text(), "");
  console.log("COUNTDOWN REFRESH TESTS PASS");
}
