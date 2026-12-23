import assert from "node:assert";
import worker, { normalizeSettings, evaluateSubscriber, parseCommand,
  normalizePersonal, evaluatePersonal, mergeChannels, publicProfile,
  channelConfigured } from "../worker.js";

// ---- 第一階段 TG 訂閱（行為不變）----
assert.equal(normalizeSettings({ threshold: 5 }).threshold, 7);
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
assert.equal(parseCommand("/threshold 5").type, "error");
assert.deepEqual(parseCommand("/threshold 8"), { type: "set", patch: { threshold: 8 } });
assert.equal(parseCommand("/start").type, "start");
assert.equal(parseCommand("/stop").type, "stop");

// ---- 個人版設定 ----
assert.equal(normalizePersonal({}).threshold, 7);           // 預設連7
assert.equal(normalizePersonal({ threshold: 3 }).threshold, 7); // 下限連7
assert.equal(normalizePersonal({}).continueNotify, true);
assert.deepEqual(normalizePersonal({ streams: ["oregon.sum.size", "bogus"] }).streams,
  ["oregon.sum.size"]);                                      // 非法種別濾掉
assert.equal(normalizePersonal({ streams: null }).streams, null);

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
assert.equal(hits.filter(h => h.strategy).length, 1);             // 策略只在剛好連7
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
const KV = {
  async get(k, type) { const v = store.get(k); return v == null ? null : (type === "json" ? JSON.parse(v) : v); },
  async put(k, v) { store.set(k, v); },
  async delete(k) { store.delete(k); },
  async list({ prefix }) { return { keys: [...store.keys()].filter(k => k.startsWith(prefix)).map(name => ({ name })) }; },
};
const env = { KV, COLLECTOR_TOKEN: "test-collector", TG_BOT_TOKEN: "111:shared-bot-token-aaaaaaaaaaaaaaaaaaaa" };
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
    method: "POST", headers: { Authorization: "Bearer test-collector", "Content-Type": "application/json" },
    body: JSON.stringify(state2),
  }), env);
  const colBody = await col.json();
  assert.equal(colBody.personal.notified, 1);
  // 同狀態再推一次：去重不重發
  const before = sent.length;
  await worker.fetch(new Request("https://x/api/collector/state", {
    method: "POST", headers: { Authorization: "Bearer test-collector", "Content-Type": "application/json" },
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
  assert.ok(page.includes("我的通知") && page.includes("18 歲以上") && page.includes("著作財產權"));
  assert.ok(!page.includes("sp6688"));
} finally {
  globalThis.fetch = realFetch;
}
console.log("PUBLIC WORKER TESTS PASS (TG + personal)");
