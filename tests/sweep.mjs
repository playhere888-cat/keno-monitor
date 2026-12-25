// 彩球網頁版全站偵錯掃描（2026-12-23 建立，保留重跑防回歸）
// node tests/sweep.mjs [--widths=390,1280] [--shots=目錄]
// 需要 playwright-core：PLAYWRIGHT=/path/to/playwright-core（預設 /tmp/pwtest/...）
// 合成彙總資料餵假 KV（不需真實 state、不打真實管道：外部 fetch 全 stub）。
import http from "node:http"; import fs from "node:fs"; import os from "node:os"; import path from "node:path";
import { createRequire } from "node:module";
import worker from "../worker.js";

const arg = k => { const a = process.argv.find(x => x === "--" + k || x.startsWith("--" + k + "="));
  return a ? (a.split("=")[1] ?? true) : null; };
const WIDTHS = String(arg("widths") || "390,1280").split(",").map(Number);
const SHOTS = arg("shots");
function findChrome() { if (process.env.CHROME) return process.env.CHROME;
  const base = path.join(os.homedir(), ".cache/ms-playwright");
  try { for (const d of fs.readdirSync(base).sort().reverse())
    for (const rel of ["chrome-headless-shell-linux64/chrome-headless-shell", "chrome-linux/chrome"]) {
      const p = path.join(base, d, rel); if (fs.existsSync(p)) return p; } } catch {} }
let chromium; const req = createRequire(import.meta.url);
try { ({ chromium } = req(process.env.PLAYWRIGHT || "/tmp/pwtest/node_modules/playwright-core")); }
catch { ({ chromium } = req("playwright")); }

// ---- 合成彙總（形狀同 push_state.slim()）----
const CATALOG = [["oregon.sum.size","Oregon Keno 總和大小"],["oregon.sum.parity","Oregon Keno 總和單雙"],
["oregon.super.size","Oregon Keno BullsEye大小"],["oregon.super.parity","Oregon Keno BullsEye單雙"],
["taiwan.super.size","台灣賓果賓果 超級獎號大小"],["taiwan.super.parity","台灣賓果賓果 超級獎號單雙"],
["taiwan.sum.size","台灣賓果賓果 總和大小"],["taiwan.sum.parity","台灣賓果賓果 總和單雙"],
["greece.sum.size","希臘基諾彩 總和大小"],["greece.sum.parity","希臘基諾彩 總和單雙"],
["greece.super.size","希臘基諾彩 BullsEye大小"],["greece.super.parity","希臘基諾彩 BullsEye單雙"],
["canada_w.sum.size","加拿大西部基諾彩 總和大小"],["canada_w.sum.parity","加拿大西部基諾彩 總和單雙"],
["slovakia.sum.size","斯洛伐克基諾彩 總和大小"],["slovakia.sum.parity","斯洛伐克基諾彩 總和單雙"]];
const cell = n => [n, Math.floor(n / 2), n - Math.floor(n / 2), 1];
const winStat = (n, a, b) => ({ n, window: n, counts: { [a]: Math.floor(n / 2), [b]: n - Math.floor(n / 2), "和": 1 },
  longest_same: 7, longest_same_val: a, longest_alt: 8 });
function makeWindow(label, days, periods) {
  const per = {}, stats = {};
  for (const [id, name] of CATALOG) {
    const kind = id.endsWith("size") ? ["大", "小"] : ["單", "雙"];
    per[id] = [3,4,5,6,7,8,9].map(n => cell(2000 >> (n - 3)));
    stats[id] = winStat(1000, kind[0], kind[1]);
  }
  return { label, days, ...(periods ? { periods } : {}),
    combinedSame: [3,4,5,6,7,8,9].map(n => cell(6000 >> (n - 3))),
    combinedAlt: [3,4,5,6,7,8,9].map(n => cell(5500 >> (n - 3))),
    byDir: Object.fromEntries(["大","小","單","雙"].map(v =>
      [v, [3,4,5,6,7,8,9].map(n => cell(3000 >> (n - 3)))])),
    perStreamSame: per, perStreamAlt: per, streamStats: stats };
}
function makeState() {
  const streams = {};
  CATALOG.forEach(([id, name], i) => {
    const kind = id.endsWith("size") ? ["大", "小"] : ["單", "雙"];
    streams[id] = { name, last: kind[i % 2], same: i === 0 ? 8 : (i % 5) + 1,
      alt: i === 1 ? 6 : (i % 4) + 1,
      recent: Array.from({ length: 15 }, (_, j) => kind[(i + j) % 2]),
      history_n: 5000, stats100: winStat(100, kind[0], kind[1]),
      stats300: winStat(300, kind[0], kind[1]),
      stats_week: winStat(500, kind[0], kind[1]),
      stats_month: winStat(900, kind[0], kind[1]) };
  });
  const nums = Array.from({ length: 20 }, (_, i) => i * 4 + 1);
  // 來源停更逾 30 分鐘頁面會改顯示「停更」，假資料的開獎時間要用現在（台北），倒數才會出現
  const nowTaipei = new Date(Date.now() + 8 * 3600e3).toISOString().slice(11, 16);
  const latest = {}; const periods = {}; const coverage = {};
  for (const g of ["oregon", "taiwan", "greece", "canada_w", "slovakia"]) {
    latest[g] = { time: nowTaipei, period: "123456", numbers: nums, super: 41 };
    periods[g] = "123456";
    coverage[g] = { history_n: 5000, approx_days: 20.5, week_target: 2000,
                    month_target: 8000, half_target: 50000 };
  }
  const todayStats = {};
  for (const [id] of CATALOG) {
    const kind = id.endsWith("size") ? ["大", "小"] : ["單", "雙"];
    todayStats[id] = winStat(200, kind[0], kind[1]);
  }
  return { v: 2, updated_at: new Date().toISOString(), periods, latest,
    errors: {}, coverage, streams, backtest: {},
    today: { date: "2026-12-23", computedAt: new Date().toISOString(),
      games: ["oregon","taiwan","greece","canada_w","slovakia"].map(g =>
        ({ game: g, name: g, count: 200, firstTime: "00:00", lastTime: "22:56",
           estimated: g === "canada_w" })),
      streamStats: todayStats,
      streakSame: [3,4,5,6,7,8,9].map(n => cell(800 >> (n - 3))),
      streakAlt: [3,4,5,6,7,8,9].map(n => cell(700 >> (n - 3))) } };
}
function makeAnalysis() {
  const summary = [1000, 990, 10, 49.7, 50, 990, -25, -2.5, 60, 9, -31,
                   3, 1, 2, Array.from({ length: 60 }, (_, i) => -i / 2)];
  const merged = {}, direction = {}, perStream = {};
  for (const n of [3,4,5,6,7,8,9]) {
    merged[n] = {}; direction["長大押反邊"] ??= {};
    for (const v of ["flat1","flat_chase5","mart3","mart4","mart5","mart6"]) {
      merged[n][v] = { "1.95": summary, "2.0": summary };
    }
  }
  for (const label of ["長大押反邊","長小押反邊","長單押反邊","長雙押反邊"]) {
    direction[label] = {};
    for (const n of [3,4,5,6,7,8,9]) {
      direction[label][n] = {};
      for (const v of ["flat1","flat_chase5","mart3","mart4","mart5","mart6"])
        direction[label][n][v] = { "1.95": [990, 49.7, -25], "2.0": [990, 49.7, 0] };
    }
  }
  for (const [id, name] of CATALOG) {
    perStream[id] = { name, history_n: 5000, by_n: {} };
    for (const n of [3,4,5,6,7,8,9]) {
      perStream[id].by_n[n] = {};
      for (const v of ["flat1","flat_chase5","mart3","mart4","mart5","mart6"])
        perStream[id].by_n[n][v] = { "1.95": [60, 48.3, -2], "2.0": [60, 48.3, 0] };
    }
  }
  const eps = "0123456789aB".repeat(50);
  const epMerged = {}, epPer = {};
  for (const n of [3,4,5,6,7,8,9]) epMerged[n] = eps;
  for (const [id] of CATALOG) { epPer[id] = {}; for (const n of [3,4,5,6,7,8,9]) epPer[id][n] = eps; }
  return { windows: [makeWindow("一週", 7), makeWindow("一個月", 30),
                     makeWindow("3 個月", 90), makeWindow("半年", 183)],
    periodWindows: [100,300,1000,3000,10000,30000].map(p =>
      makeWindow("近 " + p.toLocaleString() + " 期", 0, p)),
    strategy: { variants: [], merged, direction, per_stream: perStream, history_n: {} },
    simulator: { defaults: {}, episodes_merged: epMerged, episodes_per_stream: epPer },
    computed_at: new Date().toISOString() };
}

// ---- 假 KV + stub 外部管道 ----
function makeEnv(withData) {
  const store = new Map();
  if (withData) {
    store.set("state", JSON.stringify(makeState()));
    store.set("analysis", JSON.stringify(makeAnalysis()));
  }
  const KV = {
    async get(k, type) { const v = store.get(k);
      return v == null ? null : (type === "json" ? JSON.parse(v) : v); },
    async put(k, v) { store.set(k, v); },
    async delete(k) { store.delete(k); },
    async list({ prefix }) { return { keys: [...store.keys()]
      .filter(k => k.startsWith(prefix)).map(name => ({ name })) }; },
  };
  return { KV, COLLECTOR_TOKEN: "sweep-token" };
}
const realFetch = globalThis.fetch;
globalThis.fetch = async (url, opts) => {
  const u = String(url);
  if (/discord\.com|api\.line\.me|api\.telegram\.org|callmebot/.test(u))
    return new Response(JSON.stringify({ ok: true }), { status: 200 });
  return realFetch(url, opts);
};
function serve(env) {
  return new Promise(resolve => {
    const server = http.createServer(async (rq, rs) => {
      const chunks = []; for await (const c of rq) chunks.push(c);
      const body = Buffer.concat(chunks);
      const request = new Request("http://127.0.0.1" + rq.url, {
        method: rq.method, headers: rq.headers,
        body: ["GET", "HEAD"].includes(rq.method) ? undefined : body });
      const response = await worker.fetch(request, env);
      rs.writeHead(response.status, Object.fromEntries(response.headers));
      rs.end(Buffer.from(await response.arrayBuffer()));
    }).listen(0, () => resolve({ server, base: "http://127.0.0.1:" + server.address().port }));
  });
}

const R = { pass: 0, fail: 0, failures: [], metrics: {} };
const ok = (c, n, d = "") => { if (c) R.pass++; else { R.fail++; R.failures.push(n + (d ? " — " + d : "")); }
  console.log((c ? "PASS " : "FAIL ") + n + (d ? " — " + d : "")); };

const { server, base } = await serve(makeEnv(true));
const empty = await serve(makeEnv(false));
R.metrics.state_bytes = JSON.stringify(makeState()).length;
R.metrics.analysis_bytes = JSON.stringify(makeAnalysis()).length;
const browser = await chromium.launch({ executablePath: findChrome() });

async function checkPage(page, width, label) {
  const m = await page.evaluate(() => ({
    scrollW: document.documentElement.scrollWidth, innerW: window.innerWidth,
    unnamed: [...document.querySelectorAll("button")]
      .filter(b => b.offsetParent !== null && !(b.getAttribute("aria-label") || b.textContent.trim())).length,
    smallTargets: [...document.querySelectorAll("button,select,summary,input")]
      .filter(e => { const r = e.getBoundingClientRect();
        return r.height > 0 && r.height < 32 && e.type !== "checkbox"; }).length,
    brokenImgs: [...document.images].filter(i => i.complete && i.naturalWidth === 0).length,
  }));
  ok(m.scrollW <= m.innerW + 1, `[${width}] ${label} 無橫向溢出`, `${m.scrollW}/${m.innerW}`);
  ok(m.unnamed === 0, `[${width}] ${label} 按鍵皆有名稱`, String(m.unnamed));
  ok(m.brokenImgs === 0, `[${width}] ${label} 無破圖`);
  return m;
}
async function clickText(page, text, nth = 0) {
  const loc = page.locator("button:visible", { hasText: text }).nth(nth);
  await loc.scrollIntoViewIfNeeded(); await loc.click(); await page.waitForTimeout(120);
}

for (const width of WIDTHS) {
  const ctx = await browser.newContext({ viewport: { width, height: 900 },
    permissions: ["clipboard-read", "clipboard-write"] });
  const page = await ctx.newPage();
  const errors = [];
  page.on("console", msg => { if (msg.type() === "error" &&
    !/status of (429|404)/.test(msg.text())) errors.push(msg.text()); }); // 429限流/404錯誤碼為預期
  page.on("pageerror", e => errors.push(String(e)));
  const t0 = Date.now();
  await page.goto(base + "/", { waitUntil: "networkidle" });
  R.metrics["load_ms_" + width] = Date.now() - t0;
  ok(await page.locator("#view-live").innerText().then(t => t.includes("5 遊戲最新期號")),
     `[${width}] 即時監控渲染`);
  // 16 種目前 streak 在最上面（使用者 2026-12-24）：位置在 KPI/策略訊號/5 遊戲期號之前
  const rankPos = await page.evaluate(() => {
    const top = el => el ? el.getBoundingClientRect().top + window.scrollY : null;
    const cards = [...document.querySelectorAll("#view-live .card")];
    const byTitle = t => cards.find(c => c.querySelector("h2")?.textContent.includes(t));
    return { rank: top(document.querySelector("#streak-rank")),
      kpis: top(document.querySelector("#kpi-strip")),
      sig: top(byTitle("策略訊號")), games: top(byTitle("5 遊戲最新期號")),
      first: document.querySelector("#view-live")?.firstElementChild?.id || "" };
  });
  ok(rankPos.first === "streak-rank" && rankPos.rank < rankPos.kpis &&
     (rankPos.sig === null || rankPos.rank < rankPos.sig) && rankPos.rank < rankPos.games,
     `[${width}] 16 種目前 streak 在最上面、KPI 一行在後`, JSON.stringify(rankPos));
  const stripH = await page.evaluate(() =>
    document.querySelector("#kpi-strip")?.getBoundingClientRect().height || 999);
  ok(stripH < 90, `[${width}] KPI 縮成一行條`, String(stripH));
  const kpiText = await page.locator("#kpi-strip").innerText();
  ok(kpiText.includes("今日瀏覽") && kpiText.includes("累計"),
     `[${width}] 瀏覽人數顯示（今日/累計）`, kpiText);
  await checkPage(page, width, "即時監控");
  await clickText(page, "立即刷新");
  ok((await page.locator("#head-status").innerText()).includes("更新於"), `[${width}] 立即刷新`);
  const cd = await page.evaluate(() => ({
    n: document.querySelectorAll("[data-countdown]").length,
    fmt: [...document.querySelectorAll("[data-countdown]")]
      .every(e => /^\d{2}:\d{2}$/.test(e.textContent.trim())),
    sub: document.querySelector("#head-sub")?.textContent || "",
    liveText: document.querySelector("#view-live")?.innerText || "",
  }));
  ok(cd.n === 5 && cd.fmt, `[${width}] 5 遊戲開獎倒數顯示`, String(cd.n));
  ok(cd.sub.includes("開獎後即時刷新") && cd.liveText.includes("下期開獎倒數"),
     `[${width}] 倒數刷新文案`);
  // 監測卡 + 篩選
  const monClosed = await page.evaluate(() =>
    [...document.querySelectorAll("#monitor-body details[data-d]")]
      .filter(d => !["records","rules"].includes(d.dataset.d)).every(d => !d.open));
  ok(monClosed, `[${width}] 監測卡預設收合`);
  await page.locator("#monitor-details > summary").click(); await page.waitForTimeout(150);
  ok((await page.locator("#monitor-body").innerText()).includes("判定與來源"),
     `[${width}] 監測卡展開`);
  for (const f of ["通知中", "接近", "顯示中"]) await clickText(page, f);
  await checkPage(page, width, "監測卡");
  // 統計
  await page.locator('#tabs button[data-tab="stats"]').click(); await page.waitForTimeout(300);
  ok((await page.locator("#view-stats").innerText()).includes("當日統計"), `[${width}] 統計當日`);
  await clickText(page, "一週"); await clickText(page, "一個月"); await clickText(page, "當日");
  await clickText(page, "連續交替"); await clickText(page, "連續一樣");
  await checkPage(page, width, "統計");
  // 分析：回測切換
  await page.locator('#tabs button[data-tab="analysis"]').click(); await page.waitForTimeout(300);
  const analysisText = await page.locator("#view-analysis").innerText();
  ok(analysisText.includes("連幾期，下一期反轉率") && analysisText.includes("策略回測") &&
     analysisText.includes("模擬下單計算"), `[${width}] 分析三段渲染`);
  await clickText(page, "依期數"); await clickText(page, "近 300 期");
  await page.fill("#bt-custom-periods", "10");
  await page.locator('#bt-custom button[type="submit"]').click(); await page.waitForTimeout(150);
  ok((await page.locator("#view-analysis").innerText()).includes("50–150,000"),
     `[${width}] 自訂期數錯誤提示`);
  await clickText(page, "依期間"); await clickText(page, "一週"); await clickText(page, "半年");
  await clickText(page, "連續交替"); await clickText(page, "連續一樣");
  await page.locator('button[data-btlen="7"]').first().click(); await page.waitForTimeout(150);
  // 策略切換
  await clickText(page, "賠率 2.00"); await clickText(page, "倍投≤6手"); await clickText(page, "連9");
  // 模擬輸入
  await page.fill('input[data-sim="base"]', "50"); await page.waitForTimeout(500);
  await page.selectOption('select[data-sim="cap"]', "4"); await page.waitForTimeout(200);
  await page.selectOption('select[data-sim="scope"]', "oregon.sum.size"); await page.waitForTimeout(200);
  ok((await page.locator("#view-analysis").innerText()).includes("回測實際觸發"),
     `[${width}] 模擬計算`);
  await checkPage(page, width, "分析");
  // 通知設定：首次打開免建立（無帳號入口）→直接設定→自動儲存→測試→備份→取消
  await page.locator('#tabs button[data-tab="notify"]').click(); await page.waitForTimeout(700);
  const firstNotify = await page.locator("#view-notify").innerText();
  ok(firstNotify.includes("① 門檻與模式") && firstNotify.includes("② 種別") &&
     firstNotify.includes("③ 接收管道") && firstNotify.includes("④ 進階") &&
     firstNotify.indexOf("①") < firstNotify.indexOf("②") &&
     firstNotify.indexOf("②") < firstNotify.indexOf("③") &&
     firstNotify.indexOf("③") < firstNotify.indexOf("④") &&
     !firstNotify.includes("彩球顯示／通知選擇") &&
     firstNotify.includes("通知門檻（連續幾期）") &&
     !firstNotify.includes("建立我的通知") && !firstNotify.includes("個人碼") &&
     !firstNotify.includes("擁有者") &&
     !firstNotify.includes("找回"),
     `[${width}] 首次打開免建立直接設定、無帳號入口`);
  const pwa = await page.evaluate(async () => {
    const m = await fetch("/manifest.webmanifest").then(r => r.json()).catch(() => null);
    const sw = await fetch("/sw.js").then(r => r.text()).catch(() => "");
    const icon = await fetch("/icon-192.png").then(r => r.status).catch(() => 0);
    return { display: m?.display, icons: m?.icons?.length || 0,
      swPush: sw.includes("showNotification"), icon,
      manifestLink: !!document.querySelector('link[rel="manifest"]') };
  });
  ok(pwa.display === "standalone" && pwa.icons >= 2 && pwa.swPush && pwa.icon === 200 &&
     pwa.manifestLink, `[${width}] PWA manifest/SW/icon`, JSON.stringify(pwa));
  const notifyInit = await page.locator("#view-notify").innerText();
  ok(notifyInit.includes("加入主畫面") && notifyInit.includes("手機跳通知"),
     `[${width}] 加入主畫面引導＋手機跳通知開關`);
  const barState = () => page.evaluate(() => {
    const bar = document.getElementById("save-bar");
    const link = document.querySelector('button[data-act="link"]');
    const del = document.querySelector('button[data-act="delete"]');
    return { barHidden: !bar || bar.hidden || bar.offsetParent === null,
      linkInBar: !!link?.closest(".stickybar"), delInBar: !!del?.closest(".stickybar"),
      toast: document.querySelector(".toast")?.textContent || "" };
  });
  let bs = await barState();
  ok(bs.barHidden && !bs.linkInBar && !bs.delInBar,
     `[${width}] 無變更時儲存列收起、連結/取消不在固定列`, JSON.stringify(bs));
  await clickText(page, "連 8 期");
  bs = await barState();
  ok(!bs.barHidden, `[${width}] 改設定後儲存列出現`);
  await page.waitForTimeout(1600);
  bs = await barState();
  ok(bs.barHidden, `[${width}] 設定自動儲存後操作列收起`, JSON.stringify(bs));
  await clickText(page, "連 7 期"); await page.waitForTimeout(1600);
  bs = await barState();
  ok(bs.barHidden, `[${width}] 改回連7自動儲存收起`);
  await clickText(page, "策略訊號"); await clickText(page, "倍投≤3手");
  await page.locator('button[data-channel="discord"]').click(); await page.waitForTimeout(150);
  // 迴歸（2026-12-24 截圖「無法輸入」）：開啟未填=待串接，等超過自動儲存時間不得跳儲存失敗
  await page.waitForTimeout(1800);
  let credState = await page.evaluate(() => ({
    text: document.getElementById("view-notify").innerText,
    label: document.getElementById("save-bar-label")?.textContent || "" }));
  ok(!credState.text.includes("儲存失敗") && credState.label.includes("待串接"),
     `[${width}] 開啟未填憑證不自動儲存不報錯`, credState.label);
  // 逐字輸入中途停頓：內容與焦點不被重繪清空
  await page.locator("#cred-discord-webhook").click();
  await page.keyboard.type("https://discord.com/api/webhooks/123", { delay: 30 });
  await page.waitForTimeout(1800);
  credState = await page.evaluate(() => ({
    val: document.getElementById("cred-discord-webhook").value,
    focused: document.activeElement?.id === "cred-discord-webhook",
    text: document.getElementById("view-notify").innerText }));
  ok(credState.val === "https://discord.com/api/webhooks/123" && credState.focused &&
     !credState.text.includes("儲存失敗"),
     `[${width}] 逐字輸入停頓不被清空/失焦`, JSON.stringify(credState.val));
  // 貼上完整 webhook（全選後貼上模擬）
  await page.keyboard.press("Control+A");
  await page.evaluate(() => navigator.clipboard.writeText(
    "https://discord.com/api/webhooks/123456789/sweep-token_xyz")).catch(() => {});
  await page.keyboard.press("Control+V"); await page.waitForTimeout(300);
  credState = await page.evaluate(() => ({
    val: document.getElementById("cred-discord-webhook").value }));
  if (!credState.val.includes("sweep-token_xyz"))
    await page.fill("#cred-discord-webhook",
      "https://discord.com/api/webhooks/123456789/sweep-token_xyz");
  ok((await page.inputValue("#cred-discord-webhook")).includes("sweep-token_xyz"),
     `[${width}] 貼上完整 webhook 保留`);
  await clickText(page, "儲存我的通知"); await page.waitForTimeout(400);
  ok((await page.locator("#view-notify").innerText()).includes("已儲存"), `[${width}] 儲存設定`);
  bs = await barState();
  ok(bs.barHidden && bs.toast.includes("已儲存"),
     `[${width}] 儲存完操作列關閉、訊息短暫顯示`, JSON.stringify(bs));
  await page.waitForTimeout(3800);
  bs = await barState();
  ok(!bs.toast && bs.barHidden, `[${width}] 儲存訊息自動消失不擋畫面`);
  await page.locator('button[data-test="discord"]').click(); await page.waitForTimeout(400);
  ok((await page.locator("#view-notify").innerText()).includes("測試已送出"),
     `[${width}] Discord 測試通知`);
  await page.locator('button[data-test="discord"]').click(); await page.waitForTimeout(400);
  ok((await page.locator("#view-notify").innerText()).includes("30 秒"),
     `[${width}] 測試限流 30 秒`);
  // 全部管道逐欄（使用者「全部的都改」）：開啟未填不報錯、逐字輸入停頓不清空不失焦
  for (const [ch, fields] of [["line", ["userId", "token"]],
      ["telegram", ["botToken", "chatId"]], ["whatsapp", ["phone", "apikey"]]]) {
    await page.locator('button[data-channel="' + ch + '"]').click();
    await page.waitForTimeout(1800);
    let st = await page.evaluate(() => document.getElementById("view-notify").innerText);
    ok(!st.includes("儲存失敗"), `[${width}] ${ch} 開啟未填不報錯`);
    for (const f of fields) {
      const sel = "#cred-" + ch + "-" + f;
      await page.locator(sel).click();
      await page.keyboard.type("partial-" + f, { delay: 20 });
      await page.waitForTimeout(1500);
      const got = await page.evaluate(id => ({
        val: document.getElementById(id).value,
        focused: document.activeElement?.id === id,
        err: document.getElementById("view-notify").innerText.includes("儲存失敗") }),
        "cred-" + ch + "-" + f);
      ok(got.val === "partial-" + f && got.focused && !got.err,
         `[${width}] ${ch}.${f} 逐字輸入停頓保留`, JSON.stringify(got));
      await page.fill(sel, "");
    }
    await page.locator('button[data-channel="' + ch + '"]').click();
    await page.waitForTimeout(1600);
  }
  await page.locator('button[data-test="inapp"]').click(); await page.waitForTimeout(900);
  const notifyText = await page.locator("#view-notify").innerText();
  ok(notifyText.includes("站內紀錄") && !notifyText.includes("站內／Muse 聊天") &&
     notifyText.includes("串接說明"),
     `[${width}] 站內標籤不誤導（只記本頁）、管道說明摺疊`);
  const recBox = await page.locator("#notify-records").boundingBox();
  const vpH = page.viewportSize().height;
  ok(recBox && recBox.y > -50 && recBox.y < vpH &&
     (await page.locator("#notify-records").innerText()).includes("測試通知") &&
     (await page.locator("#notify-records").innerText()).includes("剛收到"),
     `[${width}] 站內測試紀錄捲入視野可見`, JSON.stringify(recBox));
  bs = await barState();
  ok(bs.toast.includes("測試") && bs.barHidden,
     `[${width}] 測試成功訊息短暫顯示、操作列不擋`, JSON.stringify(bs));
  await page.waitForTimeout(3800);
  bs = await barState();
  ok(!bs.toast, `[${width}] 測試訊息自動消失`);
  await page.locator("#notify-advanced summary").click(); await page.waitForTimeout(150);
  await clickText(page, "複製備份連結"); await page.waitForTimeout(200);
  const clip = await page.evaluate(() => navigator.clipboard.readText()).catch(() => "");
  ok(clip.includes("code=k"), `[${width}] 進階備份連結複製`);
  // 重整：裝置設定還在
  await page.reload({ waitUntil: "networkidle" }); await page.waitForTimeout(400);
  await page.locator('#tabs button[data-tab="notify"]').click(); await page.waitForTimeout(300);
  ok((await page.locator("#view-notify").innerText()).includes("通知門檻（連續幾期）"),
     `[${width}] 重整後裝置設定還在`);
  // 壞的備份連結（格式對但不存在）不得清掉本機裝置身分：自動改用原本設定
  await page.goto(base + "/?code=k" + "0".repeat(32) + "&tab=notify",
    { waitUntil: "networkidle" });
  await page.waitForTimeout(2500);
  ok((await page.locator("#view-notify").innerText()).includes("通知門檻（連續幾期）"),
     `[${width}] 壞連結不清除原本設定`);
  await page.goto(base + "/?tab=notify", { waitUntil: "networkidle" });
  await page.waitForTimeout(400);
  ok((await page.locator("#view-notify").innerText()).includes("通知門檻（連續幾期）"),
     `[${width}] 壞連結後重開設定還在`);
  // 種別合併：通知/顯示兩排開關＋彩種全選＋全部一鍵（無重複種別卡）
  await page.locator('button[data-streamdisplay="oregon.sum.size"]').click(); await page.waitForTimeout(150);
  await page.locator('button[data-gameall="oregon"]').click(); await page.waitForTimeout(150);
  await page.locator('button[data-allmode="display"]').click(); await page.waitForTimeout(150);
  await page.locator('button[data-allmode="both"]').click(); await page.waitForTimeout(150);
  ok(!(await page.locator("#view-notify").innerText()).includes("彩球顯示／通知選擇"),
     `[${width}] 種別顯示/通知合併一處`);
  await checkPage(page, width, "通知設定");
  if (SHOTS) { fs.mkdirSync(SHOTS, { recursive: true });
    await page.screenshot({ path: path.join(SHOTS, `notify-${width}.png`), fullPage: false }); }
  await page.locator("#notify-advanced summary").click(); await page.waitForTimeout(150);
  await clickText(page, "取消訂閱"); await clickText(page, "確定取消訂閱");
  await page.waitForTimeout(300);
  ok((await page.locator("#view-notify").innerText()).includes("已取消這台裝置的通知設定"),
     `[${width}] 取消訂閱刪除裝置設定`);
  await clickText(page, "重新開啟通知設定"); await page.waitForTimeout(700);
  const reopened = await page.locator("#view-notify").innerText();
  ok(reopened.includes("通知門檻（連續幾期）") && !reopened.includes("建立我的通知"),
     `[${width}] 重新開啟免建立直接設定`);
  // 健康檢查
  await page.locator("#btn-health").click(); await page.waitForTimeout(500);
  const healthText = await page.locator("#view-health").innerText();
  ok(healthText.includes("偵測程式 · 健康檢查") && healthText.includes("判定邊界"),
     `[${width}] 健康檢查頁`);
  await clickText(page, "重新執行偵測"); await page.waitForTimeout(500);
  await checkPage(page, width, "健康檢查");
  await page.locator("#btn-health").click(); await page.waitForTimeout(200);
  ok(errors.length === 0, `[${width}] 無 console/page 錯誤`, errors.join("; ").slice(0, 300));
  await ctx.close();
}

// 空資料狀態（推送中斷）
{
  const ctx = await browser.newContext({ viewport: { width: 390, height: 900 } });
  const page = await ctx.newPage();
  const errors = [];
  page.on("pageerror", e => errors.push(String(e)));
  await page.goto(empty.base + "/", { waitUntil: "networkidle" });
  ok((await page.locator("#view-live").innerText()).includes("尚無監測資料"),
     "[empty] 無資料提示");
  await page.locator('#tabs button[data-tab="stats"]').click(); await page.waitForTimeout(300);
  ok((await page.locator("#view-stats").innerText()).includes("尚無統計資料"),
     "[empty] 統計無資料提示");
  await page.locator('#tabs button[data-tab="analysis"]').click(); await page.waitForTimeout(300);
  ok((await page.locator("#view-analysis").innerText()).includes("尚無分析資料"),
     "[empty] 分析無資料提示");
  await page.locator('#tabs button[data-tab="notify"]').click(); await page.waitForTimeout(700);
  ok((await page.locator("#view-notify").innerText()).includes("通知門檻"),
     "[empty] 無資料仍可直接設定通知");
  await page.locator("#btn-health").click(); await page.waitForTimeout(500);
  ok((await page.locator("#view-health").innerText()).includes("警告"),
     "[empty] 健康檢查警告推送未接通");
  ok(errors.length === 0, "[empty] 無 page 錯誤", errors.join("; ").slice(0, 200));
  await ctx.close();
}

await browser.close();
server.close(); empty.server.close();
console.log("METRICS " + JSON.stringify(R.metrics));
console.log(`SWEEP ${R.pass} PASS / ${R.fail} FAIL`);
if (R.failures.length) console.log("FAILURES:\n" + R.failures.join("\n"));
process.exit(R.fail ? 1 : 0);
