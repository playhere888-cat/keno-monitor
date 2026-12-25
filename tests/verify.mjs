// 改完自查，一個指令跑完現有檢查：node tests/verify.mjs
// 不碰正式站、不送真的通知、不改任何檔案、不需要 AI。只呼叫既有測試，這裡另外補「push_state.py 語法」和「設定與機密」。
// 結束碼 1＝有沒過的。缺瀏覽器或 Muse 本機模組時，該項列成「沒測」，不算通過，回報時要照實說。
import fs from "node:fs"; import os from "node:os"; import path from "node:path";
import { execFileSync, spawnSync } from "node:child_process";
import { createRequire } from "node:module";
import { fileURLToPath } from "node:url";

process.chdir(fileURLToPath(new URL("..", import.meta.url)));
const passed = [], failed = [], skipped = [];
const pass = name => { passed.push(name); console.log(`✓ ${name}`); };
const fail = (name, detail) => { failed.push(name); console.log(`✗ ${name}\n${detail}\n`); };
const skip = (name, why) => { skipped.push(name); console.log(`－ ${name}：沒測，${why}`); };

function run(name, cmd, args) {
  const r = spawnSync(cmd, args, { encoding: "utf8", maxBuffer: 1 << 28,
    env: { ...process.env, PYTHONDONTWRITEBYTECODE: "1" } });
  const out = ((r.stdout || "") + (r.stderr || "")).trim();
  if (r.error?.code === "ENOENT") skip(name, `沒有安裝 ${cmd}`);
  else if (r.status !== 0) fail(name, out.slice(-3000));
  else if (/^SKIP /m.test(out)) skip(name, "缺 Muse 本機的 monitor.py／notify_channels.py，要在 Muse 那邊跑");
  else pass(name);
}

// 設定與機密：改錯會讓別人能認領推送權、現有訂閱者資料連不到，或把密鑰公開
function settings() {
  const bad = [], toml = fs.readFileSync("wrangler.toml", "utf8").replace(/^\s*#.*$/gm, "");
  const need = [[/^name = "keno-monitor"$/m, "name 要維持 keno-monitor，否則會部署到另一個 Worker"],
    [/^CLAIM_OPEN = "0"$/m, 'CLAIM_OPEN 要維持 "0"，推送權認領窗口不可留著開'],
    [/^binding = "KV"\nid = "ad2b665d4f66438fa579aca6fb338637"$/m, "KV 綁定被改過，舊資料會讀不到"],
    [/^binding = "DB"\ndatabase_name = "keno-monitor-db"$/m, "D1 綁定被改過，現有訂閱者設定會讀不到"]];
  for (const [re, msg] of need) if (!re.test(toml)) bad.push(`wrangler.toml：${msg}`);
  if (/^\s*\w*(TOKEN|SECRET|PASSWORD|PRIVATE|API_KEY)\w*\s*=/im.test(toml)) bad.push("wrangler.toml 寫了密鑰欄位，密鑰只能放 Cloudflare secret");
  const KEYS = /discord(?:app)?\.com\/api\/webhooks\/\d{15,}\/[\w-]{40,}|\b\d{8,10}:AA[\w-]{30,}|gh[pousr]_[A-Za-z0-9]{30,}|github_pat_\w{30,}|sk-[A-Za-z0-9_-]{20,}|-----BEGIN [A-Z ]*PRIVATE KEY-----/;
  const files = execFileSync("git", ["ls-files", "-z", "--cached", "--others", "--exclude-standard"], { encoding: "utf8" }).split("\0");
  for (const f of files) {
    if (!f || f.startsWith("node_modules/") || !fs.existsSync(f)) continue;
    if (/(^|\/)(\.env|\.dev\.vars|notify_secrets)/.test(f)) bad.push(`${f} 是放密鑰的檔案，不可進 repo`);
    if (KEYS.test(fs.readFileSync(f, "utf8"))) bad.push(`${f} 裡有像密鑰的字串（內容不顯示）`); // 只報檔名，避免密鑰進到紀錄
  }
  return bad;
}

// 和 sweep.mjs 找瀏覽器的位置一致
function hasBrowser() {
  const req = createRequire(import.meta.url);
  let chromium;
  for (const m of [process.env.PLAYWRIGHT || "/tmp/pwtest/node_modules/playwright-core", "playwright"])
    try { ({ chromium } = req(m)); break; } catch {}
  if (!chromium) return false;
  if (process.env.CHROME) return fs.existsSync(process.env.CHROME);
  const base = path.join(os.homedir(), ".cache/ms-playwright");
  try {
    for (const d of fs.readdirSync(base)) for (const rel of ["chrome-headless-shell-linux64/chrome-headless-shell", "chrome-linux/chrome"])
      if (fs.existsSync(path.join(base, d, rel))) return true;
  } catch {}
  try { return fs.existsSync(chromium.executablePath()); } catch { return false; }
}

run("網頁與通知後端 test_worker", process.execPath, ["tests/test_worker.mjs"]);
run("push_state.py 語法", "python3", ["-c", "import ast; ast.parse(open('push_state.py', encoding='utf-8').read())"]);
run("推送資料形狀 test_slim", "python3", ["tests/test_slim.py"]);
const problems = settings();
if (problems.length) fail("設定與機密", "- " + problems.join("\n- ")); else pass("設定與機密");
if (hasBrowser()) run("全站操作掃描 sweep（390＋1280）", process.execPath, ["tests/sweep.mjs"]);
else skip("全站操作掃描 sweep（390＋1280）", "這個環境沒有 Playwright 瀏覽器");

console.log(`\n通過 ${passed.length}、沒過 ${failed.length}、沒測 ${skipped.length}`);
if (failed.length) console.log("沒過：" + failed.join("、"));
if (skipped.length) console.log("沒測：" + skipped.join("、") + "（回報時要照實寫，不可說全部通過）");
process.exit(failed.length ? 1 : 0);
