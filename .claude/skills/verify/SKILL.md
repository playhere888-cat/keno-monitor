---
name: verify
description: 改完彩球監測站的 worker.js、push_state.py、wrangler.toml 或測試之後，回報完成、開 PR 或推送之前，用這份自查並如實回報結果。
---

# 改完自查

Claude Code、Muse 或人都用同一套，在 repo 根目錄跑（Node 22 以上，不用裝套件，數秒）：

```
node tests/verify.mjs
```

它會跑網頁與通知後端測試、`push_state.py` 語法、推送資料形狀、設定與機密檢查；有 Playwright 瀏覽器時自動加跑 390 與 1280 寬度的全站操作掃描。

## 哪些項目要換地方補跑

- **推送資料形狀**：需要 `monitor.py` 和 `notify_channels.py`，只有 Muse 那邊有。改 `push_state.py` 時要由 Muse 補跑。
- **全站操作掃描**：需要瀏覽器。改畫面、按鈕或自動儲存時一定要補跑；瀏覽器不在預設位置時，用 `PLAYWRIGHT`、`CHROME` 指定路徑。

## 判斷結果

- 有 ✗：先修好。不可以刪測試、放寬檢查或改期望值來過關。
- 有「沒測」：代表沒驗到，不是通過。
- 改了通知規則、新 API 或存檔格式，要在 `tests/test_worker.mjs` 補案例。
- 不要用正式站測試。光是打開正式站的「通知設定」就會多一台訂閱裝置，按測試鍵會真的送出通知。
- Cloudflare 對分支的預覽建置會失敗，`main` 才會成功。這不代表程式有錯，以自查結果為準。

## 回報

寫出通過、沒過、沒測各幾項，沒測的是哪些，以及目前是備好、已推送，還是已上線驗證。
