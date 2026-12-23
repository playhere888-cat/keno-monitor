# 彩球網頁版個人版（公開監控＋每人各自通知）

2026-12-23 使用者「一直錯誤」「改成網頁版 個人版」：Muse 空間協作者
（楊楊樹）開通知設定一直 SpaceActionError，改走公開網頁，不需 Muse 帳號。
擁有者既有連7＋專屬 Discord（空間版/本機 hook）完全不動、不共用憑證。

## 架構
```
monitor.py（單一真相來源，每2分鐘）→ push_state.py 瘦身狀態(~7KB)
  → Worker POST /api/collector/state（Bearer COLLECTOR_TOKEN）
  → KV 存狀態 → GET / 公開即時監控（16 種大小單雙、手機版面）
  → 逐個人訂閱者比對（門檻下限連7、預設連7、模式/16種篩選/策略開關、
    延續每期或只首次、每日上限預設50、去重 watermark）
  → 各自管道：Discord 自己 webhook／LINE 自己 OA userId+token（200則/月額度）／
    Telegram 共用 bot 或自己 bot+chat／WhatsApp 自己號碼+CallMeBot（第三方不保證）
  → Telegram bot 訂閱（第一階段 /start 等指令）保留不變
```
個人識別：伺服器產生個人碼（KV 只存 SHA-256 雜湊），存瀏覽器＋個人連結
（`?code=…&tab=me`），換手機靠連結找回。憑證存 KV、UI 遮罩尾碼、API 不回明文；
每管道測試通知（30 秒限一次）、派送失敗只記該管道狀態、他人設定隔離。
無下注連結、不代下單；18+ 警語與著作財產權常駐。

## 已完成（2026-12-23，程式完成、未部署）
- worker.js 單檔：公開頁（即時監控／我的通知兩分頁）、/api/state、
  /api/me 建立/讀取/儲存/刪除/測試、collector 逐人派送、TG webhook。
- tests/test_worker.mjs 全過：個人 CRUD、遮罩不回明文、門檻比對、去重、
  測試限流、他人隔離、collector 派送與重推不重發。
- 本機實抓驗證：/health、/api/state（真實 16 種）、建立個人設定、
  手機寬度 390px 截圖兩分頁可讀不重疊。
- 部署查證：Cloudflare 連接器 workers/scripts 403、KV 401，仍不能代部署；
  GitHub App 不能建 repo。以下使用者步驟不可省。

## 部署（還差使用者這幾步，其餘大拇哥做）
1. 建 GitHub public repo（建議名 keno-monitor-public）——建好告訴大拇哥，
   由大拇哥推本資料夾（worker.js、wrangler.toml、README、tests）。
2. Cloudflare 後台 Workers & Pages → Create → 連該 repo（Workers Builds），
   root directory 用 repo 根目錄。
3. Cloudflare 後台建 KV namespace（名稱 keno-public），把 namespace id
   告訴大拇哥（id 不是密鑰）填回 wrangler.toml 再推，自動重新部署；
   Worker 設定綁定 KV（binding 名稱 KV）。
4. Worker Secrets（後台填，不進聊天）：COLLECTOR_TOKEN 必填——自訂一組
   長隨機字串，並用安全頁交給大拇哥存本機 notify_secrets.env
   （PUBLIC_COLLECTOR_TOKEN）；TG_BOT_TOKEN／TG_WEBHOOK_SECRET／
   TG_BOT_USERNAME 選填（共用 Telegram bot，沒有也能用個人自己的 bot）。
5. 把 workers.dev 網址告訴大拇哥：大拇哥填本機 PUBLIC_WORKER_URL，
   hook 每 2 分鐘自動推送，公開頁即有即時資料；再實測建立個人設定＋
   測試通知送達後，才算上線。

## 給訪客（楊楊樹）的使用方式（部署後）
打開網址 →「我的通知」→「建立我的通知」（預設連7）→ 選門檻/模式/種別 →
串接自己管道（Discord webhook 最快）→ 儲存 → 按測試通知收到才算完成 →
「複製我的個人連結」存好，換手機靠它找回；個人碼/連結不要傳給別人。

## 量體控制
門檻下限連7、每日上限預設 50（可調 1–200）、同 IP 每日建個人設定上限 5、
測試通知 30 秒一次、只存個人碼雜湊＋設定＋本人填的管道憑證。
