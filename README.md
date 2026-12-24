# 彩球網頁版個人版（公開監控＋每人各自通知）

2026-12-23 使用者「一直錯誤」「改成網頁版 個人版」：Muse 空間協作者
（楊楊樹）開通知設定一直 SpaceActionError，改走公開網頁，不需 Muse 帳號。
擁有者既有連7＋專屬 Discord（空間版/本機 hook）完全不動、不共用憑證。

## 架構
```
monitor.py（單一真相來源，每2分鐘）→ push_state.py 瘦身狀態(~7KB)
  → Worker POST /api/collector/state（Bearer COLLECTOR_TOKEN）
  → KV 存狀態 → GET / 公開即時監控（16 種大小單雙、手機版面）
  → 逐個人訂閱者比對（門檻 3–12、預設連7、模式/16種篩選/策略開關、
    延續每期或只首次、每日上限預設50、去重 watermark）
  → 各自管道：Discord 自己 webhook／LINE 自己 OA userId+token（200則/月額度）／
    Telegram 共用 bot 或自己 bot+chat／WhatsApp 自己號碼+CallMeBot（第三方不保證）
  → Telegram bot 訂閱（第一階段 /start 等指令）保留不變
```
個人識別：伺服器產生個人碼（KV 只存 SHA-256 雜湊），存瀏覽器＋個人連結
（`?code=…&tab=me`），換手機靠連結找回。憑證存 KV、UI 遮罩尾碼、API 不回明文；
每管道測試通知（30 秒限一次）、派送失敗只記該管道狀態、他人設定隔離。
無下注連結、不代下單；18+ 警語與著作財產權常駐。

## 已完成（2026-12-23，程式完成；repo 已建、檔案已推、KV keno-public 已建並填入 wrangler.toml，Worker 名 keno-monitor）
- worker.js 單檔：公開頁（即時監控／我的通知兩分頁）、/api/state、
  /api/me 建立/讀取/儲存/刪除/測試、collector 逐人派送、TG webhook。
- tests/test_worker.mjs 全過：個人 CRUD、遮罩不回明文、門檻比對、去重、
  測試限流、他人隔離、collector 派送與重推不重發。
- 本機實抓驗證：/health、/api/state（真實 16 種）、建立個人設定、
  手機寬度 390px 截圖兩分頁可讀不重疊。
- 部署查證：Cloudflare 連接器 workers/scripts 403、KV 401，仍不能代部署；
  GitHub App 不能建 repo。以下使用者步驟不可省。

## 部署（還差使用者這幾步，其餘大拇哥做）
1. 建 GitHub public repo（實際 repo 名 keno-monitor）——建好告訴大拇哥，
   由大拇哥推本資料夾（worker.js、wrangler.toml、README、tests）。
2. ✅ Cloudflare Workers Builds 專案 `keno-monitor` 已連 repo（首次部署因 KV id 佔位失敗，預期）。
3. ✅ KV namespace `keno-public` 已建，id 已填回 wrangler.toml（binding 名稱 KV）並推送，自動重新部署。
4. ✅ collector token 改認領制（2026-12-23）：使用者不用再填
   COLLECTOR_TOKEN、不用安全頁連接器。POST /api/collector/claim 僅在
   wrangler vars CLAIM_OPEN=1 且 KV 無 hash 時接受一次，KV 只存
   SHA-256 hash，auth 只比 KV hash（env COLLECTOR_TOKEN 已移除不用，
   後台舊 secret 不一致也不影響）。本機 claim_collector.py 產生 token
   存 notify_secrets.env（chmod 600）並認領，認領後 CLAIM_OPEN 推 0
   關閉窗口。TG_BOT_TOKEN／TG_WEBHOOK_SECRET／TG_BOT_USERNAME 選填。
5. 把 workers.dev 網址告訴大拇哥：大拇哥填本機 PUBLIC_WORKER_URL，
   hook 每 2 分鐘自動推送，公開頁即有即時資料；再實測建立個人設定＋
   測試通知送達後，才算上線。

## 給訪客（楊楊樹）的使用方式（部署後）
打開網址 →「我的通知」→「建立我的通知」（預設連7）→ 選門檻/模式/種別 →
串接自己管道（Discord webhook 最快）→ 儲存 → 按測試通知收到才算完成 →
「複製我的個人連結」存好，換手機靠它找回；個人碼/連結不要傳給別人。

## 量體控制
門檻 3–12、每日上限預設 50（可調 1–200）、同 IP 每日建個人設定上限 5、
測試通知 30 秒一次、只存個人碼雜湊＋設定＋本人填的管道憑證。

## 2026-12-23 22:37 更新：畫面改與空間版一致＋推送卡點
- 使用者「網頁跟空間做的不一樣。要一樣的」：網頁版已改深色底、頁首說明＋
  立即刷新、紅色 18+ 警語卡、四分頁（即時監控／統計／分析／通知設定）、
  KPI 卡、5 遊戲最新期號、16 種 streak 排序清單＋卡片、統計（近300期分布/
  最長連期）、分析（回測連5–9 反轉率）、通知設定最上方「我的通知」；
  差別只留個人碼身分（不顯示擁有者摘要）。commit ea934ef、2a69e51 已推
  GitHub 並實抓正式站部署生效；個人建立→刪除流程正式站實測 200。
  統計當日/週/月切換、分析依期間/模擬下單等空間版進階圖表尚未移植。
- 推送仍未接通：custom.keno-collector 連接器未註冊（安全頁未完成存入），
  本機舊 PUBLIC_COLLECTOR_TOKEN 實測 collector 回 401（與 Cloudflare secret
  不一致或 secret 未存）；push_state.py 已改走連接器 Bearer surrogate＋
  User-Agent（無 UA 會被 Cloudflare 403/1010 擋）、預設正式站 URL，
  hook keno-streak-gate 每 120 秒已含 push_state。使用者完成安全頁存入
  與 Cloudflare 同一組 token 後，實測推送＋/api/state 16 種才算上線。
- 2026-12-23 22:48 更新：安全頁已存入、custom.keno-collector 已註冊，
  連接器文件/helper 已建（~/workspace/custom-connectors/custom.keno-collector/）。
  直接推送與 hook dry-run 實測 surrogate 都有帶上（hook 環境可用），
  但 Worker 仍回 401 unauthorized，/api/state streams 仍空——代表
  Cloudflare COLLECTOR_TOKEN secret 未存或與安全頁那組不一致。
  push_state 現在每次結果寫入 public/push.log。使用者把 Cloudflare 那邊
  改成與安全頁同一組字串後，hook 120 秒內自動推送，再驗 16 種。
  正式站 HTML 390px 四分頁逐一點擊無溢出已驗（本機渲染正式站 HTML）。
- 2026-12-23 22:57 更新：使用者說舊憑證卡不行，改開 custom.keno-collector-v2
  安全連結重存並已連接；push_state.py 與 helper 已改指向 v2（舊 v1 不再用，
  文件在 ~/workspace/custom-connectors/custom.keno-collector-v2/）。22:55 直接
  推送與 hook 下一輪（22:55:52）仍回 401、/api/state streams 仍空——
  Worker auth 為 exact Bearer 比對，代表 Cloudflare COLLECTOR_TOKEN 仍未存、
  未部署生效，或與 v2 安全頁字串不一致（注意前後空白）。待使用者確認
  Cloudflare 那邊存的是 v2 同一組並已部署，hook 120 秒內自動再推驗證。

## 2026-12-23 23:xx 更新：與空間版完全一致＋全站偵錯
- 使用者「希望可以跟空間的模式一模壹樣」＋「另外偵測優化。Bug」：網頁版
  對照空間版原始碼（cai-qiu-jian-ce-tong-zhi-zhan 四分頁）逐區塊補齊——
  明亮/深色自動主題（同空間 CSS 變數）、頁首/警語卡/吸頂分頁、即時監控
  （KPI、策略訊號卡、5 遊戲期號＋開獎倒數、streak 排行、監測卡摺疊含
  篩選/遊戲卡/路單/通知紀錄/判定與來源）、統計（當日/一週/一個月切換、
  比例條、各遊戲期數、streak 分布、16 種明細、覆蓋卡）、分析（回測依期間
  一週–半年＋依期數快選 100–30,000、反轉率折線＋95%CI、方向別、分布與
  比例、16 種個別；策略 KPI/賠率/打法/連3–9 表/資金曲線/方向別與個別；
  模擬下單輸入/KPI/注額表/實際觸發/本金曲線）、通知設定（我的通知：
  門檻 3–12 預設連7、接近警示、模式、策略連3–9＋打法、要通知的彩球、
  彩球顯示／通知選擇、五管道含站內紀錄、清除憑證、測試限流、我的通知
  紀錄、吸底儲存列）、頁尾六項警語＋健康檢查入口（偵測程式＋前端檢查＋
  操作建議）。唯一保留差異：個人碼身分、每人串自己管道、不顯示擁有者
  摘要/憑證；另保留每日上限/延續開關防洗版。回測自訂期數網頁版為
  collector 預算快選檔位（不推原始大歷史）；判定與來源不放投注站連結。
- collector slim() 擴充彙總：live（streams/today/coverage，約 19KB）與
  analysis（窗口/期數回測、策略摘要陣列、模擬 episode 1 字元編碼，約
  284KB）分拆 KV，訪客開統計/分析才載 analysis；gzip 傳輸約 66KB、
  推送頻率 120 秒不變（KV 寫入約 720 次/日，免費額度內）。
- 偵錯：tests/sweep.mjs 保留可重跑（合成彙總餵假 KV、外部管道 stub，
  390＋1280 逐鍵實點四分頁/監測卡/統計分析切換/建立儲存測試限流連結
  刪除/錯誤個人碼/健康檢查/空資料狀態，量溢出/破圖/按鍵名稱/console
  錯誤/載入時間）；tests/test_worker.mjs 擴充門檻 3–12、策略手數、
  inapp 紀錄、gzip collector、health、client 語法防回歸；
  tests/test_slim.py 驗彙總形狀。sweep 抓到並修：PAGE 模板跳脫引號致
  client 語法錯誤整頁空白、episode 編碼測試字串、mergeChannels 未送
  inapp 誤關站內紀錄。
- 推送 401 仍在（push.log 最後 2026-12-23 22:55 http_401）：COLLECTOR_TOKEN
  兩邊不一致待使用者處理，UI 不依賴推送先行，本機以真實 state 渲染驗證。

## 2026-12-23 23:19 更新：collector token 認領制上線
- 使用者「改新的」：兩邊對字串多輪 401，改架構消除對字串步驟。
  claim-on-first-use 已部署並認領成功（claim http_200），隨即推
  CLAIM_OPEN=0 關閉窗口；二次認領拒（409）、錯誤 token 401、
  tests 補 claim 流程全過、sweep 76 PASS 不退步。
- push_state.py 改讀本機 PUBLIC_COLLECTOR_TOKEN 推送，不再依賴
  custom.keno-collector 連接器；舊安全頁連接器不再需要。

## 2026-12-24 07:27 更新：站內紀錄標籤不誤導＋測試當下可見
- 使用者按「站內／Muse 聊天」測試通知回「沒收到」：根源是 inapp 只寫入
  頁面下方「我的通知紀錄」（deliveries），不會推 Muse 聊天/手機，標籤誤導
  且紀錄不在當下視野。實查訂閱者 1 人、07:26 推送 profiles=1，紀錄有寫入。
- 修：管道改名「站內紀錄」，說明講清只記本頁、不推 Muse 聊天/手機、開著
  頁面才即時更新；按測試通知後自動捲到 #notify-records 並高亮最新一筆
  （「剛收到」徽章），訊息改「已寫入下方紀錄，已捲到紀錄給你確認」。
- sweep 補站內標籤不誤導＋測試紀錄捲入視野案例，78 PASS / 0 FAIL；
  test_worker 補頁面標籤/捲動斷言與 deliveries 內容斷言，全過。

## 2026-12-24 07:27–07:33 更新：站內紀錄白話＋個人碼不失效＋PWA 手機跳通知
- 站內測試「沒收到」根源：inapp 只寫頁面下方紀錄、標籤「站內／Muse 聊天」
  誤導。改名「站內紀錄」，通知設定頁文案改白話（每管道一句話講清在哪
  收到：站內只在這頁看、Discord/LINE/Telegram/WhatsApp 手機跳通知要串
  自己的；個人碼=鑰匙、複製個人連結備份；按鈕加用途註記）。按測試後
  自動捲到紀錄區並高亮最新一筆。
- 個人碼短時間變無效根源（伺服器訂閱還在，07:30 profiles=1）：前端
  loadMe 任何非 200 就清掉本機碼，網址/貼上找回未驗證就覆寫好碼。修：
  讀不到重試 3 次且永不清碼、網址碼驗證成功才存、壞連結自動改用原本
  設定、貼錯碼保留原設定、碼另存 cookie 備份、未備份個人連結主動提醒。
  sweep 補建立→重整→壞連結找回案例。
- PWA：/manifest.webmanifest（standalone、192/512 icon）、/sw.js
  （push showNotification、點擊開通知設定）、apple-touch-icon、加入
  主畫面引導（iOS Safari 分享→加入主畫面；in-app browser 明講不行、
  改用 Safari/Chrome；Android beforeinstallprompt 按鈕）。
- Web Push：VAPID 私鑰只存 KV（collector 認證端點寫入，不進 repo/聊天），
  訂閱綁個人碼（每人最多 5 裝置、失效 404/410 自動清理）；站內管道開啟
  時達標與測試通知都發 Web Push（RFC8291 aes128gcm，加密往返測試全過）。
  未授權/不支援狀態白話顯示。真機鎖屏顯示待使用者加入主畫面後實測確認。
- sweep 88 PASS / 0 FAIL（390＋1280，含 PWA manifest/SW/icon、加入主畫面
  引導、站內可見性、重整/壞連結）；test_worker/test_slim 全過。

## 2026-12-24 07:49 更新：儲存完操作列自動關閉＋全站 sweep
- 使用者圈起通知設定頁底部固定操作列說「儲存完 關閉」：儲存列改為只有
  未儲存變更時才出現（草稿與已存快照比對，含憑證輸入/清除/每日上限），
  儲存成功或改回原設定自動收起，另加「還原」；複製個人連結/取消訂閱移
  到一般卡片不吸底；儲存/測試訊息改短暫 toast（約 3.5 秒自動消失）。
- 順修：按測試通知重新載入紀錄時會洗掉未儲存草稿，改保留草稿變更。
- 使用者 07:50 確認手機跳通知測試成功（真機實測通過）。
- sweep 補儲存列出現/收起、連結取消不在固定列、訊息自動消失案例，
  102 PASS / 0 FAIL（390＋1280）；test_worker 全過。

## 2026-12-24 07:54 更新：公開版取消帳號入口（裝置自動身分）
- 使用者定版「公開版應該就不用個人帳號了」「取消入口」：拿掉建立我的
  通知/貼碼找回入口與備份提醒橫幅。第一次打開通知設定自動建立裝置
  身分（本機儲存＋cookie 備援），設定直接可改、自動儲存（憑證輸入仍
  按儲存列確認）；開啟手機跳通知一鍵完成。
- 換手機備份藏進「進階：換手機備份／取消訂閱」摺疊，不稱帳號/個人碼，
  不擋主要流程。既有訂閱者以原裝置身分載入，設定與推播訂閱相容保留；
  暫時讀不到不另建新身分，避免遺失。自動建立同網路上限 5→20/日防濫建。
- 全站 sweep（390＋1280）104 PASS / 0 FAIL：首次免建立、自動儲存收起
  操作列、進階備份、取消後重新開啟、PWA/推播/重整/壞連結；順修憑證
  儲存後操作列不關、取消確認鈕被摺疊藏住兩 bug。test_worker 全過。

## Cloudflare 免費額度（2026-12-24 查證）
Workers 100,000 requests/日；KV read 100,000/日、write/delete/list 各 1,000/日、
儲存 1GB；每日 00:00 UTC（台北 08:00）重置，帳號共用（其他 Worker 也算）。
collector 每 2 分鐘推送原本每次 2 write（state+analysis）+2 list（me:/sub:），
全天 720 次 = write/list 各 1,440 必爆。2026-12-24 優化：派送名單改索引 key
（idx:me/idx:sub）不再 list、analysis 每 15 次推送（約 30 分鐘）才附且內容
未變不重寫、資料未變不寫 state 不重派送。優化後估算 write 約 770–900/日
（state 720+analysis 48+通知 profile）、list 約 0、read 約 5,000/日。

### 額度優化二期（2026-12-24 使用者選「兩個都做」）
1. 只在開新期/資料變了才推送：push_state.py 指紋（期號+16種 streak+最新開獎）
   未變不推不派送，心跳 15 分鐘一次防漏；analysis 約 30 分鐘附一次。
   斯洛伐克 2 分鐘一期，全源正常時幾乎每推必變（約 720 推/日），即時性不退步；
   停開/來源故障時段省空推。
2. 資料層 KV→D1：wrangler.toml [[d1_databases]] binding DB（database_name
   keno-monitor-db，部署自動建置）；Worker store() shim 以 kv_store 表存原
   key-value 格式，D1 讀不到回退 KV 並回填、delete 墓碑防復活，舊訂閱者
   設定/推播/VAPID 零遺失遷移。D1 免費寫入 100,000/日（KV write 1,000/日的
   100 倍）；遷移後 KV 只剩回退讀取，write 約 0。/health 回 storage 欄位查證。

### 即時性：開獎時刻對齊抓取＋頁面倒數刷新（2026-12-24 使用者同意）
後台 hook keno-streak-gate 改 15 秒 poll，`draw_gate.py`（本機，不在 repo）
依各彩種開獎邊界決定抓取：斯洛伐克 2 分鐘（偶數分鐘）、Oregon 4 分鐘
（分鐘%4=0）、台灣/希臘 5 分鐘（分鐘%5=0），邊界後 10 秒抓（等來源公布），
沒進新期每 15 秒 retry 上限 3 次（停開/故障 >30 分鐘不排 retry），
100 秒保底、15 分鐘心跳；加拿大來源無時間欄搭其他彩種抓取。
有變才推、D1 額度優勢不變；延遲量測記在 .draw_gate_state.json log。
網頁版平常 60 秒刷新，接近任一彩種開獎倒數歸零時 5 秒短刷（上限 6 次，
刷到新期停），頁面 hidden 暫停、回前景立即刷；/api/state 快取改 5 秒。
最新期號時間欄統一轉台北：希臘 epoch ms、斯洛伐克來源 UTC+4（+4h）。
sweep 108 PASS、test_worker 倒數案例、test_draw_gate 對齊案例全過。

### 程式清理與優化（2026-12-24）
- 模擬/解碼、打法清單、管道清單前後端只留一份：`decodeEpisodes`／`simulateEpisodes`
  直接嵌進 PAGE，函式內不得引用外部變數或宣告具名內部函式（部署打包會壞）。
- PAGE 是模板字串，正規式反斜線要寫兩個（`\\d`）；少一個不會報錯但會靜默失效，
  開獎倒數與監測卡名稱曾因此錯誤，test_worker 已加防回歸。
- 短刷改依各來源上一期「開獎到上線」實際延遲開始，停開超過 30 分鐘的遊戲不驅動。
- 首頁帶 ETag（沒改版回 304）；/api/analysis 直接轉出已存 JSON 不重新序列化。

### 通知即時與省 LINE 則數（2026-12-24）
- 每個訂閱者的所有管道同時送、各自 8 秒逾時（WhatsApp 12 秒）；暫時性失敗馬上補送一次，
  仍失敗就記在 `profile.retry`，下次推送只補那個管道，且只補目前仍成立的命中。
  4xx（憑證錯、Webhook 已刪、LINE 月額度用完）不補送。舊資料沒有 retry 欄位，不會重送歷史。
- LINE 帶 X-Line-Retry-Key，同一則重送不重複扣則數；同一次推送的多筆命中合成一則。
- 新設定 `lineBackup`（預設關）：手機推播送出就不送 LINE，推播沒送出才由 LINE 補上。
- `/api/me/line-quota` 只回 LINE 官方的上限與已用則數，讀不到顯示「資料不足」。
- 頁面短刷：前 2 次隔 5 秒、之後隔 10 秒，每期最多 8 次。
- 已知限制：Workers 免費版每次請求的對外連線與 D1 查詢次數有上限，訂閱者到數十人前要改批次讀取。
