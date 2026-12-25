# 彩球監測通知站：給所有 AI 的共同規則

Claude Code 和 Muse 都會改這個 repo，共用這一份。架構與更新紀錄見 `README.md`。用繁體中文（台灣）回覆。

- **開始前**先 `git fetch origin main` 並合併最新版，另一個 AI 可能剛推過。不強推，不拿本機舊檔覆蓋。
- **推上 `main` 就是上線**：Cloudflare 會自動部署 `worker.js`。
- **動手前看 `docs/SECURITY.md`**：真正在意的風險、不能碰的地方、可以放心做的事。
- **改完一律自查**：`node tests/verify.mjs`，做法與回報方式見 `.claude/skills/verify/SKILL.md`。「沒測」要照實回報，不算通過。
- 網頁包在 `worker.js` 的 `PAGE` 模板字串裡，裡面的反斜線要寫兩個，否則正規表示式會悄悄失效。
