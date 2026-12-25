#!/usr/bin/env python3
"""把 monitor.py 的 state.json＋history_rows 瘦身彙總後推到網頁版 Worker KV。
彙總在 monitor 端算好（窗口/期數回測、策略摘要、模擬 episode 精簡編碼、
當日統計），不推原始大歷史；payload 目標 <200KB、推送頻率 120 秒不變。
憑證為認領制 collector token：本機產生、存 notify_secrets.env
（PUBLIC_COLLECTOR_TOKEN，chmod 600），Worker KV 只存 SHA-256 hash，
使用者不用兩邊對字串、不用安全頁連接器。token 缺失時靜默跳過。
PUBLIC_WORKER_URL 可由 notify_secrets.env 覆寫，預設正式站。"""
import gzip, hashlib, json, sys, time, urllib.request, urllib.error
from datetime import datetime, timedelta, timezone
from pathlib import Path

BASE = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(BASE))
from notify_channels import load_secrets
import monitor as mon

DEFAULT_URL = "https://keno-monitor.playhere888.workers.dev"
HOST = "keno-monitor.playhere888.workers.dev"
TAIPEI = timezone(timedelta(hours=8))
LENGTHS = list(range(3, 10))  # 空間版回測連 3–9
TIME_WINDOWS = [(7, "一週", "week"), (30, "一個月", "month"),
                (90, "3 個月", "3mo"), (183, "半年", "half")]
PERIOD_PRESETS = [100, 300, 1000, 3000, 10000, 30000]
EP_ALPHABET = "0123456789abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ"

def _cell(c):
    """回測 cell 精簡成 [decided, reversal, continuation, tie]，前端算 %/CI。"""
    if not c:
        return [0, 0, 0, 0]
    return [c.get("decided", 0), c.get("reversal", 0),
            c.get("continuation", 0), c.get("tie", 0)]

def _stat(s):
    if not s:
        return None
    return {"n": s.get("n"), "window": s.get("window"), "counts": s.get("counts"),
            "longest_same": s.get("longest_same"),
            "longest_same_val": s.get("longest_same_val"),
            "longest_alt": s.get("longest_alt")}

def _seqs(rows_by_game):
    """history rows（新到舊）→ {stream_id: seq 舊到新}，sum 只算一次。"""
    seqs = {}
    for gid, rows in (rows_by_game or {}).items():
        g = mon.GAMES.get(gid)
        if not g:
            continue
        chrono = list(reversed(rows))
        sums = [sum(r["numbers"]) for r in chrono]
        gaps = [mon.period_gap(chrono[i - 1]["period"], chrono[i]["period"], gid)
                if i else False for i in range(len(chrono))]
        for metric in g["metrics"]:
            for kind in ("size", "parity"):
                seq = []
                for r, sm, gap in zip(chrono, sums, gaps):
                    if gap:  # 缺期斷 streak，同 monitor.build_history
                        seq.append(None)
                    if metric == "sum":
                        if sm == 810:
                            seq.append(None)
                        elif kind == "size":
                            seq.append("大" if sm > 810 else "小")
                        else:
                            seq.append("單" if sm % 2 else "雙")
                    else:
                        sup = r.get("super")
                        if sup is None:
                            seq.append(None)
                        elif kind == "size":
                            seq.append("大" if sup >= 41 else "小")
                        else:
                            seq.append("單" if sup % 2 else "雙")
                seqs[f"{gid}.{metric}.{kind}"] = seq
    return seqs

def _window(seqs, label, days, slice_fn):
    """一個回測窗口：合併/方向別/16種個別 cells＋每種窗口統計。"""
    per, stream_stats = {}, {}
    for st in mon.STREAMS:
        seq = slice_fn(seqs.get(st["id"], []), st)
        per[st["id"]] = mon.backtest(seq, st["kind"], ns=LENGTHS)
        ws = mon.window_stats(seq, st["kind"], max(len(seq), 1))
        stream_stats[st["id"]] = {"n": ws["n"], "counts": ws["counts"],
            "longest_same": ws["longest_same"],
            "longest_same_val": ws["longest_same_val"],
            "longest_alt": ws["longest_alt"]}
    # 合併 cells（ns 3–9 自算，避免 merged_backtest 固定 3–10）
    def merge(ids, mode, n):
        tot = [0, 0, 0, 0]
        for i in ids:
            c = _cell(per[i][str(n)][mode])
            tot = [a + b for a, b in zip(tot, c)]
        return tot
    all_ids = [s["id"] for s in mon.STREAMS]
    size_ids = [s["id"] for s in mon.STREAMS if s["kind"] == "size"]
    parity_ids = [s["id"] for s in mon.STREAMS if s["kind"] == "parity"]
    by_dir = {}
    for val, ids in (("大", size_ids), ("小", size_ids),
                     ("單", parity_ids), ("雙", parity_ids)):
        cells = []
        for n in LENGTHS:
            tot = [0, 0, 0, 0]
            for i in ids:
                c = _cell(per[i][str(n)]["same_by_value"][val])
                tot = [a + b for a, b in zip(tot, c)]
            cells.append(tot)
        by_dir[val] = cells
    return {"label": label, "days": days,
            "combinedSame": [merge(all_ids, "same", n) for n in LENGTHS],
            "combinedAlt": [merge(all_ids, "alt", n) for n in LENGTHS],
            "byDir": by_dir,
            "perStreamSame": {i: [_cell(per[i][str(n)]["same"]) for n in LENGTHS]
                              for i in all_ids},
            "perStreamAlt": {i: [_cell(per[i][str(n)]["alt"]) for n in LENGTHS]
                             for i in all_ids},
            "streamStats": stream_stats}

def _today(rows_by_game, seqs, updated_at):
    """當日（台北 00:00 起）統計：以最新期時間為錨、間隔往回估每期時刻
    （同空間版作法；加拿大無時間以更新時刻估、標 estimated）。"""
    try:
        now = datetime.fromisoformat(updated_at)
    except Exception:
        now = datetime.now(TAIPEI)
    if now.tzinfo is None:
        now = now.replace(tzinfo=TAIPEI)
    now = now.astimezone(TAIPEI)
    today = now.date()
    games, counts = [], {}
    for gid, g in mon.GAMES.items():
        rows = (rows_by_game or {}).get(gid) or []
        estimated = gid == "canada_w"
        count = 0
        first = last = ""
        if rows:
            latest = rows[0]
            t = str(latest.get("time") or "")
            anchor = now
            if t.isdigit() and len(t) >= 12:  # 希臘 epoch ms
                anchor = datetime.fromtimestamp(int(t) / 1000, TAIPEI)
            elif ":" in t:
                hh, mm = t.split(":")[:2]
                anchor = now.replace(hour=int(hh), minute=int(mm),
                                     second=0, microsecond=0)
                if anchor > now + timedelta(minutes=10):
                    anchor -= timedelta(days=1)
            # 逐期往回：台灣 07:05 前停開，跳回前一日 23:55（同空間版）
            cursor = anchor
            times = []
            for _ in range(min(len(rows), g["draws_per_day"] + 60)):
                times.append(cursor)
                prev = cursor - timedelta(minutes=g["interval_min"])
                if gid == "taiwan" and prev.hour * 60 + prev.minute < 7 * 60 + 5:
                    prev = (prev - timedelta(days=1)).replace(hour=23, minute=55)
                cursor = prev
                if cursor.date() < today - timedelta(days=1):
                    break
            todays = [x for x in times if x.date() == today]
            count = len(todays)
            if todays:
                first = min(todays).strftime("%H:%M")
                last = max(todays).strftime("%H:%M")
        counts[gid] = count
        games.append({"game": gid, "name": g["name"], "count": count,
                      "firstTime": first, "lastTime": last,
                      "estimated": estimated})
    stream_stats = {}
    today_seqs = {}
    for st in mon.STREAMS:
        seq = seqs.get(st["id"], [])
        n = counts.get(st["game"], 0)
        tseq = seq[-n:] if n else []
        today_seqs[st["id"]] = tseq
        ws = mon.window_stats(tseq, st["kind"], max(len(tseq), 1))
        stream_stats[st["id"]] = {"n": ws["n"], "counts": ws["counts"],
            "longest_same": ws["longest_same"],
            "longest_same_val": ws["longest_same_val"],
            "longest_alt": ws["longest_alt"]}
    win = _window(today_seqs, "當日", 0, lambda seq, st: seq)
    return {"date": today.isoformat(), "computedAt": updated_at,
            "games": games, "streamStats": stream_stats,
            "streakSame": win["combinedSame"], "streakAlt": win["combinedAlt"]}

def _downsample(curve, points=60):
    if not curve or len(curve) <= points:
        return [round(x, 1) for x in (curve or [])]
    step = (len(curve) - 1) / (points - 1)
    return [round(curve[round(i * step)], 1) for i in range(points)]

# 策略摘要緊湊陣列（前端同序解碼，見 worker.js STRAT_IDX）：
# [episodes, settled, open, ep_win_pct, theory, wagered, pnl, roi_pct,
#  max_drawdown, max_consec_losing, worst_episode, sessions_closed, sl, tp, curve]
def _summary(s):
    if not s:
        return None
    st = s.get("sessions_sl_tp") or {}
    return [s.get("episodes"), s.get("settled"), s.get("open"),
            s.get("ep_win_pct"), s.get("ep_win_pct_theory"), s.get("wagered"),
            s.get("pnl"), s.get("roi_pct"), s.get("max_drawdown"),
            s.get("max_consec_losing_bets"), s.get("worst_episode"),
            st.get("sessions_closed"), st.get("sl_hit"), st.get("tp_hit"),
            _downsample(s.get("curve"))]

def _mini(s):
    # [settled, ep_win_pct, pnl]
    return [s.get("settled"), s.get("ep_win_pct"), s.get("pnl")] if s else None

def _strategy(strat):
    if not strat:
        return None
    merged = {n: {vid: {p: _summary(s) for p, s in payouts.items()}
                  for vid, payouts in variants.items()}
              for n, variants in (strat.get("merged") or {}).items()}
    direction = {label: {n: {vid: {p: _mini(s) for p, s in payouts.items()}
                             for vid, payouts in variants.items()}
                         for n, variants in by_n.items()}
                 for label, by_n in (strat.get("direction") or {}).items()}
    per_stream = {}
    for sid, v in (strat.get("per_stream") or {}).items():
        per_stream[sid] = {"name": v.get("name"), "history_n": v.get("history_n"),
            "by_n": {n: {vid: {p: _mini(s) for p, s in payouts.items()}
                         for vid, payouts in variants.items()}
                     for n, variants in (v.get("by_n") or {}).items()}}
    return {"variants": strat.get("variants"), "merged": merged,
            "direction": direction, "per_stream": per_stream,
            "history_n": strat.get("history_n")}

def _encode_episodes(eps):
    """episode [方向, 連輸, w/t/o] → 1 字元/個（連輸封頂 12，同空間編碼上限）。"""
    out = []
    for _dir, losses, end in eps or []:
        v = min(int(losses), 12) * 3 + {"w": 0, "t": 1}.get(end, 2)
        out.append(EP_ALPHABET[v])
    return "".join(out)

def _simulator(strat):
    sim = (strat or {}).get("simulator") or {}
    return {"defaults": sim.get("defaults"),
            "episodes_merged": {n: _encode_episodes(v) for n, v in
                                (sim.get("episodes_merged") or {}).items()},
            "episodes_per_stream": {
                sid: {n: _encode_episodes(v) for n, v in by_n.items()}
                for sid, by_n in (sim.get("episodes_per_stream") or {}).items()}}

def slim(s, rows_by_game=None, include_analysis=True):
    streams = {}
    for sid, st in (s.get("streams") or {}).items():
        streams[sid] = {k: st.get(k) for k in
                        ("name", "last", "same", "alt", "recent", "history_n")}
        streams[sid]["stats100"] = _stat(st.get("stats100"))
        streams[sid]["stats300"] = _stat(st.get("stats300"))
        streams[sid]["stats_week"] = _stat(st.get("stats_week"))
        streams[sid]["stats_month"] = _stat(st.get("stats_month"))
    # 舊版相容：backtest 連5–9 合併（新前端改用 windows）
    bt = {}
    for n, modes in ((s.get("backtest_merged") or {}).get("all16") or {}).items():
        if n in ("5", "6", "7", "8", "9"):
            bt[n] = {m: {"triggers": (modes.get(m) or {}).get("triggers"),
                         "reversal_pct": (modes.get(m) or {}).get("reversal_pct")}
                     for m in ("same", "alt")}
    try:
        import watchdog as _wd
        watchdog_snap = _wd.status_snapshot(fetch_space=True)
    except Exception:
        watchdog_snap = None
    out = {"updated_at": s.get("updated_at"), "periods": s.get("periods"),
           "watchdog": watchdog_snap,
           "latest": s.get("latest"), "errors": s.get("errors"),
           "coverage": s.get("coverage"),
           "streams": streams, "backtest": bt, "v": 2}
    if rows_by_game:
        seqs = _seqs(rows_by_game)
        out["today"] = _today(rows_by_game, seqs, s.get("updated_at"))
        # 分析彙總分拆：訪客開統計/分析分頁才載（/api/analysis），
        # 即時監控只載 live 部分，省流量與 KV 讀取量。
        # windows 只在附 analysis 時才算（live 每推重算白做約 0.2 秒，2026-12-24 修）
        if include_analysis:
            windows = []
            for days, label, wlabel in TIME_WINDOWS:
                windows.append(_window(
                    seqs, label, days,
                    lambda seq, st, w=wlabel: seq[-mon.window_draws(st["game"], w):]))
            out["analysis"] = {
                "windows": windows,
                "periodWindows": [
                    _window(seqs, f"近 {p:,} 期", 0,
                            lambda seq, st, p=p: seq[-p:]) | {"periods": p}
                    for p in PERIOD_PRESETS],
                "strategy": _strategy(s.get("strategy")),
                "simulator": _simulator(s.get("strategy")),
                "computed_at": s.get("updated_at")}
    return out

class NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, *args):
        raise RuntimeError("redirect refused")

def report(obj):
    line = json.dumps(obj)
    print(line)
    try:
        from datetime import datetime, timezone
        log = Path(__file__).resolve().parent / "push.log"
        with log.open("a", encoding="utf-8") as f:
            f.write(datetime.now(timezone.utc).isoformat() + " " + line + "\n")
    except Exception:
        pass

def main():
    secrets = load_secrets()
    token = secrets.get("PUBLIC_COLLECTOR_TOKEN")
    if not token:
        report({"public_push": "no_collector_token"})
        return 0
    url = (secrets.get("PUBLIC_WORKER_URL") or DEFAULT_URL).rstrip("/")
    state = json.loads((BASE / "state.json").read_text(encoding="utf-8"))
    rows = None
    try:
        hist_file = BASE / "history_rows.json.gz"
        if hist_file.exists():
            rows = json.loads(gzip.decompress(hist_file.read_bytes()).decode())
    except Exception:
        rows = None
    # 額度優化（2026-12-24）：只在開新期/資料變了才推送。指紋=期號+16種
    # streak+最新開獎；沒變不推不派送，心跳每 5 分鐘推一次防漏（觸發 Worker 補送暫時失敗的推播）（Worker 端
    # unchanged 也不寫）。analysis 彙總約 30 分鐘附一次。斯洛伐克 2 分鐘一期，
    # 全源正常時幾乎每推必變、即時性不退步；停開/來源故障時段省下空推。
    here = Path(__file__).resolve().parent
    live = slim(state, rows, include_analysis=False)
    fingerprint = hashlib.sha256(json.dumps(
        [live.get("periods"), live.get("streams"), live.get("latest")],
        ensure_ascii=False, sort_keys=True).encode()).hexdigest()
    meta_file = here / ".push_meta.json"
    try:
        meta = json.loads(meta_file.read_text())
    except Exception:
        meta = {}
    now_ts = time.time()
    unchanged = meta.get("fingerprint") == fingerprint
    heartbeat_due = now_ts - float(meta.get("last_push_ts") or 0) >= 300  # 5 分鐘心跳觸發 Worker 補送 retry
    # 推送退避（2026-12-25）：失敗後指數退避 30s→60→120→240→480→600 上限，
    # 退避期內沒變不推；資料有變且距上次嘗試 >=30 秒可提早試一次。
    next_retry = float(meta.get("next_retry_ts") or 0)
    if now_ts < next_retry and (unchanged or now_ts - float(meta.get("last_attempt_ts") or 0) < 30):
        report({"public_push": "retry_wait", "next_retry_in_sec": round(next_retry - now_ts)})
        return 0
    if unchanged and not heartbeat_due:
        report({"public_push": "skipped_unchanged"})
        return 0
    include_analysis = now_ts - float(meta.get("last_analysis_ts") or 0) >= 1800
    body_obj = slim(state, rows, include_analysis=include_analysis) if include_analysis else live
    payload = gzip.compress(json.dumps(body_obj, ensure_ascii=False).encode())
    req = urllib.request.Request(url + "/api/collector/state",
        data=payload,
        headers={"Content-Type": "application/json",
                 "Content-Encoding": "gzip",
                 "Authorization": f"Bearer {token}",
                 "User-Agent": "keno-monitor-collector/1.0"},
        method="POST")
    try:
        with urllib.request.build_opener(NoRedirect()).open(req, timeout=20) as r:
            body_text = r.read().decode("utf-8", "replace")
            meta["fingerprint"] = fingerprint
            meta["last_push_ts"] = now_ts
            meta["last_attempt_ts"] = now_ts
            meta["fail_streak"] = 0
            meta.pop("next_retry_ts", None)
            if include_analysis:
                meta["last_analysis_ts"] = now_ts
            try:
                meta_file.write_text(json.dumps(meta))
            except Exception:
                pass
            report({"public_push": "ok", "bytes": len(payload),
                    "unchanged": unchanged, "analysis": include_analysis,
                    "body": body_text[:200]})
    except Exception as e:
        streak = int(meta.get("fail_streak") or 0) + 1
        meta["fail_streak"] = streak
        meta["last_attempt_ts"] = now_ts
        meta["next_retry_ts"] = now_ts + min(30 * 2 ** (streak - 1), 600)
        try:
            meta_file.write_text(json.dumps(meta))
        except Exception:
            pass
        if isinstance(e, urllib.error.HTTPError):
            report({"public_push": f"http_{e.code}", "bytes": len(payload),
                    "fail_streak": streak, "next_retry_in_sec": round(meta["next_retry_ts"] - now_ts),
                    "body": e.read().decode("utf-8", "replace")[:200]})
        else:
            report({"public_push": f"error: {type(e).__name__}: {e}",
                    "fail_streak": streak, "next_retry_in_sec": round(meta["next_retry_ts"] - now_ts)})
    return 0

if __name__ == "__main__":
    raise SystemExit(main())
