#!/usr/bin/env python3
"""push_state.slim() 彙總形狀測試（合成資料，不需真實 state）。
跑法：python3 tests/test_slim.py（需上層有 monitor.py/notify_channels.py；
repo 單獨 checkout 時找不到上層模組會 SKIP）。"""
import gzip, json, sys
from pathlib import Path

BASE = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(BASE.parent))
sys.path.insert(0, str(BASE))
try:
    import push_state
except Exception as e:
    print(f"SKIP test_slim: {type(e).__name__} {e}")
    raise SystemExit(0)

def rows(n, super_num=50):
    out = []
    for i in range(n):
        nums = list(range(1, 21)) if i % 2 else list(range(61, 81))
        out.append({"time": "22:56", "period": str(100000 - i),
                    "numbers": nums, "super": super_num})
    return out

state = {"updated_at": "2026-12-23T22:56:00+08:00",
         "periods": {"oregon": "100000"}, "latest": {}, "errors": {},
         "coverage": {}, "streams": {}, "backtest_merged": {"all16": {}},
         "strategy": {"variants": [], "merged": {}, "direction": {},
                      "per_stream": {}, "history_n": {},
                      "simulator": {"defaults": {},
                                    "episodes_merged": {"5": [["大", 6, "w"],
                                                              ["小", 0, "t"]]},
                                    "episodes_per_stream": {}}}}
out = push_state.slim(state, {"oregon": rows(400)})
assert out["v"] == 2
assert [w["label"] for w in out["analysis"]["windows"]] == \
    ["一週", "一個月", "3 個月", "半年"]
assert [w["periods"] for w in out["analysis"]["periodWindows"]] == \
    [100, 300, 1000, 3000, 10000, 30000]
win = out["analysis"]["windows"][0]
assert len(win["combinedSame"]) == 7 and len(win["combinedSame"][0]) == 4
assert set(win["byDir"]) == {"大", "小", "單", "雙"}
assert len(win["perStreamSame"]) == 16
assert out["today"]["games"][0]["count"] > 0
assert len(out["today"]["streakSame"]) == 7
eps = out["analysis"]["simulator"]["episodes_merged"]["5"]
assert len(eps) == 2, eps  # 1 字元/episode 精簡編碼
payload = gzip.compress(json.dumps(out, ensure_ascii=False).encode())
assert len(payload) < 200_000
print(f"SLIM TESTS PASS (synthetic payload gzip {len(payload)} bytes)")

# live 不附 analysis 時不算 windows、today 照常；缺期斷 streak
live = push_state.slim(state, {"oregon": rows(400)}, include_analysis=False)
assert "analysis" not in live and live["today"]["games"][0]["count"] > 0
_gap_rows = [{"time": "22:56", "period": p, "numbers": list(range(61, 81)), "super": 50}
             for p in ("103", "102", "100")]
assert push_state._seqs({"oregon": _gap_rows})["oregon.sum.size"] == ["大", None, "大", "大"]
print("SLIM GAP+LIVE PASS")
