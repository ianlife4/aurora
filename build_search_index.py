#!/usr/bin/env python3
"""
stock-dash 上方搜尋框用的小索引 → search_index.json（Duet 優化08 SHELL-1，2026-12-28）。

為什麼另外產一份：Worker 免費版 CPU 10ms 上限，CB管理.html（4MB）、_monitor_data.json（1MB）
在 Worker 裡整包 parse 會超過；所以在 GHA（ipo-radar-daily，每天 2 次）先合併好，Worker 只讀這份小檔。
讀不到這份時 Worker 會退回舊做法（只抽 CB管理 SEED.stocks）。

來源（都在 aurora repo 本身，不連外）：
  1. CB/CB管理.html 的 SEED.stocks（上市櫃，有產業）＋ SEED.issuances（CB 代號 → 母股，當別名）
  2. ipo-radar/data.json（申請上市櫃）
  3. ipo-radar/esb.json（準備登錄興櫃／最近登錄）
  4. _monitor_data.json 的 auctions（IPO 競拍；CB 競拍不算，CB 代號已在 1）
以 4 碼股票代號去重，名稱以 1 為準，沒有才用後面的。
輸出：{"v":1,"rows":[[代號, 名稱, 產業或分類, "CB代號 CB名稱 ..."], ...]}，不含執行時間 → 內容沒變就不產生 commit。
"""
from __future__ import annotations

import json
import re
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent
OUT = ROOT / "search_index.json"


def load_json(p: Path):
    try:
        return json.loads(p.read_text(encoding="utf-8"))
    except Exception as e:
        print(f"::warning::search index: {p.name} 讀不到 ({type(e).__name__}: {e})")
        return None


def main() -> int:
    rows: dict[str, list] = {}   # code -> [name, ind, set(alias)]

    def put(code, name, ind=""):
        code = str(code or "").strip()
        name = str(name or "").strip()
        if not re.fullmatch(r"\d{4}[A-Z]?", code) or not name:
            return
        r = rows.get(code)
        if r is None:
            rows[code] = [name, ind or "", set()]
        elif not r[1] and ind:
            r[1] = ind

    seed = None
    try:
        h = (ROOT / "CB" / "CB管理.html").read_text(encoding="utf-8")
        i = h.index("const SEED = ")
        seed, _ = json.JSONDecoder().raw_decode(h, i + len("const SEED = "))
    except Exception as e:
        print(f"::warning::search index: CB管理 SEED 讀不到 ({type(e).__name__}: {e})")
    if seed:
        for code, s in (seed.get("stocks") or {}).items():
            put(code, s.get("name"), s.get("industry") or "")

    radar = load_json(ROOT / "ipo-radar" / "data.json") or {}
    for r in radar.get("rows") or []:
        put(r.get("code"), r.get("name"), "申請上市" if r.get("market") == "twse" else "申請上櫃")

    esb = load_json(ROOT / "ipo-radar" / "esb.json") or {}
    for r in esb.get("rows") or []:
        put(r.get("code"), r.get("name"), "興櫃登錄")

    mon = load_json(ROOT / "_monitor_data.json") or {}
    for a in mon.get("auctions") or []:
        if a.get("is_cb"):
            continue
        put(a.get("code"), a.get("name"), "IPO 競拍")

    # 5. 興櫃處置預警（另一個公開 repo 的 Pages；抓不到就跳過）：興櫃股票（例如 6990 華鉬）
    try:
        import urllib.parse
        import urllib.request
        url = "https://ianlife4.github.io/esb-warning/" + urllib.parse.quote("興櫃處置預警系統.html")
        req = urllib.request.Request(url, headers={"User-Agent": "aurora-search-index/1.0"})
        h = urllib.request.urlopen(req, timeout=60).read().decode("utf-8")
        i = h.index("const DATA = ")
        w, _ = json.JSONDecoder().raw_decode(h, i + len("const DATA = "))
        for s in w.get("stocks") or []:
            code = str(s.get("code") or "").split(".")[0]
            put(code, s.get("name"), ("興櫃 " + s["ind"]) if s.get("ind") else "興櫃")
    except Exception as e:
        print(f"::warning::search index: 興櫃處置預警讀不到 ({type(e).__name__}: {e})")

    # CB 代號、CB 名稱當別名（交換債 6 碼的 stockCode 是發行公司；標的那一邊 SEED 沒有欄位，先不做）
    if seed:
        for s in seed.get("issuances") or []:
            sc, cb = str(s.get("stockCode") or ""), str(s.get("cbCode") or "")
            if sc in rows and cb:
                rows[sc][2].add(cb)
                if s.get("name"):
                    rows[sc][2].add(str(s["name"]))

    if len(rows) < 1500:   # 主來源壞掉時不要用殘缺的索引蓋掉上一版
        print(f"::warning::search index 只有 {len(rows)} 檔，疑似來源壞掉，不覆寫")
        return 0
    out = {"v": 1, "rows": [[c, r[0], r[1], " ".join(sorted(r[2]))] for c, r in sorted(rows.items())]}
    OUT.write_text(json.dumps(out, ensure_ascii=False, separators=(",", ":")) + "\n", encoding="utf-8", newline="\n")
    print(f"[search-index] {len(rows)} 檔 → {OUT.name}")
    return 0


if __name__ == "__main__":
    try:
        sys.exit(main())
    except Exception as e:   # 旁支，不讓雷達排程紅燈
        print(f"::warning::search index 失敗: {type(e).__name__}: {e}")
        sys.exit(0)
