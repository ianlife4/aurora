"""準備登錄興櫃「財報表格＋同業比較」: 公司概況資料 PDF 的財報表 + FinMind 同業 → ipo-radar/esb_fin.json

目前只試做 FIN_CODES 裡的公司 (2026-12-27 從 7974 數聯資安開始); 要多做一家就把代號加進去。

1. PDF 表格 (PyMuPDF find_tables, 只支援文字版 PDF; 掃描檔先不做):
     損益表 (近五年 + 申請年度自結)、資產負債表、財務比率、主要產品營收比重。單位千元。
     拉完用算式驗算 (毛利率、資產=負債+權益、流動比率…), 對不起來的寫進 checks.bad 顯示在頁面上。
     同一份 PDF 只解析一次 (結果就存在 esb_fin.json, 用 pdf 網址 + PARSER_VER 判斷)。
2. 同業 = 承銷商在同一份 PDF「與已上市櫃同業之本益比比較」列的採樣同業 (「股票代號NNNN」), 不自己挑。
3. 同業財報/股價/本益比、興櫃股價: FinMind (token 走環境變數 FINMIND_TOKEN, 本機退回
     CB/automation/finmind_token.txt, 與 CB 腳本同一套)。股數: 證交所/櫃買公司基本資料。
     ⚠ FinMind 損益表是「單期」值: 有季報的是單季, 只有半年報的 12/31 是下半年, 只有年報的 12/31 是全年
       → 只要該年有 12/31, 全年 = 該年各期加總。
4. 口徑: 本益比一律「現在股價 × 目前股數 ÷ 稅後淨利」, 四家同一種算法; 本公司沒有近四季, 用自結月數年化並標明。

任何一家抓失敗就保留上一版那一家, 不寫半套。Idempotent: 內容沒變就不改檔。
"""
import datetime, json, os, re, statistics, subprocess, sys, tempfile

import fetch_esb_register as E          # 同一套 session / 券商官方清單 / 時區

FIN_CODES = ["7974"]
PARSER_VER = 2
HERE = os.path.dirname(os.path.abspath(__file__))
OUT = os.path.join(HERE, "esb_fin.json")
FINMIND = "https://api.finmindtrade.com/api/v4/data"
TOKEN_FILE = os.path.join(HERE, "..", "CB", "automation", "finmind_token.txt")


# ---------------------------------------------------------------- PDF 表格
def clean(c):
    return re.sub(r"\s+", "", c or "").replace("（", "(").replace("）", ")")


def number(c):
    """'(118)' → -118, '-' / 空白 → None"""
    s = clean(c).replace(",", "").rstrip("%")
    m = re.fullmatch(r"(\()?(-?\d+(?:\.\d+)?)\)?", s)
    if not m:
        return None
    v = float(m.group(2))
    v = -v if m.group(1) else v
    return int(v) if v == int(v) and "." not in s else v


# PDF 文字層有疊字/漏字, 欄名統一成標準寫法 (沒列到的保留原字)
LABELS = [
    (r"現金股利", "現金股利(元)"), (r"資本公?積轉增", "股票股利－資本公積(元)"), (r"盈餘轉增", "股票股利－盈餘(元)"),
    (r"^基.*長期投資", "基金及長期投資"), (r"^長期股權投資.*跌價", "長期股權投資未實現跌價損失"),
    (r"^每股盈餘", "每股盈餘(元)"), (r"^毛利率", "毛利率(%)"), (r"^流動比率", "流動比率(%)"), (r"^負債比率", "負債比率(%)"),
]


def label(parent, sub):
    s = parent + ("－" + sub if sub else "")
    for pat, name in LABELS:
        if re.search(pat, sub or parent) or re.search(pat, s):
            return name
    return s


def period(c):
    """'115年截至10月份止(自結數)(註1)' → ('115年1–10月自結', 115, 10); '114年' → ('114年', 114, 12)"""
    m = re.search(r"(\d{2,3})年", c)
    if not m:
        return None
    y = int(m.group(1))
    mm = re.search(r"(\d{1,2})月", c[m.end():])
    if mm:
        return ("%d年1–%s月%s" % (y, mm.group(1), "自結" if "自結" in c else ""), y, int(mm.group(1)))
    return ("%d年" % y, y, 12)


def kind_of(grid):
    t = "".join(clean(c) for r in grid for c in r)
    if "每股盈餘" in t and "營業收入" in t:
        return "is"
    if "資產總" in t and "負債" in t:
        return "bs"
    if "流動比率" in t:
        return "fr"
    if re.search(r"[佔占]總營收", t):
        return "mix"
    return None


TITLE = {"is": "損益表", "bs": "資產負債表", "fr": "財務比率", "mix": "主要產品營收比重"}


def parse_fin(path):
    import pymupdf
    doc = pymupdf.open(path)
    tabs, last = {}, None
    text = "\n".join(p.get_text() for p in doc)
    for pno, page in enumerate(doc, 1):
        for t in page.find_tables().tables:
            grid = t.extract()
            k = kind_of(grid)
            if k == "mix" and k not in tabs:
                rows = []
                for r in grid:
                    ns = [n for n in (number(c) for c in r[1:]) if n is not None]
                    if clean(r[0]) and len(ns) >= 2:
                        rows.append({"l": clean(r[0]), "v": ns[-2:]})
                if rows:
                    tabs[k] = {"id": k, "title": TITLE[k], "page": pno, "cols": ["營收金額(千元)", "比重(%)"], "rows": rows}
                last = None
                continue
            if k in ("is", "bs", "fr") and k not in tabs:
                hi = next((i for i, r in enumerate(grid) if sum(bool(period(clean(c))) for c in r) >= 2), None)
                if hi is None:
                    continue
                ci = [i for i, c in enumerate(grid[hi]) if period(clean(c))]
                ps = [period(clean(grid[hi][i])) for i in ci]
                tabs[k] = {"id": k, "title": TITLE[k], "page": pno, "cols": [p[0] for p in ps],
                           "per": [[p[1], p[2]] for p in ps], "rows": []}
                last = (k, ci, len(grid[0]))
                body = grid[hi + 1:]
            elif k is None and last and len(grid[0]) == last[2] and pno == tabs[last[0]]["page"] + 1:
                body = grid                                # 表格跨頁的下半段 (沒有表頭、欄數相同)
            else:
                continue
            k, ci, _ = last
            parent = ""
            for r in body:
                if r[0] is not None:
                    parent = clean(r[0])
                sub = "".join(clean(c) for c in r[1:ci[0]])
                vals = [number(r[i]) for i in ci]
                if not any(clean(r[i]) for i in ci):
                    continue                               # 直排的「財/務/比/率」空列
                name = label("" if k == "fr" and sub else parent, sub).strip("－")
                if name:
                    tabs[k]["rows"].append({"l": name, "v": vals})
    return {"tables": [tabs[k] for k in ("is", "bs", "fr", "mix") if k in tabs], "peer": parse_peers(text)}


def parse_peers(text):
    """承銷商訂認購價時用的採樣同業本益比表"""
    t = E.norm(text)
    codes = list(dict.fromkeys(re.findall(r"股票代[號碼][:：]?(\d{4})", t)))
    # 表格列: 「7765中華資安 19.49 20.66 20.70 20.28」(最後一個是平均)
    flat = re.sub(r"\s+", " ", text)
    rows = []
    for m in re.finditer(r"(?:(\d{4}) ?)?([\u4e00-\u9fff][\u4e00-\u9fffA-Za-z*\-－]{1,11})((?: \d{1,3}\.\d{2}){4})(?! \d{1,3}\.\d)", flat):
        rows.append({"code": m.group(1) or "", "name": m.group(2), "pe": [float(x) for x in m.group(3).split()]})
    rows = [r for r in rows if r["code"] in codes or re.search(r"上市|上櫃", r["name"])]
    out = {"codes": codes, "rows": rows}
    m = re.search(r"介於(\d+(?:\.\d+)?)[~～至-](\d+(?:\.\d+)?)倍", t)
    if m:
        out["range"] = [float(m.group(1)), float(m.group(2))]
    m = re.search(r"\((\d{3}年\d{1,2}月)[~～至-](\d{3}年)?(\d{1,2}月)\)", t.replace("（", "(").replace("）", ")"))
    if m:
        out["period"] = m.group(1) + "–" + (m.group(2) or "") + m.group(3)
    return out


def parse_isolated(blob):
    """PyMuPDF find_tables 遇到怪 PDF 會直接 segfault (見 fetch_esb_register) → 一樣丟子程序"""
    fd, path = tempfile.mkstemp(suffix=".pdf")
    try:
        with os.fdopen(fd, "wb") as f:
            f.write(blob)
        p = subprocess.run([sys.executable, os.path.abspath(__file__), "--parse", path], capture_output=True,
                           timeout=300, env=dict(os.environ, PYTHONIOENCODING="utf-8"))
        out = p.stdout.decode("utf-8", "replace").strip().splitlines()
        if p.returncode != 0 or not out:
            raise RuntimeError("PDF 解析子程序結束碼 %d %s" % (p.returncode, p.stderr.decode("utf-8", "replace")[-200:]))
        return json.loads(out[-1])
    finally:
        os.unlink(path)


def tab(tabs, k):
    return next((t for t in tabs if t["id"] == k), None)


def row(t, name):
    """欄名開頭相符的第一列 (「負債總額－分配前」用「負債總額」就找得到分配前)"""
    return next((r["v"] for r in (t or {}).get("rows", []) if r["l"].startswith(name)), None)


def run_checks(tabs):
    """用表上其他數字驗算, 抓 OCR/對欄錯誤。回 (通過數, 不符清單)"""
    ok, bad = 0, []

    def chk(what, got, want, tol):
        nonlocal ok
        if got is None or want is None:
            return
        if abs(got - want) <= tol:
            ok += 1
        else:
            bad.append("%s：表上 %s、驗算 %.2f" % (what, got, want))

    i, b, f, x = (tab(tabs, k) for k in ("is", "bs", "fr", "mix"))
    g = lambda t, n, c: (row(t, n) or [None] * 20)[c]
    if i:
        for c, name in enumerate(i["cols"]):
            rev, gp, gm = g(i, "營業收入", c), g(i, "營業毛利", c), g(i, "毛利率", c)
            chk(name + "毛利率", gm, gp / rev * 100 if rev and gp is not None else None, 0.02)
            op, a, e, pt = (g(i, n, c) for n in ("營業損益", "營業外收入", "營業外支出", "稅前損益"))
            if op is not None:                             # 營業外支出有的公司寫負數、有的寫正數
                want = [op + (a or 0) + s * abs(e or 0) for s in (-1, 1)]
                chk(name + "稅前損益", pt, min(want, key=lambda w: abs(w - (pt or 0))), 2)
    if b:
        for c, name in enumerate(b["cols"]):
            li, eq = g(b, "負債總額", c), g(b, "股東權益總額", c)
            chk(name + "資產＝負債＋權益", g(b, "資產總額", c), li + eq if li is not None and eq is not None else None, 2)
    if b and f:
        for c, name in enumerate(f["cols"]):
            if name not in b["cols"]:
                continue
            j = b["cols"].index(name)
            ca, cl, li, ta = (g(b, n, j) for n in ("流動資產", "流動負債", "負債總額", "資產總額"))
            chk(name + "流動比率", g(f, "流動比率", c), ca / cl * 100 if ca and cl else None, 0.1)
            chk(name + "負債比率", g(f, "負債比率", c), li / ta * 100 if li is not None and ta else None, 0.1)
    if x and x["rows"][-1]["l"].startswith("合"):
        chk("產品營收合計", x["rows"][-1]["v"][0], sum(r["v"][0] for r in x["rows"][:-1]), 2)
    return ok, bad


# ---------------------------------------------------------------- FinMind
def token():
    t = os.environ.get("FINMIND_TOKEN", "").strip()
    if not t and os.path.exists(TOKEN_FILE):
        with open(TOKEN_FILE, encoding="utf-8") as f:
            t = f.read().strip()
    return t


def fm(ds, code, start):
    h = {"Authorization": "Bearer " + token()} if token() else {}
    r = E.S.get(FINMIND, params={"dataset": ds, "data_id": code, "start_date": start}, headers=h, timeout=60)
    j = r.json()
    if r.status_code != 200 or j.get("status") != 200:
        raise RuntimeError("FinMind %s %s: %s %s" % (ds, code, r.status_code, str(j.get("msg"))[:60]))
    return j.get("data") or []


IS = {"rev": "Revenue", "gp": "GrossProfit", "op": "OperatingIncome", "ni": "IncomeAfterTaxes", "eps": "EPS"}
BS = {"ta": "TotalAssets", "li": "Liabilities", "eq": "Equity", "ca": "CurrentAssets", "cl": "CurrentLiabilities"}


def company(code, basics, today):
    """一家公司: 現價、各年損益 (元)、近四季、今年累計、年底資產負債"""
    y0 = "%d-01-01" % (today.year - 5)
    px = [p for p in fm("TaiwanStockPrice", code, str(today - datetime.timedelta(days=20))) if p.get("close")]
    if not px:
        raise RuntimeError("%s 近 20 天沒有成交價" % code)
    b = basics.get(code) or {}
    if not b.get("shares"):
        raise RuntimeError("%s 查不到已發行股數" % code)
    o = {"code": code, "name": b["name"], "px": px[-1]["close"], "date": px[-1]["date"], "sh": b["shares"],
         "y": {}, "bs": {}}
    per = fm("TaiwanStockPER", code, str(today - datetime.timedelta(days=20)))
    if per and per[-1]["date"] == o["date"] and per[-1]["PER"] > 0:
        o["pe4"] = per[-1]["PER"]                       # 交易所公布的近四季本益比 (興櫃沒有)
    q = {}
    for x in fm("TaiwanStockFinancialStatements", code, y0):
        q.setdefault(x["date"], {})[x["type"]] = x["value"]
    ds = sorted(q)
    if not ds:
        raise RuntimeError("%s FinMind 沒有財報" % code)

    def total(dates):
        # 歸屬母公司淨利優先; 沒有非控制權益的公司 FinMind 不給這欄 → 本期淨利
        r = {k: sum(q[d][t] for d in dates) if dates and all(t in q[d] for d in dates) else None for k, t in IS.items()}
        own = "EquityAttributableToOwnersOfParent"
        if dates and all(own in q[d] for d in dates):
            r["ni"] = sum(q[d][own] for d in dates)
        if r["eps"] is None and r["ni"] is not None:        # 興櫃公司 FinMind 常沒有 EPS
            r.update(eps=r["ni"] / o["sh"], calc=1)
        return r

    def months(d):
        """這筆涵蓋幾個月: 同一年上一筆的次月起算 (只有年報 → 12 個月)"""
        return int(d[5:7]) - max([int(p[5:7]) for p in ds if p[:4] == d[:4] and p < d] or [0])

    for y in sorted({int(d[:4]) for d in ds}):
        if "%d-12-31" % y in q:
            o["y"][y] = total([d for d in ds if d.startswith(str(y))])
    if ds:
        lastq = ds[-1]
        t4 = [d for d in ds if d > "%d%s" % (int(lastq[:4]) - 1, lastq[4:])]
        o["ttm"] = total(t4 if sum(map(months, t4)) == 12 else [])
        if not lastq.endswith("12-31"):
            o["ytd"] = dict(total([d for d in ds if d.startswith(lastq[:4])]), y=int(lastq[:4]), m=int(lastq[5:7]))
    for x in fm("TaiwanStockBalanceSheet", code, y0):
        for k, t in BS.items():
            if x["type"] == t and x["date"].endswith("12-31"):
                o["bs"].setdefault(int(x["date"][:4]), {})[k] = x["value"]
    rev = {(m["revenue_year"], m["revenue_month"]): m["revenue"]
           for m in fm("TaiwanStockMonthRevenue", code, "%d-01-01" % (today.year - 2))}     # 一月時最新是去年 12 月, 要比到前年
    if rev:
        y = max(rev)[0]
        ms = [m for m in range(1, 13) if (y, m) in rev]
        if ms == list(range(1, len(ms) + 1)) and all((y - 1, m) in rev for m in ms):
            o["ry"] = {"y": y, "m": ms[-1], "v": (sum(rev[y, m] for m in ms) / sum(rev[y - 1, m] for m in ms) - 1) * 100}
    return o


def overlay_pdf(me, tabs):
    """本公司: 各年損益/資產負債用 PDF (千元→元); FinMind 只補 PDF 之後才出的年度"""
    i, b = tab(tabs, "is"), tab(tabs, "bs")
    if not i or not b:
        raise RuntimeError("PDF 沒有拉到損益表或資產負債表")
    fy = next((v for v in (row(i, "營業收入") or [])[::-1] if v), 0)
    if fy * 1000 > 5e12:                                  # 有的公司以「元」為單位 (例: 7939), 頁面與換算都假設千元
        raise RuntimeError("PDF 財報單位看起來不是千元, 先不做")
    names = {"rev": "營業收入", "gp": "營業毛利", "op": "營業損益", "ni": "稅後損益", "eps": "每股盈餘"}
    h1 = me.get("ytd") if (me.get("ytd") or {}).get("m") == 6 else None
    for c, (y, m) in enumerate(i["per"]):
        v = {k: (row(i, n) or [None] * 20)[c] for k, n in names.items()}
        v = {k: x * 1000 if x is not None and k != "eps" else x for k, x in v.items()}
        if m == 12:
            me["y"][y + 1911] = v
        elif (y + 1911) not in me["y"]:
            me["ytd"] = dict(v, y=y + 1911, m=m, self=1)
            me["ttm"] = {k: x * 12 / m if x is not None and k != "eps" else None for k, x in v.items()}
            me["ttm"].update(est=m, esty=y)
            if h1 and h1["y"] == y + 1911 and m > 6:
                me["h1"] = h1
    names = {"ta": "資產總額", "li": "負債總額", "eq": "股東權益總額", "ca": "流動資產", "cl": "流動負債"}
    for c, (y, m) in enumerate(b["per"]):
        v = {k: (row(b, n) or [None] * 20)[c] for k, n in names.items()}
        me["bs"][y + 1911] = {k: x * 1000 for k, x in v.items() if x is not None}


# ---------------------------------------------------------------- 比較表
def div(a, b, k=1.0):
    return a / b * k if a is not None and b else None


def compare(cos):
    """cos[0] = 本公司。回 {asof, cols, rows, pts}"""
    Y = min(max(c["y"]) for c in cos)                  # 大家都有的最近一個完整年度
    R, me = Y - 1911, cos[0]
    rows = []

    def add(g, name, unit, d, vals, tip="", sub=None, rank=True):
        vals = [None if v is None else round(v, d) for v in vals]
        peers = [v for v in vals[1:] if v is not None]
        o = {"g": g, "l": name, "u": unit, "d": d, "v": vals}
        if rank and peers:
            o["med"] = round(statistics.median(peers), d)
            if vals[0] is not None:
                o["rk"] = [1 + sum(p > vals[0] for p in peers), len(peers) + 1]
        if tip:
            o["tip"] = tip
        if sub:
            o["sub"] = sub
        rows.append(o)
        return o

    yv = lambda c, k, y=Y: (c["y"].get(y) or {}).get(k)
    grow = lambda c, k: div(yv(c, k), yv(c, k, Y - 1), 100) - 100 if yv(c, k) and (yv(c, k, Y - 1) or 0) > 0 else None
    pos = lambda v: v if v is not None and v > 0 else None
    est = (me.get("ttm") or {}).get("est")
    esty = (me.get("ttm") or {}).get("esty")
    ann = "本公司沒有逐季財報，用 %d 年 1–%d 月自結 ÷%d×12 年化；同業是最近四季實際值" % (esty, est, est) if est else "最近四季合計"

    G = "估值（現在股價）"
    add(G, "股價", "元", 2, [c["px"] for c in cos], rank=False, sub=[c["date"][5:].replace("-", "/") for c in cos])
    add(G, "市值", "億", 1, [c["px"] * c["sh"] / 1e8 for c in cos])
    pe_y = add(G, "本益比（%d年全年）" % R, "倍", 1, [div(c["px"] * c["sh"], pos(yv(c, "ni"))) for c in cos],
               "現在市值 ÷ %d 年稅後淨利。每一家同一種算法，最適合直接比" % R)
    pe_t = add(G, "本益比（近四季）", "倍", 1,
               [c.get("pe4") or div(c["px"] * c["sh"], pos((c.get("ttm") or {}).get("ni"))) for c in cos],
               ann + "；同業取交易所公布值，沒公布的標「自算」",
               sub=["年化" if (c.get("ttm") or {}).get("est") else "" if c.get("pe4") else "自算" for c in cos])
    G = "每股盈餘 EPS"
    eps = add(G, "%d年 EPS（財報）" % R, "元", 2, [yv(c, "eps") for c in cos], "同業為各季 EPS 加總",
              sub=["目前股數算" if yv(c, "calc") else "" for c in cos])
    add(G, "%d年 EPS（目前股數）" % R, "元", 2, [div(yv(c, "ni"), c["sh"]) for c in cos],
        "%d 年稅後淨利 ÷ 目前已發行股數，已反映之後的增資；上面的本益比用這個算" % R)
    add(G, "近四季 EPS", "元", 2,
        [div(c["ttm"]["ni"], c["sh"]) if c["ttm"].get("est") else c["ttm"]["eps"] for c in cos],
        ann, sub=["年化" if c["ttm"].get("est") else "" for c in cos])
    same = all(c.get("ytd") for c in cos) and len({c["ytd"]["y"] for c in cos}) == 1     # 跨年時各家進度不同, 不同年度不能比
    if same:
        add(G, "%d年累計 EPS" % (me["ytd"]["y"] - 1911), "元", 2, [c["ytd"]["eps"] for c in cos], "月數不同，不排名",
            sub=["1–%d月%s" % (c["ytd"]["m"], "自結" if c["ytd"].get("self") else "") for c in cos], rank=False)
    G = "成長"
    g_ni = add(G, "%d年稅後淨利年增" % R, "%", 1, [grow(c, "ni") for c in cos])
    add(G, "%d年 EPS 年增" % R, "%", 1, [grow(c, "eps") for c in cos])
    add(G, "%d年營收年增" % R, "%", 1, [grow(c, "rev") for c in cos])
    if any(c.get("ry") for c in cos[1:]):
        ry = max(c["ry"]["y"] for c in cos if c.get("ry"))
        rv = [c["ry"] if (c.get("ry") or {}).get("y") == ry else None for c in cos]
        add(G, "%d年累計營收年增" % (ry - 1911), "%", 1, [r and r["v"] for r in rv],
            "月營收累計比前一年同期" + ("" if rv[0] else "。本公司登錄興櫃前沒有公布月營收，還不能比"),
            sub=["1–%d月" % r["m"] if r else "" for r in rv])
    G = "獲利能力"
    gm = add(G, "%d年毛利率" % R, "%", 1, [div(yv(c, "gp"), yv(c, "rev"), 100) for c in cos])
    add(G, "%d年營業利益率" % R, "%", 1, [div(yv(c, "op"), yv(c, "rev"), 100) for c in cos])
    add(G, "%d年稅後淨利率" % R, "%", 1, [div(yv(c, "ni"), yv(c, "rev"), 100) for c in cos])
    if same:
        s = ["1–%d月" % c["ytd"]["m"] for c in cos]
        yy = me["ytd"]["y"] - 1911
        add(G, "%d年累計毛利率" % yy, "%", 1, [div(c["ytd"]["gp"], c["ytd"]["rev"], 100) for c in cos], sub=s)
        add(G, "%d年累計稅後淨利率" % yy, "%", 1, [div(c["ytd"]["ni"], c["ytd"]["rev"], 100) for c in cos], sub=s)
    eq = lambda c, y: (c["bs"].get(y) or {}).get("eq")
    add(G, "%d年股東權益報酬率 ROE" % R, "%", 1,
        [div(yv(c, "ni"), (eq(c, Y) + eq(c, Y - 1)) / 2, 100) if eq(c, Y) and eq(c, Y - 1) else None for c in cos],
        "稅後淨利 ÷ 年初年底平均股東權益")
    G = "財務結構"
    bs = lambda c, k: (c["bs"].get(Y) or {}).get(k)
    add(G, "%d年底負債比率" % R, "%", 1, [div(bs(c, "li"), bs(c, "ta"), 100) for c in cos])
    add(G, "%d年底流動比率" % R, "%", 1, [div(bs(c, "ca"), bs(c, "cl"), 100) for c in cos])

    # ── 重點 (只陳述算出來的數字) ──
    n, pts = len(cos), []
    nth = lambda o: "最高" if o["rk"][0] == 1 else "最低" if o["rk"][0] == o["rk"][1] else "第 %d 高" % o["rk"][0]
    others = lambda o, u="": "、".join("%s %s%s" % (c["name"], v, u) for c, v in zip(cos[1:], o["v"][1:]) if v is not None)
    if eps.get("rk"):
        pts.append("EPS：%d 年 %s 元，%d 家中%s（%s）。" % (R, eps["v"][0], n, nth(eps), others(eps)))
    if pe_y.get("rk") and pe_t.get("rk"):
        pts.append("股價相對 EPS：用 %d 年全年獲利算本益比 %s 倍，%s，同業中位 %s 倍；用%s算 %s 倍，%s，同業近四季中位 %s 倍。" % (
            R, pe_y["v"][0], nth(pe_y), pe_y["med"], " %d 年 1–%d 月自結年化" % (esty, est) if est else "近四季", pe_t["v"][0], nth(pe_t), pe_t["med"]))
    if g_ni.get("rk"):
        pts.append("成長：%d 年稅後淨利年增 %s%%，%s（%s）。" % (R, g_ni["v"][0], nth(g_ni), others(g_ni, "%")))
    if gm.get("rk"):
        pts.append("毛利率：%d 年 %s%%，%s（%s）。" % (R, gm["v"][0], nth(gm), others(gm, "%")))
    if me.get("h1"):
        a, b, m = me["h1"]["ni"], me["ytd"]["ni"], me["ytd"]["m"]
        if a and b and b > a:
            pts.append("年化要打折看：上半年財報稅後淨利 %.2f 億，1–%d 月自結 %.2f 億，等於 7–%d 月就占 %.0f%%；自結數未經會計師查核。" % (
                a / 1e8, m, b / 1e8, m, (b - a) / b * 100))
    return {"asof": me["date"], "cols": [{"code": c["code"], "name": c["name"]} for c in cos], "rows": rows, "pts": pts}


# ---------------------------------------------------------------- 主程式
def build(code, info, old, basics, today):
    pdf = info["pdf"]
    if old and old.get("pdf") == pdf and old.get("ver") == PARSER_VER:
        fin = {k: old[k] for k in ("tables", "peer", "checks")}
    else:
        fin = parse_isolated(E.get_pdf(pdf.replace(E.TPEX, "")))
        ok, bad = run_checks(fin["tables"])
        fin["checks"] = {"ok": ok, "bad": bad}
    peers = [c for c in fin["peer"]["codes"] if c != code]
    if not peers:
        raise RuntimeError("PDF 沒有列採樣同業")
    me = company(code, basics, today)
    overlay_pdf(me, fin["tables"])
    cmp_ = compare([me] + [company(c, basics, today) for c in peers])
    price = next((b.get("price") for b in info["brokers"] if b.get("price")), None)
    if price:
        up = {"price": price, "x": round(me["px"] / float(price), 1)}
        cmp_["pts"].append("%s 最後成交價 %g 元，是推薦券商認購價 %s 元的 %s 倍。" % (
            me["date"][5:].replace("-", "/"), me["px"], price, up["x"]))
        # PDF 寫的採用區間含「上市/上櫃類股平均」→ 只拿採樣同業的三個月平均來比
        avg = [x["pe"][-1] for x in fin["peer"]["rows"] if x["code"] in peers]
        now = [v for v in next(x for x in cmp_["rows"] if x["l"] == "本益比（近四季）")["v"][1:] if v is not None]
        if avg and now:
            cmp_["pts"][-1] = cmp_["pts"][-1][:-1] + "；券商訂價時採樣同業本益比 %g–%g 倍，現在是 %g–%g 倍。" % (min(avg), max(avg), min(now), max(now))
    return {"name": info["name"], "pdf": pdf, "ver": PARSER_VER, **fin, "cmp": cmp_}


def main():
    with open(E.OUT, encoding="utf-8") as f:
        rows = {}
        for r in json.load(f)["rows"]:
            rows.setdefault(r["code"], r)
    old = {}
    if os.path.exists(OUT):
        with open(OUT, encoding="utf-8") as f:
            old = json.load(f).get("cos") or {}
    today = datetime.datetime.now(E.TW).date()
    basics, cos, failed = E.fetch_basics(), {}, 0
    for code in FIN_CODES:
        try:
            if code not in rows:
                raise RuntimeError("不在 esb.json (超過一年已移出清單)")
            cos[code] = build(code, rows[code], old.get(code), basics, today)
            c = cos[code]
            print("  %s %s: %d 張表, 驗算 %d 項通過 %d 項不符, 同業 %s, 股價日 %s" % (
                code, c["name"], len(c["tables"]), c["checks"]["ok"], len(c["checks"]["bad"]),
                "/".join(x["name"] for x in c["cmp"]["cols"][1:]), c["cmp"]["asof"]))
            for b in c["checks"]["bad"]:
                print("    ! " + b)
        except Exception as e:
            failed += 1
            print("  %s 失敗, 保留上一版: %s" % (code, str(e)[:160]))
            if code in old:
                cos[code] = old[code]
    if cos == old:
        print("esb_fin.json 無變化")
    elif cos:
        with open(OUT, "w", encoding="utf-8") as f:
            json.dump({"updated": datetime.datetime.now(E.TW).strftime("%Y-%m-%d %H:%M"), "cos": cos}, f,
                      ensure_ascii=False, separators=(",", ":"))
        print("已更新 esb_fin.json: %d 家" % len(cos))
    if failed and failed == len(FIN_CODES):
        sys.exit(1)


if __name__ == "__main__":
    if len(sys.argv) == 3 and sys.argv[1] == "--parse":
        print(json.dumps(parse_fin(sys.argv[2]), ensure_ascii=False))
    else:
        main()
