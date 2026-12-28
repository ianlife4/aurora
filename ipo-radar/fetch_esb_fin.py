"""準備登錄興櫃「財報表格＋同業比較」: 公司概況資料 PDF 的財報表 + 同業數字 → ipo-radar/fin/<代號>.json + esb_fin.json

esb.json 裡每一家都做。輸出:
  fin/<代號>.json  面板內容 {name, pdf, ver, src, tables, peer, checks, cmp}; tables/peer 同一份 PDF 只解析一次
  esb_fin.json     清單用摘要 {updated, cos: {代號: {src, y, pe, med, rk, eps, erk, px}}}
  fin/_fund.json   各公司歷年財報快取 (FinMind, 每家約一週更新一次; 額度與 CB 系統共用, 不要每天全抓)

1. PDF 表格: 損益表 (近五年 + 申請年度自結)、資產負債表、財務比率、主要產品營收比重。單位千元。
     文字版 (src=text) 這支用 PyMuPDF find_tables 直接拉。
     掃描檔 (src=scan) 這支讀不到, 由 ProArt 本機的 local_read_fin.py 用地端 Qwen 看圖讀 (src=local), 之後這支沿用。
     拉完用算式驗算, 對不起來的寫進 checks.bad 顯示在頁面上 (不少是原件自己印錯)。
2. 同業 = 承銷商在同一份 PDF「與已上市櫃同業之本益比比較」列的採樣同業, 不自己挑。
3. 股價/本益比/月營收: 證交所、櫃買開放資料整批抓; 歷年財報: FinMind (token 走環境變數 FINMIND_TOKEN,
     本機退回 CB/automation/finmind_token.txt)。股數: 證交所/櫃買公司基本資料。
     ⚠ FinMind 損益表是「單期」值: 有季報的是單季, 只有半年報的 12/31 是下半年, 只有年報的 12/31 是全年
       → 只要該年有 12/31, 全年 = 該年各期加總。
4. 口徑: 本益比一律「現在股價 × 目前股數 ÷ 稅後淨利」, 每家同一種算法; 本公司沒有近四季時用累計月數年化並標明。

任何一家失敗就保留上一版那一家, 不寫半套。Idempotent: 內容沒變就不改檔。
"""
import unicodedata, datetime, json, os, re, statistics, subprocess, sys, tempfile, time

import fetch_esb_register as E          # 同一套 session / 券商官方清單 / 時區

PARSER_VER = 6                                             # 改了表格解析就加 1 (全部 PDF 重拉)
FUND_VER = 3                                               # 改了 fund() 的欄位就加 1 (財報快取重抓)
HERE = os.path.dirname(os.path.abspath(__file__))
OUT = os.path.join(HERE, "esb_fin.json")
FIN_DIR = os.path.join(HERE, "fin")
FUND = os.path.join(FIN_DIR, "_fund.json")
FINMIND = "https://api.finmindtrade.com/api/v4/data"
TOKEN_FILES = [os.path.join(HERE, "..", "CB", "automation", "finmind_token.txt"),
               r"C:\Users\J.Chun\Desktop\總資料\CB\automation\finmind_token.txt"]                    # 本機跑才用得到


# ---------------------------------------------------------------- PDF 表格
def clean(c):
    # NFKC: 有的 PDF 用相容字碼 (看起來一樣的「益」U+FA17), 不統一會比對不到欄名
    return re.sub(r"\s+", "", unicodedata.normalize("NFKC", c or "")).replace("−", "-")


def number(c):
    """'(118)' → -118, '-' / 空白 → None"""
    if re.search(r"\d\s+\d", (c or "").strip()):           # 切欄時把隔壁欄的尾數帶過來 (7914「6 1,590,573」), 去掉空白會變成另一個數字
        return None
    s = re.sub(r"[(（]註\d*[)）]$", "", clean(c))         # 201,456(註5)
    if "," in s and not re.fullmatch(r"\(?-?\d{1,3}(,\d{3})+(\.\d+)?\)?%?", s):   # 逗號位置不對 = 兩格黏在一起或原件印錯
        return None
    s = s.replace(",", "").rstrip("%")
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
    (r"^每股(盈餘|虧損|純益|淨利)", "每股盈餘(元)"), (r"^營業(損益|利益|淨利|淨損|損失|利潤)", "營業損益"),
    (r"^(繼續營業.*)?稅前(損益|淨利|純益|利益|淨損)", "稅前損益"), (r"^(本期)?稅後(損益|淨利|純益|利益|淨損)|^本期(淨利|損益|淨損)", "稅後損益"),
    (r"^資產(總額|總計|合計)", "資產總額"), (r"^毛利率", "毛利率(%)"), (r"^流動比率", "流動比率(%)"), (r"^負債比率", "負債比率(%)"),
]


def label(parent, sub):
    parent = parent.replace("(損)益", "損益")
    m = re.match(r"^(負債|(?:股東)?權益)(總額|總計|合計|總值)$", parent)
    if m:
        parent = ("負債" if m.group(1) == "負債" else "股東權益") + "總額"
    s = parent + ("－" + sub if sub else "")
    for pat, name in LABELS:
        if re.search(pat, sub or parent) or re.search(pat, s):
            return name
    return s


def period(c):
    """'115年截至10月份止(自結數)(註1)' → ('115年1–10月自結', 115, 10); '114年' / '2025年' → ('114年', 114, 12)"""
    m = re.search(r"(?<!\d)(\d{2,4})年", c)
    if not m:
        return None
    y = int(m.group(1))
    y = y - 1911 if y > 1911 else y                        # 外國企業 (-KY) 寫西元年
    if not 90 <= y <= 200:
        return None
    rest = c[m.end():]
    mm = re.findall(r"(\d{1,2})月", rest)
    q = next((n for pat, n in (("前三季|第三季|前3季|第3季", 9), ("上半年|第二季|前二季|第2季", 6), ("第一季|第1季", 3)) if re.search(pat, rest)), None)
    mo = int(mm[-1]) if mm else q
    if not mo and re.search("截至|止", rest):             # 只有部分月份但讀不出到幾月 → 0, 絕不能當全年
        return ("%d年(部分月份)" % y, y, 0)
    if mo and mo < 12:
        return ("%d年1–%d月%s" % (y, mo, "自結" if "自結" in c else ""), y, mo)
    return ("%d年%s" % (y, "自結" if "自結" in c else ""), y, 12)      # 「114年(自結)」= 全年、未經查核


def join_head(grid, hi):
    """表頭拆成兩列的 (7967「115年截至」/「9月份止」) 併成一列"""
    nxt = grid[hi + 1] if hi + 1 < len(grid) else []
    out = []
    for i, c in enumerate(grid[hi]):
        c, p = clean(c), period(clean(c))
        more = clean(nxt[i]) if i < len(nxt) else ""
        out.append(c + more if p and "月" not in c and re.search(r"\d月", more) else c)
    return out


def partial(tabs):
    """還沒過完的年度不可能是全年 (最後一道: 表頭沒寫「截至」的)"""
    now = datetime.datetime.now(E.TW).year - 1911
    for t in tabs:
        for i, (y, m) in enumerate(t.get("per") or []):
            if m == 12 and y >= now:
                t["per"][i][1], t["cols"][i] = 0, "%d年(部分月份)" % y
    return tabs


def kind_of(grid):
    t = "".join(clean(c) for r in grid for c in r)
    if "每股盈餘" in t and "營業收入" in t:
        return "is"
    if "資產總" in t and "負債" in t:
        return "bs"
    if "流動比率" in t:
        return "fr"
    if any(sum(bool(period(clean(c))) for c in r) >= 3 for r in grid[:3]):      # 跨頁時表頭那半張只有前幾列
        if "營業收入" in t:
            return "is"
        if "流動資產" in t:
            return "bs"
    if re.search(r"[佔占].{0,3}營.{0,6}(比|%)|營.{0,4}比[重例率]", t) and not re.search(r"\d{2,4}年.{0,40}\d{2,4}年", t[:80]):
        return "mix"
    return None


TITLE = {"is": "損益表", "bs": "資產負債表", "fr": "財務比率", "mix": "主要產品營收比重"}


KEYS = {"is": ("營業收入", "營業毛利", "營業損益", "稅前損益", "稅後損益", "每股盈餘"),
        "bs": ("流動資產", "資產總額", "流動負債", "負債總額", "股東權益總額"), "fr": ("毛利率", "流動比率", "負債比率")}


def parse_fin(path, find=True):
    """在子程序裡跑: 文字 + find_tables 的二維表格"""
    import pymupdf
    doc = pymupdf.open(path)
    texts = [p.get_text() for p in doc]
    grids = [(n, t.extract()) for n, page in enumerate(doc, 1) for t in page.find_tables().tables] if find else []
    return {"grids": grids, "text": "\n".join(texts), "blank": sum(len(t.strip()) < 60 for t in texts), "pages": len(texts)}


def mix_table(grid, pno):
    rows = []
    for r in grid:
        ns = [n for n in (number(c) for c in r[1:]) if n is not None]
        if clean(r[0]) and len(ns) >= 2:
            rows.append({"l": clean(r[0]), "v": ns[-2:]})
    body = [r for r in rows if not re.match(r"合計|總計|小計", r["l"])]
    if len(body) < 1 or abs(sum(r["v"][1] for r in body) - 100) > 0.6:      # 比重加起來要是 100, 不然是別的表
        return None
    return {"id": "mix", "title": TITLE["mix"], "page": pno, "cols": ["營收金額(千元)", "比重(%)"], "rows": rows}


def no_head(grid, pno, bs):
    """財務比率表頭的年度沒拉到 (7886、7897): 套資產負債表最後三年, 流動比率與負債比率三年都驗得過才採用"""
    rows = []
    for r in grid:
        v, name = [number(c) for c in r[-3:]], next((clean(c) for c in reversed(r[:-3]) if clean(c)), "")
        if name and any(x is not None for x in v):
            rows.append({"l": label(name, ""), "v": v})
    t = {"id": "fr", "title": TITLE["fr"], "page": pno, "cols": bs["cols"][-3:], "per": bs["per"][-3:], "rows": rows}
    ok, bad = run_checks([bs, t])
    return t if ok - run_checks([bs])[0] >= 6 and not bad else None


def tables_from(grids):
    """[(頁碼, 二維表格)] → 損益表/資產負債表/財務比率/產品比重。find_tables 與地端看圖共用"""
    tabs, last = {}, None
    for pno, grid in grids:
        if not grid or not grid[0]:
            continue
        k = kind_of(grid)
        head = any(sum(bool(period(clean(c))) for c in r) >= 2 for r in grid[:4])
        if last and k == last[0] and not head:             # 跨頁的下半張 (自己沒有年度表頭)
            k = None
        if k == "mix":
            if k not in tabs:
                m = mix_table(grid, pno)
                if m:
                    tabs[k] = m
            last = None
            continue
        nextp = last and pno == tabs[last[0]]["page"] + 1
        if k in ("is", "bs", "fr") and (k not in tabs or nextp and k == last[0]):
            hi = next((i for i, r in enumerate(grid) if sum(bool(period(clean(c))) for c in r) >= 2), None)
            if hi is None:
                if k == "fr" and "bs" in tabs and k not in tabs:
                    guess = no_head(grid, pno, tabs["bs"])
                    if guess:
                        tabs[k], last = guess, None
                continue
            head_row = join_head(grid, hi)
            ci = [i for i, c in enumerate(head_row) if period(c)]
            ps = [period(head_row[i]) for i in ci]
            ys = [p[1] for p in ps]
            if any(b - a != 1 for a, b in zip(ys, ys[1:])):  # 兩個年度黏成一欄 (例: 7917) → 整張不能用, 留給看圖讀
                last = None
                continue
            if k not in tabs:
                tabs[k] = {"id": k, "title": TITLE[k], "page": pno, "cols": [p[0] for p in ps],
                           "per": [[p[1], p[2]] for p in ps], "rows": []}
            elif [p[0] for p in ps] != tabs[k]["cols"]:
                continue
            last = (k, ci)                                 # 下一頁又印一次表頭的 (例: 3194) 接在同一張後面
            body = grid[hi + 1:]
        elif k is None and nextp and len(last[1]) < len(grid[0]) <= len(last[1]) + 3 and (
                not head or any(label(clean(r[0]), "").startswith(n) for r in grid for n in KEYS[last[0]])):
            # head: 看圖模型有時會替跨頁的下半張自己補一列年度表頭 (例: 7926, 年數還跟數字對不上) → 只認列名, 不認那列表頭
            w = len(grid[0])                               # 跨頁的下半張: 標題欄數可能不同, 數字欄從右邊對
            last = (last[0], list(range(w - len(last[1]), w)))
            body = grid
        else:
            continue
        k, ci = last
        parent = ""
        for r in body:
            if len(r) <= ci[-1] or sum(bool(period(clean(c))) for c in r) >= 2:
                continue
            sub = "".join(clean(c) for c in r[1:ci[0]])
            if not sub:                                    # 空格被少算一格時, 「分配前」會落在數字欄
                sub = next((clean(r[i]) for i in ci if re.fullmatch("分配[前後]", clean(r[i]))), "")
            if r[0] is not None and (clean(r[0]) or not sub):
                parent = clean(r[0])
            if sub == parent:                              # 看圖模型把沒分層的項目兩欄都填一樣
                sub = ""
            vals = [number(r[i]) for i in ci]
            if not any(clean(r[i]) for i in ci):
                continue                                   # 直排的「財/務/比/率」空列
            name = label("" if k == "fr" and sub else parent, sub).strip("－")
            if k == "bs":                                  # 「股東權益｜總額」被框線切成兩列標題
                name = re.sub(r"^(股東權益－|權益－|總額－)(?=分配)", "股東權益總額－", name)
                name = re.sub(r"^(保留－|盈餘－)(?=分配)", "保留盈餘－", name)
            if name and name not in [x["l"] for x in tabs[k]["rows"]]:
                tabs[k]["rows"].append({"l": name, "v": vals})
    if "bs" in tabs and row(tabs["bs"], "資產總額") is None:   # 只拉到上半截的資產負債表沒有東西可以驗算, 不放
        del tabs["bs"]
    out = partial([tabs[k] for k in ("is", "bs", "fr", "mix") if k in tabs and tabs[k]["rows"]])
    for t in out:
        big = max([abs(v) for r in t["rows"] if r["l"] in ("營業收入", "資產總額") for v in r["v"] if v] or [0])
        if big > 5e9:                                      # 標題寫千元、實際印到元 (例: 7939)
            t["unit"] = "元"
    return out


def short(n):
    """公司簡稱去掉 -KY / * / -創 這些尾巴, 比對用"""
    return re.sub(r"(-KY|-創|-DR|\*).*$", "", E.norm(n)).upper()


METRIC = {"本益比": "pe", "淨值比": "pb", "營收比": "ps"}
NOTE = r"(?: ?\(註\d*\))?"                                  # 數字或名稱後面的「(註)」
VAL = r"(?:\d{1,4}(?:,\d{3})*\.\d{1,2}|N/?A|不適用|虧損|負值?|註\d?|[-–—－])" + NOTE
PEER_ROW = re.compile(r"(?<![\d.])(?:(\d{4}) ?)?([\u4e00-\u9fffA-Za-z](?: ?[\u4e00-\u9fffA-Za-z*&\-－]){1,14}) ?[（(]?(\d{4})?[)）]?" + NOTE + r"((?: " + VAL + r"){3,4})(?!\d| ?\d{1,4}(?:,\d{3})*\.\d)")


def ratio_kind(rows):
    """看圖來的文字順序會亂, 改用類股平均判斷: 上市櫃類股的股價淨值比都在 10 以下, 本益比都在 10 以上 (72 家文字版驗證)"""
    groups, out = [[]], {}
    for r in rows:
        if any(x["name"] == r["name"] for x in groups[-1]):      # 名稱重複 = 下一張表 (7954 本益比、淨值比各一張)
            groups.append([])
        groups[-1].append(r)
    for g in groups:
        v = [r["pe"][-1] for r in g if not r["code"] and r["pe"][-1] is not None]
        for r in g:
            if v:
                r["k"] = "pb" if statistics.median(v) < 10 else "pe"
            out.setdefault((r["name"], r["k"]), r)
    return list(out.values())


def price_section(text):
    """只留「認購價格之訂定依據」那一段: 後面的公司沿革也會寫「股票代號XXXX」, 但那是股東或客戶 (4548 的千附、弘塑)"""
    a = re.search(r"採\s*樣|本\s*益\s*比|淨\s*值\s*比", text)
    for m in re.compile(r"公\s*司\s*簡\s*介|歷\s*史\s*沿\s*革").finditer(text, a.end() if a else 0):
        gap = text[a.end() if a else 0:m.start()]
        if len(gap) > 400 or re.search(r"[採探]\s*樣", gap):  # 太近的是首頁目錄, 不是真的下一段
            return text[:m.start()]
    return text


def near(a, b):
    """三個字以上只差一個字 (文件寫「亞德克-KY」, 官方是亞德客-KY)"""
    return len(a) == len(b) > 2 and sum(x != y for x, y in zip(a, b)) == 1


def parse_peers(text, basics, me, trust=True):
    """承銷商訂認購價時的採樣同業 → {codes, rows: [{code, name, pe: [三個月, 平均], k: pe/pb/ps}], period}

    券商有的用本益比、有的用股價淨值比 (虧損或獲利不穩的公司), 每一列看它前面最近一次提到哪個指標。
    trust: 文字版 PDF 寫「股票代號:XXXX」就採用; OCR/看圖來的, 代號要跟官方公司簡稱對得起來 (擋誤讀)。"""
    text = price_section(unicodedata.normalize("NFKC", text).replace("双", "雙"))
    text = re.sub(r"修訂日期[:：]?\s*\d+\s*年\s*\d+\s*月|公司概況資料表|輔導推薦證券商認購[^。]{2,30}?股票之相關資訊", " ", text)   # 頁首會切斷句子
    t = E.norm(text)
    up = t.upper()
    names = {}
    for c, b in basics.items():
        names.setdefault(short(b["name"]), c)
    named = lambda c: c in basics and len(short(basics[c]["name"])) > 1 and short(basics[c]["name"]) in up
    flat = re.sub(r"[（(]上[市櫃](?:公司)?[)）]", " ", text)
    flat = re.sub(r"[\s|]+", " ", flat)
    table = list(PEER_ROW.finditer(flat))
    # 採樣同業是在本益比表之前介紹的; 表後面順帶提到的公司 (7930 的波若威、聯亞) 不算
    intro = E.norm(flat[:table[-1].end()]) if table else t
    cited = [c for c in re.findall(r"股票代[號碼][:：]?(\d{4})(?!\d)", intro) if c in basics]
    said = [c for c in cited if trust or named(c)]
    alias = {short(n): c for n, c in re.findall(r"以下簡稱[「『\"]?([^,，、()（）「」『』\"]{2,10})[」』\"]?[,，、]?股票代[號碼][:：]?(\d{4})(?!\d)", t) if c in said}

    def resolve(name):
        """列名 → 代號。先對文件裡提過的同業 (簡稱常跟官方不同: 統振公司、交流資服), 再對全部官方簡稱; 前面可能黏到「平均」等字"""
        tails = [x for x in (re.sub(r"(股份有限)?公司$", "", short(name[i:])) for i in range(len(name) - 1)) if len(x) > 1]
        if not re.search("上市|上櫃", name):
            for x in tails:
                c = alias.get(x) or next((c for c in said if short(basics[c]["name"]).startswith(x) or x.startswith(short(basics[c]["name"]))), None)
                if c:
                    return c
        return next((names[x] for x in tails if x in names), "") or next((c for c in cited if near(short(name), short(basics[c]["name"]))), "")
    marks = [(m.start(), METRIC[m.group(0)]) for m in re.finditer("|".join(METRIC), flat)]
    rows, seen = [], set()
    for m in table:
        name, code = re.sub(r"\s", "", m.group(2)), m.group(1) or m.group(3) or ""
        pe = [float(v.replace(",", "")) if v[0].isdigit() else None for v in re.sub(NOTE[:-1], "", m.group(4)).split()]
        if len(pe) == 3:                                   # 只列三個月、沒列平均的
            pe.append(round(sum(pe) / 3, 2) if None not in pe else None)
        off = short(basics[code]["name"]) if code in basics else ""
        if code and not (off and (trust or named(code) or any(off.startswith(short(name[i:])) for i in range(len(name) - 1)))):   # 文件寫「矽科(6725)」, 官方簡稱是矽科宏晟
            code = ""
        code = code or resolve(name)
        k = next((k for pos, k in reversed(marks) if pos < m.start()), "pe")
        cls = re.search(r"(上市|上櫃).*", name)
        if code == me or not code and not cls or all(v is None for v in pe) and not code:
            continue
        name = basics[code]["name"] if code else cls.group(0)
        key = (name, k) if trust else (name, tuple(pe))
        if key not in seen:
            seen.add(key)
            rows.append({"code": code, "name": name, "pe": pe, "k": k})
    codes = [r["code"] for r in rows if r["code"]]
    codes += said
    if not codes:
        # 有的只寫「均華(6640)」→ 在本益比那一段附近找代號與簡稱相鄰的
        for m in re.finditer("|".join(METRIC), t):
            seg = t[max(0, m.start() - 700):m.start() + 900].upper()
            for c in re.findall(r"(?<!\d)([1-9]\d{3})(?!\d)", seg):
                n = re.escape(short(basics[c]["name"])) if c in basics else ""
                if len(n) > 1 and re.search(c + r"\W{0,3}" + n + "|" + n + r"[^\u4e00-\u9fff]{0,12}" + c, seg):
                    codes.append(c)
    out = {"codes": [c for c in dict.fromkeys(codes) if c != me], "rows": rows if trust else ratio_kind(rows)}
    m = re.search(r"\((\d{3}年\d{1,2}月)[~～至-](\d{3}年)?(\d{1,2}月)\)", t.replace("（", "(").replace("）", ")"))
    if m:
        out["period"] = m.group(1) + "–" + (m.group(2) or "") + m.group(3)
    return out


def parse_isolated(blob):
    """PyMuPDF find_tables 遇到怪 PDF 會直接 segfault (見 fetch_esb_register) → 一樣丟子程序; 掛了就只拿文字 (表格由地端看圖補)"""
    fd, path = tempfile.mkstemp(suffix=".pdf")
    try:
        with os.fdopen(fd, "wb") as f:
            f.write(blob)
        for mode in ("--parse", "--text"):
            p = subprocess.run([sys.executable, os.path.abspath(__file__), mode, path], capture_output=True,
                               timeout=300, env=dict(os.environ, PYTHONIOENCODING="utf-8"))
            out = p.stdout.decode("utf-8", "replace").strip().splitlines()
            if p.returncode == 0 and out:
                return json.loads(out[-1])
        raise RuntimeError("PDF 解析子程序結束碼 %d %s" % (p.returncode, p.stderr.decode("utf-8", "replace")[-200:]))
    finally:
        os.unlink(path)


def tab(tabs, k):
    return next((t for t in tabs if t["id"] == k), None)


def row(t, name):
    """欄名開頭相符的第一列 (「負債總額－分配前」用「負債總額」就找得到分配前)"""
    return next((r["v"] for r in (t or {}).get("rows", []) if r["l"].startswith(name)), None)


def missing(tabs):
    """缺了哪些重要的列 (整張表沒拉到 = 全缺)"""
    return ["%s %s" % (TITLE[k], n) for k, ns in KEYS.items() for n in ns if row(tab(tabs, k), n) is None]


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

    def tol(v, base):
        """表上印到幾位小數就容許幾位的進位差 (只印整數的有的是捨去, 差到 1)"""
        d = len(str(v).partition(".")[2]) if isinstance(v, float) else 0
        return base if v is None else (0.5 * 10 ** -d if d else 1) + base

    i, b, f, x = (tab(tabs, k) for k in ("is", "bs", "fr", "mix"))
    g = lambda t, n, c: (row(t, n) or [None] * 20)[c]
    if i:
        for c, name in enumerate(i["cols"]):
            rev, gp, gm = g(i, "營業收入", c), g(i, "營業毛利", c), g(i, "毛利率", c)
            chk(name + "毛利率", gm, gp / rev * 100 if rev and gp is not None else None, tol(gm, 0.011))
            op, a, e, pt = (g(i, n, c) for n in ("營業損益", "營業外收入", "營業外支出", "稅前損益"))
            if a is None:                                  # 有的公司只列一列淨額 (7899)
                a = g(i, "營業外收支", c)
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
            for n, w in (("流動比率", ca / cl * 100 if ca and cl else None), ("負債比率", li / ta * 100 if li is not None and ta else None)):
                chk(name + n, g(f, n, c), w, tol(g(f, n, c), 0.1))
    if x and re.match("合|總", x["rows"][-1]["l"]):
        chk("產品營收合計", x["rows"][-1]["v"][0], sum(r["v"][0] for r in x["rows"][:-1]), 2)
    return ok, bad


# ---------------------------------------------------------------- FinMind
def token():
    t = os.environ.get("FINMIND_TOKEN", "").strip()
    for p in TOKEN_FILES:
        if not t and os.path.exists(p):
            with open(p, encoding="utf-8") as f:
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
BS = {"ta": "TotalAssets", "li": "Liabilities", "eq": "Equity", "ca": "CurrentAssets", "cl": "CurrentLiabilities",
      "eo": "EquityAttributableToOwnersOfParent", "cs": "CapitalStock"}


class NoData(Exception):
    """FinMind 真的沒有這家的財報 (跟額度用完、連線失敗要分開)"""


def fund(code, today):
    """一家公司歷年損益/資產負債 (元)。可快取, 不含股價與股數"""
    y0 = "%d-01-01" % (today.year - 4)
    o = {"at": str(today), "v": FUND_VER, "y": {}, "bs": {}}
    q = {}
    for x in fm("TaiwanStockFinancialStatements", code, y0):
        q.setdefault(x["date"], {})[x["type"]] = x["value"]
    ds = sorted(q)
    if not ds:
        raise NoData("%s FinMind 沒有財報" % code)

    def total(dates):
        # 歸屬母公司淨利優先; 沒有非控制權益的公司 FinMind 不給這欄 → 本期淨利
        r = {k: sum(q[d][t] for d in dates) if dates and all(t in q[d] for d in dates) else None for k, t in IS.items()}
        own = "EquityAttributableToOwnersOfParent"
        r["nt"] = r["ni"]                                  # 合併淨利 (含非控制權益), 跟 PDF 表格同一口徑
        if dates and all(own in q[d] for d in dates):
            r["ni"] = sum(q[d][own] for d in dates)
        if r["eps"] is not None:
            r["eps"] = round(r["eps"], 2)
        return r

    def months(d):
        """這筆涵蓋幾個月: 同一年上一筆的次月起算 (只有年報 → 12 個月)"""
        return int(d[5:7]) - max([int(p[5:7]) for p in ds if p[:4] == d[:4] and p < d] or [0])

    for y in sorted({d[:4] for d in ds}):
        if y + "-12-31" in q:
            o["y"][y] = total([d for d in ds if d.startswith(y)])
    lastq = ds[-1]
    t4 = [d for d in ds if d > "%d%s" % (int(lastq[:4]) - 1, lastq[4:])]
    if sum(map(months, t4)) == 12:                         # 剛好湊滿一年才叫近四季
        o["ttm"] = total(t4)
    if not lastq.endswith("12-31"):
        o["ytd"] = dict(total([d for d in ds if d.startswith(lastq[:4])]), y=int(lastq[:4]), m=int(lastq[5:7]))
    b, keys = {}, {t: k for k, t in BS.items()}
    for x in fm("TaiwanStockBalanceSheet", code, y0):
        if x["type"] in keys:
            b.setdefault(x["date"], {})[keys[x["type"]]] = x["value"]
    o["bs"] = {d[:4]: v for d, v in sorted(b.items()) if d.endswith("12-31")}
    last = max([d for d, v in b.items() if v.get("eq") is not None] or [""])
    if last:
        o["bl"] = dict(b[last], d=last)                    # 最近一期 (算股價淨值比用)
    return o


class Funds:
    """fin/_fund.json: 每家 5~9 天 (依代號錯開) 更新一次; 抓失敗就沿用舊的"""
    def __init__(self, today):
        self.today, self.used, self.calls = today, set(), 0
        self.d = {}
        if os.path.exists(FUND):
            with open(FUND, encoding="utf-8") as f:
                self.d = json.load(f)
        self.old = json.dumps(self.d, sort_keys=True)

    def get(self, code):
        self.used.add(code)
        o = self.d.get(code)
        if o and o.get("v") != FUND_VER:
            o = dict(o, at="2000-01-01")                   # 欄位有增加 → 重抓; 抓不到先用舊的
        age = (self.today - datetime.date.fromisoformat(o["at"])).days if o else 999
        if age >= 5 + int(re.sub(r"\D", "", code) or 0) % 5:
            try:
                self.calls += 1
                n = fund(code, self.today)
                if o and o["bs"] and not n["bs"]:
                    raise RuntimeError("資產負債表回空的")
                o = self.d[code] = n
                self.save(False)                           # 每抓一家就存, 中途逾時不會整輪白抓
            except Exception as e:
                if not o:
                    raise
                print("  (%s 財報更新失敗, 沿用 %s: %s)" % (code, o["at"], str(e)[:80]))
        o = json.loads(json.dumps(o))                      # 呼叫端會改, 給副本
        return dict(o, y={int(k): v for k, v in o["y"].items()}, bs={int(k): v for k, v in o["bs"].items()})

    def save(self, prune=True):
        if prune:
            self.d = {k: v for k, v in self.d.items() if k in self.used}
        if json.dumps(self.d, sort_keys=True) != self.old:
            write_json(FUND, self.d)


def write_json(path, obj):
    with open(path + ".tmp", "w", encoding="utf-8") as f:  # 寫到一半被砍掉不會留下壞檔
        json.dump(obj, f, ensure_ascii=False, separators=(",", ":"), sort_keys=path == FUND)
    os.replace(path + ".tmp", path)


QUOTES = [                                                 # (網址, 代號欄, 價格欄, 至少要有幾家)
    (E.TPEX + "/openapi/v1/tpex_esb_latest_statistics", "SecuritiesCompanyCode", "LatestPrice", 250),
    (E.TPEX + "/openapi/v1/tpex_mainboard_quotes", "SecuritiesCompanyCode", "Close", 600),
    ("https://openapi.twse.com.tw/v1/exchangeReport/STOCK_DAY_ALL", "Code", "ClosingPrice", 800),
]
RATIOS = [(E.TPEX + "/openapi/v1/tpex_mainboard_peratio_analysis", "SecuritiesCompanyCode", "PriceEarningRatio", "PriceBookRatio"),
          ("https://openapi.twse.com.tw/v1/exchangeReport/BWIBBU_ALL", "Code", "PEratio", "PBratio")]
REVS = ["https://openapi.twse.com.tw/v1/opendata/t187ap05_L", E.TPEX + "/openapi/v1/mopsfin_t187ap05_O"]


def pull(url):
    for i in range(3):
        try:
            r = E.S.get(url, timeout=60)
            r.raise_for_status()
            return r.json()
        except Exception as e:
            err = str(e)[:80]
            time.sleep(5 * i + 2)
    print("  (%s 抓取失敗: %s)" % (url.rsplit("/", 1)[-1], err))
    return []


def bulk(basics):
    """整批現價/近四季本益比/股價淨值比/累計營收年增: {代號: {px, date, pxsrc, pe4, pb, ry}}

    報價或基本資料少了任何一個市場 → 丟例外, 整輪不寫: 不然會變成「少幾家同業」「股價空白」的半套, 而且程式不會報錯。
    本益比/月營收抓不到只是少一欄 (本益比會退回自算並標明), 不擋。"""
    out = {}

    def f(v):
        try:
            return float(str(v).replace(",", ""))
        except ValueError:
            return 0.0
    iso = lambda d: "%d-%s-%s" % (int(d[:-4]) + 1911, d[-4:-2], d[-2:])
    for url, c, k, least in QUOTES:
        rows = [x for x in pull(url) if re.fullmatch(r"[1-9]\d{3}", x.get(c) or "")]
        known = sum(x[c] in basics for x in rows)
        if len(rows) < least or known < len(rows) * 0.9:
            raise RuntimeError("%s 只有 %d 檔、其中 %d 檔有公司基本資料" % (url.rsplit("/", 1)[-1], len(rows), known))
        for x in rows:
            if f(x.get(k)) > 0:
                out.setdefault(x[c], {}).update(px=f(x[k]), date=iso(x["Date"]))
            elif f(x.get("PreviousAveragePrice")) > 0:     # 興櫃當天沒成交
                out.setdefault(x[c], {}).update(px=f(x["PreviousAveragePrice"]), date=iso(x["Date"]), pxsrc="前日均價")
    for url, c, pe, pb in RATIOS:
        for x in pull(url):
            q = out.get(x[c])
            if q and q.get("date") == iso(x["Date"]):
                q.update({n: f(x.get(k)) for n, k in (("pe4", pe), ("pb", pb)) if f(x.get(k)) > 0})
    for url in REVS:
        for x in pull(url):
            ym, v = str(x.get("資料年月") or ""), x.get("累計營業收入-前期比較增減(%)")
            if len(ym) == 5 and v not in (None, "", "-") and f(x.get("累計營業收入-去年累計營收")) > 0:
                out.setdefault(x["公司代號"], {})["ry"] = {"y": int(ym[:3]) + 1911, "m": int(ym[3:]), "v": f(v)}
    return out


def company(code, basics, quotes, funds, today):
    """一家公司: 股數、現價、歷年損益 (元)、近四季、今年累計、年底與最近一期資產負債"""
    b, q = basics.get(code) or {}, quotes.get(code) or {}
    o = dict(funds.get(code), code=code, name=b.get("name") or code, sh=b.get("shares"), cap=b.get("cap"), **q)
    if not o.get("px") and b.get("shares"):               # 上市櫃當天沒成交、暫停交易 → 單獨問 FinMind (連線失敗就往外丟)
        px = [p for p in fm("TaiwanStockPrice", code, str(today - datetime.timedelta(days=20))) if p.get("close")]
        if px:
            o.update(px=px[-1]["close"], date=px[-1]["date"])
    return o


def fill_eps(c):
    """興櫃公司 FinMind 常沒有 EPS → 淨利 ÷ 目前股數, 標記 calc"""
    for r in list(c["y"].values()) + [c.get("ttm"), c.get("ytd")]:
        if r and r.get("eps") is None and r.get("ni") is not None and c.get("sh"):
            r.update(eps=round(r["ni"] / c["sh"], 2), calc=1)


def pdf_years(tabs):
    """PDF 表 → ({西元年: 損益}, {西元年: 資產負債}, 申請年度累計 or None), 單位元"""
    i, b = tab(tabs, "is"), tab(tabs, "bs")
    ys, bs, ytd = {}, {}, None
    if i:
        k1 = 1 if i.get("unit") == "元" else 1000
        names = {"rev": "營業收入", "gp": "營業毛利", "op": "營業損益", "ni": "稅後損益", "eps": "每股盈餘"}
        for c, (y, m) in enumerate(i["per"]):
            v = {k: (row(i, n) or [None] * 20)[c] for k, n in names.items()}
            v = {k: x * k1 if x is not None and k != "eps" else x for k, x in v.items()}
            if v["ni"] is None and v["rev"] is None:
                continue
            if m == 12:
                ys[y + 1911] = v
            elif m:                                        # 0 = 不知道到幾月, 不能拿來算
                ytd = dict(v, y=y + 1911, m=m, self=1)
    if b:
        k1 = 1 if b.get("unit") == "元" else 1000
        names = {"ta": "資產總額", "li": "負債總額", "eq": "股東權益總額", "ca": "流動資產", "cl": "流動負債", "cs": "股本"}
        for c, (y, m) in enumerate(b["per"]):
            v = {k: (row(b, n) or [None] * 20)[c] for k, n in names.items()}
            v["cs"] = v["cs"] and v["cs"] + ((row(b, "預收股本") or [None] * 20)[c] or 0)
            v = {k: x * k1 for k, x in v.items() if x is not None}
            if m == 12 and v:
                bs[y + 1911] = v
    return ys, bs, ytd


def official_check(me, ys, bs):
    """PDF 數字 vs 公司向證交所/櫃買申報的財報 (FinMind)。單位千元"""
    ok, bad = 0, []
    for src, off, names in ((ys, me["y"], {"rev": "營業收入", "ni": "稅後損益"}), (bs, me["bs"], {"ta": "資產總額"})):
        for y in sorted(set(src) & set(off)):
            for k, n in names.items():
                a = src[y].get(k)
                want = [off[y][q] for q in ((k, "nt") if k == "ni" else (k,)) if off[y].get(q) is not None]
                if a is None or not want:
                    continue
                b = want[-1]
                if any(abs(a - z) <= max(3e5, abs(z) * 0.005) for z in want):
                    ok += 1
                else:
                    bad.append("%d年%s：文件 %s、申報 %s 千元" % (y - 1911, n, format(round(a / 1000), ","), format(round(b / 1000), ",")))
    return {"ok": ok, "bad": bad}


def overlay_pdf(me, tabs):
    """本公司: 歷年用 PDF, 官方申報的補 PDF 沒有的年度; 今年累計取月份比較新的那個"""
    ys, bs, p = pdf_years(tabs)
    off = official_check(me, ys, bs)
    for y, v in ys.items():
        # 營收對得上 → 同一份財報, 申報數字優先 (淨利是「歸屬母公司」, 本益比/EPS 要用這個; PDF 只有合併淨利)
        o = me["y"].get(y) or {}
        same = o.get("rev") and v.get("rev") and abs(o["rev"] - v["rev"]) <= max(3e5, abs(o["rev"]) * 0.005)
        me["y"][y] = {**v, "nt": o["nt"] if same and o.get("nt") is not None else v.get("ni"), "off": bool(same), **({k: x for k, x in o.items() if x is not None and k != "nt"} if same else {})}
    me["bs"] = {y: {**bs.get(y, {}), **{k: x for k, x in (me["bs"].get(y) or {}).items() if x is not None}} for y in set(bs) | set(me["bs"])}
    y = max([y for y in bs if bs[y].get("eq") is not None], default=0)
    if y and "%d-12-31" % y > (me.get("bl") or {}).get("d", ""):
        me["bl"] = dict(bs[y], d="%d-12-31" % y)
    f = me.get("ytd")
    if p and (not f or (p["y"], p["m"]) > (f["y"], f["m"])) and p["y"] not in me["y"]:
        if f and f["y"] == p["y"] and f["m"] == 6:
            me["h1"] = f
        me["ytd"] = p
        if not f:                                          # 財報只到去年底: 「近四季」其實是去年全年 → 用新的累計年化
            me["ttm"] = None
    y = me.get("ytd")
    if y and y["y"] in me["y"]:                            # 全年已經出來了
        me["ytd"] = y = None
    if y and not me.get("ttm") and y["m"] >= 6:           # 不到半年的不年化, 太失真
        me["ttm"] = {k: x * 12 / y["m"] if x is not None and k != "eps" else None for k, x in y.items() if k in IS}
        me["ttm"].update(est=y["m"], esty=y["y"] - 1911, self=y.get("self"))
    return off


# ---------------------------------------------------------------- 比較表
def div(a, b, k=1.0):
    return a / b * k if a is not None and b else None


def money(v):
    return "%.2f 億" % (v / 1e8) if abs(v) >= 1e7 else "%.0f 萬" % (v / 1e4)


def pick_year(cos):
    """比哪一年: 本公司有、而且過半同業也有的最近一個完整年度 (不用全部都有, 不然一家下市的會把整張表拖回舊年度)"""
    for y in sorted(cos[0]["y"], reverse=True):
        if sum(y in c["y"] for c in cos[1:]) * 2 > len(cos) - 1:
            return y


def book(c):
    """股價淨值比 = 現在市值 ÷ 最近一期歸屬母公司權益 → (倍數, 小字)"""
    b, cap = c.get("bl") or {}, c.get("cap")
    eq = b["eo"] if b.get("eo") is not None else b.get("eq")
    if eq is not None and b.get("cs") and cap and abs(cap / b["cs"] - 1) <= 0.1:
        if eq <= 0:
            return None, "淨值為負"
        return div(c["px"] * c["sh"] if c.get("px") and c.get("sh") else None, eq), "%d/%s" % (int(b["d"][:4]) - 1911, b["d"][5:7])
    if c.get("pb"):
        return c["pb"], "公布值"
    return None, "" if eq is None else "股本變動"          # 增資後的股數配增資前的淨值會算錯 (7985 會變 5.8 倍, 實際 3.2 倍)


def compare(cos, Y):
    """cos[0] = 本公司, Y = 比哪一個完整年度。回 {asof, cols, rows, pts}"""
    T = lambda c: c.get("ttm") or {}
    mv = lambda c: c["px"] * c["sh"] if c.get("px") and c.get("sh") else None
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
    grow = lambda c, k: div(yv(c, k), yv(c, k, Y - 1), 100) - 100 if yv(c, k) and (yv(c, k, Y - 1) or 0) > yv(c, k) / 11 else None
    pos = lambda v: v if v is not None and v > 0 else None
    est, how = T(me).get("est"), ""
    if est:
        how = " %d 年 1–%d 月%s年化" % (T(me)["esty"], est, "自結" if T(me).get("self") else "財報")
    ann = "本公司的財報還湊不滿最近四季，用%s（÷%d×12）；同業是最近四季實際值" % (how, est) if est else "最近四季合計"

    G = "估值（現在股價）"
    add(G, "股價", "元", 2, [c.get("px") for c in cos], "最後成交價", rank=False,
        sub=[c["pxsrc"] if c.get("pxsrc") else (c.get("date") or "")[5:].replace("-", "/") for c in cos])
    add(G, "市值", "億", 1, [div(mv(c), 1e8) for c in cos])
    pe_y = add(G, "本益比（%d年全年）" % R, "倍", 1, [div(mv(c), pos(yv(c, "ni"))) for c in cos],
               "現在市值 ÷ %d 年稅後淨利。每一家同一種算法，最適合直接比" % R, sub=["虧損" if (yv(c, "ni") or 0) < 0 else "" for c in cos])
    pe_t = add(G, "本益比（近四季）", "倍", 1,
               [c.get("pe4") or div(mv(c), pos(T(c).get("ni"))) for c in cos],
               ann + "；同業取交易所公布值，沒公布的標「自算」",
               sub=["" if c.get("pe4") or not T(c) else "虧損" if (T(c).get("ni") or 0) < 0 else "年化" if T(c).get("est") else "自算" if c is not me else "" for c in cos])
    bk = [book(c) for c in cos]
    pb = add(G, "股價淨值比", "倍", 2, [b[0] for b in bk],
             "現在市值 ÷ 最近一期歸屬母公司權益，格子下面是哪一期。那一期之後股本變動超過 10%（增資等）的，淨值和股數兜不起來，改用交易所公布值，沒有公布就不算",
             sub=[b[1] for b in bk])
    G = "每股盈餘 EPS"
    eps = add(G, "%d年 EPS（財報）" % R, "元", 2, [yv(c, "eps") for c in cos], "同業為各季 EPS 加總",
              sub=["目前股數算" if yv(c, "calc") else "" for c in cos])
    add(G, "%d年 EPS（目前股數）" % R, "元", 2, [div(yv(c, "ni"), c["sh"]) for c in cos],
        "%d 年稅後淨利 ÷ 目前已發行股數，已反映之後的增資；上面的本益比用這個算" % R)
    add(G, "近四季 EPS", "元", 2,
        [div(T(c).get("ni"), c["sh"]) if T(c).get("est") else T(c).get("eps") for c in cos],
        ann, sub=["年化" if T(c).get("est") else "" for c in cos])
    same = all(c.get("ytd") for c in cos) and len({c["ytd"]["y"] for c in cos}) == 1     # 跨年時各家進度不同, 不同年度不能比
    if same:
        add(G, "%d年累計 EPS" % (me["ytd"]["y"] - 1911), "元", 2, [c["ytd"]["eps"] for c in cos], "月數不同，不排名",
            sub=["1–%d月%s" % (c["ytd"]["m"], "自結" if c["ytd"].get("self") else "") for c in cos], rank=False)
    G = "成長"
    def pair(c, k):
        a, b = c["y"].get(Y) or {}, c["y"].get(Y - 1) or {}
        if k == "ni" and a.get("off") != b.get("off"):     # 兩年口徑不同 (歸屬母公司 vs 合併) 就都用合併淨利
            k = "nt"
        return a.get(k), b.get(k)

    def turn(a, b):
        """有一年是虧損就不算百分比, 用文字講"""
        if a is None or b is None:
            return ""
        if a > 0 and b > 0:
            return "大增、基期低" if a > b * 11 else ""   # 從幾乎零開始, 「年增 10658%」沒有意義
        return "轉虧" if b > 0 else "轉盈" if a > 0 else "連兩年虧損"
    up = lambda k: [(a / b - 1) * 100 if a and b and a > 0 and b > 0 and not turn(a, b) else None for a, b in (pair(c, k) for c in cos)]
    tn = lambda k: [turn(*pair(c, k)) for c in cos]
    g_ni = add(G, "%d年稅後淨利年增" % R, "%", 1, up("ni"), "其中一年虧損、或前一年幾乎是零的不算百分比", sub=tn("ni"))
    add(G, "%d年 EPS 年增" % R, "%", 1, up("eps"), "其中一年虧損、或前一年幾乎是零的不算百分比", sub=tn("eps"))
    add(G, "%d年營收年增" % R, "%", 1, [grow(c, "rev") for c in cos])
    if any(c.get("ry") for c in cos[1:]):
        ry = max(c["ry"]["y"] for c in cos if c.get("ry"))
        rv = [c["ry"] if (c.get("ry") or {}).get("y") == ry else None for c in cos]
        add(G, "%d年累計營收年增" % (ry - 1911), "%", 1, [r and r["v"] for r in rv],
            "月營收累計比前一年同期" + ("" if rv[0] else "。本公司登錄興櫃前沒有公布月營收，還不能比"),
            sub=["1–%d月" % r["m"] if r else "" for r in rv])
    G = "獲利能力"

    def margin(name, pairs, sub=None):
        """營收幾乎是零的公司 (生技) 利潤率會變成 -200341%, 不列"""
        v = [div(a, b, 100) for a, b in pairs]
        few = [x is not None and abs(x) > 1000 for x in v]
        return add(G, name, "%", 1, [None if f else x for f, x in zip(few, v)], sub=["營收太少" if f else x for f, x in zip(few, sub or [""] * len(v))])
    gm = margin("%d年毛利率" % R, [(yv(c, "gp"), yv(c, "rev")) for c in cos])
    margin("%d年營業利益率" % R, [(yv(c, "op"), yv(c, "rev")) for c in cos])
    margin("%d年稅後淨利率" % R, [(yv(c, "ni"), yv(c, "rev")) for c in cos])
    if same:
        s = ["1–%d月" % c["ytd"]["m"] for c in cos]
        yy = me["ytd"]["y"] - 1911
        margin("%d年累計毛利率" % yy, [(c["ytd"]["gp"], c["ytd"]["rev"]) for c in cos], s)
        margin("%d年累計稅後淨利率" % yy, [(c["ytd"]["ni"], c["ytd"]["rev"]) for c in cos], s)

    def roe(c):
        b = [c["bs"].get(y) or {} for y in (Y, Y - 1)]
        eq = [x.get("eo" if all(z.get("eo") is not None for z in b) else "eq") for x in b]
        if None in eq or min(eq) <= 0:                     # 淨值是負的: 虧損除以負數會變成很高的正 ROE
            return None, "淨值為負" if None not in eq else ""
        return div(yv(c, "ni"), sum(eq) / 2, 100), ""
    re_ = [roe(c) for c in cos]
    add(G, "%d年股東權益報酬率 ROE" % R, "%", 1, [r[0] for r in re_], "稅後淨利 ÷ 年初年底平均股東權益；股東權益是負的不算", sub=[r[1] for r in re_])
    G = "財務結構"
    bs = lambda c, k: (c["bs"].get(Y) or {}).get(k)
    add(G, "%d年底負債比率" % R, "%", 1, [div(bs(c, "li"), bs(c, "ta"), 100) for c in cos])
    add(G, "%d年底流動比率" % R, "%", 1, [div(bs(c, "ca"), bs(c, "cl"), 100) for c in cos])

    # ── 重點 (只陳述算出來的數字) ──
    n, pts = len(cos), []
    nth = lambda o: "最高" if o["rk"][0] == 1 else "最低" if o["rk"][0] == o["rk"][1] else "第 %d 高" % o["rk"][0]
    others = lambda o, u="": "、".join("%s %s%s" % (c["name"], v, u) for c, v in zip(cos[1:], o["v"][1:]) if v is not None)
    if me.get("pxsrc"):
        pts.append("%s，股價先用%s %g 元算。" % ("還沒登錄、沒有成交價" if me["pxsrc"] == "認購價" else "%s 沒有成交" % me["date"][5:].replace("-", "/"),
                                    "推薦券商認購價" if me["pxsrc"] == "認購價" else me["pxsrc"], me["px"]))
    if eps.get("rk"):
        pts.append("EPS：%d 年 %s 元，%d 家中%s（%s）。" % (R, eps["v"][0], eps["rk"][1], nth(eps), others(eps)))
    bits = []
    if pe_y.get("rk"):
        bits.append("用 %d 年全年獲利算本益比 %s 倍，%s，同業中位 %s 倍" % (R, pe_y["v"][0], nth(pe_y), pe_y["med"]))
    if pe_t.get("rk"):
        bits.append("用%s算 %s 倍，%s，同業近四季中位 %s 倍" % (how or "近四季", pe_t["v"][0], nth(pe_t), pe_t["med"]))
    if bits:
        pts.append("股價相對 EPS：" + "；".join(bits) + "。")
    if (yv(me, "ni") or 0) < 0:
        pts.append("%d 年稅後虧損，算不出本益比%s。" % (R, "；股價淨值比 %s 倍，%s，同業中位 %s 倍" % (pb["v"][0], nth(pb), pb["med"]) if pb.get("rk") else ""))
    e1, e2 = yv(me, "eps"), div(yv(me, "ni"), me.get("sh"))
    if e1 and e2 and e2 > 0 and not 0.67 < e2 / e1 < 1.5:
        pts.append("股數變動大：%d 年財報 EPS %s 元，用現在的股數攤是 %.2f 元；上面的本益比用現在的股數算。" % (R, round(e1, 2), e2))
    if tn("ni")[0]:
        t = tn("ni")[0]
        pts.append("成長：%s（%d 年 %s → %d 年 %s）。" % ("稅後" + t if t[0] == "連" else "%d 年稅後淨利%s" % (R, t),
                                                    R - 1, money(pair(me, "ni")[1]), R, money(pair(me, "ni")[0])))
    if g_ni.get("rk"):
        pts.append("成長：%d 年稅後淨利年增 %s%%，%s（%s）。" % (R, g_ni["v"][0], nth(g_ni), others(g_ni, "%")))
    if gm.get("rk"):
        pts.append("毛利率：%d 年 %s%%，%s（%s）。" % (R, gm["v"][0], nth(gm), others(gm, "%")))
    a, b = yv(me, "ni"), yv(me, "nt")
    if a and b and abs(a - b) > 0.03 * abs(b):
        pts.append("有非控制權益：%d 年合併淨利 %s，歸屬母公司 %s；本益比用歸屬母公司算%s。" % (
            R, money(b), money(a), "，但自結數沒有拆開、年化那格是用合併淨利" if est and T(me).get("self") else ""))
    if est and me.get("h1") and me["ytd"]["m"] > 6:
        a, b, m = me["h1"]["ni"], me["ytd"]["ni"], me["ytd"]["m"]
        if a is not None and b is not None:
            late = "7 月" if m == 7 else "7–%d 月" % m
            pts.append("年化基礎：上半年財報稅後淨利 %s，1–%d 月自結 %s，%s。自結數未經會計師查核。" % (
                money(a), m, money(b), "%s占 %.0f%%（照月數平均是 %.0f%%）" % (late, (b - a) / b * 100, (m - 6) / m * 100) if b > a > 0 else
                "%s合計 %s" % (late, money(b - a))))
    return {"asof": me.get("date") or max([c["date"] for c in cos if c.get("date")] or [""]), "Y": R, "cols": [{"code": c["code"], "name": c["name"]} for c in cos], "rows": rows, "pts": pts}


# ---------------------------------------------------------------- 主程式
def static(code, info, old, basics):
    """表格與同業 (同一份 PDF 只解析一次; 地端讀好的 src=local 直接沿用)"""
    pdf = info["pdf"]
    if old and old.get("pdf") == pdf and (old.get("ver") == PARSER_VER or old.get("src") == "local"):
        return {k: old[k] for k in ("src", "tables", "peer", "checks")}
    raw = parse_isolated(E.get_pdf(pdf.replace(E.TPEX, "")))
    tabs = tables_from(raw["grids"])
    ok, bad = run_checks(tabs)
    scan = raw["blank"] >= raw["pages"] / 2
    return {"src": "scan" if scan else "text", "tables": tabs, "peer": parse_peers(raw["text"], basics, code),
            "checks": {"ok": ok, "bad": bad}}


def build(code, info, old, basics, quotes, funds, today):
    st = static(code, info, old, basics)
    out = {"name": info["name"], "pdf": info["pdf"], "ver": PARSER_VER, **st}
    try:
        return add_cmp(out, code, info, basics, quotes, funds, today)
    except Exception as e:
        if old and old.get("cmp") and old.get("pdf") == info["pdf"]:
            raise                                          # 有上一版的比較 → 整家保留, 不寫半套
        print("  %s %s 比較算不出來, 先只放表格: %s" % (code, info["name"], str(e)[:120]))
        return {k: v for k, v in out.items() if k != "cmp"}


def add_cmp(out, code, info, basics, quotes, funds, today):
    par = re.match(r"[\d.]+", info.get("par") or "")
    me = None
    if code in basics:
        try:
            me = company(code, basics, quotes, funds, today)
        except NoData:                                     # FinMind 還沒有這家的財報 → 股價照抓, 財報全靠 PDF
            me = dict(quotes.get(code) or {}, code=code, y={}, bs={}, sh=basics[code].get("shares"), cap=basics[code].get("cap"))
    if me is None:                                         # 還沒登錄: 官方檔沒有它, 財報全靠 PDF
        me = {"code": code, "y": {}, "bs": {}, "cap": info.get("cap")}
    me["name"] = info["name"]
    if not me.get("sh") and info.get("cap"):               # 還沒登錄、官方檔沒有股數: 資本額 ÷ 面額 (沒寫面額當 10 元)
        me["sh"] = info["cap"] / float(par.group(0) if par else 10)
    out["checks"] = dict(out["checks"], off=overlay_pdf(me, out["tables"]))
    price = next((float(b["price"]) for b in info["brokers"] if b.get("price") and b.get("role") == "主辦"), None) \
        or next((float(b["price"]) for b in info["brokers"] if b.get("price")), None)
    if not me.get("px") and price and info.get("status") == "soon":      # 認購價只給還沒登錄的用; 已登錄卻沒股價的就空著
        me.update(px=price, pxsrc="認購價")
    peers = []
    for c in out["peer"]["codes"]:
        try:
            peers.append(company(c, basics, quotes, funds, today))
        except NoData as e:                                # 額度用完、連線失敗會往外丟 → 整家保留上一版, 不寫少一家同業的半套
            print("    (%s 同業略過: %s)" % (code, e))
    Y = pick_year([me] + peers) if peers else None
    if not Y:
        return out                                         # 只有表格, 沒得比
    for c in [me] + peers:
        fill_eps(c)
    cmp_ = out["cmp"] = compare([me] + peers, Y)
    if me.get("pxsrc"):
        cmp_["px"] = me["pxsrc"]
    if price and me.get("px") and me.get("pxsrc") != "認購價":
        coded = [x for x in out["peer"]["rows"] if x["code"]]
        k, kn = next(((k, n) for k, n in (("pe", "本益比"), ("pb", "股價淨值比")) if any(x["k"] == k for x in coded)), ("", ""))
        avg = [x["pe"][-1] for x in coded if x["k"] == k and x["pe"][-1] is not None]
        now = [v for v in next((x["v"][1:] for x in cmp_["rows"] if x["l"].startswith("股價淨值比" if k == "pb" else "本益比（近四季")), []) if v is not None]
        t = "%s %s %g 元，是推薦券商認購價 %g 元的 %.1f 倍" % (me["date"][5:].replace("-", "/"), me.get("pxsrc") or "最後成交價", me["px"], price, me["px"] / price)
        # PDF 寫的採用區間含「上市/上櫃類股平均」→ 只拿採樣同業的三個月平均來比; 有一家沒讀到就不寫, 區間會錯
        if avg and now and {x["code"] for x in coded if x["k"] == k} >= set(out["peer"]["codes"]):
            t += "；券商訂價時採樣同業%s %%s 倍，現在是 %%s 倍" % kn % tuple(
                "%g" % min(v) if min(v) == max(v) else "%g–%g" % (min(v), max(v)) for v in (avg, now))
        cmp_["pts"].append(t + "。")
    return out


def summary(o):
    """清單欄位用: 本益比 vs 同業中位"""
    r = {"src": o["src"]}
    if o.get("cmp"):
        get = lambda pat: next((x for x in o["cmp"]["rows"] if re.search(pat, x["l"])), {})
        pe, eps = get(r"^本益比（\d+年全年"), get(r"^\d+年 EPS（財報）")
        r.update(y=o["cmp"]["Y"], pe=pe["v"][0], med=pe.get("med"), rk=pe.get("rk"), eps=eps["v"][0], erk=eps.get("rk"))
        if o["cmp"].get("px"):
            r["px"] = o["cmp"]["px"]                       # 股價不是當天成交價 (前日均價/認購價)
    return r


def main():
    with open(E.OUT, encoding="utf-8") as f:
        rows = {}
        for r in json.load(f)["rows"]:
            rows.setdefault(r["code"], r)
    only = set(sys.argv[1:])                               # 測試用: 只跑指定代號
    os.makedirs(FIN_DIR, exist_ok=True)
    today = datetime.datetime.now(E.TW).date()
    for i in range(3):
        basics = E.fetch_basics()
        try:
            quotes = bulk(basics)
            break
        except RuntimeError as e:
            print("  官方檔不完整: %s" % e)
            time.sleep(20)
    else:
        sys.exit("官方檔不完整, 這輪不更新, 保留上一版")
    funds = Funds(today)
    cos, failed, changed = {}, 0, 0
    for code, info in rows.items():
        path = os.path.join(FIN_DIR, code + ".json")
        old = None
        if os.path.exists(path):
            with open(path, encoding="utf-8") as f:
                old = json.load(f)
        new = old
        if info.get("pdf") and (not only or code in only):
            try:
                new = build(code, info, old, basics, quotes, funds, today)
            except Exception as e:
                failed += 1
                print("  %s %s 失敗, 保留上一版: %s" % (code, info["name"], str(e)[:160]))
        if old:                                            # 這輪沒更新到的, 它的同業快取也要留著
            funds.used.update([code] + old["peer"]["codes"])
        if new is None:
            continue
        cos[code] = summary(new)
        if new != old:
            write_json(path, new)
            changed += 1
    funds.save()
    for fn in os.listdir(FIN_DIR):                         # 滿一年移出清單的
        if fn[0] != "_" and fn.endswith(".json") and fn[:-5] not in rows:
            os.unlink(os.path.join(FIN_DIR, fn))
    old = {}
    if os.path.exists(OUT):
        with open(OUT, encoding="utf-8") as f:
            old = json.load(f)
    if cos and cos != old.get("cos"):
        write_json(OUT, {"updated": datetime.datetime.now(E.TW).strftime("%Y-%m-%d %H:%M"), "cos": cos})
    src = [c["src"] for c in cos.values()]
    print("財報比較 %d 家 (有同業比較 %d): 文字 %d / 地端 %d / 掃描待讀 %d; 這輪更新 %d 檔、失敗 %d、FinMind 財報 %d 家" % (
        len(cos), sum("pe" in c for c in cos.values()), src.count("text"), src.count("local"), src.count("scan"), changed, failed, funds.calls))
    if failed and failed >= len(only or rows) / 2:
        sys.exit(1)


if __name__ == "__main__":
    if len(sys.argv) == 3 and sys.argv[1] == "--parse":
        print(json.dumps(parse_fin(sys.argv[2]), ensure_ascii=False))
    elif len(sys.argv) == 3 and sys.argv[1] == "--text":
        print(json.dumps(parse_fin(sys.argv[2], find=False), ensure_ascii=False))
    else:
        main()
