"""掛牌雷達「準備登錄興櫃」資料: 櫃買「最近登錄興櫃公司」+ 公司概況資料 PDF → ipo-radar/esb.json

來源 (全部櫃買/證交所官方; FinMind 沒有興櫃登錄、推薦券商、認購價格這類資料):
  1. POST /www/zh-tw/company/latestEmerge  date=<西元年>
       tables[0] = 近期將登錄興櫃 (預定登錄日)   tables[1] = 已登錄興櫃 (登錄日期)
       每列: 序號,代號,名稱,日期,每股面額,公司概況資料PDF,網址,名稱連結,網址連結
       ⚠ 頁面 https://www.tpex.org.tw/zh-tw/esb/listed/ipo.html 的表格是 JS 灌的, 一定要打這支。
  2. 公司概況資料 PDF (/storage/emerging_register/YYYY/MM/<ts>_CH_<code>.pdf)
       「輔導推薦證券商認購…股票之相關資訊」表: 主辦/協辦、認購日期/股數/認購價格。
       文字版用 PyMuPDF find_tables; ⚠ 約三成 (近月約一半) 是整份掃描圖檔 → rapidocr (免費本機 OCR)。
       解析結果依 PDF 網址快取在 esb_cache.json, 同一份 PDF 不重抓不重 OCR。
  3. /storage/emerging_register/EmergingNewListPrice.csv (Big5): 近一個月+即將登錄的「各推薦券商認購價」,
       結構化最可靠, 每次看到就存進快取 (CSV 只留近一個月, 不存就沒了)。
       ⚠ 同一檔會出現「登錄日以後的日期」= 追加推薦券商 (例: 7956 啟賦 11/19 元大追加), 不是登錄時的價格。
  4. POST /www/zh-tw/emerging/recomSearch: 現役興櫃股票的全部推薦券商, 主辦證券商欄 'V' (登錄後才有)。
  5. TWSE ISIN strMode=2/4/5: 目前市場 (XQ 後綴: 上市櫃 .TW / 興櫃 .TE) + 產業別。
  6. 公司基本資料開放資料 (興櫃/上櫃 TPEx OpenAPI、上市 TWSE OpenAPI) 的「實收資本額」= 目前資本額 (董事長同源)。
       PDF 上的是登錄當時的, 之後增資就舊了 (7911 PDF 4 億 → 現在 6 億), 而且約兩成 PDF 讀不到
       → 官方值優先, 還沒登錄 (官方名單沒有) 的才用 PDF。每次抓到就存進快取 basic, 抓不到時沿用。

「認購價格」≠ 承銷價: 興櫃沒有公開承銷, 這是推薦證券商登錄前自己認購的價格, 也是興櫃首日參考價。
⚠ 櫃買擋 Cloudflare Worker, 這支只在 GHA / 本機跑; headers 抄 fetch_auction_monitor.py 的配方。
Idempotent: 內容沒變就不改檔。
"""
import csv, datetime, html, io, json, os, re, sys, time

try:
    sys.stdout.reconfigure(encoding="utf-8", errors="replace")
except Exception:
    pass
import requests

HERE = os.path.dirname(os.path.abspath(__file__))
OUT = os.path.join(HERE, "esb.json")
CACHE = os.path.join(HERE, "esb_cache.json")
TPEX = "https://www.tpex.org.tw"
PARSER_VER = 1          # 解析邏輯改了就 +1, 快取裡舊版的結果會重解析
KEEP_DAYS = 365         # 已登錄的留近一年 (使用者選「今年全部」; 用滾動一年避免一月清空)
TW = datetime.timezone(datetime.timedelta(hours=8))   # GHA 在 UTC 跑; 日期/更新時間一律用台灣時間

S = requests.Session()
S.headers.update({
    "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
                  "(KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36",
    "Accept": "application/json, text/javascript, */*; q=0.01",
    "Accept-Language": "zh-TW,zh;q=0.9",
    "Referer": TPEX + "/zh-tw/esb/listed/ipo.html",
    "X-Requested-With": "XMLHttpRequest",
})


# ---------------------------------------------------------------- 券商名稱正規化
# (關鍵字, 簡稱) — 先比長的。OCR 會吐簡體/形近字, 先過 OCR_FIX 再比。
BROKERS = [
    ("華南永昌", "華南永昌"), ("永豐金", "永豐金"), ("群益金鼎", "群益金鼎"), ("中國信託", "中國信託"),
    ("合作金庫", "合庫"), ("台中銀", "台中銀"), ("臺中銀", "台中銀"), ("第一金", "第一金"),
    ("華南", "華南永昌"), ("永豐", "永豐金"), ("群益", "群益金鼎"), ("金鼎", "群益金鼎"), ("中國信", "中國信託"),
    ("中信", "中國信託"), ("合庫", "合庫"), ("台新", "台新"), ("臺新", "台新"), ("兆豐", "兆豐"),
    ("玉山", "玉山"), ("國票", "國票"), ("凱基", "凱基"), ("元大", "元大"), ("元富", "元富"), ("富邦", "富邦"),
    ("統一", "統一"), ("國泰", "國泰"), ("福邦", "福邦"), ("宏遠", "宏遠"), ("康和", "康和"), ("新光", "新光"),
    ("大展", "大展"), ("德信", "德信"), ("致和", "致和"), ("亞東", "亞東"), ("美好", "美好"), ("臺銀", "臺銀"),
    ("台銀", "臺銀"), ("日盛", "日盛"), ("安泰", "安泰"), ("犇亞", "犇亞"), ("永全", "永全"), ("光和", "光和"),
]
OCR_FIX = str.maketrans({
    "辨": "辦", "瓣": "辦", "辩": "辦", "凯": "凱", "统": "統", "国": "國", "华": "華", "银": "銀", "远": "遠",
    "豊": "豐", "丰": "豐", "兴": "興", "东": "東", "综": "綜", "证": "證", "辅": "輔", "购": "購", "价": "價",
    "认": "認", "协": "協", "荐": "薦", "额": "額", "长": "長", "订": "訂", "贵": "貴", "员": "員", "邦": "邦",
})


def norm(s):
    return re.sub(r"\s+", "", str(s or "")).translate(OCR_FIX)


def find_brokers(s):
    """字串裡依出現順序找出所有券商簡稱 (同一家重複出現只留一次)。"""
    s = norm(s)
    hits = []
    for kw, short in BROKERS:
        for m in re.finditer(re.escape(kw), s):
            hits.append((m.start(), -len(kw), m.end(), short))
    hits.sort()
    out, last_end = [], -1
    for st, _, en, short in hits:
        if st < last_end:          # 跟前一個 (較長) 關鍵字重疊
            continue
        last_end = en
        if short not in out:
            out.append(short)
    return out


def canon(s):
    """單一格的券商名 → 簡稱; 字典裡沒有就去掉公司尾巴回原名。"""
    b = find_brokers(s)
    if b:
        return b[0]
    s = norm(s)
    s = re.sub(r"(綜合)?證券.*$|股份有限公司|\(股\)公司|自營$|自$", "", s)
    return s or None


# ---------------------------------------------------------------- 數字/日期
def num_str(x):
    v = float(x)
    return ("%.4f" % v).rstrip("0").rstrip(".")


def parse_price(cell):
    """'每股新臺幣65元(註1)' / '200.00' / '新臺幣145元/股' / '每股新毫80元' → '65' / '200' …"""
    c = norm(cell)
    c = re.sub(r"[（(]註[^)）]*[)）]|註\d", "", c)
    m = re.search(r"([\d,]+(?:\.\d+)?)元", c) or re.fullmatch(r"([\d,]+(?:\.\d+)?)", c)
    if not m:
        return None
    try:
        v = float(m.group(1).replace(",", ""))
    except ValueError:
        return None
    return num_str(v) if 0 < v < 100000 else None


def parse_date(cell):
    c = norm(cell)
    m = re.search(r"(1\d{2})[年/.](\d{1,2})[月/.](\d{1,2})", c)
    return "%s/%02d/%02d" % (m.group(1), int(m.group(2)), int(m.group(3))) if m else None


def parse_shares(cell):
    m = re.search(r"(\d{1,3}(?:,\d{3})+|\d{4,})", norm(cell))
    return int(m.group(1).replace(",", "")) if m else None


def parse_capital(cell):
    c = norm(cell)
    m = re.search(r"([\d,]{5,})(千)?元?", c)
    if not m:
        return None
    v = int(m.group(1).replace(",", ""))
    return v * 1000 if m.group(2) else v


def roc_to_date(s):
    m = re.match(r"(\d{2,3})/(\d{1,2})/(\d{1,2})", s or "")
    return datetime.date(int(m.group(1)) + 1911, int(m.group(2)), int(m.group(3))) if m else None


# ---------------------------------------------------------------- 1. 清單
def fetch_list():
    this_year = datetime.datetime.now(TW).date().year
    rows, seen = [], set()
    for yy in (this_year, this_year - 1):
        r = S.post(TPEX + "/www/zh-tw/company/latestEmerge",
                   data={"date": str(yy), "code": "", "response": "json"}, timeout=45)
        r.raise_for_status()
        d = r.json()
        if d.get("stat") != "ok":
            raise RuntimeError("latestEmerge stat=%s" % d.get("stat"))
        for t in d.get("tables") or []:
            soon = "將登錄" in (t.get("title") or "")
            for c in t.get("data") or []:
                if len(c) < 6 or not re.match(r"^[0-9A-Z]{4,6}$", str(c[1]).strip()):
                    continue
                code, date = str(c[1]).strip(), str(c[3]).strip()
                if (code, date) in seen:
                    continue
                seen.add((code, date))
                web = str(c[8]).strip() if len(c) > 8 and str(c[8]).startswith("http") else ""
                rows.append({
                    "code": code, "name": re.sub(r"\s+", "", str(c[2])), "date": date,
                    "soon": soon, "par": re.sub(r"\s+", "", str(c[4])).replace("新台幣", ""),
                    "pdf": str(c[5]).strip(), "web": web,
                })
        time.sleep(1)
    if not any(not r["soon"] for r in rows):
        raise RuntimeError("latestEmerge 沒有任何已登錄公司, 疑似 API 改版")
    return rows


# ---------------------------------------------------------------- 3. CSV 認購價
def fetch_price_csv():
    r = S.get(TPEX + "/storage/emerging_register/EmergingNewListPrice.csv", timeout=45)
    r.raise_for_status()
    text = r.content.decode("cp950", "replace")
    out = []
    for row in csv.reader(io.StringIO(text)):
        # 掛牌日期,股票代號,股票名稱,券商代號,券商名稱,認購價,是否覆核
        if len(row) < 6 or not re.match(r"^\d{8}$", row[0].strip()):
            continue
        d = row[0].strip()
        out.append({
            "date": "%d/%s/%s" % (int(d[:4]) - 1911, d[4:6], d[6:8]),
            "code": row[1].strip(), "bcode": row[3].strip(), "broker": canon(row[4]),
            "price": parse_price(row[5]), "ok": (row[6].strip() == "Y") if len(row) > 6 else None,
        })
    return out


# ---------------------------------------------------------------- 4. 推薦券商名單
def fetch_recom():
    r = S.post(TPEX + "/www/zh-tw/emerging/recomSearch",
               data={"type": "code", "code": "", "response": "json"},
               headers={"Referer": TPEX + "/zh-tw/esb/ipo/recommended-dealers/search/stock.html"}, timeout=60)
    r.raise_for_status()
    out = {}
    for c in (r.json().get("tables") or [{}])[0].get("data", []):
        # 股票代號,股票名稱,推薦序號,券商代號,券商名稱,主辦證券商,加入日期,...
        if len(c) < 7:
            continue
        d = re.match(r"(\d{2,3})\.(\d{2})\.(\d{2})", str(c[6]).strip())   # 有 99.05.12 這種兩位數年
        out.setdefault(str(c[0]).strip(), []).append({
            "broker": canon(c[4]), "lead": str(c[5]).strip() == "V",
            "join": "%03d/%s/%s" % (int(d.group(1)), d.group(2), d.group(3)) if d else "", "seq": c[2],
        })
    if len(out) < 100:
        raise RuntimeError("recomSearch 只有 %d 檔, 疑似 API 改版" % len(out))
    return out


# ---------------------------------------------------------------- 5. ISIN
def isin_info():
    """代號 → (市場 sii/otc/rotc, 產業別)。抓失敗回空 dict (呼叫端就不判斷終止/轉市場)。"""
    out = {}
    for mode, mk in ((2, "sii"), (4, "otc"), (5, "rotc")):
        try:
            html = requests.get("https://isin.twse.com.tw/isin/C_public.jsp?strMode=%d" % mode,
                                headers={"User-Agent": "Mozilla/5.0"}, timeout=60).content.decode("big5", "ignore")
        except Exception as e:
            print("  (ISIN strMode=%d 抓取失敗: %s)" % (mode, str(e)[:60]))
            return {}
        n = 0
        for tr in re.finditer(r"<tr>(.*?)</tr>", html, re.S):
            tds = re.findall(r"<td[^>]*>(.*?)</td>", tr.group(1), re.S)
            if len(tds) < 5:
                continue
            m = re.match(r"([0-9A-Z]{4,6})\s+\S", tds[0].strip())
            if m:
                out.setdefault(m.group(1), (mk, tds[4].strip()))
                n += 1
        if n < 100:
            print("  (ISIN strMode=%d 只有 %d 筆, 不採用)" % (mode, n))
            return {}
    return out


# ---------------------------------------------------------------- 2. PDF 解析
_TPEX_F = {"code": "SecuritiesCompanyCode", "name": "CompanyAbbreviation",
           "cap": "Paidin.Capital.NTDollars", "shares": "IssueShares", "chair": "Chairman"}
BASICS = (       # (網址, 欄位對照)
    (TPEX + "/openapi/v1/mopsfin_t187ap03_R", _TPEX_F),
    (TPEX + "/openapi/v1/mopsfin_t187ap03_O", _TPEX_F),
    ("https://openapi.twse.com.tw/v1/opendata/t187ap03_L",
     {"code": "公司代號", "name": "公司簡稱", "cap": "實收資本額", "shares": "已發行普通股數或TDR原股發行股數",
      "chair": "董事長"}),
)


def fetch_basics():
    """{代號: {name, chair, cap 目前實收資本額(元), shares 已發行股數}}。三個市場各自容錯。"""
    out = {}
    for url, k in BASICS:
        try:
            r = S.get(url, timeout=60)
            r.raise_for_status()
            n = 0
            for x in r.json():
                num = {f: str(x.get(k[f]) or "").replace(",", "").strip() for f in ("cap", "shares")}
                b = {f: int(v) for f, v in num.items() if v.isdigit() and int(v) > 0}
                if b.get("cap"):
                    for f in ("name", "chair"):           # 證交所的罕用字會給 &#28201; 這種寫法
                        b[f] = html.unescape(str(x.get(k[f]) or "")).strip()
                    out.setdefault(str(x.get(k["code"]) or "").strip(), b)
                    n += 1
            if not n:
                print("  (基本資料 %s 沒有任何實收資本額, 欄位可能改名)" % url.rsplit("/", 1)[-1])
        except Exception as e:
            print("  (基本資料 %s 抓取失敗: %s)" % (url.rsplit("/", 1)[-1], str(e)[:80]))
    return out


LABELS = (("認購日期", "date"), ("認購股數", "shares"), ("比率", "pct"), ("認購價格", "price"))


def role_of(cell):
    """只認「主辦」「協辦」(可帶推薦證券商/券商字尾, 或直接接券商名)。
    ⚠ 「主辦輔導券商聯絡人電話」那一格也是「主辦」開頭, 不能算 (第一版就是被它騙走整張表)。"""
    c = norm(cell)
    for r in ("主辦", "協辦"):
        if not c.startswith(r):
            continue
        rest = c[2:]
        if re.fullmatch(r"(輔導)?(推薦)?(證券商|券商)?[:：]?\d?", rest):
            return r
        if "聯絡" not in rest and "電話" not in rest and find_brokers(rest):
            return r
    return None


def table_from_grid(grid):
    """grid = list of rows (list of cell str or None)。回傳 {'brokers':[{role,broker,...}]} 或 None。"""
    for i, row in enumerate(grid):
        cols = [(j, role_of(c)) for j, c in enumerate(row) if role_of(c)]
        if not cols:
            continue
        brokers = [{"role": r, "raw": ""} for _, r in cols]
        # 名稱: 角色格本身帶名字 (「主辦 台新…」), 或在下面一兩列
        for k, (j, r) in enumerate(cols):
            rest = norm(row[j])[2:]
            if find_brokers(rest):
                brokers[k]["raw"] = rest
        k2 = i + 1
        while k2 < len(grid) and k2 <= i + 3:
            lab = norm(grid[k2][0]) if grid[k2] else ""
            if any(L in lab for L, _ in LABELS) or "訂定" in lab:
                break
            for k, (j, r) in enumerate(cols):
                if j < len(grid[k2]) and grid[k2][j]:
                    brokers[k]["raw"] += norm(grid[k2][j])
            k2 += 1
        for b in brokers:
            b["broker"] = canon(b["raw"]) if (find_brokers(b["raw"]) or "證券" in b["raw"]) else None
        # 數值列: 第一格是標籤; None = 合併儲存格 → 沿用左邊那格
        for row2 in grid[k2:]:
            lab = norm(row2[0]) if row2 else ""
            if "訂定" in lab or "前三個月" in lab:
                continue
            key = next((k for L, k in LABELS if L in lab), None)
            if not key:
                continue
            prev = None
            for k, (j, r) in enumerate(cols):
                v = row2[j] if j < len(row2) else None
                v = norm(v) if v else None
                if not v:
                    v = prev
                prev = v
                if key in brokers[k] or not v:
                    continue
                brokers[k][key] = {"date": parse_date, "shares": parse_shares,
                                   "price": parse_price, "pct": lambda x: x}[key](v)
        brokers = [b for b in brokers if b.get("broker")]
        return {"brokers": brokers} if brokers else None
    return None


PROSE_PRICE = re.compile(r"認購價格(?:為|訂為|定為|議定為)?每股(?:新臺幣|新台幣)?([\d,]+(?:\.\d+)?)元")


def info_fields(text_rows):
    """董事長/資本額/輔導推薦證券商/主辦聯絡人 這張小表 (每列 = [標籤, 值])。"""
    info = {}
    for row in text_rows:
        if not row:
            continue
        lab = norm(row[0])
        val = "".join(norm(c) for c in row[1:] if c)
        if not val:
            continue
        if lab.startswith("董事長") and "chair" not in info:
            info["chair"] = val[:20]
        elif lab.startswith("資本額") and "cap" not in info:
            info["cap"] = parse_capital(val)
        elif lab.startswith("輔導推薦證券商") and "list" not in info:
            info["list"] = find_brokers(val)
        elif lab.startswith("主辦輔導") and "lead" not in info:
            b = find_brokers(val)
            if b:
                info["lead"] = b[0]
    return info


TABLE_HINT = ("主辦", "認購價格", "董事長", "輔導推薦證券商")
PRICE_SEQ = re.compile(r"認購價格(?:[（(]註\d?[)）])?((?:(?:每股)?(?:新臺幣|新台幣)?[\d,]+(?:\.\d+)?元?(?:整)?(?:/股)?"
                       r"(?:[（(]註\d?[)）])?){1,8})")


def price_row_of(grid):
    """表裡「認購價格」那一列 (不是「認購價格之訂定依據」) → 各欄價格 (合併儲存格往右沿用)。"""
    for row in grid:
        lab = norm(row[0]) if row else ""
        if "認購價格" in lab and "訂定" not in lab:
            vals, prev = [], None
            for c in row[1:]:
                v = parse_price(c) if c else None
                v = v or (prev if c is None else None)
                prev = v
                vals.append(v)
            if any(vals):
                return vals
    return None


def text_fallback(full, res):
    """找不到表格 (或安全模式) 時, 從純文字抓: 主辦聯絡人那格 → 主辦; 輔導推薦證券商那格 → 全部;
    「認購價格」後面連著的數字 → 價格 (1 個 = 全部同價; 個數 = 家數 → 依序)。"""
    m = re.search(r"主辦輔導券商聯絡人(?:及)?電話(.{0,40})", full)
    lead = find_brokers(m.group(1))[0] if m and find_brokers(m.group(1)) else None
    m = re.search(r"輔導推薦證券商(.{0,160}?)主辦輔導", full)
    lst = find_brokers(m.group(1)) if m else []
    if lead and lead not in lst:
        lst.insert(0, lead)
    if not lead:
        return
    res.setdefault("lead", lead)
    res.setdefault("list", lst)
    brokers = [{"role": "主辦" if b == lead else "協辦", "broker": b} for b in lst]
    m = PRICE_SEQ.search(full)
    if m:
        ps = [parse_price(x + "元") for x in re.findall(r"([\d,]+(?:\.\d+)?)(?=元|每股|新臺幣|新台幣|$|[（(])", m.group(1))]
        ps = [p for p in ps if p]
        if len(ps) == 1 or (ps and len(ps) == len(brokers)):
            for i, b in enumerate(brokers):
                b["price"] = ps[0] if len(ps) == 1 else ps[i]
    res["brokers"] = brokers
    res["method"] = "text"


def parse_pdf_text(doc):
    res = {"brokers": None}
    grids = []                      # [(page, rows)]
    safe = os.environ.get("ESB_SAFE") == "1"
    for pi in range(min(5, doc.page_count)):
        page = doc[pi]
        txt = norm(page.get_text())
        # ⚠ 只對有那幾張表的頁面找表格: find_tables 在 7899 第 4 頁 (財報) 會讓 PyMuPDF 直接 segfault
        if len(txt) < 30 or safe or not any(h in txt for h in TABLE_HINT):
            continue
        try:
            tabs = page.find_tables().tables
        except Exception:
            tabs = []
        for t in tabs:
            try:
                grids.append((pi, t.extract()))
            except Exception:
                pass
    for gi, (pi, rows) in enumerate(grids):
        for k, v in info_fields(rows).items():
            res.setdefault(k, v)
        if res["brokers"] is None:
            # 表格跨頁 (例: 7887 價格列在下一頁) → 接上下一頁的第一張表
            nxt = [r for p2, r in grids[gi + 1:gi + 2] if p2 == pi + 1]
            tb = table_from_grid(rows + (nxt[0] if nxt else []))
            if tb:
                res["brokers"] = tb["brokers"]
        if "price_row" not in res:
            pr = price_row_of(rows)
            if pr:
                res["price_row"] = pr
    full = norm("".join(doc[p].get_text() for p in range(min(6, doc.page_count))))
    m = PROSE_PRICE.search(full)
    if m:
        res["prose_price"] = parse_price(m.group(1) + "元")
    if not res["brokers"]:
        text_fallback(full, res)
    return res


_OCR = None


def ocr_engine():
    global _OCR
    if _OCR is None:
        try:
            from rapidocr_onnxruntime import RapidOCR
            _OCR = RapidOCR()
        except Exception as e:                      # 沒裝就跳過 OCR (結構化來源仍會補)
            print("  (rapidocr 無法使用: %s)" % str(e)[:80])
            _OCR = False
    return _OCR


def ocr_grid(page):
    """OCR 一頁 → 依 y 分行、依 x 分格的 grid (cells = OCR 文字框)。回傳 (grid, 純文字)。"""
    eng = ocr_engine()
    if not eng:
        return [], ""
    import pymupdf
    pix = page.get_pixmap(dpi=200, colorspace=pymupdf.csRGB)
    res, _ = eng(pix.tobytes("png"))
    boxes = []
    for b in res or []:
        xs = [p[0] for p in b[0]]
        ys = [p[1] for p in b[0]]
        # x 用框的中心: 表頭「主辦/協辦」跟下面的券商名都是置中, 用左邊界對欄會錯 (7944 主協辦顛倒)
        boxes.append(((min(ys) + max(ys)) / 2, (min(xs) + max(xs)) / 2, max(ys) - min(ys), str(b[1])))
    boxes.sort()
    lines, cur, cy = [], [], None
    for y, x, h, t in boxes:
        if cy is not None and abs(y - cy) > max(14, h * 0.6):
            lines.append(sorted(cur))
            cur = []
        cur.append((x, t))
        cy = y if cy is None or not cur[:-1] else (cy + y) / 2
    if cur:
        lines.append(sorted(cur))
    return lines, "".join(t for ln in lines for _, t in ln)


def table_from_ocr(lines):
    """OCR 行 → 跟 table_from_grid 一樣的輸出。欄位對位靠 x 座標 (OCR 沒有格線)。"""
    for i, ln in enumerate(lines):
        roles = [(x, role_of(t)) for x, t in ln if role_of(t)]
        if not roles:
            continue
        xs = [x for x, _ in roles]
        brokers = [{"role": r, "raw": ""} for _, r in roles]

        def col(x):
            return min(range(len(xs)), key=lambda k: abs(xs[k] - x))
        j = i + 1
        while j < len(lines) and j <= i + 3:
            txt = norm("".join(t for _, t in lines[j]))
            if "購日期" in txt or "購股數" in txt:
                break
            for x, t in lines[j]:
                if "證券商名" in norm(t) and not find_brokers(t):
                    continue
                brokers[col(x)]["raw"] += norm(t)
            j += 1
        for b in brokers:
            b["broker"] = canon(b["raw"]) if find_brokers(b["raw"]) else None
        for ln2 in lines[j:j + 14]:
            cells = [(x, norm(t)) for x, t in ln2]
            lab = next((t for _, t in cells if "購價格" in t or "購日期" in t or "購股數" in t), None)
            if not lab or "訂定" in lab or "之" in lab:
                continue
            key = "price" if "購價格" in lab else "date" if "購日期" in lab else "shares"
            fn = {"price": parse_price, "date": parse_date, "shares": parse_shares}[key]
            vals = [(x, fn(t)) for x, t in cells if fn(t)]
            if key == "date" and not vals:
                vals = [(x, parse_date(t.replace(lab, ""))) for x, t in cells if parse_date(t.replace(lab, ""))]
            if not vals:
                continue
            if len(vals) == 1:          # 合併儲存格 → 全部同值
                for b in brokers:
                    b.setdefault(key, vals[0][1])
            else:
                for x, v in vals:
                    brokers[col(x)].setdefault(key, v)
        brokers = [b for b in brokers if b.get("broker")]
        return brokers or None
    return None


def parse_pdf(blob):
    import pymupdf
    doc = pymupdf.open(stream=blob, filetype="pdf")
    res = parse_pdf_text(doc)
    res["method"] = "text" if res.get("brokers") else ""
    if os.environ.get("ESB_SAFE") == "1":
        res["method"] = (res["method"] + "-safe").lstrip("-")
    need_roles = not res.get("brokers")
    need_price = need_roles or not any(b.get("price") for b in res["brokers"] or [])
    if need_roles or need_price:
        # 沒文字的頁才 OCR (有文字的頁 OCR 也不會比較好)
        img_pages = [p for p in range(min(4, doc.page_count)) if len(doc[p].get_text().strip()) < 30]
        lines_all, text_all = [], ""
        for p in img_pages[:3]:
            lines, txt = ocr_grid(doc[p])
            lines_all += lines
            text_all += txt
            if lines_all and table_from_ocr(lines_all) and any(
                    b.get("price") for b in table_from_ocr(lines_all) or []):
                break
        if img_pages and not ocr_engine():
            res["ocr_missing"] = True       # 掃描頁沒讀到是因為 OCR 沒裝好 → main 不快取, 下次再解
        if lines_all:
            res["method"] = (res["method"] + "+ocr").lstrip("+")
            ob = table_from_ocr(lines_all)
            t = norm(text_all)
            m = re.search(r"主辦輔導券商聯絡人(?:及)?電話(.{0,30})", t)
            ocr_lead = find_brokers(m.group(1))[0] if m and find_brokers(m.group(1)) else None
            m = re.search(r"輔導推薦證券商(.{0,120}?)主辦輔導", t)
            ocr_list = find_brokers(m.group(1)) if m else []
            if need_roles:
                bl = ob or []
                lead = res.get("lead") or ocr_lead
                lst = res.get("list") or ocr_list
                # ⚠ OCR 表格偶爾對錯欄 (7944 主協辦顛倒) 或只讀到一家 (7935): 以「主辦輔導券商聯絡人電話」
                #   那一行 (字大、單行, OCR 很穩) 為準重排角色, 再用「輔導推薦證券商」補齊漏掉的券商
                if lead:
                    if all(b["broker"] != lead for b in bl):
                        bl.insert(0, {"role": "主辦", "broker": lead})
                    for b in bl:
                        b["role"] = "主辦" if b["broker"] == lead else "協辦"
                    for x in lst:
                        if all(b["broker"] != x for b in bl):
                            bl.append({"role": "協辦", "broker": x})
                bl.sort(key=lambda b: b.get("role") != "主辦")
                if bl:
                    res["brokers"] = bl
            elif ob and res.get("brokers"):
                pr = {b["broker"]: b.get("price") for b in ob}
                for b in res["brokers"]:
                    if not b.get("price") and pr.get(b["broker"]):
                        b["price"] = pr[b["broker"]]
            if ocr_lead:
                res.setdefault("lead", ocr_lead)
            if ocr_list:
                res.setdefault("list", ocr_list)
            m = re.search(r"資本額(.{0,40})", t)
            if m and parse_capital(m.group(1)):
                res.setdefault("cap", parse_capital(m.group(1)))
            # 董事長不從 OCR 取: 實測常抓到下一格的總經理 (7944), 還會吐簡體字
            m = PROSE_PRICE.search(t)
            if m and not res.get("prose_price"):
                res["prose_price"] = parse_price(m.group(1) + "元")
    # 角色在掃描頁、價格列在下一頁的文字表 (例: 7745) → 依欄位順序對上
    bl, pr = res.get("brokers") or [], [v for v in res.get("price_row") or [] if v]
    if bl and not any(b.get("price") for b in bl) and pr:
        if len(pr) >= len(bl):
            for b, v in zip(bl, pr):
                b["price"] = v
        elif len(set(pr)) == 1:
            for b in bl:
                b["price"] = pr[0]
        elif len(pr) == 2 and bl[0].get("role") == "主辦":
            # 常見版型: 主辦一格、協辦們合併一格 (7745: 33.8 / 35)
            for i, b in enumerate(bl):
                b["price"] = pr[0] if i == 0 else pr[1]
    # 合併儲存格: 只讀到一個價格、其他家空白 → 同價
    ps = {b.get("price") for b in bl if b.get("price")}
    if len(ps) == 1 and any(not b.get("price") for b in bl):
        for b in bl:
            if not b.get("price"):
                b["price"] = next(iter(ps))
    for b in res.get("brokers") or []:
        b.pop("raw", None)
        b.pop("pct", None)
    return res


def parse_pdf_isolated(blob):
    """在子程序裡解析: PyMuPDF / onnxruntime 是原生程式庫, 遇到怪 PDF 可能直接 segfault
    (2026-12-04 本機批次跑過一次 exit 139)。隔離後一份壞檔只會讓那一份失敗, 不會拖垮整批。"""
    import subprocess, tempfile
    fd, path = tempfile.mkstemp(suffix=".pdf")
    try:
        with os.fdopen(fd, "wb") as f:
            f.write(blob)
        cmd = [sys.executable, os.path.abspath(__file__), "--parse", path]
        env = dict(os.environ, PYTHONIOENCODING="utf-8")     # 子程序印 JSON 用 UTF-8 (Windows 管線預設 cp950)
        p = subprocess.run(cmd, capture_output=True, timeout=900, env=env)
        if p.returncode != 0:
            # 崩潰 → 安全模式重來一次 (不用 find_tables, 只靠純文字 + OCR)
            print("  (解析子程序結束碼 %d, 改用安全模式重試)" % p.returncode)
            p = subprocess.run(cmd, capture_output=True, timeout=900, env=dict(env, ESB_SAFE="1"))
        if p.returncode != 0:
            raise RuntimeError("解析子程序結束碼 %d %s" % (p.returncode, p.stderr.decode("utf-8", "replace")[-160:]))
        out = p.stdout.decode("utf-8", "replace").strip().splitlines()
        for ln in out[:-1]:
            print("   " + ln[:160])
        if not out:
            raise RuntimeError("解析子程序沒有輸出 %s" % p.stderr.decode("utf-8", "replace")[-160:])
        return json.loads(out[-1])
    finally:
        try:
            os.unlink(path)
        except OSError:
            pass


def get_pdf(url):
    r = S.get(TPEX + url, timeout=90, headers={"Accept": "application/pdf,*/*"})
    r.raise_for_status()
    if not r.content.startswith(b"%PDF"):
        raise RuntimeError("不是 PDF (%d bytes)" % len(r.content))
    return r.content


# ---------------------------------------------------------------- 合併
def merge(row, pdf, recom, csv_rows, isin, basics):
    code, reg = row["code"], row["date"]
    out = {k: row[k] for k in ("code", "name", "date", "par", "web")}
    u = row["pdf"]                       # 只收櫃買自己的路徑/網址 (頁面會把它當連結)
    out["pdf"] = TPEX + u if u.startswith("/") else u if u.startswith(TPEX + "/") else ""
    pdf = pdf or {}
    src = {}

    # ── 推薦券商 + 角色: PDF 文字表 > 櫃買推薦券商名單 > OCR > CSV (沒角色) ──
    brokers, rec = None, recom.get(code) or []
    rec_init = [r for r in rec if not r["join"] or r["join"] <= reg]
    if pdf.get("brokers") and pdf.get("method", "").startswith("text"):
        brokers, src["role"] = [dict(b) for b in pdf["brokers"]], "pdf"
    elif rec_init and any(r["lead"] for r in rec_init):
        brokers = [{"role": "主辦" if r["lead"] else "協辦", "broker": r["broker"]}
                   for r in sorted(rec_init, key=lambda r: (not r["lead"], r["seq"]))]
        src["role"] = "tpex"
        pb = {b["broker"]: b for b in pdf.get("brokers") or []}
        for b in brokers:                                  # OCR 讀到的日期/股數/價格照樣帶上
            for k in ("date", "shares", "price"):
                if pb.get(b["broker"], {}).get(k):
                    b[k] = pb[b["broker"]][k]
    elif pdf.get("brokers"):
        brokers, src["role"] = [dict(b) for b in pdf["brokers"]], "ocr"
    if not brokers and pdf.get("lead"):                   # 只讀到「主辦聯絡人」那一格
        lst = pdf.get("list") or [pdf["lead"]]
        brokers = [{"role": "主辦" if b == pdf["lead"] else "協辦", "broker": b} for b in lst]
        src["role"] = "pdf"
    # 表格只印出前幾欄的 (例: 7909 表上 2 家、「輔導推薦證券商」寫 4 家) → 用清單/櫃買名單補齊協辦
    if brokers:
        extra = list(pdf.get("list") or []) + [r["broker"] for r in rec_init]
        for x in extra:
            if x and all(b["broker"] != x for b in brokers):
                brokers.append({"role": "協辦", "broker": x})
    init_csv = [c for c in csv_rows if c["code"] == code and c["date"] == reg]
    if not brokers and init_csv:
        brokers = [{"role": "", "broker": c["broker"]} for c in init_csv]
        src["role"] = "csv"
    brokers = brokers or []

    # ── 認購價格: CSV (櫃買結構化) > PDF 表 > PDF 內文「認購價格為每股…元」 ──
    cp = {c["broker"]: c["price"] for c in init_csv if c["price"]}
    if cp:
        src["price"] = "csv"
    for b in brokers:
        if cp.get(b["broker"]):
            if b.get("price") and b["price"] != cp[b["broker"]]:
                print("  ! %s %s 認購價 PDF=%s CSV=%s (用 CSV)" % (code, b["broker"], b["price"], cp[b["broker"]]))
            b["price"] = cp[b["broker"]]
        elif b.get("price"):
            src.setdefault("price", "pdf" if src.get("role") == "pdf" else "ocr")
    if brokers and not any(b.get("price") for b in brokers) and pdf.get("prose_price"):
        for b in brokers:
            b["price"] = pdf["prose_price"]
        src["price"] = "pdf"
    # 新加入、PDF 表沒有的 CSV 券商 (少見) 也補進來
    for c in init_csv:
        if c["broker"] and all(b["broker"] != c["broker"] for b in brokers):
            brokers.append({"role": "協辦" if any(b.get("role") for b in brokers) else "",
                            "broker": c["broker"], "price": c["price"]})
    out["brokers"] = [{k: v for k, v in b.items() if v not in (None, "")} for b in brokers]

    # ── 追加推薦 (登錄日之後才加入的券商) ──
    adds = {}
    for r in rec:
        if r["join"] and r["join"] > reg:
            adds[r["broker"]] = {"broker": r["broker"], "date": r["join"]}
    for c in csv_rows:
        if c["code"] == code and c["date"] > reg and c["broker"]:
            adds.setdefault(c["broker"], {"broker": c["broker"], "date": c["date"]})["price"] = c["price"]
    if adds:
        out["adds"] = sorted(adds.values(), key=lambda a: a["date"])

    for k in ("cap", "chair"):
        if pdf.get(k):
            out[k] = pdf[k]
    # OCR 偶爾讀丟「千元」單位 (7926 讀成 150018 元) → 不合理的資本額寧可空白, 不硬猜乘 1000
    if out.get("cap") and not (10_000_000 <= out["cap"] <= 500_000_000_000):
        out.pop("cap")
    b = basics.get(code) or {}            # 官方目前的資料優先 (PDF 是登錄當時的)
    if b.get("chair"):
        out["chair"] = b["chair"]
    if b.get("cap"):
        out["cap"] = b["cap"]
        src["cap"] = "tpex"
    elif out.get("cap"):
        src["cap"] = "pdf"
    mk, ind = (isin.get(code) or (None, ""))
    if ind:
        out["ind"] = ind
    # ── 狀態 / XQ 後綴 ──
    today = datetime.datetime.now(TW).date()
    d = roc_to_date(reg)
    if row["soon"] and (not d or d > today):
        out["status"] = "soon"
    elif mk in ("sii", "otc"):
        out["status"] = "up"                 # 已轉上市櫃
    elif isin and mk is None and d and (today - d).days > 3:
        out["status"] = "gone"               # ISIN 查不到 = 已終止興櫃
    else:
        out["status"] = "reg"
    out["xq"] = ".TW" if mk in ("sii", "otc") else ".TE"
    out["src"] = src
    return out


def main():
    cache = {"ver": PARSER_VER, "pdf": {}, "csv": {}}
    if os.path.exists(CACHE):
        with open(CACHE, encoding="utf-8") as f:
            cache = json.load(f)
    cache.setdefault("pdf", {})
    cache.setdefault("csv", {})
    fails = cache.setdefault("fail", {})      # url → 連續失敗次數 (避免壞檔每天重抓、重 OCR)

    rows = fetch_list()
    today = datetime.datetime.now(TW).date()
    rows = [r for r in rows if r["soon"] or (roc_to_date(r["date"]) and
                                              (today - roc_to_date(r["date"])).days <= KEEP_DAYS)]
    print("清單: 即將登錄 %d / 近一年已登錄 %d" % (sum(r["soon"] for r in rows),
                                             sum(not r["soon"] for r in rows)))

    # CSV: 每次看到就存 (CSV 只留近一個月)
    try:
        for c in fetch_price_csv():
            cache["csv"]["%s|%s|%s" % (c["code"], c["date"], c["bcode"])] = c
    except Exception as e:
        print("  (認購價 CSV 抓取失敗: %s)" % str(e)[:80])
    csv_rows = list(cache["csv"].values())
    try:
        recom = fetch_recom()
    except Exception as e:
        print("  (推薦券商名單抓取失敗: %s)" % str(e)[:80])
        recom = {}
    isin = isin_info()
    print("推薦券商名單 %d 檔 / ISIN %d 檔 / CSV 累計 %d 列" % (len(recom), len(isin), len(csv_rows)))

    # PDF: 新的或解析版本變了才抓
    keep = set()
    for r in rows:
        url = r["pdf"]
        if not url:
            continue
        keep.add(url)
        hit = cache["pdf"].get(url)
        if hit and hit.get("ver") == PARSER_VER:
            continue
        if fails.get(url, 0) >= 4:
            print("  PDF %s 已連續失敗 %d 次, 先跳過 (清掉 esb_cache.json 的 fail 項目可重試)" % (r["code"], fails[url]))
            continue
        try:
            res = parse_pdf_isolated(get_pdf(url))
            if res.pop("ocr_missing", False):
                print("  ⚠ PDF %s 是掃描檔但 OCR 無法使用 → 這次不快取 (檢查 rapidocr_onnxruntime 安裝)" % r["code"])
            else:
                res["ver"] = PARSER_VER
                cache["pdf"][url] = res
                fails.pop(url, None)
            print("  PDF %s %s: %s 主辦=%s 價=%s" % (
                r["code"], r["name"], res.get("method") or "失敗",
                next((b["broker"] for b in res.get("brokers") or [] if b.get("role") == "主辦"), res.get("lead")),
                ",".join(sorted({b.get("price") or "?" for b in res.get("brokers") or []})) or res.get("prose_price")))
            time.sleep(0.5)
        except Exception as e:
            fails[url] = fails.get(url, 0) + 1
            print("  PDF %s 失敗 (第 %d 次): %s" % (r["code"], fails[url], str(e)[:80]))
    cache["pdf"] = {u: v for u, v in cache["pdf"].items() if u in keep}
    cache["fail"] = {u: n for u, n in fails.items() if u in keep}
    # CSV 快取只留清單內公司 (避免無限長大)
    codes = {r["code"] for r in rows}
    cache["csv"] = {k: v for k, v in cache["csv"].items() if v["code"] in codes}
    cache["ver"] = PARSER_VER
    fresh = {c: {"cap": b["cap"], "chair": b["chair"]} for c, b in fetch_basics().items() if c in codes}
    basics = {**(cache.get("basic") or {}), **fresh}
    cache["basic"] = {c: v for c, v in basics.items() if c in codes}

    out_rows = [merge(r, cache["pdf"].get(r["pdf"]), recom, csv_rows, isin, basics) for r in rows]
    # 新的在上; 預定日是空白/「未定」(roc_to_date 回 None) 的排在同組最前面, 不能讓 int('') 整批崩
    out_rows.sort(key=lambda x: (x["status"] != "soon", -(roc_to_date(x["date"]) or datetime.date.max).toordinal()))

    miss_role = [x["code"] for x in out_rows if not any(b.get("role") == "主辦" for b in x["brokers"])]
    miss_price = [x["code"] for x in out_rows if not any(b.get("price") for b in x["brokers"])]
    miss_cap = [x["code"] for x in out_rows if not x.get("cap")]
    print("主辦缺 %d 家 %s / 認購價缺 %d 家 %s / 資本額缺 %d 家 %s" % (
        len(miss_role), miss_role[:12], len(miss_price), miss_price[:12], len(miss_cap), miss_cap[:12]))

    payload = {"updated": datetime.datetime.now(TW).strftime("%Y-%m-%d %H:%M"), "rows": out_rows}
    new = json.dumps(payload, ensure_ascii=False, separators=(",", ":"))
    old = ""
    if os.path.exists(OUT):
        with open(OUT, encoding="utf-8") as f:
            old = f.read()
    strip = lambda s: re.sub(r'"updated":"[^"]*"', "", s)
    with open(CACHE, "w", encoding="utf-8") as f:
        json.dump(cache, f, ensure_ascii=False, separators=(",", ":"), sort_keys=True)
    if not recom or not isin:
        # 少了推薦券商名單 → 追加券商/角色會退化; 少了 ISIN → 已轉上市櫃會變回 .TE。寧可留昨天的版本
        print("⚠ 推薦券商名單或 ISIN 這次抓不到, esb.json 不覆寫 (保留上一版)")
        return
    if strip(new) == strip(old):
        print("esb.json 無變化 (%d 家)" % len(out_rows))
        return
    with open(OUT, "w", encoding="utf-8") as f:
        f.write(new)
    print("已更新 esb.json: %d 家" % len(out_rows))


if __name__ == "__main__":
    if len(sys.argv) == 3 and sys.argv[1] == "--parse":      # 子程序模式 (見 parse_pdf_isolated)
        with open(sys.argv[2], "rb") as f:
            print(json.dumps(parse_pdf(f.read()), ensure_ascii=False))
    else:
        main()
