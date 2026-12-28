"""掛牌雷達資料抓取: 證交所「申請上市」+ 櫃買「申請上櫃」→ ipo-radar/data.json

來源:
  TWSE  https://www.twse.com.tw/rwd/zh/company/applylisting?response=json&yy=<民國年>
        (乾淨 JSON, 按年查; 抓近三年涵蓋在途案件)
  TPEX  https://www.tpex.org.tw/zh-tw/mainboard/applying/status/company.html
        (資料 server-render 在 HTML 表格裡, 一頁含全部年份 800+ 列)

⚠ TPEX 擋 Cloudflare Worker (aurora-live 踩過), 只能在 GHA/本機抓 — 這支永遠跑在 GHA。
Idempotent: 內容沒變就不改檔 (交給 workflow 的 git diff 判斷要不要 commit)。
"""
import json, re, sys, datetime, os, time

try:
    sys.stdout.reconfigure(encoding="utf-8", errors="replace")
except Exception:
    pass
import requests
import urllib3
urllib3.disable_warnings()

UA = {"User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) ipo-radar/1.0"}
OUT = os.path.join(os.path.dirname(os.path.abspath(__file__)), "data.json")
TW = datetime.timezone(datetime.timedelta(hours=8))   # GHA 在 UTC 跑; 更新時間要印台灣時間 (原本慢 8 小時)
# aurora 自己的競拍資料 (fetch_auction_monitor.py → repo 根目錄 _monitor_data.json, 另一支 GHA 與 CB 管線更新)
MONITOR = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "_monitor_data.json")
STALE_DAYS = 90    # 核准後一般約 3 個月內掛牌 (可申請展延); 超過又查不到競拍 → 頁面標「待確認」


def with_retry(call, tries=3, wait=60):
    """交易所偶發 5xx / 連線錯誤就等 wait 秒重試 (2026-12-13、12-14 TPEX 各回一次 Cloudflare 525,
    下一班就恢復)。4xx 與資料格式錯誤不重試, 直接失敗。"""
    for i in range(tries):
        try:
            r = call()
            if r.status_code < 500:
                r.raise_for_status()
                return r
            err = f"HTTP {r.status_code}"
        except (requests.ConnectionError, requests.Timeout) as e:
            err = repr(e)
        if i == tries - 1:
            raise RuntimeError(f"{tries} 次都失敗: {err}")
        print(f"  {err}, {wait} 秒後重試 ({i + 1}/{tries - 1})", flush=True)
        time.sleep(wait)


def roc_today_year():
    return datetime.datetime.now(TW).date().year - 1911


def fetch_twse():
    """申請上市案件。⚠ 這支 API 不理 yy 參數, 每次都回整段歷史 (~870 筆) —
    打一次就好, 並以 (代號,申請日) 去重。"""
    r = with_retry(lambda: requests.get("https://www.twse.com.tw/rwd/zh/company/applylisting",
                                        params={"response": "json"}, headers=UA, timeout=45))
    d = r.json()
    if d.get("stat") != "ok":
        raise RuntimeError(f"TWSE stat={d.get('stat')}")
    rows, seen = [], set()
    # fields: 索引,公司代號,公司簡稱,申請日期,董事長,申請時股本,審議會日期,
    #         董事會通過日期,主管機關備查(核准)日期,買賣日期,承銷商,承銷價,備註
    for it in d.get("data", []):
        key = (str(it[1]).strip(), str(it[3]).strip())
        if key in seen:
            continue
        seen.add(key)
        rows.append({
            "code": str(it[1]).strip(), "name": str(it[2]).strip(), "market": "twse",
            "apply": str(it[3]).strip(), "chair": str(it[4]).strip(),
            "committee": str(it[6]).strip(), "board": str(it[7]).strip(),
            "approve": str(it[8]).strip(), "listing": str(it[9]).strip(),
            "uw": str(it[10]).strip(), "price": str(it[11]).strip(),
            "note": str(it[12]).strip(),
        })
    if len(rows) < 30:
        raise RuntimeError(f"TWSE 只拿到 {len(rows)} 列, 疑似 API 改版")
    return rows


def fetch_tpex():
    """申請上櫃: POST /www/zh-tw/company/applicant, 年份參數是 `date` (民國年)。
    ⚠ 頁面表格是 JS 灌的, requests 抓 HTML 拿不到; 一定要打這支 API。
    ⚠ headers 抄 fetch_auction_monitor.py 的成功配方 (少了會被 Cloudflare 520)。"""
    s = requests.Session()
    s.verify = False
    s.headers.update({
        "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
                      "(KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36",
        "Accept": "application/json, text/javascript, */*; q=0.01",
        "Accept-Language": "zh-TW,zh;q=0.9",
        "Referer": "https://www.tpex.org.tw/zh-tw/mainboard/applying/status/company.html",
        "X-Requested-With": "XMLHttpRequest",
    })
    rows, seen = [], set()
    for yy in range(roc_today_year(), roc_today_year() - 3, -1):
        r = with_retry(lambda: s.post("https://www.tpex.org.tw/www/zh-tw/company/applicant",
                                      data={"date": str(yy), "response": "json"}, timeout=45))
        for c in (r.json().get("tables") or [{}])[0].get("data", []):
            c = [str(x).strip() for x in c]
            # 索引,代號,名稱,申請日,董事長,股本,審議會日,董事會通過日,核准契約日,買賣日,主辦承銷商,承銷價,備註
            if len(c) < 12 or not re.match(r"^\d{4,5}$", c[1]):
                continue
            key = (c[1], c[3])
            if key in seen:
                continue
            seen.add(key)
            rows.append({
                "code": c[1], "name": re.sub(r"\s+", "", c[2]), "market": "tpex",
                "apply": c[3], "chair": c[4],
                "committee": c[6], "board": c[7], "approve": c[8], "listing": c[9],
                "uw": c[10], "price": c[11],
                "note": c[12] if len(c) > 12 else "",
            })
    if len(rows) < 30:       # 近三年正常 100+ 筆, 太少 = API 改版, 寧可失敗別寫壞檔
        raise RuntimeError(f"TPEX 只拿到 {len(rows)} 列, 疑似 API 改版")
    return rows


def xq_suffix_map():
    """向 TWSE ISIN 問每個代號的市場, 轉成 XQ .dsl 需要的後綴。
    規則來源 = stock-dash/worker/_regen_stock_markets.py 的 MARKET_SUFFIX (實測定案):
        上市 sii(2) / 上櫃 otc(4) → .TW      興櫃 rotc(5) → .TE
    ⚠ .TWO 是 Yahoo 慣例, XQ 抓不到; 裸代碼則會被 XQ 匯入器整批丟棄 (2026-09-05 實測)。
    每天重抓 = 興櫃轉上市櫃當天後綴就跟著換, 不會像靜態表放兩個月失準。
    抓失敗回空 dict, 呼叫端退回用掛牌狀態推論。"""
    import urllib.request, ssl
    ctx = ssl.create_default_context()
    ctx.check_hostname = False
    ctx.verify_mode = ssl.CERT_NONE
    out = {}
    ISIN_MARKET.clear()
    for mode, suffix, mk in ((2, ".TW", "sii"), (4, ".TW", "otc"), (5, ".TE", "rotc")):
        try:
            html = urllib.request.urlopen(urllib.request.Request(
                "https://isin.twse.com.tw/isin/C_public.jsp?strMode=%d" % mode,
                headers={"User-Agent": "Mozilla/5.0"}), timeout=60, context=ctx
            ).read().decode("big5", "ignore")
        except Exception as e:
            print("  (ISIN strMode=%d 抓取失敗: %s)" % (mode, str(e)[:50]))
            continue
        for m in re.finditer(r"<td[^>]*>(\d{4,5})\s+[^\s<]+</td>", html):
            out.setdefault(m.group(1), suffix)   # 先到先得: 上市>上櫃>興櫃
            ISIN_MARKET.setdefault(m.group(1), mk)
    return out


# 代號 → 目前掛牌市場 (sii 上市 / otc 上櫃 / rotc 興櫃), xq_suffix_map() 順手填
ISIN_MARKET = {}


def _mkdate(y, m, d):
    try:
        return datetime.date(y, m, d)
    except ValueError:                 # 表上人工填的日期打錯 (02/30、13/01) → 當作沒填, 不能整支崩
        return None


def roc_date(s):
    m = re.match(r"(\d{2,3})/(\d{1,2})/(\d{1,2})$", str(s or "").strip())
    return _mkdate(int(m.group(1)) + 1911, int(m.group(2)), int(m.group(3))) if m else None


def ad_date(s):
    m = re.match(r"(\d{4})/(\d{1,2})/(\d{1,2})$", str(s or "").strip())
    return _mkdate(int(m.group(1)), int(m.group(2)), int(m.group(3))) if m else None


AUC_MARKET = {"櫃檯買賣": "tpex", "集中交易市場": "twse", "創新板": "twse"}


def load_auctions():
    """代號 → 競拍場次清單 (股票、沒流標、有掛牌日)。讀不到回 {}: 雷達照舊, 只是少了預計掛牌日。
    交易所「申請上市櫃」表的買賣日期要等真的掛牌才填, 已排定掛牌日、正在競拍的案件
    只有這份競拍資料知道 (2026-12-11: 7801 華芸 12/18 掛牌, 雷達卻一直顯示空白像卡住)。"""
    try:
        with open(MONITOR, encoding="utf-8") as f:
            auctions = json.load(f).get("auctions") or []
    except Exception as e:
        print("  (競拍資料讀取失敗, 略過預計掛牌日: %s)" % str(e)[:80])
        return {}
    out = {}
    for a in auctions:
        if a.get("is_cb") or str(a.get("cancelled") or "").strip().upper() == "Y":
            continue                                    # 可轉債 / 流標那場 (8058、4565 11 月各流標一次)
        if not ad_date(a.get("listing_date")):
            continue
        out.setdefault(str(a.get("code") or "").strip(), []).append(a)
    return out


def price_str(p):
    try:
        v = float(str(p).replace(",", ""))
    except ValueError:
        return ""
    return "%.2f" % v if v > 0 else ""                  # 競拍結束前是 "0"


def attach_auction(r, auctions, today):
    """已核准未掛牌的列: 併入競拍資料的預計掛牌日 / 承銷價; 核准很久又查不到競拍 → stale。"""
    ok = [d for d in (roc_date(r["board"]), roc_date(r["approve"])) if d]
    if not ok:
        return
    # 只認: ①核准 (董事會/主管機關) 之後才排的 — 同代號多年前的舊案/舊競拍不能拿來當這次的掛牌日
    #       ②同一個市場 — 同代號同時有上櫃、上市兩列已核准時不能配錯
    #       ③掛牌日不早於 7 天前 — ISIN 偶發抓不到、已掛牌列退回「已核准」時, 不能顯示幾個月前的「預計」日
    floor = today - datetime.timedelta(days=7)
    cand = [a for a in auctions.get(r["code"], [])
            if ad_date(a["listing_date"]) >= max(min(ok), floor)
            and AUC_MARKET.get(str(a.get("market") or "").strip(), r["market"]) == r["market"]]
    if cand:
        a = max(cand, key=lambda a: ad_date(a["listing_date"]))
        ld = ad_date(a["listing_date"])
        r["exp_listing"] = "%d/%02d/%02d" % (ld.year - 1911, ld.month, ld.day)
        if price_str(a.get("actual_underwrite_price")):
            r["exp_price"] = price_str(a.get("actual_underwrite_price"))
        bs, be = ad_date(a.get("bid_start")), ad_date(a.get("bid_end"))
        if bs and be:
            r["exp_bid"] = "%d/%d–%d/%d" % (bs.month, bs.day, be.month, be.day)
        # RAD-4: 底拍價 (最低投標價) + 截標日, 頁面點下去連到 IPO 競拍分析頁那一案 (#auc-<代號>)
        if price_str(a.get("min_bid_price")):
            r["auc_min"] = price_str(a.get("min_bid_price"))
        if be:
            r["auc_end"] = "%d/%02d/%02d" % (be.year - 1911, be.month, be.day)
        return
    # 只寫旗標不寫天數: 天數每天 +1 會讓 data.json 天天變、天天 commit; 天數由頁面從核准日現算
    if (today - max(ok)).days > STALE_DAYS:
        r["stale"] = 1


def status_of(r):
    # 撤銷上市契約 / 終止 / 撤回 / 駁回 也是撤件 (2026-09-13: 8215/3550/3599/6950 的 2008~2024 老案件
    # 備註寫「撤銷上市契約」卻被當「已核准」, 沒勾「含已上市櫃」也一直掛在雷達上)
    if re.search(r"自撤|退件|撤件|退回|撤銷|終止|撤回|駁回|不予", r["note"]):
        return "dead"
    if r["listing"]:
        return "listed"
    if r["approve"] or r["board"]:
        return "pass"
    return "wait"


def stage_of(r):
    if r["listing"]:
        return 4
    if r["approve"] or r["board"]:
        return 3
    if r["committee"]:
        return 2
    return 1


# ---- RAD-2 近 7 天變動: 每次 data.json 內容有變, 逐檔比「關卡」寫進 changes.json (保留 30 天) ----
CHANGES = os.path.join(os.path.dirname(os.path.abspath(__file__)), "changes.json")
KEEP_DAYS = 30
# 關卡: 申請 → 審議會 → 董事會通過 → 核准 (TWSE 主管機關備查 / TPEX 核准契約) → 掛牌; 撤件最後
LEVEL_RANK = {"apply": 1, "committee": 2, "board": 3, "approve": 4, "listed": 5, "dead": 6}
LEVEL_DATE = {"apply": "apply", "committee": "committee", "board": "board", "approve": "approve", "listed": "listing"}


def level_of(r):
    st = r.get("status")
    if st in ("dead", "listed"):
        return st
    if r.get("approve"):
        return "approve"
    if r.get("board"):
        return "board"
    return "committee" if r.get("committee") else "apply"


def diff_changes(old_rows, new_rows, seen):
    """old → new 的關卡變化。新進榜 from=None; 只記往前走 (含撤件),
    往回退不記 — ISIN 偶發抓不到時已掛牌列會暫時退回「已核准」, 那是雜訊不是變動。
    date = 該關卡在交易所表上的日期 (沒有或比偵測日晚就用偵測日); seen = 偵測到的日期 (台灣時間)。"""
    if len(old_rows) < 30:              # 舊檔不存在 / 壞掉 → 沒有基準, 不能把整份當新進榜
        return []
    key = lambda r: (r.get("code"), r.get("market"), r.get("apply"))
    old = {key(r): r for r in old_rows}
    out = []
    for r in new_rows:
        to = level_of(r)
        o = old.get(key(r))
        frm = level_of(o) if o else None
        if o and LEVEL_RANK[to] <= LEVEL_RANK[frm]:
            continue
        ev = roc_date(r.get(LEVEL_DATE.get(to, ""), ""))
        # 關卡日期早於偵測日 30 天以上 = 不是新變動 (ISIN 抓不到時舊案重新冒出來、或 30 天保留期過後
        # 同一案再被記一次), 不記 (2026-12-28 審查建議)
        if ev and (datetime.date.fromisoformat(seen) - ev).days > KEEP_DAYS:
            continue
        date = ev.isoformat() if ev and ev.isoformat() <= seen else seen
        out.append({"date": date, "seen": seen, "code": r["code"], "name": r.get("name", ""),
                    "market": r.get("market", ""), "apply": r.get("apply", ""), "from": frm, "to": to})
    return out


def record_changes(entries, today):
    """併入 changes.json。idempotent: 同一案件同一個目的關卡只記一次 (同天重跑、ISIN 抖動後再前進
    都不會重複); 沒有新項目就完全不碰檔案, 不會因此多一個 commit。"""
    if not entries:
        return 0
    try:
        with open(CHANGES, encoding="utf-8") as f:
            old_txt = f.read()
        cur = json.loads(old_txt).get("changes") or []
    except Exception:
        old_txt, cur = "", []
    seen = {(c["code"], c["market"], c["apply"], c["to"]) for c in cur}
    added = 0
    for e in entries:
        k = (e["code"], e["market"], e["apply"], e["to"])
        if k in seen:
            continue
        seen.add(k)
        cur.append(e)
        added += 1
    cut = (today - datetime.timedelta(days=KEEP_DAYS)).isoformat()
    cur = [c for c in cur if c.get("seen", c["date"]) >= cut]
    cur.sort(key=lambda c: (c.get("seen", ""), c["date"], c["code"]), reverse=True)
    # 一筆一行: git diff 好讀
    new_txt = ('{"keep_days":%d,"changes":[\n' % KEEP_DAYS
               + ",\n".join(json.dumps(c, ensure_ascii=False, separators=(",", ":")) for c in cur) + "\n]}\n")
    if new_txt != old_txt:
        with open(CHANGES, "w", encoding="utf-8") as f:
            f.write(new_txt)
    return added


def backfill(days):
    """第一次沒有歷史: 逐版比對 git 裡的 data.json, 把近 <days> 天的變動補進 changes.json。
    日期用每一版 payload 的 updated (台灣時間) 的日期。"""
    import subprocess
    repo = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
    git = lambda *a: subprocess.run(["git", "-C", repo] + list(a), capture_output=True, check=True).stdout
    revs = git("log", "--format=%H", "--reverse", "--", "ipo-radar/data.json").decode().split()
    today = datetime.datetime.now(TW).date()
    since = (today - datetime.timedelta(days=days)).isoformat()
    prev, entries = None, []
    for rev in revs:
        try:
            d = json.loads(git("show", "%s:ipo-radar/data.json" % rev).decode("utf-8"))
        except Exception:
            continue
        date = str(d.get("updated", ""))[:10]
        if prev is not None and date >= since:
            ch = diff_changes(prev, d.get("rows") or [], date)
            for c in ch:
                print("  %s(見於 %s) %s %s %s → %s (%s)" % (c["date"], c["seen"], c["code"], c["name"],
                                                       c["from"], c["to"], rev[:8]))
            entries += ch
        prev = d.get("rows") or []
    print("回補 %d 筆, 新寫入 %d 筆" % (len(entries), record_changes(entries, today)))


def main():
    twse, tpex = fetch_twse(), fetch_tpex()
    rows = twse + tpex
    xqmap = xq_suffix_map()
    print("  ISIN 市場對照: %d 檔" % len(xqmap))
    for r in rows:
        r["status"] = status_of(r)
        # ★ ISIN 說已在「目標市場」掛牌 → listed (交易所表的買賣日期欄對老案件常是空的, 6757 虎航
        #   申請上市 2021、實際 2023 掛牌, 表上 status 還是「審議中」)。對目標市場比, 不然
        #   上櫃轉上市 (公司在 otc、申請 twse) 這種真在途會被誤判成已掛牌。
        _mk = ISIN_MARKET.get(r["code"])
        if r["status"] in ("wait", "pass") and ((r["market"] == "twse" and _mk == "sii")
                                              or (r["market"] == "tpex" and _mk == "otc")):
            r["status"] = "listed"
        r["stage"] = 4 if r["status"] == "listed" else stage_of(r)
        # XQ 後綴以 ISIN 為準; 查無 (剛核准還沒登錄) 才用掛牌狀態推論
        r["xq"] = xqmap.get(r["code"]) or (".TW" if r["status"] == "listed" else ".TE")
    auctions = load_auctions()
    today = datetime.datetime.now(TW).date()
    for r in rows:
        if r["status"] == "pass":
            try:
                attach_auction(r, auctions, today)
            except Exception as e:             # 一筆怪資料不能拖垮整份雷達
                print("  (競拍資料併入 %s 失敗, 略過: %s)" % (r["code"], str(e)[:60]))
    def roc_key(s):
        m = re.match(r"(\d{2,3})/(\d{2})/(\d{2})", s or "")
        return (int(m.group(1)), int(m.group(2)), int(m.group(3))) if m else (0, 0, 0)
    # 只留「在途案件 (不管多老)」+「近兩年申請的」— 十年前的已掛牌歷史對雷達沒意義, 徒增載入
    cut = (roc_today_year() - 2, 1, 1)
    zombie = (roc_today_year() - 4, 1, 1)      # 在途超過 4 年 = 殭屍案件, 不留
    rows = [r for r in rows if (r["status"] in ("wait", "pass") and roc_key(r["apply"]) >= zombie)
            or roc_key(r["apply"]) >= cut]
    # 申請日新→舊
    rows.sort(key=lambda r: roc_key(r["apply"]), reverse=True)
    twse, tpex = [r for r in rows if r["market"] == "twse"], [r for r in rows if r["market"] == "tpex"]
    print("  競拍資料: %d 檔; 已核准 %d 家中 %d 家已排掛牌日, %d 家核准超過 %d 天仍無競拍" % (
        len(auctions), sum(r["status"] == "pass" for r in rows), sum("exp_listing" in r for r in rows),
        sum("stale" in r for r in rows), STALE_DAYS))

    payload = {"updated": datetime.datetime.now(TW).strftime("%Y-%m-%d %H:%M"),
               "twse": len(twse), "tpex": len(tpex), "rows": rows}
    new = json.dumps(payload, ensure_ascii=False, separators=(",", ":"))
    old = ""
    if os.path.exists(OUT):
        with open(OUT, encoding="utf-8") as f:
            old = f.read()
    # updated 時戳以外的內容相同就不重寫 (idempotent)
    strip = lambda s: re.sub(r'"updated":"[^"]*"', "", s)
    if strip(new) == strip(old):
        print(f"無變化: TWSE {len(twse)} + TPEX {len(tpex)}")
        return
    try:                                    # 變動紀錄壞掉不能拖累 data.json 本身
        old_rows = json.loads(old).get("rows") or [] if old else []
        n = record_changes(diff_changes(old_rows, rows, today.isoformat()), today)
        print(f"  關卡變動: 新記 {n} 筆 → changes.json")
    except Exception as e:
        print("  (變動紀錄失敗, 略過: %s)" % str(e)[:80])
    with open(OUT, "w", encoding="utf-8") as f:
        f.write(new)
    print(f"已更新 data.json: TWSE {len(twse)} + TPEX {len(tpex)} = {len(rows)} 筆")


if __name__ == "__main__":
    if len(sys.argv) > 2 and sys.argv[1] == "--backfill":
        backfill(int(sys.argv[2]))
    else:
        main()
