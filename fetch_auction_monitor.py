"""
IPO 競拍監控 + 拍價建議系統
- 抓取 TWSE 競拍公告
- 抓取興櫃/上櫃收盤價
- 抓取 MOPS 公開說明書財務摘要
- 計算綜合拍價建議
"""
import json, os, sys, time, re, math
from datetime import datetime, timedelta, timezone
from urllib.parse import urlencode

import requests
import urllib3
from bs4 import BeautifulSoup

urllib3.disable_warnings(urllib3.exceptions.InsecureRequestWarning)
try:
    sys.stdout.reconfigure(encoding='utf-8')
except Exception:
    pass

# Auto-detect: local or GitHub Actions
BASE = os.path.dirname(os.path.abspath(__file__))
OUTPUT = os.path.join(BASE, "_monitor_data.json")

# GHA runner 是 UTC；日期判斷與 updated_at 一律用台灣時間（頁面把 updated_at 當台灣時間算新鮮度）
TW = timezone(timedelta(hours=8))


def tw_now():
    return datetime.now(TW).replace(tzinfo=None)


# 歷史價沿用（2026-12-23）：已結標案的投標截止日價、撥券日價早就定案，
# 以前每班從頭重抓近 5 年（~1000 個請求，一班 1～4 小時）。
# FULL_REFRESH=1 時全部重抓（workflow_dispatch 的 full 選項）。
FULL_REFRESH = os.environ.get("FULL_REFRESH") == "1"
SETTLE_DAYS = 3    # 日期過了 3 天就視為定案，前次有價就沿用
RETRY_DAYS = 30    # 沒抓到價的，只在 30 天內繼續重試


def akey(a):
    """同一檔可能競拍兩次（流標重拍、轉上市），只用代號會互相蓋到，要加投標開始日。"""
    return (a.get("code"), a.get("bid_start"))


def days_since(date_str):
    try:
        return (tw_now() - datetime.strptime(date_str, "%Y/%m/%d")).days
    except (TypeError, ValueError):
        return None

SESSION = requests.Session()
SESSION.verify = False
SESSION.headers.update({
    'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36',
    'Accept': 'application/json, text/javascript, */*; q=0.01',
    'Accept-Language': 'zh-TW,zh;q=0.9,en-US;q=0.8,en;q=0.7',
    'Referer': 'https://www.tpex.org.tw/',
})

# ============================================================
# Historical statistics (from existing 447-record analysis)
# ============================================================
HIST_PREMIUM = {
    "初上櫃": {"p25": 20.0, "p50": 35.0, "p75": 53.0, "mean": 38.7},
    "初上市": {"p25": 16.0, "p50": 30.0, "p75": 48.0, "mean": 33.2},
    "創新板": {"p25": 18.0, "p50": 34.0, "p75": 50.0, "mean": 36.5},
    "轉換公司債": {"p25": 2.0, "p50": 5.0, "p75": 8.0, "mean": 5.5},
}

MONTH_PREMIUM = {
    1: 33.0, 2: 42.0, 3: 44.0, 4: 35.0, 5: 32.0, 6: 34.0,
    7: 41.0, 8: 27.0, 9: 30.0, 10: 33.0, 11: 28.0, 12: 35.0
}

LOT_PREMIUM = {
    "small": {"label": "<=2000張", "p50": 38.7, "adj": 5.0},
    "mid":   {"label": "2000~5000張", "p50": 33.0, "adj": 0.0},
    "large": {"label": "5000~10000張", "p50": 27.0, "adj": -3.0},
    "xlarge":{"label": ">10000張", "p50": 20.5, "adj": -7.0},
}

DISCOUNT_STATS = {
    "safe_zone": {"min_discount": 0.10, "desc": "折扣10%以上，歷史正報酬率82%"},
    "ok_zone":   {"min_discount": 0.05, "desc": "折扣5~10%，歷史正報酬率67%"},
    "danger_zone": {"min_discount": 0.0, "desc": "折扣<5%或溢價，歷史正報酬率<15%"},
}

# Historical: 得標價佔興櫃收盤價比例分布 (233筆分析)
# P25=最便宜25% → 保守出價可得標; P75=最貴25% → 需積極才得標
# 從 HTML 折扣分布表推算 (中位折扣-10.5%)
HIST_DISCOUNT_RATIO = {
    "初上櫃": {"p25": 0.82, "p50": 0.895, "p75": 0.93, "median_discount": -10.5},
    "初上市": {"p25": 0.84, "p50": 0.90, "p75": 0.94, "median_discount": -10.0},
    "創新板": {"p25": 0.83, "p50": 0.895, "p75": 0.93, "median_discount": -10.5},
}

# 2026-12-31 Duet 優化17 IPO-3：上面寫死的比例跟實際差很多（最低得標／興櫃價實際中位約 0.80）。
# 改用「估價日以前已開標的最近 60 案」滾動算（不分類別：分類別回測沒有比較準）。
# 回測 2022～2026 共 246 案：估最低得標平均誤差 16.1% → 8.5%、估加權平均 9.3% → 5.9%。
# 樣本不足 20 案才退回上面的寫死比例，並標「樣本不足」。
ROLL_N, ROLL_MIN = 60, 20
ROLL_HIST = []          # [(開標日, 最低得標/興櫃價, 加權平均/興櫃價)]，main() 用前次輸出檔建
ROLL_BT = {}            # 回測誤差 {'n', 'ape_min', 'ape_avg'}


def _num(v):
    try:
        return float(str(v).replace(",", ""))
    except (ValueError, TypeError):
        return None


def _quantile(xs, q):
    xs = sorted(xs)
    if not xs:
        return None
    k = (len(xs) - 1) * q
    lo = int(k)
    hi = min(lo + 1, len(xs) - 1)
    return xs[lo] + (xs[hi] - xs[lo]) * (k - lo)


def build_roll_hist(prev_auctions):
    """用前次輸出的已結標 IPO 建滾動樣本，並算一次回測誤差。"""
    rows = []
    for a in prev_auctions:
        if a.get("is_cb") or a.get("cancelled"):
            continue
        ep, mw, av = _num(a.get("emerging_price")), _num(a.get("min_win_price")), _num(a.get("weighted_avg_price"))
        od = a.get("open_date") or ""
        if ep and mw and av and ep > 0 and mw > 0 and od:
            rows.append((od, mw / ep, av / ep))
    rows.sort(key=lambda r: r[0])   # 只依開標日排；同日多案保持原順序（審查 12-31）
    ROLL_HIST[:] = rows
    e_min, e_avg = [], []
    for i, (od, rm, ra) in enumerate(rows):
        prior = [r for r in rows[:i] if r[0] < od][-ROLL_N:]
        if len(prior) < ROLL_MIN:
            continue
        pm = _quantile([r[1] for r in prior], 0.5)
        pa = _quantile([r[2] for r in prior], 0.5)
        e_min.append(abs(pm / rm - 1) * 100)
        e_avg.append(abs(pa / ra - 1) * 100)
    ROLL_BT.clear()
    if e_min:
        ROLL_BT.update(n=len(e_min), ape_min=round(sum(e_min) / len(e_min), 1), ape_avg=round(sum(e_avg) / len(e_avg), 1))
    print(f"  興櫃折扣滾動樣本 {len(rows)} 案，回測 {ROLL_BT}")


def rolling_discount(entry):
    """估價日（投標開始日，沒有就開標日）以前已開標的最近 60 案；不足 20 案回 None。"""
    cutoff = entry.get("bid_start") or entry.get("open_date") or ""
    prior = [r for r in ROLL_HIST if r[0] < cutoff][-ROLL_N:] if cutoff else []
    if len(prior) < ROLL_MIN:
        return None
    rm = [r[1] for r in prior]
    ra = [r[2] for r in prior]
    return {"p25": _quantile(rm, 0.25), "p50": _quantile(rm, 0.5), "p75": _quantile(rm, 0.75),
            "avg50": _quantile(ra, 0.5), "n": len(prior), "from": prior[0][0], "to": prior[-1][0]}


# ============================================================
# 1. Fetch TWSE Auction Data
# ============================================================
def fetch_twse_auction():
    """Fetch auction announcements from TWSE (past 5 years)."""
    url = "https://www.twse.com.tw/zh/announcement/auction"
    all_rows = []

    # Fetch current year and past 5 years
    now = tw_now()
    # 證交所按開標日分年。明年也查（12 月公告、1 月開標的案子）；
    # 今年、明年還沒有案子時回「很抱歉，沒有符合條件的資料!」→ 當 0 筆，不能整班放棄（跨年 1/1 會停更）。
    # 更早的年份一定有資料，失敗仍要中止保護舊檔。
    years = list(range(now.year + 1, now.year - 6, -1))
    year_rows = {}

    def fetch_year(yr, attempts):
        last_err = None
        for attempt in range(attempts):
            try:
                params = {"response": "json", "date": f"{yr}0101"}
                r = SESSION.get(url, params=params, timeout=30)
                r.encoding = 'utf-8'
                data = r.json()
                stat = str(data.get("stat") or "")
                if stat == "OK" or (yr >= now.year and "沒有符合條件" in stat):
                    rows = data.get("data") or []
                    print(f"[INFO] TWSE auction {yr}: {len(rows)} entries" + (f" (retry {attempt})" if attempt else ""))
                    return rows, None
                last_err = f"stat={data.get('stat')}"
            except Exception as e:
                last_err = e
            time.sleep(2 + attempt * 2)  # 2s, 4s, 6s, 8s
        return None, last_err

    failed_years = []
    for yr in years:
        rows, err = fetch_year(yr, 4)
        if rows is None:
            print(f"[WARN] TWSE auction {yr} failed after 4 retries: {err}")
            failed_years.append(yr)
        else:
            year_rows[yr] = rows
        time.sleep(1)

    # 證交所偶爾短暫連不上（12-25、12-30 整班失敗）：全部年份跑完後，只對失敗的年份隔 60 秒再試，最多 2 輪；
    # 仍失敗才中止（保護舊檔的設計不變）。
    for rnd in range(1, 3):
        if not failed_years:
            break
        print(f"[INFO] Retry round {rnd} in 60s for years: {failed_years}")
        time.sleep(60)
        still = []
        for yr in failed_years:
            rows, err = fetch_year(yr, 2)
            if rows is None:
                print(f"[WARN] TWSE auction {yr} retry round {rnd} failed: {err}")
                still.append(yr)
            else:
                year_rows[yr] = rows
            time.sleep(1)
        failed_years = still

    for yr in years:
        all_rows.extend(year_rows.get(yr, []))

    # CRITICAL: if any year failed, abort to avoid writing incomplete data
    if failed_years:
        print(f"[ERROR] Failed years: {failed_years}. Aborting to protect existing data.")
        return []

    # Deduplicate by (code, bid_start)
    seen = set()
    unique_rows = []
    for row in all_rows:
        key = (row[3].strip() if len(row) > 3 else "", row[7].strip() if len(row) > 7 else "")
        if key not in seen:
            seen.add(key)
            unique_rows.append(row)
    rows = unique_rows

    # Filter to past 5 years
    five_years_ago = (now - timedelta(days=365*5)).strftime("%Y/%m/%d")
    filtered = []
    for row in rows:
        bid_start = row[7].strip() if len(row) > 7 else ""
        if bid_start >= five_years_ago or not bid_start:
            filtered.append(row)
    rows = filtered
    print(f"[INFO] TWSE auction total (past 5 years): {len(rows)} entries")

    results = []
    for row in rows:
        # 26 fields: seq(0), open_date(1), name(2), code(3), market(4),
        # issue_type(5), auction_method(6), bid_start(7), bid_end(8),
        # lot_qty(9), min_bid_price(10), min_lot_unit(11), max_lot(12),
        # margin_pct(13), process_fee(14), listing_date(15), underwriter(16),
        # win_total_amt(17), win_fee_rate(18), qualified_bids(19),
        # qualified_qty(20), min_win_price(21), max_win_price(22),
        # weighted_avg_price(23), actual_underwrite_price(24), cancelled(25)
        def g(i): return row[i].strip() if len(row) > i else ""
        def gn(i): return row[i].strip().replace(",", "") if len(row) > i else ""

        entry = {}
        entry["seq"] = g(0)
        entry["open_date"] = g(1)
        entry["name"] = g(2)
        entry["code"] = g(3)
        entry["market"] = g(4)
        entry["issue_type"] = g(5)
        entry["auction_method"] = g(6)
        entry["bid_start"] = g(7)
        entry["bid_end"] = g(8)
        entry["lot_qty"] = gn(9)
        entry["min_bid_price"] = gn(10)
        entry["min_lot_unit"] = g(11)
        entry["max_lot"] = gn(12)
        entry["margin_pct"] = g(13)
        entry["process_fee"] = g(14)
        entry["listing_date"] = g(15)
        entry["underwriter"] = g(16)
        entry["win_total_amt"] = gn(17)
        entry["win_fee_rate"] = g(18)
        entry["qualified_bids"] = gn(19)
        entry["qualified_qty"] = gn(20)
        entry["min_win_price"] = gn(21)
        entry["max_win_price"] = gn(22)
        entry["weighted_avg_price"] = gn(23)
        entry["actual_underwrite_price"] = gn(24)
        entry["cancelled"] = g(25) if len(row) > 25 else ""

        # Classify
        entry["is_cb"] = len(entry["code"]) >= 5
        entry["status"] = classify_status(entry)
        entry["category"] = classify_category(entry)
        entry["underwriter"] = normalize_underwriter(entry.get("underwriter", ""))
        results.append(entry)

    return results


def classify_status(entry):
    """Classify auction status: bidding / upcoming / awaiting_result / closed."""
    today = tw_now().strftime("%Y/%m/%d")
    bid_start = entry.get("bid_start", "")
    bid_end = entry.get("bid_end", "")
    open_date = entry.get("open_date", "")
    min_win = entry.get("min_win_price", "")

    # "0" or empty means no result yet
    has_result = min_win and min_win not in ("", "0", "0.0")

    if has_result:
        return "closed"
    # 2026-12-31 Duet: 證交所公告「取消競價拍賣」=Y（多半是合格投標量不足＝流標）→ 不再是待開標
    if str(entry.get("cancelled") or "").strip().upper() == "Y":
        return "closed"
    if bid_start and bid_end and bid_start <= today <= bid_end:
        return "bidding"
    if bid_start and today < bid_start:
        return "upcoming"
    if bid_end and today > bid_end and not has_result:
        # Over 30 days past bid_end with no result = likely cancelled/failed
        try:
            from datetime import datetime as _dt
            days_past = (_dt.strptime(today, "%Y/%m/%d") - _dt.strptime(bid_end, "%Y/%m/%d")).days
            if days_past > 30:
                return "closed"
        except Exception:
            pass
        return "awaiting_result"
    return "upcoming"


def normalize_underwriter(uw):
    """Normalize underwriter name to short form."""
    if not uw:
        return uw
    # Strip common suffixes
    for suffix in ['(股)', '股份', '證券', '綜合']:
        uw = uw.replace(suffix, '')
    return uw.strip()


def classify_category(entry):
    """Classify as IPO type."""
    if entry["is_cb"]:
        return "轉換公司債"
    market = entry.get("market", "")
    issue = entry.get("issue_type", "")
    if "創新" in market or "創新" in issue:
        return "創新板"
    if "集中" in market or "上市" in market:
        return "初上市"
    return "初上櫃"


# ============================================================
# 2. Fetch Emerging Stock (興櫃) Price
# ============================================================
def _tpex_get(url, params, retries=3):
    """GET with retry for TPEX API (may block overseas IPs)."""
    for attempt in range(retries):
        try:
            r = SESSION.get(url, params=params, timeout=20)
            if r.status_code == 200:
                return r.json()
        except Exception:
            pass
        time.sleep(2 * (attempt + 1))
    return None


def fetch_emerging_price(stock_code):
    """Fetch latest emerging market (興櫃) price from TPEX new API."""
    now = tw_now()

    # Strategy 1: TPEX emerging/historical — individual stock monthly data
    # Try current month, then previous month
    for month_offset in range(2):
        try:
            dt = now.replace(day=1) - timedelta(days=month_offset * 28)
            d_str = f"{dt.year}/{dt.month:02d}/01"
            url = "https://www.tpex.org.tw/www/zh-tw/emerging/historical"
            params = {'date': d_str, 'code': str(stock_code), 'response': 'json'}
            data = _tpex_get(url, params)
            if not data:
                continue
            # tables[0].data: rows of [date, volume, amount, high, low, avg_price, count, ...]
            if data.get('stat') == 'ok' and data.get('tables'):
                rows = data['tables'][0].get('data', [])
                if rows:
                    last_row = rows[-1]  # most recent trading day
                    avg_price = str(last_row[5]).replace(',', '').strip()
                    if avg_price and avg_price != '-' and avg_price != '0':
                        price = float(avg_price)
                        if price > 0:
                            return price
        except Exception:
            pass

    # Strategy 2: TPEX emerging/latest — all stocks for a given date
    # Try today, then up to 5 days back (weekends/holidays)
    for day_offset in range(6):
        try:
            dt = now - timedelta(days=day_offset)
            d_str = f"{dt.year}/{dt.month:02d}/{dt.day:02d}"
            url = "https://www.tpex.org.tw/www/zh-tw/emerging/latest"
            params = {'date': d_str, 'response': 'json'}
            data = _tpex_get(url, params)
            if not data:
                continue
            if data.get('stat') == 'ok' and data.get('tables'):
                rows = data['tables'][0].get('data', [])
                for row in rows:
                    if str(row[0]).strip() == str(stock_code).strip():
                        # index 9 = 日均價, index 10 = 成交(last trade)
                        avg_str = str(row[9]).replace(',', '').strip()
                        if avg_str and avg_str != '-' and avg_str != '0':
                            price = float(avg_str)
                            if price > 0:
                                return price
                        last_str = str(row[10]).replace(',', '').strip()
                        if last_str and last_str != '-' and last_str != '0':
                            price = float(last_str)
                            if price > 0:
                                return price
                if rows:  # had data for this date but stock not found — not emerging
                    break
        except Exception:
            pass

    # Strategy 3: TWSE listed market fallback (for stocks already listed)
    try:
        date_str = f"{now.year}{now.month:02d}01"
        url = "https://www.twse.com.tw/exchangeReport/STOCK_DAY"
        params = {'response': 'json', 'date': date_str, 'stockNo': stock_code}
        r = SESSION.get(url, params=params, timeout=15)
        data = r.json()
        if 'data' in data and data['data']:
            last_row = data['data'][-1]
            close_str = last_row[6].replace(',', '').strip()
            return float(close_str)
    except Exception:
        pass

    # Strategy 4: TPEX OTC (上櫃) daily quotes fallback
    for day_offset in range(6):
        try:
            dt = now - timedelta(days=day_offset)
            d_str = f"{dt.year}/{dt.month:02d}/{dt.day:02d}"
            url = "https://www.tpex.org.tw/www/zh-tw/afterTrading/dailyQuotes"
            params = {'date': d_str, 'code': str(stock_code), 'response': 'json'}
            data = _tpex_get(url, params)
            if not data:
                continue
            if data.get('stat') == 'ok' and data.get('tables'):
                for table in data['tables']:
                    for row in table.get('data', []):
                        if str(row[0]).strip() == str(stock_code).strip():
                            # 2026-12-31 Duet 優化17 IPO-7：欄位是 0代號 1名稱 2收盤 3漲跌 4開盤 5最高 6最低 7均價。
                            # 以前把 row[7]（均價）當收盤、row[2]（收盤）當開盤，上櫃價格大多不在 tick 上。
                            close_str = str(row[2]).replace(',', '').strip()
                            if close_str and close_str != '---' and close_str != '0':
                                return float(close_str)
                            # Try open price if close is suspended
                            open_str = str(row[4]).replace(',', '').strip()
                            if open_str and open_str != '---' and open_str != '0':
                                return float(open_str)
        except Exception:
            pass

    return None


def fetch_bulk_prices_for_date(date_str, include_listed=False):
    """Fetch all stock prices for a specific date (YYYY/MM/DD) from emerging + OTC + TWSE.

    ⚠ 重要：TPEX /emerging/latest 永遠回今天資料（date 參數無效），
    所以只有當 date_str == today 時才用；歷史日期跳過本段，靠 get_price_on_date
    的個股 historical fallback 處理（見該函式 step 2）。
    """
    prices = {}

    # Try the exact date, then up to 4 days before (weekends/holidays)
    base_dt = datetime.strptime(date_str, "%Y/%m/%d")
    today_str = tw_now().strftime("%Y/%m/%d")
    is_today = (date_str == today_str)
    got_data = False
    for day_offset in range(5):
        dt = base_dt - timedelta(days=day_offset)
        d_str = f"{dt.year}/{dt.month:02d}/{dt.day:02d}"

        # 1. Emerging market (興櫃) — ONLY when querying today (latest endpoint ignores date)
        if is_today:
            try:
                url = "https://www.tpex.org.tw/www/zh-tw/emerging/latest"
                params = {'date': d_str, 'response': 'json'}
                r = SESSION.get(url, params=params, timeout=15)
                data = r.json()
                if data.get('stat') == 'ok' and data.get('tables'):
                    rows = data['tables'][0].get('data', [])
                    for row in rows:
                        code = str(row[0]).strip()
                        avg_str = str(row[9]).replace(',', '').strip()
                        if code and avg_str and avg_str not in ('-', '0', ''):
                            try:
                                prices[code] = float(avg_str)
                                got_data = True
                            except ValueError:
                                pass
            except Exception:
                pass

        # 2. TPEX OTC (上櫃) — for stocks already listed on OTC
        try:
            url = "https://www.tpex.org.tw/www/zh-tw/afterTrading/dailyQuotes"
            params = {'date': d_str, 'response': 'json'}
            r = SESSION.get(url, params=params, timeout=20)
            data = r.json()
            if data.get('stat') == 'ok' and data.get('tables'):
                for table in data['tables']:
                    for row in table.get('data', []):
                        code = str(row[0]).strip()
                        if code and len(code) == 4 and code not in prices:
                            close_str = str(row[2]).replace(',', '').strip()   # 2=收盤（7 是均價，2026-12-31 IPO-7）
                            if close_str and close_str not in ('---', '0', ''):
                                try:
                                    prices[code] = float(close_str)
                                    got_data = True
                                except ValueError:
                                    pass
        except Exception:
            pass

        # 3. TWSE listed (上市) — for stocks already listed on TWSE
        if include_listed:
            try:
                twse_date = f"{dt.year}{dt.month:02d}{dt.day:02d}"
                url = "https://www.twse.com.tw/exchangeReport/STOCK_DAY_ALL"
                params = {'response': 'json', 'date': twse_date}
                r = SESSION.get(url, params=params, timeout=20)
                data = r.json()
                if data.get('data'):
                    for row in data['data']:
                        code = str(row[0]).strip()
                        if code and code not in prices:
                            close_str = str(row[7]).replace(',', '').strip()
                            if close_str and close_str not in ('---', '-', '0', ''):
                                try:
                                    prices[code] = float(close_str)
                                    got_data = True
                                except ValueError:
                                    pass
            except Exception:
                pass

        if got_data:
            break
        time.sleep(0.3)

    return prices


# Cache for bulk prices by date to avoid re-fetching
_price_cache = {}
# Cache for individual stock historical data by (code, month_key)
_hist_cache = {}

def get_price_on_date(stock_code, date_str):
    """Get stock price on a specific date. Tries bulk first, then individual historical."""
    # 1. Try bulk cache
    if date_str not in _price_cache:
        _price_cache[date_str] = fetch_bulk_prices_for_date(date_str)
    price = _price_cache[date_str].get(stock_code)
    if price:
        return price

    # 2. Try emerging/historical for individual stock (IPO stocks often not in bulk)
    try:
        base_dt = datetime.strptime(date_str, "%Y/%m/%d")
        month_key = f"{base_dt.year}/{base_dt.month:02d}"
        cache_key = (stock_code, month_key)

        if cache_key not in _hist_cache:
            url = "https://www.tpex.org.tw/www/zh-tw/emerging/historical"
            params = {'date': f"{base_dt.year}/{base_dt.month:02d}/01", 'code': str(stock_code), 'response': 'json'}
            r = SESSION.get(url, params=params, timeout=15)
            data = r.json()
            rows = []
            if data.get('tables') and data['tables'][0].get('data'):
                rows = data['tables'][0]['data']
            _hist_cache[cache_key] = rows

        rows = _hist_cache[cache_key]
        if rows:
            # Find closest date <= bid_end
            roc_year = base_dt.year - 1911
            target = f"{roc_year}/{base_dt.month:02d}/{base_dt.day:02d}"
            best = None
            for row in rows:
                row_date = str(row[0]).strip()
                if row_date <= target:
                    avg_str = str(row[5]).replace(',', '').strip()
                    if avg_str and avg_str not in ('-', '0', ''):
                        try: best = float(avg_str)
                        except ValueError: pass
            if best:
                return best
            # If no exact/earlier date, use the last available
            for row in reversed(rows):
                avg_str = str(row[5]).replace(',', '').strip()
                if avg_str and avg_str not in ('-', '0', ''):
                    try: return float(avg_str)
                    except ValueError: pass
    except Exception:
        pass

    return None


# ============================================================
# 3. Fetch MOPS Financial Summary
# ============================================================
def fetch_mops_financials(stock_code):
    """Fetch financial highlights from MOPS quarterly income statement (ajax_t164sb04)."""
    financials = {"eps": None, "revenue_growth": None, "gross_margin": None, "net_margin": None, "available": False}

    now = tw_now()
    roc_year = now.year - 1911
    current_q = (now.month - 1) // 3  # 0-based: data lags by ~1 quarter

    # Build list of (year, season) to try, most recent first
    attempts = []
    for offset in range(4):
        q = current_q - offset
        y = roc_year
        while q <= 0:
            q += 4
            y -= 1
        attempts.append((y, q))

    # --- Strategy 1: Individual income statement (t164sb04) ---
    for year, season in attempts:
        try:
            url = "https://mopsov.twse.com.tw/mops/web/ajax_t164sb04"
            params = {'co_id': str(stock_code), 'year': str(year), 'season': str(season), 'step': '1', 'firstin': '1'}
            r = SESSION.get(url, params=params, timeout=20)
            r.encoding = 'utf-8'

            if '查無' in r.text:
                continue

            soup = BeautifulSoup(r.text, 'html.parser')
            tables = soup.find_all('table')
            if not tables:
                continue

            current_revenue = None
            prior_revenue = None

            for table in tables:
                for row in table.find_all('tr'):
                    cells = row.find_all(['td', 'th'])
                    if len(cells) < 3:
                        continue
                    label = cells[0].get_text(strip=True)

                    # cells layout: label | curr_amt | curr_% | prev_amt | prev_%
                    if '營業收入' in label and '淨額' not in label and '成本' not in label:
                        try:
                            current_revenue = float(cells[1].get_text(strip=True).replace(',', ''))
                            if len(cells) >= 4:
                                prev_text = cells[3].get_text(strip=True).replace(',', '').replace('(', '-').replace(')', '')
                                if prev_text:
                                    prior_revenue = float(prev_text)
                        except (ValueError, IndexError):
                            pass

                    elif '營業毛利' in label and '率' not in label:
                        try:
                            pct_text = cells[2].get_text(strip=True).replace(',', '')
                            if pct_text:
                                financials["gross_margin"] = float(pct_text)
                                financials["available"] = True
                        except (ValueError, IndexError):
                            pass

                    elif any(k in label for k in ('本期淨利', '本期淨損', '本期稅後淨利', '本期稅後淨損')):
                        try:
                            pct_text = cells[2].get_text(strip=True).replace(',', '').replace('(', '-').replace(')', '')
                            if pct_text:
                                financials["net_margin"] = float(pct_text)
                                financials["available"] = True
                        except (ValueError, IndexError):
                            pass

                    elif '基本每股盈餘' in label:
                        try:
                            val = cells[1].get_text(strip=True).replace(',', '').replace('(', '-').replace(')', '')
                            if val:
                                financials["eps"] = float(val)
                                financials["available"] = True
                        except (ValueError, IndexError):
                            pass

            # 沒有營收（或營收列沒抓到）時，MOPS 的「佔營收%」欄是 0 或空白，不是真的毛利率/淨利率 0%
            # → 存 None，前端顯示「無資料」，熱度分數也不會當 0% 計（IPO-9）
            if not current_revenue:
                financials["gross_margin"] = None
                financials["net_margin"] = None
                financials["available"] = financials["eps"] is not None

            # Calculate revenue growth
            if current_revenue and prior_revenue and prior_revenue != 0:
                financials["revenue_growth"] = round((current_revenue / prior_revenue - 1) * 100, 2)
                financials["available"] = True

            if financials["available"]:
                print(f"  [INFO] MOPS: {stock_code} found data at {year}Q{season}")
                return financials

        except Exception as e:
            print(f"  [WARN] MOPS t164sb04 for {stock_code} ({year}Q{season}): {e}")
            continue

    # --- Strategy 2: Batch margin summary (t163sb06) fallback ---
    for year, season in attempts[:2]:
        try:
            url = "https://mopsov.twse.com.tw/mops/web/ajax_t163sb06"
            params = {'co_id': str(stock_code), 'year': str(year), 'season': str(season), 'step': '1', 'firstin': '1'}
            r = SESSION.get(url, params=params, timeout=20)
            r.encoding = 'utf-8'

            if '查無' in r.text:
                continue

            soup = BeautifulSoup(r.text, 'html.parser')
            for table in soup.find_all('table'):
                for row in table.find_all('tr'):
                    cells = row.find_all('td')
                    if len(cells) >= 7:
                        code_cell = cells[0].get_text(strip=True)
                        if code_cell == str(stock_code):
                            try:
                                gm = cells[3].get_text(strip=True)
                                nm = cells[6].get_text(strip=True)
                                if gm:
                                    financials["gross_margin"] = float(gm)
                                if nm:
                                    financials["net_margin"] = float(nm)
                                # 兩個都是 0 多半是沒營收（佔營收% 欄填 0），不是真的 0%（IPO-9）
                                if financials["gross_margin"] == 0 and financials["net_margin"] in (0, None):
                                    financials["gross_margin"] = None
                                    financials["net_margin"] = None
                                financials["available"] = any(financials[k] is not None for k in ("eps", "gross_margin", "net_margin", "revenue_growth"))
                                print(f"  [INFO] MOPS fallback: {stock_code} found at {year}Q{season}")
                            except (ValueError, IndexError):
                                pass
                            return financials
        except Exception as e:
            print(f"  [WARN] MOPS t163sb06 for {stock_code} ({year}Q{season}): {e}")
            continue

    return financials


# ============================================================
# 3b. Fetch Industry Classification
# ============================================================
def fetch_industry_map():
    """Fetch stock code -> industry mapping from TWSE and TPEX listing pages."""
    industry_map = {}

    # TWSE listed stocks (上市)
    try:
        url = "https://isin.twse.com.tw/isin/C_public.jsp?strMode=2"
        r = SESSION.get(url, timeout=20)
        r.encoding = 'big5'
        soup = BeautifulSoup(r.text, 'html.parser')
        for row in soup.find_all('tr'):
            cells = row.find_all('td')
            if len(cells) >= 6:
                code_name = cells[0].get_text(strip=True)
                code = code_name.split('\u3000')[0].strip() if '\u3000' in code_name else code_name[:4]
                if len(code) == 4 and code.isdigit():
                    industry = cells[4].get_text(strip=True)
                    if industry:
                        industry_map[code] = industry
    except Exception as e:
        print(f"  [WARN] TWSE industry fetch: {e}")

    # TPEX listed stocks (上櫃)
    try:
        url = "https://isin.twse.com.tw/isin/C_public.jsp?strMode=4"
        r = SESSION.get(url, timeout=20)
        r.encoding = 'big5'
        soup = BeautifulSoup(r.text, 'html.parser')
        for row in soup.find_all('tr'):
            cells = row.find_all('td')
            if len(cells) >= 6:
                code_name = cells[0].get_text(strip=True)
                code = code_name.split('\u3000')[0].strip() if '\u3000' in code_name else code_name[:4]
                if len(code) == 4 and code.isdigit():
                    industry = cells[4].get_text(strip=True)
                    if industry and code not in industry_map:
                        industry_map[code] = industry
    except Exception as e:
        print(f"  [WARN] TPEX industry fetch: {e}")

    # ESB / 興櫃 (剛截標還沒掛牌的 IPO 都在這，已有產業分類)
    try:
        url = "https://isin.twse.com.tw/isin/C_public.jsp?strMode=5"
        r = SESSION.get(url, timeout=20)
        r.encoding = 'big5'
        soup = BeautifulSoup(r.text, 'html.parser')
        for row in soup.find_all('tr'):
            cells = row.find_all('td')
            if len(cells) >= 6:
                code_name = cells[0].get_text(strip=True)
                code = code_name.split('\u3000')[0].strip() if '\u3000' in code_name else code_name[:4]
                if len(code) == 4 and code.isdigit():
                    industry = cells[4].get_text(strip=True)
                    if industry and code not in industry_map:
                        industry_map[code] = industry
    except Exception as e:
        print(f"  [WARN] ESB industry fetch: {e}")

    return industry_map


# ============================================================
# 4. Price Recommendation Model
# ============================================================
def lot_size_bucket(qty):
    """Classify lot quantity."""
    try:
        q = int(qty)
    except (ValueError, TypeError):
        return "mid"
    if q <= 2000:
        return "small"
    elif q <= 5000:
        return "mid"
    elif q <= 10000:
        return "large"
    else:
        return "xlarge"


def compute_recommendation(entry, emerging_price, financials):
    """Compute bid price recommendation using two independent methods."""
    rec = {
        # Method 1: 底拍價溢價法 — historical premium over min bid price
        "base_rec": None,
        # Method 2: 興櫃折扣法 — discount from emerging price
        "emerging_rec": None,
        "reasons": [], "risk_notes": [], "discount_ratio": None,
        "hist_premium_ref": None, "emerging_price": emerging_price,
        # Keep old fields for backward compatibility
        "conservative": None, "moderate": None, "aggressive": None,
    }

    min_bid = safe_float(entry.get("min_bid_price"))
    if not min_bid or min_bid <= 0:
        rec["reasons"].append("無法取得最低投標價，無法計算建議")
        return rec

    category = entry.get("category", "初上櫃")
    hist = HIST_PREMIUM.get(category, HIST_PREMIUM["初上櫃"])
    rec["hist_premium_ref"] = hist

    # --- Financial analysis (shared) ---
    fin_notes = []
    if financials and financials.get("available"):
        eps = financials.get("eps")
        rev_growth = financials.get("revenue_growth")
        gross_margin = financials.get("gross_margin")
        if eps is not None:
            if eps > 5: fin_notes.append(f"EPS {eps:.2f} 元（優良）")
            elif eps > 2: fin_notes.append(f"EPS {eps:.2f} 元（中等）")
            elif eps > 0: fin_notes.append(f"EPS {eps:.2f} 元（偏低）")
            else:
                fin_notes.append(f"EPS {eps:.2f} 元（虧損）")
                rec["risk_notes"].append("公司尚未獲利")
        if rev_growth is not None:
            if rev_growth > 30: fin_notes.append(f"營收成長 {rev_growth:.1f}%（高成長）")
            elif rev_growth > 10: fin_notes.append(f"營收成長 {rev_growth:.1f}%")
            elif rev_growth < 0: fin_notes.append(f"營收衰退 {rev_growth:.1f}%")
        if gross_margin is not None:
            if gross_margin > 40: fin_notes.append(f"毛利率 {gross_margin:.1f}%（高毛利）")
            elif gross_margin < 15: fin_notes.append(f"毛利率 {gross_margin:.1f}%（偏低）")
        if fin_notes:
            rec["reasons"].append("財務面：" + "、".join(fin_notes))
    else:
        rec["reasons"].append("公開說明書財務資料暫無法取得")

    # --- Lot size info ---
    bucket = lot_size_bucket(entry.get("lot_qty"))
    lot_info = LOT_PREMIUM.get(bucket, LOT_PREMIUM["mid"])
    lot_adj = lot_info["adj"]
    if lot_adj != 0:
        rec["reasons"].append(f"競拍張數 {entry.get('lot_qty', '?')} 張（{lot_info['label']}），{'容易搶高' if lot_adj > 0 else '籌碼多可保守'}")

    # --- Month info ---
    current_month = tw_now().month
    month_base = MONTH_PREMIUM.get(current_month, 33.0)
    if abs(month_base - 33.0) > 2:
        rec["reasons"].append(f"{current_month}月歷史溢價中位 {month_base:.0f}%（{'偏高' if month_base > 33 else '偏低'}）")

    # =============================================
    # Method 1: 底拍價溢價法
    # Pure historical premium stats applied to min_bid_price
    # =============================================
    p25 = hist["p25"] + lot_adj
    p50 = hist["p50"] + lot_adj
    p75 = hist["p75"] + lot_adj

    rec["base_rec"] = {
        "conservative": round(min_bid * (1 + p25 / 100), 2),
        "moderate": round(min_bid * (1 + p50 / 100), 2),
        "aggressive": round(min_bid * (1 + p75 / 100), 2),
        "premium_p25": round(p25, 1),
        "premium_p50": round(p50, 1),
        "premium_p75": round(p75, 1),
        "label": f"{category}歷史得標溢價統計（{hist['p25']:.0f}%/{hist['p50']:.0f}%/{hist['p75']:.0f}%）",
    }

    # backward compat
    rec["conservative"] = rec["base_rec"]["conservative"]
    rec["moderate"] = rec["base_rec"]["moderate"]
    rec["aggressive"] = rec["base_rec"]["aggressive"]
    rec["premium_conservative"] = rec["base_rec"]["premium_p25"]
    rec["premium_moderate"] = rec["base_rec"]["premium_p50"]
    rec["premium_aggressive"] = rec["base_rec"]["premium_p75"]

    # =============================================
    # Method 2: 興櫃折扣法
    # Historical discount from emerging price
    # =============================================
    if emerging_price and emerging_price > 0:
        discount_ratio = (min_bid / emerging_price - 1) * 100
        rec["discount_ratio"] = round(discount_ratio, 2)

        roll = rolling_discount(entry)
        if roll:
            disc_stats = {"p25": round(roll["p25"], 4), "p50": round(roll["p50"], 4), "p75": round(roll["p75"], 4),
                          "median_discount": round((roll["p50"] - 1) * 100, 1)}
        else:
            disc_stats = HIST_DISCOUNT_RATIO.get(category, HIST_DISCOUNT_RATIO["初上櫃"])

        # P25 ratio = cheapest 25% of historical winning bids (deep discount, conservative)
        # P50 ratio = median (moderate)
        # P75 ratio = most expensive 25% (shallow discount, aggressive)
        cons_price = round(emerging_price * disc_stats["p25"], 2)
        mod_price = round(emerging_price * disc_stats["p50"], 2)
        aggr_price = round(emerging_price * disc_stats["p75"], 2)

        # Only show if the prices are above min_bid (otherwise not realistic)
        rec["emerging_rec"] = {
            "conservative": cons_price,
            "moderate": mod_price,
            "aggressive": aggr_price,
            "discount_p25": round((1 - disc_stats["p25"]) * 100, 1),
            "discount_p50": round((1 - disc_stats["p50"]) * 100, 1),
            "discount_p75": round((1 - disc_stats["p75"]) * 100, 1),
            "ratio_p25": disc_stats["p25"],
            "ratio_p50": disc_stats["p50"],
            "ratio_p75": disc_stats["p75"],
            "emerging_price": emerging_price,
            "label": f"興櫃價 ${emerging_price:,.2f}，歷史中位折扣 {disc_stats['median_discount']}%",
            "below_min_bid": cons_price < min_bid,  # flag if conservative is below min bid
        }
        er = rec["emerging_rec"]
        if roll:
            er["est_min_win"] = round(emerging_price * roll["p50"], 2)
            er["est_avg_win"] = round(emerging_price * roll["avg50"], 2)
            er["sample_n"] = roll["n"]
            er["sample_range"] = f"{roll['from']}~{roll['to']}"
            if ROLL_BT:
                er["ape_min"], er["ape_avg"], er["bt_n"] = ROLL_BT["ape_min"], ROLL_BT["ape_avg"], ROLL_BT["n"]
            er["label"] = (f"興櫃價 ${emerging_price:,.2f}；近 {roll['n']} 案（{roll['from']}~{roll['to']}）中位："
                           f"估計最低得標 ${er['est_min_win']:,.2f}（×{roll['p50']:.3f}）、估計加權平均 ${er['est_avg_win']:,.2f}（×{roll['avg50']:.3f}）"
                           + (f"；回測平均誤差 {ROLL_BT['ape_min']}%／{ROLL_BT['ape_avg']}%（{ROLL_BT['n']} 案）" if ROLL_BT else ""))
        else:
            er["sample_short"] = True
            er["label"] += "（樣本不足 20 案，用舊的固定比例）"

        # 折扣比說明：以前寫死「歷史正報酬率 >82% / 78% / 67% / 8%」沒有根據（IPO-4），拿掉；
        # 投標中的案子另由 discount_history_note() 補上「這案折扣在歷史排第幾、同區間實際報酬」
        if discount_ratio <= 0:
            rec["reasons"].append(f"興櫃折扣比 {discount_ratio:.1f}%（底拍價比興櫃價低 {abs(discount_ratio):.1f}%）")
            if discount_ratio > -5:
                rec["risk_notes"].append("底拍價折扣不足 5%，緩衝很小")
        else:
            rec["reasons"].append(f"底拍價已高於興櫃價 {discount_ratio:.1f}%")
            rec["risk_notes"].append("底拍價高於興櫃價，等於溢價投標")
    else:
        rec["reasons"].append("無興櫃價格資料，無法計算折扣比")

    return rec


def discount_history_note(a, closed_ipos):
    """IPO-4：這一案的興櫃折扣比在歷史已結標案排第幾，以及折扣相近（±3 個百分點）的案子
    以得標加權均價買進、撥券日收盤的實際報酬。"""
    rec = a.get("recommendation") or {}
    dr = rec.get("discount_ratio")
    if dr is None:
        return None
    hist = []
    for c in closed_ipos:
        r = c.get("recommendation") or {}
        cdr = r.get("discount_ratio")
        if cdr is None:
            continue
        avg = safe_float(c.get("weighted_avg_price"))
        lp = safe_float(c.get("listing_price"))
        ret = (lp / avg - 1) * 100 if (avg and avg > 0 and lp and lp > 0) else None
        hist.append((cdr, ret, c.get("bid_end", "")))
    if len(hist) < 10:
        return None
    # 折扣越大（數字越負）排越前面；排名 = 歷史上折扣比這案更大的案數 + 1
    rank = sum(1 for h in hist if h[0] < dr) + 1
    dates = sorted(h[2] for h in hist if h[2])
    n_all = len(hist)
    note = (f"興櫃折扣比 {dr:.1f}%：和 {n_all} 個已結標案（{dates[0]}~{dates[-1]}）比，"
            f"折扣排第 {rank}／{n_all + 1}（含本案，第 1 = 折扣最大）")
    if rank > n_all:
        note += f"，比歷史每一案都小（歷史折扣最小的是 {max(h[0] for h in hist):.1f}%）"
    near = [h[1] for h in hist if abs(h[0] - dr) <= 3 and h[1] is not None]
    if len(near) >= 5:
        near.sort()
        n = len(near)
        med = near[n // 2] if n % 2 else (near[n // 2 - 1] + near[n // 2]) / 2
        pos = sum(1 for x in near if x > 0) / n * 100
        note += (f"；折扣相近（±3 個百分點）的 {n} 案，以得標均價買進、撥券日收盤報酬中位 {med:+.1f}%，"
                 f"正報酬 {pos:.0f}%")
    else:
        note += f"；折扣相近（±3 個百分點）的案子只有 {len(near)} 案有撥券日價，樣本太少不算報酬"
    return note


def safe_float(v):
    try:
        return float(str(v).replace(",", ""))
    except (ValueError, TypeError):
        return None


# ============================================================
# Main
# ============================================================
def main():
    print("=" * 60)
    print("IPO 競拍監控系統 — 資料更新")
    print(f"時間: {tw_now().strftime('%Y-%m-%d %H:%M:%S')}")
    print("=" * 60)

    # Step 1: Fetch TWSE auction data
    print("\n[1/4] 抓取 TWSE 競拍公告...")
    auctions = fetch_twse_auction()
    if not auctions:
        print("[ERROR] 無法取得競拍公告資料 — 任一年抓取失敗，腳本中止以保護現有資料")
        # 用非零退出碼讓 GitHub Actions 標記為失敗，否則 schedule run 會「success 但沒更新」靜默失敗
        sys.exit(1)

    # 前次資料（以 代號＋投標開始日 對應；同一檔可能競拍兩次）
    _prev_data = {}
    if os.path.exists(OUTPUT):
        try:
            with open(OUTPUT, "r", encoding="utf-8") as f:
                _prev = json.load(f)
            for a in _prev.get("auctions", []):
                if a.get("code"):
                    _prev_data[akey(a)] = a
        except Exception:
            pass
    build_roll_hist(list(_prev_data.values()))
    # 筆數保護：證交所回不完整（例如某年只回一部分）時不覆寫舊檔
    if _prev_data and len(auctions) < len(_prev_data) * 0.85:
        print(f"[ERROR] 競拍公告只有 {len(auctions)} 筆，前次 {len(_prev_data)} 筆，少太多，中止以保護現有資料")
        sys.exit(1)

    # Separate by status
    bidding = [a for a in auctions if a["status"] == "bidding"]
    upcoming = [a for a in auctions if a["status"] == "upcoming"]
    awaiting = [a for a in auctions if a["status"] == "awaiting_result"]
    closed = [a for a in auctions if a["status"] == "closed"]
    print(f"  投標中: {len(bidding)}, 即將開標: {len(upcoming)}, 待開標: {len(awaiting)}, 已結標: {len(closed)}")

    # Step 1b: Fetch industry classification
    print("\n[1b] 抓取產業分類...")
    industry_map = fetch_industry_map()
    print(f"  共 {len(industry_map)} 檔股票產業分類")
    for a in auctions:
        code = a.get("code", "")
        a["industry"] = industry_map.get(code, "")

    # Step 2: For active/upcoming IPOs, fetch emerging prices
    # 重要：awaiting_result 投標已結束的 IPO，應凍結在 bid_end 當日收盤價
    # 不再跟著每日即時價變動，以真實反映投標決策當下的折扣比
    active_ipos = [a for a in (bidding + upcoming + awaiting) if not a["is_cb"]]
    print(f"\n[2/4] 抓取興櫃價格 ({len(active_ipos)} 檔 IPO)...")
    for a in active_ipos:
        code = a["code"]
        # awaiting_result: freeze at previous value (ideally bid_end-day close)
        # 若前次資料中此 IPO status 也是 awaiting_result/closed 代表已凍結，保留舊價
        # 若前次是 bidding 這次變 awaiting_result，這次抓的就是 bid_end 當日附近的價，存起來
        prev = _prev_data.get(akey(a), {})
        prev_status = prev.get("status")
        prev_price = prev.get("emerging_price")
        if a["status"] == "awaiting_result" and prev_status in ("awaiting_result", "closed") and prev_price:
            # 已凍結 — 沿用舊價，不重抓
            a["emerging_price"] = prev_price
            print(f"  {a['name']} ({code}): 興櫃價 ${prev_price:.2f} [凍結，投標已結束]")
            continue
        # bidding/upcoming/首次變 awaiting_result → 抓即時/當日價
        price = fetch_emerging_price(code)
        a["emerging_price"] = price
        status_str = f"${price:.2f}" if price else "N/A"
        note = " [即將凍結]" if a["status"] == "awaiting_result" else ""
        print(f"  {a['name']} ({code}): 興櫃價 {status_str}{note}")
        time.sleep(1.5)

    # Step 3: Fetch MOPS financials for active IPOs
    print(f"\n[3/4] 抓取公開說明書財務資料...")
    for a in active_ipos:
        code = a["code"]
        fin = fetch_mops_financials(code)
        a["financials"] = fin
        if fin["available"]:
            parts = []
            if fin["eps"] is not None: parts.append(f"EPS={fin['eps']}")
            if fin["revenue_growth"] is not None: parts.append(f"營收成長={fin['revenue_growth']}%")
            if fin["gross_margin"] is not None: parts.append(f"毛利率={fin['gross_margin']}%")
            print(f"  {a['name']} ({code}): {', '.join(parts)}")
        else:
            print(f"  {a['name']} ({code}): 暫無財務資料")
        time.sleep(2)

    # Step 4: Compute recommendations for active IPOs
    print(f"\n[4/5] 計算拍價建議（進行中）...")
    for a in active_ipos:
        emerging = a.get("emerging_price")
        fin = a.get("financials", {})
        rec = compute_recommendation(a, emerging, fin)
        a["recommendation"] = rec
        if rec["moderate"]:
            print(f"  {a['name']}: 保守 ${rec['conservative']:.2f} / 中性 ${rec['moderate']:.2f} / 積極 ${rec['aggressive']:.2f}")
        else:
            print(f"  {a['name']}: 無法計算建議")

    # Step 5: Fetch bid_end date prices + compute for ALL closed IPOs
    closed_ipos = [a for a in closed if not a["is_cb"]]
    print(f"\n[5/6] 抓取投標截止日股價 + 計算已結標 IPO 回測（{len(closed_ipos)} 檔）...")

    # 決定哪些要抓：前次已是 closed 且有價、截止日超過 SETTLE_DAYS → 沿用；
    # 第一次變 closed 的一定抓一次；沒價的只在 RETRY_DAYS 內重試。
    # 資料保護從舊檔補回的價會標 _<欄位>_preserved（不是當班真的抓到），不能當定案價沿用
    def _plan(a, date_field, price_field):
        prev = _prev_data.get(akey(a), {})
        preserved = prev.get(f"_{price_field}_preserved")
        age = days_since(a.get(date_field))
        if FULL_REFRESH:
            return "fetch", None
        if prev.get("status") != "closed":
            return "fetch", None
        if prev.get(price_field) and not preserved:
            if age is not None and age > SETTLE_DAYS:
                return "reuse", prev[price_field]
            return "fetch", None
        if age is not None and age <= RETRY_DAYS:
            return "fetch", None
        return "skip", None

    emerging_plan = {id(a): _plan(a, "bid_end", "emerging_price") for a in closed_ipos}
    n_reuse = sum(1 for v in emerging_plan.values() if v[0] == "reuse")
    n_fetch = sum(1 for a in closed_ipos if emerging_plan[id(a)][0] == "fetch" and a.get("bid_end"))
    print(f"  沿用舊價 {n_reuse} 檔，要抓 {n_fetch} 檔" + ("（FULL_REFRESH）" if FULL_REFRESH else ""))

    # Collect unique bid_end dates and batch-fetch
    unique_dates = sorted(set(a["bid_end"] for a in closed_ipos
                              if a.get("bid_end") and emerging_plan[id(a)][0] == "fetch"))
    print(f"  共 {len(unique_dates)} 個投標截止日需抓取...")
    for d in unique_dates:
        if d not in _price_cache:
            _price_cache[d] = fetch_bulk_prices_for_date(d)
            print(f"  {d}: {len(_price_cache[d])} 檔股價")
            time.sleep(1)

    matched = 0
    for i, a in enumerate(closed_ipos):
        bid_end = a.get("bid_end", "")
        action, old_price = emerging_plan[id(a)]
        if action == "reuse":
            price = old_price
        elif action == "fetch" and bid_end:
            price = get_price_on_date(a["code"], bid_end)
        else:
            price = None
        if price:
            a["emerging_price"] = price
            matched += 1
        rec = compute_recommendation(a, price, None)
        if (i + 1) % 20 == 0:
            print(f"  已處理 {i+1}/{len(closed_ipos)} 檔（{matched} 檔有股價）")
            time.sleep(0.3)
        # Add actual result info
        min_win = safe_float(a.get("min_win_price"))
        max_win = safe_float(a.get("max_win_price"))
        avg_win = safe_float(a.get("weighted_avg_price"))
        min_bid = safe_float(a.get("min_bid_price"))
        if min_win and min_bid and min_bid > 0:
            rec["actual_min_win"] = min_win
            rec["actual_max_win"] = max_win
            rec["actual_avg_win"] = avg_win
            rec["actual_premium"] = round((avg_win / min_bid - 1) * 100, 1) if avg_win else None
            rec["actual_min_premium"] = round((min_win / min_bid - 1) * 100, 1)
        a["recommendation"] = rec
    print(f"  興櫃價匹配: {matched}/{len(closed_ipos)} 檔")

    # Step 6: Fetch listing_date closing prices for ALL closed IPOs
    # 跳過撥券日未到的 IPO（避免誤存今日價當撥券日價）
    today_str = tw_now().strftime("%Y/%m/%d")
    listing_ipos = [a for a in closed_ipos if a.get("listing_date") and a["listing_date"] <= today_str]
    skipped = sum(1 for a in closed_ipos if a.get("listing_date") and a["listing_date"] > today_str)
    print(f"\n[6/6] 抓取撥券日收盤價（{len(listing_ipos)} 檔，略過 {skipped} 檔未到撥券日）...")
    _todo = []
    n_reuse = 0
    for a in listing_ipos:
        action, old_price = _plan(a, "listing_date", "listing_price")
        if action == "reuse":
            a["listing_price"] = old_price
            n_reuse += 1
        elif action == "fetch":
            _todo.append(a)
    listing_ipos = _todo
    print(f"  沿用舊價 {n_reuse} 檔，要抓 {len(listing_ipos)} 檔")

    _listing_cache = {}
    unique_listing_dates = sorted(set(a["listing_date"] for a in listing_ipos if a.get("listing_date")))
    print(f"  共 {len(unique_listing_dates)} 個撥券日需抓取...")
    for d in unique_listing_dates:
        if d not in _listing_cache:
            _listing_cache[d] = fetch_bulk_prices_for_date(d, include_listed=True)
            print(f"  {d}: {len(_listing_cache[d])} 檔股價")
            time.sleep(1.5)

    listing_matched = 0
    for a in listing_ipos:
        ld = a["listing_date"]
        code = a["code"]
        price = _listing_cache.get(ld, {}).get(code)
        if not price:
            # Fallback: try TWSE STOCK_DAY for individual stock
            try:
                ld_dt = datetime.strptime(ld, "%Y/%m/%d")
                for day_off in range(5):
                    dt = ld_dt - timedelta(days=day_off)
                    twse_date = f"{dt.year}{dt.month:02d}{dt.day:02d}"
                    url = "https://www.twse.com.tw/exchangeReport/STOCK_DAY"
                    params = {'response': 'json', 'date': twse_date, 'stockNo': code}
                    r = SESSION.get(url, params=params, timeout=15)
                    data = r.json()
                    if 'data' in data and data['data']:
                        target_roc = f"{dt.year - 1911}/{dt.month:02d}/{dt.day:02d}"
                        for row in data['data']:
                            if row[0].strip() == target_roc:
                                close_str = row[6].replace(',', '').strip()
                                if close_str and close_str not in ('--', '-', '0'):
                                    price = float(close_str)
                                    break
                        if not price and data['data']:
                            # Use last available row in that month
                            close_str = data['data'][-1][6].replace(',', '').strip()
                            if close_str and close_str not in ('--', '-', '0'):
                                price = float(close_str)
                    if price:
                        break
                    time.sleep(0.5)
            except Exception:
                pass
        if price:
            a["listing_price"] = price
            listing_matched += 1
    print(f"  撥券日收盤價: {listing_matched}/{len(listing_ipos)} 檔匹配")

    # Safeguard: preserve good data from previous run if new fetch failed
    old_data = {}
    if os.path.exists(OUTPUT):
        try:
            with open(OUTPUT, 'r', encoding='utf-8') as f:
                old_json = json.load(f)
            for a in old_json.get("auctions", []):
                old_data[akey(a)] = a
        except Exception:
            pass

    if old_data:
        preserved_emerging = 0
        preserved_listing = 0
        for a in auctions:
            old = old_data.get(akey(a))
            if not old:
                continue
            # Preserve emerging_price if new fetch lost it
            emerging_was_preserved = False
            if not a.get("emerging_price") and old.get("emerging_price"):
                a["emerging_price"] = old["emerging_price"]
                a["_emerging_price_preserved"] = True
                preserved_emerging += 1
                emerging_was_preserved = True
            # Preserve listing_price if new fetch lost it
            if not a.get("listing_price") and old.get("listing_price"):
                a["listing_price"] = old["listing_price"]
                a["_listing_price_preserved"] = True
                preserved_listing += 1
            # Preserve recommendation fields from old data if new has none
            if not a.get("recommendation") and old.get("recommendation"):
                a["recommendation"] = old["recommendation"]
            elif a.get("recommendation") and old.get("recommendation"):
                # 若這次 fetch 沒拿到興櫃價導致 rec 算出 null discount_ratio，
                # 但舊 rec 是用興櫃價算出來的（有 emerging_price + discount_ratio），
                # 從舊 rec 還原這些欄位 — 否則前端會看到「無興櫃價格資料」誤導訊息
                new_rec = a["recommendation"]
                old_rec = old["recommendation"]
                if (new_rec.get("emerging_price") is None
                        and old_rec.get("emerging_price") is not None):
                    for key in ("emerging_price", "discount_ratio",
                                "emerging_rec", "reasons"):
                        if old_rec.get(key) is not None:
                            new_rec[key] = old_rec[key]
                # Merge: keep old actual results if new lost them
                for key in ("actual_min_win", "actual_max_win", "actual_avg_win",
                            "actual_premium", "actual_min_premium"):
                    if not new_rec.get(key) and old_rec.get(key):
                        new_rec[key] = old_rec[key]
            # Preserve industry if new fetch lost it
            if not a.get("industry") and old.get("industry"):
                a["industry"] = old["industry"]
        if preserved_emerging or preserved_listing:
            print(f"\n⚠️ 資料保護: 從舊資料保留了 {preserved_emerging} 筆興櫃價、{preserved_listing} 筆撥券日價")

    # IPO-4：舊資料還原回來的理由可能還帶著沒根據的「歷史正報酬率 >82%」等句子，一律清掉；
    # 投標中／待開標的案子換成用歷史已結標案實際算出的折扣排名與同區間報酬
    for a in auctions:
        r = a.get("recommendation")
        if not r:
            continue
        r["reasons"] = [x for x in (r.get("reasons") or [])
                        if "歷史正報酬率" not in x and "歷史平均虧損" not in x]
        r["risk_notes"] = [x for x in (r.get("risk_notes") or []) if "機率虧損" not in x]
    for a in active_ipos:
        r = a.get("recommendation")
        if not r:
            continue
        try:
            note = discount_history_note(a, closed_ipos)
        except Exception as e:
            print(f"  [WARN] discount_history_note {a.get('code')}: {e}")
            note = None
        if note:
            r["reasons"] = [x for x in r["reasons"] if not x.startswith("興櫃折扣比")] + [note]

    # Build output
    output = {
        "updated_at": tw_now().strftime("%Y-%m-%d %H:%M:%S"),
        "summary": {
            "total": len(auctions),
            "bidding": len(bidding),
            "upcoming": len(upcoming),
            "awaiting_result": len(awaiting),
            "closed": len(closed),
            "ipo_count": sum(1 for a in auctions if not a["is_cb"]),
            "cb_count": sum(1 for a in auctions if a["is_cb"]),
        },
        "auctions": auctions,
        "hist_premium": HIST_PREMIUM,
        "month_premium": {str(k): v for k, v in MONTH_PREMIUM.items()},
    }

    with open(OUTPUT, 'w', encoding='utf-8') as f:
        json.dump(output, f, ensure_ascii=False, indent=2)

    print(f"\n{'=' * 60}")
    print(f"完成！資料已儲存至: {OUTPUT}")
    print(f"共 {len(auctions)} 筆（近五年），其中 {len(active_ipos)} 檔進行中 + {len(closed_ipos)} 檔已結標 IPO（{matched} 檔有興櫃價）")
    print(f"{'=' * 60}")


if __name__ == "__main__":
    main()
