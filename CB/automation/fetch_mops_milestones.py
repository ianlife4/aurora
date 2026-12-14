#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""從 MOPS 重大訊息抓「董事會決議發行 CB」+「確定存儲專戶」公告日。

對「未上市」+「listing_date 在最近 12 個月內或未定」的 issued CB：
  1. 對每家 stock_code，查 (listing_date - 6 個月 ~ listing_date + 0) 範圍的重大訊息
  2. 抓兩個關鍵節點：
     - "董事會決議發行...可轉換公司債" → fm_board_decision_date
     - "存儲專戶...代收價款" → fm_account_setup_date
  3. 用「第N次無擔保」配對 cb_code 末位（如「第三次」→ cb_code 末碼 = 3）
  4. UPDATE issued

執行：py -3.12 fetch_mops_milestones.py [--all] [--limit N]
資料源：MOPS https://mopsov.twse.com.tw/mops/web/ajax_t05st01
"""
import argparse
import io
import re
import sqlite3
import sys
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timedelta
from pathlib import Path

import requests
from bs4 import BeautifulSoup

import mops_client as MC   # 2026-10-06:MOPS 回應判讀 + 全域節流 + 舊月份快取

if sys.stdout.encoding != 'utf-8':
    sys.stdout = io.TextIOWrapper(sys.stdout.buffer, encoding='utf-8', errors='replace')

BASE_DIR = Path(__file__).parent
DB_PATH = BASE_DIR / 'cb_data.db'
URL = 'https://mopsov.twse.com.tw/mops/web/ajax_t05st01'
MAX_WORKERS = 4   # MOPS 不像 FinMind 開放，並行少一點
TIMEOUT = 25
SLEEP_BETWEEN = 0.4

# 中文數字 → 阿拉伯
ZH_NUM = {'一':1,'二':2,'三':3,'四':4,'五':5,'六':6,'七':7,'八':8,'九':9,'十':10,
          '壹':1,'貳':2,'參':3,'肆':4,'伍':5,'陸':6,'柒':7,'捌':8,'玖':9,'拾':10}

# 關鍵字 patterns（標題已經 _clean_title 把 \s+ 壓成單空格，pattern 用 \s* 容許）
# 涵蓋 MOPS 標題各種寫法：
#   "本公司董事會決議發行國內第N次無擔保轉換公司債"
#   "公告本公司董事會通過/同意發行..."
#   "本公司擬發行國內第N次無擔保轉換公司債" (沒有"董事會"前綴!)
PAT_BOARD = re.compile(r'(?:董事會.*?(?:決議|通過|同意).*?發行|擬發行|決議發行).*?(?:可轉換|轉換)\s*公司債')
# 排除誤判 (這些都是已發行後事項，不是 board)
# 2026-09-17 加「海外」:ECB 的「第N次」撞國內代號 (華邦電四 23444 董事會日被 2/10「海外第四次」污染成 02-10,
#   國內第四次 09-16 才決議;貿聯 36657 / 和碩 49382 整檔是 ECB 卻進了 issued)。scan 與 find_milestones 共用本表。
PAT_BOARD_EXCLUDE = re.compile(r'轉換普通股|轉換結果|轉換為普通股|債權人異議|更正|提前贖回|收回註銷|註銷|撤銷|停止|轉換比率|終止|員工認股權|備案|備查|收足|繳款|海外')
# 含「存儲專戶」「代收價款專戶」「存儲帳戶」「代收款專戶」「代收價款及專戶存儲」「專戶存儲」「存儲及代收」
PAT_ACCOUNT = re.compile(r'存儲\s*(?:專戶|帳戶)|代收\s*(?:價款|款)\s*(?:及|之)?\s*(?:專戶|存儲)|專戶\s*存儲|代收\s*(?:價款|款).{0,15}(?:存儲|專戶)')
# 🔴 2026-12-14:現金增資的「代收股款及存儲專戶」公告也會中 PAT_ACCOUNT。這種標題沒寫第幾次 → find_milestones
#   走「放寬接受」,又因 account 取最新 → 把 CB 的專戶日蓋掉 (增你強五/六 06-25 被 07-22 增資專戶蓋;
#   智崴六 沒有 CB 專戶卻被填 07-17 增資專戶)。快取裡 17 則增資專戶公告全是這種。
#   標題有「公司債」的不排除:有一家的 CB 專戶標題只寫「無擔保公司債」;增資＋CB 合併公告也會寫公司債。
PAT_ACCOUNT_NON_CB = re.compile(r'增資|股款|認股|普通股|特別股|存託憑證')


def is_cb_account_title(title: str) -> bool:
    """標題是不是 CB 的代收價款／存儲專戶公告 (scan_cb_disclosures 與 find_milestones 共用)。"""
    if not PAT_ACCOUNT.search(title):
        return False
    return not (PAT_ACCOUNT_NON_CB.search(title) and '公司債' not in title)


PAT_CB_NUM = re.compile(r'第\s*([一二三四五六七八九十壹貳參肆伍陸柒捌玖拾\d]+)\s*次')


def _clean_title(t: str) -> str:
    """壓縮多重 whitespace（含換行）→ 單空格，改善 regex 匹配。"""
    return re.sub(r'\s+', ' ', t or '')


def parse_cb_seqs(title: str) -> list[int]:
    """從標題抓所有「第N次」的 N（一張公告可能含多次發行如「第五次及第六次」），回傳 list[int]。"""
    seqs = []
    for m in PAT_CB_NUM.finditer(title):
        raw = m.group(1)
        if raw.isdigit():
            seqs.append(int(raw))
        elif raw in ZH_NUM:
            seqs.append(ZH_NUM[raw])
    return seqs


def cb_code_seq(cb_code: str) -> int | None:
    """cb_code 末位 = 第幾次發行（4123<n>，n=1..9）"""
    s = (cb_code or '').strip()
    if len(s) < 5 or not s.isdigit():
        return None
    return int(s[-1])


def query_mops(session: requests.Session, co_id: str, year_roc: int, month: int) -> list[dict]:
    """查 MOPS 個股某月重大訊息。回傳 [{date, time, title}]

    2026-10-06:改走 mops_client (全域節流 + 認得 HTTP 200 的 Overrun 被擋頁 + 舊月份快取 + 重試)。
    舊版被擋時回 [] 跟「這個月沒公告」分不出來。要知道有沒有拿到明確答覆用 MC.fetch_month_retry。"""
    return MC.fetch_month_retry(session, co_id, year_roc, month, tries=3)[0]


def roc_to_iso(roc: str) -> str | None:
    """民國日期 '115/03/05' → '2026-03-05'"""
    m = re.match(r'(\d{3})/(\d{2})/(\d{2})', roc)
    if not m:
        return None
    yr = int(m.group(1)) + 1911
    return f'{yr:04d}-{m.group(2)}-{m.group(3)}'


def months_between(d1_iso: str, d2_iso: str) -> list[tuple[int, int]]:
    """回傳 d1~d2 之間每個月份的 (民國年, 月)。"""
    d1 = datetime.strptime(d1_iso, '%Y-%m-%d')
    d2 = datetime.strptime(d2_iso, '%Y-%m-%d')
    if d1 > d2:
        d1, d2 = d2, d1
    out = []
    cur = datetime(d1.year, d1.month, 1)
    end = datetime(d2.year, d2.month, 1)
    while cur <= end:
        out.append((cur.year - 1911, cur.month))
        # next month
        if cur.month == 12:
            cur = datetime(cur.year + 1, 1, 1)
        else:
            cur = datetime(cur.year, cur.month + 1, 1)
    return out


def normalize_date(s):
    if not s:
        return None
    raw = str(s).strip().split(' ')[0].split('T')[0].replace('/', '-')
    parts = raw.split('-')
    if len(parts) != 3:
        return None
    try:
        y, m, d = int(parts[0]), int(parts[1]), int(parts[2])
        return f'{y:04d}-{m:02d}-{d:02d}' if 1900 < y < 2100 else None
    except ValueError:
        return None


def get_targets(force_all: bool, limit: int | None) -> list[dict]:
    """取需要抓 MOPS 的 issued。
    預設只抓「未上市 + listing_date 推估在過去 12 個月內或未定」的新案。"""
    today = datetime.now().strftime('%Y-%m-%d')
    one_year_ago = (datetime.now() - timedelta(days=365)).strftime('%Y-%m-%d')
    conn = sqlite3.connect(str(DB_PATH))
    conn.row_factory = sqlite3.Row
    if force_all:
        rows = conn.execute('''
            SELECT cb_code, company, stock_code, eff_date, listing_date, fm_board_decision_date, fm_account_setup_date
            FROM issued
            WHERE stock_code IS NOT NULL AND stock_code != ''
            ORDER BY listing_date DESC
        ''').fetchall()
    else:
        # 抓條件（任一）：
        #   (a) 未抓過 MOPS  (新 INSERT 的案，例如 discover_new_cbs 剛塞進來)
        #   (b) listing_date 在最近 12 個月內或未來  (還在發行中)
        #   (c) listing_date = '未定' (還在等待中的案)
        # 注意：移除「fm_board_decision_date IS NULL」這條 OR，因為它會每天重抓 94 筆
        #       「已嘗試但抓不到」的老案 (例如 2019 年發行但 MOPS 找不到對應公告)
        #       要重試這些案請用 --all (覆蓋整張表)
        rows = conn.execute('''
            SELECT cb_code, company, stock_code, eff_date, listing_date, fm_board_decision_date, fm_account_setup_date
            FROM issued
            WHERE stock_code IS NOT NULL AND stock_code != ''
              AND (is_legacy IS NULL OR is_legacy != 1)  -- 排除 2004-2010 回填老案 (MOPS 無其公告,白抓 773 筆害 Step 2 逾時)
              AND COALESCE(is_withdrawn,0) != 1          -- 撤回列不抓 (2026-12-07 聯德五 49125:舊撤回列被寫進新案日期)
              AND (
                fm_mops_updated_at IS NULL
                OR (substr(listing_date,1,10) >= ? AND substr(listing_date,1,10) <= '2099-12-31')
                OR listing_date = '未定'
                OR (
                  -- 還沒掛牌 (listing 空字串/NULL/未來) 且近 12 個月才公告 → 仍在發行中,要持續追 milestone
                  -- (修補: 原本只認 '未定',漏掉 listing_date='' 的進行中案,如 52892 宜鼎二的確定專戶)
                  (listing_date IS NULL OR listing_date = '' OR substr(listing_date,1,10) > ?)
                  AND (fm_board_decision_date >= ? OR substr(eff_date,1,10) >= ?)
                )
              )
            ORDER BY listing_date DESC
        ''', (one_year_ago, today, one_year_ago, one_year_ago)).fetchall()
    conn.close()
    targets = [dict(r) for r in rows]
    if limit:
        targets = targets[:limit]
    return targets


def update_db(cb_code: str, fields: dict) -> bool:
    if not fields:
        return False
    conn = sqlite3.connect(str(DB_PATH))
    c = conn.cursor()
    cols, vals = [], []
    for k, v in fields.items():
        cols.append(f'{k}=?')
        vals.append(v)
    vals.append(cb_code)
    try:
        c.execute(f'UPDATE issued SET {", ".join(cols)} WHERE cb_code=?', vals)
        conn.commit()
        return c.rowcount > 0
    finally:
        conn.close()


def find_milestones(items: list[dict], cb_seq: int | None,
                     eff_iso: str | None = None,
                     listing_iso: str | None = None,
                     board_iso: str | None = None) -> tuple[str | None, str | None]:
    """從訊息列表找 (board_decision_date, account_setup_date)。

    若標題有「第N次」list + cb_seq 已知 → 接受 cb_seq 在 list 中的（如「第五次及第六次」抓到 [5,6]）。
    若標題沒有「第N次」 → 放寬接受（單一發行公司只發過一檔的情況）。

    Sanity filter (避免抓到不同次發行的公告):
      - board 必須在 eff 之前 (若 eff 已知)
      - account 必須在 listing 之前 (若 listing 已知)
      - board / account 也不能比 eff/listing 早超過 12 個月 (避免抓到太老的)
      - 🔴 account 必須在 board 之後 (2026-09-30 加):「放寬接受」那條路會吃到【同公司上一檔】
        沒寫次數的專戶公告 — 尖點三 (董 2026-08-14) 抓到尖點二 2025-12-30 的專戶,
        智崴六 (董 2026-05-14) 抓到 2025-11-10 的。專戶在董事會之前是物理上不可能的,
        用它當硬底線;不用 eff 當底線 — 統一證的「預計生效日」是估的,安碁/維田二的專戶
        比它早 1~6 天是真的。
    """
    board_date = None
    account_date = None
    items_sorted = sorted(items, key=lambda x: (x['date'], x['time']))
    for it in items_sorted:
        title = _clean_title(it['title'])
        # 先過濾誤判: 「轉換普通股」「更正」「提前贖回」等已發行後事項
        if PAT_BOARD_EXCLUDE.search(title):
            continue
        is_board = bool(PAT_BOARD.search(title))
        is_account = is_cb_account_title(title)
        if not (is_board or is_account):
            continue
        seqs = parse_cb_seqs(title)
        # cb_seq 已知時：seqs 為空（無「第N次」）→ 放寬接受；seqs 有值 → 必須包含 cb_seq
        if cb_seq is not None and seqs and cb_seq not in seqs:
            continue
        iso = roc_to_iso(it['date'])
        if not iso:
            continue
        # Sanity filter
        if is_board and eff_iso and iso > eff_iso:
            continue  # board 不可能在 eff 之後
        # 專戶不可能早於董事會 — DB 已知的 board 優先,沒有就用本輪剛掃到的 board_date
        _floor = board_iso or board_date
        if is_account and _floor and iso < _floor:
            continue
        if is_account and listing_iso and iso > listing_iso:
            continue  # account 不可能在 listing 之後
        # 太久遠的也排除 (>12 個月差距)
        if is_board and eff_iso:
            try:
                d1 = datetime.strptime(iso, '%Y-%m-%d')
                d2 = datetime.strptime(eff_iso, '%Y-%m-%d')
                if (d2 - d1).days > 365:
                    continue
            except ValueError: pass
        if is_account and listing_iso:
            try:
                d1 = datetime.strptime(iso, '%Y-%m-%d')
                d2 = datetime.strptime(listing_iso, '%Y-%m-%d')
                if (d2 - d1).days > 365:
                    continue
            except ValueError: pass
        if is_board and not board_date:
            board_date = iso
        # account 取最新 (處理「延長募集」重新公告專戶的情況,如 36054 宏致四 02-24 + 06-18 兩次)
        if is_account:
            account_date = iso
    return (board_date, account_date)


def process_one(t: dict, session: requests.Session) -> tuple[str, dict]:
    cb = t['cb_code']
    stk = t['stock_code']
    cb_seq = cb_code_seq(cb)
    fields = {'fm_mops_updated_at': datetime.now().strftime('%Y-%m-%d %H:%M:%S')}

    listing = normalize_date(t.get('listing_date'))
    eff = normalize_date(t.get('eff_date'))
    # 範圍：listing_date 前 12 個月 ~ listing_date+1 月
    # (KY 股 board → listing 可達 200+ 天，普通案 ~65 天，給足 365d 涵蓋)
    if listing:
        d_to = (datetime.strptime(listing, '%Y-%m-%d') + timedelta(days=10)).strftime('%Y-%m-%d')
        d_from = (datetime.strptime(listing, '%Y-%m-%d') - timedelta(days=365)).strftime('%Y-%m-%d')
    else:
        d_to = datetime.now().strftime('%Y-%m-%d')
        d_from = (datetime.now() - timedelta(days=365)).strftime('%Y-%m-%d')
    # 掛牌日 +10 天可能跨進下個月 → 截到今天,不查還沒到的月份 (2026-10-06)
    d_to = min(d_to, datetime.now().strftime('%Y-%m-%d'))
    d_from = min(d_from, d_to)

    months = months_between(d_from, d_to)
    all_items, unconf = [], 0
    for yr_roc, m in months:
        # 🔴 2026-10-06:改走 mops_client — 舊版每輪 pulse 對 ~43 檔各重查 13 個月 (~560 次 MOPS / 30 分鐘,
        #    其中 12 個月是早已定案的舊月份),4 workers × sleep 0.4 ≈ 2.3 次/秒,超過 MOPS 容忍度 (~1.3 次/秒)
        #    → 一大堆 HTTP 200 的「Overrun - 查詢過於頻繁」頁被當成「這個月沒公告」→ 里程碑靜默漏抓,
        #    批次也天天撞 600s 逾時。現在:全域節流 + 被擋全體冷卻 + 已結束月份走快取 (每輪只剩當月要查)。
        #    間隔由節流閥控制,不再額外 sleep。
        items, st = MC.fetch_month_retry(session, stk, yr_roc, m, tries=3)
        if st not in MC.FINAL:
            unconf += 1
        all_items.extend(items)
    if unconf:
        # 清單不完整時【這輪不寫】(連 fm_mops_updated_at 也不蓋):account 取最新、board 取最早,
        #   缺一個月就可能把 DB 正確值蓋成舊值 (宏致四 2 月/6 月兩次專戶,6 月被擋 → 蓋回 2 月,
        #   下輪又翻回來,還會亮兩次 NEW)。留空/維持原值永遠優於猜;30 分後下一輪 pulse 會再查。
        print(f'  [WARN] {cb} MOPS {unconf}/{len(months)} 個月沒拿到明確答覆 (被擋/逾時) → 本輪不寫,下輪再查')
        return (cb, {})

    board, account = find_milestones(all_items, cb_seq, eff_iso=eff, listing_iso=listing,
                                     board_iso=normalize_date(t.get('fm_board_decision_date')))
    # 新里程碑 (或值變了 — 處理延長募集 重新公告專戶) → 設 last_status_update + note,讓
    # HTML「已發行近期更新浮頂」抓得到。本來只判「之前為空」會漏掉「值變了」的情況。
    now = datetime.now().strftime('%Y-%m-%d %H:%M:%S')

    def _recent(iso, days=30):
        # 里程碑「事件日期」本身是否近期 — 只有近期事件才算「新消息」(浮頂 + NEW)。
        # 過濾「剛被爬到的舊里程碑」誤報:如正達四每輪抓才第一次撈到 board=2025-11,
        # 值變(空→有)但事件是去年 → 不該亮 NEW。(用戶 2026-07-10 全面檢查抓到)
        try:
            return (datetime.now() - datetime.strptime((iso or '')[:10], '%Y-%m-%d')).days <= days
        except Exception:
            return False

    new_notes = []
    if board:
        fields['fm_board_decision_date'] = board
        prev_board = (t.get('fm_board_decision_date') or '')[:10]
        if board != prev_board and _recent(board):
            new_notes.append(f'董事會決議 {board}')
    if account:
        fields['fm_account_setup_date'] = account
        prev_acct = (t.get('fm_account_setup_date') or '')[:10]
        if account != prev_acct and _recent(account):
            new_notes.append(f'確定專戶 {account}')
    if new_notes:
        fields['last_status_update'] = now
        fields['last_status_note'] = ' / '.join(new_notes)
    return (cb, fields)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--all', action='store_true', help='抓全部 issued')
    parser.add_argument('--limit', type=int, help='只抓前 N 筆')
    parser.add_argument('--cb', type=str, help='只抓指定 cb_code (debug)')
    parser.add_argument('--cbs', type=str, help='批次抓多個 cb_code (逗號分隔) — cron_pulse 傳進行中缺口用,一次平行抓')
    args = parser.parse_args()

    if args.cb or args.cbs:
        codes = [args.cb] if args.cb else [x.strip() for x in args.cbs.split(',') if x.strip()]
        conn = sqlite3.connect(str(DB_PATH))
        conn.row_factory = sqlite3.Row
        ph = ','.join('?' for _ in codes)
        # --cbs (cron_pulse 批次) 排除撤回列;--cb 單檔 debug 照抓
        _wd = ' AND COALESCE(is_withdrawn,0) != 1' if args.cbs and not args.cb else ''
        rows = conn.execute(f'SELECT cb_code, company, stock_code, eff_date, listing_date, fm_board_decision_date, fm_account_setup_date FROM issued WHERE cb_code IN ({ph}){_wd}', codes).fetchall()
        conn.close()
        if not rows:
            print(f'cb_code {codes} 不存在')
            return
        targets = [dict(r) for r in rows]
    else:
        targets = get_targets(args.all, args.limit)

    print(f'準備抓 {len(targets)} 筆 issued (MOPS 重大訊息)')

    t0 = time.time()
    counters = {'updated': 0, 'board': 0, 'account': 0}

    # 多 worker session
    def make_session():
        s = requests.Session()
        s.headers.update({'User-Agent':'Mozilla/5.0 (Windows NT 10.0; Win64; x64)'})
        return s

    with ThreadPoolExecutor(max_workers=MAX_WORKERS) as pool:
        futures = []
        for t in targets:
            futures.append(pool.submit(process_one, t, make_session()))
        for i, fut in enumerate(as_completed(futures), 1):
            try:
                cb, fields = fut.result()
            except Exception as e:
                print(f'  [ERR] {e}')
                continue
            if 'fm_board_decision_date' in fields:
                counters['board'] += 1
            if 'fm_account_setup_date' in fields:
                counters['account'] += 1
            if update_db(cb, fields):
                counters['updated'] += 1
            if i % 20 == 0:
                print(f'  進度 {i}/{len(targets)}  board={counters["board"]}  account={counters["account"]}')

    elapsed = time.time() - t0
    print()
    print('=== 結果 ===')
    print(f'  總共      : {len(targets)}')
    print(f'  抓到董事會 : {counters["board"]}')
    print(f'  抓到專戶   : {counters["account"]}')
    print(f'  DB updated : {counters["updated"]}')
    print(f'  耗時       : {elapsed:.1f}s')
    print(f'  MOPS       : {MC.DEFAULT.summary()} · 快取命中 {MC.CACHE.hits} 次')


if __name__ == '__main__':
    main()
