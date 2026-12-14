#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""每天掃 MOPS 全市場 CB 公開資訊,偵測新里程碑並標記「狀態更新」。

**2026-06-18 改版**:原版用 `ajax_t05sr01_1?keyword=` 全市場關鍵字搜尋,
MOPS API 2026 年 5/22 後失效(回 3 筆雜公告而非 keyword 過濾結果)。
改為「逐家公司」用 `ajax_t05st01`(per-company endpoint, 仍可用)
平行掃描,雖然慢一倍但可靠。

分類路由(與舊版同):
  - 「董事會決議發行...轉換公司債」→ INSERT 新案 / 補 fm_board_decision_date
  - 「確定專戶/代收價款」→ 補 fm_account_setup_date
  - 「訂定轉換價格」→ 從 detail body 解析,補 conv_price

偵測到「新資訊」(欄位從空→有 或 新案) 才設 last_status_update + last_status_note
→ HTML 已發行列表把近期更新的浮到頂端 + 🆕 badge。

**2026-10-06 改版 (掃描 2402s → 6092s → 撞 7200s 逾時)**:MOPS 查詢改走 `mops_client`
(回應判讀 + 全域節流 ≈1.2 次/秒 + 被擋全體冷卻 + 已結束月份快取),月份改成精確涵蓋 --days,
沒拿到明確答覆的月份最後再補查一輪,仍失敗的印「MOPS 查詢未確認 N 家」給 audit_cb_coverage 告警。
根因與實測數據見 mops_client.py 檔頭。

執行: py -3.12 scan_cb_disclosures.py [--days 30] [--dry-run]
                                      [--only-unknown] (只掃 issued 表沒的股票)
                                      [--workers 4] [--limit N] (只掃前 N 家,測速用)
                                      [--no-cache] (舊月份也查即時,不用 mops_cache.db)
"""
import argparse
import io
import re
import sqlite3
import sys
import threading
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timedelta
from pathlib import Path

import requests

import db as _dbm                  # resolve_new_cb_code:第N次推代號撞號 (2026-10-05 光譜 53814 vs 2008 合正三 53813)
import discover_new_cbs as D
import fetch_mops_milestones as M
import fetch_mops_conv_price as P
import board_attrs as B
import mops_client as MC           # 2026-10-06:MOPS 回應判讀 + 全域節流 + 舊月份快取 (掃描撞逾時的根治)

if sys.stdout.encoding != 'utf-8':
    sys.stdout = io.TextIOWrapper(sys.stdout.buffer, encoding='utf-8', errors='replace')

HERE = Path(__file__).parent
DB_PATH = HERE / 'cb_data.db'


def ensure_cols(conn):
    cols = {r[1] for r in conn.execute('PRAGMA table_info(issued)').fetchall()}
    for col in ('last_status_update', 'last_status_note'):
        if col not in cols:
            conn.execute(f'ALTER TABLE issued ADD COLUMN {col} TEXT')
    conn.commit()


def parse_seqs(title):
    seqs = []
    for m in D.PAT_CB_NUM.finditer(title):
        raw = m.group(1)
        n = int(raw) if raw.isdigit() else D.ZH_NUM.get(raw)
        if n and 1 <= n <= 10 and n not in seqs:
            seqs.append(n)
    return seqs


def derive_codes(stock, title):
    if not (stock and stock.isdigit() and len(stock) == 4):
        return []
    return [f'{stock}{n}' for n in parse_seqs(title)]


def codes_from_board_body(sess, stock, iso, title):
    """標題沒寫第幾次的董事會公告 → 內文第 2 項「名稱」抓第N次推代號 (2026-12-07 正淩 8147 115/08/12
    「董事會決議通過辦理國內無擔保轉換公司債」,內文寫「正淩精密工業股份有限公司國內第四次無擔保轉換公司債」→ 81474)。
    以前推不出代號就整則丟掉,正淩四一直沒有董事會日。每則多 2 次 MOPS 請求 (月清單＋內文),只有沒寫第幾次的才走這裡。
    抓不到/被擋/名稱是海外或私募 → []。"""
    if not (stock and stock.isdigit() and len(stock) == 4 and iso):
        return []
    want = re.sub(r'\s+', '', title or '')
    try:
        items = P.query_mops_list(sess, stock, int(iso[:4]) - 1911, int(iso[5:7]))
    except Exception as e:
        print(f'  [WARN] {stock} {iso} 董事會公告沒寫第幾次,查內文失敗: {e}')
        return []
    for itm in items:
        if B._iso(itm.get('spoke_date')) != iso or re.sub(r'\s+', '', itm.get('title') or '') != want:
            continue
        time.sleep(0.3)
        name = B._field(P.fetch_mops_detail(sess, itm), r'名稱[^:：\n]{0,40}')
        if not name or '海外' in name or '私募' in name:
            return []
        return [f'{stock}{n}' for n in P.tranche_seqs_in_text(name) if 1 <= n <= 99]
    return []


def classify(title):
    if P.PAT_CONV_PRICE_TITLE.search(title):
        return 'convprice'
    # 「…轉換公司債變更承銷方式」(映興二 09-01 由競拍改詢圈) — 要在 PAT_BOARD_EXCLUDE 前判,海外的不算
    #   要有「轉換公司債」:普通公司債的「第N次」推出來的代號會撞到同公司的 CB
    if B.PAT_METHOD_CHANGE.search(title) and '轉換公司債' in title and '海外' not in title:
        return 'method_change'
    # 董事會發行公告:跟 board_attrs 共用 B.board_title_kind (2026-12-07)
    #   - 「董事會決議(通過)辦理/募集…轉換公司債」沒有「發行」也算 (春雨四 20124、正淩四 81474 以前漏抓);
    #   - 私募、代子公司、增資基準日、撤回、不繼續辦理…不算 (放寬後快取裡 7 則私募標題會中);
    #   - 補充/補正公告 → 'board_supp':只拿來比屬性,不寫董事會日 (董事會日要原始公告那天)。
    #   先判董事會:「修訂章程暨發行國內第五次…轉換公司債」兩者都中時要走新案分支 (審查 12-03)
    bk = B.board_title_kind(title)
    if bk:
        return 'board' if bk == 'orig' else 'board_supp'
    # 「董事會決議修正國內第一次無擔保轉換公司債計畫內容」(熙特爾 11/09 改發行額與承銷商) — 標題沒有「發行」,
    #   以前整則被忽略。is_plan_revise 已排除更正/海外/資金用途變更。
    if B.is_plan_revise(title):
        return 'plan_revise'
    if M.PAT_BOARD_EXCLUDE.search(title):
        return None
    if M.is_cb_account_title(title):     # 現金增資的代收股款專戶不算 (2026-12-14)
        return 'account'
    return None


# ── 全市場 per-company sweep ──────────────────────────────────────

# CB 相關公告的 fast-pre-filter (省 classify 開銷)
CB_TITLE_KEYS = re.compile(
    r'轉換公司債|可轉換|存儲|代收價款|代收股款|代收款|專戶|訂定轉換|轉換價格.*?(?:溢價率|及.*?率|訂定)'
)


def query_company(session, co_id, ym_list, tries=4, with_status=False, throttle=None, cache=True):
    """對單家公司,跨 N 個月查 MOPS,回傳所有 CB 相關公告。
    with_status=True → 回 (CB公告清單, 未確認月份 [(民國年, 月, 狀態)…]);未確認 = 重試後仍沒拿到明確答覆。

    🔴 MOPS 被擋時【回空清單而不是拋例外】(HTTP 200 但無資料),舊版直接當成「這家沒公告」
       靜默跳過 → 3260 威剛九 7/28 就公告,全市場掃描卻連續多天沒抓到 (2026-08-06 用戶發現)。

    🔴 重試的觸發條件必須是【MOPS 有沒有回答】,不是【有沒有我要的東西】:
       2026-08-06 初版 `if items` (CB 公告數==0 就重試) → 每家白重試 3 次 → 撞 3600s 逾時、停擺 12 天 (08-17)。
       08-17 改成 `raw == 0` (原始公告數) 仍是同一個錯的變體 — 2026-10-06 實測:
         「資料庫中查無需求資料」(這個月真的沒公告,MOPS 有回答) 和「Overrun - 查詢過於頻繁」(被擋,
         也是 HTTP 200) 在 raw 上都是 0。10-01 換成「9+10 月」後大半公司兩個月都沒公告 → 每家白重試
         3 輪,重試又只等 1~2 秒、4 workers 繼續猛打 → 越打越被擋:2482s → 4794s → 6092s → 撞 7200s。
         還有反方向的洞:某月有公告、另一月被擋 → raw>0 不重試 → 被擋那個月的公告【靜默丟失】。
       → 改由 mops_client 逐月判讀:ok / 查無 / 不繼續公開發行 = 明確答覆;Overrun / 逾時 / 認不得的頁 = 重試,
         被擋時全部 worker 一起冷卻 (節流閥),不再各自猛打。
    """
    out, unconfirmed = [], []
    for yr_roc, mo in ym_list:
        items, st = MC.fetch_month_retry(session, co_id, yr_roc, mo, tries=tries,
                                         throttle=throttle, cache=cache)
        if st not in MC.FINAL:
            unconfirmed.append((yr_roc, mo, st))
        for it in items:
            if CB_TITLE_KEYS.search(it.get('title', '')):
                out.append({
                    'code': co_id, 'name': None,  # name 之後補
                    'date_roc': it.get('date', ''),
                    'time': it.get('time', ''),
                    'title': re.sub(r'\s+', ' ', it.get('title', '')),
                })
    return (out, unconfirmed) if with_status else out


def get_stock_list(conn, only_unknown=False):
    """回傳要掃的 (stock_code, company)。
    only_unknown=True → 只掃 issued 表沒有的股票(catch 全新 CB 發行人)。
    only_unknown=False → 全市場 1878 檔都掃(慢但更完整)。"""
    if only_unknown:
        rows = conn.execute('''
            SELECT s.stock_code, s.company FROM stocks s
            LEFT JOIN (SELECT DISTINCT stock_code FROM issued WHERE (is_legacy IS NULL OR is_legacy != 1)) i
              ON i.stock_code = s.stock_code
            WHERE i.stock_code IS NULL
              AND s.stock_code GLOB '[0-9][0-9][0-9][0-9]'
            ORDER BY s.stock_code
        ''').fetchall()
    else:
        rows = conn.execute('''
            SELECT stock_code, company FROM stocks
            WHERE stock_code GLOB '[0-9][0-9][0-9][0-9]'
            ORDER BY stock_code
        ''').fetchall()
    return [(r[0], r[1]) for r in rows]


def months_back(today, days):
    """回傳精確涵蓋 [today - days, today] 的 (民國年, 月) list (由舊到新)。

    2026-10-06 改:舊版「至少包 2 個月 buffer」— 但命中本來就會再用 cutoff 日期過濾,多查的月份
    純屬浪費 (每月 15 號以後 --days 14 只需當月,卻每天多打 1879 次 MOPS);反過來 rescan --days 45
    在月初卻只包 2 個月 (10/06 只查 9、10 月,cutoff 08/22 起的 8 月尾巴根本沒查到)。
    """
    start = today - timedelta(days=days)
    y, m = start.year, start.month
    out = []
    while (y, m) <= (today.year, today.month):
        out.append((y - 1911, m))
        y, m = (y + 1, 1) if m == 12 else (y, m + 1)
    return out


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument('--days', type=int, default=30, help='往前掃幾天 (預設 30)')
    ap.add_argument('--workers', type=int, default=4)
    ap.add_argument('--only-unknown', action='store_true',
                    help='只掃 issued 表沒的股票(catch 全新發行人;速度快 25 percent)')
    ap.add_argument('--dry-run', action='store_true')
    ap.add_argument('--limit', type=int, help='只掃前 N 家 (測速/除錯用)')
    ap.add_argument('--no-cache', action='store_true', help='已結束的月份也查即時 (不用 mops_cache.db)')
    # 命中要等掃完才寫 DB → 被 cron_pulse 的 7200s 逾時砍掉 = 已抓到的新案全丟、未確認行也印不出來。
    #   超過期限就不再發新查詢,剩下的列「未確認 (deadline)」→ 照常寫 DB + audit 照常告警 (2026-10-06 審查建議)。
    ap.add_argument('--deadline', type=int, default=6300,
                    help='掃描最多跑幾秒 (預設 6300,cron_pulse 逾時 7200 留時間寫 DB);超過的公司列入未確認')
    args = ap.parse_args()

    today = datetime.now()
    cutoff_iso = (today - timedelta(days=args.days)).strftime('%Y-%m-%d')
    ym_list = months_back(today, args.days)
    now = today.strftime('%Y-%m-%d %H:%M:%S')
    use_cache = not args.no_cache

    conn = sqlite3.connect(str(DB_PATH))
    conn.row_factory = sqlite3.Row
    ensure_cols(conn)
    stocks = get_stock_list(conn, only_unknown=args.only_unknown)
    if args.limit:
        stocks = stocks[:args.limit]
    name_by_code = {s[0]: s[1] for s in stocks}
    conn.close()

    label = '僅未知發行人' if args.only_unknown else '全市場'
    print(f'掃 {label} CB 公告 {cutoff_iso} ~ {today:%Y-%m-%d} ({args.days} 天)')
    n_cached = sum(MC.month_closed(y, m) for y, m in ym_list) if use_cache else 0
    print(f'  {len(stocks)} 家公司 × {len(ym_list)} 個月 {ym_list} (已結束可走快取 {n_cached} 個月),'
          f'workers={args.workers},MOPS 節流 ≥{MC.DEFAULT.gap:.2f}s/次')

    # 平行掃描
    def make_sess():
        s = requests.Session()
        s.headers.update({'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64)'})
        return s

    # 每個 worker thread 用自己的 session (舊版 sessions[i % workers] 會讓兩個 thread 共用同一個 Session)
    _tls = threading.local()

    def thread_sess():
        s = getattr(_tls, 's', None)
        if s is None:
            s = _tls.s = make_sess()
        return s

    def past_deadline():
        return time.time() - t0 > args.deadline

    def job(code, months):
        if past_deadline():
            return [], [(y, m, 'deadline') for y, m in months]
        return query_company(thread_sess(), code, months, with_status=True, cache=use_cache)

    def collect(code, items):
        for it in items:
            it['name'] = name_by_code.get(code, code)
            # 日期過濾 (在 days 範圍內)
            iso = D.to_iso(it['date_roc'])
            if iso and iso >= cutoff_iso:
                all_hits.append(it)

    all_hits = []
    unconfirmed = {}       # code → [(民國年, 月, 狀態)]:重試後 MOPS 仍沒給明確答覆的月份
    t0 = time.time()
    done = 0

    with ThreadPoolExecutor(max_workers=args.workers) as ex:
        futures = {ex.submit(job, code, ym_list): code for code, _ in stocks}
        for fut in as_completed(futures):
            code = futures[fut]
            try:
                items, unc = fut.result()
            except Exception as e:
                items, unc = [], [(y, m, 'exception') for y, m in ym_list]
                print(f'  [WARN] {code} 失敗: {e}')
            collect(code, items)
            if unc:
                unconfirmed[code] = unc
            done += 1
            if done % 200 == 0:
                el = time.time() - t0
                eta = el / done * (len(stocks) - done)
                print(f'  進度 {done}/{len(stocks)} ({el:.0f}s, eta {eta:.0f}s) · 累計 {len(all_hits)} 命中'
                      f' · 未確認 {len(unconfirmed)} 家')

    # 補查:第一輪沒拿到明確答覆的月份,等 MOPS 冷靜一下再逐家慢查一次 (只查那幾個月)。
    #   仍失敗的列進「未確認」— 那些公司這段期間的新公告可能漏了,audit_cb_coverage 會發 TG。
    n_dl = sum(1 for v in unconfirmed.values() if any(s == 'deadline' for _, _, s in v))
    if n_dl:
        print(f'  ⚠ 掃描超過 {args.deadline}s 上限 → {n_dl} 家沒查到,列入未確認 (已抓到的命中照常寫入)')
    if unconfirmed and not past_deadline():
        print(f'  第一輪 {len(unconfirmed)} 家有月份沒拿到明確答覆 → 30 秒後補查')
        time.sleep(30)
        sess2 = make_sess()
        for code in sorted(unconfirmed):
            if past_deadline():
                print(f'  ⚠ 補查到一半超過 {args.deadline}s 上限 → 剩下的維持未確認')
                break
            months = [(y, m) for y, m, _ in unconfirmed[code]]
            try:
                items, unc = query_company(sess2, code, months, tries=4, with_status=True, cache=use_cache)
            except Exception as e:
                items, unc = [], [(y, m, 'exception') for y, m in months]
                print(f'  [WARN] {code} 補查失敗: {e}')
            collect(code, items)        # 同一則公告若第一輪已收,後面 seen 去重
            if unc:
                unconfirmed[code] = unc
            else:
                del unconfirmed[code]

    elapsed = time.time() - t0
    print(f'\nMOPS 回應:{MC.DEFAULT.summary()} · 快取命中 {MC.CACHE.hits} 次')
    # ⚠ 「MOPS 查詢未確認 N 家」是 audit_cb_coverage 告警的依據,別改字樣;一定要印在「掃描完成」之前
    if unconfirmed:
        lst = ', '.join(f'{c}({"/".join(f"{m}月{s}" for _, m, s in v)})' for c, v in sorted(unconfirmed.items()))
        print(f'⚠ MOPS 查詢未確認 {len(unconfirmed)} 家 (重試+補查後仍被擋/逾時,這些公司的新公告可能漏抓): {lst[:600]}')
    else:
        print('MOPS 查詢未確認 0 家')
    print(f'\n掃描完成 ({elapsed:.0f}s),共 {len(all_hits)} 筆 CB 相關公告')

    # === 處理 hits → INSERT / UPDATE issued ===
    conn = sqlite3.connect(str(DB_PATH))
    conn.row_factory = sqlite3.Row
    ensure_cols(conn)

    n_account = n_board = n_new = n_conv = n_attr = n_revive = 0
    updates = []
    convprice_hits = []
    method_hits = []     # (cb, stock, iso, name) → 「變更承銷方式」公告,進內文抓新方式覆寫
    n_method = 0
    board_hits = []      # (cb, stock, iso) → 之後進內文抓 方式/承銷商/發行額/年期
    revise_hits = []     # (cb, stock, 公告iso, 董事會iso) → 「修正計畫內容」公告,內文新值覆寫 (board_attrs authoritative)

    sess_detail = make_sess()  # 用來抓 detail body 解析轉換價

    seen = set()
    for it in all_hits:
        key = (it['code'], it['date_roc'], it['title'][:30])
        if key in seen:
            continue
        seen.add(key)
        kind = classify(it['title'])
        if not kind:
            continue
        iso = D.to_iso(it['date_roc'])
        if not iso:
            continue
        codes = derive_codes(it['code'], it['title'])
        if not codes and kind in ('board', 'board_supp'):
            codes = codes_from_board_body(sess_detail, it['code'], iso, it['title'])
            if codes:
                print(f'  · {it["code"]} {iso} 董事會公告標題沒寫第幾次,內文名稱 → {", ".join(codes)}')
        for cb in codes:
            # 「股票+第N次」推出的代號撞到同公司更早的舊債 → 改指在途案/下一個流水號 (2026-10-05 光譜:第三次有擔保
            #   推成 53813 = 2008 合正三,櫃買代號其實是累計檔數 → 53814)。舊債不動。
            cb = _dbm.resolve_new_cb_code(conn, it['code'], cb, iso, f'MOPS {kind}')
            row = conn.execute(
                'SELECT cb_code, fm_board_decision_date, fm_account_setup_date, is_withdrawn FROM issued WHERE cb_code=?',
                (cb,)).fetchone()
            withdrawn = bool(row) and str(row['is_withdrawn'] or '0').strip() == '1'
            if kind in ('board', 'board_supp') and withdrawn:
                # 已撤回的列 (2026-12-07 聯德五 49125:2023 撤回,115/11/11 重新決議「境內第五次」) — 以前直接把新董事會日
                #   填進去,旗標沒清、舊屬性沒換 → 新案在所有在途清單裡都看不到。先判斷是不是撤回後重新決議。
                if kind == 'board_supp':
                    continue                     # 重新決議只憑原始公告判
                verdict, why = _dbm.withdrawn_redecision(conn, cb, iso)
                if verdict == 'revive':
                    if not args.dry_run:
                        try:
                            if _dbm.revive_withdrawn_code(conn, cb, iso, f'scan_cb_disclosures MOPS {iso}') is None:
                                continue             # 旗標已被別人清掉 → 這輪不動
                        except Exception as e:      # revive 內部 SAVEPOINT 已退掉自己那檔;別 rollback (會丟同輪別檔)
                            print(f'  ⚠ {cb} 撤回後重新決議 {iso} 處理失敗:{e} → 不動,請人工確認')
                            _dbm.note_withdrawn_pending(cb, iso, f'revive 失敗:{e}', 'scan_cb_disclosures')
                            continue
                    n_revive += 1
                    updates.append((cb, (it['name'] or '')[:10], f'♻ 撤回後重新決議 {iso} ({why})'))
                    board_hits.append((cb, it['code'], iso))      # 舊屬性清掉了,馬上用新公告內文補
                elif verdict == 'unsure':
                    print(f'  ⚠ {cb} 已撤回的列看到董事會決議 {iso}:{why} → 不動,請人工確認是不是撤回後重新決議')
                    if not args.dry_run:
                        _dbm.note_withdrawn_pending(cb, iso, f'董事會決議 {iso}:{why}', 'scan_cb_disclosures')
                continue
            if kind == 'account':
                if row and not withdrawn and (not row['fm_account_setup_date'] or row['fm_account_setup_date'][:10] != iso):
                    note = f'確定專戶 {iso}'
                    if not args.dry_run:
                        conn.execute('''UPDATE issued SET fm_account_setup_date=?, fm_mops_updated_at=?,
                                        last_status_update=?, last_status_note=? WHERE cb_code=?''',
                                     (iso, now, now, note, cb))
                    n_account += 1
                    updates.append((cb, (it['name'] or '')[:10], note))
            elif kind == 'board_supp':
                # 補充/補正公告:屬性照樣拿去比 (神達 09-29 那種是改了條件的整份重發),董事會日不寫 (要原始公告那天)
                board_hits.append((cb, it['code'], iso))
                if not row:
                    # 只看到補充公告、原始公告沒抓到 (MOPS 被擋過) → 照樣建新案,董事會日留空,
                    #   夜間 board_attrs 的「沒董事會日的在途案往回找」會補上原始公告日
                    note = f'只看到補充公告 {iso},董事會日待 board_attrs 往回找原始公告'
                    if not args.dry_run:
                        conn.execute('''INSERT INTO issued
                                        (cb_code, stock_code, company, fm_mops_updated_at, updated_at,
                                         last_status_update, last_status_note, is_withdrawn)
                                        VALUES (?,?,?,?,?,?,?,0)''',
                                     (cb, it['code'], it['name'] or '', now, now, now, '新案 ' + note))
                    n_new += 1
                    updates.append((cb, (it['name'] or '')[:10], '🆕新案 ' + note))
            elif kind == 'board':
                board_hits.append((cb, it['code'], iso))   # 新案/舊案都收,屬性齊的 fill 會直接跳過
                if not row:
                    note = f'董事會決議 {iso}'
                    if not args.dry_run:
                        conn.execute('''INSERT INTO issued
                                        (cb_code, stock_code, company, fm_board_decision_date,
                                         fm_mops_updated_at, updated_at, last_status_update, last_status_note,
                                         is_withdrawn)
                                        VALUES (?,?,?,?,?,?,?,?,0)''',
                                     (cb, it['code'], it['name'] or '', iso, now, now, now, '新案 ' + note))
                    n_new += 1
                    updates.append((cb, (it['name'] or '')[:10], '🆕新案 ' + note))
                elif not row['fm_board_decision_date']:
                    note = f'董事會決議 {iso}'
                    if not args.dry_run:
                        conn.execute('''UPDATE issued SET fm_board_decision_date=?, fm_mops_updated_at=?,
                                        last_status_update=?, last_status_note=? WHERE cb_code=?''',
                                     (iso, now, now, note, cb))
                    n_board += 1
                    updates.append((cb, (it['name'] or '')[:10], note))
            elif kind == 'convprice' and not withdrawn:
                convprice_hits.append((cb, it['code'], iso, (it['name'] or '')[:10]))
            elif kind == 'method_change' and row and not withdrawn:
                method_hits.append((cb, it['code'], iso, (it['name'] or '')[:10]))
            elif kind == 'plan_revise' and row and row['fm_board_decision_date'] and not withdrawn:
                revise_hits.append((cb, it['code'], iso, row['fm_board_decision_date'][:10]))

    # 董事會公告【內文】→ 方式/承銷商/發行額/年期 (2026-09-17 用戶:「華邦電是中國信託承銷,
    #   未來請看資料也要進來看一下」)。以前只看標題,新案進 DB 只有董事會日,要等每週一次的
    #   券商 xlsx 才補 (還會寫錯代號,見威剛九)。內文第 4/7/11/13 項當天就有。
    #   只對屬性有缺的案發 detail 請求;屬性齊的 fill 直接回 skip,零網路成本。
    #   順手:若 DB 董事會日其實是海外CB公告日 (華邦電四 02-10),改成國內公告日。
    seen_b = set()
    for cb, stock, iso in board_hits:
        if cb in seen_b:
            continue
        seen_b.add(cb)
        try:
            res = B.fill_from_announcement(conn, sess_detail, cb, stock, iso, dry_run=args.dry_run)
            if res.get('note'):
                n_attr += 1
                updates.append((cb, '', '內文屬性 ' + res['note']))
            if res.get('board_fixed'):
                updates.append((cb, '', f'董事會日更正 {res["board_fixed"][0]} → {res["board_fixed"][1]} (原為海外CB)'))
            for w in res.get('warns') or []:
                print(f'  ⚠ {cb} 公告與 DB 不符 → {w} (未覆寫)')
        except Exception as e:
            print(f'  [WARN] {cb} 董事會內文解析失敗: {e}')

    # 變更承銷方式 — 公司公告是最高權威,內文第 11 項新方式直接覆寫 (board_attrs.apply_method_change)
    seen_m = set()
    for cb, stock, iso, nm in method_hits:
        if cb in seen_m:
            continue
        seen_m.add(cb)
        try:
            yr, mo = int(iso[:4]) - 1911, int(iso[5:7])
            target_seq = P.cb_code_seq(cb)
            for itm in P.query_mops_list(sess_detail, stock, yr, mo):
                t = re.sub(r'\s+', '', itm['title'])
                if not B.PAT_METHOD_CHANGE.search(t) or B._iso(itm.get('spoke_date')) != iso:
                    continue
                seqs = P.parse_cb_seqs(t)
                if target_seq and seqs and target_seq not in seqs:
                    continue
                time.sleep(0.3)
                note, why = B.apply_method_change(conn, sess_detail, cb, itm, dry_run=args.dry_run)
                if note:
                    n_method += 1
                    updates.append((cb, nm, note))
                else:
                    print(f'  · {cb} 變更承銷方式公告 {iso}:未改 ({why})')
                break
            time.sleep(0.3)
        except Exception as e:
            print(f'  [WARN] {cb} 變更承銷方式解析失敗: {e}')

    # 修正計畫內容 — 董事會月 ±1 ＋ 修正公告那個月一起查,最新一則是修正公告就以它覆寫 (公司修正 = 最高權威)
    seen_r = set()
    for cb, stock, iso, bd in revise_hits:
        if cb in seen_r:
            continue
        seen_r.add(cb)
        _ld = conn.execute('SELECT listing_date FROM issued WHERE cb_code=?', (cb,)).fetchone()
        _ld = str((_ld[0] if _ld else '') or '')[:10]
        if _ld and _ld != '未定' and _ld < iso:
            print(f'  · {cb} 修正計畫公告 {iso}:已於 {_ld} 掛牌,不動 (代號可能推到舊債)')
            continue
        try:
            res = B.fill_from_announcement(conn, sess_detail, cb, stock, bd, dry_run=args.dry_run, verify=True,
                                           extra_months=[(int(iso[:4]), int(iso[5:7]))])
            if res.get('note'):
                n_attr += 1
                updates.append((cb, '', '修正計畫 ' + res['note']))
            for w in res.get('warns') or []:
                print(f'  ⚠ {cb} 修正計畫公告與 DB 不符 → {w} (未覆寫)')
        except Exception as e:
            print(f'  [WARN] {cb} 修正計畫內文解析失敗: {e}')

    # 訂定轉換價 — 抓 detail body 解析
    seen_conv = set()
    for cb, stock, iso, nm in convprice_hits:
        if cb in seen_conv:
            continue
        seen_conv.add(cb)
        row = conn.execute('SELECT conv_price FROM issued WHERE cb_code=?', (cb,)).fetchone()
        if not row or (row['conv_price'] and row['conv_price'] > 0):
            continue
        try:
            yr, mo = int(iso[:4]) - 1911, int(iso[5:7])
            target_seq = P.cb_code_seq(cb)
            for itm in P.query_mops_list(sess_detail, stock, yr, mo):
                if not P.PAT_CONV_PRICE_TITLE.search(itm['title']):
                    continue
                # 2026-11-15 二審:序號改用 tranche_seqs_in_text (認得「第四及第五次」「第十一次」),
                #   內文帶 target_seq 解析 — 多券合併公告只取寫明屬於第 N 次的價 (舊版取第一個價,兄弟券會拿錯)
                seqs = P.tranche_seqs_in_text(itm['title'])
                if target_seq and seqs and target_seq not in seqs:
                    continue
                time.sleep(0.3)
                body = P.fetch_mops_detail(sess_detail, itm)
                if (target_seq and not seqs and not P.tranche_seqs_in_text(body)
                        and P._has_sibling_inflight(conn, cb, stock)):
                    continue                     # 沒寫第幾次、本股有兄弟券 → 不猜,交給 fetch_mops_conv_price/B05
                cp, hint = P.parse_body_conv_price(body, target_seq=target_seq)
                if cp and hint == 'mops-definite':
                    note = f'訂定轉換價 {cp}'
                    if not args.dry_run:
                        # 2026-09-10:順手補 fm_conv_price_set_date (公告日)。舊版只寫 conv_price,
                        # 儀表板「近5營業日剛訂價」列是看 fmConvPriceSetDate 的 → 掃描抓到的訂價
                        # 永遠不會出現在那一列,只有 fetch_mops_conv_price 走到的才會。
                        # 2026-11-15:補來源標記 (以前不留,華邦電五 23445 查不出是誰寫的)
                        conn.execute('''UPDATE issued SET conv_price=?,
                                          fm_conv_price_set_date=COALESCE(fm_conv_price_set_date, ?),
                                          last_status_update=?, last_status_note=?,
                                          note=COALESCE(note,'')||?
                                        WHERE cb_code=?''',
                                     (cp, iso, now, note,
                                      f' [conv_price auto-filled from scan_cb_disclosures MOPS {iso} (mops-definite) @ {now[:16]}]', cb))
                    n_conv += 1
                    updates.append((cb, nm, note))
                    break
            time.sleep(0.3)
        except Exception as e:
            print(f'  [WARN] {cb} 訂定轉換價解析失敗: {e}')

    if not args.dry_run:
        conn.commit()

    print('\n=== 偵測到新狀態 ===' if updates else '\n(無新狀態)')
    for cb, nm, note in updates:
        print(f'  🆕 {cb} {nm}  {note}')
    tag = '  [dry-run]' if args.dry_run else ''
    # ⚠ 「新案 X / 補董事會 Y」前綴是 audit_cb_coverage 判「掃描完成」的標記,別改動順序
    print(f'\n新案 {n_new} / 補董事會 {n_board} / 補確定專戶 {n_account} / 補訂定轉換價 {n_conv} / 補內文屬性 {n_attr}'
          f' / 方式變更 {n_method} / 撤回後重新決議 {n_revive}{tag}')
    conn.close()


if __name__ == '__main__':
    main()
