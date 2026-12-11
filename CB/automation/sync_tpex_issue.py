#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""櫃買 OpenAPI 轉(交)換債發行資料 (bond_ISSBD5,經 conv_sources.tpex_issue 快取) → issued 掛牌日 / 漏建檔。

為什麼 (2026-12-11):
  - 燿華三 23673 詢圈 12/03~04,櫃買已列 12/16 掛牌,DB 掛牌日卻空著 → 儀表板「待掛牌」0 檔。
    詢圈案的掛牌日原本只靠統一證券商檔 (backfill_primary_dates),券商檔還沒更新就一直空。
  - 永擎一 77111 12/02 已掛牌,issued 整列沒有 (7711 新上市、不在 stocks 表,掃描器沒掃過)。

規則:
  - 只看數字代號 5~6 碼、ListingStatus=2 (私募債是英數代號或狀態 5)、有 ListingDate 的列。
  - DB 有這檔:撤回/舊案列不碰。要確定是同一次發行才寫 ——
      櫃買發行日 ≥ DB 董事會/送件/生效日裡最晚那個 (DB 一個日期都沒有 → 不寫,印出來);
      掛牌日空/未定 → 填 + note 留痕。DB 已有不同的掛牌日 → 只印不改
      (詢圈在途改期由 backfill_primary_dates 照統一證覆寫,兩邊都覆寫會每輪互蓋)。
  - DB 沒這檔、櫃買掛牌日在近 60 天內或未來 → db.create_official_row 建檔。

執行:
  py -3.12 sync_tpex_issue.py            # 正式 (pulse 每輪)
  py -3.12 sync_tpex_issue.py --dry-run  # 只印
"""
import argparse
import io
import re
import sqlite3
import sys
from datetime import datetime, timedelta
from pathlib import Path

if sys.stdout.encoding != 'utf-8':
    sys.stdout = io.TextIOWrapper(sys.stdout.buffer, encoding='utf-8', errors='replace')

HERE = Path(__file__).parent
sys.path.insert(0, str(HERE))
import conv_sources as CS  # noqa: E402
import db as _dbm          # noqa: E402

DB_PATH = HERE / 'cb_data.db'
RECENT_DAYS = 60
SAME_ISSUE_DAYS = 365        # 董事會/送件/生效 → 發行 超過一年 = 不是同一次 (代號重用)
_DATE_COLS = ('fm_board_decision_date', 'receipt_date', 'eff_date')


def _d10(v):
    s = str(v or '').strip()[:10]
    return s if re.fullmatch(r'\d{4}-\d{2}-\d{2}', s) else ''


def _days(a, b):
    """b - a (天);任一不是日期回 0。"""
    try:
        return (datetime.strptime(b, '%Y-%m-%d') - datetime.strptime(a, '%Y-%m-%d')).days
    except (TypeError, ValueError):
        return 0


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument('--dry-run', action='store_true')
    args = ap.parse_args()

    try:
        t = CS.tpex_issue(max_age_h=3)
    except Exception as e:
        print(f'[ERR] 櫃買發行資料抓不到、也沒有快取: {e}')
        return
    if t.get('stale'):
        print(f'  ⚠ {t["stale"]}')
    rows = t.get('rows') or {}
    print(f'櫃買發行資料 {len(rows)} 檔 (抓取 {t.get("fetched_at")})')

    today = datetime.now()
    recent_cut = (today - timedelta(days=RECENT_DAYS)).strftime('%Y-%m-%d')
    now = today.strftime('%Y-%m-%d %H:%M:%S')
    conn = sqlite3.connect(str(DB_PATH), timeout=60)
    conn.row_factory = sqlite3.Row
    n_fill = n_new = 0
    for cb, r in sorted(rows.items()):
        if not _dbm.is_cb_code(cb) or str(r.get('status') or '') != '2':
            continue                           # 私募 (英數代號)、交換債 (XXXX0N) 不碰
        ld, idt = _d10(r.get('listing_date')), _d10(r.get('issue_date'))
        if not ld:
            continue
        cur = conn.execute(f'''SELECT company, listing_date, is_withdrawn, is_legacy, note, {",".join(_DATE_COLS)}
                               FROM issued WHERE cb_code=?''', (cb,)).fetchone()
        if not cur:
            if ld < recent_cut:
                continue                       # 歷史舊債,不在這裡補
            if args.dry_run:
                print(f'  [dry] 🆕 {cb} {r.get("name")} 不在 issued → 會依櫃買發行資料建檔 (掛牌 {ld})')
                n_new += 1
            elif _dbm.create_official_row(conn, cb, cb[:4], idt or ld, company=r.get('name') or None,
                                          source='櫃買發行資料', fields={'listing_date': ld}):
                conn.commit()
                n_new += 1
            continue
        if int(cur['is_withdrawn'] or 0) == 1 or int(cur['is_legacy'] or 0) == 1:
            continue
        db_ld = str(cur['listing_date'] or '').strip()[:10]
        if db_ld and db_ld != '未定':
            if re.fullmatch(r'\d{4}-\d{2}-\d{2}', db_ld) and _days(db_ld, idt or ld) > SAME_ISSUE_DAYS:
                # DB 這列是一年多前掛牌的舊債、櫃買列的是新的一檔 = 代號被重用,新案沒接上 (audit C9 也報)
                print(f'  ⚠ {cb} {cur["company"] or ""}: DB 是 {db_ld} 掛牌的舊債,櫃買列的是 {idt or ld} 發行的新檔'
                      f' → 代號重用沒接上,請人工封存舊債 (db.retire_reused_code)')
            elif db_ld != ld and ld >= today.strftime('%Y-%m-%d'):
                print(f'  ⚠ {cb} {cur["company"] or ""}: DB 掛牌 {db_ld} vs 櫃買 {ld} (只報不改)')
            continue
        dates = [d for d in (_d10(cur[c]) for c in _DATE_COLS) if d]
        if not dates:
            print(f'  ⚠ {cb} {cur["company"] or ""}: 櫃買掛牌 {ld},DB 沒有董事會/送件/生效日可核對是不是同一次 → 不寫')
            continue
        if (idt or ld) < max(dates):
            # 櫃買那筆比 DB 這次發行的日期還早 = 同代號的舊債,不是這一檔
            continue
        if _days(max(dates), idt or ld) > SAME_ISSUE_DAYS:
            # 反過來:DB 這列是掛牌日空著的舊案 (2024~2025 擱置/漏填),櫃買列的是代號重用後的新檔 → 不寫進舊列 (審查 12-11)
            print(f'  ⚠ {cb} {cur["company"] or ""}: 櫃買 {idt or ld} 發行,DB 這列最晚日期 {max(dates)} 差一年以上'
                  f' → 不像同一次發行,不寫')
            continue
        trail = f'[掛牌 {ld} · 櫃買發行資料 @ {now[:16]}]'
        print(f'  ✓ {cb} {cur["company"] or ""}: 掛牌日 (空) → {ld}')
        n_fill += 1
        if not args.dry_run:
            note = str(cur['note'] or '')
            conn.execute('''UPDATE issued SET listing_date=?, note=?, last_status_update=?, last_status_note=?,
                            updated_at=? WHERE cb_code=?''',
                         (ld, (note + ' ' + trail).strip(), now, f'掛牌日 {ld} (櫃買發行資料)', now, cb))
            conn.commit()
    conn.close()
    print(f'=== 補掛牌日 {n_fill} 檔 / 漏建檔 {n_new} 檔{" (dry-run)" if args.dry_run else ""} ===')


if __name__ == '__main__':
    main()
