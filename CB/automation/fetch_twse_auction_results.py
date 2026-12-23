#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
每日抓 TWSE 競拍結果 → 補進 auctions 表
來源: https://www.twse.com.tw/zh/announcement/auction.html

對「已開標但 actual_price 是 NULL」的 CB,從 TWSE 公告抓:
  - min_award (最低得標元價) → min_award_pct
  - max_award (最高得標元價) → max_award_pct
  - weighted_avg (得標加權平均價格) → weighted_avg + avg_award_pct + actual_price (三欄同值,見 db.ensure_auction_cols)
  - 實際承銷價格 (公開申購價) → underwriting_price (舊版誤寫進 actual_price,2026-10-02 修)

執行:
  py -3.12 fetch_twse_auction_results.py              # 抓近 3 個月
  py -3.12 fetch_twse_auction_results.py --months 6   # 抓近 6 個月
  py -3.12 fetch_twse_auction_results.py --force      # 覆寫已有
"""
import argparse
import io
import sqlite3
import sys
from datetime import datetime, timedelta
from pathlib import Path

if sys.stdout.encoding != 'utf-8':
    sys.stdout = io.TextIOWrapper(sys.stdout.buffer, encoding='utf-8', errors='replace')

HERE = Path(__file__).parent
DB_PATH = HERE / 'cb_data.db'

sys.path.insert(0, str(HERE))
from twse_scraper import fetch_twse_auction, clean_twse_record


def _ensure_auction_cols(conn):
    """auctions.conv_price / underwriting_price (2026-10-02 語意修正);db.py 不在時 inline 補。"""
    try:
        from db import ensure_auction_cols
        return ensure_auction_cols(conn)
    except Exception:
        existing = {r[1] for r in conn.execute('PRAGMA table_info(auctions)').fetchall()}
        for col in ('conv_price', 'underwriting_price'):
            if col not in existing:
                conn.execute(f'ALTER TABLE auctions ADD COLUMN {col} REAL')
        conn.commit()


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument('--months', type=int, default=3, help='抓近 N 個月 (default 3)')
    ap.add_argument('--force', action='store_true', help='覆寫已有 actual_price')
    args = ap.parse_args()

    conn = sqlite3.connect(str(DB_PATH))
    conn.row_factory = sqlite3.Row
    _ensure_auction_cols(conn)
    cur = conn.cursor()

    now = datetime.now()
    # 2026-12-23 (Duet 回報 2-2):以前逐月呼叫 twse_scraper.fetch_twse_auction(民國年, 月),但證交所不理 year/month,
    #   每次都回「預設年」全年 → 同一年抓 N 次;1/1 後預設年一換,12 月底開標的結果就抓不到。
    #   改成按年抓 (fetch_twse_upcoming.fetch_year_raw 送 date=YYYY0101、檢查回傳年份):近 N 個月涵蓋到的年份都抓。
    #   twse_scraper.fetch_twse_auction 不動 — 它還給寫主 Excel 的 run_update.py 用。
    from fetch_twse_upcoming import fetch_year_raw
    from twse_scraper import TWSE_FIELDS
    years = sorted({now.year} | {(now.year * 12 + now.month - 1 - k) // 12 for k in range(args.months)})
    all_rows = []
    for yy in years:
        try:
            raw_rows = fetch_year_raw(yy, allow_empty=(yy >= now.year))
        except Exception as e:
            print(f'  TWSE {yy}: FETCH FAILED ({e}) — skip year')
            continue
        for row in raw_rows:
            row = list(row) + [''] * max(0, len(TWSE_FIELDS) - len(row))
            all_rows.append(dict(zip(TWSE_FIELDS, row)))
        print(f'  TWSE {yy}: {len(raw_rows)} 筆')

    print(f'\n總共 {len(all_rows)} 筆 TWSE 公告')

    updated = 0
    inserted = 0
    skipped = 0
    not_in_issued = 0
    no_result = 0
    ts = now.strftime('%Y-%m-%d %H:%M:%S')

    for raw in all_rows:
        cb = str(raw.get('sec_code', '')).strip()
        if not cb or len(cb) < 5:
            continue  # 非 CB (IPO/現增 等)
        clean = clean_twse_record(raw)
        wa = clean.get('weighted_avg')
        if not wa or wa == 0:
            no_result += 1
            continue  # 還沒開標

        min_award = clean.get('min_award')
        max_award = clean.get('max_award')
        actual = wa                                   # 得標加權平均價格 (weighted_avg/avg_award_pct/actual_price 同值)
        underwriting = clean.get('underwriting_price')  # TWSE 實際承銷價格 (公開申購價),另存
        # 也帶其他可用欄位 (給 INSERT 新案用)
        open_date = clean.get('open_date') or ''
        company = clean.get('company') or raw.get('sec_name', '')
        stock_code = (cb[:4]) if len(cb) >= 5 else ''  # CB code 前 4 碼 = 股票代號
        issue_amount = clean.get('issue_amount')
        auction_amount = clean.get('auction_amount')
        bid_date = clean.get('bid_end') or clean.get('bid_start') or ''
        listing_date = clean.get('listing_date') or clean.get('transfer_date') or ''   # clean 的欄名是 transfer_date (撥券日)
        lead_mgr = clean.get('lead_mgr') or ''
        total_award_amt = clean.get('total_award')
        auction_lots = clean.get('auction_lots')
        min_bid_pct = clean.get('min_bid_price')

        existing = cur.execute(
            'SELECT actual_price FROM auctions WHERE cb_code=?', (cb,)
        ).fetchone()

        if not existing:
            # 新案 → INSERT (剛開標但 auctions 表沒紀錄,例 47491 第一次開標)
            # 從 issued 取必要欄位補齊 (term/tcri/guarantee)
            iss = cur.execute(
                'SELECT term, tcri, fm_bid_start_date, fm_bid_end_date FROM issued WHERE cb_code=?', (cb,)
            ).fetchone()
            # 2026-12-23:按年抓後 --months 拉長會抓到前一年整年 → 只對近 60 天開標/撥券的建檔 (同 fetch_twse_upcoming)
            _recent = max(str(open_date or '')[:10], str(listing_date or '')[:10]) >= \
                (now - timedelta(days=60)).strftime('%Y-%m-%d')
            if not iss and _recent:
                # 2026-12-11 永擎一 77111:這裡只印 skip 印了四週 → 官方代號、issued 整列沒有就建檔再寫 auctions
                #   交換債 (sec_type 含「交換」) 不建 — 舊 EB 在 issued 都是 is_legacy (審查 12-11)
                import db as _dbm
                if '交換' not in str(raw.get('sec_type') or '') and \
                        _dbm.create_official_row(cur, cb, stock_code, open_date or bid_date or listing_date,
                                            company=company or None, source='TWSE 競拍結果',
                                            fields={'method': '競拍', 'listing_date': listing_date}):
                    iss = cur.execute('SELECT term, tcri, fm_bid_start_date, fm_bid_end_date FROM issued '
                                      'WHERE cb_code=?', (cb,)).fetchone()
            if not iss:
                not_in_issued += 1
                print(f'  ⚠ {cb} 在 TWSE 公告但 issued 表沒紀錄 — skip (沒自動建檔:交換債/代號格式不符,或同公司有沒掛牌的列)')
                continue
            cur.execute('''INSERT INTO auctions (
                cb_code, company, stock_code, auction_date, bid_date, listing_date,
                issue_amount, auction_amount, auction_lots, min_bid_pct,
                term, tcri, guarantee, lead_mgr, total_award_amt,
                actual_price, weighted_avg, avg_award_pct, underwriting_price,
                min_award_pct, max_award_pct,
                updated_at
            ) VALUES (?,?,?,?,?,?, ?,?,?,?, ?,?,?,?,?, ?,?,?,?, ?,?, ?)''',
                (cb, company, stock_code, open_date, bid_date, listing_date,
                 issue_amount, auction_amount, auction_lots, min_bid_pct,
                 iss['term'], iss['tcri'], clean.get('guarantee'), lead_mgr, total_award_amt,
                 actual, wa, wa, underwriting,
                 min_award, max_award,
                 ts))
            inserted += 1
            print(f'  + INSERT {cb} {company}: min={min_award} avg={actual} max={max_award} open={open_date}')
            continue

        if not args.force and existing['actual_price'] and existing['actual_price'] > 0:
            skipped += 1
            continue

        # weighted_avg / avg_award_pct / actual_price 三欄同值 = 得標加權平均價格。
        # (2026-10-02 前這裡刻意不寫 weighted_avg,因為那欄混了 Excel 轉換價;語意已修正,轉換價另存 conv_price)
        cur.execute('''UPDATE auctions SET
                       actual_price=?, weighted_avg=?, avg_award_pct=?, underwriting_price=?,
                       min_award_pct=?, max_award_pct=?,
                       updated_at=? WHERE cb_code=?''',
                    (actual, wa, wa, underwriting, min_award, max_award, ts, cb))
        updated += 1
        print(f'  ✓ UPDATE {cb} {raw.get("sec_name") or ""}: min={min_award} avg={actual} max={max_award}')

    conn.commit()
    conn.close()
    print(f'\n=== DONE ===')
    print(f'  新增 (INSERT): {inserted} 筆')
    print(f'  更新 (UPDATE): {updated} 筆')
    print(f'  跳過 (已有): {skipped} 筆')
    print(f'  尚未開標: {no_result} 筆')
    print(f'  TWSE 有但 issued 表無: {not_in_issued} 筆')


if __name__ == '__main__':
    main()
