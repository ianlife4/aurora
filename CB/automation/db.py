#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
SQLite 資料庫操作
Tables: issued（已發行1）, auctions（CB競拍結果）, stocks（個股）
"""
import re
import sqlite3
from pathlib import Path
from datetime import datetime, timedelta

DB_PATH = Path(__file__).parent / 'cb_data.db'


def get_conn():
    conn = sqlite3.connect(str(DB_PATH))
    conn.row_factory = sqlite3.Row
    return conn


def ensure_auction_cols(conn) -> list[str]:
    """auctions 表價格欄位語意修正 (2026-10-02) — 補兩個欄位,重跑安全,給所有自己開 sqlite3 連線的
    抓取器 (fetch_twse_upcoming / fetch_twse_auction_results) 在寫入前呼叫,雲端 aurora 那份 DB 也會自動補。

    欄位語意 (定案,之後別再混用):
      weighted_avg       得標加權平均價格(元)  = TWSE row[23] = 使用者 Excel 第 30 欄
      avg_award_pct      同 weighted_avg (歷史重複欄,保持同步)
      actual_price       同 weighted_avg (build_html avgWinPrice 讀這欄;舊版曾被 TWSE「實際承銷價格」蓋過)
      underwriting_price TWSE row[24] 實際承銷價格 (公開申購價,多數 = 得標均價,少數 = 100)
      conv_price         開標當時的轉換價 (使用者 Excel 第 14 欄「轉換價」;舊版 config 誤標成加權平均,
                         害 2019~2025 共 308 筆 weighted_avg 存的其實是轉換價)
    回傳本次新增的欄位名。"""
    existing = {row[1] for row in conn.execute('PRAGMA table_info(auctions)').fetchall()}
    added = []
    for col, typ in [('conv_price', 'REAL'), ('underwriting_price', 'REAL')]:
        if col not in existing:
            conn.execute(f'ALTER TABLE auctions ADD COLUMN {col} {typ}')
            added.append(col)
    if added:
        conn.commit()
    return added


def init_db():
    conn = get_conn()
    c = conn.cursor()

    c.executescript('''
    CREATE TABLE IF NOT EXISTS issued (
        cb_code      TEXT PRIMARY KEY,
        company      TEXT,
        tcri         TEXT,
        method       TEXT,
        amount       REAL,
        term         TEXT,
        underwriter  TEXT,
        issue_price  TEXT,
        conv_price   REAL,
        conv_value   TEXT,
        put_cond     TEXT,
        receipt_date TEXT,
        eff_date     TEXT,
        bid_period   TEXT,
        listing_date TEXT,
        capital      REAL,
        note         TEXT,
        stock_code   TEXT,
        updated_at   TEXT
    );

    CREATE TABLE IF NOT EXISTS auctions (
        cb_code         TEXT PRIMARY KEY,
        serial          INTEGER,
        auction_date    TEXT,
        company         TEXT,
        stock_code      TEXT,
        issue_amount    REAL,
        auction_amount  REAL,
        term            TEXT,
        guarantee       TEXT,
        tcri            TEXT,
        auction_lots    REAL,
        min_bid_pct     REAL,
        bid_date        TEXT,
        weighted_avg    REAL,
        min_award_pct   REAL,
        max_award_pct   REAL,
        avg_award_pct   REAL,
        listing_date    TEXT,
        lead_mgr        TEXT,
        total_award_amt REAL,
        total_valid     REAL,
        valid_lots      REAL,
        actual_price    REAL,
        close_price     REAL,
        theory_price    REAL,
        post_high       REAL,
        post_low        REAL,
        low_premium     REAL,
        high_premium    REAL,
        avg_premium     REAL,
        updated_at      TEXT
    );

    CREATE TABLE IF NOT EXISTS stocks (
        stock_code   TEXT PRIMARY KEY,
        company      TEXT,
        industry     TEXT,
        sub_industry TEXT,
        biz_desc     TEXT,
        capital      REAL,
        related      TEXT,
        stock_type   TEXT,
        ky           TEXT,
        updated_at   TEXT
    );

    CREATE TABLE IF NOT EXISTS meta (
        key   TEXT PRIMARY KEY,
        value TEXT
    );
    ''')

    # Migration: add new columns to auctions if they don't exist (for existing DBs)
    existing_cols = {row[1] for row in c.execute('PRAGMA table_info(auctions)').fetchall()}
    new_cols = [
        ('close_price',  'REAL'),
        ('theory_price', 'REAL'),
        ('post_high',    'REAL'),
        ('post_low',     'REAL'),
        ('low_premium',  'REAL'),
        ('high_premium', 'REAL'),
        ('avg_premium',  'REAL'),
        # 撥券上市那天的 CB 收盤價 + 與最低拍價的差距（潛在最低拍獲利率）
        ('listing_close',       'REAL'),
        ('listing_low_premium', 'REAL'),
        ('listing_market',      'TEXT'),  # 'TPEx' / 'TWSE' / '' (來源)
        # FinMind 二級市場資料 (TaiwanStockConvertibleBondDaily)
        ('fm_latest_date',     'TEXT'),     # 最新一筆有效成交日期 'YYYY-MM-DD'
        ('fm_latest_close',    'REAL'),     # 最新 CB 收盤價
        ('fm_latest_change',   'REAL'),     # 最新漲跌
        ('fm_latest_volume',   'REAL'),     # 最新成交張數
        ('fm_latest_turnover', 'REAL'),     # 最新成交金額
        ('fm_all_high',        'REAL'),     # 上市以來最高 close
        ('fm_all_low',         'REAL'),     # 上市以來最低 close
        ('fm_30d_high',        'REAL'),     # 近 30 個交易日最高
        ('fm_30d_low',         'REAL'),     # 近 30 個交易日最低
        ('fm_trade_days',      'INTEGER'),  # 上市以來有成交日數
        ('fm_updated_at',      'TEXT'),     # 抓取時間戳
    ]
    for col, typ in new_cols:
        if col not in existing_cols:
            c.execute(f'ALTER TABLE auctions ADD COLUMN {col} {typ}')
    ensure_auction_cols(conn)

    # Migration: issued 表加「撤回/廢止」標記
    issued_cols_check = {row[1] for row in c.execute('PRAGMA table_info(issued)').fetchall()}
    for col, typ in [('is_withdrawn', 'INTEGER'), ('withdrawn_note', 'TEXT')]:
        if col not in issued_cols_check:
            c.execute(f'ALTER TABLE issued ADD COLUMN {col} {typ}')

    # Migration: issued 表加「個股漲幅 + CB 首日溢價」分析欄位
    issued_cols = {row[1] for row in c.execute('PRAGMA table_info(issued)').fetchall()}
    issued_new_cols = [
        ('fm_eff_close',          'REAL'),     # eff_date 那天標的股 close
        ('fm_eff_close_date',     'TEXT'),     # 實際對應的交易日（eff_date 可能是假日）
        ('fm_listing_stk_close',  'REAL'),     # listing_date 那天標的股 close
        ('fm_listing_stk_date',   'TEXT'),     # 實際對應的交易日
        ('fm_stock_rally_pct',    'REAL'),     # (listing - eff) / eff × 100  —— 個股價差%
        # 從 bid_period 文字解析的詢圈/競拍實際時間 + 拉抬指標
        ('fm_bid_start_date',     'TEXT'),     # 詢圈/競拍期間開始 (從 bid_period 解析)
        ('fm_bid_end_date',       'TEXT'),     # 詢圈/競拍期間結束
        ('fm_pre_bid_rally_pct',  'REAL'),     # bid_start 前 30 天到 bid_start 個股漲幅 (拉抬指標)
        ('fm_cb_first_close',     'REAL'),     # CB 上市後第一筆有成交的 close
        ('fm_cb_first_date',      'TEXT'),     # CB 第一筆成交日（≠ listing_date 因為可能掛牌當天無成交）
        ('fm_cb_vs100',           'REAL'),     # fm_cb_first_close - 100
        ('fm_premium_updated_at', 'TEXT'),     # 抓取時間戳
        ('fm_stock_chart_json',   'TEXT'),     # 個股走勢 JSON: [{d:'YYYY-MM-DD', c:close, h:high, l:low}]
                                                # 範圍 [eff_date - 7d, listing_date + 7d]，給 sparkline 用
        # MOPS 重大訊息抓取的里程碑日期
        ('fm_board_decision_date', 'TEXT'),    # 董事會決議發行 CB 公告日 (從 MOPS)
        ('fm_account_setup_date',  'TEXT'),    # 簽訂存儲專戶/代收價款專戶 公告日 (從 MOPS)
        ('fm_mops_updated_at',     'TEXT'),    # MOPS 抓取時間
    ]
    for col, typ in issued_new_cols:
        if col not in issued_cols:
            c.execute(f'ALTER TABLE issued ADD COLUMN {col} {typ}')

    # Migration: issued 表加「公開說明書分析」欄位 (markdown 全文 + 時間戳)
    issued_cols = {row[1] for row in c.execute('PRAGMA table_info(issued)').fetchall()}
    for col, typ in [('analysis_md', 'TEXT'), ('analysis_updated_at', 'TEXT')]:
        if col not in issued_cols:
            c.execute(f'ALTER TABLE issued ADD COLUMN {col} {typ}')

    # Migration (2026-05-11): is_legacy 標記 → 保護手動補建的歷史 CB 不被
    # fetch_premium_rally.py 預設覆寫 (例如 80961 擎亞一 2006-2009 完整走勢)
    issued_cols = {row[1] for row in c.execute('PRAGMA table_info(issued)').fetchall()}
    if 'is_legacy' not in issued_cols:
        c.execute('ALTER TABLE issued ADD COLUMN is_legacy INTEGER DEFAULT 0')

    # Migration (2026-05-11): prospectus_filename → 指定 B021 公開說明書檔名
    # (一家公司可能有多版 B021,例如擎亞 8096 有 200606/201808/201809,需精確配對 cb_code)
    issued_cols = {row[1] for row in c.execute('PRAGMA table_info(issued)').fetchall()}
    if 'prospectus_filename' not in issued_cols:
        c.execute('ALTER TABLE issued ADD COLUMN prospectus_filename TEXT')

    # Migration (2026-05-20): 狀態更新追蹤 → scan_cb_disclosures 偵測到新里程碑/轉換價時設,
    # HTML「已發行」列表把近 7 天有更新的浮到頂端 + 🆕 badge 顯示 note
    issued_cols = {row[1] for row in c.execute('PRAGMA table_info(issued)').fetchall()}
    for col, typ in [('last_status_update', 'TEXT'), ('last_status_note', 'TEXT')]:
        if col not in issued_cols:
            c.execute(f'ALTER TABLE issued ADD COLUMN {col} {typ}')

    # Migration (2026-07-30): 發債動機分類 → 清單篩選「只看純擴產型」+ 未來做分類績效統計
    #   motive_type   純擴產備料型 / 純還債型 / 財務體質修復型 / 併購型 / 混合型 / PDF未揭露用途
    #   repay_pct     資金用途中「償還借款」占比 (%)
    #   expand_pct    資金用途中「購料/營運/設備」占比 (%)
    #   repay_rate_lo 擬償還借款的最低利率 (%) — 🔴 關鍵:同樣是「純還債」,還 4.3% 高息是真省錢,
    #                 還 0.93% 土銀貸款省不了多少,真正目的多半是美化負債比/騰銀行額度
    #   motive_note   判定理由一句話
    issued_cols = {row[1] for row in c.execute('PRAGMA table_info(issued)').fetchall()}
    for col, typ in [('motive_type', 'TEXT'), ('repay_pct', 'REAL'), ('expand_pct', 'REAL'),
                     ('repay_rate_lo', 'REAL'), ('motive_note', 'TEXT')]:
        if col not in issued_cols:
            c.execute(f'ALTER TABLE issued ADD COLUMN {col} {typ}')

    # Migration (2026-08-03): 公開說明書「可下載與否」快取 → 儀表板「待下載說明書」清單用。
    #   用戶要能看出「哪些是我還沒抓、而且 TWSE 真的有得抓」,而不是點了才發現 TWSE 還沒上稿。
    #   prospectus_avail       doc.twse 上這檔 CB 最適用的說明書檔名 (NULL = TWSE 尚未上稿)
    #   prospectus_avail_date  該檔上傳日期 (民國)
    #   prospectus_avail_note  說明書 note (如「CB3定價版」)
    #   prospectus_checked_at  最後檢查時間 (避免每次 build 都打 doc.twse)
    issued_cols = {row[1] for row in c.execute('PRAGMA table_info(issued)').fetchall()}
    for col, typ in [('prospectus_avail', 'TEXT'), ('prospectus_avail_date', 'TEXT'),
                     ('prospectus_avail_note', 'TEXT'), ('prospectus_checked_at', 'TEXT')]:
        if col not in issued_cols:
            c.execute(f'ALTER TABLE issued ADD COLUMN {col} {typ}')

    # Migration (2026-11-15): analysis_conv_price = 產生這份說明書分析時,prompt 裡給的 DB 轉換價。
    #   分析只做一次;轉換價後來被更正 (聯亞一 1665→1757.9) 時,報告裡還寫著「DB 定案 1,665」。
    #   記下當時用的值,check_prospectus_freshness 發現跟現值不同 (且現值已是權威來源確認的) 就重跑。
    issued_cols = {row[1] for row in c.execute('PRAGMA table_info(issued)').fetchall()}
    if 'analysis_conv_price' not in issued_cols:
        c.execute('ALTER TABLE issued ADD COLUMN analysis_conv_price REAL')

    conn.commit()
    conn.close()


# ── issued ────────────────────────────────────────────────────────────────────

_VALID_TERMS = {'1Y','2Y','3Y','4Y','5Y','6Y','7Y','2.5Y','3.5Y'}
_VALID_METHODS = {'詢圈','競拍'}

def _sanitize_value(db_col: str, v):
    """回傳清理後的值，若 v 對該欄位無效則回傳 None (不寫)。"""
    import re as _re
    if v is None:
        return None
    s = str(v).strip()
    if not s or s in ('nan','NaT','None','-','—','未公告','未定','待定'):
        return None
    if db_col == 'tcri':
        # 'TCRI5' / 'twAA+' OK; '5'/'6' → 'TCRI5'/'TCRI6'; 其他全部拒絕
        if _re.match(r'^TCRI[1-9]$', s) or _re.match(r'^tw[A-Za-z+\-]+$', s):
            return s
        if _re.match(r'^[1-9]$', s):
            return f'TCRI{s}'
        return None  # 拒絕「第一銀行」、「4Y」、日期等
    if db_col == 'method':
        if s in _VALID_METHODS:
            return s
        if '競拍' in s: return '競拍'
        if '詢圈' in s or '詢價' in s: return '詢圈'
        return None
    if db_col == 'term':
        if s in _VALID_TERMS:
            return s
        # 嘗試標準化：'3' → '3Y'
        if _re.match(r'^[1-7]$', s):
            return f'{s}Y'
        if _re.match(r'^\d+\.?\d*$', s):
            try:
                f = float(s)
                if 1 <= f <= 7:
                    return f'{int(f)}Y' if f == int(f) else f'{f}Y'
            except ValueError: pass
        return None  # 拒絕 '133Y', '1145Y', '未定' 等
    if db_col in ('eff_date', 'receipt_date', 'listing_date'):
        # 必須是有效日期格式 YYYY-MM-DD 或 'YYYY-MM-DD HH:MM:SS' 或包含「未定」
        # 自動把 / 轉成 - (避免字串比較 bug: '2024/07/12' > '2024-08-16')
        if s == '未定':
            return s
        if _re.match(r'^\d{4}[-/]\d{1,2}[-/]\d{1,2}', s):
            return s.replace('/', '-')  # 標準化為 ISO
        return None  # 拒絕 '-', '—' 等
    return v


def upsert_issued(records: list[dict]) -> int:
    """新增或更新已發行 CB，回傳新增筆數。
    對現有列：只填空欄位（如後來 conv_price 才公告），不覆寫已填的內容。
    新增 sanity filter：不寫入髒資料 (異常 tcri/method/term/eff_date)。"""
    conn = get_conn()
    c = conn.cursor()
    added = 0
    updated = 0
    now = datetime.now().strftime('%Y-%m-%d %H:%M:%S')

    # 名稱對映：dict key → DB column
    field_map = {
        'company':      'company',
        'tcri':         'tcri',
        'method':       'method',
        'amount':       'amount',
        'term':         'term',
        'underwriter':  'underwriter',
        'issue_price_raw': 'issue_price',
        'issue_price':  'issue_price',
        'conv_price':   'conv_price',
        'conv_value':   'conv_value',
        'premium_rate': 'conv_value',
        'put_cond':     'put_cond',
        'receipt_date': 'receipt_date',
        'eff_date':     'eff_date',
        'bid_period':   'bid_period',
        'listing_date': 'listing_date',
        'capital':      'capital',
        'note':         'note',
        'stock_code':   'stock_code',
        'is_withdrawn': 'is_withdrawn',     # 撤回標記（一旦標就跟著保留）
        'withdrawn_note': 'withdrawn_note', # 撤回原因
    }

    for r in records:
        code = str(r.get('cb_code', '')).strip()
        if not code:
            continue
        existing = c.execute('SELECT * FROM issued WHERE cb_code=?', (code,)).fetchone()
        if existing:
            # merge: 對每個欄位，若 DB 為 NULL/空字串/0 而新資料有值，就填進去
            ex = dict(existing)
            # 2026-12-07:券商檔還列著「已撤回」的舊案 (統一證到 12 月仍列 2023 撤回的聯德五 49125),DB 這列卻已是
            #   新案 (revive_withdrawn_code 撤回後重新決議 / retire_reused_code 代號重用,note 有標記) → 整筆不併,
            #   否則新案的空欄會被補回舊案的生效日、承銷商、評等。(不能用 is_withdrawn=0 判斷:899 列本來就寫 0)
            if r.get('is_withdrawn') and is_revived_row(ex.get('note')):
                continue
            sets, vals = [], []
            for src_key, db_col in field_map.items():
                if src_key not in r:
                    continue
                new_v = r[src_key]
                if new_v is None or (isinstance(new_v, str) and not new_v.strip()):
                    continue
                # Sanity filter：拒絕髒資料寫入 DB
                clean_v = _sanitize_value(db_col, new_v)
                if clean_v is None:
                    continue
                new_v = clean_v
                old_v = ex.get(db_col)
                old_str = str(old_v).strip() if old_v is not None else ''
                # 只當舊值是空才覆蓋（含「未定/未公告/-/待定」這類佔位字串）
                is_empty = (old_v is None
                            or (isinstance(old_v, str) and not old_v.strip())
                            or old_str in ('未定', '未公告', '-', '待定', 'nan', 'NaT', 'None')
                            or (isinstance(old_v, (int, float)) and old_v == 0 and db_col in ('conv_price','amount','capital')))
                if is_empty:
                    sets.append(f'{db_col}=?')
                    vals.append(new_v)
            if sets:
                sets.append('updated_at=?')
                vals.append(now)
                vals.append(code)
                c.execute(f'UPDATE issued SET {", ".join(sets)} WHERE cb_code=?', vals)
                updated += 1
            continue
        # INSERT 時也用 sanitize (拒絕髒資料)
        def _v(src_key, db_col):
            raw = r.get(src_key)
            if raw is None or (isinstance(raw, str) and not raw.strip()):
                return ''
            cleaned = _sanitize_value(db_col, raw)
            return cleaned if cleaned is not None else ''
        c.execute('''
            INSERT INTO issued
              (cb_code, company, tcri, method, amount, term, underwriter,
               issue_price, conv_price, conv_value, put_cond,
               receipt_date, eff_date, bid_period, listing_date,
               capital, note, stock_code, updated_at)
            VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)
        ''', (
            code,
            r.get('company', ''),
            _v('tcri', 'tcri'),
            _v('method', 'method'),
            r.get('amount'),
            _v('term', 'term'),
            r.get('underwriter', ''),
            r.get('issue_price_raw') or r.get('issue_price', ''),
            r.get('conv_price'),
            r.get('conv_value') or r.get('premium_rate', ''),
            r.get('put_cond', ''),
            _v('receipt_date', 'receipt_date'),
            _v('eff_date', 'eff_date'),
            r.get('bid_period', ''),
            _v('listing_date', 'listing_date'),
            r.get('capital'),
            r.get('note', ''),
            r.get('stock_code', ''),
            now,
        ))
        added += 1

    conn.commit()
    # 跑 logical sanity sweep: mail 帶錯的 eff_date 自動清掉
    cleaned = _cleanup_invalid_dates(c)
    conn.commit()
    conn.close()
    if updated:
        print(f'  upsert_issued: 補齊 {updated} 筆既有列的空欄位')
    if cleaned:
        print(f'  upsert_issued: 邏輯清理 {cleaned} 筆 (eff > listing 等)')
    return added


# ── CB 代號重用 ─────────────────────────────────────────────────────────────
# 🔴 2026-10-05 光譜三 53813:5381 合正科技改名光譜電工,2026-08-14 決議「國內第三次有擔保 CB」,
#    券商/櫃買照樣給 53813 —— 可是 53813 是 2008 年的「合正三」(2011 到期),DB 裡早就有那列 (legacy)。
#    結果新案的董事會/生效/送件被「補」進 2008 那列:掛牌日 2008-07-01、首日 102、2008 股價圖、
#    is_legacy=1 (所以所有在途清單、疊圖、rally 都把光譜三排除)、發行額停在舊債的 3 億 (新案 5 億),
#    而且 _cleanup_invalid_dates 的「eff > listing 清 eff」遲早會把新案的生效日清掉。
#    台灣 CB 代號 = 股票代號 + 第 N 次,同公司「第 N 次無擔保 / 有擔保」或改名後重新起算都可能撞號,
#    櫃買會把早已到期的舊號再發出去 (先例:140201 遠東新E1永 撞 2011 舊債)。
#    規則:舊列已掛牌,而新事件日 (董事會/送件/生效/投標) 比它掛牌日晚 REUSE_GAP_DAYS 以上 → 不是同一檔。
#    處置:整列 + 競拍結果封存到 issued_reused_archive,舊債專屬欄位清空、is_legacy=0,讓新案資料填進來。
#    ⚠ 2026-10-05 當晚更正:光譜三其實是「第N次」推代號推錯 (正確應是 53814),不是重發 → 見下方 resolve_new_cb_code。
#      retire_reused_code 現在【只】給 adopt_official_code 用 (官方代號確定被舊債占著時),推導來的代號一律不封存舊債。
REUSE_GAP_DAYS = 365
_REUSE_KEEP = {'cb_code', 'stock_code', 'capital'}       # 公司層級,跟哪一檔債無關


def _iso10(v):
    s = str(v or '').strip()[:10]
    return s if len(s) == 10 and s[4] == '-' and s[7] == '-' else None


def reconcile_listing_dates(cx, max_gap_days=7, since='2023-01-01'):
    """掛牌日以 CB 首日成交 (fm_cb_first_date) 回校。回修正筆數。

    為什麼 (2026-10-26 颱風稽核):官方改期 (颱風順延撥券、公會另核改期) 的新掛牌日,各來源
    (TWSE 即將開標 / 統一證 / 公會 / FinMind) 都「只填空值」,DB 永遠留第一次看到的舊日期 —
    颱風前後 37 案有 14 案掛牌日≠首日 (安國一 07-21 vs 實際 07-22、萬旭三 07-17 vs 07-20)。
    已經有首日成交就以它為準:首日比 DB【早】→ DB 一定錯 (不可能掛牌前就成交);
    首日比 DB【晚 ≤7 天】→ 多半是順延 (CB 首日幾乎都有成交,「首日零成交」極罕見,接受這個誤差)。
    差超過 7 天不動 (可能是 FinMind 起始日,不是掛牌)。每筆寫 last_status_note「掛牌 10-29→10-30 (首日成交回校)」。
    """
    from datetime import date as _date, datetime as _dt
    cols = {r[1] for r in cx.execute('PRAGMA table_info(issued)')}
    if 'fm_cb_first_date' not in cols:
        return 0
    rows = cx.execute('''SELECT cb_code, listing_date, fm_cb_first_date FROM issued
        WHERE fm_cb_first_date IS NOT NULL AND fm_cb_first_date != ''
          AND listing_date IS NOT NULL AND listing_date != '' AND listing_date != '未定'
          AND substr(listing_date,1,10) >= ?
          AND substr(listing_date,1,10) != substr(fm_cb_first_date,1,10)''', (since,)).fetchall()
    now = _dt.now().strftime('%Y-%m-%d %H:%M:%S')
    n = 0
    for cb, ld, fd in rows:
        a, b = _iso10(ld), _iso10(fd)
        if not a or not b:
            continue
        gap = (_date.fromisoformat(b) - _date.fromisoformat(a)).days
        if gap > max_gap_days:
            continue
        cx.execute('''UPDATE issued SET listing_date=?, last_status_update=?, last_status_note=?, updated_at=?
                      WHERE cb_code=?''',
                   (b + ' 00:00:00', now, f'掛牌 {a[5:]}→{b[5:]} (首日成交回校)', now, cb))
        n += 1
    return n


def reused_code_old_listing(cx, cb, new_date):
    """舊列已掛牌、新事件日比掛牌日晚 REUSE_GAP_DAYS 以上 → 回舊掛牌日 (代號被重用);否則 None。"""
    nd = _iso10(new_date)
    if not nd:
        return None
    row = cx.execute('SELECT listing_date, fm_cb_first_date FROM issued WHERE cb_code=?', (cb,)).fetchone()
    if not row:
        return None
    olds = [d for d in (_iso10(row[0]), _iso10(row[1])) if d]
    if not olds:
        return None
    old = min(olds)
    try:
        gap = (datetime.strptime(nd, '%Y-%m-%d') - datetime.strptime(old, '%Y-%m-%d')).days
    except ValueError:
        return None
    return old if gap >= REUSE_GAP_DAYS else None


def _stock_short_name(cx, stock):
    try:
        r = cx.execute('SELECT company FROM stocks WHERE stock_code=?', (stock,)).fetchone()
        return (r[0] or '').strip() if r else ''
    except sqlite3.Error:
        return ''


def retire_reused_code(cx, cb, new_date, source='', new_company=None):
    """偵測到代號重用就把舊債封存、清出一列給新案。回 True = 有封存。
    cx 可以是 connection 或 cursor;不 commit,交給呼叫端。"""
    old_ld = reused_code_old_listing(cx, cb, new_date)
    if not old_ld:
        return False
    import json
    cols = [r[1] for r in cx.execute('PRAGMA table_info(issued)').fetchall()]
    row = cx.execute('SELECT * FROM issued WHERE cb_code=?', (cb,)).fetchone()
    old = dict(zip(cols, row))
    acols = [r[1] for r in cx.execute('PRAGMA table_info(auctions)').fetchall()]
    arow = cx.execute('SELECT * FROM auctions WHERE cb_code=?', (cb,)).fetchone()
    now = datetime.now().strftime('%Y-%m-%d %H:%M:%S')
    cx.execute('''CREATE TABLE IF NOT EXISTS issued_reused_archive (
        cb_code TEXT, archived_at TEXT, old_name TEXT, old_listing_date TEXT, new_event_date TEXT,
        source TEXT, issued_json TEXT, auction_json TEXT)''')
    cx.execute('INSERT INTO issued_reused_archive VALUES (?,?,?,?,?,?,?,?)',
               (cb, now, old.get('company'), old_ld, _iso10(new_date), source,
                json.dumps(old, ensure_ascii=False),
                json.dumps(dict(zip(acols, arow)), ensure_ascii=False) if arow else None))
    if arow:
        cx.execute('DELETE FROM auctions WHERE cb_code=?', (cb,))   # 不刪的話新案開標結果會被 COALESCE 擋在舊值外
    if not new_company:
        base = _stock_short_name(cx, old.get('stock_code'))
        n = int(cb[-2:]) if len(cb) == 6 else (int(cb[-1]) if cb[-1:].isdigit() else 0)
        zh = '〇一二三四五六七八九十'
        new_company = (base + (zh[n] if 0 < n <= 10 else str(n))) if base else None
    # 日期欄若比舊債掛牌日晚一年以上,一定是新案的 → 留著 (封存晚觸發時才不會把新案已有的董事會/生效日一起清掉)
    def _newer(v):
        d = _iso10(v)
        return bool(d) and (datetime.strptime(d, '%Y-%m-%d') - datetime.strptime(old_ld, '%Y-%m-%d')).days >= REUSE_GAP_DAYS
    keep_new = {c for c in ('fm_board_decision_date', 'eff_date', 'fm_bid_start_date', 'fm_bid_end_date',
                            'fm_account_setup_date', 'fm_conv_price_set_date', 'fm_conv_price_anchor_date',
                            'fm_mops_updated_at') if c in cols and _newer(old.get(c))}
    sets = [f'{c}=NULL' for c in cols if c not in _REUSE_KEEP and c not in keep_new]
    cx.execute(f'UPDATE issued SET {", ".join(sets)} WHERE cb_code=?', (cb,))
    cx.execute('''UPDATE issued SET company=?, is_legacy=0, is_withdrawn=0, note=?, updated_at=?,
                  last_status_update=?, last_status_note=? WHERE cb_code=?''',
               (new_company or '', f'代號重用:{old_ld[:4]} 舊債「{old.get("company")}」已封存到 issued_reused_archive ({now[:10]})',
                now, now, f'🆕 新案 (代號 {cb} 重用,舊債 {old.get("company")} {old_ld[:4]} 已封存)', cb))
    # 舊債的走勢圖檔 (modal 懶載 charts/{cb}.json) 也要拿掉,不然新案在產生自己的圖之前會顯示舊圖
    try:
        f = Path(__file__).parent.parent / 'charts' / f'{cb}.json'
        if f.exists():
            f.unlink()
    except OSError:
        pass
    print(f'  🔁 代號重用 {cb}:舊債「{old.get("company")}」({old_ld} 掛牌) 已封存,新案 {new_company} 用這個代號 [{source}]')
    return True


# ── 推代號撞號 (2026-10-05 更正上面的判斷) ─────────────────────────────────────
# 🔴 光譜三 53813 其實【不是】櫃買重發舊號,是「第N次」推代號推錯:
#    櫃買 CB 代號末碼 = 這家公司【累計第幾檔國內 CB】,不分有擔保/無擔保。MOPS 原文 (5381 合正):
#      53811 = 國內第一次無擔保 (94/10/05 公告寫「第一次無擔保(53811)及第一次有擔保(53812)」)
#      53812 = 國內第一次有擔保
#      53813 = 國內第二次有擔保 (97/11/28「第二次有擔保…簡稱:合正三,代碼:53813」)
#    → 2026「國內第三次有擔保」是第 4 檔,依例 53814 光譜四;券商檔和 derive_codes 都用「股票+N」推成 53813。
#    有/無擔保混著發的公司,「第N次」推代號一定撞到自己更早的舊債 → 舊債不該被封存,該改用正確的號。
#    規則:推出來的代號 (a) 在 DB 是早就掛牌的舊債,或 (b) DB 沒有但歷史上被用過 (cb168 全歷史 2322 檔,
#    含 FinMind 沒有的 2005 前下櫃舊債) → 撞號 → 改指同公司在途案;沒有在途案就用下一個流水號。
#    真正的代號以櫃買/TWSE 公告為準:fetch_twse_upcoming 拿到官方代號時呼叫 adopt_official_code 對正。
_CB168_JSON = Path(r'C:\Users\J.Chun\Desktop\02_機器人與工具\cb-history\data\cb_data.json')
_hist_cache = None


def _hist_codes():
    """全歷史 CB 代號集合 (cb168 鏡像;雲端 GHA 沒這個檔就回空集合,只靠 DB)。"""
    global _hist_cache
    if _hist_cache is None:
        s = set()
        try:
            import json
            for it in json.loads(_CB168_JSON.read_text(encoding='utf-8')).get('items', []):
                c = str(it.get('代號') or '').strip()
                if c.isdigit():
                    s.add(c)
        except Exception:
            pass
        _hist_cache = s
    return _hist_cache


def _seq_of(cb, stock):
    t = str(cb)[len(stock):] if str(cb).startswith(stock) else ''
    return int(t) if t.isdigit() and len(t) in (1, 2) else None


def next_cb_code(cx, stock):
    """這家公司下一個 CB 流水號 (DB + 封存 + cb168 歷史的最大號 + 1)。"""
    codes = {r[0] for r in cx.execute('SELECT cb_code FROM issued WHERE stock_code=?', (stock,))}
    try:
        codes |= {r[0] for r in cx.execute('SELECT cb_code FROM issued_reused_archive WHERE cb_code LIKE ?', (stock + '%',))}
    except sqlite3.Error:
        pass
    codes |= {c for c in _hist_codes() if c.startswith(stock)}
    n = max([s for s in (_seq_of(c, stock) for c in codes) if s is not None] or [0]) + 1
    return f'{stock}{n}' if n < 10 else f'{stock}{n:02d}'


def _inflight_rows_near(cx, stock, ev, exclude=None):
    """同公司、還沒掛牌、董事會/生效/送件日在 ev 前後一年內的列。"""
    out = []
    for cb, bd, ef, rc in cx.execute('''SELECT cb_code, fm_board_decision_date, eff_date, receipt_date FROM issued
            WHERE stock_code=? AND COALESCE(is_withdrawn,0)=0
              AND (listing_date IS NULL OR listing_date='' OR listing_date='未定' OR substr(listing_date,1,10) >= ?)''',
                                     (stock, ev)).fetchall():
        if cb == exclude:
            continue
        for d in (_iso10(bd), _iso10(ef), _iso10(rc)):
            if d and abs((datetime.strptime(d, '%Y-%m-%d') - datetime.strptime(ev, '%Y-%m-%d')).days) <= REUSE_GAP_DAYS:
                out.append(cb)
                break
    return out


def resolve_new_cb_code(cx, stock, derived, event_date, source=''):
    """新案訊息 (MOPS 董事會/專戶/訂價、券商檔) 推出的代號若撞到別的舊債,改成正確的代號。沒撞就原樣回傳。"""
    ev = _iso10(event_date)
    if not (derived and stock and ev):
        return derived
    in_db = cx.execute('SELECT 1 FROM issued WHERE cb_code=?', (derived,)).fetchone()
    collide = bool(reused_code_old_listing(cx, derived, ev)) if in_db else (derived in _hist_codes())
    if not collide:
        return derived
    cand = _inflight_rows_near(cx, stock, ev, exclude=derived)
    if cand:
        if len(cand) > 1:
            print(f'  ⚠ {derived} 撞號,同公司在途案不只一檔 {cand},取最大號 [{source}]')
        got = sorted(cand)[-1]
    else:
        got = next_cb_code(cx, stock)
    print(f'  🔀 {derived} 撞到舊債 (代號依「第N次」推會撞;櫃買代號=累計第幾檔) → 用 {got} [{source}]')
    return got


# ── 已撤回的列又看到董事會決議 (2026-12-07 聯德控股五KY 49125) ─────────────────────────────
# 🔴 公司撤回第N次後重新決議,新案還是叫「第N次」(撤回那次沒發出來,櫃買代號末碼=累計第幾檔 → 同一個代號)。
#    49125:2023「第五次」(4 億/富邦證/生效 2023-08-29) 自行撤回 → is_withdrawn=1;115/11/11 董事會決議「境內第五次」
#    (5 億/凱基證/詢圈)。scan 只把新董事會日填進舊列,旗標沒清、2023 屬性也沒換 → twsa、board_attrs、在途清單、
#    儀表板全把它當撤回案跳過,新案三週沒人看到。ECB 誤收的列 (board_attrs 標 is_withdrawn=1) 之後出現同序號
#    國內公告是同一件事。
#    判斷只看日期:新決議日比舊案【每個】日期都晚 REVIVE_GAP_DAYS 以上 (ECB 誤收列不設間隔) 才算重新決議;
#    舊案有日期在它之後/同天 = 舊案自己的董事會公告 → 不動。分不出來的印出來給人看,不動資料。
REVIVE_GAP_DAYS = 60
REVIVE_MARK = '撤回後重新決議'
_ATTEMPT_DATE_COLS = ('fm_board_decision_date', 'receipt_date', 'eff_date', 'fm_bid_start_date', 'fm_bid_end_date',
                      'fm_account_setup_date', 'fm_conv_price_set_date', 'fm_eff_close_date',
                      'listing_date', 'fm_cb_first_date')
_DATE_COMPANIONS = {'fm_conv_price_set_date': ('conv_price',), 'fm_cb_first_date': ('fm_cb_first_close', 'fm_cb_vs100'),
                    'fm_eff_close_date': ('fm_eff_close',), 'fm_bid_start_date': ('bid_period',),
                    'listing_date': ('fm_listing_stk_close', 'fm_listing_stk_date')}


def is_revived_row(note):
    """這列的舊案已被換掉 (撤回後重新決議 / 代號重用封存) → 券商檔裡標「撤回」的那列是舊案的,不能拿來補這列。"""
    n = str(note or '')
    return REVIVE_MARK in n or '代號重用' in n


WITHDRAWN_PENDING = Path(__file__).parent / 'logs' / 'withdrawn_pending.json'


def note_withdrawn_pending(cb, event_date, why, source):
    """撤回列看到新案跡象、程式判不準 (withdrawn_redecision=unsure、TWSE 在排、券商檔有掛牌/生效) → 記進
    logs/withdrawn_pending.json,audit C8 讀來發 TG (審查 12-07:以前只印進 log 沒人看)。寫檔失敗不影響呼叫端。"""
    import json
    import os
    try:
        try:
            d = json.loads(WITHDRAWN_PENDING.read_text(encoding='utf-8'))
        except (FileNotFoundError, ValueError):
            d = {}
        now = datetime.now().strftime('%Y-%m-%d %H:%M')
        cut = (datetime.now() - timedelta(days=60)).strftime('%Y-%m-%d')
        d = {k: v for k, v in d.items() if isinstance(v, dict) and str(v.get('last_seen', ''))[:10] >= cut}
        e = d.get(str(cb)) or {'first_seen': now}
        e.update({'event_date': _iso10(event_date) or str(event_date or ''), 'why': str(why)[:200],
                  'source': str(source)[:80], 'last_seen': now})
        d[str(cb)] = e
        WITHDRAWN_PENDING.parent.mkdir(exist_ok=True)
        tmp = WITHDRAWN_PENDING.with_suffix('.tmp')
        tmp.write_text(json.dumps(d, ensure_ascii=False, indent=1), encoding='utf-8')
        os.replace(tmp, WITHDRAWN_PENDING)
    except Exception as e:
        print(f'  [WARN] withdrawn_pending.json 寫入失敗: {e}')


def withdrawn_redecision(cx, cb, board_date):
    """已撤回的列看到一則董事會決議 → 回 (判斷, 說明)。判斷:
         None     不是已撤回列 (照一般流程);
         'revive' 撤回後重新決議 → 呼叫 revive_withdrawn_code;
         'same'   是舊案自己的董事會公告 → 不動;
         'unsure' 分不出來 (重複代號列、舊列沒日期、間隔太短、舊列已掛牌) → 不動,說明印出來給人看。
    任何例外 (例如 DB 裡有 2026-02-30 這種日期) 都回 unsure,不讓 scan/rescan 整輪中斷 (審查 12-07)。"""
    try:
        return _withdrawn_redecision(cx, cb, board_date)
    except Exception as e:
        return 'unsure', f'判斷時出錯 ({type(e).__name__}: {str(e)[:60]})'


def _withdrawn_redecision(cx, cb, board_date):
    bd = _iso10(board_date)
    cols = {r[1] for r in cx.execute('PRAGMA table_info(issued)').fetchall()}
    sel = [c for c in _ATTEMPT_DATE_COLS if c in cols]
    row = cx.execute(f'SELECT is_withdrawn, withdrawn_note, {", ".join(sel)} FROM issued WHERE cb_code=?',
                     (cb,)).fetchone()
    if not row or not bd:
        return None, ''
    try:
        if int(row[0] or 0) != 1:
            return None, ''
    except (TypeError, ValueError):
        return None, ''
    wnote = str(row[1] or '')
    if '重複' in wnote:
        return 'unsure', f'這列是重複代號 ({wnote[:30]})'
    dates = {c: _iso10(v) for c, v in zip(sel, row[2:]) if _iso10(v)}
    ecb = '海外' in wnote or 'ECB' in wnote
    # 舊版 scan 已經把這次的董事會日填進舊列 (49125 就是) → 那個日期不算舊案的
    others = {c: d for c, d in dates.items() if not (c == 'fm_board_decision_date' and d == bd)}
    before = {c: d for c, d in others.items() if d < bd}           # 比這次決議早 = 舊案的
    after = sorted(d for d in others.values() if d >= bd)          # 同天/之後 = 這次決議那一案的 (或舊案自己的後續)
    if not before:
        if after:
            return 'same', f'舊案有 {after[-1]} 在這次決議之後/同天'
        if dates.get('fm_board_decision_date') == bd:
            if ecb:
                return 'same', '海外CB誤收列,這就是它的公告日'
            # 舊版 scan 填進來的、還是舊案自己的?分不出來 → 交給人 (audit C8 會報)
            return 'unsure', '舊列只剩這個董事會日,分不出是舊案還是新決議'
        return 'unsure', '舊列沒有任何日期可比'
    for c in ('listing_date', 'fm_cb_first_date'):
        if c in before:
            return 'unsure', f'舊列已掛牌/有首日成交 ({before[c]}),不是單純撤回案'
    last = max(before.values())
    gap = (datetime.strptime(bd, '%Y-%m-%d') - datetime.strptime(last, '%Y-%m-%d')).days
    if not ecb and gap < REVIVE_GAP_DAYS:
        return 'unsure', f'舊案最後日期 {last} 只早 {gap} 天,可能是同一案改決議'
    # 舊案日期都早 REVIVE_GAP_DAYS 以上。同時有晚於/同於這次決議的日期 = 新案的專戶/送件/投標日在 revive 之前就被
    #   寫進這列 (scan 判 unsure 那幾天、TWSE 同步、券商檔回填) → 照樣是重新決議,revive 會保留這些新日期 (審查 12-07)
    why = f'舊案是海外CB誤收 ({last})' if ecb else f'舊案最後日期 {last},早 {gap} 天'
    return 'revive', why + (f';新案日期 {after[0]}~{after[-1]} 已先寫進來' if after else '')


def revive_withdrawn_code(cx, cb, board_date, source=''):
    """撤回後重新決議:舊案整列 (＋競拍結果) 封存到 issued_reused_archive,舊案欄位清空 (公司/股票/股本留著;
    比新決議日晚或同天的日期欄是新案已經進來的,也留著),清撤回旗標 (寫 0 不是 NULL:upsert_issued 只填空欄,
    券商檔還列著的舊撤回列才不會把旗標/舊值補回來),寫上新董事會日;舊案摘要記在 note。
    呼叫端先用 withdrawn_redecision 判斷。寫入包在 SAVEPOINT 裡:失敗只退這檔並 raise;呼叫端已在交易中就不 commit,
    沒開交易時 RELEASE 等於 commit。不是撤回列回 None,否則回 note。"""
    import json
    bd = _iso10(board_date)
    cols = [r[1] for r in cx.execute('PRAGMA table_info(issued)').fetchall()]
    row = cx.execute('SELECT * FROM issued WHERE cb_code=?', (cb,)).fetchone()
    if not row or not bd:
        return None
    old = dict(zip(cols, row))
    if str(old.get('is_withdrawn') or '0').strip() != '1':
        return None              # 已經不是撤回列 (手動 rescan --fix 跟 pulse 同時跑時別再封存一次、清掉剛補的屬性)
    acols = [r[1] for r in cx.execute('PRAGMA table_info(auctions)').fetchall()]
    arow = cx.execute('SELECT * FROM auctions WHERE cb_code=?', (cb,)).fetchone()
    if arow:
        _a = dict(zip(acols, arow))
        if (_iso10(_a.get('auction_date')) or _iso10(_a.get('bid_date')) or '') >= bd:
            arow = None          # 開標結果是新案的 (晚於這次決議) → 留著、不封存 (審查 12-07)
    # SAVEPOINT:中途出錯只退這一檔自己的寫入 (scan 整輪最後才 commit,呼叫端用 rollback 會連前面別檔的更新一起丟)
    cx.execute('SAVEPOINT revive_wd')
    try:
        note = _revive_writes(cx, cb, bd, cols, old, acols, arow, source)
    except Exception:
        cx.execute('ROLLBACK TO revive_wd')
        cx.execute('RELEASE revive_wd')
        raise
    cx.execute('RELEASE revive_wd')
    # 舊案的走勢圖檔 (modal 懶載 charts/{cb}.json):同 retire_reused_code,publish_cb 會順手刪線上那份
    try:
        f = Path(__file__).parent.parent / 'charts' / f'{cb}.json'
        if f.exists():
            f.unlink()
    except OSError:
        pass
    return note


def _revive_writes(cx, cb, bd, cols, old, acols, arow, source):
    """revive_withdrawn_code 的寫入部分 (在 SAVEPOINT 裡跑)。回 note。"""
    import json
    now = datetime.now().strftime('%Y-%m-%d %H:%M:%S')
    old_dates = sorted(d for d in (_iso10(old.get(c)) for c in _ATTEMPT_DATE_COLS if c in cols) if d and d < bd)
    old_last = old_dates[-1] if old_dates else None
    cx.execute('''CREATE TABLE IF NOT EXISTS issued_reused_archive (
        cb_code TEXT, archived_at TEXT, old_name TEXT, old_listing_date TEXT, new_event_date TEXT,
        source TEXT, issued_json TEXT, auction_json TEXT)''')
    cx.execute('INSERT INTO issued_reused_archive VALUES (?,?,?,?,?,?,?,?)',
               (cb, now, old.get('company'), old_last, bd, f'{REVIVE_MARK} {source}'.strip(),
                json.dumps(old, ensure_ascii=False),
                json.dumps(dict(zip(acols, arow)), ensure_ascii=False) if arow else None))
    if arow:
        cx.execute('DELETE FROM auctions WHERE cb_code=?', (cb,))
    keep = {'cb_code', 'stock_code', 'capital', 'company'}
    keep |= {c for c in _ATTEMPT_DATE_COLS if c in cols and (_iso10(old.get(c)) or '') >= bd}
    # 留下來的新案日期,配套的值也留 (訂價日留了轉換價卻清掉 → 兩欄對不上;審查 12-07)
    for _dc, _vals in _DATE_COMPANIONS.items():
        if _dc in keep:
            keep |= {c for c in _vals if c in cols}
    cx.execute(f'UPDATE issued SET {", ".join(f"{c}=NULL" for c in cols if c not in keep)} WHERE cb_code=?', (cb,))
    yr = old_last[:4] if old_last else '舊'
    summ = ' / '.join(f'{lbl} {old.get(c)}' for c, lbl in (
        ('method', '方式'), ('amount', '額'), ('underwriter', '承銷'), ('term', '年期'), ('receipt_date', '送件'),
        ('eff_date', '生效'), ('fm_board_decision_date', '董事會'))
        if str(old.get(c) or '').strip() and not (c == 'fm_board_decision_date' and _iso10(old.get(c)) == bd))
    why = str(old.get('withdrawn_note') or '').strip()
    note = (f' [{REVIVE_MARK} {bd}:{yr} 舊案已撤回 ({"; ".join(x for x in (why, summ) if x)}),'
            f'整列封存到 issued_reused_archive · {source or "?"} @ {now[:16]}]')
    cx.execute('''UPDATE issued SET is_withdrawn=0, withdrawn_note=NULL, is_legacy=0, fm_board_decision_date=?,
                  fm_mops_updated_at=?, note=?, updated_at=?, last_status_update=?, last_status_note=? WHERE cb_code=?''',
               (bd, now, note, now, now, f'🆕 重新決議 {bd} (舊案 {yr} 撤回)', cb))
    print(f'  ♻ {cb} {old.get("company") or ""}:{yr} 舊案已撤回、{bd} 重新決議 → 舊案封存、清撤回旗標 [{source}]')
    return note.strip()


def adopt_official_code(cx, official, stock, event_date, company=None, source='TWSE'):
    """官方來源 (TWSE/櫃買即將開標) 給了正式代號:同公司在途案若掛著別的暫定代號 → 改成正式代號。
    正式代號若被早就掛牌的舊債占著 (櫃買真的重發舊號,少見) → 舊債封存再接手。回 True = 有改號。"""
    ev = _iso10(event_date)
    if not (official and stock and ev):
        return False
    row = cx.execute('SELECT listing_date FROM issued WHERE cb_code=?', (official,)).fetchone()
    if row and not reused_code_old_listing(cx, official, ev):
        return False                                   # 正式代號已經是在途案,沒事
    cand = _inflight_rows_near(cx, stock, ev, exclude=official)
    if len(cand) != 1:
        if len(cand) > 1:
            print(f'  ⚠ 正式代號 {official}:同公司暫定案不只一檔 {cand},不自動改號 [{source}]')
        return False
    prov = cand[0]
    if row:                                            # 舊債占著正式代號 → 封存 (會清成空殼列),再刪掉空殼讓暫定案接手
        retire_reused_code(cx, official, ev, f'{source} 正式代號', new_company=company)
        cx.execute('DELETE FROM issued WHERE cb_code=?', (official,))
    cx.execute('UPDATE issued SET cb_code=?, note=? WHERE cb_code=?',
               (official, f'代號 {prov} → {official} (依 {source} 正式代號,{datetime.now():%Y-%m-%d})', prov))
    for t in ('auctions', 'upcoming_auctions'):
        try:
            if not cx.execute(f'SELECT 1 FROM {t} WHERE cb_code=?', (official,)).fetchone():
                cx.execute(f'UPDATE {t} SET cb_code=? WHERE cb_code=?', (official, prov))
        except sqlite3.Error:
            pass
    if company:
        cx.execute("UPDATE issued SET company=? WHERE cb_code=? AND (company IS NULL OR company='' OR company!=?)",
                   (company, official, company))
    print(f'  ✅ 正式代號對正:{prov} → {official} {company or ""} [{source}]')
    return True


# 官方來源 (TWSE 競拍公告、櫃買發行資料) 列了正式代號,issued 卻整列沒有 → 建檔 (2026-12-11 永擎一 77111:
#   7711 是新上市股,不在 stocks 表 → 全市場掃描從沒掃過;TWSE 11-13 就公告競拍、12-02 掛牌,
#   fetch_twse_upcoming / fetch_twse_auction_results 只印「issued 表沒紀錄 — skip」四週,沒人知道)。
_OFFICIAL_FIELDS = ('method', 'bid_period', 'fm_bid_start_date', 'fm_bid_end_date', 'listing_date')


def is_cb_code(code) -> bool:
    """櫃買 CB 代號:4 碼股號 + 1~2 碼序號。交換債 (EB) 是 XXXX0N (370201 大聯大E1、140201 遠東新E1),
    第 10 檔起的 CB 是 XXXX1N (618210 合晶十、629011 良維十一) → 6 碼且第 5 碼是 0 的不是 CB (審查 12-11)。"""
    s = str(code or '').strip()
    if not re.fullmatch(r'[1-9]\d{4,5}', s):
        return False
    return not (len(s) == 6 and s[4] == '0')


def create_official_row(cx, official, stock, event_date, company=None, source='TWSE', fields=None):
    """先試 adopt_official_code (同公司有唯一暫定在途案 → 改成正式代號接手);還是沒有這列、同公司也沒有任何
    還沒掛牌的列 → 用官方給的欄位建一列,董事會日/屬性留給 board_attrs、milestones、backfill 補。回 True = 有建。
    同公司有沒掛牌的列卻沒對上號 (暫定案不只一檔等) → 不建,印出來給人看 (audit C9 也會報)。
    交換債 (EB) 不建:舊 EB 在 issued 都是 is_legacy=1,新的建成在途列會混進待掛牌、board_attrs 去查 MOPS。"""
    ev = _iso10(event_date)
    official, stock = str(official or '').strip(), str(stock or '').strip()
    if not (ev and is_cb_code(official) and re.fullmatch(r'\d{4}', stock) and official.startswith(stock)):
        return False
    if cx.execute('SELECT 1 FROM issued WHERE cb_code=?', (official,)).fetchone():
        return False
    adopt_official_code(cx, official, stock, ev, company=company, source=source)
    if cx.execute('SELECT 1 FROM issued WHERE cb_code=?', (official,)).fetchone():
        return False                                   # 暫定案改號接手了
    # 同公司還沒掛牌的列 (不管日期近不近:沒日期的暫定列 _inflight_rows_near 看不到) → 可能就是這檔掛著別的代號。
    #   掛牌日放寬 45 天:暫定列上券商估的掛牌日可能比實際早 (颱風順延),sync_tpex 傳進來的 ev 又幾乎等於掛牌日 (審查 12-11)
    cand = [r[0] for r in cx.execute('''SELECT cb_code FROM issued WHERE stock_code=? AND cb_code!=?
            AND COALESCE(is_withdrawn,0)=0 AND COALESCE(is_legacy,0)!=1
            AND (listing_date IS NULL OR listing_date='' OR listing_date='未定'
                 OR substr(listing_date,1,10) >= date(?, '-45 days'))''',
                                     (stock, official, ev)).fetchall()]
    if cand:
        print(f'  ⚠ {official} 不在 issued,同公司卻有沒掛牌的列 {cand} (代號沒對上) → 不自動建檔,請人工對號 [{source}]')
        return False
    now = datetime.now().strftime('%Y-%m-%d %H:%M:%S')
    name = (company or '').strip() or _stock_short_name(cx, stock)
    cols = {'cb_code': official, 'stock_code': stock, 'company': name, 'is_withdrawn': 0, 'is_legacy': 0,
            'note': f'[新案 依 {source} 正式代號建檔 @ {now[:16]};董事會日待 board_attrs 往回找]',
            'last_status_update': now, 'last_status_note': f'🆕新案 依 {source} 建檔', 'updated_at': now}
    for k, v in (fields or {}).items():
        if k in _OFFICIAL_FIELDS and v not in (None, ''):
            cols[k] = v
    cx.execute(f'INSERT INTO issued ({",".join(cols)}) VALUES ({",".join("?" * len(cols))})', list(cols.values()))
    print(f'  🆕 {official} {name} 不在 issued → 依 {source} 建檔'
          + (' (' + ', '.join(f'{k}={cols[k]}' for k in _OFFICIAL_FIELDS if k in cols) + ')'))
    return True


def retire_reused_codes_all(cx, source='scan') -> list:
    """全表掃:已掛牌列上出現晚一年以上的董事會/生效/投標日 → 逐一封存。回被處理的 cb 清單。
    ⚠ 送件日不列入:券商檔的送件日常是錯的 (威剛六 2019 掛牌、送件欄寫 2020-06-24),拿來判會誤封存。"""
    rows = cx.execute('''SELECT cb_code, fm_board_decision_date, eff_date, fm_bid_start_date
        FROM issued WHERE (listing_date GLOB '[0-9][0-9][0-9][0-9]-*' OR fm_cb_first_date GLOB '[0-9][0-9][0-9][0-9]-*')''').fetchall()
    done = []
    for cb, bd, ef, bs in rows:
        cands = sorted(d for d in (_iso10(bd), _iso10(ef), _iso10(bs)) if d)
        if cands and retire_reused_code(cx, cb, cands[-1], source):
            done.append(cb)
    return done


def _cleanup_invalid_dates(c) -> int:
    """清掉 mail 帶錯的 eff_date (eff > listing / eff > bid_start / eff = listing)。
    這些是 mail 年份打錯或填重複資料造成，自動清比讓 timeline 顯示錯誤好。"""
    total = 0
    # eff > listing → 邏輯不可能 (listing 必定在 eff 之後)
    # ⚠ 只清「差不到一年」的 (年份打錯那種);差一年以上 = 新案被併進同代號舊債那列 (2026-10-05 光譜三 53813),
    #   清掉就把新案生效日毀了 → 留給 audit_cb_coverage C4 告警、人工拆開,這裡不碰。
    c.execute("""UPDATE issued
        SET eff_date = '', fm_eff_close = NULL, fm_eff_close_date = NULL
        WHERE eff_date != '' AND eff_date IS NOT NULL
          AND listing_date NOT IN ('','未定') AND listing_date IS NOT NULL
          AND substr(eff_date,1,10) > substr(listing_date,1,10)
          AND julianday(substr(eff_date,1,10)) - julianday(substr(listing_date,1,10)) < 365""")
    total += c.rowcount
    # eff > bid_start → 邏輯不可能 (bid 必定在 eff 之後)
    c.execute("""UPDATE issued
        SET eff_date = '', fm_eff_close = NULL, fm_eff_close_date = NULL
        WHERE eff_date != '' AND eff_date IS NOT NULL
          AND fm_bid_start_date IS NOT NULL
          AND substr(eff_date,1,10) > fm_bid_start_date""")
    total += c.rowcount
    # eff = listing 同一天 → 邏輯不可能 (中間至少要有 ~28d 詢圈/競拍/繳款)
    c.execute("""UPDATE issued
        SET eff_date = '', fm_eff_close = NULL, fm_eff_close_date = NULL
        WHERE eff_date != '' AND eff_date IS NOT NULL
          AND substr(eff_date,1,10) = substr(listing_date,1,10)""")
    total += c.rowcount
    # board > eff → MOPS 配對到別次的 board，清空
    c.execute("""UPDATE issued
        SET fm_board_decision_date = NULL
        WHERE fm_board_decision_date IS NOT NULL
          AND eff_date != '' AND eff_date IS NOT NULL
          AND fm_board_decision_date > substr(eff_date,1,10)""")
    total += c.rowcount
    # account > listing → MOPS 配對到別次，清空
    c.execute("""UPDATE issued
        SET fm_account_setup_date = NULL
        WHERE fm_account_setup_date IS NOT NULL
          AND listing_date NOT IN ('','未定') AND listing_date IS NOT NULL
          AND fm_account_setup_date > substr(listing_date,1,10)""")
    total += c.rowcount
    return total


def get_issued(search: str = '', method: str = '', tcri: str = '') -> list[dict]:
    conn = get_conn()
    c = conn.cursor()
    sql = 'SELECT * FROM issued WHERE 1=1'
    params = []
    if search:
        sql += ' AND (cb_code LIKE ? OR company LIKE ? OR underwriter LIKE ? OR stock_code LIKE ?)'
        p = f'%{search}%'
        params += [p, p, p, p]
    if method:
        sql += ' AND method=?'
        params.append(method)
    if tcri:
        sql += ' AND tcri LIKE ?'
        params.append(f'%{tcri}%')
    sql += ' ORDER BY cb_code DESC'
    rows = c.execute(sql, params).fetchall()
    conn.close()
    return [dict(r) for r in rows]


# ── auctions ──────────────────────────────────────────────────────────────────

def upsert_auction(records: list[dict]) -> int:
    conn = get_conn()
    c = conn.cursor()
    added = 0
    now = datetime.now().strftime('%Y-%m-%d %H:%M:%S')

    for r in records:
        code = str(r.get('cb_code', '')).strip()
        if not code:
            continue
        existing = c.execute('SELECT cb_code FROM auctions WHERE cb_code=?', (code,)).fetchone()
        if existing:
            continue
        # 價格欄位語意 (見 ensure_auction_cols):
        #   weighted_avg / avg_award_pct / actual_price 三欄一律 = 得標加權平均價格
        #   (Excel 路徑 migrate_excel 給的 weighted_avg = 第 30 欄;TWSE 路徑 clean_twse_record 給的 = row[23])
        #   conv_price = Excel 第 14 欄轉換價 (TWSE 路徑沒有 → NULL,build_html 退 issued.conv_price)
        #   underwriting_price = TWSE 實際承銷價格 (Excel 路徑沒有)
        wa = r.get('weighted_avg')
        c.execute('''
            INSERT INTO auctions
              (cb_code, serial, auction_date, company, stock_code,
               issue_amount, auction_amount, term, guarantee, tcri,
               auction_lots, min_bid_pct, bid_date,
               weighted_avg, min_award_pct, max_award_pct, avg_award_pct,
               listing_date, lead_mgr, total_award_amt, total_valid,
               valid_lots, actual_price, updated_at,
               conv_price, underwriting_price)
            VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)
        ''', (
            code,
            r.get('serial'),
            r.get('open_date', '') or r.get('auction_date', ''),
            r.get('sec_name', '') or r.get('company', ''),
            r.get('stock_code', ''),
            r.get('auction_amount_yi'),
            r.get('auction_amount_yi'),
            r.get('term', ''),
            r.get('guarantee', ''),
            r.get('tcri', ''),
            r.get('auction_lots'),
            r.get('min_bid_price'),
            r.get('bid_start', ''),
            wa,
            r.get('min_award'),
            r.get('max_award'),
            r.get('avg_award') or wa,
            r.get('transfer_date', ''),
            r.get('lead_mgr', ''),
            r.get('total_award'),
            r.get('total_valid'),
            r.get('valid_lots'),
            wa if wa else r.get('actual_price'),
            now,
            r.get('conv_price'),
            r.get('underwriting_price'),
        ))
        added += 1

    conn.commit()
    conn.close()
    return added


def update_auction_prices(cb_code: str, fields: dict) -> bool:
    """Update price-related fields on an existing auction by cb_code.
    Only sets columns where the value is not None. Returns True if a row was updated."""
    if not cb_code or not fields:
        return False
    allowed = {'close_price','theory_price','post_high','post_low',
               'low_premium','high_premium','avg_premium','conv_price',
               'listing_close','listing_low_premium','listing_market',
               # FinMind 二級市場欄位
               'fm_latest_date','fm_latest_close','fm_latest_change',
               'fm_latest_volume','fm_latest_turnover',
               'fm_all_high','fm_all_low','fm_30d_high','fm_30d_low',
               'fm_trade_days','fm_updated_at'}
    cols, vals = [], []
    for k, v in fields.items():
        if k in allowed and v is not None:
            cols.append(f'{k}=?')
            vals.append(v)
    if not cols:
        return False
    conn = get_conn()
    c = conn.cursor()
    existing = c.execute('SELECT cb_code FROM auctions WHERE cb_code=?', (cb_code,)).fetchone()
    if not existing:
        conn.close()
        return False
    vals.append(cb_code)
    c.execute(f'UPDATE auctions SET {", ".join(cols)} WHERE cb_code=?', vals)
    conn.commit()
    conn.close()
    return True


def get_auctions_missing_listing_close() -> list[dict]:
    """有 listing_date 跟 lowWinPrice 但還沒抓到 listing_close 的 auctions。"""
    conn = get_conn()
    c = conn.cursor()
    rows = c.execute('''
        SELECT cb_code, stock_code, listing_date, min_award_pct AS low_win_price
        FROM auctions
        WHERE listing_close IS NULL
          AND listing_date IS NOT NULL AND listing_date != '' AND listing_date != '未定'
          AND min_award_pct IS NOT NULL AND min_award_pct > 0
        ORDER BY listing_date DESC
    ''').fetchall()
    conn.close()
    return [dict(r) for r in rows]


def get_auctions_missing_close() -> list[dict]:
    """Auctions with bid_date set but close_price still NULL — candidates for TWSE backfill.

    conv_price = 開標時轉換價 (auctions.conv_price),沒有就退 issued.conv_price。
    ⚠ 絕對不能拿 weighted_avg 當轉換價:那欄是得標加權平均 (100~150 元價),
      舊版這樣寫 → 2026 年 19 筆 theory_price 算成 13.8 / 753.6 這種垃圾 (2026-10-02 修)。"""
    conn = get_conn()
    c = conn.cursor()
    rows = c.execute('''
        SELECT a.cb_code, a.stock_code, a.bid_date,
               COALESCE(a.conv_price, i.conv_price) AS conv_price
        FROM auctions a
        LEFT JOIN issued i ON i.cb_code = a.cb_code
        WHERE a.close_price IS NULL
          AND a.stock_code IS NOT NULL AND a.stock_code != ''
          AND a.bid_date IS NOT NULL AND a.bid_date != ''
    ''').fetchall()
    conn.close()
    return [dict(r) for r in rows]


def get_auctions(search: str = '', guarantee: str = '') -> list[dict]:
    conn = get_conn()
    c = conn.cursor()
    sql = 'SELECT * FROM auctions WHERE 1=1'
    params = []
    if search:
        sql += ' AND (cb_code LIKE ? OR company LIKE ? OR stock_code LIKE ? OR lead_mgr LIKE ?)'
        p = f'%{search}%'
        params += [p, p, p, p]
    if guarantee:
        sql += ' AND guarantee=?'
        params.append(guarantee)
    sql += ' ORDER BY auction_date DESC'
    rows = c.execute(sql, params).fetchall()
    conn.close()
    return [dict(r) for r in rows]


# ── stocks ────────────────────────────────────────────────────────────────────

def upsert_stock(records: list[dict]) -> int:
    conn = get_conn()
    c = conn.cursor()
    added = 0
    now = datetime.now().strftime('%Y-%m-%d %H:%M:%S')

    for r in records:
        code = str(r.get('stock_code', '')).strip()
        if not code:
            continue
        existing = c.execute('SELECT stock_code FROM stocks WHERE stock_code=?', (code,)).fetchone()
        if existing:
            c.execute('''UPDATE stocks SET company=?, industry=?, sub_industry=?,
                         biz_desc=?, capital=?, related=?, stock_type=?, ky=?, updated_at=?
                         WHERE stock_code=?''',
                      (r.get('company',''), r.get('industry',''), r.get('sub_industry',''),
                       r.get('biz_desc',''), r.get('capital'), r.get('related',''),
                       r.get('stock_type',''), r.get('ky',''), now, code))
        else:
            c.execute('''INSERT INTO stocks
                         (stock_code, company, industry, sub_industry, biz_desc,
                          capital, related, stock_type, ky, updated_at)
                         VALUES (?,?,?,?,?,?,?,?,?,?)''',
                      (code, r.get('company',''), r.get('industry',''), r.get('sub_industry',''),
                       r.get('biz_desc',''), r.get('capital'), r.get('related',''),
                       r.get('stock_type',''), r.get('ky',''), now))
            added += 1

    conn.commit()
    conn.close()
    return added


def get_stocks(search: str = '', industry: str = '') -> list[dict]:
    conn = get_conn()
    c = conn.cursor()
    sql = 'SELECT * FROM stocks WHERE 1=1'
    params = []
    if search:
        sql += ' AND (stock_code LIKE ? OR company LIKE ? OR industry LIKE ? OR sub_industry LIKE ?)'
        p = f'%{search}%'
        params += [p, p, p, p]
    if industry:
        sql += ' AND industry LIKE ?'
        params.append(f'%{industry}%')
    sql += ' ORDER BY stock_code'
    rows = c.execute(sql, params).fetchall()
    conn.close()
    return [dict(r) for r in rows]


# ── meta ──────────────────────────────────────────────────────────────────────

def set_meta(key: str, value: str):
    conn = get_conn()
    conn.execute('INSERT OR REPLACE INTO meta (key, value) VALUES (?,?)', (key, value))
    conn.commit()
    conn.close()


def get_meta(key: str) -> str:
    conn = get_conn()
    row = conn.execute('SELECT value FROM meta WHERE key=?', (key,)).fetchone()
    conn.close()
    return row['value'] if row else ''


def get_counts() -> dict:
    conn = get_conn()
    c = conn.cursor()
    issued   = c.execute('SELECT COUNT(*) FROM issued').fetchone()[0]
    auctions = c.execute('SELECT COUNT(*) FROM auctions').fetchone()[0]
    stocks   = c.execute('SELECT COUNT(*) FROM stocks').fetchone()[0]
    conn.close()
    return {'issued': issued, 'auctions': auctions, 'stocks': stocks}


FB_CONV_MARK = '[conv_price auto-filled from 富邦初級檔'
# 標記格式 ' [conv_price auto-filled from 富邦初級檔 YYYYMMDD: 92.5 @ 2026-11-15 15:00]' (冒號後 = 當時寫入的值)
_FB_CONV_RE = re.compile(r'\[conv_price auto-filled from 富邦初級檔 \d{8}(?:: ([0-9.]+))? @')


def cv_str(v) -> str:
    """轉換價寫進 note 標記用的字串:最多 4 位小數、不用科學記號
    ('{:g}' 只留 6 位有效數字,12345.67 會變 12345.7 → 之後「DB 現值 = 標記值」比不上)。"""
    return f'{float(v):.4f}'.rstrip('0').rstrip('.')


def fb_conv_mark(stamp, value, now_str):
    """富邦初級檔補轉換價時寫進 issued.note 的標記 (帶寫入值;fb_conv_provisional 靠它判斷)。"""
    return f' [conv_price auto-filled from 富邦初級檔 {stamp}: {cv_str(value)} @ {str(now_str)[:16]}]'


def fb_conv_provisional(note, set_date, conv) -> bool:
    """issued.conv_price 是不是 backfill_primary_dates 從富邦初級檔補的【暫定值】:
      ① note 最後一個 '[conv_price …' 標記 (auto-filled / corrected) 是富邦 auto-filled;② fm_conv_price_set_date 空;
      ③ DB 現值 conv 還等於標記裡記的寫入值 (有人手動改過就不是我們的了,別再蓋回去 — 2026-11-15 二審)。
    暫定值:富邦改版跟著改、權威來源直接蓋/確認,cron_pulse 也繼續追 MOPS 訂價公告。
    (2026-11-15 審查:富邦 10-30 檔大聯大四「發行轉換價格」寫 115.8 = 溢價率 115.88% 填錯欄;
     若當成定案,之後 MOPS 公告的正確值會因為「DB 已有值」被保留 DB 擋掉。)
    舊標記沒記值 → 不當暫定 (保守)。backfill_primary_dates / fetch_mops_conv_price / cron_pulse 共用。"""
    try:
        cv = float(conv)
    except (TypeError, ValueError):
        return False
    if cv <= 0 or str(set_date or '').strip():
        return False
    n = str(note or '')
    i = n.rfind('[conv_price ')      # 最後一個轉換價標記 (auto-filled / corrected 人工修正 都算)
    m = _FB_CONV_RE.match(n, i) if i >= 0 else None
    if not m or m.group(1) is None:
        return False
    try:
        return abs(cv - float(m.group(1))) <= 0.01
    except ValueError:
        return False


# 寫進 conv_price 的「暫定價」來源 (訂價前的數字,不是發行時轉換價):
#   theory-table-preliminary = fetch_conv_price 讀公開說明書稿本 B021 理論價表的「暫定轉換價格」
#   mops-preliminary         = fetch_mops_conv_price 只找到董事會時的「暫定轉換價格」公告
#   🔴 2026-11-15 二審清查:立誠一 65971 DB 64 (稿本暫定,實際 69.5)、東聯互動一 77381 DB 177 (實際 163.5)
#      寫進去後 conv_price 有值 → get_pricing_due 不再追 → 掛牌了都沒被換掉。
PRELIM_CONV_SOURCES = ('theory-table-preliminary', 'mops-preliminary')


def conv_provisional(note, set_date, conv) -> bool:
    """conv_price 是不是【還可以被權威來源蓋掉】的暫定值:富邦初級檔補的 (fb_conv_provisional),
    或最後一個轉換價標記是暫定價來源 (PRELIM_CONV_SOURCES) 且還沒有定價日。
    backfill_primary_dates (統一證/富邦可蓋)、fetch_mops_conv_price (MOPS 訂定/B05/FinMind 可蓋)、
    cron_pulse.get_pricing_due (繼續追) 共用。"""
    if fb_conv_provisional(note, set_date, conv):
        return True
    try:
        if float(conv) <= 0:
            return False
    except (TypeError, ValueError):
        return False
    if str(set_date or '').strip():
        return False
    n = str(note or '')
    i = n.rfind('[conv_price ')      # 最後一個轉換價標記;'[conv_price corrected …]' (人工修正) 在後面 → 不是暫定
    if i < 0 or not n.startswith('[conv_price auto-filled from ', i):
        return False
    j = n.find(']', i)
    seg = n[i:j if j > 0 else len(n)]
    return any(s in seg for s in PRELIM_CONV_SOURCES)


# 統一證券商檔補轉換價的標記 (backfill_primary_dates 寫;冒號後 = 當時寫入的值)
_UNI_CONV_RE = re.compile(r'\[conv_price auto-filled from 統一證券商檔 \d{8}: ([0-9.]+) @')


def uni_conv_mark(stamp, value, now_str):
    """統一證券商檔補轉換價時寫進 issued.note 的標記 (帶寫入值;uni_conv_own 靠它判斷)。"""
    return f' [conv_price auto-filled from 統一證券商檔 {stamp}: {cv_str(value)} @ {str(now_str)[:16]}]'


def uni_conv_own(note, set_date, conv) -> bool:
    """conv_price 是不是【統一證券商檔寫的、還沒被權威來源確認】:最後一個 '[conv_price …' 標記是統一證 auto-filled、
    DB 現值還等於標記值 (手動改過就不算)、fm_conv_price_set_date 空。
    這種值:統一證自己改版跟著改;富邦要蓋得先過「訂價前收盤」比對 (backfill_primary_dates.broker_conv_pick)。"""
    try:
        cv = float(conv)
    except (TypeError, ValueError):
        return False
    if cv <= 0 or str(set_date or '').strip():
        return False
    n = str(note or '')
    i = n.rfind('[conv_price ')
    m = _UNI_CONV_RE.match(n, i) if i >= 0 else None
    if not m:
        return False
    try:
        return abs(cv - float(m.group(1))) <= 0.01
    except ValueError:
        return False


def conv_unconfirmed(note, set_date, conv) -> bool:
    """conv_price 是不是【權威來源還沒確認】的值 = 暫定值 (conv_provisional) 或統一證券商檔寫的 (uni_conv_own)。
    只用來決定「要不要繼續追 MOPS 訂定公告 / B05 / FinMind 掛牌」(cron_pulse.get_pricing_due、
    fetch_mops_conv_price);券商檔之間誰可以蓋誰【不看這個】,看 conv_provisional / uni_conv_own。

    🔴 2026-11-15 三審:統一證寫的值以前算定案 → 不再追。但統一證第一版也常錯 (巨漢二 69032 印成巨漢一的 406.6、
       聯亞一 30811 印成基準價 1665、欣大健康 41981 45→54.6),B05/MOPS 後來的正確值因為「DB 已有值」進不來,
       一路錯到掛牌。兩家券商檔的值都只算「未確認」,權威來源出現就確認或蓋掉。"""
    return conv_provisional(note, set_date, conv) or uni_conv_own(note, set_date, conv)


# ── 說明書分析的關鍵條款簽章 (2026-11-17) ──
# check_prospectus_freshness 原本「線上有新版說明書就重跑分析」,11 月 63 次重跑有 61 次是【同一次發行】只是
# 稿本→定價版→生效版,內容大多重複 (轉換價變動另有規則),每次約 US$1。改成只有條款真的變了才重跑:
# auto_analyze_cb 分析成功時記下當時的簽章 (issued.analysis_terms_sig),之後拿現值比。
def analysis_terms_sig(method, amount, term, put_cond) -> str:
    """發行方式 / 發行額 (億) / 年期 / 賣回年限 → JSON 簽章。
    put_cond 各來源寫法很亂 (YTP(2)=(0.5%)、2年100、3年100~100.752、YTM(3)=(0%)) → 只取賣回年限;
    YTM(n) 是到期殖利率、不是賣回 → 記 None。"""
    import json

    def _num(v):
        try:
            return round(float(str(v).replace(',', '')), 2)
        except (TypeError, ValueError):
            return None

    m = re.search(r'\d+', str(term or ''))
    s = str(put_cond or '')
    pm = re.search(r'YTP\((\d+)\)', s) or (None if 'YTM' in s else re.search(r'(\d+)\s*年', s))
    return json.dumps({'m': str(method or '').strip() or None, 'a': _num(amount),
                       't': int(m.group()) if m else None, 'p': int(pm.group(1)) if pm else None},
                      sort_keys=True, ensure_ascii=False)


TERMS_LABEL = {'m': '發行方式', 'a': '發行額', 't': '年期', 'p': '賣回年限'}


def terms_changed(old_sig, new_sig) -> list:
    """兩個簽章哪些欄位變了 (回欄位代號)。兩邊都有值才比 — 從空變有值是資料補齊,不是條款改了。"""
    import json
    try:
        a, b = json.loads(old_sig), json.loads(new_sig)
    except (TypeError, ValueError):
        return []
    return [k for k in ('m', 'a', 't', 'p') if a.get(k) is not None and b.get(k) is not None and a[k] != b[k]]


if __name__ == '__main__':
    init_db()
    print(f'DB initialized at {DB_PATH}')
