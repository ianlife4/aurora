#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
即將開標 CB 缺 conv_price 預警 monitor

每天 mops_daily 結束跑,掃「投標日 ≤ today+5 + conv_price=None + 非 legacy」CB:
  - 有缺就 TG alert (附 CB 列表 + 來源建議)
  - 修補 conv_price 缺料是「沒競拍建議價」的根因 (computeBidSuggestion 需要 theory_price = stock_close/conv_price*100)

退出碼:
  0 = 沒缺 / 或有缺已 TG (運行 OK)
  非 0 = monitor 本身爆掉
"""
import sqlite3
import sys
import io
from datetime import datetime, timedelta
from pathlib import Path

# Windows cp950 → utf-8
if sys.stdout.encoding != 'utf-8':
    sys.stdout = io.TextIOWrapper(sys.stdout.buffer, encoding='utf-8', errors='replace')

HERE = Path(__file__).parent
DB = HERE / 'cb_data.db'

try:
    sys.path.insert(0, str(HERE))
    from notify_tg import send_tg
except ImportError:
    def send_tg(text, **kw):
        print(f'[TG mock] {text}')
        return False


def scan_missing(window_days: int = 5) -> list[dict]:
    """掃即將開標但缺 conv_price 的 CB。
    判定條件: 任一為真 ⇒「即將開標」:
      a) upcoming_auctions 表有 bid_start ≤ today+N、且 bid_end ≥ today (還沒投完) 的 row
      b) today ≤ issued.listing_date ≤ today+N (掛牌日近)
      c) issued.fm_bid_start_date ≤ today+N 且 fm_bid_end_date ≥ today (投標中;詢圈不算,轉換價本來就圈購後才訂)
      d) 詢圈圈購結束 1~14 天 (詢圈約 2~3 週掛牌)、還沒掛牌 (掛牌日空也算)
    AND issued.conv_price IS NULL OR ≤ 0
    AND (is_legacy IS NULL OR != 1)
    AND (is_withdrawn IS NULL OR != 1)
    """
    today = datetime.now().date()
    horizon = (today + timedelta(days=window_days)).isoformat()

    con = sqlite3.connect(str(DB))
    con.row_factory = sqlite3.Row
    cur = con.cursor()

    rows = cur.execute(f'''
        SELECT DISTINCT i.cb_code, i.company, i.stock_code, i.method,
               i.eff_date, i.listing_date, i.fm_bid_start_date, i.fm_bid_end_date,
               u.bid_start AS u_bid_start, u.bid_end AS u_bid_end,
               u.auction_date AS u_auction_date
        FROM issued i
        LEFT JOIN upcoming_auctions u ON u.cb_code = i.cb_code AND u.is_cancelled = 0
        WHERE (i.conv_price IS NULL OR i.conv_price <= 0)
          AND (i.is_legacy IS NULL OR i.is_legacy != 1)
          AND (i.is_withdrawn IS NULL OR i.is_withdrawn != 1)
          AND (
            -- 2026-11-15 審查:以前沒有下限 → 投標早就結束 (甚至一年前) 的案每天都進預警。
            --   要「投標還沒結束」(迄日 ≥ 今天;沒迄日用起日)。
            (u.bid_start IS NOT NULL AND substr(u.bid_start,1,10) <= :h
             AND substr(COALESCE(NULLIF(u.bid_end,''), u.bid_start),1,10) >= :t)
            -- 詢圈的轉換價本來就在圈購結束後才訂 → 圈購中缺轉換價是正常的,不在這裡報 (掛牌前那條會接住)
            OR (i.fm_bid_start_date IS NOT NULL AND i.fm_bid_start_date != ''
                AND substr(i.fm_bid_start_date,1,10) <= :h
                AND substr(COALESCE(NULLIF(i.fm_bid_end_date,''), i.fm_bid_start_date),1,10) >= :t
                AND COALESCE(i.method,'') NOT LIKE '%詢圈%')
            OR (i.listing_date != '' AND i.listing_date != '未定'
                AND substr(i.listing_date,1,10) <= :h
                AND substr(i.listing_date,1,10) >= :t)
            -- 詢圈圈購結束 1~14 天了還沒轉換價 (多半訂價公告沒抓到),掛牌日還沒排的上面那條接不住 (二審:正瀚/映興二/神達一…)
            OR (COALESCE(i.method,'') LIKE '%詢圈%'
                AND substr(COALESCE(NULLIF(i.fm_bid_end_date,''), ''),1,10) BETWEEN :t14 AND :t1
                AND (COALESCE(i.listing_date,'') IN ('', '未定') OR substr(i.listing_date,1,10) >= :t))
          )
        ORDER BY COALESCE(u.bid_start, i.fm_bid_start_date, i.listing_date)
    ''', {'h': horizon, 't': today.isoformat(), 't1': (today - timedelta(days=1)).isoformat(),
          't14': (today - timedelta(days=14)).isoformat()}).fetchall()

    con.close()
    return [dict(r) for r in rows]


STATE = HERE / 'logs' / 'conv_missing_alerted.json'


def _load_state():
    import json
    try:
        return json.loads(STATE.read_text(encoding='utf-8'))
    except Exception:
        return {}


def _save_state(st):
    import json
    try:
        STATE.parent.mkdir(exist_ok=True)
        STATE.write_text(json.dumps(st, ensure_ascii=False), encoding='utf-8')
    except Exception:
        pass


MAX_TG_ROWS = 8     # 一則訊息最多列幾檔,其餘寫「另 N 檔」(完整清單在本程式輸出 → pulse.log 或 mops_daily.log)


def _md(v) -> str:
    """'2026-12-15...' → '12/15';不是日期就原樣 (空的回 '')"""
    v = str(v or '').strip()[:10]
    try:
        d = datetime.strptime(v, '%Y-%m-%d')
        return f'{d.month}/{d.day}'
    except ValueError:
        return v


def tg_message(missing: list, new: list = None, window_days: int = 5) -> str:
    """缺轉換價預警的 TG 文字 (HTML)。new = 這輪新進的 (去重模式且今天推過別檔時才分段)。"""
    import html as _html

    def row(r):
        bid = _md(r['u_bid_start'] or r['fm_bid_start_date']) or '?'
        lst = _md(r['listing_date']) if (r['listing_date'] or '').strip() not in ('', '未定') else '未定'
        return _html.escape(f"{r['cb_code']} {r['company'] or '?'}：投標 {bid}，掛牌 {lst}", quote=False)

    def block(rows):
        out = [row(r) for r in rows[:MAX_TG_ROWS]]
        if len(rows) > MAX_TG_ROWS:
            out.append(f'另 {len(rows) - MAX_TG_ROWS} 檔（完整清單在這輪排程的 log）')
        return out

    n = datetime.now()
    lines = [f'<b>[警報] CB 轉換價缺漏 {n.month}/{n.day}：{len(missing)} 檔 {window_days} 天內要開標或掛牌，還沒有轉換價</b>',
             '',
             '要做什麼：程式每 30 分鐘會從券商檔和 MOPS 訂價公告自動補；開標前還沒補到，'
             '就看承銷公告或券商信手動補進資料庫（沒轉換價就算不出競拍建議價）']
    if new:
        new_codes = {r['cb_code'] for r in new}
        old = [r for r in missing if r['cb_code'] not in new_codes]
        lines += ['', f'<b>這輪新增 {len(new)} 檔</b>', *block([r for r in missing if r['cb_code'] in new_codes])]
        if old:
            lines += ['', f'<b>今天稍早已報 {len(old)} 檔</b>', *block(old)]
    else:
        lines += ['', *block(missing)]
    lines += ['', '網頁：https://stock-dash.ian-4k.workers.dev/']
    return '\n'.join(lines)


def main(window_days: int = 5, dry_run: bool = False, dedupe: bool = False) -> int:
    missing = scan_missing(window_days)
    today_str = datetime.now().strftime('%Y-%m-%d %H:%M')
    if not missing:
        print(f'[{today_str}] ✅ 即將開標 (within {window_days} 天) 全部有 conv_price')
        return 0
    # --dedupe (cron_pulse 每 30 分鐘叫):同一天已推過的檔不再推,有新檔進來才推 (推的時候整份清單一起列)
    #   🔴 2026-11-12:這支原本只掛在已停用的 CB Auto Update Daily / CB MOPS Daily 排程,7 月後就沒推過 →
    #      濱川七競拍 11/10~11/12 三天都「競拍建議價無法計算」也沒人知道。
    st = _load_state() if dedupe else {}
    today_d = datetime.now().strftime('%Y-%m-%d')
    done = set(st.get('codes') or []) if st.get('date') == today_d else set()
    new = [r for r in missing if r['cb_code'] not in done]
    if dedupe and not new:
        print(f'[{today_str}] 缺 conv_price {len(missing)} 筆,今天都推過了 → 不重推')
        return 0

    print(f'[{today_str}] ⚠️  {len(missing)} 筆即將開標但缺 conv_price:')
    lines = []
    for r in missing:
        bid = r['u_bid_start'] or r['fm_bid_start_date'] or '?'
        lst = (r['listing_date'] or '')[:10] or '未定'
        line = f"  {r['cb_code']:7s} {r['company'] or '?':10s}  bid={bid}  list={lst}  method={r['method'] or '?'}"
        print(line)
        lines.append(line)

    # TG 通知 (2026-12-12 排版統一:[警報] 格式、一檔一行、公司名 html 跳脫;推播條件/去重不變)
    msg = tg_message(missing, new if (dedupe and done) else None, window_days)

    if not dry_run:
        ok = send_tg(msg, parse_mode='HTML')
        print(f'\n  TG 通知: {"OK" if ok else "FAIL (no token?)"}')
        if dedupe and ok:
            _save_state({'date': today_d, 'codes': sorted(done | {r['cb_code'] for r in missing})})
    else:
        print('\n--- TG msg (dry-run) ---')
        print(msg)
    return 0


if __name__ == '__main__':
    import argparse
    p = argparse.ArgumentParser()
    p.add_argument('--days', type=int, default=5, help='開標日 N 天內視為「即將」')
    p.add_argument('--dry-run', action='store_true', help='只印不寄 TG')
    p.add_argument('--dedupe', action='store_true', help='同一天同一檔只推一次 (cron_pulse 每輪叫用)')
    args = p.parse_args()
    sys.exit(main(args.days, args.dry_run, args.dedupe))
