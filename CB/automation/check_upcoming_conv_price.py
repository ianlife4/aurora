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
    import notify_tg as _ntg
    from notify_tg import send_tg
except ImportError:
    _ntg = None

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
    """缺轉換價預警的 TG 文字 (HTML)。new = 這輪新進的 (去重模式且之前推過別檔時才分段)。"""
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
            lines += ['', f'<b>之前已報、還沒補到 {len(old)} 檔</b>', *block(old)]
    else:
        lines += ['', *block(missing)]
    lines += ['', '網頁：https://stock-dash.ian-4k.workers.dev/']
    return '\n'.join(lines)


TG_SCOPE = 'cb:conv_missing'


def _row_line(r) -> str:
    """狀態檔與恢復訊息用的一行 (純文字)"""
    bid = _md(r['u_bid_start'] or r['fm_bid_start_date']) or '?'
    lst = _md(r['listing_date']) if (r['listing_date'] or '').strip() not in ('', '未定') else '未定'
    return f"{r['cb_code']} {r['company'] or '?'}：投標 {bid}，掛牌 {lst}"


def tg_resolved_message(resolved: dict, remaining: dict, window_days: int = 5) -> str:
    """不再缺的 → [恢復]。分「已補到轉換價」和「已不在檢查範圍」(投標結束、掛牌日改了、撤回…)。"""
    import html as _html
    codes = {k.rsplit(':', 1)[-1]: v for k, v in resolved.items()}
    got = {}
    try:
        con = sqlite3.connect(str(DB))
        ph = ','.join('?' for _ in codes)
        for cb, cp in con.execute(f'SELECT cb_code, conv_price FROM issued WHERE cb_code IN ({ph})', list(codes)):
            if cp and float(cp) > 0:
                got[str(cb)] = float(cp)
        con.close()
    except Exception:
        pass
    n = datetime.now()
    lines = [f'<b>[恢復] CB 轉換價缺漏 {n.month}/{n.day}：{len(codes)} 檔不用再等</b>', '']
    have = [(c, v) for c, v in codes.items() if c in got]
    gone = [(c, v) for c, v in codes.items() if c not in got]
    if have:
        lines.append('<b>✅ 已補到轉換價</b>')
        lines += [_html.escape(f'{v.split("：")[0]}：轉換價 {got[c]:g}', quote=False) for c, v in have[:MAX_TG_ROWS]]
        if len(have) > MAX_TG_ROWS:
            lines.append(f'另 {len(have) - MAX_TG_ROWS} 檔')
    if gone:
        if have:
            lines.append('')
        lines.append(f'<b>已不在 {window_days} 天檢查範圍（投標結束、日期改了或撤回）</b>')
        lines += [_html.escape(v, quote=False) for c, v in gone[:MAX_TG_ROWS]]
        if len(gone) > MAX_TG_ROWS:
            lines.append(f'另 {len(gone) - MAX_TG_ROWS} 檔')
    lines += ['', f'還在缺 {len(remaining)} 檔' if remaining else '目前即將開標/掛牌的都有轉換價']
    return '\n'.join(lines)


def main(window_days: int = 5, dry_run: bool = False, dedupe: bool = False) -> int:
    missing = scan_missing(window_days)
    today_str = datetime.now().strftime('%Y-%m-%d %H:%M')
    if missing:
        print(f'[{today_str}] ⚠️  {len(missing)} 筆即將開標但缺 conv_price:')
        for r in missing:
            bid = r['u_bid_start'] or r['fm_bid_start_date'] or '?'
            lst = (r['listing_date'] or '')[:10] or '未定'
            print(f"  {r['cb_code']:7s} {r['company'] or '?':10s}  bid={bid}  list={lst}  method={r['method'] or '?'}")
    else:
        print(f'[{today_str}] ✅ 即將開標 (within {window_days} 天) 全部有 conv_price')

    if dry_run:
        if missing:
            print('\n--- TG msg (dry-run) ---')
            print(tg_message(missing, None, window_days))
        return 0

    if not dedupe:
        # 手動跑 (沒 --dedupe):照舊有缺就整份推一則,不看也不記狀態
        if missing:
            msg = tg_message(missing, None, window_days)
            ok = _ntg.send_alert(msg) if _ntg else send_tg(msg, parse_mode='HTML')
            print(f'\n  TG 通知: {"OK" if ok else "FAIL (no token?)"}')
        return 0

    # --dedupe (cron_pulse 每 30 分鐘叫):2026-12-12 TG 通知整理第 2 批 → 壞一次推一次、恢復推一次。
    #   以前是「同一天同一檔只推一次」(隔天又推);改成每檔缺的時候推一次、補到 (或不在範圍) 推一次恢復,
    #   狀態在 logs/tg_alert_items.json 的 cb:conv_missing (舊的 logs/conv_missing_alerted.json 留著不再寫)。
    #   🔴 2026-11-12:這支原本只掛在已停用的 CB Auto Update Daily / CB MOPS Daily 排程,7 月後就沒推過 →
    #      濱川七競拍 11/10~11/12 三天都「競拍建議價無法計算」也沒人知道。
    if _ntg is None:
        return 0
    by_key = {f"{TG_SCOPE}:{r['cb_code']}": r for r in missing}
    cur = {k: _row_line(r) for k, r in by_key.items()}
    st = _load_state()          # 搬家:舊狀態今天推過的檔,當作已推過 (不在上線那輪重推)
    if st.get('date') == datetime.now().strftime('%Y-%m-%d'):
        _ntg.seed_items(TG_SCOPE, {k: v for k, v in cur.items() if k.rsplit(':', 1)[-1] in set(st.get('codes') or [])})

    def _new(new, ongoing):
        new_rows = [by_key[k] for k in new]
        return tg_message(missing, new_rows if ongoing else None, window_days)
    r_new, r_res = _ntg.sync_items(TG_SCOPE, cur, _new,
                                   lambda res, rem: tg_resolved_message(res, rem, window_days))
    _s = lambda r: '沒有' if r is None else ('OK' if r else 'FAIL (下一輪再推)')
    print(f'\n  TG 通知: 新缺 {_s(r_new)} · 恢復 {_s(r_res)} · 目前缺 {len(missing)} 檔 (推過的不重推)')
    return 0


if __name__ == '__main__':
    import argparse
    p = argparse.ArgumentParser()
    p.add_argument('--days', type=int, default=5, help='開標日 N 天內視為「即將」')
    p.add_argument('--dry-run', action='store_true', help='只印不寄 TG')
    p.add_argument('--dedupe', action='store_true', help='每檔缺的時候推一次、補到推一次恢復 (cron_pulse 每輪叫用)')
    args = p.parse_args()
    sys.exit(main(args.days, args.dry_run, args.dedupe))
