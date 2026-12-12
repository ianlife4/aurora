#!/usr/bin/env python3
# -*- coding: utf-8 -*-
r"""audit_cb_coverage.py — CB 新案覆蓋率稽核 + 告警。「未來不要再漏案」的守門者。

## 為什麼要這支 (2026-08-06 用戶:「檢查兩次,未來不要有這事情發生」)
3260 威剛九 7/28 就在 MOPS 公告,卻漏了 9 天沒進 DB。根因:
**MOPS 被擋時回【空清單】而不是報錯** → 掃描器當成「這家沒公告」靜默跳過,
log 零 WARN、統計正常,沒有任何跡象。**問題不是重試不夠,而是沒有人會發現。**

所以光加重試不夠 —— 必須有【獨立的第二次檢查】+【異常時主動通知】。

## 三道防線
  1. `scan_cb_disclosures.py` 全市場快掃 (廣度) — 已加空結果重試
  2. `rescan_missed_cb.py`     已知發行人慢掃 (可靠度) — 放慢+重試,補第 1 道漏的
  3. **本支**:獨立稽核 — 不重抓,而是【檢查前兩道的結果健不健康】,異常就發 TG

## 稽核項目 (任一不過 → 告警)
  A. 掃描新鮮度:最近一次成功的全市場掃描距今多久 (>36h = 掃描停擺)
  B. MOPS 查詢未確認:上次掃描重試+補查後仍被擋/逾時的公司數 (>0 就報;2026-10-06 取代「空結果比例」,
     舊版分不出「查無資料」和「被擋」,所以那條從沒實作)
  C. 新案靜默期:多久沒偵測到任何新案 (>10 天 = 可疑,台股平均每週都有新 CB)
  C6. 方式/發行額衝突:公會詢圈公告、統一證、富邦初級檔跟 DB 打架的在途案 (logs/method_conflicts.json)
  C7. 掛牌後轉換價對帳:近 45 天掛牌的 DB 轉換價 vs FinMind 掛牌首日
  C8. 撤回列有新案跡象:標撤回卻有掛牌/首日成交,或董事會日是近 150 天最新日期 (2026-12-07 聯德五 49125、永捷八 47148)
  D. 進行中案缺欄:在途案缺 eff/bid/conv 的比例異常升高

## 用法
  py audit_cb_coverage.py            # 稽核 + TG:新問題推一則、已推過的不重推、消失的推一則恢復 (2026-12-12 起)
  py audit_cb_coverage.py --always   # 不看狀態整份推一則 (測試用,不記狀態)
  py audit_cb_coverage.py --quiet    # 只印不發、不動狀態
  TG 狀態在 logs/tg_alert_items.json 的 cb:audit;要整組重推就刪掉那一段 (見 notify_tg.py 檔頭)。
"""
import argparse
import json
import re
import sqlite3
import sys
from datetime import datetime, timedelta
from pathlib import Path

HERE = Path(__file__).parent
sys.path.insert(0, str(HERE))
DB_PATH = HERE / 'cb_data.db'
PULSE_LOG = HERE / 'logs' / 'pulse.log'
LOG_PATH = HERE / 'audit_coverage.log'

# 門檻
MAX_SCAN_AGE_H = 36        # 全市場掃描超過這麼久沒成功 = 停擺
MAX_EMPTY_RATIO = 0.60     # 掃描回空的公司比例超過 = MOPS 大規模擋

# 🔴 上游來源檔新鮮度 (2026-08-19 加):
#   Gmail OAuth token 過期後,抓信程式每天都失敗但【只寫在自己的 log 裡】,
#   統一證 xlsx 靜靜停在 8/03 整整 16 天沒人發現,直到用戶回報「儀表板定價不見」。
#   那份檔案是 eff_date / 圈購期間 / 掛牌日 / 轉換價 的主要來源,一斷全線受影響。
#   → 把「來源檔多久沒更新」納入每日稽核,別再靠人眼發現。
CB_DROP_DIR = Path(r'C:\Users\J.Chun\Desktop\stock-dash\cbas-template\CB報')
# 2026-12-11 改:統一證「CB發行資訊及CBAS報價」是【週報】(一週一封,週五~週一寄,檔名日期=下週一;Gmail 3 週只有 3 封,
#   每天寄的是「CBAS_部位表」,不是這份)。舊門檻 5 天 + 看 mtime → 每週四、五誤報「全線斷源」(9/10、10/18、11/15、
#   12/03、12/10…)。改看檔名日期、門檻 9 天,跟 conv_sources.BROKER_STALE_DAYS 一致 = 真的漏一週才報。
MAX_SRC_AGE_D = 9          # 檔名報表日 (週一) 超過這麼多天沒有下一份 = 漏了一週
GMAIL_STATE = HERE / 'logs' / 'cbas_gmail_state.json'   # gmail_fetch_cbas_all 寫的抓檔狀態 (2026-11-17)


def _gmail_fetch_hint():
    """券商檔過期時的原因提示:讀 gmail_fetch_cbas_all 的狀態檔,不要再一律叫人重跑 OAuth。
    (2026-11-17:11-10~16 其實是網路斷線,舊提示寫死「多半是 token 過期 → setup_gmail.py」會誤導。)"""
    try:
        st = json.loads(GMAIL_STATE.read_text(encoding='utf-8'))
    except (OSError, ValueError):
        return '抓檔狀態檔不存在 → 看 logs\\cbas_daily.log 最後一輪'
    n = int(st.get('consec_fail') or 0)
    if n:
        what = '授權失效 → 要跑 setup_gmail.py' if st.get('last_kind') == 'auth' else '網路類錯誤 (不用重跑 OAuth)'
        return f'Gmail 抓檔連續失敗 {n} 輪,{what}:{str(st.get("last_err") or "")[:120]}'
    if st.get('partial_fail'):
        return f'Gmail 抓檔有券商失敗 {st["partial_fail"]} 輪:{"; ".join(st.get("partial_errs") or [])[:120]}'
    return (f'Gmail 抓檔本身正常 (最後成功 {str(st.get("last_ok") or "?")[:16]}) → '
            '多半是券商沒寄/換寄件人/改檔名,看 logs\\cbas_daily.log 各家封數')
# 這麼久沒新案 = 可疑 (台股幾乎每週都有新 CB)。
#
# ⚠ 2026-08-17 差點改壞:當時看歷史間隔分布 (中位 3 天 / p90 9 / p95 13),
#   算出「門檻 10 天 → 誤報 9.2%」,就把它調到 18 天想降噪。
#   結果同一天掃描修好後跑出【23 檔真的漏抓的新案】(和碩/緯穎/大聯大/嘉澤…),
#   證明那次告警是【真的】,調到 18 只會讓偵測晚 8 天。
#   兩個錯:(1) 拿被 bug 汙染的 DB 資料去校準門檻 — 空窗本身就是漏抓造成的,循環論證;
#          (2) 這個偵測器守的是「靜默故障」,漏報的代價遠大於誤報 — 寧可吵。
# 👉 維持 10 天。它已經證明自己會抓到真問題。
MAX_QUIET_DAYS = 10
CNY_MONTHS = ('01', '02')  # 農曆年結構性淡季 (歷史最長空窗 67 天) — 唯一可豁免的情境


def log(m):
    line = f'[{datetime.now():%Y-%m-%d %H:%M:%S}] {m}'
    print(line, flush=True)
    try:
        with open(LOG_PATH, 'a', encoding='utf-8') as f:
            f.write(line + '\n')
    except Exception:
        pass


def last_scan_info():
    """從 pulse.log 找最後一次全市場掃描:回 (時間, 是否完成, 掃到幾筆公告, 未確認家數, 未確認明細)。
    未確認 = 掃描印的「MOPS 查詢未確認 N 家」(2026-10-06 起才有;舊格式回 None)。"""
    if not PULSE_LOG.exists():
        return None, False, None, None, ''
    txt = PULSE_LOG.read_text(encoding='utf-8', errors='replace')
    lines = txt.split('\n')
    last_start, done, hits, unconf, unconf_txt = None, False, None, None, ''
    for i, l in enumerate(lines):
        if '--- scan 全市場新案 ---' in l:
            m = re.search(r'\[(\d{4}-\d\d-\d\d \d\d:\d\d:\d\d)\]', l)
            last_start = m.group(1) if m else None
            done, hits, unconf, unconf_txt = False, None, None, ''
            # cron_pulse 會把子行程輸出逐行轉寫 (前綴 '| ');2026-10-06 拿掉舊的 400 行上限 —
            #   掃描現在會印被擋事件/WARN,輸出超過 400 行就會把「跑完」誤判成「逾時」。遇到下一段 '--- ' 或 TIMEOUT 自然會停。
            for nxt in lines[i + 1:]:
                um = re.search(r'MOPS 查詢未確認 (\d+) 家(.*)', nxt)
                if um:
                    unconf, unconf_txt = int(um.group(1)), um.group(2).strip()
                if '掃描完成' in nxt or '新案 ' in nxt and '/ 補董事會' in nxt:
                    done = True
                    hm = re.search(r'共\s*(\d+)\s*筆', nxt)
                    hits = int(hm.group(1)) if hm else None
                    break
                if 'TIMEOUT' in nxt and 'scan 全市場' in nxt:
                    break
                if '--- ' in nxt and 'scan 全市場' not in nxt:
                    break
    return last_start, done, hits, unconf, unconf_txt


TG_MAX_SECTIONS = 4     # TG 最多列幾個問題 (其餘寫「另 N 個問題」,完整在 audit_coverage.log)
TG_MAX_ITEMS = 3        # 每個問題最多列幾檔


def format_tg(issues, info):
    """稽核結果 → TG 文字 (HTML)。2026-12-12 排版統一:
    第一行「[警報] CB 覆蓋率稽核 M/D:N 個問題」、空一行、「要做什麼」、每個問題一段 (粗體小標 + 燈號,一檔一行);
    處理說明 (↳ 行) 和 info 明細只留在 audit_coverage.log。問題字串格式:第一行標題,之後 '↳' 開頭是說明、其他是逐檔明細。
    動態文字 (例外訊息、券商檔原文…) 一律跳脫 — 一個裸 '<' 就會整則 400 (2026-11-15 三審)。"""
    import html as _html
    esc = lambda x: _html.escape(str(x), quote=False)
    n = datetime.now()
    md = f'{n.month}/{n.day}'
    if not issues:
        return '\n'.join([f'<b>CB 覆蓋率稽核 {md}：一切正常</b>', '',
                          '✅ 各項檢查都正常（明細看 automation\\audit_coverage.log）'])
    lines = [f'<b>[警報] CB 覆蓋率稽核 {md}：{len(issues)} 個問題</b>', '',
             '要做什麼：交給 Claude 照 log 裡每項的處理說明修（automation\\audit_coverage.log）']
    # 🔴 (❌) 排前面、🟡 (⚠) 排後面,同燈號維持原順序 → 只列前 TG_MAX_SECTIONS 個時不會把紅燈擠掉 (12-12 審查)
    def _is_warn(x):
        first = next((ln.strip() for ln in str(x).split('\n') if ln.strip()), '')
        return first.startswith('⚠')
    for x in sorted(issues, key=_is_warn)[:TG_MAX_SECTIONS]:
        parts = [ln.strip() for ln in str(x).split('\n') if ln.strip()]
        head = parts[0] if parts else str(x)
        mark = '🟡' if head.startswith('⚠') else '🔴'
        head = head.lstrip('❌⚠️🔴🟡 ').rstrip(':：').strip()
        items = [ln for ln in parts[1:] if not ln.startswith('↳')]
        hints = [ln.lstrip('↳ ').strip() for ln in parts[1:] if ln.startswith('↳')]
        lines += ['', f'<b>{mark} {esc(head)}</b>']
        if items:
            lines += [esc(it) for it in items[:TG_MAX_ITEMS]]
            if len(items) > TG_MAX_ITEMS:
                lines.append(f'另 {len(items) - TG_MAX_ITEMS} 項')
        elif hints:
            lines.append(esc(hints[0][:160]))        # 沒有逐檔明細的 (斷源/掃描逾時) 留第一行說明當原因
    if len(issues) > TG_MAX_SECTIONS:
        lines += ['', f'另 {len(issues) - TG_MAX_SECTIONS} 個問題（看 log）']
    lines += ['', '其餘檢查正常']
    return '\n'.join(lines)


# ── TG:壞一次推一次、恢復推一次 (2026-12-12 TG 通知整理第 2 批) ─────────────────────────
#   以前有問題就每晚推一次整份 (同樣 2~3 個問題連推好幾週)。改成逐項記狀態 (notify_tg.sync_items,
#   key = cb:audit:<檢查>[:<項目>]):新出現的項目推一則 [警報]、已推過還沒解決的不重推、消失的推一則 [恢復]。
#   推到 tg_route 的系統警報線,失敗退回原 bot。完整明細照舊寫 audit_coverage.log。
TG_SCOPE = 'cb:audit'
CHECK_TITLES = {          # 恢復訊息分段用的短標題 (逐項的說明只存那一行,不存問題標題)
    'scan_log': '全市場掃描紀錄', 'scan_stale': '全市場掃描停擺', 'scan_unfinished': '全市場掃描沒跑完',
    'mops_unconfirmed': 'MOPS 查詢未確認', 'quiet': '新案靜默期', 'broker_missing': '券商 CB 報表',
    'broker_weekly': '券商 CB 週報', 'calendar_empty': '交易日曆', 'calendar_short': '交易日曆涵蓋範圍',
    'calendar_fmtqik_missing': '休市日漏列', 'calendar_fmtqik_extra': '休市日誤列', 'calendar_schedule': '明年開休市表',
    'code_reuse': '代號重用', 'code_collision': '代號撞歷史舊債', 'method': '方式／發行額不一致',
    'conv': '已掛牌轉換價對帳', 'withdrawn': '撤回列有新案跡象', 'official': '官方有、DB 沒接上',
    'error_calendar': '交易日曆檢查本身出錯', 'error_code': '代號檢查本身出錯', 'error_method': '方式衝突檢查本身出錯',
    'error_conv': '轉換價對帳本身出錯', 'error_withdrawn': '撤回檢查本身出錯', 'error_official': '官方對帳本身出錯',
}


def _item_id(cb, msg) -> str:
    """逐檔項目代號:代號 + 訊息的短雜湊 (同一檔同一種衝突 → 同一個 key;值變了算新問題)"""
    import hashlib
    return f'{cb}~' + hashlib.sha1(str(msg).encode('utf-8')).hexdigest()[:8]


def _parse_issue(text):
    """issues 字串 → (燈號, 標題, 逐檔明細行, 說明行)。格式同 format_tg。"""
    parts = [ln.strip() for ln in str(text).split('\n') if ln.strip()]
    head = parts[0] if parts else str(text)
    mark = '🟡' if head.startswith('⚠') else '🔴'
    head = head.lstrip('❌⚠️🔴🟡 ').rstrip(':：').strip()
    items = [ln for ln in parts[1:] if not ln.startswith('↳')]
    hints = [ln.lstrip('↳ ').strip() for ln in parts[1:] if ln.startswith('↳')]
    return mark, head, items, hints


def _check_of(key: str) -> str:
    return key.split(':')[2] if key.count(':') >= 2 else key


def tg_current(issues, tags):
    """這輪的異常項目 → ({key: 一行說明}, {key: (燈號, 標題, 說明)})。沒有逐檔明細的檢查一個 key。"""
    cur, meta = {}, {}
    for text, (check, items) in zip(issues, tags):
        mark, head, lines, hints = _parse_issue(text)
        if items:
            for iid, line in items:
                k = f'{TG_SCOPE}:{check}:{iid}'
                cur[k] = str(line).strip()
                meta[k] = (mark, head, '')
        else:
            k = f'{TG_SCOPE}:{check}'
            cur[k] = head
            meta[k] = (mark, head, hints[0][:160] if hints else '')
    return cur, meta


def tg_render_new(new, ongoing, meta):
    """新問題那則:只列這輪新出現的項目,依問題分段 (紅燈在前),之前推過還沒解決的縮成一行。"""
    import html as _html
    esc = lambda x: _html.escape(str(x), quote=False)
    n = datetime.now()
    lines = [f'<b>[警報] CB 覆蓋率稽核 {n.month}/{n.day}：{len(new)} 項新問題</b>', '',
             '要做什麼：交給 Claude 照 log 裡每項的處理說明修（automation\\audit_coverage.log）']
    groups = {}                                   # 標題 → (燈號, [行], 說明);dict 保留原順序
    for k, line in new.items():
        mark, head, hint = meta.get(k, ('🔴', CHECK_TITLES.get(_check_of(k), _check_of(k)), ''))
        g = groups.setdefault(head, (mark, [], hint))
        if k.count(':') >= 3:                     # 逐檔項目
            g[1].append(line)
    shown = sorted(groups.items(), key=lambda kv: kv[1][0] == '🟡')[:TG_MAX_SECTIONS]
    for head, (mark, rows, hint) in shown:
        lines += ['', f'<b>{mark} {esc(head)}</b>']
        if rows:
            lines += [esc(r) for r in rows[:TG_MAX_ITEMS]]
            if len(rows) > TG_MAX_ITEMS:
                lines.append(f'另 {len(rows) - TG_MAX_ITEMS} 項')
        elif hint:
            lines.append(esc(hint))
    if len(groups) > TG_MAX_SECTIONS:
        lines += ['', f'另 {len(groups) - TG_MAX_SECTIONS} 個問題（看 log）']
    if ongoing:
        lines += ['', f'之前推過、還沒解決 {len(ongoing)} 項（不重推，明細看 log）']
    return '\n'.join(lines)


def tg_render_resolved(resolved, remaining):
    """恢復那則:列這輪不再出現的項目 (已修好,或已超出檢查範圍)。"""
    import html as _html
    esc = lambda x: _html.escape(str(x), quote=False)
    n = datetime.now()
    lines = [f'<b>[恢復] CB 覆蓋率稽核 {n.month}/{n.day}：{len(resolved)} 項不再出現</b>', '',
             '不用處理：已修好，或已超出檢查範圍（例如掛牌超過 45 天）']
    groups = {}
    for k, line in resolved.items():
        groups.setdefault(CHECK_TITLES.get(_check_of(k), _check_of(k)), []).append(line)
    for title, rows in list(groups.items())[:TG_MAX_SECTIONS]:
        lines += ['', f'<b>✅ {esc(title)}</b>']
        lines += [esc(r) for r in rows[:TG_MAX_ITEMS]]
        if len(rows) > TG_MAX_ITEMS:
            lines.append(f'另 {len(rows) - TG_MAX_ITEMS} 項')
    if len(groups) > TG_MAX_SECTIONS:
        lines += ['', f'另 {len(groups) - TG_MAX_SECTIONS} 類（看 log）']
    lines += ['', f'還沒解決 {len(remaining)} 項（明細看 log）' if remaining else '目前沒有未解決的稽核問題']
    return '\n'.join(lines)


def tg_sync(issues, tags, unknown, keep_keys):
    """比對狀態、該推才推。回 (新問題那則結果, 恢復那則結果, 這輪異常項目數);None = 沒推。"""
    import notify_tg
    cur, meta = tg_current(issues, tags)

    def _keep(k):                                 # 這輪沒檢查到的 → 舊項目留著,不算恢復
        return _check_of(k) in unknown or k in keep_keys
    r_new, r_res = notify_tg.sync_items(TG_SCOPE, cur,
                                        lambda new, ongoing: tg_render_new(new, ongoing, meta),
                                        tg_render_resolved, keep=_keep)
    return r_new, r_res, len(cur)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument('--always', action='store_true', help='一律發 TG')
    ap.add_argument('--quiet', action='store_true', help='只印不發 TG')
    args = ap.parse_args()

    conn = sqlite3.connect(str(DB_PATH), timeout=30)
    conn.row_factory = sqlite3.Row
    issues, info = [], []
    # 2026-12-12 TG 通知整理第 2 批:每個問題記上「檢查代號」(+ 逐檔項目代號),TG 改成壞一次推一次、恢復推一次。
    #   tags 跟 issues 一一對應;unknown = 這輪沒檢查到的檢查 (例外/跳過/來源抓不到),舊項目不能當成「已解決」。
    tags, unknown, keep_keys = [], set(), set()

    def _iss(check, text, items=None):
        """issues.append 的替身。items = [(項目代號, 那一行)],順序要跟 text 裡的逐檔明細一致。"""
        issues.append(text)
        tags.append((check, items))

    # A. 掃描新鮮度
    ts, done, hits, unconf, unconf_txt = last_scan_info()
    if not ts:
        _iss('scan_log', '❌ pulse.log 找不到任何全市場掃描紀錄')
        unknown.update({'scan_stale', 'scan_unfinished', 'mops_unconfirmed'})
    else:
        age_h = (datetime.now() - datetime.strptime(ts, '%Y-%m-%d %H:%M:%S')).total_seconds() / 3600
        info.append(f'最後掃描 {ts} ({age_h:.0f} 小時前) · {"完成" if done else "🔴未完成/逾時"}'
                    + (f' · 抓到 {hits} 筆公告' if hits is not None else '')
                    + (f' · MOPS 未確認 {unconf} 家' if unconf is not None else ''))
        if age_h > MAX_SCAN_AGE_H:
            _iss('scan_stale', f'❌ 全市場掃描已 {age_h:.0f} 小時沒跑 (門檻 {MAX_SCAN_AGE_H}h) — 排程可能掛了')
        if not done:
            _iss('scan_unfinished', '❌ 最後一次全市場掃描【沒跑完】(逾時) — 新案偵測等於停擺')
            unknown.add('mops_unconfirmed')
        # B. MOPS 查詢未確認 (2026-10-06 取代從沒實作的「空結果比例」)
        #    掃描現在分得出「查無資料」(MOPS 明確回答) 和「被擋/逾時」(沒回答);重試 + 補查後仍沒答覆的公司,
        #    這段期間的新公告就是沒看到 — 即使只有 1 家也可能正好是新案 (威剛九就是 1 家),所以 >0 就報。
        if done and unconf is None:
            unknown.add('mops_unconfirmed')     # 掃描 log 沒寫未確認家數 → 這輪沒檢查到,舊的不算恢復 (2026-12-12 審查)
        if done and unconf:
            _iss('mops_unconfirmed', f'⚠ 全市場掃描有 {unconf} 家 MOPS 查詢未確認 (重試+補查後仍被擋/逾時) — '
                          f'這些公司近期公告可能漏抓\n     ↳ {unconf_txt[:300]}\n'
                          f'     ↳ 已有 CB 的公司 rescan 會再查一次;其餘可手動 rescan_missed_cb.py --stock XXXX')

    # C. 新案靜默期
    #    ⚠ 2026-08-17 差點改壞:本來想「掃描沒跑完就別報靜默期,那只是同一故障的回音」。
    #      但事實相反 — 掃描逾時只說明【工具壞了】,靜默期才證明【真的漏了案子】。
    #      那天兩條一起響,修好掃描後跑出 23 檔漏抓新案;若當時消音就只會看到
    #      「掃描逾時」而無從判斷嚴重性 (逾時可能只是慢,也可能是災難)。
    #    👉 兩條都要報,但把【關聯】講明白,讓人一眼看出這是同一件事的因與果。
    #    農曆年 (1~2 月) 結構性淡季 (歷史最長空窗 67 天) 是唯一豁免。
    row = conn.execute('''SELECT MAX(fm_board_decision_date) m FROM issued
                          WHERE (is_legacy IS NULL OR is_legacy!=1)''').fetchone()
    if row and row['m']:
        quiet = (datetime.now().date() - datetime.strptime(row['m'][:10], '%Y-%m-%d').date()).days
        info.append(f'最新一檔新案董事會日 {row["m"][:10]} ({quiet} 天前)')
        if datetime.now().strftime('%m') in CNY_MONTHS:
            info.append('  (農曆年淡季 → 靜默期不判)')
        elif quiet > MAX_QUIET_DAYS:
            msg = f'⚠ 已 {quiet} 天沒有任何新案 (門檻 {MAX_QUIET_DAYS} 天) — 台股通常每週都有,可能在漏抓'
            if ts and not done:
                msg += '\n     ↳ 掃描同時逾時 → 這兩條很可能是同一件事:掃描沒跑完 = 真的在漏'
            _iss('quiet', msg)

    # C2. 上游來源檔新鮮度 (Gmail 斷了會靜默,見檔頭 MAX_SRC_AGE_D 說明)
    #     週報:檔名日期是「下週一」(週五~週一寄到),看檔名日期不看 mtime (Gmail 補抓會讓 mtime 失真)
    def _src_date(p):
        m = re.search(r'_(20\d{6})\.xlsx$', p.name)
        if m:
            try:
                return datetime.strptime(m.group(1), '%Y%m%d')
            except ValueError:
                pass
        return datetime.fromtimestamp(p.stat().st_mtime)
    try:
        srcs = sorted(CB_DROP_DIR.glob('CB發行資訊與CBAS報價表_*.xlsx'), key=_src_date, reverse=True)
    except Exception:
        srcs = []
    if not srcs:
        _iss('broker_missing', f'❌ 找不到任何券商 CB 報表 ({CB_DROP_DIR}) — Gmail 抓信可能全掛')
        unknown.add('broker_weekly')
    else:
        newest = srcs[0]
        age_d = (datetime.now() - _src_date(newest)).days
        info.append(f'券商報表最新 {newest.name[-13:-5]} (週報,報表日 {age_d} 天前)')
        if age_d > MAX_SRC_AGE_D:
            _iss('broker_weekly',
                f'❌ 券商 CB 週報漏了一週:最新是 {newest.name[-13:-5]} 那週,已 {age_d} 天 (門檻 {MAX_SRC_AGE_D} 天) — '
                f'生效日/圈購期間/掛牌日/轉換價 的券商來源斷了 (櫃買/TWSE/公會仍在)\n'
                f'     ↳ {_gmail_fetch_hint()}')

    # C3. 交易日曆涵蓋範圍 (2026-09-28 加)
    #     假日表過期 → tw_calendar / 前端 pwBizAdd 退化成「只跳週末」,T-5/T-3/T-1 會標到休市日,
    #     而且【不會報錯】,就跟 2026-09-28 教師節那次一樣要用戶自己看出來。
    try:
        import tw_calendar
        rng = tw_calendar.coverage()
        if not rng:
            _iss('calendar_empty', '❌ holidays 表是空的 — 訂價窗口 T-5/T-3/T-1 會把國定假日當交易日\n'
                          '     ↳ cd automation && python tw_calendar.py --import-xlsx')
            # 表是空的 → 涵蓋範圍/FMTQIK/開休市表這輪都沒比對,舊的不算恢復 (2026-12-12 審查)
            unknown.update({'calendar_short', 'calendar_fmtqik_missing', 'calendar_fmtqik_extra', 'calendar_schedule'})
        else:
            info.append(f'交易日曆涵蓋 {rng[0]} ~ {rng[1]}')
            if not tw_calendar.coverage_ok():
                _iss('calendar_short',
                    f'❌ 交易日曆只到 {rng[1]},不足 120 天 — 再過去 T-5/T-3/T-1 會退化成只跳週末\n'
                    f'     ↳ 等統一證 xlsx 的 holiday 分頁更新,或手動補 holidays 表')
            # C3b (2026-10-26 颱風稽核):只看涵蓋範圍抓不到【內容】錯 — 10-23 薔琵颱風休市 3 天沒進表、
            #   2027 統一證預估把中秋寫成 10-08。拿 TWSE 實際成交日 (FMTQIK) 與年度開休市表對帳,只報不改
            #   (cron_pulse 每輪 tw_calendar --sync 會自己補;這裡是它失效時的最後一道)。
            try:
                _rc = tw_calendar.reconcile_fmtqik(conn, months_back=2, apply=False)
                if _rc['added']:
                    _iss('calendar_fmtqik_missing', '❌ 近 2 個月有休市日不在假日表 (平日無成交): ' + ', '.join(_rc['added'])
                                  + '\n     ↳ 訂價窗口 T-N 會踩到沒收盤的日子;cd automation && python tw_calendar.py --sync')
                if _rc['conflicts']:
                    _iss('calendar_fmtqik_extra', '❌ 假日表標休市但 TWSE 當天有成交 (誤列,T-N 會少算一天): ' + ', '.join(_rc['conflicts']))
                if _rc['months'] == 0:
                    info.append('FMTQIK 對帳:TWSE 抓不到,略過')
                    unknown.update({'calendar_fmtqik_missing', 'calendar_fmtqik_extra'})
                else:
                    info.append(f'FMTQIK 對帳 {_rc["months"]} 個月一致')
            except Exception as _e:
                info.append(f'FMTQIK 對帳失敗: {_e}')
                unknown.update({'calendar_fmtqik_missing', 'calendar_fmtqik_extra'})
            try:
                _ny = datetime.now().year + 1
                _sc = tw_calendar.sync_twse_schedule(conn, _ny, apply=False)
                if not _sc['available']:
                    unknown.add('calendar_schedule')
                if _sc['available'] and (_sc['added'] or _sc['removed']):
                    _iss('calendar_schedule', f'❌ {_ny} 假日表與 TWSE 開休市表不符:缺 {_sc["added"] or "無"} / 多列 {_sc["removed"] or "無"}'
                                  f'\n     ↳ python tw_calendar.py --schedule {_ny}')
                elif _sc['available']:
                    info.append(f'{_ny} 假日表與 TWSE 開休市表一致')
            except Exception as _e:
                info.append(f'開休市表比對失敗: {_e}')
                unknown.add('calendar_schedule')
    except Exception as e:
        _iss('error_calendar', f'❌ 交易日曆檢查失敗: {e}')
        unknown.update({'calendar_empty', 'calendar_short', 'calendar_fmtqik_missing', 'calendar_fmtqik_extra',
                        'calendar_schedule'})

    # C4. 代號重用沒被處理 (2026-10-05 光譜三 53813 被併進 2008 合正三那列一個半月沒人發現)
    #     已掛牌列上出現晚一年以上的董事會/生效/投標日 = 同代號的新債。入口 (MOPS 掃描/補漏/券商檔/TWSE)
    #     都會先呼叫 db.retire_reused_code 封存舊債;這裡是最後一道,漏網就告警,不自動動資料。
    try:
        import db as _dbm
        _reuse, _reuse_ids = [], []
        for r in conn.execute('''SELECT cb_code, company, listing_date, fm_cb_first_date, fm_board_decision_date,
                eff_date, fm_bid_start_date FROM issued
                WHERE listing_date GLOB '[0-9][0-9][0-9][0-9]-*' OR fm_cb_first_date GLOB '[0-9][0-9][0-9][0-9]-*' ''').fetchall():
            ds = sorted(d for d in (_dbm._iso10(r['fm_board_decision_date']), _dbm._iso10(r['eff_date']),
                                    _dbm._iso10(r['fm_bid_start_date'])) if d)
            if ds and _dbm.reused_code_old_listing(conn, r['cb_code'], ds[-1]):
                _reuse.append(f"{r['cb_code']} {r['company']} (舊掛牌 {str(r['listing_date'] or r['fm_cb_first_date'])[:10]} / 新事件 {ds[-1]})")
                _reuse_ids.append(str(r['cb_code']))
        if _reuse:
            _iss('code_reuse', '❌ 新案被併進同代號的舊債那列 (在途清單/疊圖會漏掉它),多半是「第N次」推代號撞號:\n     '
                          + '\n     '.join(_reuse)
                          + '\n     ↳ 人工拆開:舊債欄位還原、新案移到 db.next_cb_code(股票) (見 memory project_cb_supervisor 光譜 53814)',
                 list(zip(_reuse_ids, _reuse)))
        # C5. 在途案代號撞到歷史上用過的代號 (cb168 全歷史,含 FinMind 沒有的 2005 前下櫃舊債)
        #     在途案還沒掛牌,不可能出現在 cb168 → 出現 = 推代號推錯 (光譜三 53813 = 2008 合正三)
        _hist = _dbm._hist_codes()
        if not _hist:
            unknown.add('code_collision')
        if _hist:
            _col, _col_ids = [], []
            for r in conn.execute('''SELECT cb_code, company FROM issued WHERE COALESCE(is_withdrawn,0)=0
                    AND (listing_date IS NULL OR listing_date='' OR listing_date='未定' OR substr(listing_date,1,10) >= date('now'))
                    AND (fm_board_decision_date >= date('now','-400 days') OR substr(eff_date,1,10) >= date('now','-400 days'))''').fetchall():
                if r['cb_code'] in _hist:
                    _col.append(f"{r['cb_code']} {r['company']}")
                    _col_ids.append(str(r['cb_code']))
            if _col:
                _iss('code_collision', '❌ 在途案代號撞到歷史舊債代號 (櫃買代號=累計第幾檔,「第N次」推會撞):\n     '
                              + '\n     '.join(_col) + '\n     ↳ 改用 db.next_cb_code(股票),等 TWSE 即將開標的正式代號自動對正',
                     list(zip(_col_ids, _col)))
    except Exception as e:
        _iss('error_code', f'❌ 代號撞號檢查失敗: {e}')
        unknown.update({'code_reuse', 'code_collision'})

    # C6. 方式/發行額衝突 (2026-11-03 映興二 35972 / 華建五 25305 被記成競拍:富邦初級檔 09-04 就改詢圈、
    #     9 月稿本寫詢價圈購,DB 照統一證掛競拍兩個月 → 訂價窗口照「開標−7」算、公會圈購對不上)
    #     來源:fetch_twsa_bookbuilding (source=twsa,能確認的它已自動改寫,這裡只剩它不敢改的) +
    #     backfill_primary_dates (source=broker,統一證/富邦 vs DB) + auto_analyze_cb (source=prospectus,稿本
    #     「採…方式辦理公開承銷」vs DB)。只報【現在仍衝突】的在途案。
    #     券商檔過期 (DB 已被公會公告/TWSE 開標確認) 不報,不然統一證不改版就每晚吵同一檔。
    try:
        _cf_path = HERE / 'logs' / 'method_conflicts.json'
        _cf = json.loads(_cf_path.read_text(encoding='utf-8')) if _cf_path.exists() else {}
        if not _cf_path.exists():
            unknown.add('method')               # 沒有衝突檔 = 這輪沒檢查到 (不是都沒衝突),舊的不算恢復 (2026-12-12 審查)
            info.append('方式衝突檔 logs/method_conflicts.json 不存在,這輪略過')
        _tw_ok = set((_cf.get('twsa') or {}).get('confirmed') or [])
        _tw_amt = set((_cf.get('twsa') or {}).get('amount_confirmed') or [])
        # 人工確認帳 (method_verified.json,2026-11-06 帆宣六:MOPS 董事會公告寫詢圈、統一證寫競拍 → 不然每晚報到統一證改版)
        try:
            _ver = json.loads((HERE / 'method_verified.json').read_text(encoding='utf-8'))
        except FileNotFoundError:
            _ver = {}
        _auc = {r[0] for r in conn.execute('SELECT cb_code FROM upcoming_auctions UNION SELECT cb_code FROM auctions')}
        _today = datetime.now().strftime('%Y-%m-%d')
        _d = lambda n: (datetime.now() - timedelta(days=n)).strftime('%Y-%m-%d')
        _lines, _seen, _ids6 = [], set(), []
        for _src, _sec in _cf.items():
            for it in (_sec or {}).get('items') or []:
                r = conn.execute('''SELECT method, amount, underwriter, term, conv_price, put_cond, listing_date, fm_board_decision_date b,
                                    eff_date e, fm_account_setup_date a FROM issued WHERE cb_code=?''', (it['cb'],)).fetchone()
                if not r:
                    continue
                ld = str(r['listing_date'] or '')[:10]
                if ld and ld != '未定' and ld < _today:
                    continue
                if not (str(r['b'] or '')[:10] >= _d(180) or str(r['e'] or '')[:10] >= _d(120)
                        or str(r['a'] or '')[:10] >= _d(60)):
                    continue                                    # 老案 (盛群一 2023 生效、掛牌欄空) 不算在途
                _f = it.get('field') or ('method' if it.get('kind') == 'method' else 'amount')
                if _f not in r.keys():
                    continue
                cur = r[_f]
                if str(cur if cur is not None else '').strip() != str(it.get('db') if it.get('db') is not None else '').strip():
                    continue                                    # DB 已改過 → 衝突已解
                if _src != 'twsa' and it.get('kind') == 'method':       # 券商檔/稿本比權威公告舊
                    if '詢圈' in str(cur) and it['cb'] in _tw_ok:
                        continue                                # 公會公告確認是詢圈,券商檔過期
                    if '競拍' in str(cur) and it['cb'] in _auc:
                        continue                                # TWSE 有競拍公告/開標,券商檔過期
                if _src == 'broker' and _f == 'amount' and it['cb'] in _tw_amt:
                    continue                                    # 公會承銷張數 = DB 發行額 (神達一 100 億,統一證還寫 80)
                _v = (_ver.get(it['cb']) or {}) if isinstance(_ver.get(it['cb']), dict) else {}
                if _src != 'twsa' and _f in _v and str(_v[_f]).strip() == str(cur if cur is not None else '').strip():
                    continue                                    # 人工確認過,DB 也還是那個值
                key = (it['cb'], it.get('msg'))
                if key in _seen:
                    continue
                _seen.add(key)
                _lines.append(f"{it['cb']} {it.get('company') or ''}: {it.get('msg')}")
                _ids6.append(_item_id(it['cb'], it.get('msg')))
        # C6b. 反方向:DB 寫詢圈,TWSE 卻有競拍公告/開標結果 (2026-11-03 抓到中華化二 17272、國統五 89365 都是這樣)。
        #     也是 fetch_twsa 自動改寫萬一改錯的最後一道 — 改成詢圈後 TWSE 公告開標,這裡會響。近 60 天掛牌的也看。
        for r in conn.execute('''SELECT cb_code, company FROM issued WHERE method LIKE '%詢圈%'
                AND COALESCE(is_withdrawn,0)=0 AND COALESCE(is_legacy,0)!=1
                AND (listing_date IS NULL OR listing_date='' OR listing_date='未定' OR substr(listing_date,1,10) >= ?)
                AND (cb_code IN (SELECT cb_code FROM auctions) OR cb_code IN (SELECT cb_code FROM upcoming_auctions))''',
                (_d(60),)).fetchall():
            _lines.append(f"{r['cb_code']} {r['company']}: DB 方式 詢圈,但 TWSE 有競拍公告/開標結果 → 多半該是競拍")
            _ids6.append(_item_id(r['cb_code'], 'twse_auction_vs_bookbuilding'))
        if _lines:
            _iss('method', '⚠ 方式/發行額跟公會公告或券商檔不一致 (程式沒把握,未覆寫):\n     '
                          + '\n     '.join(_lines)
                          + '\n     ↳ 權威序:TWSE 競拍公告/公會詢圈公告 > 最新稿本 > 兩家券商一致 > 單家;確認後手動改 issued 並在 note 留痕',
                 list(zip(_ids6, _lines)))
    except Exception as e:
        _iss('error_method', f'❌ 方式衝突檢查失敗: {e}')
        unknown.add('method')

    # C7. 掛牌後轉換價對帳 (2026-11-15 二審清查:10 檔已掛牌 CB 的 conv_price 錯了一路沒人發現 —
    #     啟碁五/晟田六 B05 合併說明書拿到兄弟券的價、巨漢二/聯亞一/欣大健康 統一證第一版錯值只填不改、
    #     立誠一/東聯互動一 稿本暫定價沒被換掉、長虹四/三集瑞一 溢價率填進轉換價欄)。
    #     近 45 天掛牌的,拿 FinMind DailyOverview 首日 ConversionPrice (按 CB 代號,權威) 比 DB,差 >0.5% 報出來。
    #     除權息會讓掛牌前就調整 (晶宏五 82.23→81.83):人工確認後寫進 method_verified.json
    #     {cb: {"conv_price": DB值, ...}} 就不再報;DB 改了照報。
    try:
        import time as _time
        import requests as _rq
        from fetch_mops_conv_price import load_finmind_token, fetch_finmind_conv_price
        _tok = load_finmind_token()
        if not _tok:
            info.append('掛牌轉換價對帳:沒有 FinMind token,跳過')
            unknown.add('conv')
        else:
            try:
                _ver7 = json.loads((HERE / 'method_verified.json').read_text(encoding='utf-8'))
            except FileNotFoundError:
                _ver7 = {}
            _t7 = datetime.now().strftime('%Y-%m-%d')
            _f7 = (datetime.now() - timedelta(days=45)).strftime('%Y-%m-%d')
            _sess7, _c7, _n7, _ids7 = _rq.Session(), [], 0, []
            for r in conn.execute('''SELECT cb_code, company, conv_price, eff_date FROM issued
                    WHERE conv_price > 0 AND COALESCE(is_withdrawn,0)=0 AND COALESCE(is_legacy,0)!=1
                      AND listing_date IS NOT NULL AND listing_date NOT IN ('', '未定')
                      AND substr(listing_date,1,10) BETWEEN ? AND ?''', (_f7, _t7)).fetchall():
                fm_cp, fm_d = fetch_finmind_conv_price(_sess7, r['cb_code'], r['eff_date'], _tok)
                _time.sleep(0.2)
                if not fm_cp:
                    keep_keys.add(f"cb:audit:conv:{r['cb_code']}")     # 這輪 FinMind 沒給 → 之前報過的不算解決
                    continue
                _n7 += 1
                db_cp = float(r['conv_price'])
                diff = abs(db_cp / fm_cp - 1)
                if diff <= 0.005:
                    continue
                _v = _ver7.get(r['cb_code'])
                if isinstance(_v, dict) and 'conv_price' in _v:
                    try:
                        if abs(float(_v['conv_price']) - db_cp) < 0.01:
                            continue                    # 人工確認過 (除權息調整等),DB 也還是那個值
                    except (TypeError, ValueError):
                        pass
                _c7.append(f"{r['cb_code']} {r['company'] or ''}: DB 轉換價 {db_cp:g} vs FinMind 掛牌首日 {fm_cp:g}"
                           f" ({fm_d},差 {diff:.1%}{';差不到 5%,可能是除權息調整' if diff < 0.05 else ''})")
                _ids7.append(str(r['cb_code']))
            info.append(f'掛牌轉換價對帳:近 45 天掛牌 {_n7} 檔有 FinMind 資料,不一致 {len(_c7)} 檔')
            if _c7:
                _iss('conv', '⚠ 已掛牌 CB 轉換價跟 FinMind 掛牌首日不一致 (沒自動覆寫):\n     '
                              + '\n     '.join(_c7)
                              + '\n     ↳ 確認後改 issued.conv_price 並在 note 留痕;除權息調整造成的寫進 method_verified.json',
                     list(zip(_ids7, _c7)))
    except Exception as e:
        _iss('error_conv', f'❌ 掛牌轉換價對帳失敗: {e}')
        unknown.add('conv')

    # C8. 撤回列有新案跡象 (2026-12-07 聯德五 49125:2023 撤回,115/11/11 重新決議「境內第五次」,掃描器只補了董事會日、
    #     旗標沒清 → 新案在所有在途清單都看不到;47148 永捷八:2026-05 已掛牌的新案被券商檔的 2023 舊案「自行撤回」標掉)。
    #     撤回列只要 (1) 有掛牌日/首日成交,或 (2) 非海外、董事會日在 150 天內且比其他日期都晚,或 (3) 近 30 天被
    #     scan/rescan 判 unsure、TWSE 在排、券商檔有掛牌/生效 (logs/withdrawn_pending.json) → 報。
    #     確認真的撤回就寫進 method_verified.json {cb: {"withdrawn": true}}。
    try:
        try:
            _ver8 = json.loads((HERE / 'method_verified.json').read_text(encoding='utf-8'))
        except FileNotFoundError:
            _ver8 = {}
        _cut8 = (datetime.now() - timedelta(days=150)).strftime('%Y-%m-%d')
        _dc8 = ('receipt_date', 'eff_date', 'fm_bid_start_date', 'fm_bid_end_date', 'fm_account_setup_date',
                'fm_conv_price_set_date', 'fm_eff_close_date', 'listing_date', 'fm_cb_first_date')
        _cols8 = {x[1] for x in conn.execute('PRAGMA table_info(issued)')}
        _c8, _n8, _ids8 = [], 0, []
        try:                                        # 各腳本判不準時記的 (db.note_withdrawn_pending)
            _pend8 = json.loads((HERE / 'logs' / 'withdrawn_pending.json').read_text(encoding='utf-8'))
        except FileNotFoundError:                   # 沒有檔 = 沒有待確認的 (平常就是這樣)
            _pend8 = {}
        except (OSError, ValueError) as _e8:        # 有檔但讀不到/壞掉 → 這輪撤回檢查不完整,舊的不算恢復 (2026-12-12 審查)
            _pend8 = {}
            unknown.add('withdrawn')
            info.append(f'withdrawn_pending.json 讀不到 ({_e8}),撤回檢查這輪不推恢復')
        _pcut8 = (datetime.now() - timedelta(days=30)).strftime('%Y-%m-%d')

        def _iso8(v):
            v = str(v or '').strip()[:10]
            return v if re.match(r'\d{4}-\d{2}-\d{2}$', v) else ''
        for r in conn.execute('''SELECT * FROM issued WHERE COALESCE(is_withdrawn,0)=1
                                 AND COALESCE(is_legacy,0)!=1''').fetchall():
            _n8 += 1
            _v = _ver8.get(r['cb_code'])
            if isinstance(_v, dict) and _v.get('withdrawn'):
                continue
            _wn = str(r['withdrawn_note'] or '')
            _ld, _fd = _iso8(r['listing_date']), _iso8(r['fm_cb_first_date'])
            _bd = _iso8(r['fm_board_decision_date'])
            _oth = [d for d in (_iso8(r[c]) for c in _dc8 if c in _cols8) if d]
            why = ''
            if _ld or _fd:
                why = f'有{" 掛牌日 " + _ld if _ld else ""}{" 首日成交 " + _fd if _fd else ""}'
            elif (_bd and _bd >= _cut8 and not ('海外' in _wn or 'ECB' in _wn)
                  and all(d <= _bd for d in _oth)):
                why = f'董事會日 {_bd} 是最新的日期' + (f' (其他日期 {min(_oth)}~{max(_oth)})' if _oth else '')
            _p = _pend8.get(r['cb_code'])
            if isinstance(_p, dict) and str(_p.get('last_seen', ''))[:10] >= _pcut8:
                # scan/rescan 判 unsure、TWSE 在排、券商檔有掛牌/生效 → 程式記下來的 (舊列沒日期、間隔太短、重複代號列
                #   這些上面兩條看不到;審查 12-07)
                why = (why + ';' if why else '') + f"{_p.get('source', '?')} {_p.get('last_seen', '')[5:16]}:{_p.get('why', '')}"
            if why:
                _c8.append(f"{r['cb_code']} {r['company'] or ''}: 標撤回 ({_wn[:20] or '沒寫原因'}),{why}")
                _ids8.append(str(r['cb_code']))
        info.append(f'撤回列生命跡象:撤回列 {_n8} 檔,可疑 {len(_c8)} 檔')
        if _c8:
            _iss('withdrawn', '⚠ 標成撤回的 CB 有新案跡象 (可能是撤回後重新決議沒接上,或撤回標錯;新案會被藏起來):\n     '
                          + '\n     '.join(_c8)
                          + '\n     ↳ 重新決議:db.revive_withdrawn_code(cx, cb, 董事會日) 再跑 board_attrs;'
                            '標錯:清 is_withdrawn 並在 note 留痕;真的撤回:method_verified.json 寫 {cb: {"withdrawn": true}}',
                 list(zip(_ids8, _c8)))
    except Exception as e:
        _iss('error_withdrawn', f'❌ 撤回列生命跡象檢查失敗: {e}')
        unknown.add('withdrawn')

    # C9. 官方有、DB 沒接上 (2026-12-11 永擎一 77111:TWSE 11-13 公告競拍、12-02 掛牌,issued 整列沒有,
    #     fetch_twse_* 只印 skip 四週;燿華三 23673 櫃買已列 12/16 掛牌、DB 掛牌日空 → 待掛牌 0 檔)。
    #     正常情況 fetch_twse_upcoming / sync_tpex_issue 會自動建檔、補日期;還報 = 自動處理被擋 (同公司有沒掛牌的列等)。
    try:
        sys.path.insert(0, str(HERE))
        import conv_sources as _CS9
        import db as _db9
        _t9 = _CS9.tpex_issue(max_age_h=24)
        _today9 = datetime.now().strftime('%Y-%m-%d')
        _cut9 = (datetime.now() - timedelta(days=60)).strftime('%Y-%m-%d')
        _c9, _ids9 = [], []
        if not _t9.get('rows'):
            unknown.add('official')                 # 櫃買資料是空的 → 這輪等於沒對帳
        for _cb, _r in sorted((_t9.get('rows') or {}).items()):
            _ld = str(_r.get('listing_date') or '')[:10]
            if not (_db9.is_cb_code(_cb) and str(_r.get('status') or '') == '2' and _ld):
                continue                            # 私募、交換債 (XXXX0N) 不算
            _row = conn.execute('SELECT company, listing_date, is_withdrawn, is_legacy FROM issued WHERE cb_code=?',
                                (_cb,)).fetchone()
            _dbld = str(_row['listing_date'] or '').strip()[:10] if _row else ''
            if not _row:
                if _ld >= _cut9:
                    _c9.append(f"{_cb} {_r.get('name') or ''}: 櫃買掛牌 {_ld},issued 沒有這檔")
                    _ids9.append(f'{_cb}~tpex_missing')
            elif (_ld >= _cut9 and re.fullmatch(r'\d{4}-\d{2}-\d{2}', _dbld)
                  and (datetime.strptime(_ld, '%Y-%m-%d') - datetime.strptime(_dbld, '%Y-%m-%d')).days > 365):
                _c9.append(f"{_cb} {_r.get('name') or ''}: 櫃買 {_ld} 掛牌的新檔,DB 這個代號還是 {_dbld} 掛牌的舊債"
                           f" (代號重用沒接上)")
                _ids9.append(f'{_cb}~reuse')
            elif (_ld >= _today9 and not int(_row['is_withdrawn'] or 0) and int(_row['is_legacy'] or 0) != 1
                  and str(_row['listing_date'] or '').strip()[:10] in ('', '未定')):
                _c9.append(f"{_cb} {_row['company'] or ''}: 櫃買已列掛牌 {_ld},DB 掛牌日空 (待掛牌看不到)")
                _ids9.append(f'{_cb}~listing_empty')
        for _u in conn.execute('''SELECT u.cb_code, u.company, u.auction_date FROM upcoming_auctions u
                                  LEFT JOIN issued i ON i.cb_code = u.cb_code
                                  WHERE i.cb_code IS NULL AND COALESCE(u.is_cancelled,0)=0''').fetchall():
            _c9.append(f"{_u['cb_code']} {_u['company'] or ''}: TWSE 即將開標 {_u['auction_date'] or ''},issued 沒有這檔")
            _ids9.append(f"{_u['cb_code']}~twse_missing")
        info.append(f'官方有 DB 沒接上:{len(_c9)} 檔' + (f' (櫃買資料 {_t9.get("fetched_at")}'
                                                         + (',快取過舊' if _t9.get('stale') else '') + ')'))
        if _c9:
            _iss('official', '❌ 官方 (TWSE 競拍/櫃買發行資料) 有、DB 沒接上 — 儀表板在途/待掛牌會漏:\n     '
                          + '\n     '.join(_c9)
                          + '\n     ↳ 多半是同公司已有沒掛牌的暫定列、代號沒對上 (db.create_official_row 不敢自動建);'
                            '人工對號後跑 sync_tpex_issue.py / fetch_twse_upcoming.py',
                 list(zip(_ids9, _c9)))
    except Exception as e:
        _iss('error_official', f'❌ 官方對帳 (C9) 檢查失敗: {e}')
        unknown.add('official')

    # D. 在途案缺欄
    tot = conn.execute('''SELECT COUNT(*) c FROM issued
        WHERE (is_legacy IS NULL OR is_legacy!=1) AND (is_withdrawn IS NULL OR is_withdrawn!=1)
          AND fm_board_decision_date >= date('now','-120 days')''').fetchone()['c']
    noeff = conn.execute('''SELECT COUNT(*) c FROM issued
        WHERE (is_legacy IS NULL OR is_legacy!=1) AND (is_withdrawn IS NULL OR is_withdrawn!=1)
          AND fm_board_decision_date >= date('now','-120 days')
          AND (eff_date IS NULL OR eff_date='')''').fetchone()['c']
    if tot:
        info.append(f'近 120 天在途案 {tot} 檔,其中缺生效日 {noeff} 檔 ({noeff/tot*100:.0f}%)')

    # 摘要
    log('=' * 56)
    log('CB 新案覆蓋率稽核')
    log('=' * 56)
    for i in info:
        log(f'  · {i}')
    log('')
    if issues:
        log(f'🔴 發現 {len(issues)} 個問題:')
        for x in issues:
            log(f'  {x}')
    else:
        log('✅ 一切正常')
    conn.close()

    # 🔴 2026-11-15 三審:TG 用 HTML 模式,issues/info 是動態文字 (例外訊息、券商檔原文…)。
    #    裡面只要有一個裸 '<' (C7 曾寫「<5% 可能是除權息」) Telegram 就整則 400 退回,
    #    同一則的斷源/掃描逾時/C6 衝突告警一起消失,而且每晚重複。→ 動態文字一律先跳脫 (format_tg / tg_render_* 裡做)。
    if args.always and not args.quiet:
        # 測試用:不看狀態,整份推一則 (不記狀態,不影響之後的「壞一次推一次」)
        try:
            from notify_tg import send_alert
            ok = send_alert(format_tg(issues, info))
            log(f'TG 通知 (--always 整份): {"已送出" if ok else "送出失敗"}')
        except Exception as e:
            log(f'[WARN] TG 通知失敗: {e}')
    elif not args.quiet:
        try:
            r_new, r_res, n_cur = tg_sync(issues, tags, unknown, keep_keys)
            _s = lambda r: '沒有' if r is None else ('已送出' if r else '送出失敗 (下一輪再推)')
            log(f'TG 通知: 新問題 {_s(r_new)} · 恢復 {_s(r_res)} · 目前異常 {n_cur} 項 (推過的不重推)'
                + (f' · 這輪沒檢查到: {",".join(sorted(unknown))}' if unknown else ''))
        except Exception as e:
            log(f'[WARN] TG 通知失敗: {e}')

    return 1 if issues else 0


if __name__ == '__main__':
    sys.exit(main())
