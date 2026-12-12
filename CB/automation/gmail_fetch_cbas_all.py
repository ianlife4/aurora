#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
從 Gmail 一次抓 6 家券商 CBAS 報價 xlsx + 元富初級市場 xlsx。

GAS 死透後的本機替代,涵蓋:
  - 富邦      joyce.ycy.wang@fubon.com         (週五 14:14)
  - 永豐金    cbas@sinopac.com                 (週一上午)
  - 元大      SP.derivatives.brk@yuanta.com    (週四五 16:10,金融交易部)
  - 元大債券  MaychiLiao@yuanta.com            (週一早上,債券部 廖筱琪;2026-11-03 起)
  - 統一證    PSC.CBAS@uni-psg.com             (週一 14:xx)
  - 群益      cbas888@capital.com.tw           (週一 13:38)
  - 台新元富  wnhuang@masterlink.com.tw        (元富債券部黃婉濃 - 台新元富合併)
  - 元富初級  wnhuang@masterlink.com.tw        (1150430_CB初級市場資訊.xlsx 同寄件人)

附件直接落到 cbas-template/CB報/ → 跑 build_html → push aurora 整套自動。

執行:
  py -3.12 gmail_fetch_cbas_all.py              # 最近 14 天
  py -3.12 gmail_fetch_cbas_all.py --days 30    # 最近 30 天
  py -3.12 gmail_fetch_cbas_all.py --dry-run    # 看清單不下載
  py -3.12 gmail_fetch_cbas_all.py --build      # 抓完跑 build + push aurora
"""
import argparse
import base64
import io
import json
import re
import subprocess
import sys
import time
from datetime import date, datetime, timedelta
from pathlib import Path

if sys.stdout.encoding != 'utf-8':
    sys.stdout = io.TextIOWrapper(sys.stdout.buffer, encoding='utf-8', errors='replace')

BASE_DIR = Path(__file__).parent
CBAS_DROP_DIR = Path(r'C:\Users\J.Chun\Desktop\stock-dash\cbas-template\CB報')
TOKEN_PATH = BASE_DIR / 'token.json'
CREDS_PATH = BASE_DIR / 'credentials.json'
LOG_PATH = BASE_DIR / 'gmail_fetch_cbas_all.log'
STATE_PATH = BASE_DIR / 'logs' / 'cbas_gmail_state.json'   # 連續失敗次數 / 已推過的告警 (2026-11-17)

SCOPES = ['https://www.googleapis.com/auth/gmail.readonly']

# 寄件人 + 主旨關鍵字 + 附件檔名過濾 — 每家
BROKER_RULES = [
    {
        'name': '富邦',
        'sender': 'joyce.ycy.wang@fubon.com',
        'subject_kw': '',  # 富邦主旨變化大,不過濾
        'filename_re': re.compile(r'富邦.*\.xlsx?$', re.I),
    },
    {
        # 2026-11-17:永豐金兩個寄件人輪流寄同一份報價 (主旨「永豐金證券資產交換選擇權報價 YYYY-MMDD」,
        #   附件同名) — cbas@ 跟可轉債交易部 ssupin.pai@。舊規則只認 cbas@ → 08-31/09-07/10-12/10-19/10-27
        #   那幾週全漏抓 (Gmail 篩選器也只認 cbas@,那些信沒被貼 CB 標籤)。
        'name': '永豐金',
        'senders': ['cbas@sinopac.com', 'ssupin.pai@sinopac.com'],
        'subject_kw': '',
        'filename_re': re.compile(r'永豐.*OPTION.*\.xlsx?$|永豐.*CBAS.*\.xlsx?$', re.I),
    },
    {
        # 元大【金融交易部】:主旨「元大證券金融交易部CB資產交換選擇權報價表_YYYY/MM/DD」,附件 CBAS報價表YYYYMMDD.xlsx
        'name': '元大',
        'sender': 'SP.derivatives.brk@yuanta.com',
        'subject_kw': '',
        'filename_re': re.compile(r'CBAS報價表.*\.xlsx?$', re.I),
    },
    {
        # 元大【債券部】(廖筱琪 債券三組 商品行銷科):每週一早上寄「元大證券選擇權報價單YYYYMMDD-債券部」
        #   (也出現過「…人工報價單…」「…-債券部(電話下單)」),附件「元大證選擇權報價單YYYYMMDD.xlsx」
        #   或「元大證選擇權YYYYMMDD.xlsx」。跟金融交易部是兩個部門、兩份報價 (同檔債券部百元報價貴 ~0.7、
        #   折現率高 ~0.5 點,但多報 30 幾檔) → 獨立一家「元大債券」。
        #   2026-11-03 以前她被掛在上面「元大」的寄件人裡,但檔名只認 CBAS報價表 → 一封都沒抓到。
        #   同一個寄件人還會寄「競拍結果」「CB市場資訊週報」,靠檔名過濾。
        'name': '元大債券',
        'sender': 'MaychiLiao@yuanta.com',
        'subject_kw': '',
        'filename_re': re.compile(r'^元大證選擇權.*\d{8}.*\.xlsx?$', re.I),
    },
    {
        'name': '統一證',
        'sender': 'PSC.CBAS@uni-psg.com',
        'subject_kw': 'CBAS報價',
        'filename_re': re.compile(r'CB發行.*統一.*\.xlsx?$|統一.*CBAS.*\.xlsx?$', re.I),
    },
    {
        'name': '群益',
        'sender': 'cbas888@capital.com.tw',
        'subject_kw': '',
        'filename_re': re.compile(r'群益.*CBAS.*\.xlsx?$|群益.*選擇權.*\.xlsx?$', re.I),
    },
    {
        # 台新元富: 寄件人已換人 → joychen@tssco.com.tw (台新綜合證券 債券處 陳巧英),每週一寄,
        #   主旨「台新證券 YYYYMMDD OPTION參考報價」,附件仍是 xls option 報價表。
        #   (舊 masterlink 黃婉濃 已停寄;2026 上半年一度只見 jpg/pdf 而誤判「停用」,
        #    害檔案卡在 2026-05-04 三個月沒更新 — 2026-07-27 用戶提供 mail 截圖後修正。)
        # 2026-12-11:11-09 起又換成 BON.CBAS.BO@tssco.com.tw (群組信箱),週五寄下週一的報價,
        #   主旨「台新證券 YYYYMMDD (CB) OPTION 參考報價」,附件「YYYYMMDD 台新證券option報價表.xlsx」
        #   (同封另附「115MMDD_CB 初級市場資訊.xlsx」,檔名不符本規則、不會抓)。12-07 那份 80 檔與朋友表「元富」分頁逐檔相同。
        #   joychen 07-27 之後在信箱裡 0 封;舊寄件人留著不礙事。
        'name': '台新元富',
        'senders': ['BON.CBAS.BO@tssco.com.tw', 'joychen@tssco.com.tw', 'wnhuang@masterlink.com.tw'],
        'subject_kw': '',
        'filename_re': re.compile(r'台新.*option.*\.xlsx?$|台新.*OPTION.*\.xlsx?$', re.I),
    },
    {
        # 元富初級市場: 2026 起改夾在 富邦 王鈺媜 mail,檔名變 CB初級市場資訊YYYYMMDD.xlsx
        'name': '元富初級',
        'senders': ['joyce.ycy.wang@fubon.com', 'wnhuang@masterlink.com.tw'],
        'subject_kw': '',
        'filename_re': re.compile(r'CB初級市場資訊.*\.xlsx?$|\d+_CB初級市場.*\.xlsx?$', re.I),
    },
]


def log(msg):
    ts = datetime.now().strftime('%Y-%m-%d %H:%M:%S')
    line = f'[{ts}] {msg}'
    print(line, flush=True)
    try:
        with open(LOG_PATH, 'a', encoding='utf-8') as f:
            f.write(line + '\n')
    except Exception:
        pass


def _short(e, n=160):
    return ' '.join(str(e).split())[:n]


def _state_load():
    try:
        return json.loads(STATE_PATH.read_text(encoding='utf-8'))
    except (OSError, ValueError):
        return {}


def _state_save(st):
    try:
        STATE_PATH.parent.mkdir(exist_ok=True)
        tmp = STATE_PATH.with_suffix('.tmp')
        tmp.write_text(json.dumps(st, ensure_ascii=False, indent=1), encoding='utf-8')
        tmp.replace(STATE_PATH)
    except OSError as e:
        log(f'  (狀態檔寫不進去: {e})')


def _tg(text, silent=False):
    """推 TG (notify_tg.send_tg,原 bot、原 chat;失敗不 raise)。回 True = 送出。silent = 不響鈴 (每日摘要沒新東西時)。"""
    try:
        from notify_tg import send_tg
        return send_tg(text, silent=silent)
    except Exception as e:
        log(f'  (TG 推播失敗: {e})')
        return False


# ── 系統警報:壞一次推一次、恢復推一次 (2026-12-12 TG 通知整理第 2 批) ──────────────────────
#   走 notify_tg → tg_route 警報線 (失敗退回原 bot)。key 一律 cb:cbas:...,狀態在 logs/tg_alert_items.json。
#   原本「同一種同一天推一次」(斷好幾天就每天推) → 改成「這次斷線推一次,恢復推一次」;連 2 輪才算壞的去抖照舊。
#   舊的 alerted / friend_alerted / stale_alerted 欄位照寫 (留著,不再拿來決定推不推)。
S_GMAIL, S_FRIEND, S_STALE, S_PUBLISH, S_WARN = ('cb:cbas:gmail', 'cb:cbas:friend', 'cb:cbas:stale',
                                                 'cb:cbas:publish', 'cb:cbas:build_warn')


def _ntg():
    try:
        import notify_tg
        return notify_tg if hasattr(notify_tg, 'alert_item') else None
    except Exception as e:
        log(f'  (notify_tg 載入失敗: {e})')
        return None


def _alert_once(scope, key, text, line=''):
    """回 True = 送出 (並記成異常)、None = 這次異常之前推過、False = 送不出去。notify_tg 沒有新函式 → 照舊直接推。"""
    n = _ntg()
    if n:
        try:
            return n.alert_item(scope, key, text, line)
        except Exception as e:
            log(f'  (警報狀態處理失敗,改直接推: {e})')
    return _tg(text)


def _recover(scope, text, keys=None):
    """scope 有記著的異常才推 [恢復] (text 可以是 callable(resolved) -> str)。回 None = 本來就沒異常。"""
    n = _ntg()
    if n:
        try:
            return n.recover_items(scope, text, keys)
        except Exception as e:
            log(f'  (恢復狀態處理失敗: {e})')
    return None


def _migrate_alert_state():
    """上線那輪:舊狀態檔裡「這次異常已經推過」的,記進新狀態 (不發送),免得上線就重推一輪。"""
    n = _ntg()
    if not n:
        return
    try:
        st = _state_load()
        al = st.get('alerted') or {}
        n.seed_items(S_GMAIL, {f'{S_GMAIL}:{k}': f'Gmail 抓檔 {k} 失敗 (舊狀態)' for k in al
                               if k in ('auth', 'network', 'partial')})
        if int(st.get('friend_fail') or 0) >= 2 and st.get('friend_alerted'):
            n.seed_items(S_FRIEND, {S_FRIEND: '朋友報價表抓不到 (舊狀態)'})
        n.seed_items(S_STALE, {f'{S_STALE}:{b}': f'{b}：最新 {v}' for b, v in (st.get('stale_alerted') or {}).items()})
    except Exception as e:
        log(f'  (舊警報狀態搬移失敗: {e})')


def _record_fail(msg, kind, record=True):
    """抓檔整輪失敗:寫 log、記連續失敗次數、該推就推 TG (不結束程式;呼叫端決定何時 exit)。
    🔴 2026-11-17:11-10~11-16 連 4 輪都死在 token 刷新,錯誤其實是網路層 (SSL EOF / 10053 連線被中止,
       筆電剛喚醒 10~20 分鐘網路不穩),舊訊息卻寫「可能過期被吊銷 → 跑 setup_gmail.py」,而且只寫進 log
       → 券商檔整批停 8 天沒人知道。
    kind=auth 第一次就推;kind=network 連 2 輪才推 (偶發一次下一輪會自己好)。同一種這次斷線只推一次,恢復推一則 (2026-12-12)。
    record=False (--dry-run):只寫 log,不動狀態檔、不推 TG — dry-run 是唯讀驗證,不能灌計數器或發假告警。"""
    log(msg)
    if not record:
        return
    st = _state_load()
    st['consec_fail'] = int(st.get('consec_fail') or 0) + 1
    st.setdefault('first_fail', datetime.now().isoformat(timespec='seconds'))
    st['last_err'] = msg[:300]
    st['last_kind'] = kind
    today = date.today().isoformat()
    alerted = st.get('alerted') or {}
    # 2026-12-12 第 2 批:同一種 (授權/網路) 這次斷線只推一次 (以前一天一次),恢復時 _mark_ok 推 [恢復]
    if kind == 'auth' or st['consec_fail'] >= 2:
        if kind == 'auth':
            head, todo = 'Gmail 授權失效，券商報價檔停止更新', '在 ProArt 跑 setup_gmail.py 重新授權（Gmail 唯讀）'
        else:
            head = f'連續 {st["consec_fail"]} 輪連不上 Gmail，券商報價檔停止更新'
            todo = '先不用處理，下一輪排程會自動重試；一直失敗再查 ProArt 網路'
        if _alert_once(S_GMAIL, f'{S_GMAIL}:{kind}',
                       _alert_text(head, todo, [f'從 {_mdhm(st["first_fail"])} 開始',
                                                f'錯誤：{msg}',
                                                '影響：CBAS 站和轉換價的券商來源都停在舊檔']), head):
            alerted[kind] = today
    st['alerted'] = alerted
    _state_save(st)


def _fail(msg, kind, record=True):
    _record_fail(msg, kind, record)
    sys.exit(1)


def _html(s):
    return str(s).replace('&', '&amp;').replace('<', '&lt;').replace('>', '&gt;')


# ── TG 排版 (2026-12-12 排版統一):第一行結論、空一行、一項一行;警報固定
#    「[警報] CBAS M/D:一句話」/ 空行 /「要做什麼:…」/ 細節;恢復「[恢復] CBAS M/D:一句話」。
#    emoji 只留 🔴 🟡 ✅ 當燈號。何時推、推幾則、推到哪都沒改。
def _md(d=None):
    d = d or date.today()
    return f'{d.month}/{d.day}'


def _mdhm(iso):
    """'2026-12-11T18:00:03' → '12/11 18:00' (解析不了就原樣前 16 字)"""
    try:
        t = datetime.fromisoformat(str(iso))
        return f'{t.month}/{t.day} {t:%H:%M}'
    except (TypeError, ValueError):
        return str(iso or '?')[:16]


def _alert_text(head, todo='', details=(), tag='警報'):
    """[警報]/[恢復] 訊息。head/todo/details 都是純文字 (這裡跳脫);details 一項一行。"""
    lines = [f'<b>[{tag}] CBAS {_md()}：{_html(head)}</b>', '']
    if todo:
        lines.append('要做什麼：' + _html(todo))
    lines += [_html(x) for x in details if x]
    while lines and lines[-1] == '':
        lines.pop()
    return '\n'.join(lines)


def _mark_ok():
    """整輪沒有任何券商失敗才叫這個:失敗計數歸零,之前推過告警就推「恢復」。"""
    st = _state_load()
    n = int(st.get('consec_fail') or 0)
    if n:
        log(f'  (前面連續失敗 {n} 輪,這輪恢復)')
    # 推過 Gmail 警報 (授權/網路/部分券商) 才推一則 [恢復];狀態在 cb:cbas:gmail (第 2 批)
    _recover(S_GMAIL, _alert_text('Gmail 抓檔恢復，這輪各家都正常', '',
                                  [f'前面連續失敗 {n} 輪' if n else '',
                                   f'前面部分券商失敗 {st.get("partial_fail")} 輪' if st.get('partial_fail') else '',
                                   f'從 {_mdhm(st.get("first_fail"))} 開始' if st.get('first_fail') else ''],
                                  tag='恢復'))
    st.update({'consec_fail': 0, 'partial_fail': 0, 'last_ok': datetime.now().isoformat(timespec='seconds')})
    for k in ('first_fail', 'last_err', 'last_kind', 'alerted', 'alerted_day', 'partial_errs'):
        st.pop(k, None)
    _state_save(st)


def _mark_partial(errs):
    """有券商失敗、但不是每家都失敗:不歸零整輪失敗計數、不推「恢復」;連 2 輪部分失敗就推一次列出券商。
    (審查:7/8 家斷線也算成功、還推「已正常」的話,斷斷續續的網路永遠不會告警。)"""
    st = _state_load()
    st['partial_fail'] = int(st.get('partial_fail') or 0) + 1
    st.setdefault('first_fail', datetime.now().isoformat(timespec='seconds'))
    st['partial_errs'] = errs[:12]
    today = date.today().isoformat()
    alerted = st.get('alerted') or {}
    if st['partial_fail'] >= 2:
        if _alert_once(S_GMAIL, f'{S_GMAIL}:partial',
                       _alert_text(f'連續 {st["partial_fail"]} 輪有券商查信失敗',
                                   '先不用處理，其他家正常，失敗的這幾家下一輪會往回補抓 14 天；一直失敗再查',
                                   [_short(e, 120) for e in errs[:8]]
                                   + ([f'另 {len(errs) - 8} 家'] if len(errs) > 8 else [])),
                       '部分券商查信失敗'):
            alerted['partial'] = today
    st['alerted'] = alerted
    _state_save(st)
    # 2026-12-12 審查:這輪 Gmail 連得上 (只是部分券商失敗) → 之前推過的「授權失效／連不上」算恢復,
    #   推一則 [恢復] 並清掉 (不然下一次斷線會被當成「同一次斷線推過了」而漏推)。部分失敗本身另外追蹤。
    _recover(S_GMAIL, _alert_text('Gmail 連線恢復', '',
                                  ['這輪連得上 Gmail；有部分券商查信失敗，那部分另外追蹤（連 2 輪才報）'], tag='恢復'),
             keys=[f'{S_GMAIL}:auth', f'{S_GMAIL}:network'])


def _oauth_rejected(e):
    """RefreshError 是不是 Google 用 OAuth JSON 明確拒絕 (invalid_grant 等)。
    google-auth 2.50:_handle_error_response 丟 RefreshError(details, response_data),JSON 解得開時
    response_data 是 dict;HTML 錯誤頁 (502/407 proxy) 是字串 → 那不是授權問題。"""
    return len(e.args) > 1 and isinstance(e.args[1], dict)


def _is_auth_err(e):
    """查信時的例外是不是授權/權限問題 (要人處理),而不是網路 (會自己好)。"""
    try:
        from googleapiclient.errors import HttpError
        if isinstance(e, HttpError):
            status = getattr(getattr(e, 'resp', None), 'status', None)
            text = str(e).lower()
            if status == 401 or (status == 403 and 'rate' not in text and 'quota' not in text):
                return True
    except ImportError:
        pass
    try:
        from google.auth.exceptions import RefreshError
        if isinstance(e, RefreshError) and not getattr(e, 'retryable', False) and _oauth_rejected(e):
            return True
    except ImportError:
        pass
    return False


# token 刷新遇到網路層錯誤的重試間隔 (秒)。排程常在筆電剛喚醒時補跑,實測喚醒後網路要 5~6 分鐘才穩
# (11-15 13:34 連上、13:44 才真正通) → 等 0/30/90/180 秒,每次連線上限 REFRESH_TIMEOUT 秒。
REFRESH_WAITS = (0, 30, 90, 180)
REFRESH_TIMEOUT = 30


def get_gmail_service(dry_run=False):
    try:
        from google.auth.exceptions import RefreshError
        from google.auth.transport.requests import Request
        from google.oauth2.credentials import Credentials
        from googleapiclient.discovery import build
    except ImportError:
        sys.exit('缺 google API 套件:py -3.12 -m pip install -r requirements.txt')

    class _TimeoutRequest(Request):
        """google-auth 刷新時不帶 timeout → 預設 120 秒;改 30 秒,重試總時間才有上限。"""
        def __call__(self, *a, **k):
            k.setdefault('timeout', REFRESH_TIMEOUT)
            return super().__call__(*a, **k)

    rec = not dry_run
    if not TOKEN_PATH.exists():
        _fail('找不到 token.json → 要跑 setup_gmail.py 重新授權', kind='auth', record=rec)

    try:
        creds = Credentials.from_authorized_user_file(str(TOKEN_PATH), SCOPES)
    except (ValueError, OSError) as e:      # token.json 損壞/讀不到:舊版直接崩,沒告警也沒摘要 (12-11 審查)
        _fail(f'token.json 讀不了 ({_short(e)}) → 要跑 setup_gmail.py 重新授權', kind='auth', record=rec)
    if creds.expired and creds.refresh_token:
        last = None
        for i, wait in enumerate(REFRESH_WAITS):
            if wait:
                log(f'  token 刷新連不到 Google,{wait} 秒後重試 ({i}/{len(REFRESH_WAITS) - 1}): {_short(last)}')
                time.sleep(wait)
            try:
                creds.refresh(_TimeoutRequest())
                last = None
                break
            except RefreshError as e:
                if getattr(e, 'retryable', False) or not _oauth_rejected(e):
                    # Google 端暫時性錯誤 (5xx),或回的不是 OAuth JSON (502/407 的 HTML 錯誤頁 — google-auth 也丟
                    # retryable=False 的 RefreshError,審查實測) → 當網路問題重試,別誤報成授權失效
                    last = e
                    continue
                # Google 明確拒絕 (invalid_grant 等) = 授權真的失效/被吊銷,重試沒用
                _fail(f'Gmail 授權失效 (Google 拒絕刷新: {_short(e)}) → 要跑 setup_gmail.py 重新授權',
                      kind='auth', record=rec)
            except Exception as e:                      # TransportError:SSL EOF / 10053 連線被中止 / 逾時
                last = e
        if last is not None:
            _fail(f'連不到 Google (token 刷新試 {len(REFRESH_WAITS)} 次都失敗: {_short(last)})。'
                  f'不是授權問題 (不用重跑 setup_gmail.py),是當下網路不穩/剛喚醒;下一輪排程會再試',
                  kind='network', record=rec)
        # 刷新成功才寫檔,而且跟上面的重試分開:寫檔失敗 (被鎖) 不是網路問題,記憶體裡的 creds 這輪照用
        try:
            tmp = TOKEN_PATH.with_suffix('.json.tmp')
            tmp.write_text(creds.to_json())
            tmp.replace(TOKEN_PATH)
        except OSError as e:
            log(f'  ⚠ token 已刷新但寫不回 token.json ({e});這輪照常抓,下輪會再刷新一次')
    return build('gmail', 'v1', credentials=creds)


API_RETRIES = 3     # googleapiclient execute(num_retries):連線中斷 / SSL / 5xx / 429 自動退避重試


def search_messages(service, query):
    msgs = []
    page = None
    while True:
        resp = service.users().messages().list(
            userId='me', q=query, maxResults=100, pageToken=page
        ).execute(num_retries=API_RETRIES)
        msgs.extend(resp.get('messages', []))
        page = resp.get('nextPageToken')
        if not page:
            break
    return msgs


def walk_parts(payload, out):
    fname = payload.get('filename', '')
    if fname:
        att_id = payload.get('body', {}).get('attachmentId')
        size = payload.get('body', {}).get('size', 0)
        if att_id:
            out.append({
                'filename': fname, 'attachment_id': att_id, 'size': size,
                'mime': payload.get('mimeType', ''),
            })
    for part in payload.get('parts', []):
        walk_parts(part, out)


def get_attachments(service, msg_id):
    msg = service.users().messages().get(userId='me', id=msg_id, format='full').execute(num_retries=API_RETRIES)
    headers = {h['name']: h['value'] for h in msg['payload'].get('headers', [])}
    atts = []
    walk_parts(msg['payload'], atts)
    return atts, headers.get('Subject', ''), headers.get('Date', '')


def download_attachment(service, msg_id, attachment_id, dest):
    att = service.users().messages().attachments().get(
        userId='me', messageId=msg_id, id=attachment_id
    ).execute(num_retries=API_RETRIES)
    data = base64.urlsafe_b64decode(att['data'])
    dest.write_bytes(data)
    return len(data)


def fetch_broker(service, rule, days, dry_run):
    """單家券商抓最近 N 天,回 (new_files, skipped)"""
    senders = rule.get('senders') or [rule['sender']]
    after = (datetime.now() - timedelta(days=days)).strftime('%Y/%m/%d')

    # 合併多寄件人到一個 OR query
    sender_q = ' OR '.join(f'from:{s}' for s in senders)
    sub_q = f' subject:"{rule["subject_kw"]}"' if rule.get('subject_kw') else ''
    query = f'({sender_q}){sub_q} has:attachment after:{after}'

    msgs = search_messages(service, query)
    log(f'  {rule["name"]:8s} · {len(msgs):>3d} 封 mail · q="{query[:80]}..."')

    new_files = []
    skipped = 0
    failed = 0

    # 按 mail 日期排序(新→舊),只挑「不存在的最新 xlsx 各一」
    msgs_with_meta = []
    for m in msgs:
        try:
            atts, subject, date = get_attachments(service, m['id'])
            msgs_with_meta.append({'id': m['id'], 'atts': atts, 'subject': subject, 'date': date})
        except Exception as e:
            failed += 1
            log(f'    [ERR] {m["id"]}: {e}')
    # Gmail date 字串可能不 sortable,改用 internalDate
    msgs_with_meta.sort(key=lambda x: x['date'], reverse=True)

    for meta in msgs_with_meta:
        for a in meta['atts']:
            fname = a['filename']
            if not rule['filename_re'].search(fname):
                continue
            dest = CBAS_DROP_DIR / fname
            if dest.exists():
                if dest.stat().st_size == a['size']:
                    skipped += 1
                    continue
                # 大小不同 → 重抓
            if dry_run:
                log(f'    DRY {fname} ({a["size"]:,}b)')
                new_files.append(fname)
                continue
            try:
                size = download_attachment(service, meta['id'], a['attachment_id'], dest)
                log(f'    [OK] {fname} ({size:,}b)')
                new_files.append(fname)
            except Exception as e:
                log(f'    [ERR] {fname}: {e}')
                failed += 1

    return new_files, skipped, failed


CBAS_DIR = Path(r'C:\Users\J.Chun\Desktop\stock-dash\cbas-template')


def friend_sheet_changed():
    """朋友的 Option報價表 (Google 試算表) 內容有沒有更新 — 它跟券商寄信是兩回事,沒新信的日子也可能更新。
    比的是【解析後的報價+報價日】,不是 xlsx 位元組 (每次匯出 zip 內時間戳都不同,比位元組會天天誤判)。
    🔒 唯讀:只 GET 公開匯出網址到暫存檔,比完就刪。抓不到回 False (不觸發 build)。"""
    import json as _json
    try:
        if str(CBAS_DIR) not in sys.path:
            sys.path.insert(0, str(CBAS_DIR))
        import friend_sheet as FS
        cur = CBAS_DIR / 'CB報' / '_friend_option_sheet.xlsx'
        chk = CBAS_DIR / 'CB報' / '_friend_option_sheet.check.xlsx'
        ok, msg = FS.fetch(chk)
        if not ok:
            log(f'朋友 Option報價表: 抓不到 ({msg}),略過')
            _friend_fetch_result(False, msg)
            return False
        _friend_fetch_result(True)
        def sig(p):
            return _json.dumps({b: (r.get('date'), r.get('quotes')) for b, r in FS.load(p).items()},
                               sort_keys=True, ensure_ascii=False, default=str)
        changed = (not cur.exists()) or sig(chk) != sig(cur)
        try:
            chk.unlink()
        except OSError:
            pass
        log(f'朋友 Option報價表: {"有更新 → 要重建" if changed else "沒變"}')
        if changed:
            _note_today_new(friend=True)
        return changed
    except Exception as e:
        log(f'朋友 Option報價表 檢查失敗: {e}')
        _friend_fetch_result(False, _short(e))
        return False


def _friend_fetch_result(ok, msg=''):
    """朋友表連續抓不到 2 輪 → 推 TG (一天一次)。抓到就歸零。
    (2026-11-17 架構盤點:12 家裡 6 家只靠朋友表,但下載失敗/權限被改原本只寫 log。)"""
    st = _state_load()
    if ok:
        if st.get('friend_fail'):
            st['friend_fail'] = 0
            _state_save(st)
        # 推過「抓不到」才推一則 [恢復] (2026-12-12 第 2 批)
        _recover(S_FRIEND, _alert_text('朋友報價表恢復抓取', '', [], tag='恢復'))
        return
    st['friend_fail'] = int(st.get('friend_fail') or 0) + 1
    today = date.today().isoformat()
    # 獨立欄位,不放 alerted:_mark_ok (Gmail 那條恢復) 會清掉 alerted,不能連朋友表的「今天推過」一起清 (審查)
    if st['friend_fail'] >= 2:
        if _alert_once(S_FRIEND, S_FRIEND,
                       _alert_text(f'朋友報價表連續 {st["friend_fail"]} 輪抓不到',
                                   '確認朋友的試算表分享權限或網址有沒有改（我們只用公開匯出網址唯讀，不碰他的表）',
                                   [f'錯誤：{msg}',
                                    '影響：只靠朋友表的 6 家（台新元富、第一金、國票、大展證、康和、凱基）會停在舊報價']),
                       '朋友報價表抓不到'):
            st['friend_alerted'] = today
    _state_save(st)


# ── 報價停更偵測 (2026-11-17) ────────────────────────────────────────────
# 教訓:台新 07-27 換寄件人、群益 09 月改 xlsx、11-10~16 抓檔連續失敗 → 每次都是「某家報價好幾週沒更新」
# 只寫在 log、沒人發現。看的是【站上實際用的報價日】(cbas_data.json 的 sources,直接收信或朋友表取新的,
# 跟 build.py 合併結果一致),只靠朋友表的券商也一起盯;超過 STALE_DAYS 天就推 TG。
# 同一家停在同一個日期只推一次 (有新報價就清掉,之後再停會再推)。
STALE_DAYS = 10
# 這幾份直接檔除了報價還餵別的資料 (朋友表補不到) → 直接檔本身也要盯,不管報價是不是被朋友表補新了
DIRECT_REQUIRED = {
    '統一證': '已發行CB資料/近期賣回/ASO 停轉/轉換價券商來源',
    '元大債券': '全市場行情表 (未拆解清單)',
    '元富初級': '初級市場 (詢圈/競拍/董事會)',
}
# 直接檔比對共用 BROKER_RULES 的 filename_re,只補一個例外:
STALE_EXCLUDE = {'元大': re.compile('統一')}   # 元大的「CBAS報價表」也會比中「CB發行資訊與CBAS報價表_統一證_」


def _file_report_date(name):
    """檔名裡的報價日:20261116 / 2026-1102 (永豐金) / 民國 1151116 (群益) / 1150430_ (初級)。"""
    m = re.search(r'(20\d{2})-?(\d{2})(\d{2})(?!\d)', name)
    if m:
        y, mo, d = int(m.group(1)), int(m.group(2)), int(m.group(3))
    else:
        m = re.search(r'(?<!\d)(1\d{2})(\d{2})(\d{2})(?!\d)', name)
        if not m:
            return None
        y, mo, d = int(m.group(1)) + 1911, int(m.group(2)), int(m.group(3))
    try:
        return date(y, mo, d)
    except ValueError:
        return None


def _newest_direct_files():
    """CB報/ 裡每條 BROKER_RULES 最新直接檔 → {券商: (date, 檔名)}。"""
    newest = {}
    for p in CBAS_DROP_DIR.iterdir():
        if not p.is_file():
            continue
        for r in BROKER_RULES:
            b, ex = r['name'], STALE_EXCLUDE.get(r['name'])
            if r['filename_re'].search(p.name) and not (ex and ex.search(p.name)):
                d = _file_report_date(p.name)
                if d and (b not in newest or d > newest[b][0]):
                    newest[b] = (d, p.name)
    return newest


def _site_sources():
    """上次 build 的 cbas_data.json → (sources, broker_counts);讀不到回 (None, None)。"""
    try:
        d = json.loads((CBAS_DIR / 'cbas_data.json').read_text(encoding='utf-8'))
        return (d.get('sources') or {}), (d.get('broker_counts') or {})
    except (OSError, ValueError) as e:
        log(f'  (停更檢查讀不到 cbas_data.json: {e} → 只看直接檔)')
        return None, None


def _iso_date(v):
    try:
        return date.fromisoformat(str(v)[:10])
    except (TypeError, ValueError):
        return None


_SITE_OK = [True]          # 最近一次 stale_entries 有沒有讀到 cbas_data.json (check_stale 判斷「這輪沒檢查到」用)


def stale_entries():
    """要盯的每一項 → {名稱: (date|None, 說明)}。
    ① 站上有報價的每家券商:用 cbas_data.json sources 的報價日 (直接收信或朋友表,build 已取新的那份);
    ② DIRECT_REQUIRED 的直接檔 (餵報價以外的資料,朋友表補不到);
    ③ 有 Gmail 規則、站上卻沒有這家 (例如解析 0 筆、或朋友表也沒有) → 看直接檔。"""
    newest = _newest_direct_files()
    src, counts = _site_sources()
    _SITE_OK[0] = counts is not None
    out = {}
    if counts is not None:
        for b in counts:
            s = src.get(b) or {}
            how = '朋友表' if s.get('via') == 'friend' else '直接收信'
            dd = newest.get(b)
            if how == '朋友表' and dd:
                how += f';直接收信停在 {dd[0].isoformat()}'
            out[b] = (_iso_date(s.get('date')), how)
    for name, why in DIRECT_REQUIRED.items():
        d, fn = newest.get(name, (None, None))
        out[f'{name}直接檔'] = (d, f'{fn or "沒有檔"} → {why}')
    for r in BROKER_RULES:
        b = r['name']
        if b in out or b in DIRECT_REQUIRED:
            continue
        d, fn = newest.get(b, (None, None))
        out[b] = (d, f'直接收信 {fn or "沒有檔"}' + ('' if counts is None else ' (站上沒有這家)'))
    return out


def check_stale(partial=None):
    today = date.today()
    try:
        entries = stale_entries()
    except OSError as e:
        log(f'  (停更檢查失敗: {e})')
        return
    st = _state_load()
    sent = st.get('stale_alerted') or {}
    stale, lines, tg_line = {}, [], {}
    for name, (d, how) in entries.items():
        age = (today - d).days if d else None
        if age is None or age > STALE_DAYS:
            stale[name] = d.isoformat() if d else 'none'
            lines.append(f'{name} 最新 {d.isoformat()} ({age} 天,{how})' if d else f'{name} 沒有資料 ({how})')
            _how = how.replace(';', '，')
            tg_line[name] = (f'{name}：最新 {_md(d)}（{age} 天，{_how}）' if d else f'{name}：沒有資料（{_how}）')
    if lines:
        log('  ⚠ 報價停更: ' + ' | '.join(lines))
    pre = len(S_STALE) + 1

    def _render_new(new, ongoing):
        # 2026-12-12 排版統一:新停更 / 之前就停更 分段,一項一行
        fresh = [k[pre:] for k in new]
        msg_lines = [f'<b>[警報] CBAS {_md(today)}：{len(stale)} 項報價超過 {STALE_DAYS} 天沒更新（新增 {len(fresh)} 項）</b>', '',
                     '要做什麼：直接收信的，看券商是不是沒寄、換寄件人或改檔名（要改抓信規則）；朋友表的只能等朋友更新',
                     '', '<b>🟡 新停更</b>']
        msg_lines += [_html(tg_line[b]) for b in stale if b in fresh]
        _old = [_html(tg_line[b]) for b in stale if b not in fresh]
        if _old:
            msg_lines += ['', '<b>之前就停更</b>'] + _old
        if partial:
            msg_lines += ['', '<b>這輪查信失敗</b>'] + [_html(_short(e, 120)) for e in partial[:3]]
            if len(partial) > 3:
                msg_lines.append(f'另 {len(partial) - 3} 家')
        return '\n'.join(msg_lines)

    def _render_resolved(resolved, remaining):
        back = [k[pre:] for k in resolved]
        out = [f'<b>[恢復] CBAS {_md(today)}：{len(back)} 項報價恢復更新</b>', '']
        for b in back:
            d = (entries.get(b) or (None, ''))[0]
            out.append(_html(f'{b}：最新 {_md(d)}' if d else b))
        out += ['', f'還有 {len(remaining)} 項停更（每天 18:00 的券商檔摘要會列）' if remaining else '目前各家報價都在 10 天內']
        return '\n'.join(out)

    # 2026-12-12 第 2 批:壞一次推一次、恢復推一次 (key cb:cbas:stale:<名稱>)。
    #   以前同一家換了停更日期會再推一次、恢復不推;現在停更推一次、恢復推一次 (每天的券商檔摘要照樣列停更清單)。
    cur = {f'{S_STALE}:{b}': tg_line[b] for b in stale}
    keep = None
    if not _SITE_OK[0]:
        # 2026-12-12 審查:cbas_data.json 這輪讀不到 → 站上的報價日 (含只靠朋友表的幾家) 這輪沒檢查到:
        #   之前記著的不算恢復;新的也只認 DIRECT_REQUIRED 直接檔 (其他家這輪只看得到直接檔,會誤報停更)。
        cur = {k: v for k, v in cur.items() if k.endswith('直接檔')}
        keep = lambda k: not k.endswith('直接檔')
        log('  (cbas_data.json 讀不到 → 停更警報這輪只看 DIRECT_REQUIRED 直接檔,其他項不推新也不推恢復)')
    n = _ntg()
    if n:
        try:
            n.sync_items(S_STALE, cur, _render_new, _render_resolved, keep=keep)
        except Exception as e:
            log(f'  (停更警報處理失敗: {e})')
    else:                                   # notify_tg 舊版:照舊 (同一家停在同一個日期只推一次)
        fresh = {b: v for b, v in stale.items() if sent.get(b) != v}
        if fresh and _tg(_render_new({f'{S_STALE}:{b}': '' for b in fresh}, {})):
            sent.update(fresh)
    if _SITE_OK[0]:
        sent = {b: v for b, v in stale.items()} if n else {b: v for b, v in sent.items() if b in stale}
    st = _state_load()                      # 重讀:上面送訊息期間別的函式可能寫過狀態檔
    st['stale_alerted'] = sent              # 舊欄位照寫 (留著,不再拿來決定推不推)
    _state_save(st)


# ── 每日摘要 (2026-12-11 使用者:「未來處理完之後不管有沒有撈東西,如果今日沒東西就回復尚未新東西更新,適度回報」) ──
# 背景:永豐金報價信 11-02 起沒來、大展/康和朋友表停更,只在第一次停的那天推過一次 → 之後天天靜默;
#   統一證週報被稽核當日報誤報。→ 18:00 那輪結束後一天推一則:今天抓到什麼 (沒有就「無新資料」)、
#   各家最新報價日 (都是週報)、停更清單。沒新東西用靜音推送。同一天只推一次;白天「連上網路」補跑的那輪不推,
#   但它抓到的檔會記在狀態檔,18:00 的摘要一起列。
#   Gmail 連不上那輪:比照 _record_fail (auth 或連 2 輪才響鈴),偶發一次用靜音、而且【不佔掉】當天名額 →
#   當晚連網補跑成功的那輪照樣推正式摘要;同一天連不上的摘要只推一則。
DIGEST_HOUR = 18            # 18:00 以後結束的那輪才推 (排程 18:00;17 點多的連網補跑不能佔掉 18:00 那則 — 審查)
_WD = '一二三四五六日'


def _note_today_new(broker=None, files=(), friend=False):
    """把新抓到的檔記進狀態檔 (跨輪累積到下一則摘要推出為止;18:00 摘要推完後才進來的檔,隔天那則會列)。"""
    if not files and not friend:
        return
    st = _state_load()
    tn = st.get('digest_new') or {'files': {}, 'friend': False}
    if broker and files:
        lst = tn.setdefault('files', {}).setdefault(broker, [])
        lst.extend(f for f in files if f not in lst)
    if friend:
        tn['friend'] = True
    st['digest_new'] = tn
    _state_save(st)


def build_digest(errs=None, gmail_down=None):
    """組每日摘要文字 → (text, has_news)。列的是「上一則摘要之後」新進的檔。"""
    today = date.today()
    st = _state_load()
    tn = st.get('digest_new') or {}
    files = {b: v for b, v in (tn.get('files') or {}).items() if v}
    n_files = sum(len(v) for v in files.values())
    has_news = bool(n_files or tn.get('friend'))
    # 2026-12-12 排版統一:第一行結論、空一行、分段 (新進 / 停更) 一項一行、正常的縮成一行;沒新東西寫「無新資料」
    head = f'<b>CB 券商檔 {today.month}/{today.day}({_WD[today.weekday()]})：'
    head += (f'新進 {n_files} 份' if n_files else ('朋友報價表有更新' if tn.get('friend') else '無新資料'))
    head += ('（Gmail 這輪連不上）' if gmail_down else '') + '</b>'
    lines = [head, '']

    def _fdesc(f):
        d = _file_report_date(f)
        return f'{d.month}/{d.day} 報表' if d else f
    if files or tn.get('friend'):
        lines.append('<b>新進</b>')
        for b, fs in files.items():
            lines.append(_html(f'{b}：' + '、'.join(_fdesc(f) for f in fs[:3]) + (f' 等 {len(fs)} 份' if len(fs) > 3 else '')))
        if tn.get('friend'):
            lines.append('朋友報價表：有更新')
        lines.append('')
    try:
        entries = stale_entries()
    except OSError as e:
        entries = {}
        lines.append(f'🟡 讀不到各家報價日：{_html(_short(e, 80))}')
    ok, bad = [], []
    for name, (d, how) in entries.items():
        age = (today - d).days if d else None
        if age is None or age > STALE_DAYS:
            bad.append(f'{name} {d.month}/{d.day}（{age} 天，{how.split(";")[0].split(" →")[0]}）' if d
                       else f'{name} 沒有資料')
        else:
            ok.append(d)
    if bad:
        lines.append(f'<b>🟡 停更（超過 {STALE_DAYS} 天）</b>')
        lines += [_html(x) for x in bad]
        lines.append('')
    if gmail_down:
        if lines[-1] != '':
            lines.append('')
        lines += ['🔴 Gmail 這輪連不上：' + _html(_short(gmail_down, 120)), '']
    elif errs:
        if lines[-1] != '':
            lines.append('')
        lines.append('<b>🟡 這輪有券商查信失敗</b>')
        lines += [_html(_short(e, 100)) for e in errs[:3]] + ([f'另 {len(errs) - 3} 家'] if len(errs) > 3 else [])
        lines.append('')
    if ok:
        newest = max(ok)
        nxt = newest + timedelta(days=7)            # 報表日 (多半是週一)
        arr = nxt - timedelta(days=3)               # 通常前一個週五就開始寄
        lines.append(f'{"其他 " if bad else ""}{len(ok)} 項正常，最新 {newest.month}/{newest.day} 那批')
        lines.append(f'下一批報表日 {nxt.month}/{nxt.day}，通常 {arr.month}/{arr.day}~{nxt.month}/{nxt.day} 寄到（都是週報，週間沒新檔是正常的）'
                     if today <= nxt else
                     f'下一批報表日 {nxt.month}/{nxt.day} 已過還沒到（再等 1~2 天；超過 {STALE_DAYS} 天會列停更）')
    while lines and lines[-1] == '':
        lines.pop()
    return '\n'.join(lines), has_news


# ── CB 夜報 (2026-12-12 TG 通知整理第 3 批) ───────────────────────────────────────────
#   18:00 這輪的每日摘要不再自己推,改「停放」在 logs/cb_nightly.json,由 cb_listing_advisor (18:40 起每小時,
#   最後一輪 21:40;排程「重複 4 小時」22:40 那次不一定會跑) 跟明日掛牌預告合成一則「CB 夜報」送出 (eps-cron bot,跟掛牌預告同一個聊天室)。
#   保底 (不能漏推):① 停放時已過 21:35 (今晚不一定還有夜報排程) → 直接用原 bot 推;
#   ② 停放超過 PARK_MAX_MIN 分鐘還沒送 (夜報排程壞了):CB Pulse 每 30 分鐘叫 --digest-flush 直接推;
#   ③ 下一次本程式執行時發現前一天停放的沒送 → 直接推。晚到的 (這晚已送過一則夜報) 第一行加「[補]」。
#   夜報代送後,狀態 (digest_date、digest_new 扣掉已回報的檔) 由本程式下一次執行時補記 (_digest_settle)。
LISTING_LAST_HM = (21, 35)
PARK_MAX_MIN = 150


def _digest_settle():
    """夜報 (或保底) 已經把停放的摘要送出 → 記成已回報:digest_date / digest_down_date,digest_new 扣掉那則列過的檔。"""
    n = _ntg()
    if not n:
        return
    d = n.nightly_load().get('digest') or {}
    if not d.get('sent_at') or d.get('settled'):
        return
    st = _state_load()
    if d.get('down'):
        st['digest_down_date'] = d.get('date')
    else:
        st['digest_date'] = max(str(st.get('digest_date') or ''), str(d.get('date') or ''))
        tn = st.get('digest_new') or {}
        snap = d.get('snap') or {}
        files = {b: list(v) for b, v in (tn.get('files') or {}).items()}
        for b, fs in (snap.get('files') or {}).items():
            if b in files:
                files[b] = [f for f in files[b] if f not in fs]
                if not files[b]:
                    files.pop(b)
        friend = bool(tn.get('friend')) and not snap.get('friend')
        if files or friend:
            st['digest_new'] = {'files': files, 'friend': friend}     # 停放之後才進來的,留給下一則
        else:
            st.pop('digest_new', None)
    _state_save(st)

    def _mark(x):
        dd = x.get('digest') or {}
        if dd.get('id', dd.get('at')) == d.get('id', d.get('at')):
            dd['settled'] = True
    n.nightly_update(_mark)
    log(f'  每日摘要 {d.get("date")} 已由{d.get("sent_by") or "夜報"}送出 ({str(d.get("sent_at"))[11:16]}),狀態已補記')


def _park_digest(text, loud, down, snap):
    """停放給 CB 夜報。回 True = 停好了;notify_tg 不能用就回 False (呼叫端改直接推)。"""
    n = _ntg()
    if not n:
        return False
    import html as _h
    head, _, body = text.partition('\n')
    plain = _h.unescape(re.sub(r'<[^>]+>', '', head)).strip()
    summary = plain.split('：', 1)[1].strip() if '：' in plain else plain
    now = datetime.now()
    rec = {'date': date.today().isoformat(), 'at': now.isoformat(timespec='seconds'),
           'id': now.isoformat(timespec='microseconds'), 'head': head,
           'body': body.lstrip('\n'), 'summary': summary, 'loud': bool(loud), 'down': bool(down),
           'snap': snap or {}, 'sent_at': None}

    def _put(x):
        old = x.get('digest') or {}
        if old.get('date') == rec['date'] and not old.get('sent_at') and old.get('at'):
            if rec['down'] and not old.get('down'):
                kept[0] = True              # 已停放正常版,這輪只是偶發連不上 → 保留正常版 (2026-12-12 審查)
                return
            rec['at'] = old['at']           # 同一晚還沒送出又重跑 (連網補跑):內容換新的,停放時間照舊 (保底計時不延後)
            rec['loud'] = rec['loud'] or bool(old.get('loud'))
        x['digest'] = rec
    kept = [False]
    try:
        n.nightly_update(_put)
    except Exception as e:
        log(f'  (停放每日摘要失敗,改直接推: {e})')
        return False
    if kept[0]:
        log('  今晚已停放正常版摘要、這輪 Gmail 偶發連不上 → 保留正常版,不換成「連不上」版')
    return True


def flush_parked_digest(max_age_min=PARK_MAX_MIN, why=''):
    """停放的摘要太久沒被夜報送出 (或是前一天的) → 用原 bot 直接推。回 True/False = 推了 (成敗),None = 不用推。"""
    n = _ntg()
    if not n:
        return None
    nd = n.nightly_load()
    d = nd.get('digest') or {}
    if not d or d.get('sent_at'):
        return None
    today = date.today().isoformat()
    try:
        age = (datetime.now() - datetime.fromisoformat(str(d.get('at')))).total_seconds() / 60
    except (TypeError, ValueError):
        age = 1e9
    if d.get('date') == today and age < max_age_min:
        return None
    late = nd.get('night') == d.get('date') or d.get('date') != today
    head = d.get('head') or ''
    if late:
        head = head.replace('<b>', '<b>[補] ', 1) if head.startswith('<b>') else '[補] ' + head
    text = head + ('\n\n' + d['body'] if d.get('body') else '')
    ok = _tg(text, silent=not d.get('loud'))
    log(f'  每日摘要保底直接推 ({why or f"停放 {age:.0f} 分鐘沒被夜報送出"}) → {"已推" if ok else "推送失敗"}')
    if ok:
        now_iso = datetime.now().isoformat(timespec='seconds')

        def _mark(x):
            dd = x.get('digest') or {}
            if dd.get('id', dd.get('at')) == d.get('id', d.get('at')):
                dd['sent_at'], dd['sent_by'] = now_iso, 'gmail_fetch 保底'
            if x.get('night') != d.get('date'):
                x['night'], x['night_at'] = d.get('date'), now_iso
        n.nightly_update(_mark)
        _digest_settle()
    return ok


def daily_digest(errs=None, gmail_down=None, force=False, test=False):
    """一天一則。force/test 不看時段、直接推;test 加 (測試) 前綴、不記已推 (不佔掉當天 18:00 那則)。
    正式那則 (2026-12-12 第 3 批起) 停放給 CB 夜報合併送出,見上面說明。"""
    now = datetime.now()
    today = date.today().isoformat()
    if not test:
        try:
            _digest_settle()                # 夜報代送過的先補記,下面的「今天推過沒」才準
        except Exception as e:
            log(f'  (每日摘要狀態補記失敗,略過: {type(e).__name__}: {e})')
    st = _state_load()
    # Gmail 連不上:auth 或連續 2 輪以上才算嚴重 (跟 _record_fail 同標準);偶發一次 = 暫時性
    transient_down = bool(gmail_down) and not (st.get('last_kind') == 'auth' or int(st.get('consec_fail') or 0) >= 2)
    if not (force or test):
        if now.hour < DIGEST_HOUR or st.get('digest_date') == today:
            return
        if transient_down and st.get('digest_down_date') == today:
            return                          # 今天已推過一則「連不上」,等連上那輪再推正式摘要
    text, has_news = build_digest(errs, gmail_down)
    if test:
        text = '(測試) ' + text
    log('  每日摘要:\n    ' + text.replace('\n', '\n    '))
    # 響鈴:有新東西,或 Gmail 嚴重失敗;券商個別查信失敗只列在摘要裡 (_mark_partial 另有連續失敗告警)
    loud = has_news or (bool(gmail_down) and not transient_down)
    if not (force or test):
        snap = json.loads(json.dumps(st.get('digest_new') or {}))
        if _park_digest(text, loud, transient_down, snap):
            log(f'  每日摘要 → 停放給 CB 夜報 (cb_listing_advisor 每小時 :40 合併送出;{"響鈴" if loud else "靜音"})')
            if (now.hour, now.minute) >= LISTING_LAST_HM:
                try:
                    flush_parked_digest(0, '今晚的夜報排程已跑完')
                except Exception as e:      # 推不出去的留給 CB Pulse 保底 (--digest-flush)
                    log(f'  (每日摘要直接推失敗,留給 CB Pulse 保底: {type(e).__name__}: {e})')
            return
    ok = _tg(text, silent=not loud)
    log(f'  每日摘要 → {"已推 (" + ("響鈴" if loud else "靜音") + ")" if ok else "推送失敗,下一輪重試"}')
    if ok and not test:
        st = _state_load()
        if transient_down:
            st['digest_down_date'] = today  # 不佔當天名額:當晚連網補跑成功還會推正式摘要
        else:
            st['digest_date'] = today
            st.pop('digest_new', None)      # 已回報過的新檔清掉,下一則從這裡重新累積
        _state_save(st)


def main():
    p = argparse.ArgumentParser()
    p.add_argument('--days', type=int, default=14)
    p.add_argument('--dry-run', action='store_true')
    p.add_argument('--build', action='store_true', help='抓完跑 build + push aurora')
    p.add_argument('--digest-preview', action='store_true', help='只印今天的每日摘要,不抓信、不推 TG')
    p.add_argument('--digest-test', action='store_true', help='推一則 (測試) 每日摘要,不抓信、不佔掉今天 18:00 那則')
    p.add_argument('--digest-flush', action='store_true',
                   help=f'停放超過 {PARK_MAX_MIN} 分鐘還沒被 CB 夜報送出的每日摘要直接推 (CB Pulse 每輪檢查後叫)')
    args = p.parse_args()
    if args.digest_flush:
        try:
            flush_parked_digest(PARK_MAX_MIN, 'CB Pulse 保底')
        except Exception as e:
            log(f'  (停放摘要保底推送失敗: {type(e).__name__}: {e})')
        return
    if args.digest_preview:
        text, has_news = build_digest()
        print(text)
        print(f'[has_news={has_news} → {"響鈴" if has_news else "靜音"}]')
        return
    if args.digest_test:
        daily_digest(test=True)
        return

    CBAS_DROP_DIR.mkdir(parents=True, exist_ok=True)
    log('=' * 60)
    log(f'CBAS Gmail Fetch (all brokers) · 最近 {args.days} 天 · {"DRY-RUN" if args.dry_run else "DOWNLOAD"}')
    log('=' * 60)
    log(f'落地目錄: {CBAS_DROP_DIR}')
    if not args.dry_run:
        _migrate_alert_state()              # 2026-12-12 第 2 批上線那輪:舊狀態記進新狀態,不重推
        try:
            flush_parked_digest(PARK_MAX_MIN)   # 前一天/太久之前停放、夜報沒送出的摘要先補推 (第 3 批保底)
        except Exception as e:              # 保底本身出錯不能讓抓檔整支停掉 (2026-12-12 審查)
            log(f'  (停放摘要保底檢查失敗,這輪略過: {type(e).__name__}: {e})')

    try:
        service = get_gmail_service(dry_run=args.dry_run)
    except SystemExit:
        # Gmail 這輪連不上 (已記失敗/該推的已推) — 朋友表跟它無關,照樣檢查/重建,上次沒推成功的也補推
        # (2026-11-17 架構盤點:舊流程 token 一失敗就整支結束,朋友表更新也跟著卡住)。
        if args.build and not args.dry_run:
            log('Gmail 這輪抓不到 → 券商信跳過,仍檢查朋友表 / 補發佈')
            _build_if_needed(0)
            check_stale()
        if not args.dry_run:
            daily_digest(gmail_down='登入/連線失敗,券商信這輪沒查 (細節見 cbas_daily.log)')
        raise

    total_new = 0
    total_skipped = 0
    search_errs = []     # 整家查信就失敗 (fetch_broker 丟例外,發生在下載之前)
    part_errs = []       # 有查到信,但個別信件/附件失敗 (其他檔可能已經下載)
    auth_like = False
    for rule in BROKER_RULES:
        try:
            new, skipped, failed = fetch_broker(service, rule, args.days, args.dry_run)
            if not args.dry_run:
                _note_today_new(rule['name'], new)      # 每日摘要用 (跨輪累積)
            total_new += len(new)
            total_skipped += skipped
            if failed:
                part_errs.append(f'{rule["name"]} {failed} 筆失敗')
        except Exception as e:
            log(f'  {rule["name"]:8s} · FETCH FAILED: {e}')
            search_errs.append(f'{rule["name"]}: {_short(e, 80)}')
            auth_like = auth_like or _is_auth_err(e)
    broker_errs = search_errs + part_errs

    log('-' * 60)
    log(f'總結: 新下載 {total_new} · 已存在跳過 {total_skipped}'
        + (f' · ⚠ 失敗 {len(broker_errs)} 家: {"; ".join(broker_errs)}' if broker_errs else ''))
    run_failed = False
    if not args.dry_run:
        if len(search_errs) == len(BROKER_RULES):
            # 每家都查不到 = 中途斷線或權限被拿掉,不是「這週沒新信」→ 算整輪失敗 (舊版會印「新下載 0」當成功)。
            # 不在這裡 exit:朋友表照樣檢查/重建,最後再回結束碼 1 (審查:提早 exit 會擋掉朋友表更新)。
            kind = 'auth' if auth_like else 'network'
            why = 'Gmail 授權/權限被拒 → 可能要跑 setup_gmail.py' if auth_like else '中途斷線?'
            _record_fail(f'每家券商查信都失敗 ({why}): {"; ".join(search_errs)[:200]}', kind=kind)
            run_failed = True
        elif broker_errs:
            _mark_partial(broker_errs)
        else:
            _mark_ok()

    if args.build and not args.dry_run and not _build_if_needed(total_new):
        run_failed = True
    if not args.dry_run:
        # build 之後才檢查:停更看的是 cbas_data.json,先檢查會讀到上一版、在報價剛恢復那輪誤報 (審查)
        check_stale(partial=broker_errs)
        # 一天一則摘要 (17:00 後那輪;有沒有抓到都回報)
        daily_digest(errs=broker_errs,
                     gmail_down=('每家券商查信都失敗' if len(search_errs) == len(BROKER_RULES) else None))
    if run_failed:
        sys.exit(1)


def _build_if_needed(total_new):
    """要不要 build + 發佈:有新券商檔 / 朋友表內容變了 / 上次 build 或 push 沒成功 (publish_pending)。回 False = 失敗。
    publish_pending (2026-11-17 架構盤點):build 會先把新的朋友表副本寫進 CB報/,之後 build 崩或 push 失敗的話,
    下一輪 friend_sheet_changed 拿新表跟【已更新的副本】比 → 永遠「沒變」,券商檔又同名跳過 → 站上永遠停在舊版。"""
    pending = bool(_state_load().get('publish_pending'))
    # 2026-11-03:朋友的 Option報價表 (13 家) 自己會更新,沒新信的日子也要重建
    # 2026-12-11:有新券商檔那輪也檢查 (每日摘要要列「朋友表也有更新」;build 會更新副本,這輪不比就永遠比不到)
    friend_new = (not pending) and friend_sheet_changed()
    if not (total_new > 0 or friend_new or pending):
        return True
    why = f'新檔 {total_new} 份' if total_new else ('上次發佈沒成功,補發' if pending else '朋友表更新')
    if total_new and friend_new:
        why += '+朋友表更新'
    log('-' * 60)
    log(f'跑 build + push aurora ({why})')
    # 先記「待補發」再跑:build/push 中途丟例外 (例如複製到 aurora 時檔案被鎖) 也不會漏記 (審查)
    # 2026-12-11 審查:這裡一定要重讀 — friend_sheet_changed() 中間寫過狀態檔 (friend_fail 歸零、digest_new),
    #   用函式開頭讀的舊 st 存回去會把它們洗掉
    st = _state_load()
    st['publish_pending'] = True
    _state_save(st)
    try:
        ok = run_build_publish()
    except Exception as e:
        log(f'  🔴 build/發佈途中例外: {e}')
        _alert_once(S_PUBLISH, f'{S_PUBLISH}:crash',
                    _alert_text('build／發佈途中出錯，CBAS 站沒有更新',
                                '先不用處理，下一輪會自動補做；連續出現再看 logs\\cbas_daily.log',
                                [f'錯誤：{_short(e, 300)}']), 'build／發佈途中出錯')
        return False
    if ok:
        st = _state_load()
        st.pop('publish_pending', None)
        _state_save(st)
        # 推過 build/發佈失敗才推一則 [恢復] (2026-12-12 第 2 批:同一種失敗壞一次推一次)
        _recover(S_PUBLISH, _alert_text('CBAS 站恢復更新，這輪 build 和發佈都成功', '', [], tag='恢復'))
    return ok


def run_build_publish(cbas_dir=CBAS_DIR):
    """build.py → cbas_data.json → aurora push。失敗或 build 自己喊 🔴🔴 (有檔案卻 0 筆) 都推 TG。
    🔴 2026-11-17:build 的 🔴🔴 警告原本只印在 log (群益 09 月 0 筆兩個月沒人看到),現在攔下來推播。
       仍照樣發佈 (一家 parser 壞掉不該讓其他家報價跟著凍結),但要讓人知道那一欄是空的。回 True = 都成功。"""
    import os
    env = dict(os.environ, PYTHONIOENCODING='utf-8', PYTHONUTF8='1')
    r1 = subprocess.run([sys.executable, 'build.py'], cwd=str(cbas_dir), env=env,
                        stdout=subprocess.PIPE, stderr=subprocess.STDOUT, encoding='utf-8', errors='replace')
    out = r1.stdout or ''
    print(out, end='' if out.endswith('\n') else '\n', flush=True)      # 照樣進 logs\cbas_daily.log
    log(f'  build.py exit={r1.returncode}')
    # 🔴🔴 = 直接檔有檔卻 0 筆;單顆 🔴 朋友表 = 朋友表下載/分頁/日期/單位檢查出問題 (只靠朋友表的 6 家會受影響)
    warn = [ln.strip() for ln in out.splitlines() if '🔴🔴' in ln or ('🔴' in ln and '朋友' in ln)
            or '🔴 報價日' in ln]
    # 2026-12-12 第 2 批:build/push 失敗、build 警告都改成壞一次推一次 (cb:cbas:publish / cb:cbas:build_warn),
    #   修好那輪推一則 [恢復];以前每輪 (有新檔或待補發就會 build) 都重推同一則。
    if r1.returncode != 0:
        tail = [ln.strip()[:150] for ln in out.splitlines() if ln.strip()][-4:]
        _alert_once(S_PUBLISH, f'{S_PUBLISH}:build',
                    _alert_text(f'build.py 失敗（結束碼 {r1.returncode}），CBAS 站沒有更新',
                                '看 logs\\cbas_daily.log；下一輪會自動重試', ['最後輸出：'] + tail), 'build.py 失敗')
        return False
    _w = [' '.join(w.replace('🔴', ' ').split())[:150] for w in warn]
    _sync_build_warn(_w)
    ok = publish_aurora(cbas_dir)
    if not ok:
        _alert_once(S_PUBLISH, f'{S_PUBLISH}:push',
                    _alert_text('推上 aurora 失敗，CBAS 站還是舊資料',
                                '先不用處理，下一輪會自動補推；一直失敗看 gmail_fetch_cbas_all.log 的 push 訊息'),
                    '推上 aurora 失敗')
    return bool(ok)


def _sync_build_warn(warns):
    """build 的 🔴 警告:新出現的推一則、消失的推一則恢復。同一個警告 (數字不同也算同一個) 不重推。"""
    cur = {}
    for w in warns:
        cur[f'{S_WARN}:' + re.sub(r'\d+', '#', w)[:100]] = w

    def _new(new, ongoing):
        nw = list(new.values())
        return _alert_text(f'build 有 {len(nw)} 個新警告（已照樣發佈）',
                           '受影響的券商欄可能空白或停在舊報價；細節看 logs\\cbas_daily.log',
                           nw[:6] + ([f'另 {len(nw) - 6} 個'] if len(nw) > 6 else [])
                           + ([f'之前推過、還在的警告 {len(ongoing)} 個'] if ongoing else []))

    def _res(resolved, remaining):
        rw = list(resolved.values())
        return _alert_text(f'build 警告消失 {len(rw)} 個', '',
                           rw[:6] + ([f'另 {len(rw) - 6} 個'] if len(rw) > 6 else [])
                           + ([f'還在的警告 {len(remaining)} 個'] if remaining else []), tag='恢復')
    n = _ntg()
    if n:
        try:
            n.sync_items(S_WARN, cur, _new, _res)
            return
        except Exception as e:
            log(f'  (build 警告處理失敗,改直接推: {e})')
    if warns:                               # notify_tg 舊版:照舊每次推
        _tg(_new(cur, {}))


AURORA_IPO = Path(r'C:\Users\J.Chun\Desktop\stock-dash\ipo')


def publish_aurora(cbas_dir=CBAS_DIR, msg=None):
    """cbas_data.json → aurora repo → push。回 True = 已在 origin 上 (或本來就沒變)。
    順序:先在乾淨的工作樹 pull → 再 copy → 只 commit 這個檔 → push (被拒就 rebase 一次再推)。
    ⚠ 2026-11-03 審查抓到兩個老問題:
      ① 舊版先 copy 再 `pull --rebase` → 工作樹有沒 commit 的改動,git 直接拒絕 pull (rebase.autostash=false),
         錯誤又沒檢查 → commit 疊在舊 base 上 → push 被拒 (cbas_daily.log 最近 15 次 12 次),
         要等 CB管理/外資研究地圖 等別的排程推 aurora 才順便上線 (晚幾分鐘到近 2 小時)。
      ② 用的是 -X ours:rebase 時 ours = upstream,衝突會留遠端版、把本機剛 build 的 JSON 靜默丟掉
         (publish_cb.py 註解實測過);改 -X theirs = 保留正在重播的本機 commit。"""
    import shutil
    aurora_ipo = AURORA_IPO

    def _git(*args):
        return subprocess.run(['git', '-C', str(aurora_ipo)] + list(args),
                              capture_output=True, text=True, encoding='utf-8', errors='replace')

    def _tail(r):
        return ((r.stderr or '') + ' ' + (r.stdout or '')).strip()[-200:]

    def _pull(tag):
        r = _git('pull', '--rebase', '--autostash', '-X', 'theirs', 'origin', 'main')
        if r.returncode != 0:
            log(f'  ⚠ {tag} pull 失敗: {_tail(r)}')
            # 卡在 rebase 一半會害到同一個 repo 的其他排程 → 退回原狀
            if (aurora_ipo / '.git' / 'rebase-merge').exists() or (aurora_ipo / '.git' / 'rebase-apply').exists():
                _git('rebase', '--abort')
                log('    (rebase 中斷,已 abort 還原)')
        return r.returncode == 0

    _pull('先')
    shutil.copy2(str(Path(cbas_dir) / 'cbas_data.json'), str(aurora_ipo / 'CB' / 'cbas_data.json'))
    log('  cbas_data.json copied to aurora')
    _git('add', 'CB/cbas_data.json')
    if _git('diff', '--cached', '--quiet', '--', 'CB/cbas_data.json').returncode == 0:
        log('  (no changes to commit)')
        return True
    # 只 commit 這一個檔 —— 工作樹可能有別的排程還沒 commit 的東西,不要順手帶走
    cr = _git('commit', '-m', msg or f'Update CBAS via gmail auto-sync {datetime.now():%Y-%m-%d %H:%M}',
              '--', 'CB/cbas_data.json')
    if cr.returncode != 0:
        log(f'  🔴 commit 失敗: {_tail(cr)}')
        return False
    pr = _git('push', 'origin', 'main')
    if pr.returncode != 0:
        log(f'  push 被拒 (origin 在這期間又被推過) → rebase 再推: {_tail(pr)}')
        if _pull('重試'):
            pr = _git('push', 'origin', 'main')
    log(f'  push {"OK" if pr.returncode == 0 else "🔴 失敗"}: {_tail(pr)}')
    return pr.returncode == 0


if __name__ == '__main__':
    main()
