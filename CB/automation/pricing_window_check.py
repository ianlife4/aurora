"""訂價窗口:自動校正 + 對答案 (2027-01-01 用戶:「定價時間的規則持續幫我修正,有時候抓的時間不太對、或沒有及時抓到」)

calibrate(conn)  build_html 每次建站呼叫 → SEED.pwParams:用近 8 個月實際訂價日重算「專戶/生效 → 訂價」的天數。
                 樣本不足或算出來離譜 (超出 BOUNDS) 就用預設值,所以壞資料帶不歪畫面。
--daily          cron_pulse 每天 13:00 後跑一次:
                 ① 執行頁面上的規則 (pricing_window_snapshot.js),把當天畫面的預測記進 logs/pw_forecast.jsonl
                 ② 剛訂價的案拿去對 T-5/T-3/T-1 當時的預測,結果記進 logs/pw_result.json
                 ③ 每週五 (遇休市則之後第一次) 推一則 TG:這週訂價幾檔、幾檔準、哪些沒看到或差太多、紀錄缺幾天
                 記錄失敗不擋 ②③;連續 3 次失敗走系統警報
--report [天數]  只印對答案結果,不寫檔不推播。

實際訂價日 T 的來源:訂價基準日 (MOPS 訂價公告 / B05) → 沒有就用掛牌日回推 (詢圈 −6、競拍 −14 個預排營業日;
2024 起有基準日的 39 檔驗過,36 檔完全吻合)。
"""
import json
import os
import shutil
import sqlite3
import subprocess
import sys
from datetime import date, datetime, timedelta
from pathlib import Path

HERE = Path(__file__).resolve().parent
DB = HERE / 'cb_data.db'
PAGE = HERE.parent / 'CB管理.html'
LOG = HERE / 'logs'
FORECAST = LOG / 'pw_forecast.jsonl'
RESULT = LOG / 'pw_result.json'

DEFAULTS = {'xunAcct': {'lo': 4, 't': 5, 'hi': 8}, 'compAcct': {'lo': 0, 't': 2, 'hi': 7},
            'xunEff': {'lo': 5, 't': 6, 'hi': 15}, 'compEff': {'lo': 2, 't': 8, 'hi': 17}}
BOUNDS = {'xunAcct': {'lo': (3, 5), 't': (4, 7), 'hi': (7, 11)}, 'compAcct': {'lo': (0, 1), 't': (1, 4), 'hi': (5, 10)},
          'xunEff': {'lo': (4, 7), 't': (5, 12), 'hi': (12, 20)}, 'compEff': {'lo': (2, 4), 't': (5, 14), 'hi': (14, 25)}}
# 取樣範圍與分位:acct 只看「正常流程」的 (太久的是延後案,另外列);hi 是「全部列出」的門檻
QUANT = {'xunAcct': (3, 12, .05, .5, .85), 'compAcct': (0, 12, .05, .5, .85),
         'xunEff': (0, 60, .1, .4, .65), 'compEff': (0, 60, .05, .4, .65)}
MIN_N = 20
DAYS_BACK = 240


def _cal():
    import tw_calendar
    return set(map(str, tw_calendar.holidays())), set(map(str, tw_calendar.adhoc_holidays()))


class Cal:
    def __init__(self):
        self.hol, self.adhoc = _cal()

    def biz(self, d, planned=False):
        s = d.isoformat()
        return d.weekday() < 5 and (s not in self.hol or (planned and s in self.adhoc))

    def add(self, d, n, planned=False):
        st, c = (1 if n >= 0 else -1), 0
        while c != n:
            d += timedelta(st)
            if self.biz(d, planned):
                c += st
        return d

    def diff(self, a, b):
        st, n = (1 if b > a else -1), 0
        while a != b:
            a += timedelta(st)
            if self.biz(a):
                n += st
        return n


def _d(s):
    try:
        return date.fromisoformat(str(s or '')[:10])
    except ValueError:
        return None


def truth(conn, cal, since):
    """{cb: {...,'T':date,'src':'official'|'listing'}} — 實際訂價日在 since 之後的案。"""
    out = {}
    for r in conn.execute('''SELECT cb_code, company, method, eff_date, fm_account_setup_date, fm_bid_start_date, fm_bid_end_date,
                                    fm_conv_price_anchor_date, fm_conv_price_set_date, listing_date
                             FROM issued WHERE COALESCE(is_withdrawn,0)=0 AND COALESCE(is_legacy,0)=0'''):
        cb, co, m, eff, acct, bs, be, anchor, pset, lst = r
        kind = '競拍' if '競拍' in (m or '') else '詢圈' if '詢圈' in (m or '') else None
        if not kind:
            continue
        T, src, ld = _d(anchor) or _d(pset), 'official', _d(lst)
        if ld:
            back = cal.add(ld, -6 if kind == '詢圈' else -14, planned=True)
            if T is None:
                T, src = back, 'listing'
            elif abs(cal.diff(T, back)) > 5:      # 基準日跟掛牌日對不起來 = 其中一個是錯的 (倍力一 基準日=掛牌日) → 不拿來當答案
                continue
        if T is None or T < since or T > date.today():
            continue
        out[cb] = dict(name=co, kind=kind, T=T, src=src, eff=_d(eff), acct=_d(acct), bs=_d(bs), be=_d(be))
    return out


def calibrate(conn, cal=None):
    """近 8 個月實績 → 前端參數。任何一組樣本不足/出界就用預設,永遠回傳完整的四組。"""
    cal = cal or Cal()
    tr = truth(conn, cal, date.today() - timedelta(DAYS_BACK))
    sample = {k: [] for k in DEFAULTS}
    for t in tr.values():
        pre = 'xun' if t['kind'] == '詢圈' else 'comp'
        # 專戶在圈購開始之後才公告的案,推估用的是圈購日不是專戶日 → 不列入
        if t['acct'] and not (pre == 'xun' and t['bs'] and t['acct'] >= t['bs']):
            sample[pre + 'Acct'].append(cal.diff(t['acct'], t['T']))
        if t['eff']:
            sample[pre + 'Eff'].append(cal.diff(t['eff'], t['T']))
    out = {}
    for k, dv in DEFAULTS.items():
        a, b, q1, q2, q3 = QUANT[k]
        v = sorted(x for x in sample[k] if a <= x <= b)
        if len(v) < MIN_N:
            out[k] = dict(dv, n=len(v), src='default')
            continue
        pick = lambda q: v[min(len(v) - 1, int(q * len(v)))]
        cur = {'lo': pick(q1), 't': pick(q2), 'hi': pick(q3)}
        for f, (lo, hi) in BOUNDS[k].items():
            cur[f] = max(lo, min(hi, cur[f]))
        cur['t'] = max(cur['lo'], min(cur['hi'], cur['t']))
        out[k] = dict(cur, n=len(v), src='auto')
    return out


# ── 每天:記錄預測 + 對答案 ──────────────────────────────────
def snapshot(now=None):
    node = shutil.which('node') or r'C:\Program Files\nodejs\node.exe'
    args = [node, str(HERE / 'pricing_window_snapshot.js'), str(PAGE)] + ([now] if now else [])
    flags = getattr(subprocess, 'CREATE_NO_WINDOW', 0)
    r = subprocess.run(args, capture_output=True, text=True, encoding='utf-8', errors='replace', timeout=90, creationflags=flags)
    if r.returncode != 0:
        raise RuntimeError('頁面規則執行失敗: ' + (r.stderr or '')[-300:])
    return json.loads(r.stdout)


def load_forecast():
    out = {}
    try:
        for line in FORECAST.read_text(encoding='utf-8').splitlines():
            try:
                x = json.loads(line)
                out[x['d']] = x['cases']
            except (ValueError, KeyError):
                continue
    except OSError:
        pass
    return out


def save_forecast(day, cases, keep_days=150):
    fc = load_forecast()
    fc[day] = cases
    cut = (date.fromisoformat(day) - timedelta(keep_days)).isoformat()
    tmp = FORECAST.with_suffix('.tmp')
    tmp.write_text(''.join(json.dumps({'d': d, 'cases': c}, ensure_ascii=False) + '\n' for d, c in sorted(fc.items()) if d >= cut),
                   encoding='utf-8')
    os.replace(tmp, FORECAST)
    return fc


# 用網頁上的段名 (2027-01-01 新排版)
WHERE = {'main': '窗口內', 'hot': '下一批', 'late': '延後訂價', 'fold': '收在「另 N 檔」', 'upcoming': '已排定還沒進窗', 'pending': '只在「全部排隊中」', None: '不在畫面'}


def judge(cb, t, fc, cal):
    """對一檔:T-5/T-3/T-1 那天畫面上在哪、估的 T 差幾天。沒有當天紀錄的點不算。"""
    pts = {}
    for n in (5, 3, 1):
        d = cal.add(t['T'], -n).isoformat()
        if d not in fc:
            continue
        x = fc[d].get(cb) or {}
        est = _d(x.get('T'))
        pts[n] = {'w': x.get('w'), 'err': cal.diff(t['T'], est) if est and not x.get('wait') else None}
    if not pts:
        return None
    first = pts[max(pts)]
    last = pts[min(pts)]
    seen = {n: p['w'] in ('main', 'hot', 'late') for n, p in pts.items()}      # 不用點開就看得到
    if not any(seen.values()):
        verdict = 'miss'
    elif last['w'] != 'main' or last['err'] is None:
        verdict = 'nodate'                      # 有列出來,但到最後都沒給出日期 (不能算「準」)
    elif abs(last['err']) > 1:
        verdict = 'off'
    elif not seen[max(pts)]:
        verdict = 'late'                        # 後來才出現
    else:
        verdict = 'ok'
    why = ''
    if verdict in ('miss', 'late'):
        why = ('整頁都找不到（還沒進資料庫，或被其他規則排除）' if first['w'] is None else
               '沒有生效日' if not t['eff'] else
               '流程停很久才突然訂價' if first['w'] == 'late' else
               '生效後很快就訂價' if cal.diff(t['eff'], t['T']) < 5 else '還沒列進「下一批」')
    return {'v': verdict, 'why': why, 'pts': {str(k): v for k, v in pts.items()}, 'T': t['T'].isoformat(), 'src': t['src'],
            'name': t['name'], 'kind': t['kind'], 'at': datetime.now().strftime('%Y-%m-%d')}


def update_results(conn, cal, fc, days=45, start=None):
    """回 (全部結果, 這次新對的 cb, 訂價了但那幾天沒有預測紀錄的 cb)。start 之前訂價的不算缺紀錄。"""
    try:
        res = json.loads(RESULT.read_text(encoding='utf-8'))
    except (OSError, ValueError):
        res = {}
    new, norec = [], []
    for cb, t in truth(conn, cal, date.today() - timedelta(days)).items():
        old = res.get(cb)
        if old and old.get('T') == t['T'].isoformat():
            continue                            # 已對過 (T 後來被正式公告修正 → 重對)
        j = judge(cb, t, fc, cal)
        if j:
            res[cb] = j
            new.append(cb)
        elif start and cal.add(t['T'], -5) >= start:
            norec.append(f'{cb} {t["name"]}')
    return res, new, norec


def missing_days(cal, fc, since, today):
    """since 之後 (含) 到昨天,沒有預測紀錄的交易日數。"""
    d, n = since, 0
    while d < today:
        n += cal.biz(d) and d.isoformat() not in fc
        d += timedelta(1)
    return n


def report_text(res, cbs, params, gap=0, norec=()):
    rows = [res[c] | {'cb': c} for c in cbs]
    order = ('miss', 'off', 'late', 'nodate', 'ok')
    n = {v: sum(r['v'] == v for r in rows) for v in order}
    L = [f'📐 CB 訂價窗口對答案（{len(rows)} 檔）']
    if rows:
        L.append(f'T-5 就看到且日期準 {n["ok"]}・較晚出現 {n["late"]}・有列出但沒日期 {n["nodate"]}・日期差 2 天以上 {n["off"]}・沒看到 {n["miss"]}')
    elif not norec:
        L.append('這週沒有新訂價的案子可以對。')
    if gap:
        L.append(f'⚠ 有 {gap} 個交易日沒有預測紀錄，這份不完整')
    if norec:
        L.append(f'⚠ 已訂價但沒有紀錄可對：{"、".join(norec[:8])}' + (f' 等 {len(norec)} 檔' if len(norec) > 8 else ''))
    for r in sorted(rows, key=lambda r: (order.index(r['v']), r['T'])):
        if r['v'] == 'ok':
            continue
        p = '、'.join(f'T-{k} {WHERE.get(x["w"], x["w"])}' + (f'(估差 {x["err"]:+d})' if x['err'] else '') for k, x in r['pts'].items())
        L.append(f'・{r["cb"]} {r["name"]}（{r["kind"]}，{r["T"][5:].replace("-", "/")} 訂價）：{p}' + (f'｜{r["why"]}' if r['why'] else ''))
    a, b = params['xunAcct'], params['compAcct']
    L.append(f'目前參數：詢圈專戶後 {a["lo"]}～{a["hi"]} 日、競拍專戶後 {b["lo"]}～{b["hi"]} 日（依近 8 個月實績自動更新）')
    return '\n'.join(L)


def send_daily(text):
    """例行報告 → tg_route 的 daily (私訊),失敗退回 CB 自己的 bot。都靜音。"""
    import html
    import notify_tg
    try:
        tr = notify_tg._tg_route()
        if tr and tr.send('daily', text, html=False, silent=True):
            return True
    except Exception as e:
        print(f'  [WARN] tg_route 失敗 ({e}) → 改走 notify_tg')
    return bool(notify_tg.send_tg(html.escape(text), silent=True))


def health(fails, err):
    """記錄連續失敗 3 次 (約 1.5 小時) 推一次警報,恢復推一次。"""
    try:
        import html
        import notify_tg
        if fails >= 3:
            notify_tg.alert_item('pwcheck', 'pwcheck:snapshot',
                                 '[警報] CB 訂價窗口：每日預測記錄一直失敗\n\n要做什麼：在 CB 對話說「訂價窗口對答案壞了」。'
                                 f'畫面本身照常，只是這幾天沒辦法對答案。\n原因：{html.escape(str(err)[:200])}', '訂價窗口每日記錄失敗')
        elif fails == 0:
            notify_tg.recover_items('pwcheck', '[恢復] CB 訂價窗口：每日預測記錄正常了')
    except Exception as e:
        print(f'  [WARN] 警報送出失敗: {e}')


def daily():
    """回 0 = 正常;1 = 今天的預測沒記到 (cron_pulse 下一輪會再試)。記錄失敗不擋對答案與週報,並在週報寫明缺幾天。"""
    today = date.today()
    cal = Cal()
    err = None
    conn = sqlite3.connect(f'file:{DB.as_posix()}?mode=ro', uri=True, timeout=30)
    try:
        params = calibrate(conn, cal)
        fc = load_forecast()
        if cal.biz(today):
            try:
                cases = snapshot()['cases']
                if not cases:
                    raise RuntimeError('頁面規則跑完是 0 檔')
                fc = save_forecast(today.isoformat(), cases)
                print(f'預測已記錄: {len(cases)} 檔')
            except Exception as e:
                err = e
                print(f'  [WARN] 今天的預測沒記到: {e}')
        else:
            print('今天休市,不記錄預測')
        try:
            meta = json.loads(RESULT.read_text(encoding='utf-8')).get('_meta') or {}
        except (OSError, ValueError):
            meta = {}
        meta.setdefault('start', today.isoformat())
        start = _d(meta['start'])
        res, new, norec = update_results(conn, cal, fc, start=start)
    finally:
        conn.close()
    if cal.biz(today):
        meta['fails'] = (meta.get('fails') or 0) + 1 if err else 0
        health(meta['fails'], err)
    todo = sorted(set(meta.get('unsent', [])) | set(new))
    last = _d(meta.get('sent')) or start
    # 本週五 (含) 之後第一次跑 = 該推;週五休市或沒開機就順延到下一次跑
    fri = today - timedelta((today.weekday() - 4) % 7)
    if last < fri:
        gap = missing_days(cal, fc, last + timedelta(1) if meta.get('sent') else start, today) + (1 if err else 0)
        if send_daily(report_text(res, todo, params, gap, norec)):
            meta['sent'], todo = today.isoformat(), []
            print('週報已推 TG')
        else:
            print('[WARN] 週報推送失敗,下次再試')
    meta['unsent'] = todo
    res['_meta'] = meta
    tmp = RESULT.with_suffix('.tmp')
    tmp.write_text(json.dumps(res, ensure_ascii=False, indent=1), encoding='utf-8')
    os.replace(tmp, RESULT)
    print(f'新對答案 {len(new)} 檔,待推 {len(todo)} 檔;參數 ' + json.dumps(params, ensure_ascii=False))
    return 1 if err else 0


if __name__ == '__main__':
    for _s in (sys.stdout, sys.stderr):
        try:
            _s.reconfigure(encoding='utf-8', errors='replace')
        except Exception:
            pass
    if '--daily' in sys.argv:
        sys.exit(daily())
    c = sqlite3.connect(f'file:{DB.as_posix()}?mode=ro', uri=True)
    k = Cal()
    p = calibrate(c, k)
    print(json.dumps(p, ensure_ascii=False, indent=1))
    if '--report' in sys.argv:
        i = sys.argv.index('--report')
        r, _, _ = update_results(c, k, load_forecast(), int(sys.argv[i + 1]) if len(sys.argv) > i + 1 else 45)
        r.pop('_meta', None)
        print(report_text(r, sorted(r), p) if r else '還沒有可對的案子')
