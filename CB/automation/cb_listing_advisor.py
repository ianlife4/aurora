# -*- coding: utf-8 -*-
"""CB 掛牌前夜預告 — 每晚檢查明日(下一交易日)掛牌的 CB,
預估開盤分層 + 追價規則,推 TG。

回測依據(2018~2026, n=848):
- 首日開盤追 → T+3 收盤出:全樣本 +2.3%/勝率61%;熱區(開盤110~125)+3.96%/66%
- 競拍檔:開盤 ≈ 得標均價 +1.5(相關0.92)→ 提前一週可知
- 詢圈檔:開盤 ≈ 理論價 +11(相關0.59)→ 前一晚可估
- 開盤 vs 理論價:折價開 +7.2%/75%;溢價<8 可追;溢價>15 肉薄
獨立腳本,只讀 cb_data.db + FinMind;TG 憑證用 eps-cron/.env。
"""
import os, sys, json, sqlite3, io, html, re
import urllib.request
import urllib.error
from datetime import datetime, timedelta

HERE = os.path.dirname(os.path.abspath(__file__))
DB = os.path.join(HERE, "cb_data.db")
ENV = r"C:\Users\J.Chun\Desktop\進行中專案\eps-cron\.env"
FINMIND_TOKEN_FILE = os.path.join(HERE, "finmind_token.txt")


def load_env(path):
    env = {}
    if os.path.exists(path):
        for line in open(path, encoding="utf-8"):
            line = line.strip()
            if "=" in line and not line.startswith("#"):
                k, v = line.split("=", 1)
                env[k.strip()] = v.strip().strip('"').strip("'")
    return env


def _quiet_now():
    """台灣時間 23:00–07:30 → True (2026-12-12 夜間靜音)。優先問 tg_route,它不在就用 UTC+8 自己算。"""
    try:
        _d = r"C:\Users\J.Chun\scripts\tg_route"
        if _d not in sys.path:
            sys.path.append(_d)
        import tg_route
        return bool(tg_route.quiet_now())
    except Exception:
        from datetime import timezone
        t = datetime.now(timezone.utc) + timedelta(hours=8)
        m = t.hour * 60 + t.minute
        return m >= 23 * 60 or m < 7 * 60 + 30


TG_LIMIT = 4000


def _split_lines(text, limit=TG_LIMIT):
    """超過 TG 上限就依行切段 (每行的 <b> 都自己成對,切在行界不會切壞 tag);第 2 段起加「（續 i/n）」"""
    if len(text) <= limit:
        return [text]
    chunks, cur = [], ""
    for line in text.split("\n"):
        while len(line) > limit:
            if cur:
                chunks.append(cur)
                cur = ""
            chunks.append(line[:limit])
            line = line[limit:]
        cand = f"{cur}\n{line}" if cur else line
        if len(cand) > limit:
            chunks.append(cur)
            cur = line
        else:
            cur = cand
    if cur:
        chunks.append(cur)
    n = len(chunks)
    return [c if i == 0 else f"（續 {i + 1}/{n}）\n{c}" for i, c in enumerate(chunks)]


def tg_send(text, silent=False):
    """推 eps-cron bot (雜物區私訊,bot/chat 不變)。silent = 不響鈴;23:00–07:30 一律不響鈴 (2026-12-12)。
    超過 4000 字切段送 (2026-12-12 夜報合併後可能變長)。全部段都送到才回 True。"""
    if not silent and _quiet_now():
        silent = True
    _dry = os.environ.get("CB_TG_DRY")
    if _dry:
        for part in _split_lines(text):
            print(f"[cb_listing DRY] silent={silent} len={len(part)}\n{part}\n---")
        return _dry != "fail"
    env = load_env(ENV)
    token = env.get("TG_BOT_TOKEN", "")
    chat = env.get("TG_CHAT_ID", "")
    if not token or not chat:
        print("[cb_listing] TG env missing; print only:\n" + text)
        return False

    def _post(body_text, mode):
        payload = {"chat_id": chat, "text": body_text, "disable_web_page_preview": True}
        if mode:
            payload["parse_mode"] = mode
        if silent:
            payload["disable_notification"] = True
        req = urllib.request.Request(f"https://api.telegram.org/bot{token}/sendMessage",
                                     data=json.dumps(payload).encode("utf-8"), method="POST")
        req.add_header("Content-Type", "application/json")
        urllib.request.urlopen(req, timeout=15)

    try:
        for part in _split_lines(text):
            try:
                _post(part, "HTML")
            except urllib.error.HTTPError as e:
                err = e.read().decode("utf-8", "replace") if e.fp else ""
                if e.code != 400 or "can't parse entities" not in err.lower():
                    raise
                # 2026-12-12 (同 notify_tg 2026-11-15):格式壞掉 Telegram 整則退回 → 寧可醜也要送到,改純文字重送一次
                print("[cb_listing] HTML 格式被退 (" + err[:160] + ") → 改純文字重送")
                _post(_tg_plain(part), None)
        return True
    except Exception as e:
        print("[cb_listing] tg fail:", e)
        return False


_TG_TAG_RE = re.compile(r'</?(?:b|strong|i|em|u|ins|s|strike|del|code|pre|a|blockquote|tg-spoiler)(?:\s[^>]*)?>')


def _tg_plain(text):
    """HTML 被 Telegram 退回 (400 can't parse entities) 時的純文字版:拿掉 tag、還原跳脫字元 (同 notify_tg)"""
    return html.unescape(_TG_TAG_RE.sub('', text))


def stock_close(code):
    """今晚個股收盤(FinMind)"""
    try:
        token = open(FINMIND_TOKEN_FILE).read().strip()
        start = (datetime.now() - timedelta(days=10)).strftime("%Y-%m-%d")
        url = ("https://api.finmindtrade.com/api/v4/data?dataset=TaiwanStockPrice"
               f"&data_id={code}&start_date={start}&token={token}")
        with urllib.request.urlopen(url, timeout=30) as r:
            data = json.load(r).get("data") or []
        closes = [d["close"] for d in data if d.get("close")]
        return float(closes[-1]) if closes else None
    except Exception:
        return None



def finmind_conv(cb_code):
    """FinMind DailyOverview 的轉換價(訂價後最權威的免費源)"""
    try:
        token = open(FINMIND_TOKEN_FILE).read().strip()
        url = ("https://api.finmindtrade.com/api/v4/data?dataset=TaiwanStockConvertibleBondDailyOverview"
               f"&data_id={cb_code}&start_date=2024-01-01&token={token}")
        with urllib.request.urlopen(url, timeout=30) as r:
            data = json.load(r).get("data") or []
        for d in reversed(data):
            cp = float(d.get("ConversionPrice") or 0)
            if 0.01 < cp < 100000:
                return cp
    except Exception:
        pass
    return None

def next_trading_day():
    """明天之後的第一個【交易日】。

    🔴 2026-09-28:原本只跳週末 → 連假前一天會把「明天」算成休市日,
       掛牌前夜預告就推在錯的日子 (或該推的那天不推)。改用共用行事曆。
    """
    try:
        import tw_calendar
        return tw_calendar.next_trading_day().strftime("%Y-%m-%d")
    except Exception:
        d = datetime.now().date() + timedelta(days=1)      # 退路:至少跳週末
        while d.weekday() >= 5:
            d += timedelta(days=1)
        return d.strftime("%Y-%m-%d")


def tier_advice(est_open, theory):
    # 2026-12-12 排版統一:拿掉裝飾 emoji (過熱用 🟡 當燈號),數字規則不變
    if est_open is None:
        return "無法估價，開盤自行比對理論價"
    if est_open < 102:
        return "冷區（低於 102）：跳過"
    if est_open < 110:
        return "一般區（102~110）：小注或跳過"
    if est_open < 125:
        return "熱區（110~125）：開盤限價追，T+3 收盤出（歷史平均 +4.0%，勝率 66%）"
    return "🟡 過熱（高於 125）：追價肉薄，只在折價或低溢價時進"


def _md(iso, wd=False):
    """'2026-12-15' → '12/15'(wd=True 加星期 → '12/15(一)')"""
    try:
        d = datetime.strptime(str(iso)[:10], "%Y-%m-%d")
    except ValueError:
        return str(iso)
    return f"{d.month}/{d.day}" + (f"({'一二三四五六日'[d.weekday()]})" if wd else "")



def sibling_history(db, stock4, exclude_cb, limit=4):
    """同一檔股票過去 CB 的首日表現(開盤買進 → 首日收/T+2收/T+3收)"""
    try:
        sibs = db.execute("""SELECT cb_code, company, substr(listing_date,1,10), method FROM issued
            WHERE substr(cb_code,1,4)=? AND cb_code!=? AND listing_date < date('now')
            AND listing_date != '未定' ORDER BY listing_date DESC LIMIT ?""",
            (stock4, str(exclude_cb), limit)).fetchall()
    except Exception:
        return []
    out = []
    token = ""
    try:
        token = open(FINMIND_TOKEN_FILE).read().strip()
    except Exception:
        return []
    for cb, name, lst, mth in sibs:
        try:
            url = ("https://api.finmindtrade.com/api/v4/data?dataset=TaiwanStockConvertibleBondDaily"
                   f"&data_id={cb}&start_date=2017-01-01&token={token}")
            with urllib.request.urlopen(url, timeout=30) as r:
                data = json.load(r).get("data") or []
            rows = [d for d in data if float(d.get("open") or 0) > 0]
            if len(rows) < 4:
                continue
            o1 = float(rows[0]["open"])
            cl = [float(x["close"]) for x in rows[:4]]
            out.append(html.escape(f"{cb} {name}（{lst[:7]} {mth or '?'}）開盤 {o1:.0f}：", quote=False)
                       + f"首日 {(cl[0]/o1-1)*100:+.1f}%、T+2 {(cl[2]/o1-1)*100:+.1f}%、T+3 {(cl[3]/o1-1)*100:+.1f}%")
        except Exception:
            continue
    return out

STATE = os.path.join(HERE, "cb_listing_state.txt")


def load_state():
    """去重檔:JSON {"nd": 掛牌日, "sent": [已推過的代號]}。相容舊格式 (整檔只有一個日期 = 那天全推過)。"""
    try:
        raw = open(STATE, encoding="utf-8").read().strip()
    except Exception:
        return None, set(), False
    if not raw:
        return None, set(), False
    try:
        j = json.loads(raw)
        return j.get("nd"), set(j.get("sent") or []), False
    except Exception:
        return raw, set(), True          # 舊格式:只知道日期 → 當作那天的全部都推過


def save_state(nd, sent):
    try:
        with open(STATE, "w", encoding="utf-8") as f:
            json.dump({"nd": nd, "sent": sorted(sent)}, f, ensure_ascii=False)
    except Exception as e:
        print("[cb_listing] state write fail:", e)

# ── CB 夜報 (2026-12-12 TG 通知整理第 3 批) ─────────────────────────────────────────
#   排程跑的這幾輪 (18:40 起每小時,21:40 或 22:40 最後一輪) 順便把 gmail_fetch_cbas_all 18:00 停放的「券商檔每日摘要」
#   (logs/cb_nightly.json) 跟明日掛牌預告合成一則「CB 夜報」送出;這晚已經送過一則之後再推的 (晚到的掛牌、
#   晚到的摘要) 第一行加「[補]」。掛牌的判斷內容 (預估開盤、分層、對照、舊案表現) 一個字都不動。
#   手動 --date / --force 照舊只推掛牌。摘要沒被送出的保底在 gmail_fetch_cbas_all (CB Pulse 每 30 分鐘檢查)。
def _nightly():
    """notify_tg 的夜報讀寫函式;載入不到 (舊版/雲端) 回 None → 照舊只推掛牌,摘要由 gmail_fetch 自己推。"""
    try:
        sys.path.insert(0, HERE)
        import notify_tg
        return notify_tg if hasattr(notify_tg, "nightly_update") else None
    except Exception as e:
        print("[cb_listing] notify_tg 載入失敗,夜報不合併:", e)
        return None


def _parked_digest(ntg, today):
    """今天停放、還沒送出的券商檔摘要 (之前的日期交給 gmail_fetch 保底補推)。
    讀不到/格式怪 → 當作沒有 (2026-12-12 審查:不能讓掛牌預告整支停掉;摘要有 CB Pulse 保底)。"""
    try:
        d = (ntg.nightly_load().get("digest") or {}) if ntg else {}
        if isinstance(d, dict) and d and not d.get("sent_at") and d.get("date") == today and d.get("head"):
            return d
    except Exception as e:
        print("[cb_listing] 讀停放摘要失敗,當作沒有:", e)
    return None


def _night_sent_today(ntg, today):
    """這晚是不是已經送過一則 CB 夜報/掛牌預告 (之後的都算補推)。只看夜報狀態檔記的日期:
    排程模式送出才會記;手動 --date/--force 不記 (早上手動補推過,不能讓晚上第一則被標 [補] — 2026-12-12 審查)。"""
    try:
        return bool(ntg) and ntg.nightly_load().get("night") == today
    except Exception as e:
        print("[cb_listing] 讀夜報狀態失敗,當作今晚還沒送過:", e)
        return False


def _when(nd, today, is_next=True):
    """掛牌日的說法:明天就是「明日」;週末/連假前 (下一個交易日不是明天) 寫「下個交易日」(2026-12-12 審查);
    手動 --date 指定的日子既不是明天也不是下一個交易日 → 空字串 (標題本來就有日期)。"""
    try:
        tmr = (datetime.strptime(today, "%Y-%m-%d") + timedelta(days=1)).strftime("%Y-%m-%d")
    except ValueError:
        return "明日"
    return "明日" if nd == tmr else ("下個交易日" if is_next else "")


def build_blocks(db, rows, nd):
    """每檔一段 (粗體小標 + 一項一行)。內容與 2026-12-12 排版統一版相同,只是搬進函式給夜報共用。"""
    msgs = []
    for cb, name, method, conv, scode, orig_ld in rows:
        defer_note = (f"🟡 原定 {_md(orig_ld)} 休市，順延到 {_md(nd)}（推估，以證交所公告為準）"
                      if orig_ld != nd else "")
        try:
            conv = float(conv)
        except Exception:
            conv = None
        theory = None
        conv_note = ""
        sc = stock_close(str(scode)[:4]) if scode else None
        if sc and conv:
            theory = sc / conv * 100
            if theory < 90:   # 深度價外可疑:轉換價可能是暫定舊值 → 交叉驗證
                fmcp = finmind_conv(str(cb))
                if fmcp and abs(fmcp - conv) / conv > 0.05:
                    theory = sc / fmcp * 100
                    conv_note = f"資料庫轉換價 {conv:g} 疑為暫定，改用 FinMind 的 {fmcp:g} 算理論價"
                elif not fmcp:
                    conv_note = "🟡 轉換價還沒有訂價公告確認，理論價可能失準"
        auc = db.execute("SELECT actual_price FROM auctions WHERE cb_code=?", (str(cb),)).fetchone()
        won = None
        if auc and auc[0]:
            try:
                won = float(auc[0])
            except Exception:
                pass
        by_theory = False                 # 預估開盤是不是用理論價算的 (轉換價說明只在用到理論價時顯示)
        if won and 80 < won < 250:
            est = won + 1.5
            basis = f"預估開盤 {est:.1f}（競拍得標 {won:.1f}）"
        elif theory:
            est = max(theory + 11, 100.5)   # 價外CB有票面地板,開盤不會低於~100
            basis = f"預估開盤 {est:.1f}（理論價 {theory:.1f}）"
            by_theory = True
        else:
            est = None
            basis = "預估開盤：資料不足"
        line = ["", html.escape(f"{cb} {name}（{method or '?'}）", quote=False).join(("<b>", "</b>"))]
        if defer_note:
            line.append(defer_note)
        line.append(basis)
        # 轉換價說明只在理論價有被用到時才加:用理論價估開盤 → 接在預估開盤後;
        #   競拍得標估開盤 → 只在有第一盤對照 (那行用理論價) 時接在對照後 (2026-12-12 審查:得標那條路恢復舊版不顯示)
        if conv_note and by_theory:
            line.append(html.escape(conv_note, quote=False))
        line.append(tier_advice(est, theory))
        if theory and theory >= 98:   # 折價追規則只適用價內檔
            line.append(f"第一盤對照：低於 {theory:.0f} 折價全力追（歷史勝率 75%）、"
                        f"低於 {theory+8:.0f} 可追、高於 {theory+15:.0f} 肉薄")
            if conv_note and not by_theory:
                line.append(html.escape(conv_note, quote=False))
        hist = sibling_history(db, str(cb)[:4], cb)
        if hist:
            line.append("同公司舊案首日表現（開盤買進）：")
            line.extend(hist)
        msgs.append("\n".join(line))
    return msgs


def compose(nd, today, rows, n_all, blocks, digest, is_followup, night_done, today_flag=False, is_next=True):
    """組訊息 → (text, loud)。
    rows/blocks = 這輪要推的掛牌 (已扣掉推過的);n_all = nd 掛牌總檔數 (含推過的);digest = 停放的券商檔摘要或 None。"""
    bu = "[補] " if night_done else ""
    more = "再加" if is_followup else ""
    when = _when(nd, today, is_next)
    if today_flag:
        lst_title = f"CB 掛牌提醒 {_md(nd, True)}：今日掛牌 {len(rows)} 檔（開盤前）"
    else:
        lst_title = f"CB 掛牌預告 {_md(nd, True)}：{when}掛牌{more} {len(rows)} 檔"
    if not digest:
        return "\n".join([f"<b>{bu}{lst_title}</b>"] + blocks), True
    summ = str(digest.get("summary") or "").strip()
    summ = summ if summ.startswith(("券商檔", "朋友")) else "券商檔" + summ
    parts = []
    nd_say = "明日" if when == "明日" else f"{when + ' ' if when else ''}{_md(nd, True)} "
    if rows:
        parts.append(f"{nd_say}掛牌{more} {len(rows)} 檔")
    elif not n_all:
        parts.append(f"{nd_say}無 CB 掛牌")
    parts.append(summ)
    out = [f"<b>{bu}CB 夜報 {_md(today, True)}：{'、'.join(html.escape(x, quote=False) for x in parts)}</b>"]
    if rows:
        out += ["", f"<b>{lst_title[3:]}</b>"] + blocks           # 「掛牌預告 12/15(一)：明日掛牌 N 檔」+ 每檔一段
    elif not n_all:
        out += ["", f"<b>掛牌預告 {_md(nd, True)}：沒有 CB 掛牌</b>"]
    dh = str(digest.get("head") or "")
    dh = dh.replace("<b>CB 券商檔", "<b>券商檔", 1)                 # 摘要原本的第一行當段落標題
    out += ["", dh]
    if digest.get("body"):
        out += ["", str(digest["body"])]
    return "\n".join(out), bool(rows) or bool(digest.get("loud"))


def main():
    if not os.path.exists(DB):
        return
    # --date YYYY-MM-DD:指定掛牌日 (補推用)。--force:忽略「已發過」的去重。
    # 2026-08-17:排程因電腦晚開機錯過 8/16 觸發 → 今天開盤前才發現漏推,用這兩個參數補。
    argv = sys.argv[1:]
    forced = '--force' in argv
    manual = forced or '--date' in argv
    nd = None
    if '--date' in argv:
        nd = argv[argv.index('--date') + 1]
    if not nd:
        nd = next_trading_day()
    today = datetime.now().strftime('%Y-%m-%d')
    today_flag = (nd == today)
    # 2026-11-03 審查:舊版只記日期 → 第一輪 (18:40) 推完後,晚到的掛牌日 (統一證週報約 19:06 才到、
    #   TWSE 臨時改期) 整晚都被「已發過」擋掉。改成記【已推過的代號】,之後每輪只補推新增的那幾檔。
    st_nd, st_sent, st_legacy = load_state()
    if st_nd != nd:
        st_sent, st_legacy = set(), False
    ntg = None if manual else _nightly()
    digest = _parked_digest(ntg, today)
    night_done = _night_sent_today(ntg, today)
    if not forced and st_legacy:
        print(f"[cb_listing] {nd} 已發過 (舊格式去重檔),略過掛牌")
        if not digest:
            return
    db = sqlite3.connect(DB)
    # 2026-10-26 颱風稽核:撥券日撞休市 (颱風/假日) 時 TWSE 常不改日期 (啟碁五 62855 撥券 2026-10-23 颱風),
    #   慣例首日 = 下一個交易日;原本精確比對 listing_date=nd → 10-27 真正掛牌那天漏推。
    #   改掃 nd 往前 10 天內的掛牌日,順延到交易日後等於 nd 的都算 (還沒有首日成交的才算,免得重推已掛牌的)。
    try:
        import tw_calendar
        _eff = lambda s: tw_calendar.effective_trading_day(s).strftime("%Y-%m-%d")
    except Exception:
        _eff = lambda s: s
    lo = (datetime.strptime(nd, "%Y-%m-%d") - timedelta(days=10)).strftime("%Y-%m-%d")
    rows = [r for r in db.execute("""SELECT cb_code, company, method, conv_price, stock_code, substr(listing_date,1,10)
        FROM issued WHERE substr(listing_date,1,10) BETWEEN ? AND ?
          AND (is_withdrawn IS NULL OR is_withdrawn != 1) AND fm_cb_first_close IS NULL""", (lo, nd)).fetchall()
            if _eff(r[5]) == nd]
    n_all = len(rows)
    if not forced and st_legacy:
        rows = []
    if not rows and n_all == 0:
        print(f"[cb_listing] {nd} 無掛牌")
    is_followup = bool(st_sent) and not forced
    if not forced and rows:
        rows = [r for r in rows if str(r[0]) not in st_sent]
        if not rows:
            print(f"[cb_listing] {nd} 已發過 ({len(st_sent)} 檔),沒有新增,略過掛牌")
    if not rows and not digest:
        return
    # 2026-12-12 排版統一:第一行結論 (報告名 + 掛牌日 + 檔數),空一行,每檔一段 (粗體小標),一項一行。
    #   預估開盤、分層、第一盤對照、同公司舊案表現等交易判斷內容不變,只改排版;名稱一律 html 跳脫。
    if manual and is_followup:
        night_done = True                 # 手動補推照舊標補推
    is_next = True
    if '--date' in argv:
        try:
            is_next = (nd == next_trading_day())
        except Exception:
            is_next = False
    text, loud = compose(nd, today, rows, n_all, build_blocks(db, rows, nd), digest, is_followup, night_done,
                         today_flag=today_flag and not digest, is_next=is_next)
    if tg_send(text, silent=not loud):
        # 去重 (2026-10-26 稽核:舊版從沒寫 STATE,一晚推 5 次;11-03 改記代號,晚到的才補推)
        if rows:
            save_state(nd, st_sent | {str(r[0]) for r in rows})
        if ntg:
            now_iso = datetime.now().isoformat(timespec="seconds")

            def _mark(x):
                dd = x.get("digest") or {}
                if digest and dd.get("id", dd.get("at")) == digest.get("id", digest.get("at")):
                    dd["sent_at"], dd["sent_by"] = now_iso, "CB 夜報"   # 送出期間 gmail 又換過內容 → 不標,下一輪送新版
                if x.get("night") != today:
                    x["night"], x["night_at"] = today, now_iso
            try:
                ntg.nightly_update(_mark)
            except Exception as e:
                print("[cb_listing] 夜報狀態寫入失敗:", e)
    print(f"[cb_listing] sent {len(rows)} 檔" + (" + 券商檔摘要" if digest else ""))


if __name__ == "__main__":
    sys.stdout = io.TextIOWrapper(sys.stdout.buffer, encoding="utf-8", errors="replace")
    main()
