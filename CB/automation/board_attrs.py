#!/usr/bin/env python3
# -*- coding: utf-8 -*-
r"""board_attrs.py — 從 MOPS「董事會決議發行轉換公司債」公告【內文】抓發行屬性。

為什麼 (2026-09-17 用戶:「華邦電是中國信託承銷,未來請看資料也要進來看一下」):
  掃描器只看標題 → 新案進 DB 只有董事會日,方式/承銷商/發行額/年期全空,
  要等券商 xlsx (每週一次,還會寫錯代號,見 威剛九) 才補。但內文第 4/7/11/13 項都有:
    4.發行總額:發行總面額上限新台幣壹佰肆拾億元整
    7.發行期間:5年
    11.承銷方式:採詢價圈購方式辦理公開承銷
    13.承銷或代銷機構:中國信託綜合證券股份有限公司
  公告當天就能填齊,不用等。

兩個入口:
  - fill_from_announcement(conn, sess, cb, stock, board_iso, dry_run)
      scan_cb_disclosures 抓到董事會公告時直接呼叫 (即時)
  - CLI: py board_attrs.py [--dry-run] [--cbs 23445,23444] [--days 400]
      補所有「有董事會日但方式/承銷商/發行額/年期任一空」的在途案 (夜間 deep 跑,當安全網)

順手處理 ECB 污染 (2026-09-17 華邦電四血案):
  DB 23444 董事會日 2026-02-10 其實是「海外第四次」(ECB) 公告,國內第四次是 09-16 才決議。
  貿聯 36657「第七次海外」、和碩 49382「海外第二次」整檔都是 ECB 卻躺在 issued 當國內案。
  → 比對時排除標題含「海外」的公告;若 DB 董事會日只對得上 ECB 公告 → 改成國內公告日;
    若該序號【只有】ECB 公告 → 標 is_withdrawn=1 + withdrawn_note (不刪,可翻回)。

只填空欄 (COALESCE 語意) — 手填值 (聯電 23031/23032) 不動。
內文格式實測變體 (2026-09-17 抓 6 家):
  發行總額: 壹佰肆拾億元整 / 為新台幣60億元整 / 新臺幣150億元整 / 不超過新台幣貳佰億元(含) / 空白
  發行期間: 5年 / 五年 / 三年 / 暫定為五年。
  承銷方式: 採詢價圈購方式辦理公開承銷 / ::證券承銷商團以詢價圈購方式包銷 (雙冒號) / 空白
  承銷機構: 中國信託綜合證券股份有限公司 / 富邦綜合證券股份有限公司。 / 授權董事長… / 待定
  科嶠 45422+45423 一則公告涵蓋兩檔 (第二次暨第三次) → 兩檔都填同一承銷商。
"""
import argparse
import re
import sqlite3
import sys
import time
from datetime import datetime, timedelta
from pathlib import Path

import requests
import urllib3

import discover_new_cbs as D
import fetch_mops_conv_price as P

urllib3.disable_warnings()
HERE = Path(__file__).parent
DB_PATH = HERE / 'cb_data.db'
ATTRS = ('method', 'underwriter', 'amount', 'term')
# 「…轉換公司債變更承銷方式」公告 (2026-11-03 映興二:09-01 就公告「由競價拍賣變更為詢價圈購」,標題沒有「董事會」
#   → PAT_BOARD 不認、掃描器也不分類,DB 掛競拍兩個月)。內文格式同董事會公告,第 11 項是新方式。
#   寫法兩種都見過:映興「…公司債變更承銷方式」、華建 10-16「…公司債申請承銷方式由競價拍賣變更為詢價圈購,業經金管會同意備查」
#   (後者是第 51 款自由格式,沒有第 11 項 → apply_method_change 再用「由X變更為Y」補判)。
PAT_METHOD_CHANGE = re.compile(r'公司債.{0,20}變更承銷方式|變更.{0,30}公司債.{0,10}承銷方式|公司債.{0,30}承銷方式.{0,20}變更')
# 「董事會決議修正國內第一次無擔保轉換公司債計畫內容」(熙特爾 7740 115/11/09:發行額 12 億→6.5 億、承銷商 富邦→永豐金)。
#   標題沒有「發行」→ D.PAT_BOARD 不認,以前整則被忽略,DB 一直掛原始決議的 12 億 (2026-12-03 查出)。
#   內文格式同董事會公告;公司自己的修正公告 = 最高權威 → 跟 DB 不同就覆寫 (apply_attrs overwrite)。
PAT_PLAN_REVISE = re.compile(r'(?:修正|修訂|變更).{0,30}轉換公司債.{0,20}(?:計畫|發行條件|內容|辦法)'
                             r'|轉換公司債.{0,20}(?:計畫|發行條件|內容).{0,10}(?:修正|修訂|變更)')
# 資金用途變更 (4503、7402、8091 那種) 內文會重述原募集額,不是發行條件修正 → 不算
_PAT_REVISE_EXCL = re.compile(r'更正|撤銷|停止|終止|廢止|海外|資金|用途|運用|債權人')


def is_plan_revise(title):
    """標題是不是國內 CB 的「修正/修訂計畫內容、發行條件、發行及轉換辦法」公告 (不含變更承銷方式、資金用途變更)。"""
    t = re.sub(r'\s+', '', title or '')
    # 2026-12-07:私募/代子公司的修正公告也排掉 — 標題常沒寫第幾次,會配到同公司任何一檔公開案,而且這條是權威覆寫
    return bool('轉換公司債' in t and PAT_PLAN_REVISE.search(t)
                and not PAT_METHOD_CHANGE.search(t) and not _PAT_REVISE_EXCL.search(t)
                and not _PAT_PRIVATE.search(t) and not _PAT_SUBSID.search(t))
_PAT_CHANGE_TO = re.compile(r'由(?:競價拍賣|詢價圈購)變更為(詢價圈購|競價拍賣)')
METHOD_PROTECTED = {'23031', '23032'}          # 手填值保護 (聯電一二),方式永不自動改

# ── 中文數字 ──────────────────────────────────────────────────────────
_DIG = {'零': 0, '〇': 0, '一': 1, '壹': 1, '二': 2, '貳': 2, '兩': 2, '三': 3, '參': 3, '叁': 3,
        '四': 4, '肆': 4, '五': 5, '伍': 5, '六': 6, '陸': 6, '七': 7, '柒': 7, '八': 8, '捌': 8,
        '九': 9, '玖': 9}
_UNIT = {'十': 10, '拾': 10, '百': 100, '佰': 100, '千': 1000, '仟': 1000}
_BIG = {'萬': 10 ** 4, '億': 10 ** 8}
_ZH_CHARS = ''.join(_DIG) + ''.join(_UNIT) + ''.join(_BIG)


def zh_to_int(s):
    """'壹佰肆拾' → 140、'陸億伍仟萬' → 650000000、'十五' → 15、'五' → 5。不合法回 None。"""
    s = (s or '').strip()
    if not s:
        return None
    total = section = num = 0
    for ch in s:
        if ch in _DIG:
            num = _DIG[ch]
        elif ch in _UNIT:
            section += (num if num else 1) * _UNIT[ch]
            num = 0
        elif ch in _BIG:
            section += num
            num = 0
            total += section * _BIG[ch]
            section = 0
        else:
            return None
    return total + section + num


def parse_amount_yi(text):
    """發行總額文字 → 億 (float)。外幣 (ECB) 回 None。"""
    t = (text or '').replace(',', '').replace('，', '')
    if not t or re.search(r'美金|美元|USD|US\$|人民幣|日圓|歐元|港幣', t):
        return None
    v = None
    m = re.search(r'(\d+(?:\.\d+)?)\s*億', t)
    m_k = re.search(r'(\d+(?:\.\d+)?)\s*[千仟]\s*元', t)
    if m:
        v = float(m.group(1))
        # 「3億5千萬」「3億5000萬」
        m2 = re.search(r'億\s*(\d+(?:\.\d+)?)\s*([千仟]?)\s*萬', t)
        if m2:
            v += float(m2.group(1)) / (10 if m2.group(2) else 10000)
    elif m_k:
        # 🔴 2026-12-03:「新台幣2,000,000仟元」「650,000千元」以前解析不出來 → 公司公告的發行額永遠進不了 DB,
        #    先被券商檔的暫定值 (日電貿二三 統一證 11/08 檔誤植 2/3 億,實為 20/30 億) 填掉,之後又「只填空欄」改不回來。
        v = float(m_k.group(1)) * 1000 / 1e8
    else:
        m = re.search(r'(\d{9,})\s*元', t)                # 4000000000元
        if m:
            v = int(m.group(1)) / 1e8
        else:
            m = re.search(rf'([{_ZH_CHARS}]+)\s*(?:元|圓)', t)   # 壹佰肆拾億元整
            if m:
                n = zh_to_int(m.group(1))
                v = n / 1e8 if n else None
    if v is None:
        return None
    v = round(v, 4)
    return v if 0.1 <= v <= 2000 else None


def parse_term(text):
    t = text or ''
    m = re.search(r'(\d+)\s*年', t)
    if m:
        n = int(m.group(1))
    else:
        m = re.search(r'([一二三四五六七八九十]{1,3})\s*年', t)
        if not m:
            return None
        n = zh_to_int(m.group(1))
    return f'{n}Y' if n and 1 <= n <= 30 else None


def parse_method(text_method, text_price=''):
    """承銷方式 → 競拍/詢圈/公開申購/洽特定人。承銷方式空白時退看發行價格 (「依競價拍賣結果而定」)。

    🔴 競拍與詢圈【同時出現】就回 None,絕不取「先出現的那個」(2026-09-21 由田血案):
       由田 3455 一則公告發兩檔,第 11 項只寫
       「國內第一、二次…採詢價圈購及競價拍賣承銷方式辦理對外公開承銷」— 沒說哪檔哪種。
       舊版取先出現的「詢圈」套到兩檔 → 34551/34552 都變詢圈,用戶看畫面抓到。
       實際 (統一證 0921 + 富邦 0918 皆同):一=詢圈 7 億、二=競拍 3 億。
       這種一則公告兩檔、一詢圈一競拍是常態 (近一年 46 組),而序號小的是哪種【沒有規律】
       (詢圈 37 / 競拍 9),所以不能猜 — 留空讓 TWSE 開標公告 / TWSA 圈購 / 券商檔去填。
       註:競拍常搭「公開申購」(零股配售)、詢圈也可能搭,那是同一檔的兩個 tranche,不算衝突。
    """
    for src in (text_method or '', text_price or ''):
        if not str(src).strip():
            continue
        hits = []
        for pat, lab in ((r'競價拍賣|競拍', '競拍'), (r'詢價圈購|詢圈', '詢圈'),
                         (r'公開申購', '公開申購'), (r'洽特定人|洽商銷售|洽特定', '洽特定人')):
            m = re.search(pat, src)
            if m:
                hits.append((m.start(), lab))
        labs = {l for _, l in hits}
        if '競拍' in labs and '詢圈' in labs:
            return None                        # 兩種主要方式並存 = 分屬不同檔,無法歸屬 → 不猜
        if hits:
            return sorted(hits)[0][1]
    return None


# 全名 → DB 慣用簡稱 (依 issued.underwriter 近一年頻率:凱基證/富邦證/台新證/統一證/群益證/元大證…)
# 順序有意義:永豐金 在 永豐 前、華南永昌 在 華南 前、中國信託 在 中信 前。
_UW_MAP = [
    ('中國信託', '中信證'), ('中信', '中信證'), ('凱基', '凱基證'), ('富邦', '富邦證'), ('台新', '台新證'),
    ('統一', '統一證'), ('群益', '群益證'), ('元大', '元大證'), ('永豐金', '永豐金證'), ('永豐', '永豐金證'),
    ('福邦', '福邦證'), ('兆豐', '兆豐證'), ('宏遠', '宏遠證'), ('華南永昌', '華南證'), ('華南', '華南證'),
    ('國票', '國票證'), ('元富', '元富證'), ('德信', '德信證'), ('國泰', '國泰證'), ('康和', '康和證'),
    ('第一金', '第一金證'), ('玉山', '玉山證'), ('合作金庫', '合庫證'), ('合庫', '合庫證'), ('日盛', '日盛證'),
    ('大昌', '大昌證'), ('亞東', '亞東證'), ('致和', '致和證'), ('新光', '新光證'), ('光和', '光和證'),
    ('陽信', '陽信證'), ('中租', '中租證'), ('高盛', '高盛證'), ('摩根', '摩根證'), ('大和', '大和證'),
    ('麥格理', '麥格理證'), ('台中銀', '台中銀證'), ('臺銀', '臺銀證'), ('台銀', '臺銀證'),
]
_UW_REJECT = re.compile(r'授權|待定|未定|另行|視市場|全權|洽|尚未|擬於|由董事長|依.{0,6}規定')


def norm_underwriter(text):
    t = re.sub(r'[\s。;；,，、.]+$', '', (text or '').strip())
    if not t or _UW_REJECT.search(t):
        return None
    first = re.split(r'[、,，;；/／]|及其|以及|\s及\s', t)[0]      # 多家 → 第一家 (主辦)
    for key, short in _UW_MAP:
        if key in first:
            return short
    m = re.search(r'([一-龥]{2,6}?)(?:綜合|金鼎)?證券', first)  # 通用退路:XX綜合證券 → XX證
    return (m.group(1) + '證') if m else None


def parse_guarantor_bank(text):
    t = (text or '').strip()
    if not t or '銀行' not in t:
        return None
    m = re.search(r'([一-龥]{2,6}?)(?:商業儲蓄|國際商業|商業|工商|儲蓄)?銀行', t)
    return (m.group(1) + '銀') if m else None


def _field(body, key_pat):
    """抓內文「N.<key>:<text>」到下一個「N.」項目為止。容忍雙冒號、空白值、無換行。"""
    m = re.search(r'\d{1,2}\s*\.\s*' + key_pat + r'\s*[:：]+\s*(.*?)(?=\s*\n?\s*\d{1,2}\s*\.\s*[^\d\s.%]|\Z)',
                  body or '', re.S)
    return m.group(1).strip() if m else ''


def _split_by_seq(text):
    """把一個欄位的文字依「第N次」拆成各序號專屬段落,回 (per_seq, 未指明序號的共用文字)。

    科嶠 4542 是「有拆」的樣板 — 第 11 項逐行寫:
        國內第二次無擔保轉換公司債：採詢價圈購方式辦理公開承銷。
        國內第三次無擔保轉換公司債：採競價拍賣方式辦理公開承銷。
    由田 3455 是「沒拆」的樣板 —「國內第一、二次…採詢價圈購及競價拍賣…」合寫成一句。
    (「第一、二次」中間的頓號讓 PAT_CB_NUM 抓不到序號 → 自然落到共用,正是我們要的。)
    """
    per, shared = {}, []
    for line in re.split(r'[\n；;]+', text or ''):
        if not line.strip():
            continue
        seqs = set(P.parse_cb_seqs(line))
        if len(seqs) == 1:
            per.setdefault(seqs.pop(), []).append(line.strip())
        else:
            shared.append(line.strip())
    return {k: ' '.join(v) for k, v in per.items()}, ' '.join(shared)


def _field_seq(body, key_pat, target_seq):
    """回 (適用本檔的文字, 是否為本檔專屬)。
       欄位有逐序號拆分且含 target → 專屬段落;有拆分但不含 target → ('', True) 本欄不適用;
       沒拆分 → (全文, False) 由呼叫端判斷能不能共用。"""
    txt = _field(body, key_pat)
    if not txt:
        return '', False
    per, shared = _split_by_seq(txt)
    if per and target_seq:
        return (per[target_seq], True) if target_seq in per else ('', True)
    return txt, False


def parse_board_body(body, title='', target_seq=None):
    b = body or ''
    # 一則公告涵蓋多檔 (「第一次及第二次」「第二次…暨第三次」) → 共用欄位不能直接套到單一檔
    multi = len(set(P.parse_cb_seqs(title or ''))) >= 2
    amt_txt, amt_own = _field_seq(b, '發行總額', target_seq)
    mth_txt, _ = _field_seq(b, '承銷方式', target_seq)
    prc_txt, _ = _field_seq(b, '發行價格', target_seq)
    amount = parse_amount_yi(amt_txt)
    # 🔴 多檔公告的共用「發行總額」是【兩檔合計】,不是本檔的 (由田:合計上限十億,實為 7+3)。
    #    沒逐檔拆分就不填,寧可留空等券商檔。
    if amount is not None and multi and not amt_own:
        amount = None
    attrs = {
        'amount': amount,
        'term': parse_term(_field_seq(b, '發行期間', target_seq)[0]),
        'method': parse_method(mth_txt, prc_txt),
        'underwriter': norm_underwriter(_field_seq(b, r'(?:承銷或代銷機構|承銷機構|主辦承銷商|承銷商)', target_seq)[0]),
        'is_ecb': ('海外' in (title or '')) or bool(re.search(r'美金|美元|USD', amt_txt)),
        # 「發行總面額上限…」= 上限不是實際額 (綠茵 68463 上限 3 億、稿本實發 2.5 億)
        'amount_cap': bool(re.search(r'上限|不超過|以內|為限', amt_txt or '')),
    }
    if attrs['underwriter'] and ('有擔保' in (title or '') or '有擔保' in b[:400]):
        bank = (parse_guarantor_bank(_field(b, r'擔保品[^:：]*'))
                or parse_guarantor_bank(_field(b, '發行保證人')))
        if bank:
            attrs['underwriter'] = f'{attrs["underwriter"]}({bank})'
    return attrs


# ── DB ────────────────────────────────────────────────────────────────
def _empty(v):
    return v is None or str(v).strip() in ('', '未定', '0', '0.0', 'None', '未定(未定)')


def _same(a, b):
    try:
        return abs(float(a) - float(b)) < 1e-6
    except (TypeError, ValueError):
        return str(a).strip() == str(b).strip()


def _same_attr(k, a, b):
    if k == 'underwriter':
        import backfill_primary_dates as _bp
        return _bp._canon_uw(a) == _bp._canon_uw(b)
    return _same(a, b)


_BROKER_CACHE = {}


def broker_attrs(cb):
    """最新統一證券商檔裡這檔的 方式/承銷商/發行額/年期 (讀一次快取);讀不到回 {}。"""
    if 'rows' not in _BROKER_CACHE:
        try:
            import backfill_primary_dates as _bp
            rows = _bp.read_rows(_bp.latest_unisec_xlsx())
            for it in rows:                        # 先用名稱校正代號再合併 (同 backfill main;十銓五 49674、威剛九 3260)
                it['cb'] = _bp._cb_from_name(it.get('name'), it['cb']) or it['cb']
            _BROKER_CACHE['rows'] = {r['cb']: r for r in _bp.merge_dupes(rows)}
        except Exception as e:
            print(f'  [WARN] 讀統一證檔失敗 (不做兩源比對): {e}')
            _BROKER_CACHE['rows'] = {}
    r = _BROKER_CACHE['rows'].get(cb) or {}
    return {k: r.get(k) for k in ATTRS if r.get(k) not in (None, '', '未定')}


_PAT_AMT_PINNED = re.compile(r'\[(?:發行額|attr fix:[^\]]*amount)[^\]]*(?:手動監督修正|修正計畫公告|公會)')


def _amount_pinned(cb, note):
    """發行額是不是被比董事會公告/券商檔更權威的來源確認過 (手動監督修正、公司修正計畫公告、公會承銷張數、人工確認帳)。"""
    if _PAT_AMT_PINNED.search(note or ''):
        return True
    try:
        import json as _json
        cf = _json.loads((HERE / 'logs' / 'method_conflicts.json').read_text(encoding='utf-8'))
        if cb in set((cf.get('twsa') or {}).get('amount_confirmed') or []):
            return True
    except Exception:
        pass
    try:
        import json as _json
        ver = _json.loads((HERE / 'method_verified.json').read_text(encoding='utf-8'))
        if isinstance(ver.get(cb), dict) and 'amount' in ver[cb]:
            return True
    except Exception:
        pass
    return False


def apply_attrs(conn, cb, attrs, dry_run=False, authoritative=False, src=''):
    """空欄直接填 (手填值如聯電 23031/23032 不動)。回 (note, warns)。

    DB 已有值而且跟公告不同時:
      - authoritative=True (公司的「修正計畫內容」公告,最新、最高權威) → 覆寫。
      - 【只限發行額】公告跟最新統一證檔一致、DB 差到 5 倍以上 (單位誤植) 而且沒被更權威來源釘住 → 覆寫。
        (2026-12-03 日電貿二三:公告 20/30 億、統一證後來也改成 20/30,DB 停在統一證 11/08 誤植的 2/3 億)
        🔴 方式/承銷商/年期不套這條:董事會公告與統一證都可能比 DB 舊 — 華建五 25305 10-16 公告改詢圈、
           公會詢圈 4 億,統一證到 10-19 還寫競拍/9 億;兩源一致就蓋會每晚把對的值翻回去 (審查 12-03)。
      - 其他 → 只報 (warns)。原始董事會公告的發行額是「上限」,券商檔可能是後來的實際額 (昇陽半導體 上限 15、券商 7.5),不能單憑公告蓋掉。
    覆寫會在 issued.note 留 [attr fix …] 標記。
    """
    row = conn.execute('SELECT method, underwriter, amount, term, note FROM issued WHERE cb_code=?', (cb,)).fetchone()
    if not row:
        return None, []
    sets, vals, notes, warns, fixes = [], [], [], [], []
    brk = None
    for k in ATTRS:
        v = attrs.get(k)
        if v is None:
            continue
        if _empty(row[k]):
            sets.append(f'{k}=?')
            vals.append(v)
            notes.append(f'{k}={v}')
        elif not _same_attr(k, row[k], v):
            why = None
            # 公告寫的是上限、DB 是上限內的合理實際額 (≥ 上限 3 成) → 兩邊都對,不改也不報。
            #   低於 3 成 (日電貿 DB 2 億 vs 上限 20 億) 多半是單位誤植 → 照常走兩源規則/報。
            within_cap = False
            if k == 'amount' and attrs.get('amount_cap'):
                try:
                    within_cap = 0.3 * float(v) <= float(row[k]) < float(v)
                except (TypeError, ValueError):
                    pass
            if cb not in METHOD_PROTECTED:
                if authoritative and not within_cap:
                    why = src or '公司修正公告'
                elif k == 'amount' and not within_cap:
                    try:
                        a, b = float(row[k]), float(v)
                        typo = a > 0 and b > 0 and max(a, b) / min(a, b) >= 5
                    except (TypeError, ValueError):
                        typo = False
                    if typo and not _amount_pinned(cb, row['note']):
                        brk = broker_attrs(cb) if brk is None else brk
                        if brk.get(k) is not None and _same_attr(k, brk[k], v):
                            why = f'{src or "董事會公告"}＋統一證檔一致'
            if why:
                sets.append(f'{k}=?')
                vals.append(v)
                fixes.append(f'{k} {row[k]}→{v} ({why})')
            elif not within_cap:
                warns.append(f'{k}: 公告={v} / DB={row[k]}')
    if sets:
        now = datetime.now().strftime('%Y-%m-%d %H:%M:%S')
        sets.append('updated_at=?')
        vals.append(now)
        if fixes:
            sets.append("note=COALESCE(note,'')||?")
            vals.append(f' [attr fix: {"; ".join(fixes)} · board_attrs @ {now[:16]}]')
            sets.append('last_status_update=?')
            vals.append(now)
            sets.append('last_status_note=?')
            vals.append('屬性更正 ' + '; '.join(fixes))
        vals.append(cb)
        if not dry_run:
            conn.execute(f'UPDATE issued SET {", ".join(sets)} WHERE cb_code=?', vals)
    notes += fixes
    return (' / '.join(notes) if notes else None), warns


def _iso(spoke_date):
    s = str(spoke_date or '')
    return f'{s[:4]}-{s[4:6]}-{s[6:8]}' if len(s) == 8 else None


def apply_method_change(conn, sess, cb, item, dry_run=False):
    """MOPS「變更承銷方式」公告 → 內文第 11 項的新方式覆寫 DB。回 (note|None, 說明)。

    公司自己的重大訊息是權威序最高的來源 (高於公會/稿本/券商檔),所以這裡是【覆寫】不是只報;
    但內文解析不出單一方式 (兩檔合寫/措辭沒見過) 就不動,海外 CB 與手填保護也不動。"""
    if cb in METHOD_PROTECTED:
        return None, '手填保護'
    if '海外' in (item.get('title') or '') or '轉換公司債' not in re.sub(r'\s+', '', item.get('title') or ''):
        return None, '海外CB/非轉換公司債'
    _ld = conn.execute('SELECT listing_date FROM issued WHERE cb_code=?', (cb,)).fetchone()
    _ld = str((_ld[0] if _ld else '') or '')[:10]
    if _ld and _ld != '未定' and _ld < (_iso(item.get('spoke_date')) or ''):
        return None, f'已於 {_ld} 掛牌 (公告晚於掛牌 = 代號推錯到舊債)'
    body = P.fetch_mops_detail(sess, item)
    if not body:
        return None, '內文抓不到'
    attrs = parse_board_body(body, item.get('title') or '', target_seq=P.cb_code_seq(cb))
    new = attrs.get('method')
    if not new:
        # 自由格式 (華建五 10-16):標題+內文找「由競價拍賣變更為詢價圈購」,只有一種目標方式才算數
        tos = {m.group(1) for m in _PAT_CHANGE_TO.finditer(re.sub(r'\s+', '', (item.get('title') or '') + body))}
        if len(tos) == 1:
            new = '詢圈' if tos.pop() == '詢價圈購' else '競拍'
    row = conn.execute('SELECT method FROM issued WHERE cb_code=?', (cb,)).fetchone()
    if not row:
        return None, '不在 issued'
    if not new:
        return None, '內文解析不出單一承銷方式'
    cur = str(row['method'] or '').strip()
    if new in cur:
        return None, f'DB 已是{new}'
    iso = _iso(item.get('spoke_date'))
    note = f'方式 {cur or "空"}→{new} (MOPS {iso} 公告變更承銷方式)'
    if not dry_run:
        now = datetime.now().strftime('%Y-%m-%d %H:%M:%S')
        conn.execute('''UPDATE issued SET method=?, note=COALESCE(note,'')||?, last_status_update=?,
                        last_status_note=?, updated_at=? WHERE cb_code=?''',
                     (new, f' [{note} · scan_cb_disclosures @ {now[:16]}]', now, note, now, cb))
    return note, 'ok'


def _key(it):
    """公告唯一鍵。🔴 MOPS 的 seq_no【不是】唯一 — 緯穎 6669 在 2026-08-07 有三則公告都是 seq_no='1'
    (調整配股率 / 海外CB轉換基準日 / 董事會決議發行國內第一次CB),只用 (日期, seq_no) 去重會把
    董事會那則當重複丟掉 → 「找不到董事會公告」。(日期, 時間, seq_no) 才是 MOPS detail 的真正主鍵。"""
    return (str(it.get('spoke_date')), str(it.get('spoke_time')), str(it.get('seq_no')))


def find_board_items(sess, stock, months, cb_seq):
    """該公司在指定 (西元年, 月) 清單裡的「董事會決議發行轉換公司債」公告,依序號過濾。
       回 (國內清單, 海外清單)。"""
    seen, dom, ecb = set(), [], []
    for yy, mm in months:
        mk = (str(stock), yy, mm)
        items = _LIST_MEMO.get(mk)
        if items is None:
            items = P.query_mops_list(sess, stock, yy - 1911, mm)
            if not items:
                # MOPS 被擋時回空清單不是例外 (見 scan_cb_disclosures.query_company 的血案);
                # 上市櫃公司一個月幾乎不可能零公告 → 空 = 多半被擋,等一下重試一次。
                time.sleep(1.2)
                items = P.query_mops_list(sess, stock, yy - 1911, mm)
            if items:
                _LIST_MEMO[mk] = items
            time.sleep(0.4)
        for it in items:
            key = _key(it)
            if key in seen:
                continue
            seen.add(key)
            t = re.sub(r'\s+', '', it['title'])
            revise = is_plan_revise(t)
            # 2026-12-07:跟 scan 同一套判讀 (board_title_kind) — 以前 PAT_BOARD 命中就收,私募 (「董事會決議發行
            #   國內第一次私募…」會配到公開的第一次)、代子公司、增資基準日、PAT_BOARD_EXCLUDE 的字都沒排;
            #   「董事會決議辦理/募集…」(沒有「發行」) 也要收。海外照收、下面分到 ecb 判「純海外」。
            kind = board_title_kind(t, overseas_ok=True)
            if not (kind or revise):
                continue
            if _PAT_NOT_BOARD.search(t):
                continue
            seqs = P.parse_cb_seqs(t)
            if cb_seq and seqs and cb_seq not in seqs:
                continue
            it = dict(it, _revise=revise, _supp=(kind == 'supp' and not revise))
            (ecb if '海外' in t else dom).append(it)
    return dom, ecb


# 同一行程內 (夜間 --verify 72 檔) 同公司多檔 (30902/30903、37061/37062…) 共用月份清單,少打一半 MOPS。
#   12-02 夜間跑 22.8 分、11-30/12-01 撞 1800 秒逾時 → 能省就省。
_LIST_MEMO = {}


def _revise_months_cached(stock, board_iso, cb_seq):
    """董事會月 +2 起到上個月,MOPS 月清單快取 (mops_cache.db,scan 每天全市場掃過) 裡有本檔「修正計畫」公告的月份。
    零網路:快取沒有/過期就當沒有 (當月的修正公告由 scan_cb_disclosures 的 plan_revise 分類即時處理)。
    熙特爾 77401:董事會 08/10、修正公告 11/09,只看董事會月 ±1 永遠看不到。"""
    try:
        import mops_client as MC
    except Exception:
        return []
    out = []
    y, m = int(board_iso[:4]), int(board_iso[5:7])
    today = datetime.now()
    for k in range(2, 13):
        yy, mm = y, m + k
        while mm > 12:
            mm -= 12
            yy += 1
        if (yy, mm) >= (today.year, today.month):
            break
        hit = MC.CACHE.get(str(stock), yy - 1911, mm)
        for it in (hit[0] if hit else []):
            t = re.sub(r'\s+', '', it.get('title') or '')
            if not is_plan_revise(t):
                continue
            seqs = P.parse_cb_seqs(t)
            if cb_seq and seqs and cb_seq not in seqs:
                continue
            out.append((yy, mm))
            break
    return out


def _months_around(iso, span):
    y, m = int(iso[:4]), int(iso[5:7])
    out = []
    for off in range(-span, span + 1):
        yy, mm = y, m + off
        while mm < 1:
            mm += 12; yy -= 1
        while mm > 12:
            mm -= 12; yy += 1
        out.append((yy, mm))
    return out


def _months_last(n):
    today = datetime.now()
    out = []
    for i in range(n):
        d = (today.replace(day=15) - timedelta(days=30 * i))
        out.append((d.year, d.month))
    return sorted(set(out))


def fill_from_announcement(conn, sess, cb, stock, board_iso, dry_run=False, verify=False, extra_months=None):
    """給一檔 CB:找它的董事會公告 (＋之後的「修正計畫內容」公告),抓內文,回填屬性。
       extra_months:另外要查的 (西元年, 月),scan 抓到當月修正公告時傳進來。
       回 {'note': 寫了什麼|None, 'warns': [公告與DB不符], 'ecb_only': bool,
           'board_fixed': (舊,新)|None, 'skip': str|None}"""
    out = {'note': None, 'warns': [], 'ecb_only': False, 'board_fixed': None, 'skip': None}
    row = conn.execute('SELECT method, underwriter, amount, term, fm_board_decision_date, note FROM issued WHERE cb_code=?',
                       (cb,)).fetchone()
    if not row:
        out['skip'] = '不在 issued'
        return out
    if not any(_empty(row[k]) for k in ATTRS) and not verify:
        # 預設早退省網路 (scan 每抓到一則公告就呼叫一次)。--verify 時仍要往下比對,
        # 否則「欄位都填滿但值是錯的」永遠不會被發現 (科嶠 2.5 vs 公告 5 億就是這樣潛伏的)。
        out['skip'] = '屬性已齊'
        return out
    cb_seq = P.cb_code_seq(cb)
    months = _months_around(board_iso, 1)
    # 以前套用過的修正公告月份 (note 的 [attr fix … MOPS YYYY-MM-DD 修正計畫公告]) 每次都查:當月公告不在月快取、
    #   快取 20 天也會過期,看不到修正公告 → 最新一則變回原始董事會公告 → 跟 DB 對不上 (審查 12-03)
    noted = [(int(y), int(m)) for y, m in re.findall(r'MOPS (\d{4})-(\d{2})-\d{2} 修正計畫公告', row['note'] or '')]
    for ym in list(extra_months or []) + noted + _revise_months_cached(stock, board_iso, cb_seq):
        if ym not in months:
            months.append(ym)
    dom, ecb = find_board_items(sess, stock, months, cb_seq)
    if not dom:
        # 董事會月附近只有海外 (或什麼都沒有) → 放寬到近 12 個月找國內公告 (華邦電四:2 月是 ECB、9 月才國內)
        dom2, ecb2 = find_board_items(sess, stock, _months_last(12), cb_seq)
        dom = dom2
        _have = {_key(x) for x in ecb}
        ecb = ecb + [e for e in ecb2 if _key(e) not in _have]
    if not dom:
        out['ecb_only'] = bool(ecb)
        out['skip'] = '只有海外CB公告' if ecb else '找不到董事會公告'
        return out
    best = sorted(dom, key=lambda x: (str(x.get('spoke_date')), str(x.get('spoke_time'))))[-1]   # 重新決議 → 最新為準
    body = P.fetch_mops_detail(sess, best)
    time.sleep(0.3)
    if not body:
        out['skip'] = '內文抓不到'
        return out
    attrs = parse_board_body(body, best['title'], target_seq=cb_seq)
    if best.get('_revise') and not any(attrs.get(k) is not None for k in ATTRS):
        # 自由格式的修正公告 (「修訂發行及轉換辦法業經金管會核准」映興 115/09) 解析不出欄位
        #   → 退回最新一則原始董事會公告,照舊補空欄/比對 (不當權威)
        orig = [x for x in dom if not x.get('_revise')]
        if orig:
            best = sorted(orig, key=lambda x: (str(x.get('spoke_date')), str(x.get('spoke_time'))))[-1]
            body = P.fetch_mops_detail(sess, best) or ''
            time.sleep(0.3)
            attrs = parse_board_body(body, best['title'], target_seq=cb_seq)
    if best.get('_supp') and not attrs['is_ecb'] and any(attrs.get(k) is None for k in ATTRS):
        # 補充公告 (2026-12-07 評估):神達 115/09/29 那種整份重發、條件有改的,最新一則本來就該用 → 照舊取它;
        #   但「補充說明…」常只補一兩項 → 缺的欄位退回它補充的那則原始公告 (日期不晚於它的最新一則原始公告)。
        #   基準含修正公告 (補充前若已修正過,要拿修正後的值補,不是原始決議的舊值;審查 12-07)
        _bk = (str(best.get('spoke_date')), str(best.get('spoke_time')))
        base = [x for x in dom if not x.get('_supp')
                and (str(x.get('spoke_date')), str(x.get('spoke_time'))) <= _bk]
        if base:
            ob = sorted(base, key=lambda x: (str(x.get('spoke_date')), str(x.get('spoke_time'))))[-1]
            ob_body = P.fetch_mops_detail(sess, ob) or ''
            time.sleep(0.3)
            oa = parse_board_body(ob_body, ob['title'], target_seq=cb_seq)
            if not oa['is_ecb']:
                for k in ATTRS:
                    if attrs.get(k) is None and oa.get(k) is not None:
                        attrs[k] = oa[k]
                        if k == 'amount':
                            attrs['amount_cap'] = oa.get('amount_cap')
    if attrs['is_ecb']:
        out['ecb_only'] = True
        out['skip'] = '內文是外幣 (ECB)'
        return out
    _bi = _iso(best.get('spoke_date'))
    if best.get('_revise') and re.search(r'修正前|變更前|原訂|原計畫|原發行|由.{0,40}(?:修正|變更|調整|調降|調增|改)為', body):
        # 內文是「修正前/修正後」對照或「由X修正為Y」→ 解析器取到的可能是舊值,不當權威,只報
        out['note'], out['warns'] = apply_attrs(conn, cb, attrs, dry_run, src=f'MOPS {_bi} 修正計畫公告(對照式)')
    elif best.get('_revise'):
        # 最新一則是公司的「修正計畫內容」公告 → 覆寫 (公司修正 = 最高權威;12-03 熙特爾 77401)
        out['note'], out['warns'] = apply_attrs(conn, cb, attrs, dry_run, authoritative=True,
                                                src=f'MOPS {_bi} 修正計畫公告')
    else:
        out['note'], out['warns'] = apply_attrs(conn, cb, attrs, dry_run,
                                                src=f'MOPS {_bi} 董事會{"補充" if best.get("_supp") else ""}公告')
    if not out['note']:
        # 2026-11-03 映興二:公告明寫「採競價拍賣」、DB 也是競拍,這裡卻印「內文無可用屬性」→ 被誤讀成公告沒寫方式。
        #   有解析出值、只是跟 DB 一樣 → 照實說一致。
        if any(attrs.get(k) is not None for k in ATTRS):
            out['skip'] = '內文屬性與 DB 一致 (' + ' / '.join(f'{k}={attrs[k]}' for k in ATTRS
                                                     if attrs.get(k) is not None) + ')'
        else:
            out['skip'] = '內文無可用屬性 (授權董事長/待定/多檔合寫無法歸屬)'
    # 董事會日被 ECB 污染?DB 日期不在任何國內公告日、卻在海外公告日 → 改成最新國內公告日
    cur_bd = (row['fm_board_decision_date'] or '')[:10]
    dom_dates = {_iso(i.get('spoke_date')) for i in dom}
    ecb_dates = {_iso(i.get('spoke_date')) for i in ecb}
    # 董事會日只認原始公告:best 是補充公告或「修正計畫內容」公告時改用最新一則原始公告的日期 (審查 12-07)
    _orig = [x for x in dom if not x.get('_supp') and not x.get('_revise')]
    best_iso = _iso((sorted(_orig, key=lambda x: (str(x.get('spoke_date')), str(x.get('spoke_time'))))[-1]
                     if _orig and (best.get('_supp') or best.get('_revise')) else best).get('spoke_date'))
    if cur_bd and best_iso and cur_bd not in dom_dates and cur_bd in ecb_dates:
        if not dry_run:
            now = datetime.now().strftime('%Y-%m-%d %H:%M:%S')
            conn.execute('''UPDATE issued SET fm_board_decision_date=?, last_status_update=?, last_status_note=?
                            WHERE cb_code=?''',
                         (best_iso, now, f'董事會決議 {best_iso} (原 {cur_bd} 為海外CB公告,已更正)', cb))
        out['board_fixed'] = (cur_bd, best_iso)
    return out


# ── 在途案沒有董事會日 → 往回找董事會公告 (2026-12-07 博磊一 35811) ──
#   夜間 --verify 只挑「有董事會日」的案子;統一證「董事會通過段」或申報清單先進來的案子 (2026-05-08 初次匯入
#   14 檔) 沒有董事會日,從沒跟公告比對過。博磊一 DB 年期 5Y,113/11/07 公告寫 3 年、統一證也 3Y,pulse 每 30 分鐘
#   印一次「券商檔與 DB 不一致」卻沒有公告可以定案。
#   往回 NOBD_MONTHS 個月、由新到舊逐月看標題清單 (mops_client.fetch_month_retry:有月快取、分得出「被擋」跟「這月沒公告」),
#   找到本序號的【原始】國內董事會公告就停。只要日期,不抓內文 (內文由之後的 fill_from_announcement 比對)。
#   MOPS 一個月一次請求,很貴:找過沒有的記在 NOBD_STATE,NOBD_RETRY_DAYS 天內不重找;每次執行最多花 --nobd-budget 秒
#   (夜間 deep 整支 1800 秒逾時,本體約 5~8 分)。
#   審查 12-07 抓到的坑 (第一版差點寫錯):
#     - 補充公告 (「(補充公告)本公司董事會決議發行…」) 也中 PAT_BOARD,同月取最新會拿到補充日 → 只認原始公告、同月取最早;
#     - 標題沒寫第幾次 (聯鈞 3450 115/08/13「董事會決議發行國內無擔保轉換公司債」是聯鈞一的) 會被任何序號配到
#       → 第二次以上、或同公司別檔已用這天,只報不寫;
#     - MOPS 被擋回空清單不能當「沒有」記 30 天;私募、代子公司、海外不算。
NOBD_MONTHS = 36
NOBD_RETRY_DAYS = 30
NOBD_STATE = HERE / 'logs' / 'board_date_search.json'
_PAT_NOT_BOARD = re.compile(r'更正|撤銷|停止|終止|廢止')


# ── 董事會發行公告的標題判讀 (2026-12-07 收斂成一處:scan.classify / find_board_items / find_board_date 共用) ──
#   以前三處各判各的:scan 只認 D.PAT_BOARD (要有「發行」)、find_board_items 沒排補充/私募、find_board_date 另一套。
# 「董事會決議(通過)辦理/募集國內…轉換公司債」標題沒有「發行」,D.PAT_BOARD 不認 (正淩 8147 115/08/12、春雨 2012 115/08/27)
_PAT_BOARD_ALT = re.compile(r'董事會.{0,12}(?:決議|通過).{0,12}(?:辦理|募集).{0,30}(?:可轉換|轉換)\s*公司債')
# 補充/補正公告常是【整份重發、條件有改】:神達 3706 115/09/29「(補充115/8/11公告)…(變更發行額度)」第一次上限 80→100 億,
#   內文還寫「董事會決議日期:115/09/29」→ 屬性要看它 (較新),但董事會日只認原始公告。
#   只認公告用語 (「(補充公告)」「補充說明」「補充115/8/11公告」「補充原…公告」),「補充營運資金」不算 (審查 12-07)
_PAT_SUPP = re.compile(r'補充(?:公告|說明|揭露|資料|原|\d|\(|（)|補正')
# 私募:「私募」後面到轉換公司債之間沒有「發行」= 私募的轉換公司債 (「辦理私募國內無擔保轉換公司債」「以私募方式辦理
#   第三次國內無擔保可轉換公司債」「私募普通股及/或國內無擔保轉換公司債」);「辦理私募普通股及發行國內第三次無擔保
#   轉換公司債」「發行…轉換公司債暨私募普通股」這種合寫的公開案不能被排掉。
#   「以私募方式發行國內第一次…轉換公司債」中間雖有「發行」也是私募 → 第二條 (到公司債之間不能有 及/暨/、/並,
#   「以私募方式辦理現金增資發行普通股及發行國內第三次…」才不會被排掉) (審查 12-07)
_PAT_PRIVATE = re.compile(r'私募(?:(?!發行).){0,40}?(?:可轉換|轉換)\s*公司債'
                          r'|私募方式(?:(?!及|暨|、|並).){0,20}?(?:可轉換|轉換)\s*公司債')
# 代子公司公告 (「代子公司開發資本所屬之CIII…」「代重要子公司聖暉系統集成…公告董事會決議發行」)
_PAT_SUBSID = re.compile(r'代.{0,6}子公司|子公司.{0,20}(?:公告|董事會)')
# 不是「決議發行」本身:增資基準日、轉換價格、撤回、不予執行、不繼續辦理;買回/賣回/贖回只算「對轉換公司債」的
#   (「決議買回本公司發行之…轉換公司債」),「發行…轉換公司債及買回庫藏股」合寫的公開案不排 (審查 12-07)
_PAT_NOT_ISSUE = re.compile(r'轉換價格|撤回|不予執行|不繼續'
                            r'|(?:買回|賣回|贖回)[^及暨、與並]{0,30}?轉換\s*公司債|轉換\s*公司債[^及暨、與並]{0,8}(?:買回|賣回|贖回)')


def _not_issue(t):
    """t (已去空白) 不是「決議發行」本身。基準日只看提到公司債的那個子句:「訂定…轉換公司債轉換發行新股之增資基準日」
    不算發行;「發行…轉換公司債暨訂定現金增資基準日」合寫的是 (審查 12-07)。轉換價格不拆子句 (訂價公告常見「…發行
    條件及轉換價格」,拆了會被當成董事會公告)。"""
    if _PAT_NOT_ISSUE.search(t):
        return True
    if '基準日' in t:
        cb_parts = [p for p in re.split(r'暨|並|、|及(?!/)', t) if '公司債' in p]
        return not cb_parts or any('基準日' in p for p in cb_parts)
    return False


def _board_exclude():
    try:
        import fetch_mops_milestones as M                       # 跟 scan_cb_disclosures 同一組排除字 (含「海外」「更正」)
        return M.PAT_BOARD_EXCLUDE
    except Exception:
        return re.compile(_PAT_NOT_BOARD.pattern + '|海外')


def board_title_kind(title, overseas_ok=False):
    """公告標題是不是本公司「董事會決議發行(辦理/募集)轉換公司債」:
         'orig' 原始公告 / 'supp' 補充・補正公告 (整份重發、條件可能有改) / None 不是。
       私募、代子公司、增資基準日、轉換價格、贖回、撤回、不繼續辦理、更正、海外…一律 None。
       overseas_ok=True:海外也回 'orig'/'supp' (find_board_items 要收 ECB 公告判「純海外」,呼叫端自己分)。"""
    t = re.sub(r'\s+', '', title or '')
    if not (D.PAT_BOARD.search(t) or _PAT_BOARD_ALT.search(t)):
        return None
    if _board_exclude().search(t.replace('海外', '') if overseas_ok else t):
        return None
    if _PAT_PRIVATE.search(t) or _PAT_SUBSID.search(t) or _not_issue(t):
        return None
    return 'supp' if _PAT_SUPP.search(t) else 'orig'


def _is_orig_board_title(t):
    """原始的國內「董事會決議發行轉換公司債」公告標題 (t 已去空白)。"""
    return board_title_kind(t) == 'orig'


def _roc_iso(s):
    m = re.match(r'\s*(\d{2,3})/(\d{1,2})/(\d{1,2})', str(s or ''))
    return f'{int(m.group(1)) + 1911:04d}-{int(m.group(2)):02d}-{int(m.group(3)):02d}' if m else None


def find_board_date(sess, stock, cb_seq, months_back=NOBD_MONTHS, deadline=None):
    """由新到舊逐月找本序號的原始董事會公告。回 (董事會日 ISO|None, 狀態, 標題|None)。
    狀態:'found' 標題寫了本檔是第幾次 / 'noseq' 標題沒寫第幾次 (可能是同公司別檔,呼叫端決定寫不寫) /
          'none' 每個月都有明確答覆、就是沒有 / 'blocked' 有月份 MOPS 沒給明確答覆而且沒找到 / 'timeout' 時間到。"""
    import mops_client as MC
    blocked = 0
    noseq = None
    for yy, mm in sorted(_months_last(months_back), reverse=True):
        if deadline and time.time() > deadline:
            return None, 'timeout', None
        items, st = MC.fetch_month_retry(sess, str(stock), yy - 1911, mm)
        if st not in MC.FINAL:
            blocked += 1
            continue
        cands = []
        for it in items or []:
            t = re.sub(r'\s+', '', it.get('title') or '')
            if not _is_orig_board_title(t):
                continue
            seqs = P.parse_cb_seqs(t)
            if cb_seq and seqs and cb_seq not in seqs:
                continue
            iso = _roc_iso(it.get('date'))
            if iso:
                cands.append((iso, bool(seqs), t))
        if not cands:
            continue
        if blocked:
            # 比它新的月份有沒看到的 → 不能確定這則是最新決議 (聯德五 2023 撤回、2026-11 重新決議那種) → 下次重找
            return None, 'blocked', None
        withseq = [c for c in cands if c[1]]
        if withseq:
            iso, _s, t = min(withseq)                           # 寫明本序號的最權威;同月取最早 (原始決議)
            return iso, 'found', t
        if noseq is None:
            noseq = min(cands)
            # 標題沒寫第幾次:先記著、繼續往舊找 — 更舊的月份若有寫明本序號的,那則才是本檔
            #   (較新的無序號公告可能是下一檔:scan 推不出代號,DB 裡沒有那列)。審查 12-07
    if blocked:
        return None, 'blocked', None                            # 有月份沒看到 (含無序號那則之後的舊月份) → 下次重找
    if noseq:
        return noseq[0], 'noseq', noseq[2]
    return None, 'none', None


def fill_missing_board_dates(conn, sess, dry_run=False, budget_sec=240, only=None, force=False):
    """在途、沒董事會日的案子往回找董事會公告,找到就補 fm_board_decision_date (只填空值、留痕)。
       only:只找這些 cb (--cbs);force:不管上次找過沒。回 [(cb, 董事會日)]。"""
    import json as _json
    rows = conn.execute('''SELECT cb_code, stock_code, company, receipt_date, eff_date, note FROM issued
        WHERE (fm_board_decision_date IS NULL OR trim(fm_board_decision_date) = '')
          AND COALESCE(is_legacy,0) != 1 AND COALESCE(is_withdrawn,0) != 1
          AND (listing_date IS NULL OR listing_date = '' OR listing_date = '未定'
               OR substr(listing_date,1,10) >= date('now'))
          AND stock_code IS NOT NULL AND trim(stock_code) != ''
        ORDER BY cb_code''').fetchall()
    rows = [r for r in rows if not only or r['cb_code'] in only]
    if only and len(rows) < len(only):
        print(f'  (沒董事會日但不是在途案,不找:{", ".join(sorted(set(only) - {r["cb_code"] for r in rows}))})')
    if not rows:
        return []
    try:
        state = _json.loads(NOBD_STATE.read_text(encoding='utf-8'))
    except Exception:
        state = {}
    now = datetime.now()
    deadline = time.time() + budget_sec if budget_sec else None
    found, n_try, n_stop = [], 0, 0
    try:
        import db as _dbm
        hist = _dbm._hist_codes()            # cb168 全歷史代號:在裡面 = 早就發行過的舊債,DB 還掛在途是資料問題,不找
    except Exception:
        hist = set()
    for r in rows:
        cb, stock, name = r['cb_code'], str(r['stock_code']).strip(), (r['company'] or '')[:8]
        st = state.get(cb) or {}
        if cb in hist:
            print(f'  · {cb} {name:8s} 代號在 cb168 歷史清單 (舊債),不找董事會日 — DB 在途狀態待人工確認')
            continue
        if not force:
            if st.get('written') or 'board_attrs 往回找' in (r['note'] or ''):
                # 補過、現在又是空的 = 有人清掉 (否決) → 不再自動寫回 (note 標記也算:第一版補的沒進狀態檔)
                print(f'  · {cb} {name:8s} 董事會日補過後被清空,不再自動補 (要重找:--cbs {cb})')
                continue
            if st.get('searched_at'):
                try:
                    if (now - datetime.strptime(st['searched_at'], '%Y-%m-%d %H:%M:%S')).days < NOBD_RETRY_DAYS:
                        continue
                except (ValueError, TypeError):
                    pass
        n_try += 1
        seq = P.cb_code_seq(cb)
        bd, how, title = find_board_date(sess, stock, seq, deadline=deadline)
        ts = datetime.now().strftime('%Y-%m-%d %H:%M:%S')
        if how == 'timeout':
            n_stop = 1
            print(f'  ⏱ 往回找董事會日:超過 {budget_sec} 秒,{cb} 起其餘下次')
            break
        if how == 'blocked':
            print(f'  · {cb} {name:8s} MOPS 有月份沒給明確答覆、也沒找到 → 不記,下次重找')
            continue
        if how == 'none':
            state[cb] = {'searched_at': ts, 'found': None, 'months': NOBD_MONTHS}
            print(f'  · {cb} {name:8s} 近 {NOBD_MONTHS} 個月沒有董事會公告 ({NOBD_RETRY_DAYS} 天後再找)')
            continue
        if how == 'noseq':
            # 標題沒寫第幾次:同公司別檔已用這天 → 是別檔的 (聯鈞 115/08/13 是聯鈞一)。第二次以上要前一次的董事會日
            #   比它早才算本檔 (正淩四:正凌三董事會 2024-08-07、這則 2026-08-12「董事會決議通過辦理國內無擔保轉換公司債」)。
            sib = conn.execute('SELECT cb_code, fm_board_decision_date FROM issued WHERE stock_code=? AND cb_code != ?',
                               (stock, cb)).fetchall()
            other = next(((c,) for c, d in sib if str(d or '')[:10] == bd), None)
            prev = [str(d or '')[:10] for c, d in sib if seq and P.cb_code_seq(c) == seq - 1]
            prev_ok = (seq or 1) == 1 or (prev and prev[0] and prev[0] < bd)
            if other or not prev_ok:
                why = (f'是 {other[0]} 的董事會日' if other
                       else f'本檔是第 {seq} 次、前一次{"董事會日 " + prev[0] + " 不比它早" if prev and prev[0] else "沒有董事會日可對照"}')
                print(f'  ⚠ {cb} {name:8s} 找到 {bd}「{title[:40]}」但標題沒寫第幾次、{why} → 不寫,請人工確認')
                state[cb] = {'searched_at': ts, 'found': None, 'ambiguous': bd, 'title': title[:80],
                             'months': NOBD_MONTHS}
                continue
        later = [str(r[k] or '')[:10] for k in ('receipt_date', 'eff_date')
                 if re.match(r'\d{4}-\d{2}-\d{2}$', str(r[k] or '')[:10])]
        if later and bd > min(later):
            # 董事會一定在送件/生效之前;比它晚 = 找到的是下一次發行的公告
            print(f'  ⚠ {cb} {name:8s} 找到 {bd}「{title[:40]}」但晚於送件/生效 {min(later)} → 不寫,請人工確認')
            state[cb] = {'searched_at': ts, 'found': None, 'ambiguous': bd, 'title': title[:80], 'months': NOBD_MONTHS}
            continue
        print(f'  📅 {cb} {name:8s} 補董事會日 {bd}「{title[:40]}」(MOPS,往回找)')
        if not dry_run:
            try:
                conn.execute('''UPDATE issued SET fm_board_decision_date=?, note=COALESCE(note,'')||?,
                                last_status_update=?, last_status_note=?, updated_at=?
                                WHERE cb_code=? AND (fm_board_decision_date IS NULL OR trim(fm_board_decision_date) = '')''',
                             (bd, f' [board date {bd} · MOPS「{title[:40]}」· board_attrs 往回找 @ {ts[:16]}]',
                              ts, f'補董事會日 {bd} (MOPS 董事會公告)', ts, cb))
            except sqlite3.Error as e:
                print(f'  [WARN] {cb} 寫董事會日失敗 (下次重找): {e}')
                continue
        if not dry_run:
            conn.commit()        # 馬上放掉寫入鎖:12-07 第一版握著鎖找了 11 分鐘,16:00 那輪 pulse 好幾步 database is locked
        state[cb] = {'searched_at': ts, 'found': bd, 'written': bd, 'title': title[:80], 'months': NOBD_MONTHS}
        found.append((cb, bd))
    if not dry_run and n_try:
        try:
            NOBD_STATE.parent.mkdir(exist_ok=True)
            tmp = NOBD_STATE.with_suffix('.tmp')
            tmp.write_text(_json.dumps(state, ensure_ascii=False, indent=1), encoding='utf-8')
            tmp.replace(NOBD_STATE)
        except Exception as e:
            print(f'  [WARN] 寫 {NOBD_STATE.name} 失敗: {e}')
    print(f'沒董事會日的在途案 {len(rows)} 檔:本輪找 {n_try} 檔、補到 {len(found)} 檔'
          + (' (時間到,未找完)' if n_stop else ''))
    return found


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument('--dry-run', action='store_true')
    ap.add_argument('--cbs', help='逗號分隔 cb_code,只補這些')
    ap.add_argument('--days', type=int, default=400, help='董事會日在近 N 天內的在途案 (預設 400)')
    ap.add_argument('--no-ecb-fix', action='store_true', help='不要把純海外CB列標為 withdrawn')
    ap.add_argument('--verify', action='store_true',
                    help='連屬性已齊的也拉公告比對,印出不一致 (夜間 deep 用;會多打 MOPS)')
    ap.add_argument('--nobd-budget', type=int, default=240,
                    help='在途案沒董事會日 → 往回找董事會公告最多花幾秒 (0 = 不找;預設 240)')
    args = ap.parse_args()

    conn = sqlite3.connect(str(DB_PATH))
    conn.row_factory = sqlite3.Row
    if args.cbs:
        codes = [c.strip() for c in args.cbs.split(',') if c.strip()]
        ph = ','.join('?' * len(codes))
        rows = conn.execute(f'SELECT cb_code, stock_code, company, fm_board_decision_date FROM issued '
                            f'WHERE cb_code IN ({ph})', codes).fetchall()
    else:
        since = (datetime.now() - timedelta(days=args.days)).strftime('%Y-%m-%d')
        rows = conn.execute('''SELECT cb_code, stock_code, company, fm_board_decision_date FROM issued
            WHERE fm_board_decision_date >= ?
              AND (is_legacy IS NULL OR is_legacy != 1) AND (is_withdrawn IS NULL OR is_withdrawn != 1)
              AND (listing_date IS NULL OR listing_date = '' OR listing_date = '未定'
                   OR substr(listing_date,1,10) >= date('now'))
              AND (? = 1 OR method IS NULL OR method = '' OR method = '未定'
                   OR underwriter IS NULL OR underwriter = '' OR underwriter LIKE '未定%'
                   OR amount IS NULL OR amount = 0 OR term IS NULL OR term = '')
            ORDER BY fm_board_decision_date''', (since, 1 if args.verify else 0)).fetchall()
    print(f'目標 {len(rows)} 檔 ('
          + ('--verify:全部在途案,連已齊的也比對' if args.verify else '有董事會日、方式/承銷商/發行額/年期任一空') + ')')

    sess = requests.Session()
    sess.headers.update({'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64)'})
    n_fill = n_fix = n_warn = 0
    ecb_list = []
    rows = [dict(r) for r in rows]
    if args.nobd_budget > 0:
        only = ({r['cb_code'] for r in rows if not str(r['fm_board_decision_date'] or '').strip()}
                if args.cbs else None)
        if only is None or only:
            have = {r['cb_code'] for r in rows}
            try:
                got = fill_missing_board_dates(conn, sess, dry_run=args.dry_run, budget_sec=args.nobd_budget,
                                               only=only, force=bool(args.cbs))
            except Exception as e:                       # 這段壞掉不能拖垮夜間本體比對
                print(f'  [WARN] 往回找董事會日失敗 (本體照跑): {e}')
                got = []
            for cb, bd in got:
                # 剛補到日期的從沒跟公告比對過 → 這輪一定要比 (連屬性已齊的也比)
                for r in rows:
                    if r['cb_code'] == cb:
                        r['fm_board_decision_date'], r['_nobd'] = bd, True
                if cb not in have:
                    rr = conn.execute('SELECT stock_code, company FROM issued WHERE cb_code=?', (cb,)).fetchone()
                    rows.append({'cb_code': cb, 'stock_code': rr['stock_code'], 'company': rr['company'],
                                 'fm_board_decision_date': bd, '_nobd': True})
        elif args.cbs:
            print('  (--cbs 給的都已有董事會日)')
    for r in rows:
        cb, stock, name = r['cb_code'], r['stock_code'], (r['company'] or '')[:8]
        bd = (r['fm_board_decision_date'] or '')[:10]
        if not (stock and bd):
            continue
        try:
            res = fill_from_announcement(conn, sess, cb, stock, bd, dry_run=args.dry_run,
                                         verify=args.verify or bool(r.get('_nobd')))
        except Exception as e:
            print(f'  [WARN] {cb} {name}: {e}')
            continue
        if res['note']:
            n_fill += 1
            print(f'  ✓ {cb} {name:8s} {res["note"]}')
        for w in res.get('warns') or []:
            n_warn += 1
            print(f'  ⚠ {cb} {name:8s} 公告與 DB 不符 → {w}  (未覆寫,請人工確認)')
        if res['board_fixed']:
            n_fix += 1
            print(f'  🔧 {cb} {name:8s} 董事會日 {res["board_fixed"][0]} → {res["board_fixed"][1]} (原為海外CB公告)')
        if res['ecb_only']:
            ecb_list.append((cb, name))
            if not args.no_ecb_fix and not args.dry_run:
                conn.execute('UPDATE issued SET is_withdrawn=1, withdrawn_note=? WHERE cb_code=?',
                             (f'海外CB(ECB),非國內轉換公司債 — board_attrs {datetime.now():%Y-%m-%d}', cb))
        if not (res['note'] or res['board_fixed'] or res['ecb_only'] or res.get('warns')):
            print(f'  · {cb} {name:8s} {res["skip"]}')
        if not args.dry_run:
            conn.commit()        # 逐檔提交:寫入鎖不要握到整輪結束 (白天手動跑會撞 pulse 的 database is locked)
    if not args.dry_run:
        conn.commit()
    conn.close()

    if ecb_list:
        tag = ' — 已標 is_withdrawn=1 (可翻回)' if (not args.no_ecb_fix and not args.dry_run) else ' (未動)'
        print(f'\n🔴 純海外CB (ECB) 混在 issued 當國內案 {len(ecb_list)} 檔{tag}:')
        for cb, nm in ecb_list:
            print(f'   {cb} {nm}')
    print(f'\n回填 {n_fill} / 董事會日更正 {n_fix} / ECB {len(ecb_list)}' + ('  [dry-run]' if args.dry_run else ''))


if __name__ == '__main__':
    main()
