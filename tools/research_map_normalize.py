"""外資研究地圖 (research-map) broker / company-name normaliser.

Two ways to use it:

1. Inside the generator (preferred, fixes it at the source):

       from research_map_normalize import normalize_broker, fill_name
       b = normalize_broker(token)      # "CL" -> "CLSA", "CPO" -> None
       if b is None: ...                # not a broker: log it, mark report as unknown broker
       name = fill_name(code, name)     # "4573", "4573" -> "高明鐵"

2. As a post-processing step right before the generator commits/pushes
   (works without touching the generator's parsing code):

       python research_map_normalize.py <path-to>/research-map

   It rewrites index.html (the embedded DATA), events.json and calendar.ics
   in place and prints what it changed. Running it twice changes nothing.
"""
from __future__ import annotations

import json
import re
import sys
from collections import Counter
from pathlib import Path

# ---------------------------------------------------------------- brokers

# Canonical names, as the page already shows them.
CANONICAL = [
    "Morgan Stanley", "Goldman Sachs", "Daiwa", "Citi", "UBS", "J.P. Morgan",
    "BofA", "Nomura", "CLSA", "Macquarie", "廣發證券", "Bernstein", "HSBC",
    "Aletheia", "DBS", "Deutsche Bank", "Jefferies", "Barclays", "Mizuho",
    "SMBC Nikko", "Mirae Asset", "KGI", "Yuanta", "Fubon", "Sinopac",
]

# Short forms seen in file names / reactor lists -> canonical name.
# Keys are compared upper-case with spaces, dots, dashes and underscores removed.
ALIASES = {
    "MS": "Morgan Stanley", "MORGANSTANLEY": "Morgan Stanley",
    "GS": "Goldman Sachs", "GOLDMAN": "Goldman Sachs", "GOLDMANSACHS": "Goldman Sachs",
    "DAIWA": "Daiwa",
    "C": "Citi", "CITI": "Citi", "CITIGROUP": "Citi", "CITIBANK": "Citi",
    "UBS": "UBS",
    "JP": "J.P. Morgan", "JPM": "J.P. Morgan", "JPMORGAN": "J.P. Morgan",
    "BOFA": "BofA", "BAML": "BofA", "ML": "BofA", "MERRILL": "BofA",
    "MERRILLLYNCH": "BofA", "BANKOFAMERICA": "BofA",
    "NMR": "Nomura", "NOMURA": "Nomura",
    "CL": "CLSA", "CLSA": "CLSA",
    "MQ": "Macquarie", "MACQ": "Macquarie", "MACQUARIE": "Macquarie",
    "廣發": "廣發證券", "廣發證券": "廣發證券", "GF": "廣發證券", "GFSECURITIES": "廣發證券",
    "BERN": "Bernstein", "BERNSTEIN": "Bernstein", "ABBERNSTEIN": "Bernstein",
    "HSBC": "HSBC",
    "ALETHEIA": "Aletheia",
    "DBS": "DBS",
    "DB": "Deutsche Bank", "DEUTSCHE": "Deutsche Bank", "DEUTSCHEBANK": "Deutsche Bank",
    "JEF": "Jefferies", "JEFFERIES": "Jefferies",
    "BARC": "Barclays", "BARCLAYS": "Barclays",
    "MIZUHO": "Mizuho",
    "SMBC": "SMBC Nikko", "SMBCNIKKO": "SMBC Nikko",
    "MIRAE": "Mirae Asset", "MIRAEASSET": "Mirae Asset",
    "KGI": "KGI", "凱基": "KGI",
    "YUANTA": "Yuanta", "元大": "Yuanta",
    "FUBON": "Fubon", "富邦": "Fubon",
    "SINOPAC": "Sinopac", "永豐": "Sinopac",
}
for _n in CANONICAL:
    ALIASES.setdefault(re.sub(r"[\s._\-]", "", _n).upper(), _n)

# Tokens known to land in the broker slot that are topics, not brokers.
# Anything not in ALIASES is rejected anyway; this list only makes the log clearer.
KNOWN_NON_BROKERS = {"CPO", "AI", "HBM", "ASIC", "GPU", "CCL", "ABF", "PCB",
                     "SERVER", "EV", "NOTE", "MEMO", "UPDATE", "FLASH"}

UNKNOWN = "未知"


def _key(token: str) -> str:
    return re.sub(r"[\s._\-]", "", str(token)).upper()


def normalize_broker(token) -> str | None:
    """Return the canonical broker name, or None if the token is not a broker."""
    if not token:
        return None
    return ALIASES.get(_key(token))


# ---------------------------------------------------------- company names

# Codes whose name the generator could not find. Extend as needed;
# build_name_lookup() also reads ipo-radar/data.json when it is next door.
EXTRA_NAMES = {"4573": "高明鐵"}


def build_name_lookup(repo_root: Path | None = None) -> dict:
    names = dict(EXTRA_NAMES)
    if repo_root:
        radar = Path(repo_root) / "ipo-radar" / "data.json"
        if radar.exists():
            try:
                for row in json.loads(radar.read_text(encoding="utf-8")).get("rows", []):
                    c, n = str(row.get("code", "")), row.get("name")
                    if c and n and n != c:
                        names.setdefault(c, n)
            except Exception:
                pass
    return names


_NAMES = dict(EXTRA_NAMES)


def fill_name(code, name, lookup: dict | None = None) -> str:
    """Return a real company name when the generator only had the code."""
    code = str(code)
    if name and str(name).strip() and str(name).strip() != code:
        return name
    return (lookup or _NAMES).get(code, name or code)


# ------------------------------------------------- post-processing the page

def _merge_list(a, b):
    return [x + y for x, y in zip(a, b)]


def _merge_dict(a, b):
    out = dict(a)
    for k, v in b.items():
        out[k] = out.get(k, 0) + v
    return dict(sorted(out.items(), key=lambda kv: -kv[1]))


def _norm_reactors(lst, log, where):
    out = []
    for r in lst:
        b = normalize_broker(r)
        if b is None:
            log.append(f"{where}: dropped non-broker '{r}'")
            continue
        if b != r:
            log.append(f"{where}: '{r}' -> '{b}'")
        if b not in out:
            out.append(b)
    return out


def fix_events(events: list, reports: list | None, names: dict, log: list, tag: str):
    """officialEvents: reactors, lr_b/lr_d and names."""
    for e in events:
        where = f"{tag} {e.get('code')}"
        nn = fill_name(e.get("code"), e.get("name"), names)
        if nn != e.get("name"):
            log.append(f"{where}: name '{e.get('name')}' -> '{nn}'")
            e["name"] = nn
        if "reactors" in e:
            e["reactors"] = _norm_reactors(e["reactors"], log, where)
        if e.get("lr_b"):
            b = normalize_broker(e["lr_b"])
            if b is None and reports is not None:
                # last report by a known broker for this code
                rs = [r for r in reports if r["c"] == e["code"] and r["b"] != UNKNOWN]
                rs.sort(key=lambda r: r["d"], reverse=True)
                if rs:
                    log.append(f"{where}: lr '{e['lr_b']} {e.get('lr_d')}' -> '{rs[0]['b']} {rs[0]['d']}'")
                    e["lr_b"], e["lr_d"] = rs[0]["b"], rs[0]["d"]
            elif b and b != e["lr_b"]:
                log.append(f"{where}: lr_b '{e['lr_b']}' -> '{b}'")
                e["lr_b"] = b


def fix_data(d: dict, names: dict, log: list) -> dict:
    # 1) reports
    for r in d.get("reports", []):
        nn = fill_name(r["c"], r.get("n"), names)
        if nn != r.get("n"):
            log.append(f"report {r['c']} {r['d']}: name '{r.get('n')}' -> '{nn}'")
            r["n"] = nn
        if r.get("b") in (None, "", UNKNOWN):
            continue
        b = normalize_broker(r["b"])
        if b != r["b"]:
            r["_raw_b"] = r["b"]
        if b is None:
            log.append(f"report {r['c']} {r['d']}: broker '{r['b']}' is not a broker -> {UNKNOWN}")
            r["b"] = UNKNOWN
        elif b != r["b"]:
            log.append(f"report {r['c']} {r['d']}: broker '{r['b']}' -> '{b}'")
            r["b"] = b

    # 1b) drop empty duplicates: a row with no analyst and no title whose
    #     code+date already has a real report from the same broker (or, for an
    #     unknown broker, from any broker). Only rows whose broker had to be
    #     corrected are checked: they come from a second copy of the same file
    #     saved under a short name such as "...JP..." or "...CPO...".
    reports = d.get("reports", [])
    full = {(r["c"], r["d"], r["b"]) for r in reports if r.get("a") or r.get("t")}
    full_cd = {(r["c"], r["d"]) for r in reports if r.get("a") or r.get("t")}
    dups, keep = [], []
    for r in reports:
        raw = r.pop("_raw_b", None)
        empty = not r.get("a") and not r.get("t")
        if raw and empty and ((r["c"], r["d"], r["b"]) in full or
                      (r["b"] == UNKNOWN and (r["c"], r["d"]) in full_cd)):
            dups.append(r)
            log.append(f"report {r['c']} {r['d']}: dropped empty duplicate ({r['b']})")
        else:
            keep.append(r)
    if "reports" in d:
        d["reports"] = keep

    # 2) broker aggregates: merge aliases, drop non-brokers
    merged: dict[str, dict] = {}
    for b in d.get("brokers", []):
        canon = normalize_broker(b["name"])
        if canon is None:
            log.append(f"brokers: dropped '{b['name']}' ({b['count']})")
            continue
        if canon in merged:
            m = merged[canon]
            m["count"] += b["count"]
            m["byMonth"] = _merge_list(m["byMonth"], b["byMonth"])
            m["byWeekday"] = _merge_list(m["byWeekday"], b["byWeekday"])
            m["industries"] = _merge_dict(m["industries"], b["industries"])
            log.append(f"brokers: merged '{b['name']}' ({b['count']}) into '{canon}'")
        else:
            nb = dict(b)
            if canon != b["name"]:
                log.append(f"brokers: renamed '{b['name']}' -> '{canon}'")
            nb["name"] = canon
            merged[canon] = nb
    # 2b) take the dropped duplicates out of every count
    if dups:
        import datetime as _dt
        months = d.get("months", [])
        ind_of = {s["code"]: s.get("ind") for s in d.get("stocks", [])}
        for r in dups:
            wd = _dt.date.fromisoformat(r["d"]).weekday()
            mi = months.index(r["d"][:7]) if r["d"][:7] in months else None
            d["total"] = d.get("total", 0) - 1
            if mi is not None and "overallMonth" in d:
                d["overallMonth"][mi] -= 1
            if "overallWeekday" in d:
                d["overallWeekday"][wd] -= 1
            b = merged.get(r["b"])
            if b:
                b["count"] -= 1
                if mi is not None:
                    b["byMonth"][mi] -= 1
                b["byWeekday"][wd] -= 1
                ind = ind_of.get(r["c"])
                if ind and b["industries"].get(ind):
                    b["industries"][ind] -= 1
                    if not b["industries"][ind]:
                        del b["industries"][ind]
                else:
                    log.append(f"report {r['c']} {r['d']}: industry unknown, {r['b']} industry count not lowered")
            for s in d.get("stocks", []):
                if s["code"] == r["c"]:
                    s["count"] -= 1
                    s["brokers"] = [
                        (f"{r['b']} {int(x.rsplit(' ', 1)[1]) - 1}"
                         if x.rsplit(" ", 1)[0] == r["b"] else x)
                        for x in s["brokers"]]
                    s["brokers"] = [x for x in s["brokers"] if not x.endswith(" 0")]
    d["brokers"] = sorted(merged.values(), key=lambda b: -b["count"])

    # 3) analysts
    seen: dict[tuple, dict] = {}
    for a in d.get("analysts", []):
        canon = normalize_broker(a["broker"]) or UNKNOWN
        if canon != a["broker"]:
            log.append(f"analyst {a['name']}: broker '{a['broker']}' -> '{canon}'")
        a["broker"] = canon
        k = (canon, a["name"])
        if k in seen:  # same person filed under two spellings
            s = seen[k]
            s["count"] += a["count"]
            s["first"] = min(s["first"], a["first"])
            s["last"] = max(s["last"], a["last"])
            s["byWeekday"] = _merge_list(s["byWeekday"], a["byWeekday"])
            s["stocks"] = list(dict.fromkeys(s["stocks"] + a["stocks"]))
        else:
            seen[k] = a
    d["analysts"] = sorted(seen.values(), key=lambda a: -a["count"])

    # 4) stocks: "CLSA 4" style strings, and names
    for s in d.get("stocks", []):
        nn = fill_name(s["code"], s.get("name"), names)
        if nn != s.get("name"):
            log.append(f"stock {s['code']}: name '{s.get('name')}' -> '{nn}'")
            s["name"] = nn
        cnt: Counter = Counter()
        order = []
        for item in s.get("brokers", []):
            m = re.match(r"^(.*\S)\s+(\d+)$", item)
            raw, n = (m.group(1), int(m.group(2))) if m else (item, 0)
            b = normalize_broker(raw)
            if b is None:
                log.append(f"stock {s['code']}: dropped broker '{item}'")
                continue
            if b not in cnt:
                order.append(b)
            cnt[b] += n
        new = [f"{b} {cnt[b]}" for b in sorted(order, key=lambda b: -cnt[b])]
        if new != s.get("brokers"):
            s["brokers"] = new

    # 5) upcoming / upcomingRemoved
    for key in ("upcoming", "upcomingRemoved"):
        keep = []
        for u in d.get(key, []):
            u["name"] = fill_name(u.get("code"), u.get("name"), names)
            b = normalize_broker(u.get("broker"))
            if b is None:
                log.append(f"{key} {u.get('code')}: dropped row with non-broker '{u.get('broker')}'")
                continue
            if b != u["broker"]:
                log.append(f"{key} {u.get('code')}: '{u['broker']}' -> '{b}'")
                u["broker"] = b
            keep.append(u)
        if key in d:
            d[key] = keep

    # 6) officialEvents (eventCal keeps its short display codes on purpose)
    fix_events(d.get("officialEvents", []), d.get("reports"), names, log, "officialEvents")
    for e in d.get("eventCal", []):
        e["name"] = fill_name(e.get("code"), e.get("name"), names)
    return d


def _replace_data_in_html(html: str, d: dict) -> str:
    marker = "const DATA = "
    i = html.index(marker) + len(marker)
    _, end = json.JSONDecoder().raw_decode(html[i:])
    return html[:i] + json.dumps(d, ensure_ascii=False) + html[i + end:]


def fix_ics(text: str, events: list, names: dict, log: list) -> str:
    out = []
    for line in text.split("\n"):
        m = re.match(r"^(SUMMARY:\S* )(\d{4,6}) (\S+)( .*)$", line)
        if m:
            nn = fill_name(m.group(2), m.group(3), names)
            if nn != m.group(3):
                log.append(f"ics: '{m.group(2)} {m.group(3)}' -> '{m.group(2)} {nn}'")
                line = f"{m.group(1)}{m.group(2)} {nn}{m.group(4)}"
        m = re.match(r"^(DESCRIPTION:.*覆蓋中的外資：)([^。]*)(。.*)$", line)
        if m:
            old = [x for x in m.group(2).split("、") if x]
            new = _norm_reactors(old, [], "ics")
            if new != old:
                log.append(f"ics: 覆蓋中的外資 {'、'.join(old)} -> {'、'.join(new) or '—'}")
                line = f"{m.group(1)}{'、'.join(new) or '—'}{m.group(3)}"
        out.append(line)
    return "\n".join(out)


def main(folder: str) -> int:
    folder = Path(folder)
    names = build_name_lookup(folder.parent)
    log: list[str] = []

    html_p = folder / "index.html"
    html = html_p.read_text(encoding="utf-8")
    i = html.index("const DATA = ") + len("const DATA = ")
    d, _ = json.JSONDecoder().raw_decode(html[i:])
    d = fix_data(d, names, log)
    html_p.write_text(_replace_data_in_html(html, d), encoding="utf-8")

    ev_p = folder / "events.json"
    if ev_p.exists():
        ev = json.loads(ev_p.read_text(encoding="utf-8"))
        elog: list[str] = []
        fix_events(ev.get("officialEvents", []), d.get("reports"), names, elog, "events.json")
        for e in ev.get("eventCal", []):
            e["name"] = fill_name(e.get("code"), e.get("name"), names)
        ev_p.write_text(json.dumps(ev, ensure_ascii=False), encoding="utf-8")
        log += elog

    ics_p = folder / "calendar.ics"
    if ics_p.exists():
        raw = ics_p.read_bytes().decode("utf-8")
        ics_p.write_bytes(fix_ics(raw, d.get("officialEvents", []), names, log).encode("utf-8"))

    for line in log:
        print(line)
    print(f"{len(log)} change(s)")
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1] if len(sys.argv) > 1 else "research-map"))
