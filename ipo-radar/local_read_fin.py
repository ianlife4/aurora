"""掃描檔的財報表格: 在 ProArt 本機用地端 Qwen 看圖讀出來 → ipo-radar/fin/<代號>.json (src=local)

雲端 (GHA) 的 fetch_esb_fin.py 只拉得到文字版 PDF; 掃描檔會標 src=scan, 由這支補。免費、不出這台電腦。
    python local_read_fin.py            # 補所有還沒讀的
    python local_read_fin.py 7913 7926  # 只讀指定代號 (已讀過也重讀)
跑完再跑 fetch_esb_fin.py 算同業比較, 然後 commit + push (用 --publish 會一起做)。有哪家沒讀成結束碼是 3。

平常不用手動跑: ProArt 排程 EsbFinLocalRead 每天 20:20 跑 local_daily.py → 這支。
python 要用有裝 rapidocr_onnxruntime 的那個 (C:\\Users\\J.Chun\\scripts\\esb_fin_daily\\venv), 系統的 3.12 沒裝。

- 顯示卡: 用 CB 的 llm_local.LocalLLM (同一把 llm_server.lock, 跟條款卡/法說會 OCR/夜間翻譯輪流),
  每 PER_LOCK 頁放鎖一次, 別人排隊時不會被卡太久。每頁約 20 秒、一家約 5 頁。
- 準確度 (2026-12-27): 拿 4 家文字版轉成圖給它讀, 742 格跟正確答案逐格比對 0 錯。掃描檔比較糊,
  所以讀完一樣跑算式驗算 + 跟申報財報核對, 對不起來的用高解析度重讀一次, 還是不合就標在頁面上。
- 提示詞不放任何數字範例 (Qwen 會照抄進結果, 見 memory project-local-translation-poc)。
"""
import base64, importlib.util, json, os, re, subprocess, sys, tempfile, time, urllib.request

import fetch_esb_fin as F
import fetch_esb_register as E

LLM_DIR = os.environ.get("CB_AUTOMATION", r"C:\Users\J.Chun\Desktop\總資料\CB\automation")
WORK = os.environ.get("ESB_FIN_WORK") or os.path.join(tempfile.gettempdir(), "esb_fin_read")     # PDF 與讀圖結果, 可續跑
PER_LOCK = 8
MAX_NEW = 10                                               # 一次最多補幾家 (平常一天 0~3 家), 其他隔天再補, 不要整晚佔著顯示卡
PROMPT = """這是一頁台灣公司公開文件的圖片。請只處理圖片裡的「表格」，照下面規則輸出 Markdown：
1. 每個表格：先寫一行「### 」加表格標題（照原文，沒有標題就寫「### 無標題」），標題旁或表格上方有寫單位時，下一行寫「單位：」加原文；再把表格逐格轉成 Markdown 表格。
   欄名、列名照抄繁體中文；數字逐字照抄（含逗號、小數點、%、括號、負號、減號），不換算、不四捨五入、不補算、不加總。
2. 看不清楚的格子寫 □；原表空白的格子也要保留成空欄位（| |），每一列的格數必須等於表頭的欄數，不可以把後面的數字往前移。不要猜。
3. 左邊的大項目跨好幾列（例如下面分成「分配前」「分配後」）時，大項目與小項目分成兩欄，每一列都重複寫大項目。
4. 內文段落裡，凡是提到「股票代號」「本益比」「淨值比」的句子，另外寫在「### 內文」下面，逐字照抄；其他內文、頁首頁尾一律略過。
5. 只輸出 Markdown，不要解說。"""
HINT = {"fin": r"每股(盈餘|虧損)|資產(總額|總計|合計)|流動比率|股東權益總", "peer": r"採樣|本益比|淨值比|股票代[號碼]"}


def md_grids(text):
    """看圖模型吐的 Markdown → [二維表格]; 看不清的 □ 原樣留著 (number() 會變 None)"""
    out, cur, title = [], [], ""
    for ln in text.splitlines() + [""]:
        s = ln.strip()
        if s.startswith("#"):
            title = s.strip("# ")
        if s.startswith("|"):
            cells = [re.sub(r"<br ?/?>", "", c).strip() for c in (s[1:-1] if s.endswith("|") and len(s) > 1 else s[1:]).split("|")]
            if not all(re.fullmatch(r":?-{2,}:?|", c) for c in cells):
                cur.append(cells)
        elif cur:
            key = [[c for c in r if c and F.number(c) is None and c not in ("-", "—", "□")] for r in cur]
            if len(cur) > 1 and key[-1] and key[-1] == key[-2] and title and title != "無標題" and not key[0] == key[-1]:
                # 跨頁後第一列的列名被當成表格標題, 其他列名往上錯一格、最後一列重複 (7957 p10) → 列名往下移一格還原
                lab = [[title]] + key[:-1]
                w = max(map(len, lab))
                cur = [(k + [""] * (w - len(k))) + r[len(key[i]):] for i, (k, r) in enumerate(zip(lab, cur))]
            w = max(map(len, cur))                     # 有「分配前/後」的列會比表頭多一格標題 → 數字一律靠右對齊
            out.append([r[:1] + [""] * (w - len(r)) + r[1:] for r in cur])
            cur = []
    return out


def path(*p):
    d = os.path.join(WORK, p[0])
    os.makedirs(d, exist_ok=True)
    return os.path.join(d, *p[1:])


def load(p):
    if os.path.exists(p):
        with open(p, encoding="utf-8") as f:
            return json.load(f)


def fresh(code, url):
    """同代號換了新版 PDF → 舊的下載、文字、讀圖結果都不能再用"""
    tag = path("src", code + ".json")
    if load(tag) != url:
        for d in ("pdf", "txt", "qwen"):
            for fn in os.listdir(path(d, "")):
                if re.match(code + r"[._]", fn):
                    os.unlink(path(d, fn))
        F.write_json(tag, url)


def pages_of(code, info):
    """要讀哪幾頁: 先用快速文字 (文字層, 沒有就 rapidocr 低解析) 找關鍵字"""
    import pymupdf
    fresh(code, info["pdf"])
    pdf = path("pdf", code + ".pdf")
    if not os.path.exists(pdf):
        blob = E.get_pdf(info["pdf"].replace(E.TPEX, ""))
        with open(pdf + ".tmp", "wb") as f:
            f.write(blob)
        os.replace(pdf + ".tmp", pdf)
    P = load(path("txt", code + ".json"))
    if P is None:
        P, ocr = [], importlib.util.find_spec("rapidocr_onnxruntime")
        for p in pymupdf.open(pdf):
            t = p.get_text()
            if len(t.strip()) < 60 and not ocr:            # 不知道認購價格那段到哪一頁為止, 會把股東、客戶當成同業
                raise RuntimeError("這個 python 沒裝 rapidocr_onnxruntime, 掃描檔不能讀 (要用哪個 python 見檔頭)")
            if len(t.strip()) < 60:
                r, _ = E.ocr_engine()(p.get_pixmap(dpi=110).tobytes("png"))
                t = "\n".join(x[1] for x in (r or []))
            P.append({"t": t})
        F.write_json(path("txt", code + ".json"), P)
    hit = lambda rx: [n for n, p in enumerate(P, 1) if re.search(rx, E.norm(p["t"]))]
    fin = [n for n in hit(HINT["fin"]) if n >= 4] or list(range(max(1, len(P) - 4), len(P) + 1))
    fin = set(range(max(1, min(fin) - 1), min(len(P), max(fin) + 1) + 1))       # 前一頁是產品比重, 後一頁可能是跨頁
    peer = [n for n in hit(HINT["peer"]) if n <= 5] or [n for n in (1, 2, 3) if n <= len(P)]      # 認購價格說明都在前幾頁
    return sorted(fin | set(peer))


def ask(url, png):
    pl = {"messages": [{"role": "user", "content": [
        {"type": "image_url", "image_url": {"url": "data:image/png;base64," + base64.b64encode(png).decode()}},
        {"type": "text", "text": PROMPT}]}], "temperature": 0, "max_tokens": 7000,
        "chat_template_kwargs": {"enable_thinking": False}}
    r = urllib.request.Request(url, data=json.dumps(pl).encode(), headers={"Content-Type": "application/json"})
    with urllib.request.urlopen(r, timeout=600) as f:
        c = json.loads(f.read())["choices"][0]
    return {"t": c["message"]["content"], "fin": c.get("finish_reason")}


def read_pages(jobs):
    """jobs: [(代號, 頁, dpi)]。結果存 WORK/qwen/, 已經有的跳過 (可續跑)"""
    import pymupdf
    sys.path.insert(0, LLM_DIR)
    from llm_local import LocalLLM
    name = lambda c, p, dpi: path("qwen", "%s_p%d%s.json" % (c, p, "" if dpi == 200 else "_%d" % dpi))
    jobs = [j for j in jobs if not os.path.exists(name(*j))]
    print("地端讀圖 %d 頁" % len(jobs), flush=True)
    for i in range(0, len(jobs), PER_LOCK):
        with LocalLLM(log=lambda m: print(m, flush=True)) as llm:
            for c, p, dpi in jobs[i:i + PER_LOCK]:
                t = time.time()
                try:
                    r = ask(llm.url, pymupdf.open(path("pdf", c + ".pdf"))[p - 1].get_pixmap(dpi=dpi).tobytes("png"))
                    F.write_json(name(c, p, dpi), r)
                    print("  %s p%d %ddpi %.0fs %s (%d/%d)" % (c, p, dpi, time.time() - t, r["fin"], i + 1, len(jobs)), flush=True)
                except Exception as e:
                    print("  %s p%d 失敗: %s" % (c, p, str(e)[:100]), flush=True)
        time.sleep(3)


def page(code, p, dpi=200):
    """讀過的一頁; 被截斷的 (fin 不是 stop, 通常是模型鬼打牆) 不採用"""
    r = load(path("qwen", "%s_p%d%s.json" % (code, p, "" if dpi == 200 else "_%d" % dpi)))
    return r["t"] if r and r["fin"] == "stop" else None


def got(code, pages, dpi=200):
    """已讀的頁 → 表格"""
    return F.tables_from([(p, g) for p in pages for g in md_grids(page(code, p, dpi) or "")])


def peers_of(code, pages, basics):
    """掃描檔的採樣同業: 只看「公司簡介」以前的頁。看圖讀的表格為主, 快速 OCR 的內文補"""
    P = load(path("txt", code + ".json"))
    full = "\n".join(p["t"] for p in P) if P else ""
    end, seen = len(P or pages), ""
    for n, p in enumerate(P or [], 1):
        seen += p["t"]
        if len(F.price_section(seen)) < len(seen):
            end = n
            break
    a = F.parse_peers("\n".join(page(code, p) or page(code, p, 260) or "" for p in pages if p <= end), basics, code, trust=False)
    b = F.parse_peers(full, basics, code, trust=False)
    codes = [r["code"] for r in a["rows"] if r["code"]]
    if len(set(codes)) < 2:                                # 表格讀得完整就以表格為準, 不夠才用內文提到的補
        codes += b["codes"]
    return {**b, **a, "codes": list(dict.fromkeys(codes or a["codes"])), "rows": a["rows"] or b["rows"]}


def pick(a, b):
    """同一張表兩個來源: 沒有就拿另一個; 都有就先比缺的重要列, 再比驗算不符幾項 (都一樣用 a)"""
    out = []
    for k in ("is", "bs", "fr", "mix"):
        x, y = F.tab(a, k), F.tab(b, k)
        if x and y:
            bs = F.tab(a, "bs") or F.tab(b, "bs")

            def score(t):
                return (sum(F.row(t, n) is None for n in F.KEYS.get(k, ())),
                        len(F.run_checks([t] + ([bs] if k == "fr" and bs else []))[1]))
            x = y if score(y) < score(x) else x
        if x or y:
            out.append(x or y)
    return out


def recheck(c, pages, text):
    """第一次讀完有問題的表格 → 要用高解析度重讀的頁"""
    out, t = [], pick(text, got(c, pages))
    lost = {F.TITLE[k] for k in F.KEYS for m in F.missing(t) if m.startswith(F.TITLE[k])}
    for x in t:
        if x["title"] in lost or x["id"] == "fr" and F.run_checks(t)[1] or F.run_checks([x])[1]:
            out += [(c, q, 260) for q in (x["page"], x["page"] + 1) if q in pages]
    return out


def save(c, info, pages, text, raw, basics):
    tabs = pick(text, pick(got(c, pages), got(c, pages, 260)))
    peer = F.parse_peers(raw["text"], basics, c)
    if raw["blank"] >= raw["pages"] / 2 or not peer["codes"]:      # 掃描檔, 或文字層沒有同業表
        peer = peers_of(c, pages, basics)
    for t in tabs:
        if t not in text:
            t["ocr"] = 1
    ok, bad = F.run_checks(tabs)
    F.write_json(os.path.join(F.FIN_DIR, c + ".json"), {
        "name": info["name"], "pdf": info["pdf"], "ver": F.PARSER_VER, "src": "local",
        "tables": tabs, "peer": peer, "checks": {"ok": ok, "bad": bad}})
    print("%s %s: %s 驗算 %d 過 %d 不符, 同業 %s" % (c, info["name"], "/".join(t["id"] + ("*" if t.get("ocr") else "") for t in tabs),
          ok, len(bad), " ".join(peer["codes"]) or "無"), flush=True)


def main(argv):
    publish = "--publish" in argv
    only = [a for a in argv if not a.startswith("-")]
    rows = {}
    for r in load(E.OUT)["rows"]:
        rows.setdefault(r["code"], r)
    old = {c: load(os.path.join(F.FIN_DIR, c + ".json")) for c in rows}

    def need(c):
        o = old[c]
        if o is None or o.get("pdf") != rows[c]["pdf"]:
            return True
        return o["src"] != "local" and (o["src"] == "scan" or bool(F.missing(o["tables"]) or o["checks"]["bad"]) or not o["peer"]["codes"])
    todo = [c for c in rows if (c in only if only else need(c)) and rows[c].get("pdf")]
    print("要讀 %d 家: %s" % (len(todo), " ".join(todo)), flush=True)
    if not todo:
        return []
    if not only and len(todo) > MAX_NEW:
        print("一次最多 %d 家, 其他下次再讀" % MAX_NEW, flush=True)
        todo = todo[:MAX_NEW]
    basics, pages, text, raw = E.fetch_basics(), {}, {}, {}
    if len(basics) < 2000:                                 # 少一個市場就會漏同業, 而且這支讀完不會再重讀
        sys.exit("公司基本資料只有 %d 家, 晚點再跑" % len(basics))
    for c in todo:
        try:
            want = pages_of(c, rows[c])
            with open(path("pdf", c + ".pdf"), "rb") as f:
                raw[c] = F.parse_isolated(f.read())
            text[c] = F.tables_from(raw[c]["grids"])       # 文字版 PDF 直接拉到的表格 (比看圖準, 優先用)
            pages[c] = want
        except Exception as e:
            print("  %s 開檔失敗: %s" % (c, str(e)[:100]), flush=True)
    for _ in range(2):                                     # 第二輪只補第一輪逾時或失敗的頁
        read_pages([(c, p, 200) for c in pages for p in pages[c]])
    for c in list(pages):                                  # 有頁沒讀成功 (模型沒起來、逾時) → 這家先不寫, 下次再補
        lack = [p for p in pages[c] if not os.path.exists(path("qwen", "%s_p%d.json" % (c, p)))]
        if lack:
            print("%s %s: 第 %s 頁沒讀到, 下次再跑" % (c, rows[c]["name"], lack), flush=True)
            del pages[c]
    again = [(c, p, 260) for c in pages for p in pages[c] if page(c, p) is None]
    done = []
    for c in pages:
        try:
            again += recheck(c, pages[c], text[c])
        except Exception as e:                             # 一家的表格太怪不能擋住其他家
            print("  %s 驗算失敗: %s" % (c, str(e)[:100]), flush=True)
    again = list(dict.fromkeys(again))
    read_pages(again)                                      # 驗算不符、缺重要列、被截斷的那幾頁提高解析度重讀
    for c in pages:
        try:
            save(c, rows[c], pages[c], text[c], raw[c], basics)
            done.append(c)
        except Exception as e:
            print("  %s 整理失敗: %s" % (c, str(e)[:100]), flush=True)
    if publish and done:
        root = os.path.join(F.HERE, "..")
        run = lambda *a: subprocess.run(["git", "-C", root] + list(a), timeout=600).returncode

        def commit():
            run("add", "ipo-radar/fin", "ipo-radar/esb_fin.json")
            if run("diff", "--cached", "--quiet", "--", "ipo-radar") and run("commit", "-q", "-m", "ipo-radar: 地端補讀掃描檔財報", "--", "ipo-radar/fin", "ipo-radar/esb_fin.json"):
                sys.exit("commit 失敗")
            # fin/*.json 是單行檔, 雲端同時更新過一定衝突 → 以這次讀的為準 (rebase 時 theirs = 正要接上去的這份)
            if run("pull", "--rebase", "--autostash", "-X", "theirs", "-q", "origin", "main"):
                run("rebase", "--abort")                   # 手動在平常那份 clone 跑時, CB 發佈也在用, 不能停在 rebase 中途
                sys.exit("接不上遠端, 已還原; commit 還在本機, 請手動處理")
        commit()                                           # 先接上雲端最新的, 再算同業比較
        subprocess.run([sys.executable, os.path.join(F.HERE, "fetch_esb_fin.py")], check=True, timeout=1800)
        commit()
        for _ in range(3):
            if not run("push", "-q", "origin", "HEAD:main"):
                break
            commit()                                       # 剛好有別的排程先推了 → 接上去再推
        else:
            sys.exit("push 失敗")
    return [c for c in todo if c not in done]


if __name__ == "__main__":
    undone = main(sys.argv[1:])
    if undone:
        print("沒讀成: %s" % " ".join(undone), flush=True)
        sys.exit(3)
