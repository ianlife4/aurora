"""每天自動補讀新的掃描檔財報 (ProArt 排程 EsbFinLocalRead, 每天 20:20, 在 19:40 雲端那班之後)

    C:\\Users\\J.Chun\\scripts\\esb_fin_daily\\
        repo\\     這個 repo 的專用 clone (只有 ipo-radar), 每次先強制對齊遠端 → 平常工作用的那份不會被動到
        venv\\     有 rapidocr 的 python
        work\\     下載的 PDF 與讀圖結果 (可續跑)
        run.log

沒有新的就幾秒結束、不開模型。失敗隔 10 分鐘再試, 三次都不行才推一則系統警報, 好了推一則恢復。
"""
import datetime, glob, os, shutil, subprocess, sys, time

HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.dirname(HERE)
GIT = os.path.join(ROOT, ".git")
MARK = os.path.join(GIT, "esb_fin_daily")                  # 只有專用 clone 有這個檔; 沒有就不准跑 (會丟掉沒提交的修改)
HOURS = 3                                                  # 排程上限 4 小時, 這裡要先停
TG_DIR, TG_KEY = r"C:\Users\J.Chun\scripts\tg_route", "radar:fin_local"
UNREAD = "有公司沒讀成"                                    # 跟程式/連線的問題分開記, 才不會一家一直讀不成就蓋掉其他警報


def say(s):
    print("%s %s" % (datetime.datetime.now().strftime("%m-%d %H:%M:%S"), s), flush=True)


def git(*a):
    return subprocess.run(["git", "-C", ROOT] + list(a), timeout=600).returncode


def sync():
    """對齊遠端。上一輪沒推成功的 commit 直接丟掉: 讀圖結果在 work\\, 會馬上重做出來"""
    for f in glob.glob(os.path.join(GIT, "*.lock")) + glob.glob(os.path.join(GIT, "refs", "**", "*.lock"), recursive=True):
        os.unlink(f)                                       # 上一輪被砍掉或斷電留下的 (這個 clone 只有這支在用, 排程不會重疊)
    for d in ("rebase-merge", "rebase-apply"):
        if os.path.exists(os.path.join(GIT, d)):
            git("rebase", "--abort")
            shutil.rmtree(os.path.join(GIT, d), ignore_errors=True)      # 殘缺到 abort 不掉的
    git("clean", "-fdq", "--", "ipo-radar/fin")            # 沒提交就中斷的新檔: 留著會被當成已讀過
    return not git("fetch", "-q", "origin", "main") and not git("checkout", "-q", "-f", "-B", "main", "origin/main") \
        and not git("push", "-q", "--dry-run", "origin", "HEAD:main")    # 沒有新檔的日子也試一次, 登入失效當天就知道


def once(end):
    """跑一輪, 回傳失敗原因 (成功是空字串)"""
    if not sync():
        return "GitHub 連不上或登入失效"
    try:
        rc = subprocess.run([sys.executable, "-u", os.path.join(HERE, "local_read_fin.py"), "--publish"] + sys.argv[1:],
                            timeout=max(60, end - time.time())).returncode
    except subprocess.TimeoutExpired:
        return "跑超過 %d 小時" % HOURS
    return {0: "", 3: UNREAD}.get(rc, "程式中途停掉 (結束碼 %d)" % rc)


def tell(why):
    try:
        sys.path.insert(0, TG_DIR)
        import tg_route
        if why:
            tg_route.alert(TG_KEY + (":read" if why == UNREAD else ""), "[警報] 掛牌雷達：新掃描檔的財報沒讀完（%s）\n\n要做什麼：先不用動，明天 20:20 會自動再試，"
                           "網頁保留原本的資料。隔天還沒收到恢復通知，再請 Claude 看 %s" % (why, os.path.join(os.path.dirname(ROOT), "run.log")), html=False)
        if why in ("", UNREAD):                            # 走得到讀表這一步 = 程式跟連線都正常
            tg_route.recover(TG_KEY, "[恢復] 掛牌雷達：每天自動讀掃描檔恢復正常", html=False)
        if not why:
            tg_route.recover(TG_KEY + ":read", "[恢復] 掛牌雷達：上次沒讀成的財報讀完了", html=False)
    except Exception as e:
        say("TG 沒送出: %s" % str(e)[:100])


def main():
    if not os.path.exists(MARK):
        sys.exit("這支會強制對齊遠端, 只能在排程專用的 clone 裡跑 (手動補讀請直接用 local_read_fin.py)")
    if 1 <= datetime.datetime.now().hour < 7:              # 電腦晚開機、排程補跑到半夜 → 讓給夜間翻譯, 晚上再跑
        return say("夜間翻譯時段, 這次跳過")
    say("開始")
    end, why = time.time() + HOURS * 3600, ""
    for i in range(3):
        if i:
            time.sleep(600)
        try:
            why = once(end)
        except Exception as e:
            why = type(e).__name__
        say("第 %d 次: %s" % (i + 1, why or "完成"))
        if not why or time.time() > end - 1200:
            break
    tell(why)
    sys.exit(1 if why else 0)


if __name__ == "__main__":
    main()
