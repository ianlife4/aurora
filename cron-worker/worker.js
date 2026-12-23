// Aurora Cron Worker（也兼任「法說會行事曆」的保活／備份／告警）
//
// 2026-11-25 改：CF 帳號 cron 上限 5 條（本 worker 3 條 + eps-cron-trigger 2 條 = 滿），
// 法說會後端保活要每 10 分鐘一次，所以把本 worker 的 3 條併成一條 "*/10 * * * *"，
// 在 JS 裡用 scheduledTime（UTC）分派。騰出 2 條 cron 位子。
//
// ⚠ 順便修了既有 bug：CF cron 的 day-of-week 是 1=週日，舊設定 "1-5" 實際 = 週日~週四，
//   GHA 紀錄實證週五 09:30/13:00/15:30 沒跑、週日反而有跑。這裡改用 getUTCDay()（0=週日），
//   1-5 才是真正的週一~五。（UTC 01:30~10:00 與台北同一天，星期不會錯位。）
//
// 分派表（UTC → 台北 +8）：
//   aurora dispatch : 週一~五 01:30 / 03:00 / 05:00 / 07:30（台北 09:30 / 11:00 / 13:00 / 15:30）、每天 10:00（台北 18:00）
//                     （11:00 為 2026-12-23 加：一班從 1~4 小時降到約 2 分鐘後，補上午盤新公告的案子）
//   法說會保活      : 每 10 分鐘 GET /manifest.webmanifest（642B、免登入；不打 /api/health，那支會拿寫鎖）
//   法說會健檢      : 每小時 :00 GET /api/health → DB 異常 / 打不到 才推 TG（狀態改變才推）
//                     Gemini 掛了／恢復 2026-12-12 起只由法說會後端自己推（同一件事只留一個來源），這裡只記 log
//   法說會備份      : 每天 06:00 / 18:00（台北 14:00 / 02:00）GET /api/events → KV EARNINGS_BACKUP
//   其他 repo dispatch（2026-12-11 加；GHA 自己的 schedule 常延遲十幾小時或直接略過，
//   例如 tw-revenue-tracker 12/11 00:59 後 16 小時一次都沒觸發）：
//     營收追蹤 ianlife4/tw-revenue-tracker monitor.yml：台北每月 1~12 日 07:50 起每 2 小時（…23:50）；
//       13 日以後 11:50、21:50。GHA 的 schedule 留著當備援，實際觸發時間是亂的，可能跟這邊撞在一起，
//       所以 monitor.yml 的 concurrency 同時改成排隊（cancel-in-progress: false），不然每日 backfill 會被取消。
//     興櫃處置預警 ianlife4/esb-warning update.yml：台北週一~五 18:50（update.yml 也改成排隊）。
//     掛牌雷達 ianlife4/aurora ipo-radar-daily.yml：台北每天 08:40、19:40（12/11 晚上那班 GHA 整個沒觸發；
//       平常也常晚 3~11 小時。yml 本來就是排隊 concurrency，GHA schedule 留著當備援）。
//   dispatch 失敗（逾時/5xx/429）當輪隔 30 秒、60 秒各重試一次（2026-12-15 加，雷達 19:40 那班失敗一次就整晚沒跑）；
//   重試完仍失敗：營收追蹤連 2 次、雷達與興櫃 1 次就 TG 告警（403/404 多半是 token 沒有該 repo 的 Actions 權限）。
//   跑完檢查：每次 dispatch 後 60 分鐘查一次該 workflow 從觸發前 10 分鐘起的執行紀錄（GHA 自己排的也算），
//     沒有任何一次成功 → TG（營收追蹤連 2 次才推，其他 1 次就推；恢復再推一次）。還在跑/排隊的那輪不判。
//   GITHUB_TOKEN 是 fine-grained PAT，要包含 aurora、tw-revenue-tracker、esb-warning 三個 repo（Actions: Read and write）。
//
// Secrets（wrangler secret put，絕不寫進程式或指令列）：
//   GITHUB_TOKEN, TRIGGER_KEY（原有）
//   EARNINGS_SITE_KEY（法說會 X-Site-Key）、TG_BOT_TOKEN、TG_CHAT_ID（告警私訊）
//   TG_ALERT_CHAT_ID、TG_ALERT_BOT_TOKEN（選用，2026-12-12）：有設 TG_ALERT_CHAT_ID 就把所有警報／恢復送到「系統警報」群，
//     token 用 TG_ALERT_BOT_TOKEN（沒設就用 TG_BOT_TOKEN）；送不出去再退回 TG_BOT_TOKEN/TG_CHAT_ID。沒設就照舊。
//     台北 23:00–07:30 送出時帶 disable_notification（照送，只是不響）。
//   EC_ADMIN_KEY（/backup* /ec/* 手動端點用；本機存在法說會 repo 的 .ec_admin_key，已 exclude）
// ⚠ 這個 repo（ianlife4/aurora）是公開的：程式碼裡不能有任何金鑰；
//   備份含私人行程，/backup* 端點一律要 EC_ADMIN_KEY。

const OWNER = 'ianlife4';
const REPO = 'aurora';
const WORKFLOW = 'update-auction-data.yml';
// 其他 workflow 的定時 dispatch：key = plan() 的欄位名 = 告警狀態前綴 = 手動端點 /<key>/trigger
// runAlert：跑完檢查連續幾次沒成功才推 TG
// failAlert：dispatch 呼叫（重試完）連續失敗幾次才推 TG。一天只有 1~2 班的設 1，
//   不然漏一班要等到下一班（隔半天）才會被發現（2026-12-15 雷達 19:40 dispatch 失敗一次，沒重試也沒告警）。
const EXTRA = {
  rev: { repo: 'tw-revenue-tracker', workflow: 'monitor.yml', label: '營收追蹤', runAlert: 2, failAlert: 2 },
  esb: { repo: 'esb-warning', workflow: 'update.yml', label: '興櫃處置預警', runAlert: 1, failAlert: 1 },
  radar: { repo: 'aurora', workflow: 'ipo-radar-daily.yml', label: '掛牌雷達', runAlert: 1, failAlert: 1 },
};
// dispatch 失敗（連不上、逾時、5xx、429）當輪重試：隔 30 秒、60 秒各一次。403/404/422 是權限或設定問題，重試沒用。
const DISPATCH_RETRY_WAIT = [30000, 60000];
export function retryable(status) { return status === 0 || status === 429 || status >= 500; }
const GH_TIMEOUT = 15000;            // GitHub API 卡住不能拖到保活/告警（一輪 cron 最多 15 分鐘）
const RUN_CHECK_MIN = 60;            // dispatch 後幾分鐘檢查有沒有跑成功

const EC_BASE = 'https://earnings-calendar-rvfa.onrender.com';
// Render 前面有 CF，非瀏覽器 UA 會吃 error 1010
const BROWSER_UA = 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36';
const BACKUP_TTL = 35 * 24 * 3600;   // 日期版保留 35 天（KV 自動過期）
const SHRINK_RATIO = 0.8;            // 比上一份小超過 20% 就當成可疑
const PING_FAIL_ALERT = 2;           // 連續幾次保活失敗才推 TG（避開單次網路抖動）

// ---------- TG 訊息格式（2026-12-12 TG 排版統一）----------
// 「[警報] 專案名：一句話」→ 空行 → 「要做什麼：…」→ 細節一項一行；恢復「[恢復] 專案名：一句話」。
// 純文字（沒有 parse_mode），所以不需要 HTML 跳脫。只改文字，何時推（變化才推、連幾次）完全沒動。
export function alertMsg(project, what, todo, details = []) {
  return [`[警報] ${project}：${what}`, '', `要做什麼：${todo}`, ...details.filter(Boolean), '來源：aurora-cron'].join('\n');
}
export function recoverMsg(project, what) { return `[恢復] ${project}：${what}`; }
export function fmtBytes(b) {
  b = Number(b) || 0;
  return b >= 1e6 ? `${(b / 1e6).toFixed(2)} MB` : b >= 1e3 ? `${Math.round(b / 1e3)} KB` : `${b} B`;
}
// 只轉有時區的 ISO（我們自己用 toISOString 寫的 meta.ts）；其他格式照原樣，避免把台北時間再加 8 小時
export function twTime(v) {
  const s = String(v ?? '');
  const t = /(Z|[+-]\d\d:?\d\d)$/.test(s) ? Date.parse(s) : NaN;
  if (!Number.isFinite(t)) return s || '?';
  const d = new Date(t + 8 * 3600 * 1000);
  const p = (n) => String(n).padStart(2, '0');
  return `${d.getUTCMonth() + 1}/${d.getUTCDate()} ${p(d.getUTCHours())}:${p(d.getUTCMinutes())}`;
}
// backup() 的 err 是給 log/回傳值用的英文短碼 → TG 用白話
export function backupErrText(err) {
  let m;
  if (err === 'not a JSON array') return '回傳的不是行程清單（不是 JSON 陣列）';
  if (err === 'no data') return '沒拿到資料';
  if ((m = /^too small \((\d+) B\)$/.exec(err))) return `資料太小（${fmtBytes(m[1])}）`;
  if ((m = /^shrunk (\d+) → (\d+) B/.exec(err))) return `比上一份縮水超過 ${Math.round((1 - SHRINK_RATIO) * 100)}%（${fmtBytes(m[1])} → ${fmtBytes(m[2])}）`;
  if ((m = /^HTTP (\d+)$/.exec(err))) return `後端回 HTTP ${m[1]}`;
  return String(err);
}
const httpText = (status) => (status ? `HTTP ${status}` : '連不上');

// ---------- 分派（純函式，方便本機測） ----------
export function plan(date) {
  const h = date.getUTCHours();
  const m = Math.floor(date.getUTCMinutes() / 10) * 10;   // 容忍觸發時間的小誤差
  const dow = date.getUTCDay();                             // 0=週日
  const weekday = dow >= 1 && dow <= 5;
  const at = (hh, mm) => h === hh && m === mm;
  // 營收申報期看的是台北日期（台北 07:50 = UTC 前一天 23:50，日期會差一天）
  const tw = new Date(date.getTime() + 8 * 3600 * 1000);
  const twH = tw.getUTCHours();
  const filing = tw.getUTCDate() <= 12;
  const rev = m === 50 && (filing ? (twH >= 7 && twH % 2 === 1) : (twH === 11 || twH === 21));
  const twDow = tw.getUTCDay();
  const esb = twDow >= 1 && twDow <= 5 && twH === 18 && m === 50;
  const radar = m === 40 && (twH === 8 || twH === 19);
  return {
    aurora: (weekday && (at(1, 30) || at(3, 0) || at(5, 0) || at(7, 30))) || at(10, 0),
    rev,
    esb,
    radar,
    keepAlive: true,
    health: m === 0,
    backup: at(6, 0) || at(18, 0),
  };
}

// ---------- GitHub workflow_dispatch（aurora 原有行為；EXTRA 共用） ----------
async function dispatchWorkflow(env, repo = REPO, workflow = WORKFLOW) {
  const url = `https://api.github.com/repos/${OWNER}/${repo}/actions/workflows/${workflow}/dispatches`;
  const resp = await fetch(url, {
    method: 'POST',
    headers: {
      'Accept': 'application/vnd.github+json',
      'Authorization': `Bearer ${env.GITHUB_TOKEN}`,
      'X-GitHub-Api-Version': '2022-11-28',
      'User-Agent': 'aurora-cron-worker',
      'Content-Type': 'application/json',
    },
    body: JSON.stringify({ ref: 'main' }),
    signal: AbortSignal.timeout(GH_TIMEOUT),
  });
  const ok = resp.ok;
  const status = resp.status;
  const body = ok ? '' : await resp.text();
  const log = `[${new Date().toISOString()}] dispatch ${repo}/${workflow} → ${status} ${ok ? 'OK' : body.slice(0, 200)}`;
  console.log(log);
  return { ok, status, log };
}

// 例外（逾時、連不上）也轉成 {ok:false,status:0}；可重試的失敗當輪重試（sleep 可注入，方便本機測）
export async function dispatchWithRetry(env, repo, workflow, { send = dispatchWorkflow, waits = DISPATCH_RETRY_WAIT, sleep = (ms) => new Promise((r) => setTimeout(r, ms)) } = {}) {
  let r, tries = 0;
  for (;;) {
    tries++;
    try { r = await send(env, repo, workflow); }
    catch (e) { r = { ok: false, status: 0, log: String(e).slice(0, 160) }; }
    if (r.ok || !retryable(r.status) || tries > waits.length) break;
    console.log(`dispatch ${repo}/${workflow} retry ${tries} after ${httpText(r.status)}`);
    await sleep(waits[tries - 1]);
  }
  return { ...r, tries };
}

// 其他 repo：dispatch（含重試）後記連續失敗次數，連 failAlert 次才推 TG（恢復再推一次）
async function dispatchExtra(env, al, key) {
  const x = EXTRA[key];
  const r = await dispatchWithRetry(env, x.repo, x.workflow);
  const perm = r.status === 403 || r.status === 404;
  al.streak(`${key}_fails`, `${key}_bad`, r.ok, x.failAlert || 2,
    (n) => alertMsg(x.label, (n > 1 ? `連續 ${n} 次` : '') + `觸發 GitHub 排程失敗（${httpText(r.status)}，已重試 ${r.tries - 1} 次）`,
      perm ? `多半是 aurora-cron 的 GITHUB_TOKEN 沒有這個 repo 的權限：到 GitHub → Settings → Developer settings → Fine-grained tokens，編輯這把 token，Repository access 加上 ${x.repo}（Actions: Read and write）；少數情況是 GitHub 限流，會自己恢復`
        : `通常是 GitHub 暫時出錯；這班要補就打 aurora-cron 的 /${key}/trigger（或到 GitHub Actions 按 Run workflow），一直沒恢復就到 Cloudflare 看 aurora-cron 的 log`,
      [`排程：${x.repo}/${x.workflow}`, perm ? '' : `錯誤：${String(r.log).slice(0, 200)}`]),
    recoverMsg(x.label, 'aurora-cron 觸發恢復正常'));
  return r;
}

// dispatch 後 RUN_CHECK_MIN 分鐘：看該 workflow 從觸發前 10 分鐘起有沒有成功跑完一次（GHA 自己排的也算）。
// 還有在跑/排隊、或 GitHub API 查不到 → 這輪不判（不動告警狀態）。
async function checkRuns(env, al, key, dispatchedAt) {
  const x = EXTRA[key];
  // 那次 dispatch 本身就失敗 → 交給 dispatch 的連 2 次告警，這裡不重複推（同 key 的檢查不會和自己的 dispatch 同一輪）
  if ((al.state[`${key}_fails`] || 0) > 0) return { skipped: 'dispatch failed' };
  const since = new Date(dispatchedAt.getTime() - 10 * 60000).toISOString().slice(0, 19) + 'Z';
  const url = `https://api.github.com/repos/${OWNER}/${x.repo}/actions/workflows/${x.workflow}/runs` +
    `?per_page=20&created=${encodeURIComponent('>=' + since)}`;
  let runs;
  try {
    const resp = await fetch(url, {
      headers: {
        'Accept': 'application/vnd.github+json',
        'Authorization': `Bearer ${env.GITHUB_TOKEN}`,
        'X-GitHub-Api-Version': '2022-11-28',
        'User-Agent': 'aurora-cron-worker',
      },
      signal: AbortSignal.timeout(GH_TIMEOUT),
    });
    if (!resp.ok) { console.log(`runs ${key} → ${resp.status}`); return { skipped: 'api ' + resp.status }; }
    runs = ((await resp.json()).workflow_runs || []).filter((r) => (r.created_at || '') >= since);   // created 篩選失效時也不會拿舊的成功充數
  } catch (e) { console.log(`runs ${key} error ${e}`); return { skipped: String(e).slice(0, 120) }; }
  const done = runs.filter((r) => r.status === 'completed');
  const ok = done.some((r) => r.conclusion === 'success');
  if (!ok && done.length < runs.length) return { skipped: 'in progress', runs: runs.length };
  const tw = new Date(dispatchedAt.getTime() + 8 * 3600 * 1000).toISOString().slice(11, 16);
  const link = `https://github.com/${OWNER}/${x.repo}/actions/workflows/${x.workflow}`;
  al.streak(`${key}_runfail_n`, `${key}_runfail`, ok, x.runAlert || 1,
    (n) => alertMsg(x.label, `台北 ${tw} 觸發後 ${RUN_CHECK_MIN} 分鐘內沒有跑成功` + (n > 1 ? `（已連續 ${n} 輪）` : ''),
      runs.length ? '打開下面連結看哪一步失敗' : 'GitHub 沒有開始跑，打開下面連結確認排程有沒有被停用或卡在排隊',
      [`執行紀錄：${runs.length ? `${runs.length} 次都沒成功` : '一次都沒有'}`, `排程：${x.repo}/${x.workflow}`, link]),
    recoverMsg(x.label, 'GitHub 排程又有成功跑完'));
  return { ok, runs: runs.length };
}

// ---------- 共用 ----------
// 夜間靜音（2026-12-12）：台北 23:00–07:30 送出時帶 disable_notification（訊息照送，只是不響）
export function quietNow(d = new Date()) {
  const tw = new Date(d.getTime() + 8 * 3600 * 1000);
  const m = tw.getUTCHours() * 60 + tw.getUTCMinutes();
  return m >= 23 * 60 || m < 7 * 60 + 30;
}
// 警報送哪裡（依序試，前一個送不出去才換下一個，警報不能掉）：
//   有 TG_ALERT_CHAT_ID → 先送系統警報群（token 用 TG_ALERT_BOT_TOKEN，沒設用 TG_BOT_TOKEN），再退回原本私訊
//   沒設 → 照舊只送 TG_BOT_TOKEN/TG_CHAT_ID。回傳只有名稱，不含 token。
export function alertTargets(env) {
  const s = (v) => String(v ?? '').trim();
  const legacy = { via: 'legacy', token: s(env.TG_BOT_TOKEN), chat: s(env.TG_CHAT_ID) };
  const out = [];
  if (s(env.TG_ALERT_CHAT_ID)) out.push({ via: 'alert', token: s(env.TG_ALERT_BOT_TOKEN) || legacy.token, chat: s(env.TG_ALERT_CHAT_ID) });
  if (!out.some((t) => t.token === legacy.token && t.chat === legacy.chat)) out.push(legacy);
  return out.filter((t) => t.token && t.chat);
}
// 回 'alert' | 'legacy'（送到哪）或 false（都送不出去／沒設）
async function tgSend(env, text, now = new Date()) {
  const targets = alertTargets(env);
  if (!targets.length) { console.log('TG not configured: ' + text); return false; }
  const silent = quietNow(now);
  for (const t of targets) {
    try {
      const body = { chat_id: t.chat, text: text.slice(0, 3900), disable_web_page_preview: true };
      if (silent) body.disable_notification = true;
      const r = await fetch(`https://api.telegram.org/bot${t.token}/sendMessage`, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify(body),
      });
      if (r.ok) return t.via;
      console.log(`TG send failed ${r.status} (${t.via})`);
    } catch (e) { console.log(`TG send error (${t.via}) ` + e); }
  }
  return false;
}
async function tg(env, text) { return !!(await tgSend(env, text)); }

function ecFetch(env, path, { timeout = 90000, siteKey = false } = {}) {
  const headers = { 'User-Agent': BROWSER_UA, 'Accept': 'application/json, */*' };
  if (siteKey) headers['X-Site-Key'] = env.EARNINGS_SITE_KEY || '';
  return fetch(EC_BASE + path, { headers, signal: AbortSignal.timeout(timeout) });
}

// 告警狀態：一次執行只讀一次、最後只寫一次 state/alerts（KV 同一 key 每秒只能寫 1 次，
// 連寫兩次會 429 → 例外 → TG 永遠送不出去；審查抓到的），訊息在寫完後才送。
class Alerts {
  constructor(env) { this.env = env; this.state = null; this.dirty = false; this.msgs = []; }
  async load() { this.state = (await this.env.EARNINGS_BACKUP.get('state/alerts', 'json')) || {}; return this; }
  set(key, val) { if (this.state[key] !== val) { this.state[key] = val; this.dirty = true; } }
  // 狀態「變化」才推（壞掉推一次、恢復推一次）
  flag(key, bad, badMsg, okMsg) {
    const was = !!this.state[key];
    if (was === !!bad) return;
    this.set(key, bad ? new Date().toISOString() : null);
    const m = bad ? badMsg : okMsg;
    if (m) this.msgs.push(m);
  }
  // 連續失敗計數：達 threshold 才算壞
  streak(countKey, flagKey, ok, threshold, badMsgFn, okMsg) {
    const n = ok ? 0 : (this.state[countKey] || 0) + 1;
    this.set(countKey, n);
    this.flag(flagKey, n >= threshold, badMsgFn(n), okMsg);
  }
  async flush() {
    if (this.dirty) {
      try { await this.env.EARNINGS_BACKUP.put('state/alerts', JSON.stringify(this.state)); }
      catch (e) { console.log('state put failed ' + e); }
    }
    for (const m of this.msgs) await tg(this.env, m);
  }
}

// ---------- 法說會：保活 ----------
async function keepAlive(env, al) {
  let ok = false, detail = '';
  try {
    const r = await ecFetch(env, '/manifest.webmanifest', { timeout: 90000 });
    await r.arrayBuffer();
    ok = r.ok;
    detail = `HTTP ${r.status}`;
  } catch (e) { detail = String(e).slice(0, 120); }
  console.log(`[keepalive] ${ok ? 'ok' : 'FAIL'} ${detail}`);
  al.streak('ping_fails', 'render_down', ok, PING_FAIL_ALERT,
    (n) => alertMsg('法說會行事曆', `Render 連續 ${n} 次打不到`,
      '到 Render 後台看是不是停機、免費額度或頻寬用完、部署失敗',
      ['影響：LINE 進料會收不到', `錯誤：${detail}`, `${EC_BASE}/api/health`]),
    recoverMsg('法說會行事曆', 'Render 恢復回應'));
  return { ok, detail };
}

// ---------- 法說會：健檢（DB / health 本身；Gemini 只記 log，由法說會後端推） ----------
async function healthCheck(env, al) {
  let h = null, detail = '';
  try {
    const r = await ecFetch(env, '/api/health', { timeout: 120000 });
    detail = `HTTP ${r.status}`;
    if (r.ok) h = await r.json();
  } catch (e) { detail = String(e).slice(0, 120); }
  // manifest 通但 /api/health 5xx/逾時（DB 鎖死、程式錯）也要告警；每小時一次，連 2 次才推
  al.streak('health_fails', 'health_bad', !!h, 2,
    (n) => alertMsg('法說會行事曆', `健檢 API 連續 ${n} 小時異常`,
      '到 Render 看 log；靜態檔還打得到，多半是 DB 或程式卡住',
      [`錯誤：${detail}`, `${EC_BASE}/api/health`]),
    recoverMsg('法說會行事曆', '健檢 API 恢復'));
  if (!h) { console.log('[health] FAIL ' + detail); return { ok: false, detail }; }
  const llm = h.llm || {};
  const llmBad = !!llm.down;
  // Gemini 掛了／恢復：2026-12-12 起只由法說會後端推（402/403 立刻、429 持續 10 分鐘才推、同一輪 3 小時重推＋恢復通知），這裡不再推，只記 log。
  // 舊的 llm_down 告警狀態順手清掉，免得 /ec/status 一直掛著過期的旗標。
  if (Object.prototype.hasOwnProperty.call(al.state, 'llm_down')) { delete al.state.llm_down; al.dirty = true; }
  const dbBad = !String(h.db || '').startsWith('ok');
  al.flag('db_bad', dbBad,
    alertMsg('法說會行事曆', 'DB 異常', '到 Render 看 log，確認 DB 狀態', [`狀態：${String(h.db).slice(0, 200)}`]),
    recoverMsg('法說會行事曆', `DB 恢復（${String(h.db).slice(0, 100)}）`));
  console.log(`[health] ok llm_down=${llmBad} db=${h.db}`);
  return { ok: true, llm, db: h.db, build: h.build };
}

// ---------- 法說會：備份 ----------
function stamp(d) {
  const p = (n) => String(n).padStart(2, '0');
  return `${d.getUTCFullYear()}${p(d.getUTCMonth() + 1)}${p(d.getUTCDate())}_${p(d.getUTCHours())}${p(d.getUTCMinutes())}`;
}

// force=true（只有手動 /backup?force=1）：跳過縮水檢查。真的大量刪行程後要用它重設基準，
// 不然之後每一份都會被判 shrunk、latest 永遠停在舊版。
async function backup(env, al, when = new Date(), force = false) {
  const prev = (await env.EARNINGS_BACKUP.get('meta/last', 'json')) || null;
  let err = '', buf = null, status = 0;
  for (let attempt = 0; attempt < 2 && !buf; attempt++) {
    try {
      const r = await ecFetch(env, '/api/events', { timeout: 120000, siteKey: true });
      status = r.status;
      if (!r.ok) { err = `HTTP ${r.status}`; await r.arrayBuffer(); continue; }
      buf = await r.arrayBuffer();
      err = '';
    } catch (e) { err = String(e).slice(0, 120); }
  }
  // 不 JSON.parse（3.5MB 解析會吃掉免費方案的 CPU 額度），只做便宜的結構檢查：
  // 開頭 '['、結尾 ']'、大小沒有比上一份縮水超過 20%。完整筆數驗證在本機還原測試做。
  if (buf) {
    const u8 = new Uint8Array(buf);
    let i = 0; while (i < u8.length && u8[i] <= 32) i++;
    let j = u8.length - 1; while (j > 0 && u8[j] <= 32) j--;
    if (u8[i] !== 0x5b || u8[j] !== 0x5d) err = 'not a JSON array';
    else if (u8.length < 1000) err = `too small (${u8.length} B)`;
    else if (!force && prev && prev.bytes && u8.length < prev.bytes * SHRINK_RATIO)
      err = `shrunk ${prev.bytes} → ${u8.length} B (>${Math.round((1 - SHRINK_RATIO) * 100)}%)`;
  } else if (!err) err = 'no data';

  if (err) {
    console.log('[backup] FAIL ' + err);
    // 縮水的那份也存起來（另一個 key，不蓋 latest），方便事後比對
    if (buf && err.startsWith('shrunk'))
      await env.EARNINGS_BACKUP.put(`suspect/${stamp(when)}.json`, buf, { expirationTtl: BACKUP_TTL });
    al.flag('backup_bad', true,
      alertMsg('法說會行事曆', '備份失敗',
        err.startsWith('shrunk') ? '若確定是自己刪了行程，打 aurora-cron 的 /backup?force=1 重設基準；不是的話先查線上行程有沒有被誤刪'
          : '通常下一次備份（12 小時後）會自己好；連續失敗就看 Render 是否正常',
        [`原因：${backupErrText(err)}`,
          `最新備份沒被這份蓋掉（上一份：${prev ? `${twTime(prev.ts)}，${fmtBytes(prev.bytes)}` : '無'}）`]), '');
    return { ok: false, err, status };
  }
  const key = `events/${stamp(when)}.json`;
  await env.EARNINGS_BACKUP.put(key, buf, { expirationTtl: BACKUP_TTL });
  await env.EARNINGS_BACKUP.put('events/latest.json', buf);
  const meta = { ts: new Date().toISOString(), key, bytes: buf.byteLength, forced: !!force };
  await env.EARNINGS_BACKUP.put('meta/last', JSON.stringify(meta));
  al.flag('backup_bad', false, '', recoverMsg('法說會行事曆', `備份恢復正常（${fmtBytes(buf.byteLength)}）`));
  console.log(`[backup] ok ${key} ${buf.byteLength} B`);
  return { ok: true, ...meta };
}

// 包一層：載入告警狀態 → 跑 → 不管成敗都 flush 一次
async function withAlerts(env, fn) {
  const al = await new Alerts(env).load();
  try { return await fn(al); }
  finally { await al.flush(); }
}

// ---------- 入口 ----------
async function runScheduled(env, when) {
  const p = plan(when);
  const jobs = [];
  if (p.aurora) jobs.push(dispatchWithRetry(env, REPO, WORKFLOW).catch((e) => console.log('aurora error ' + e)));
  // 告警狀態同一把 KV key（每秒只能寫一次），所以其他 repo 的 dispatch 也放進同一個 withAlerts
  // 保活先跑（順便叫醒 Render），再 dispatch、健檢、備份
  jobs.push(withAlerts(env, async (al) => {
    await keepAlive(env, al).catch((e) => console.log('keepalive error ' + e));
    for (const key of Object.keys(EXTRA)) {
      if (p[key]) await dispatchExtra(env, al, key).catch((e) => console.log(`${key} error ${e}`));
    }
    const back = new Date(when.getTime() - RUN_CHECK_MIN * 60000);   // 那時候 dispatch 過的，現在檢查
    const pb = plan(back);
    for (const key of Object.keys(EXTRA)) {
      if (pb[key]) await checkRuns(env, al, key, back).catch((e) => console.log(`${key} check error ${e}`));
    }
    if (p.health) await healthCheck(env, al).catch((e) => console.log('health error ' + e));
    if (p.backup) await backup(env, al, when).catch((e) => console.log('backup error ' + e));
  }).catch((e) => console.log('earnings error ' + e)));
  await Promise.all(jobs);
}

function json(obj, status = 200) {
  return new Response(JSON.stringify(obj, null, 2), {
    status, headers: { 'content-type': 'application/json; charset=utf-8' },
  });
}

export default {
  async scheduled(event, env, ctx) {
    ctx.waitUntil(runScheduled(env, new Date(event.scheduledTime)));
  },

  async fetch(request, env) {
    const url = new URL(request.url);
    const k = url.searchParams.get('key');
    // /trigger 用原本的 TRIGGER_KEY；法說會備份含私人行程，另用 EC_ADMIN_KEY（金鑰檔在法說會 repo 的 .ec_admin_key）
    if (url.pathname === '/trigger' && !(env.TRIGGER_KEY && k === env.TRIGGER_KEY)) return new Response('forbidden', { status: 403 });
    // /<key>/trigger（手動觸發一次，測 token 權限用）、/<key>/check（手動跑一次跑完檢查，不動告警狀態、不推 TG）也用 EC_ADMIN_KEY
    const ecPaths = ['/backup', '/backup/latest', '/backup/list', '/ec/status', '/ec/health', '/ec/test-alert'];
    const extra = /^\/(\w+)\/(trigger|check)$/.exec(url.pathname);
    const extraKey = extra && Object.prototype.hasOwnProperty.call(EXTRA, extra[1]) ? extra[1] : null;
    if ((ecPaths.includes(url.pathname) || extraKey) && !(env.EC_ADMIN_KEY && k === env.EC_ADMIN_KEY)) return new Response('forbidden', { status: 403 });

    if (url.pathname === '/trigger') {
      const result = await dispatchWorkflow(env);
      return json(result, result.ok ? 200 : 500);
    }
    if (url.pathname === '/backup') {                 // 手動備份一次
      const force = url.searchParams.get('force') === '1';
      const r = await withAlerts(env, (al) => backup(env, al, new Date(), force));
      return json(r, r.ok ? 200 : 500);
    }
    if (url.pathname === '/backup/latest') {          // 下載（可加 ?k=events/20261125_0600.json）
      const k = url.searchParams.get('k') || 'events/latest.json';
      if (!/^(events|suspect)\/[\w.]+$/.test(k)) return new Response('bad key', { status: 400 });
      const v = await env.EARNINGS_BACKUP.get(k, 'stream');
      if (!v) return new Response('not found', { status: 404 });
      return new Response(v, { headers: { 'content-type': 'application/json; charset=utf-8' } });
    }
    if (url.pathname === '/backup/list') {
      const l = await env.EARNINGS_BACKUP.list({ prefix: url.searchParams.get('prefix') || 'events/' });
      return json(l.keys.map((k) => ({ name: k.name, expiration: k.expiration })));
    }
    if (url.pathname === '/ec/status') {
      const al = await new Alerts(env).load();
      return json({ state: al.state, last_backup: await env.EARNINGS_BACKUP.get('meta/last', 'json') });
    }
    if (url.pathname === '/ec/health') return json(await withAlerts(env, (al) => healthCheck(env, al)));
    if (url.pathname === '/ec/test-alert') {          // via: alert = 系統警報群、legacy = 原本私訊（設好 TG_ALERT_* 後用它驗證）
      const via = await tgSend(env, '[測試] aurora-cron：告警測試（法說會行事曆保活／備份）');
      return json({ sent: !!via, via: via || null });
    }
    if (extraKey && extra[2] === 'trigger') {          // 不經告警狀態，只回傳 GitHub 的結果
      const x = EXTRA[extraKey];
      let r;
      try { r = await dispatchWorkflow(env, x.repo, x.workflow); }
      catch (e) { r = { ok: false, status: 0, log: String(e).slice(0, 160) }; }
      return json(r, r.ok ? 200 : 500);
    }
    if (extraKey && extra[2] === 'check') {            // ?at=<ISO 觸發時間>，預設 60 分鐘前；載入狀態但不 flush
      const at = new Date(url.searchParams.get('at') || Date.now() - RUN_CHECK_MIN * 60000);
      if (isNaN(at)) return new Response('bad at', { status: 400 });
      const al = await new Alerts(env).load();
      const r = await checkRuns(env, al, extraKey, at);
      return json({ ...r, would_alert: al.msgs });
    }

    return new Response(
      'aurora-cron worker\n' +
      'Schedules: aurora TW 09:30 / 11:00 / 13:00 / 15:30 Mon-Fri, 18:00 daily\n' +
      '           earnings-calendar keep-alive every 10 min, health hourly, backup TW 02:00 / 14:00\n' +
      '           tw-revenue-tracker monitor.yml: TW day 1-12 every 2h 07:50-23:50, other days 11:50 / 21:50\n' +
      '           esb-warning update.yml: TW 18:50 Mon-Fri\n' +
      '           aurora ipo-radar-daily.yml: TW 08:40 / 19:40 daily\n' +
      '           each of the three: run result checked 60 min after dispatch\n' +
      'Manual: /trigger?key=<TRIGGER_KEY>; /backup[&force=1] /backup/latest[&k=] /backup/list /ec/status /ec/health /ec/test-alert\n' +
      '        /{rev,esb,radar}/trigger  /{rev,esb,radar}/check[&at=ISO]  ?key=<EC_ADMIN_KEY>\n',
      { headers: { 'content-type': 'text/plain; charset=utf-8' } }
    );
  },
};
