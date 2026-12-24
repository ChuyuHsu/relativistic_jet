// 測試單（JET-JOBS）：開發串在看板送一次測試，排隊器來領（/api/queue/jobs）、跑完送結果（/hooks/jobs）。
// 不合併、不審查，只是「在測試機器上照這個分支跑這個指令、把結果帶回來」。規格見 docs/JOBS.md。
import { bearerIs } from './auth.js';
const json = (o, s = 200) => new Response(JSON.stringify(o), { status: s, headers: { 'content-type': 'application/json; charset=utf-8' } });
const now = () => Math.floor(Date.now() / 1000);
const PRIOS = ['urgent', 'selftest', 'normal', 'background'];
const DONE = ['pass', 'fail', 'timeout', 'invalid', 'infra', 'cancelled'];
const MAX_RESULT = 400000;   // 結果 JSON 上限（字元），D1 一列約 1MB
const isNum = (v, lo) => typeof v === 'number' && Number.isFinite(v) && v >= lo;
const strs = v => Array.isArray(v) && v.every(x => typeof x === 'string');

export function checkSpec(b) {
  const out = {};
  if (b.branch != null && (typeof b.branch !== 'string' || !/^[A-Za-z0-9._\/-]{1,200}$/.test(b.branch))) return ['branch 格式不對'];
  if (b.commit != null && (typeof b.commit !== 'string' || !/^[0-9a-f]{7,40}$/i.test(b.commit))) return ['commit 必須是提交 sha'];
  if (!b.branch && !b.commit) return ['branch 或 commit 至少給一個'];
  const cmd = b.cmd;
  if (!(typeof cmd === 'string' && cmd.trim()) && !(strs(cmd) && cmd.length)) return ['cmd 必填：字串或字串陣列'];
  if (!isNum(b.cores, 1) || !Number.isInteger(b.cores)) return ['cores 必填：整數 ≥ 1（執行緒；whole 時是實體核）'];
  if (b.whole != null && typeof b.whole !== 'boolean') return ['whole 必須是 true 或 false'];
  if (!isNum(b.est_s, 1)) return ['est_s 必填：數字 ≥ 1'];
  if (b.max_s != null && !isNum(b.max_s, 1)) return ['max_s 必須是數字'];
  if (b.prio != null && !PRIOS.includes(b.prio)) return [`prio 只能是 ${PRIOS.join('／')}`];
  if (b.group != null && (typeof b.group !== 'string' || !/^[A-Za-z0-9._\/-]{1,64}$/.test(b.group))) return ['group 格式不對（英數字與 . _ / -，64 字內）'];
  if (b.capture != null && !strs(b.capture)) return ['capture 必須是字串陣列'];
  if (b.artifacts != null && !strs(b.artifacts)) return ['artifacts 必須是字串陣列'];
  if (b.env != null && (typeof b.env !== 'object' || Array.isArray(b.env) || !Object.values(b.env).every(v => typeof v === 'string'))) return ['env 必須是字串對字串'];
  if (b.tail != null && !isNum(b.tail, 0)) return ['tail 必須是數字'];
  for (const k of ['cmd', 'cores', 'est_s', 'max_s', 'prio', 'capture', 'artifacts', 'env', 'tail', 'note', 'whole', 'group']) if (b[k] != null) out[k] = b[k];
  if (out.note) out.note = String(out.note).slice(0, 200);
  return [null, out];
}

const view = (r, full) => {
  const o = { id: r.id, branch: r.branch, commit: r.commit_sha, actor: r.actor, status: r.status, created_at: r.created_at,
    started_at: r.started_at, finished_at: r.finished_at, ran_sha: r.ran_sha };
  let spec = {}; try { spec = JSON.parse(r.spec); } catch { /* 壞值 */ }
  o.note = spec.note || null; o.cores = spec.cores; o.est_s = spec.est_s; o.group = spec.group || null;
  if (full) { o.spec = spec; o.notify_thread = r.notify_thread; try { o.result = r.result ? JSON.parse(r.result) : null; } catch { o.result = null; } }
  return o;
};

// fields=summary 只回小欄位（不帶 spec/result 大欄位；commit_sha 與既有 commit 同值並存，舊客戶端照常讀）。
// note 是小欄位（規格列之外多帶）：沿用判斷靠 note 的命令前綴先篩紅單再抓 detail，沒帶 note 就分不出哪張紅單是哪一項。
const summaryView = r => {
  let note = null; try { note = JSON.parse(r.spec).note || null; } catch { /* 壞值 */ }
  return { id: r.id, branch: r.branch, commit: r.commit_sha, commit_sha: r.commit_sha, actor: r.actor,
    status: r.status, created_at: r.created_at, started_at: r.started_at, finished_at: r.finished_at, ran_sha: r.ran_sha, note };
};

// 翻頁參數都是毫秒：since=<毫秒>、before=<毫秒>（照建立時間篩；test_jobs.created_at 存秒，這裡換算，見下方查詢）。
// next_before 未到底時給下一頁的 before（毫秒數字；同一秒的單被切到頁界時給「毫秒:單號」組合游標，靠單號 id DESC 續翻不漏不重），到底給 null。
// 舊呼叫（沒帶新參數）回應與行為完全不變（直接回陣列）；有帶新參數才回 {jobs, next_before} 包裝。
const parseMs = v => {
  if (v == null || v === '') return null;
  const n = Number(Array.isArray(v) ? v[0] : v);
  return Number.isFinite(n) && n >= 0 ? Math.floor(n) : null;
};
const parseBefore = v => {
  if (v == null || v === '') return null;
  const s = String(v);
  const i = s.indexOf(':');
  if (i > 0) {
    const ms = parseMs(s.slice(0, i));
    return ms == null ? null : { ms, tie: s.slice(i + 1) };
  }
  const ms = parseMs(s);
  return ms == null ? null : { ms, tie: null };
};
const pageLimit = url => Math.max(1, Math.min(Number(url.searchParams.get('limit')) || 50, 200));
const hasPaging = url => url.searchParams.has('since') || url.searchParams.has('before') || url.searchParams.get('fields') === 'summary';

// 逐項結果：GET 與 POST 共用。item_results.created_at 存毫秒，參數也是毫秒，不用換算。
const ITEM_SOURCES = ['bg_gate', 'selftest', 'presubmit'];
const itemView = r => ({ item: r.item || '', result_name: r.result_name || '', dep_key: r.dep_key || '', branch: r.branch, commit_sha: r.commit_sha,
  status: r.status, source: r.source, job_id: r.job_id, created_at: r.created_at });

// ---- 測試額度（TEST-QUOTA）：每張卡用了多少開發機時間（核心 × 秒），由看板加總；預設只記不擋 ----
// 單屬於哪張卡：群組（submit_job.py 的 --group，預設就是卡號）對得到看板上的卡，或分支就是某張卡的分支。對不到卡的單（輪次、預熱、主線紅燈）不計入任何卡。
// 開關與數字都在看板的環境變數（不在文件、不在遊戲 repo）：
//   QUOTA_MODE=off｜record（預設，只記）｜enforce（超過就拒收）
//   QUOTA_GENERAL_CORE_MIN（預設 10）、QUOTA_TOOL_CORE_MIN（預設 60）：一般與聯機卡／工具卡合入前的額度，核心分鐘
//   QUOTA_WINDOW_DAYS（預設 14）：只加總這幾天內的單
//   URGENT_ACTORS：逗號分隔，只有這些名字的單可以用 urgent；沒設就不檢查
//   GRANT_ACTORS：逗號分隔，只有這些名字可以加額；沒設就誰都可以（名字是自己填的，等每個角色一把鑰匙上線才擋得住）
const QUOTA_MODES = ['off', 'record', 'enforce'];
const QUOTA_DEFAULT = { general: 10, tool: 60, window_days: 14 };
const GRANT_KEY = id => `quota_grant:${id}`;
const envNum = (v, d) => (v != null && v !== '' && Number.isFinite(Number(v)) && Number(v) >= 0) ? Number(v) : d;
const envList = v => String(v || '').split(',').map(x => x.trim()).filter(Boolean);
export const quotaCfg = env => ({
  mode: QUOTA_MODES.includes(env.QUOTA_MODE) ? env.QUOTA_MODE : 'record',
  general: envNum(env.QUOTA_GENERAL_CORE_MIN, QUOTA_DEFAULT.general), tool: envNum(env.QUOTA_TOOL_CORE_MIN, QUOTA_DEFAULT.tool),
  windowS: envNum(env.QUOTA_WINDOW_DAYS, QUOTA_DEFAULT.window_days) * 86400,
  urgent: envList(env.URGENT_ACTORS), granters: envList(env.GRANT_ACTORS),
});
const parse = v => { try { return v ? JSON.parse(v) : null; } catch { return null; } };
const r1 = x => Math.round(x * 10) / 10;
// 一張單用掉的核心秒：跑完的優先用排隊器回報的「實際拿到核的秒數」（leased_seconds；一次都沒拿到核的 infra 是 0、不算沒量到），
// 沒有這個欄位的舊單照舊用回報秒數（沒有就用起訖時間）；在跑的算到現在；還在排的算預估（pending）。
// 回 [used, pending, measured]；跑完卻沒有秒數也沒有起訖時間＝沒量到（measured=false），用預估秒數頂著算，不當 0。
export function jobCoreSeconds(row, t) {
  const cores = Number(row.cores) || 1, est = Number(row.est) || 0;
  if (row.status === 'queued' || row.status === 'accepted') return [0, cores * est, true];
  if (row.status === 'running') return [cores * Math.max(0, t - (Number(row.started_at) || t)), 0, true];
  if (row.status === 'cancelled' && !row.started_at) return [0, 0, true];
  const leased = row.leased_secs != null && Number.isFinite(Number(row.leased_secs)) ? Math.max(0, Number(row.leased_secs)) : null;
  if (leased != null) return [cores * leased, 0, true];
  const secs = row.secs != null && Number.isFinite(Number(row.secs)) ? Number(row.secs)
    : (row.started_at && row.finished_at ? Math.max(0, row.finished_at - row.started_at) : null);
  return secs == null ? [cores * est, 0, false] : [cores * secs, 0, true];
}
const USAGE_COLS = "id, status, started_at, finished_at, json_extract(spec,'$.cores') AS cores, json_extract(spec,'$.est_s') AS est, json_extract(result,'$.seconds') AS secs, json_extract(result,'$.leased_seconds') AS leased_secs, json_extract(spec,'$.group') AS grp, branch";
async function cardFor(db, group, branch) {
  if (group) { const c = await db.prepare('SELECT * FROM cards WHERE id=? COLLATE NOCASE').bind(String(group)).first(); if (c) return c; }
  if (branch) { const c = await db.prepare("SELECT * FROM cards WHERE branch=? AND status!='dropped' ORDER BY created_at DESC LIMIT 1").bind(String(branch)).first(); if (c) return c; }
  return null;
}
// 這張卡的用量與額度。kind：排隊器回報過（card_class）就用它的，沒有就看卡號是不是 TOOL- 開頭。
export async function cardUsage(db, env, card, t = now()) {
  const cfg = quotaCfg(env);
  const rows = (await db.prepare(`SELECT ${USAGE_COLS} FROM test_jobs WHERE created_at >= ? AND (json_extract(spec,'$.group') = ? COLLATE NOCASE OR (json_extract(spec,'$.group') IS NULL AND branch = ?))`)
    .bind(t - cfg.windowS, card.id, card.branch || '').all()).results;
  let used = 0, pending = 0, unmeasured = 0;
  for (const r of rows) { const [u, p, ok] = jobCoreSeconds(r, t); used += u; pending += p; if (!ok) unmeasured++; }
  const cls = parse((await db.prepare('SELECT value FROM meta WHERE key=?').bind(`card_class:${card.id}`).first())?.value);
  const kind = cls && cls.kind ? String(cls.kind) : (/^TOOL-/i.test(card.id) ? 'tool' : 'general');
  const grants = parse((await db.prepare('SELECT value FROM meta WHERE key=?').bind(GRANT_KEY(card.id)).first())?.value) || [];
  const granted = grants.reduce((a, g) => a + (Number(g.core_min) || 0), 0);
  const quota = (kind === 'tool' ? cfg.tool : cfg.general) + granted;
  return { card: card.id, kind, jobs: rows.length, used_core_min: r1(used / 60), pending_core_min: r1(pending / 60), quota_core_min: quota, granted_core_min: granted,
    unmeasured_jobs: unmeasured, over: (used + pending) / 60 > quota, mode: cfg.mode };
}

// 回 Response 或 null（不是測試單的路徑）
export async function handleJobs(req, env, path, url) {
  const db = env.DB;
  let m;
  if (path === '/api/queue/jobs' && req.method === 'GET') {   // 排隊器領：排隊中的單（依送出先後）
    if (!bearerIs(req, env.HOOK_TOKEN, env.READ_TOKEN, env.TOKEN)) return json({ error: 'unauthorized' }, 401);
    // 只回 queued（排隊器已收進本地佇列的單是 accepted，不再佔領單窗）；帶 include_accepted=1 時 accepted 另補一批（各 LIMIT 50、合併照 created_at），
    // 供排隊器啟動重收：本地沒有的照新單收、已有的由排隊器照 board_id 跳過。accepted 超過 50 張時照 next_accepted_after 翻頁
    // （accepted_after=<created_at 秒>:<單號>，依 created_at, id 續翻，不漏不重），翻到 null 為止。
    const q = await db.prepare("SELECT * FROM test_jobs WHERE status='queued' ORDER BY created_at LIMIT 50").all();
    let rows = q.results, nextAcc;
    if (url.searchParams.get('include_accepted') === '1') {
      const cur = String(url.searchParams.get('accepted_after') || '');
      const cm = cur.match(/^(\d+):(.+)$/);
      const a = cm
        ? await db.prepare("SELECT * FROM test_jobs WHERE status='accepted' AND (created_at > ? OR (created_at = ? AND id > ?)) ORDER BY created_at, id LIMIT 50").bind(Number(cm[1]), Number(cm[1]), cm[2]).all()
        : await db.prepare("SELECT * FROM test_jobs WHERE status='accepted' ORDER BY created_at, id LIMIT 50").all();
      const last = a.results[a.results.length - 1];
      nextAcc = a.results.length === 50 ? `${last.created_at}:${last.id}` : null;
      rows = [...rows, ...a.results].sort((x, y) => (x.created_at - y.created_at) || String(x.id).localeCompare(String(y.id)));
    }
    const out = { jobs: rows.map(x => ({ id: x.id, branch: x.branch, commit: x.commit_sha, spec: JSON.parse(x.spec), status: x.status })) };
    if (nextAcc !== undefined) out.next_accepted_after = nextAcc;
    // 帶 cancelled_since=<秒> 時順便回這之後取消的單號（上限 200）與看板現在時間：排隊器拿來結束本地還在等核的單（accepted 之後才取消），
    // 每輪多一次查詢（索引 test_jobs_status_fin 只讀窗內的取消單）；排隊器下次帶回 now 往前一點，不靠兩邊時鐘對齊。
    const cs = url.searchParams.get('cancelled_since');
    if (cs != null && /^\d+$/.test(cs)) {
      const c = await db.prepare("SELECT id FROM test_jobs WHERE status='cancelled' AND finished_at >= ? ORDER BY finished_at LIMIT 200").bind(Number(cs)).all();
      out.cancelled = c.results.map(x => x.id);
      out.now = now();
    }
    return json(out);
  }
  if (path === '/hooks/jobs' && req.method === 'POST') {   // 排隊器回報：{id, status:accepted|running|pass|fail|…, ran_sha?, result?}
    if (!bearerIs(req, env.HOOK_TOKEN)) return json({ error: 'unauthorized' }, 401);
    const b = await req.json().catch(() => ({}));
    const j = b.id ? await db.prepare('SELECT * FROM test_jobs WHERE id=?').bind(String(b.id)).first() : null;
    if (!j) return json({ error: 'not found' }, 404);
    const st = String(b.status || '');
    if (st !== 'accepted' && st !== 'running' && !DONE.includes(st)) return json({ error: 'status 不對' }, 400);
    if (j.status === 'cancelled') return json({ ok: true, status: 'cancelled' });   // 已取消：排隊器看到會停
    if (DONE.includes(j.status)) return json({ ok: true, status: j.status });       // 重送：不改
    const t = now();
    if (st === 'accepted') {
      // 只准 queued→accepted；已 accepted（重送）或已 running（回報交錯）不倒退。
      if (j.status !== 'queued') return json({ ok: true, status: j.status });
      await db.prepare("UPDATE test_jobs SET status='accepted' WHERE id=? AND status='queued'").bind(j.id).run();
      return json({ ok: true, status: 'accepted' });
    } else if (st === 'running') {
      // queued→running 或 accepted→running（重送 running 不改 started_at 以外的值）。
      await db.prepare("UPDATE test_jobs SET status='running', started_at=?, ran_sha=COALESCE(?,ran_sha) WHERE id=? AND status IN ('queued','accepted','running')").bind(t, b.ran_sha || null, j.id).run();
    } else {
      let res = JSON.stringify(b.result ?? null);
      if (res.length > MAX_RESULT) res = JSON.stringify({ truncated: true, note: '結果太大，只留摘要', status: st, captured: (b.result?.captured || []).slice(0, 100), tail: (b.result?.tail || []).slice(-40) });
      await db.prepare('UPDATE test_jobs SET status=?, finished_at=?, ran_sha=COALESCE(?,ran_sha), result=? WHERE id=?').bind(st, t, b.ran_sha || null, res, j.id).run();
      if (j.notify_thread)
        await db.prepare('INSERT INTO outbox(owner_thread,card_id,branch,kind,detail,at) VALUES(?,?,?,?,?,?)')
          .bind(j.notify_thread, null, j.branch, 'job_done', `測試單 ${j.id} ${st}`, t).run();
    }
    return json({ ok: true });
  }
  if (path === '/api/item-results' && req.method === 'POST') {   // 排隊器送逐項結果（hook 權杖）：{items:[{item,dep_key?,branch?,commit_sha?,status,source?,job_id?,created_at?}]}，也收直接陣列
    if (!bearerIs(req, env.HOOK_TOKEN)) return json({ error: 'unauthorized' }, 401);
    const b = await req.json().catch(() => ({}));
    const list = Array.isArray(b) ? b : (b.items || b.results || b.item_results);
    if (!Array.isArray(list) || !list.length) return json({ error: 'items 陣列必填（至少一筆）' }, 400);
    if (list.length > 1000) return json({ error: '一次最多 1000 筆' }, 400);
    const rows = [];
    for (const x of list) {
      if (!x || typeof x !== 'object') return json({ error: '每一筆都要有 item 與 status' }, 400);
      const item = String(x.item ?? '').trim();             // 工作名：沒有就空（缺工作名，下游 presubmit 當不能沿用）
      const resultName = String(x.result_name ?? '').trim();
      const status = String(x.status ?? '');
      if ((!item && !resultName) || item.length > 300 || resultName.length > 300) return json({ error: 'item 與 result_name 至少給一個（各最長 300 字）' }, 400);
      if (!['pass', 'fail'].includes(status)) return json({ error: 'status 只能是 pass 或 fail' }, 400);
      const source = x.source == null ? null : String(x.source);
      if (source && !ITEM_SOURCES.includes(source)) return json({ error: `source 只能是 ${ITEM_SOURCES.join('／')}` }, 400);
      rows.push({ item, result_name: resultName, dep_key: String(x.dep_key ?? x.depKey ?? '').slice(0, 300),
        branch: x.branch ? String(x.branch).slice(0, 200) : null,
        commit_sha: x.commit_sha ? String(x.commit_sha).slice(0, 64) : (x.commit ? String(x.commit).slice(0, 64) : null),
        status, source, job_id: x.job_id ? String(x.job_id).slice(0, 100) : null,
        created_at: Number.isFinite(Number(x.created_at)) && Number(x.created_at) > 0 ? Math.floor(Number(x.created_at)) : null });
    }
    let prev = 0;   // 同批同毫秒時逐筆 +1ms，翻頁游標才切得開（時間最多漂移整批筆數的毫秒）
    for (const r of rows) {
      let ts = r.created_at ?? Date.now();
      if (ts <= prev) ts = prev + 1;
      prev = ts; r.created_at = ts;
      await db.prepare('INSERT INTO item_results(item,result_name,dep_key,branch,commit_sha,status,source,job_id,created_at) VALUES(?,?,?,?,?,?,?,?,?)')
        .bind(r.item, r.result_name, r.dep_key, r.branch, r.commit_sha, r.status, r.source, r.job_id, r.created_at).run();
    }
    return json({ ok: true, inserted: rows.length }, 201);
  }
  if (path === '/api/item-results' && req.method === 'GET') {   // 讀逐項結果（讀取權杖）：?since=&before=&item=&status=&source=&limit=，同翻頁法，回 {items, next_before}
    if (!bearerIs(req, env.TOKEN, env.READ_TOKEN)) return json({ error: 'unauthorized' }, 401);
    const plim = pageLimit(url);
    const conds = [], args = [];
    const sinceMs = parseMs(url.searchParams.get('since'));
    if (sinceMs != null) { conds.push('created_at >= ?'); args.push(sinceMs); }
    const before = parseBefore(url.searchParams.get('before'));
    if (before) {
      if (before.tie) { const tieN = Number(before.tie); conds.push('(created_at < ? OR (created_at = ? AND n < ?))'); args.push(before.ms, before.ms, Number.isFinite(tieN) ? tieN : 0); }
      else { conds.push('created_at < ?'); args.push(before.ms); }
    }
    const item = url.searchParams.get('item');
    if (item) { conds.push('item = ?'); args.push(item); }
    const status = url.searchParams.get('status');
    if (status) { conds.push('status = ?'); args.push(status.split(',')[0]); }
    const source = url.searchParams.get('source');
    if (source) { conds.push('source = ?'); args.push(source); }
    const where = conds.length ? ` WHERE ${conds.join(' AND ')}` : '';
    const rows = (await db.prepare(`SELECT * FROM item_results${where} ORDER BY created_at DESC, n DESC LIMIT ?`).bind(...args, plim + 1).all()).results;
    const page = rows.slice(0, plim);
    let next_before = null;
    if (rows.length > plim && page.length) {
      const last = page[page.length - 1], extra = rows[plim];
      next_before = last.created_at === extra.created_at ? `${last.created_at}:${last.n}` : last.created_at;
    }
    return json({ items: page.map(itemView), next_before });
  }
  if (path === '/api/usage' && req.method === 'GET') {   // 測試額度：?card=<卡號> 一張卡的用量；不帶 card 回最近 ?hours=（預設 24）各群組用量（每天一頁用）
    if (!bearerIs(req, env.TOKEN, env.READ_TOKEN)) return json({ error: 'unauthorized' }, 401);
    const t = now(), cfg = quotaCfg(env), cid = url.searchParams.get('card');
    if (cid) {
      const c = await db.prepare('SELECT * FROM cards WHERE id=? COLLATE NOCASE').bind(cid).first();
      if (!c) return json({ error: 'not found' }, 404);
      return json({ ...(await cardUsage(db, env, c, t)), grants: parse((await db.prepare('SELECT value FROM meta WHERE key=?').bind(GRANT_KEY(c.id)).first())?.value) || [] });
    }
    const hours = Math.max(1, Math.min(Number(url.searchParams.get('hours')) || 24, 24 * 14));
    const rows = (await db.prepare(`SELECT ${USAGE_COLS} FROM test_jobs WHERE created_at >= ?`).bind(t - hours * 3600).all()).results;
    const by = new Map(), byBranch = new Map();
    for (const r of rows) {
      let key = r.grp;
      if (!key && r.branch) {   // 沒帶群組：分支是某張卡的分支就算那張卡的
        if (!byBranch.has(r.branch)) byBranch.set(r.branch, (await cardFor(db, null, r.branch))?.id || null);
        key = byBranch.get(r.branch);
      }
      key = key || '（沒有群組）';
      const g = by.get(key) || { group: key, jobs: 0, used: 0, pending: 0, unmeasured: 0 };
      const [u, p, ok] = jobCoreSeconds(r, t); g.jobs++; g.used += u; g.pending += p; if (!ok) g.unmeasured++;
      by.set(key, g);
    }
    const groups = [];
    for (const g of by.values()) {
      const c = g.group === '（沒有群組）' ? null : await db.prepare('SELECT * FROM cards WHERE id=? COLLATE NOCASE').bind(g.group).first();
      const u = c ? await cardUsage(db, env, c, t) : null;   // 額度比的是整張卡（視窗內全部），不是只有這幾個小時
      groups.push({ group: g.group, card: c ? c.id : null, jobs: g.jobs, core_min: r1(g.used / 60), pending_core_min: r1(g.pending / 60), unmeasured_jobs: g.unmeasured,
        card_total_core_min: u ? u.used_core_min : null, quota_core_min: u ? u.quota_core_min : null, over: u ? u.over : null });
    }
    groups.sort((a, b) => b.core_min - a.core_min);
    const notes = parse((await db.prepare("SELECT value FROM meta WHERE key='quota_notes'").first())?.value) || [];
    return json({ mode: cfg.mode, hours, quota: { general: cfg.general, tool: cfg.tool }, total_core_min: r1(groups.reduce((a, g) => a + g.core_min, 0)),
      card_core_min: r1(groups.filter(g => g.card).reduce((a, g) => a + g.core_min, 0)), over: groups.filter(g => g.over).map(g => g.card), groups, notes: notes.filter(x => x.at >= t - hours * 3600) });
  }
  if (path === '/api/usage/grant' && req.method === 'POST') {   // 加額：{card, core_min, actor, reason}；記在卡的紀錄裡，每天一頁看得到
    if (!bearerIs(req, env.TOKEN)) return json({ error: 'unauthorized' }, 401);
    const b = await req.json().catch(() => ({}));
    const actor = String(b.actor ?? '').trim(), reason = String(b.reason ?? '').trim().slice(0, 200), cfg = quotaCfg(env);
    if (!actor || actor.toLowerCase() === 'unknown') return json({ error: 'actor 必填（誰加的）' }, 400);
    if (!isNum(b.core_min, 1) || b.core_min > 6000) return json({ error: 'core_min 必填：1 到 6000 的數字（核心分鐘）' }, 400);
    if (!reason) return json({ error: 'reason 必填：為什麼讀不出來、非跑不可' }, 400);
    if (cfg.granters.length && !cfg.granters.includes(actor)) return json({ error: `只有 ${cfg.granters.join('、')} 可以加額` }, 403);
    const c = b.card ? await db.prepare('SELECT * FROM cards WHERE id=? COLLATE NOCASE').bind(String(b.card)).first() : null;
    if (!c) return json({ error: '找不到這張卡' }, 404);
    const t = now(), list = parse((await db.prepare('SELECT value FROM meta WHERE key=?').bind(GRANT_KEY(c.id)).first())?.value) || [];
    list.push({ core_min: b.core_min, actor, reason, at: t });
    await db.prepare('INSERT INTO meta(key,value,updated_at) VALUES(?,?,?) ON CONFLICT(key) DO UPDATE SET value=excluded.value,updated_at=excluded.updated_at').bind(GRANT_KEY(c.id), JSON.stringify(list.slice(-50)), t).run();
    await db.prepare('INSERT INTO events(card_id,at,actor,note) VALUES(?,?,?,?)').bind(c.id, t, actor, `測試額度加 ${b.core_min} 核心分鐘：${reason}`).run();
    return json({ ok: true, ...(await cardUsage(db, env, c, t)) });
  }
  if (!path.startsWith('/api/jobs')) return null;
  const write = req.method !== 'GET';
  if (!(write ? bearerIs(req, env.TOKEN) : bearerIs(req, env.TOKEN, env.READ_TOKEN))) return json({ error: 'unauthorized' }, 401);
  if (path === '/api/jobs' && req.method === 'GET') {
    const st = url.searchParams.get('status'), lim = Math.min(Number(url.searchParams.get('limit')) || 50, 200);
    const sts = st ? st.split(',').filter(Boolean) : null;
    if (!hasPaging(url)) {   // 舊行為原樣：陣列、原排序、原欄位
      const r = sts
        ? await db.prepare(`SELECT * FROM test_jobs WHERE status IN (${sts.map(() => '?').join(',')}) ORDER BY created_at DESC LIMIT ?`).bind(...sts, lim).all()
        : await db.prepare('SELECT * FROM test_jobs ORDER BY created_at DESC LIMIT ?').bind(lim).all();
      return json(r.results.map(x => view(x, false)));
    }
    // 翻頁：since/before 是毫秒；created_at 存秒 → since 用 ceil(ms/1000)（含界），before 用 created_at*1000 < ms（等價 created_at < ceil(ms/1000)）
    const plim = pageLimit(url);
    const conds = [], args = [];
    if (sts) { conds.push(`status IN (${sts.map(() => '?').join(',')})`); args.push(...sts); }
    const sinceMs = parseMs(url.searchParams.get('since'));
    if (sinceMs != null) { conds.push('created_at >= ?'); args.push(Math.ceil(sinceMs / 1000)); }
    const before = parseBefore(url.searchParams.get('before'));
    if (before) {
      if (before.tie) { conds.push('(created_at < ? OR (created_at = ? AND id < ?))'); args.push(Math.floor(before.ms / 1000), Math.floor(before.ms / 1000), before.tie); }
      else { conds.push('created_at < ?'); args.push(Math.ceil(before.ms / 1000)); }
    }
    const where = conds.length ? ` WHERE ${conds.join(' AND ')}` : '';
    const rows = (await db.prepare(`SELECT * FROM test_jobs${where} ORDER BY created_at DESC, id DESC LIMIT ?`).bind(...args, plim + 1).all()).results;
    const page = rows.slice(0, plim);
    let next_before = null;
    if (rows.length > plim && page.length) {
      const last = page[page.length - 1], extra = rows[plim];
      next_before = last.created_at === extra.created_at ? `${last.created_at * 1000}:${last.id}` : last.created_at * 1000;
    }
    const summary = url.searchParams.get('fields') === 'summary';
    return json({ jobs: page.map(x => summary ? summaryView(x) : view(x, false)), next_before });
  }
  if (req.method === 'GET' && (m = path.match(/^\/api\/jobs\/([^/]+)$/))) {
    const j = await db.prepare('SELECT * FROM test_jobs WHERE id=?').bind(m[1]).first();
    return j ? json(view(j, true)) : json({ error: 'not found' }, 404);
  }
  const b = write ? await req.json().catch(() => ({})) : {};
  const actor = String(b.actor ?? '').trim();
  if (!actor || actor.toLowerCase() === 'unknown') return json({ error: 'actor 必填（誰送的）' }, 400);
  if (path === '/api/jobs' && req.method === 'POST') {
    const [err, spec] = checkSpec(b);
    if (err) return json({ error: err }, 400);
    const t = now();
    // 測試額度與優先權：預設只記不擋（QUOTA_MODE=record）。回應多帶 usage；超過額度、不該用 urgent 的單記一筆（卡的紀錄＋每天一頁）。
    const qc = quotaCfg(env);
    let usage = null, prio_note = null;
    if (qc.mode !== 'off') {
      const note = async (kind, text, cardId) => {
        const list = parse((await db.prepare("SELECT value FROM meta WHERE key='quota_notes'").first())?.value) || [];
        list.push({ at: t, kind, actor, card: cardId || null, text });
        await db.prepare("INSERT INTO meta(key,value,updated_at) VALUES('quota_notes',?,?) ON CONFLICT(key) DO UPDATE SET value=excluded.value,updated_at=excluded.updated_at").bind(JSON.stringify(list.slice(-200)), t).run();
        if (cardId) await db.prepare('INSERT INTO events(card_id,at,actor,note) VALUES(?,?,?,?)').bind(cardId, t, actor, text).run();
      };
      if (spec.prio === 'urgent' && qc.urgent.length && !qc.urgent.includes(actor)) {
        prio_note = `urgent 只給 ${qc.urgent.join('、')} 的單用`;
        if (qc.mode === 'enforce') return json({ error: prio_note + '；請改 normal' }, 403);
        await note('urgent', `測試單優先權：${actor} 送了 urgent（${prio_note}；只記不擋）`, null);
      }
      const card = await cardFor(db, spec.group, b.branch);
      if (card) {
        usage = await cardUsage(db, env, card, t);
        const want = usage.used_core_min + usage.pending_core_min + spec.cores * spec.est_s / 60;
        usage.this_job_core_min = r1(spec.cores * spec.est_s / 60);
        usage.over = want > usage.quota_core_min;
        if (usage.over) {
          const text = `測試額度：這張卡已用 ${usage.used_core_min}＋排隊中 ${usage.pending_core_min}＋這張單預估 ${usage.this_job_core_min}，超過額度 ${usage.quota_core_min} 核心分鐘`;
          if (qc.mode === 'enforce') return json({ error: text + '。額度用完，先讀 log；真的非跑不可請 Opus High 加額（POST /api/usage/grant）', usage }, 409);
          await note('over', text + '（只記不擋）', card.id);
        }
      } else usage = { card: null, mode: qc.mode, note: '這張單沒有對到卡（群組不是卡號、分支也不是卡的分支），不計入任何卡的額度' };
    }
    const id = 'J' + t.toString(36) + Math.random().toString(36).slice(2, 7);
    await db.prepare("INSERT INTO test_jobs(id,branch,commit_sha,spec,actor,notify_thread,status,created_at) VALUES(?,?,?,?,?,?,'queued',?)")
      .bind(id, b.branch || null, b.commit || null, JSON.stringify(spec), actor, b.notify_thread ? String(b.notify_thread) : null, t).run();
    return json({ id, status: 'queued', ...(usage ? { usage } : {}), ...(prio_note ? { prio_note } : {}) }, 201);
  }
  if (req.method === 'POST' && (m = path.match(/^\/api\/jobs\/([^/]+)\/cancel$/))) {
    const r = await db.prepare("UPDATE test_jobs SET status='cancelled', finished_at=? WHERE id=? AND status IN ('queued','accepted','running') RETURNING id").bind(now(), m[1]).all();
    if (!r.results.length) return json({ error: '找不到或已結束' }, 409);
    return json({ ok: true, status: 'cancelled' });
  }
  return json({ error: 'not found' }, 404);
}
