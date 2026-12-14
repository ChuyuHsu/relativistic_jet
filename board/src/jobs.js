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

// 回 Response 或 null（不是測試單的路徑）
export async function handleJobs(req, env, path, url) {
  const db = env.DB;
  let m;
  if (path === '/api/queue/jobs' && req.method === 'GET') {   // 排隊器領：排隊中的單（依送出先後）
    if (!bearerIs(req, env.HOOK_TOKEN, env.READ_TOKEN, env.TOKEN)) return json({ error: 'unauthorized' }, 401);
    const r = await db.prepare("SELECT * FROM test_jobs WHERE status='queued' ORDER BY created_at LIMIT 50").all();
    return json({ jobs: r.results.map(x => ({ id: x.id, branch: x.branch, commit: x.commit_sha, spec: JSON.parse(x.spec) })) });
  }
  if (path === '/hooks/jobs' && req.method === 'POST') {   // 排隊器回報：{id, status:running|pass|fail|…, ran_sha?, result?}
    if (!bearerIs(req, env.HOOK_TOKEN)) return json({ error: 'unauthorized' }, 401);
    const b = await req.json().catch(() => ({}));
    const j = b.id ? await db.prepare('SELECT * FROM test_jobs WHERE id=?').bind(String(b.id)).first() : null;
    if (!j) return json({ error: 'not found' }, 404);
    const st = String(b.status || '');
    if (st !== 'running' && !DONE.includes(st)) return json({ error: 'status 不對' }, 400);
    if (j.status === 'cancelled') return json({ ok: true, status: 'cancelled' });   // 已取消：排隊器看到會停
    if (DONE.includes(j.status)) return json({ ok: true, status: j.status });       // 重送：不改
    const t = now();
    if (st === 'running') {
      await db.prepare("UPDATE test_jobs SET status='running', started_at=?, ran_sha=COALESCE(?,ran_sha) WHERE id=? AND status IN ('queued','running')").bind(t, b.ran_sha || null, j.id).run();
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
  if (!path.startsWith('/api/jobs')) return null;
  const write = req.method !== 'GET';
  if (!(write ? bearerIs(req, env.TOKEN) : bearerIs(req, env.TOKEN, env.READ_TOKEN))) return json({ error: 'unauthorized' }, 401);
  if (path === '/api/jobs' && req.method === 'GET') {
    const st = url.searchParams.get('status'), lim = Math.min(Number(url.searchParams.get('limit')) || 50, 200);
    const sts = st ? st.split(',').filter(Boolean) : null;
    const r = sts
      ? await db.prepare(`SELECT * FROM test_jobs WHERE status IN (${sts.map(() => '?').join(',')}) ORDER BY created_at DESC LIMIT ?`).bind(...sts, lim).all()
      : await db.prepare('SELECT * FROM test_jobs ORDER BY created_at DESC LIMIT ?').bind(lim).all();
    return json(r.results.map(x => view(x, false)));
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
    const id = 'J' + t.toString(36) + Math.random().toString(36).slice(2, 7);
    await db.prepare("INSERT INTO test_jobs(id,branch,commit_sha,spec,actor,notify_thread,status,created_at) VALUES(?,?,?,?,?,?,'queued',?)")
      .bind(id, b.branch || null, b.commit || null, JSON.stringify(spec), actor, b.notify_thread ? String(b.notify_thread) : null, t).run();
    return json({ id, status: 'queued' }, 201);
  }
  if (req.method === 'POST' && (m = path.match(/^\/api\/jobs\/([^/]+)\/cancel$/))) {
    const r = await db.prepare("UPDATE test_jobs SET status='cancelled', finished_at=? WHERE id=? AND status IN ('queued','running') RETURNING id").bind(now(), m[1]).all();
    if (!r.results.length) return json({ error: '找不到或已結束' }, 409);
    return json({ ok: true, status: 'cancelled' });
  }
  return json({ error: 'not found' }, 404);
}
