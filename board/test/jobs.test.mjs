import test from 'node:test';
import assert from 'node:assert/strict';
import { handle } from '../src/worker.js';
import { fakeD1 } from './faked1.mjs';

const env = () => ({ DB: fakeD1(), TOKEN: 't', READ_TOKEN: 'rd', HOOK_TOKEN: 'h' });
const call = (e, method, path, body, token = 't') =>
  handle(new Request('http://x' + path, { method, headers: { authorization: `Bearer ${token}` }, body: body ? JSON.stringify(body) : undefined }), e);
const spec = { actor: 'dev-1', branch: 'dev/x', cmd: 'python3 run.py seg', cores: 2, est_s: 600, notify_thread: 'thr-1' };

test('送單、排隊器領單、回報結果、讀結果、叫醒送單的串', async () => {
  const e = env();
  const r = await call(e, 'POST', '/api/jobs', spec);
  assert.equal(r.status, 201);
  const { id } = await r.json();
  const q = await (await call(e, 'GET', '/api/queue/jobs', undefined, 'h')).json();
  assert.equal(q.jobs.length, 1);
  assert.deepEqual([q.jobs[0].id, q.jobs[0].branch, q.jobs[0].spec.cores], [id, 'dev/x', 2]);
  assert.equal((await call(e, 'POST', '/hooks/jobs', { id, status: 'running', ran_sha: 'abc1234' }, 'h')).status, 200);
  assert.equal((await (await call(e, 'GET', '/api/queue/jobs', undefined, 'h')).json()).jobs.length, 0);
  await call(e, 'POST', '/hooks/jobs', { id, status: 'pass', result: { exit_code: 0, captured: ['RESULT ok'] } }, 'h');
  const j = await (await call(e, 'GET', `/api/jobs/${id}`, undefined, 'rd')).json();
  assert.equal(j.status, 'pass');
  assert.equal(j.ran_sha, 'abc1234');
  assert.deepEqual(j.result.captured, ['RESULT ok']);
  const ob = e.DB.prepare("SELECT owner_thread,kind FROM outbox").all ? await e.DB.prepare("SELECT owner_thread,kind FROM outbox").all() : null;
  assert.deepEqual(ob.results.map(x => [x.owner_thread, x.kind]), [['thr-1', 'job_done']]);
  // 重送結果不改
  await call(e, 'POST', '/hooks/jobs', { id, status: 'fail' }, 'h');
  assert.equal((await (await call(e, 'GET', `/api/jobs/${id}`, undefined, 'rd')).json()).status, 'pass');
  const lst = await (await call(e, 'GET', '/api/jobs?status=pass', undefined, 'rd')).json();
  assert.equal(lst.length, 1);
  assert.equal(lst[0].result, undefined);   // 列表不帶大欄位
});

test('權限與格式', async () => {
  const e = env();
  assert.equal((await call(e, 'POST', '/api/jobs', spec, 'rd')).status, 401);
  assert.equal((await call(e, 'GET', '/api/queue/jobs', undefined, 'bad')).status, 401);
  assert.equal((await call(e, 'POST', '/hooks/jobs', { id: 'x', status: 'pass' }, 't')).status, 401);
  for (const bad of [{ ...spec, cmd: '' }, { ...spec, cores: 0 }, { ...spec, branch: undefined }, { ...spec, prio: 'vip' }, { ...spec, actor: '' }, { ...spec, whole: 1 }, { ...spec, group: 'bad group!' }, { ...spec, group: 123 }])
    assert.equal((await call(e, 'POST', '/api/jobs', bad)).status, 400, JSON.stringify(bad));
});

test('whole 透傳給排隊器領單', async () => {
  const e = env();
  const r = await call(e, 'POST', '/api/jobs', { ...spec, whole: true });
  assert.equal(r.status, 201);
  const q = await (await call(e, 'GET', '/api/queue/jobs', undefined, 'h')).json();
  assert.equal(q.jobs[0].spec.whole, true);
});

test('group 透傳給排隊器領單', async () => {
  const e = env();
  const r = await call(e, 'POST', '/api/jobs', { ...spec, group: 'alpha-1' });
  assert.equal(r.status, 201);
  const q = await (await call(e, 'GET', '/api/queue/jobs', undefined, 'h')).json();
  assert.equal(q.jobs[0].spec.group, 'alpha-1');
  const { id } = await r.json();
  const j = await (await call(e, 'GET', `/api/jobs/${id}`, undefined, 'rd')).json();
  assert.equal(j.group, 'alpha-1');
  console.log('BOARD_GROUP_TEST group_e2e=1');
});

const insertJob = async (e, id, createdSec, status = 'fail') => {
  await e.DB.prepare("INSERT INTO test_jobs(id,branch,commit_sha,spec,actor,status,created_at) VALUES(?,?,?,?,?,?,?)")
    .bind(id, 'dev/x', 'abc1234', JSON.stringify({ cmd: 'x', cores: 1, est_s: 1 }), 'dev-1', status, createdSec).run();
};
const pageAllJobs = async (e, qs) => {
  const out = []; let before = null, pages = 0;
  for (;;) {
    const p = '/api/jobs?' + qs + (before == null ? '' : `&before=${encodeURIComponent(before)}`);
    const d = await (await call(e, 'GET', p, undefined, 'rd')).json();
    out.push(...d.jobs); pages++;
    if (d.next_before == null) break;
    before = d.next_before;
    assert.ok(pages < 20, '翻頁不能無限迴圈');
  }
  return { rows: out, pages };
};

test('翻頁：跨頁、到底、剛好整頁、before+since 同時、毫秒換算', async () => {
  const e = env();
  for (let i = 0; i < 6; i++) await insertJob(e, `Jsec${1000 + i}`, 1000 + i);
  const { rows, pages } = await pageAllJobs(e, 'status=fail&limit=2&since=999500');
  assert.deepEqual(rows.map(x => x.id), ['Jsec1005', 'Jsec1004', 'Jsec1003', 'Jsec1002', 'Jsec1001', 'Jsec1000']);
  assert.equal(pages, 3);
  // 剛好整頁：2 筆 limit=2，最後一頁到底 next_before=null（pageAllJobs 已驗證會停）
  const e2 = env();
  await insertJob(e2, 'Ja', 2000); await insertJob(e2, 'Jb', 2001);
  const exact = await pageAllJobs(e2, 'status=fail&limit=2&since=0');
  assert.deepEqual(exact.rows.map(x => x.id), ['Jb', 'Ja']);
  assert.equal(exact.pages, 1);
  // before+since 同時（毫秒）：[1002s, 1005s) → 1004,1003,1002
  const win = await (await call(e, 'GET', '/api/jobs?status=fail&since=1002000&before=1005000&limit=200', undefined, 'rd')).json();
  assert.deepEqual(win.jobs.map(x => x.id), ['Jsec1004', 'Jsec1003', 'Jsec1002']);
  assert.equal(win.next_before, null);
});

test('翻頁：同一秒多張單切到頁界不漏不重', async () => {
  const e = env();
  for (let i = 0; i < 5; i++) await insertJob(e, `Jtie${i}`, 3000);
  const { rows } = await pageAllJobs(e, 'status=fail&limit=2&since=0');
  assert.equal(rows.length, 5);
  assert.equal(new Set(rows.map(x => x.id)).size, 5);
});

test('fields=summary 不帶大欄位；舊呼叫仍回陣列原欄位', async () => {
  const e = env();
  await insertJob(e, 'Jsum1', 4000);
  const s = await (await call(e, 'GET', '/api/jobs?status=fail&fields=summary', undefined, 'rd')).json();
  assert.equal(s.jobs.length, 1);
  assert.equal(s.next_before, null);
  assert.equal('result' in s.jobs[0], false);
  assert.equal('spec' in s.jobs[0], false);
  assert.equal(s.jobs[0].commit_sha, 'abc1234');
  const old = await (await call(e, 'GET', '/api/jobs?status=fail', undefined, 'rd')).json();
  assert.ok(Array.isArray(old));
  assert.equal(old[0].id, 'Jsum1');
  assert.equal('cores' in old[0], true);   // 舊列表欄位照舊
});

test('逐項結果：hook 權杖送入、讀取權杖讀回、篩選與翻頁', async () => {
  const e = env();
  const body = { items: [
    { item: 'item_a', result_name: 'raw_a', dep_key: 'k1', branch: 'dev/x', commit_sha: 'abc1234', status: 'fail', source: 'bg_gate', created_at: 5000000 },
    { item: 'item_b', dep_key: '', branch: 'dev/x', commit_sha: 'abc1234', status: 'pass', source: 'bg_gate', created_at: 5001000 },
    { item: 'item_c', branch: 'dev/y', commit_sha: 'def5678', status: 'fail', source: 'selftest', job_id: 'Jx', created_at: 5002000 },
    { item: '', result_name: 'raw_only', status: 'fail', source: 'bg_gate', created_at: 5003000 },
  ] };
  assert.equal((await call(e, 'POST', '/api/item-results', body, 't')).status, 401);   // 寫入權杖不能代送，要 hook
  const r = await call(e, 'POST', '/api/item-results', body, 'h');
  assert.equal(r.status, 201);
  assert.equal((await r.json()).inserted, 4);
  assert.equal((await call(e, 'POST', '/api/item-results', { items: [{ status: 'pass', source: 'bg_gate' }] }, 'h')).status, 400);   // item 與 result_name 兩個都缺
  assert.equal((await call(e, 'POST', '/api/item-results', { items: [{ item: 'x', status: 'timeout', source: 'bg_gate' }] }, 'h')).status, 400);
  assert.equal((await call(e, 'POST', '/api/item-results', { items: [{ item: 'x', status: 'pass', source: 'bogus' }] }, 'h')).status, 400);
  const fails = await (await call(e, 'GET', '/api/item-results?status=fail&since=4000000', undefined, 'rd')).json();
  assert.deepEqual(fails.items.map(x => x.item), ['', 'item_c', 'item_a']);   // 缺工作名列 item 空、result_name 照留
  assert.equal(fails.items[0].result_name, 'raw_only');
  assert.equal(fails.items[2].result_name, 'raw_a');
  assert.equal(fails.items[1].dep_key, '');
  const bg = await (await call(e, 'GET', '/api/item-results?source=bg_gate&item=item_a', undefined, 'rd')).json();
  assert.deepEqual(bg.items.map(x => [x.item, x.dep_key, x.status]), [['item_a', 'k1', 'fail']]);
  // 翻頁讀滿：limit=2 跟 next_before 到底
  const seen = []; let before = null;
  for (;;) {
    const d = await (await call(e, 'GET', `/api/item-results?limit=2${before == null ? '' : `&before=${before}`}`, undefined, 'rd')).json();
    seen.push(...d.items.map(x => x.item));
    if (d.next_before == null) break;
    before = d.next_before;
  }
  assert.deepEqual(seen, ['', 'item_c', 'item_b', 'item_a']);
  assert.equal((await call(e, 'GET', '/api/item-results', undefined, 'bad')).status, 401);
});

test('accepted：排隊器已收就離開領單窗、include_accepted 補回、狀態不倒退、可取消', async () => {
  const e = env();
  const { id } = await (await call(e, 'POST', '/api/jobs', spec)).json();
  const { id: id2 } = await (await call(e, 'POST', '/api/jobs', spec)).json();
  // 排隊器收單後回 accepted：一般領單只回 queued（第二張），accepted 不再佔窗
  assert.equal((await call(e, 'POST', '/hooks/jobs', { id, status: 'accepted' }, 'h')).status, 200);
  assert.equal((await (await call(e, 'GET', `/api/jobs/${id}`, undefined, 'rd')).json()).status, 'accepted');
  const q = await (await call(e, 'GET', '/api/queue/jobs', undefined, 'h')).json();
  assert.deepEqual(q.jobs.map(x => x.id), [id2]);
  assert.deepEqual(q.jobs.map(x => x.status), ['queued']);
  // 啟動重收：include_accepted=1 補回 accepted（照 created_at 合併排序，status 欄位照實）
  const inc = await (await call(e, 'GET', '/api/queue/jobs?include_accepted=1', undefined, 'h')).json();
  assert.equal(inc.jobs.length, 2);
  assert.deepEqual(inc.jobs.map(x => x.id).sort(), [id, id2].sort());
  assert.deepEqual(inc.jobs.map(x => x.status).sort(), ['accepted', 'queued']);
  // GET /api/jobs?status=accepted 照實列得出
  const lst = await (await call(e, 'GET', '/api/jobs?status=accepted', undefined, 'rd')).json();
  assert.deepEqual(lst.map(x => x.id), [id]);
  // accepted 重送不改狀態；accepted→running 可以，running 後 accepted 回報不倒退
  assert.equal((await (await call(e, 'POST', '/hooks/jobs', { id, status: 'accepted' }, 'h')).json()).status, 'accepted');
  assert.equal((await call(e, 'POST', '/hooks/jobs', { id, status: 'running', ran_sha: 'abc1234' }, 'h')).status, 200);
  assert.equal((await (await call(e, 'GET', `/api/jobs/${id}`, undefined, 'rd')).json()).status, 'running');
  assert.equal((await (await call(e, 'POST', '/hooks/jobs', { id, status: 'accepted' }, 'h')).json()).status, 'running');
  assert.equal((await (await call(e, 'GET', `/api/jobs/${id}`, undefined, 'rd')).json()).status, 'running');
  // 不合法狀態仍擋
  assert.equal((await call(e, 'POST', '/hooks/jobs', { id: id2, status: 'bogus' }, 'h')).status, 400);
  // accepted 可以取消：先把第二張改成 accepted 再取消
  await call(e, 'POST', '/hooks/jobs', { id: id2, status: 'accepted' }, 'h');
  assert.equal((await call(e, 'POST', `/api/jobs/${id2}/cancel`, { actor: 'dev-1' })).status, 200);
  assert.equal((await (await call(e, 'GET', `/api/jobs/${id2}`, undefined, 'rd')).json()).status, 'cancelled');
  const rc = await (await call(e, 'POST', '/hooks/jobs', { id: id2, status: 'accepted' }, 'h')).json();
  assert.equal(rc.status, 'cancelled');
});

test('accepted 超過 50 張：include_accepted 照 next_accepted_after 翻頁，不漏不重', async () => {
  const e = env();
  for (let i = 0; i < 120; i++) await insertJob(e, `A${String(i).padStart(3, '0')}`, 1000 + Math.floor(i / 7), 'accepted');   // 同一秒多張，翻頁切在同秒也不漏
  await insertJob(e, 'Q1', 999, 'queued');
  const seen = []; let cur = null, pages = 0;
  for (;;) {
    const d = await (await call(e, 'GET', '/api/queue/jobs?include_accepted=1' + (cur ? `&accepted_after=${encodeURIComponent(cur)}` : ''), undefined, 'h')).json();
    seen.push(...d.jobs.filter(x => x.status === 'accepted').map(x => x.id)); pages++;
    assert.ok(d.jobs.some(x => x.id === 'Q1'));                    // queued 每頁照回（排隊器照 id 去重）
    if (d.next_accepted_after == null) break;
    cur = d.next_accepted_after;
  }
  assert.equal(pages, 3);
  assert.equal(seen.length, 120);
  assert.equal(new Set(seen).size, 120);
  // 沒帶 include_accepted：回應沒有 next_accepted_after、也不含 accepted
  const plain = await (await call(e, 'GET', '/api/queue/jobs', undefined, 'h')).json();
  assert.equal(plain.next_accepted_after, undefined);
  assert.deepEqual(plain.jobs.map(x => x.id), ['Q1']);
});

test('領單帶 cancelled_since：回窗內取消的單號與看板時間；沒帶就沒有這兩欄', async () => {
  const e = env();
  await insertJob(e, 'C1', 100, 'accepted');
  await insertJob(e, 'C2', 100, 'accepted');
  assert.equal((await call(e, 'POST', '/api/jobs/C1/cancel', { actor: 'dev-1' })).status, 200);
  const d = await (await call(e, 'GET', '/api/queue/jobs?cancelled_since=0', undefined, 'h')).json();
  assert.deepEqual(d.cancelled, ['C1']);
  assert.equal(typeof d.now, 'number');
  const later = await (await call(e, 'GET', `/api/queue/jobs?cancelled_since=${d.now + 10}`, undefined, 'h')).json();
  assert.deepEqual(later.cancelled, []);
  const plain = await (await call(e, 'GET', '/api/queue/jobs', undefined, 'h')).json();
  assert.equal(plain.cancelled, undefined);
  assert.equal(plain.now, undefined);
  const bad = await (await call(e, 'GET', '/api/queue/jobs?cancelled_since=abc', undefined, 'h')).json();
  assert.equal(bad.cancelled, undefined);
});

test('取消', async () => {
  const e = env();
  const { id } = await (await call(e, 'POST', '/api/jobs', spec)).json();
  assert.equal((await call(e, 'POST', `/api/jobs/${id}/cancel`, { actor: 'dev-1' })).status, 200);
  assert.equal((await (await call(e, 'GET', '/api/queue/jobs', undefined, 'h')).json()).jobs.length, 0);
  const r = await (await call(e, 'POST', '/hooks/jobs', { id, status: 'running' }, 'h')).json();
  assert.equal(r.status, 'cancelled');
  assert.equal((await call(e, 'POST', `/api/jobs/${id}/cancel`, { actor: 'dev-1' })).status, 409);
});
