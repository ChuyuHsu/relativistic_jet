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
  for (const bad of [{ ...spec, cmd: '' }, { ...spec, cores: 0 }, { ...spec, branch: undefined }, { ...spec, prio: 'vip' }, { ...spec, actor: '' }])
    assert.equal((await call(e, 'POST', '/api/jobs', bad)).status, 400, JSON.stringify(bad));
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

test('排隊器的 HOOK_TOKEN 能讀單（看跑到一半的單有沒有被取消）', async () => {
  const e = env();
  const { id } = await (await call(e, 'POST', '/api/jobs', spec)).json();
  await call(e, 'POST', '/hooks/jobs', { id, status: 'running' }, 'h');
  assert.equal((await call(e, 'POST', `/api/jobs/${id}/cancel`, { actor: 'dev-1' })).status, 200);   // 開跑後取消
  const r = await call(e, 'GET', `/api/jobs/${id}`, undefined, 'h');
  assert.equal(r.status, 200);
  assert.equal((await r.json()).status, 'cancelled');
  assert.equal((await call(e, 'GET', '/api/jobs?status=running', undefined, 'h')).status, 200);
  assert.equal((await call(e, 'GET', `/api/jobs/${id}`, undefined, 'bad')).status, 401);
});

test('HOOK_TOKEN 只給讀：送單、取消照舊被拒', async () => {
  const e = env();
  assert.equal((await call(e, 'POST', '/api/jobs', spec, 'h')).status, 401);
  const { id } = await (await call(e, 'POST', '/api/jobs', spec)).json();
  assert.equal((await call(e, 'POST', `/api/jobs/${id}/cancel`, { actor: 'x' }, 'h')).status, 401);
  assert.equal((await call(e, 'GET', `/api/jobs/${id}`, undefined, 'rd')).status, 200);    // 一般讀權杖照常
});
