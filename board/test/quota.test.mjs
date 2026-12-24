// 測試額度（TEST-QUOTA）：看板替每張卡加總用掉的開發機時間；預設只記不擋。
import test from 'node:test';
import assert from 'node:assert/strict';
import { handle } from '../src/worker.js';
import { jobCoreSeconds } from '../src/jobs.js';
import { fakeD1 } from './faked1.mjs';

const mkenv = (extra = {}) => ({ DB: fakeD1(), TOKEN: 't', READ_TOKEN: 'rd', HOOK_TOKEN: 'h', ...extra });
const call = (e, method, path, body, token = 't') =>
  handle(new Request('http://x' + path, { method, headers: { authorization: `Bearer ${token}` }, body: body ? JSON.stringify(body) : undefined }), e, {});
const job = { actor: 'dev-1', branch: 'dev/card-1', cmd: 'run', cores: 2, est_s: 60, group: 'CARD-1' };
async function card(e, id) {
  await call(e, 'POST', '/api/cards', { actor: 'oh', id, title: id });
  await call(e, 'POST', '/api/claim', { id, owner: 'w', owner_thread: 'th' });
}
// 送一張單並讓它跑完 secs 秒（extra 併進 result；withRunning=false 模擬沒拿到核、沒回報 running 就結束的 infra）
async function ran(e, spec, secs, status = 'pass', extra = {}, withRunning = true) {
  const r = await (await call(e, 'POST', '/api/jobs', spec)).json();
  if (withRunning) await call(e, 'POST', '/hooks/jobs', { id: r.id, status: 'running' }, 'h');
  await call(e, 'POST', '/hooks/jobs', { id: r.id, status, result: { exit_code: 0, ...(secs == null ? {} : { seconds: secs }), ...extra } }, 'h');
  return r;
}
const usage = async (e, id) => (await call(e, 'GET', `/api/usage?card=${id}`, undefined, 'rd')).json();

test('目的：一張卡送了三張單，看板加總出用掉的核心分鐘；超過額度時預設只記不擋、單照收', async () => {
  const e = mkenv(); await card(e, 'CARD-1');
  const r1 = await ran(e, job, 120);                       // 2 核 × 120 秒 = 4 核心分鐘
  assert.equal(r1.usage.card, 'CARD-1'); assert.equal(r1.usage.over, false);
  await ran(e, job, 150);                                  // 再 5 核心分鐘，共 9
  let u = await usage(e, 'CARD-1');
  assert.equal(u.used_core_min, 9); assert.equal(u.quota_core_min, 10); assert.equal(u.jobs, 2); assert.equal(u.over, false);
  const r3 = await call(e, 'POST', '/api/jobs', { ...job, est_s: 300 });      // 這張預估 2×300/60 = 10，9+10 > 10
  assert.equal(r3.status, 201);                            // 只記不擋：照收
  const b3 = await r3.json();
  assert.equal(b3.usage.over, true);
  const c = await (await call(e, 'GET', '/api/cards/CARD-1', undefined, 'rd')).json();
  assert.ok(c.events.some(x => /測試額度/.test(x.note) && /只記不擋/.test(x.note)));
  const day = await (await call(e, 'GET', '/api/usage', undefined, 'rd')).json();
  assert.equal(day.mode, 'record');
  assert.deepEqual(day.over, ['CARD-1']);
  assert.equal(day.groups[0].group, 'CARD-1');
  assert.equal(day.notes.filter(x => x.kind === 'over').length, 1);
});

test('enforce 模式（預設不開）：超過額度的新單拒收並講怎麼辦；加額之後收', async () => {
  const e = mkenv({ QUOTA_MODE: 'enforce', GRANT_ACTORS: 'opus-high' }); await card(e, 'CARD-1');
  await ran(e, job, 290);                                  // 9.7 核心分鐘
  const r = await call(e, 'POST', '/api/jobs', job);       // 再預估 2 核心分鐘就超過 10
  assert.equal(r.status, 409);
  assert.match((await r.json()).error, /額度用完，先讀 log/);
  assert.equal((await call(e, 'POST', '/api/usage/grant', { card: 'CARD-1', core_min: 20, actor: 'dev-1', reason: '想多跑' })).status, 403);
  assert.equal((await call(e, 'POST', '/api/usage/grant', { card: 'CARD-1', core_min: 20, actor: 'opus-high' })).status, 400);   // 沒寫理由
  assert.equal((await call(e, 'POST', '/api/usage/grant', { card: 'CARD-1', core_min: 20, actor: 'opus-high', reason: '確定性重現讀不出來，再一場' })).status, 200);
  assert.equal((await call(e, 'POST', '/api/jobs', job)).status, 201);
  const u = await usage(e, 'CARD-1');
  assert.equal(u.quota_core_min, 30); assert.equal(u.grants.length, 1);
});

test('輪次與沒對到卡的單不計入任何卡；工具卡額度 60；群組沒給時照分支對卡', async () => {
  const e = mkenv(); await card(e, 'CARD-1'); await card(e, 'TOOL-X');
  const r = await ran(e, { ...job, branch: 'main', group: 'ROUND-HEAVY', prio: 'background' }, 6000);
  assert.equal(r.usage.card, null);
  assert.equal((await usage(e, 'CARD-1')).used_core_min, 0);
  assert.equal((await usage(e, 'TOOL-X')).quota_core_min, 60);
  const r2 = await ran(e, { ...job, group: undefined }, 60);      // 沒帶群組：分支 dev/card-1 就是 CARD-1 的分支
  assert.equal(r2.usage.card, 'CARD-1');
  assert.equal((await usage(e, 'CARD-1')).used_core_min, 2);
  const day = await (await call(e, 'GET', '/api/usage', undefined, 'rd')).json();
  assert.equal(day.total_core_min, 202); assert.equal(day.card_core_min, 2);
});

test('沒量到不算 0：跑完卻沒有秒數也沒有起訖時間的單，用預估秒數頂著算並標出來', async () => {
  assert.deepEqual(jobCoreSeconds({ status: 'pass', cores: 2, est: 300, secs: null, started_at: null, finished_at: null }, 1000), [600, 0, false]);
  assert.deepEqual(jobCoreSeconds({ status: 'infra', cores: 1, est: 60, secs: 0, started_at: 5, finished_at: 9 }, 1000), [0, 0, true]);
  assert.deepEqual(jobCoreSeconds({ status: 'queued', cores: 4, est: 60 }, 1000), [0, 240, true]);
  assert.deepEqual(jobCoreSeconds({ status: 'running', cores: 2, est: 60, started_at: 900 }, 1000), [200, 0, true]);
  assert.deepEqual(jobCoreSeconds({ status: 'cancelled', cores: 2, est: 60 }, 1000), [0, 0, true]);
});

test('TOOL-QUOTA-NO-LEASE-FREE：沒拿到核的 infra 算 0，拿到核才 infra 照租約秒數算，舊單沒新欄位照舊算', async () => {
  assert.deepEqual(jobCoreSeconds({ status: 'infra', cores: 2, est: 300, secs: 600, leased_secs: 0, started_at: 100, finished_at: 700 }, 1000), [0, 0, true]);
  assert.deepEqual(jobCoreSeconds({ status: 'infra', cores: 2, est: 60, secs: 999, leased_secs: 120, started_at: 100, finished_at: 1099 }, 1000), [240, 0, true]);
  const e = mkenv(); await card(e, 'CARD-1');
  await ran(e, { ...job, cores: 1 }, null, 'infra', { leased_seconds: 0 }, false);   // 等核逾時判 infra、一次都沒拿到核
  let u = await usage(e, 'CARD-1');
  assert.equal(u.used_core_min, 0); assert.equal(u.unmeasured_jobs, 0);
  console.log(`QUOTA_TEST case=no_lease used=${u.used_core_min}`);
  await ran(e, job, 999, 'infra', { leased_seconds: 120 });                          // 拿到核 120 秒才 infra（2 核 → 4 核心分鐘，不照 seconds 999）
  u = await usage(e, 'CARD-1');
  assert.equal(u.used_core_min, 4); assert.equal(u.unmeasured_jobs, 0);
  console.log(`QUOTA_TEST case=leased_infra used=${u.used_core_min}`);
  const e2 = mkenv(); await card(e2, 'CARD-1');
  await ran(e2, job, 120, 'infra');                                                  // 舊單：result 沒有 leased_seconds，照 seconds 算
  const u2 = await usage(e2, 'CARD-1');
  const legacy = jobCoreSeconds({ status: 'infra', cores: 2, est: 60, secs: 120, started_at: 100, finished_at: 220 }, 1000);
  const withLeased = jobCoreSeconds({ status: 'infra', cores: 2, est: 60, secs: 120, leased_secs: 120, started_at: 100, finished_at: 220 }, 1000);
  const same = u2.used_core_min === 4 && JSON.stringify(legacy) === JSON.stringify(withLeased);
  assert.equal(u2.used_core_min, 4); assert.equal(same, true);
  console.log(`QUOTA_TEST case=legacy same=${same ? 1 : 0}`);
});

test('urgent 只給名單上的人：預設只記；enforce 拒收；沒設名單不檢查', async () => {
  const e = mkenv({ URGENT_ACTORS: 'coordinator,opus-high' });
  const r = await call(e, 'POST', '/api/jobs', { ...job, prio: 'urgent' });
  assert.equal(r.status, 201);
  assert.match((await r.json()).prio_note, /urgent 只給/);
  assert.equal((await (await call(e, 'GET', '/api/usage', undefined, 'rd')).json()).notes.filter(x => x.kind === 'urgent').length, 1);
  assert.equal((await (await call(e, 'POST', '/api/jobs', { ...job, prio: 'urgent', actor: 'opus-high' })).json()).prio_note, undefined);
  const e2 = mkenv({ URGENT_ACTORS: 'coordinator', QUOTA_MODE: 'enforce' });
  assert.equal((await call(e2, 'POST', '/api/jobs', { ...job, prio: 'urgent' })).status, 403);
  assert.equal((await call(mkenv(), 'POST', '/api/jobs', { ...job, prio: 'urgent' })).status, 201);
});

test('QUOTA_MODE=off：回應不帶 usage，行為跟以前一樣', async () => {
  const e = mkenv({ QUOTA_MODE: 'off' }); await card(e, 'CARD-1');
  const b = await (await call(e, 'POST', '/api/jobs', job)).json();
  assert.deepEqual(Object.keys(b).sort(), ['id', 'status']);
});
