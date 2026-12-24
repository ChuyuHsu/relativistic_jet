import test from 'node:test';
import assert from 'node:assert/strict';
import { handle } from '../src/worker.js';
import { flush, stuckCheck } from '../src/queue.js';
import { fakeD1 } from './faked1.mjs';

const mkenv = (extra = {}) => ({ DB: fakeD1(), TOKEN: 't', HOOK_TOKEN: 'h', ...extra });
const call = (e, method, path, body, token = 't') =>
  handle(new Request('http://x' + path, { method, headers: { authorization: `Bearer ${token}` }, body: body ? JSON.stringify(method === 'GET' ? body : { actor: 'tester', ...body }) : undefined }), e, {});
const hook = (e, events, token = 'h') => call(e, 'POST', '/hooks/queue', { events }, token);
const act = (e, id, a, body = {}) => call(e, 'POST', `/api/cards/${id}/${a}`, body);
const getCard = async (e, id) => (await call(e, 'GET', `/api/cards/${id}`)).json();
const withFetch = async (fn, impl) => { const real = globalThis.fetch; globalThis.fetch = impl; try { return await fn(); } finally { globalThis.fetch = real; } };
const SHA = 'abc1234'.padEnd(40, '0'), SHA2 = 'bcd2345'.padEnd(40, '0');   // 排隊器只認完整 hash
// 領卡（領卡人 w）
async function claim(e, id, thread = 'dev-' + id, extra = {}) {
  await call(e, 'POST', '/api/cards', { id, title: id, ...extra });
  return (await call(e, 'POST', '/api/claim', { id, owner: 'w', owner_thread: thread })).json();
}
// 領卡→送審→放行（審查者 rev）
async function approved(e, id, thread, extra) {
  await claim(e, id, thread, extra); await act(e, id, 'submit', { commit: SHA, actor: 'w' });
  return act(e, id, 'approve', { commit: SHA, actor: 'rev' });
}
const br = id => `dev/${id.toLowerCase()}`;
const ev = (e, id, o) => hook(e, [{ id: ++ev.n, branch: br(id), card: id, ...o }]);
ev.n = 0;
// 放棄（放棄防呆）：帶原因進待查，再由排隊器回報查驗通過
const drop = async (e, id) => { const r = await call(e, 'PATCH', `/api/cards/${id}`, { status: 'dropped', discard_reason: '測試用：這張卡本身不再需要' }); if ((await getCard(e, id)).stage === 'dropping') await ev(e, id, { kind: 'drop_checked', unmerged: false, covered: true }); return r; };
const stageOf = async (e, id) => (await getCard(e, id)).stage;

test('hook 與拉清單要權杖', async () => {
  assert.equal((await hook(mkenv(), [], 'bad')).status, 401);
});

test('主線：開卡→領→送審→放行→自測綠→合併；審查者不能是領卡人', async () => {
  const e = mkenv(); await call(e, 'POST', '/api/cards', { id: 'c1', title: 'c1' });
  assert.equal(await stageOf(e, 'c1'), 'new');
  await call(e, 'POST', '/api/claim', { id: 'c1', owner: 'w', owner_thread: 'a' });
  assert.equal(await stageOf(e, 'c1'), 'developing');
  assert.equal((await act(e, 'c1', 'submit', { commit: 'zzz' })).status, 400);
  await act(e, 'c1', 'submit', { commit: SHA });
  assert.equal(await stageOf(e, 'c1'), 'reviewing');
  assert.equal((await act(e, 'c1', 'approve', { commit: SHA, actor: 'w' })).status, 409);       // 放行的人不能是領卡的人
  assert.equal((await act(e, 'c1', 'approve', { commit: 'fffffff', actor: 'rev' })).status, 409);   // 版本必須等於送審的
  const a = await (await act(e, 'c1', 'approve', { commit: SHA + 'deadbeef', actor: 'rev' })).json();   // 前綴比對
  assert.deepEqual([a.stage, a.approved_by], ['selftesting', 'rev']);
  await ev(e, 'c1', { kind: 'tested_green', approved_sha: SHA });
  assert.equal(await stageOf(e, 'c1'), 'batching');
  await ev(e, 'c1', { kind: 'merged', approved_sha: SHA });
  assert.equal(await stageOf(e, 'c1'), 'merged');
});

test('表外動作一律 409 並回現在的 stage；同一動作重送結果一樣', async () => {
  const e = mkenv(); await claim(e, 'c1');
  for (const a of ['approve', 'revoke', 'retest']) {
    const r = await act(e, 'c1', a, { commit: SHA, actor: 'rev' });
    assert.deepEqual([r.status, (await r.json()).stage], [409, 'developing'], a);
  }
  assert.equal((await act(e, 'c1', 'reject', { reason: 'x' })).status, 409);   // 還沒送審
  await act(e, 'c1', 'submit', { commit: SHA });
  assert.equal((await act(e, 'c1', 'submit', { commit: SHA })).status, 200);   // 同版本重送
  assert.equal((await act(e, 'c1', 'revoke')).status, 200);                    // 審查中撤回＝沒事
  await act(e, 'c1', 'approve', { commit: SHA, actor: 'rev' });
  assert.equal((await act(e, 'c1', 'approve', { commit: SHA, actor: 'rev' })).status, 200);   // 重複放行
  await act(e, 'c1', 'reject', { reason: '少測試', actor: 'rev' });
  assert.equal((await act(e, 'c1', 'reject', { reason: '少測試', actor: 'rev' })).status, 200);
  assert.equal((await act(e, 'c1', 'reject', { reason: '別的原因' })).status, 409);
  // 不存在的卡
  assert.equal((await act(e, 'zzz', 'submit', { commit: SHA })).status, 404);
});

test('審查退回：原因存卡片、通知開發者、放行清掉；改好再送審；被審查退回不能重測', async () => {
  const e = mkenv({ ROUTINE_ID: 'i', ROUTINE_KEY: 'k', WAKE_BATCH_S: 0 }); await approved(e, 'c1', 'dev1');
  await ev(e, 'c1', { kind: 'tested_green', approved_sha: SHA });
  const r = await (await act(e, 'c1', 'reject', { reason: '少測試', actor: 'rev' })).json();   // 批測中也能退回
  assert.deepEqual([r.stage, r.rejected.source, r.rejected.reason, r.approved_commit], ['rejected', 'review', '少測試', null]);
  assert.equal((await act(e, 'c1', 'retest', { actor: 'rev' })).status, 409);
  assert.equal((await act(e, 'c1', 'submit', { commit: SHA })).status, 409);                    // 版本沒變不能再送審
  const texts = []; await withFetch(() => flush(e), async (u, init) => { texts.push(JSON.parse(init.body).text); return new Response('{}'); });
  assert.match(texts.join(), /dev1[\s\S]*審查退回[\s\S]*少測試/);
  await act(e, 'c1', 'submit', { commit: SHA2 });
  assert.deepEqual([await stageOf(e, 'c1'), (await getCard(e, 'c1')).rejected_reason], ['reviewing', null]);
});

test('撤回放行回審查中（保留送審版本）；放行後又送審新版本回審查中並清放行與結果', async () => {
  const e = mkenv(); await approved(e, 'c1');
  await ev(e, 'c1', { kind: 'tested_green', approved_sha: SHA });
  await act(e, 'c1', 'revoke');
  let c = await getCard(e, 'c1');
  assert.deepEqual([c.stage, c.submitted_commit, c.approved_commit, c.result], ['reviewing', SHA, null, null]);
  await act(e, 'c1', 'approve', { commit: SHA, actor: 'rev' });
  await act(e, 'c1', 'submit', { commit: SHA2 });
  c = await getCard(e, 'c1');
  assert.deepEqual([c.stage, c.submitted_commit, c.approved_commit], ['reviewing', SHA2, null]);
});

test('selftest_started／batch_started 更新 phase', async () => {
  const e = mkenv(); await approved(e, 'c1');
  await ev(e, 'c1', { kind: 'selftest_started', approved_sha: SHA, retest: 0, to: 'selftesting' });
  assert.equal((await getCard(e, 'c1')).phase, 'selftesting');
  await ev(e, 'c1', { kind: 'batch_started', approved_sha: SHA, retest: 0 });
  assert.equal((await getCard(e, 'c1')).phase, 'batching');
});

test('紅項的失敗原因 summary 保留在卡上、過長截斷', async () => {
  const e = mkenv(); await approved(e, 'c1');
  await ev(e, 'c1', { kind: 'tested_red', approved_sha: SHA, retest: 0, detail: '紅', failed_items: [{ item_id: 'unit', status: 'fail', summary: 'FAIL unit: 斷言\n  at a.py:1' }, { item_id: 'big', status: 'fail', summary: 'x'.repeat(5000) }] });
  const c = await getCard(e, 'c1');
  assert.equal(c.rejected.failed_items[0].summary, 'FAIL unit: 斷言\n  at a.py:1');
  assert.equal(c.rejected.failed_items[1].summary.length, 1200);
});

test('retest force：看板卡在自測中（沒收到退回）時，force 可強制重測；沒帶 force 仍 409', async () => {
  const e = mkenv(); await approved(e, 'c1');
  assert.equal((await act(e, 'c1', 'retest', { actor: 'rev' })).status, 409);           // 自測中、沒 force：不行
  const r = await (await act(e, 'c1', 'retest', { actor: 'rev', force: true })).json();
  assert.deepEqual([r.stage, r.retest, r.approved_commit], ['selftesting', 1, SHA]);     // 放行保留、計數加一
});

test('排隊器退回→重測：放行保留、retest 加一、清結果，回自測中；只有排隊器退回的能重測', async () => {
  const e = mkenv(); await approved(e, 'c1');
  await ev(e, 'c1', { kind: 'tested_red', approved_sha: SHA, retest: 0, detail: '紅', failed_items: [{ item_id: 'unit', status: 'fail' }] });
  const c = await getCard(e, 'c1');
  assert.deepEqual([c.stage, c.rejected.source, c.rejected.failed_items[0].item_id], ['rejected', 'queue', 'unit']);
  const r = await (await act(e, 'c1', 'retest', { actor: 'rev' })).json();
  assert.deepEqual([r.stage, r.retest, r.approved_commit, r.result], ['selftesting', 1, SHA, null]);
  assert.equal((await act(e, 'c1', 'retest')).status, 409);                       // 已不是退回
  // 舊的 retest=0 回報晚到：丟掉
  const stale = await (await ev(e, 'c1', { kind: 'tested_red', approved_sha: SHA, retest: 0 })).json();
  assert.equal(stale.stale, 1);
  assert.equal(await stageOf(e, 'c1'), 'selftesting');
  await ev(e, 'c1', { kind: 'tested_green', approved_sha: SHA, retest: 1 });
  assert.equal(await stageOf(e, 'c1'), 'batching');
});

test('過期回報不算數：放行版本不符、沒放行、已放棄的卡的事件都丟掉（回 200，不改卡）', async () => {
  const e = mkenv(); await claim(e, 'c1'); await claim(e, 'c2'); await approved(e, 'c3');
  assert.equal((await (await ev(e, 'c1', { kind: 'tested_red' })).json()).stale, 1);   // 沒放行
  assert.equal((await ev(e, 'c3', { kind: 'tested_red', approved_sha: 'fffffff' })).status, 200);
  assert.equal(await stageOf(e, 'c3'), 'selftesting');                                    // 舊放行版本晚到的退回不算
  await drop(e, 'c2');
  assert.equal((await (await ev(e, 'c2', { kind: 'tested_red' })).json()).stale, 1);
  assert.equal(await stageOf(e, 'c2'), 'dropped');
  const dup = await (await hook(e, [{ id: 777, kind: 'tested_green', branch: br('c3'), approved_sha: SHA }, { id: 777, kind: 'tested_red', branch: br('c3'), approved_sha: SHA }])).json();
  assert.deepEqual([dup.applied, dup.duplicate], [1, 1]);                                 // 以事件編號去重
});

test('內容變了（superseded）：清送審放行結果，回開發中，通知開發者要重新送審', async () => {
  const e = mkenv({ ROUTINE_ID: 'i', ROUTINE_KEY: 'k', WAKE_BATCH_S: 0 }); await approved(e, 'c1', 'dev1');
  await ev(e, 'c1', { kind: 'tested_green', approved_sha: SHA });
  await ev(e, 'c1', { kind: 'superseded', approved_sha: SHA, detail: '新版本' });
  const c = await getCard(e, 'c1');
  assert.deepEqual([c.stage, c.submitted_commit, c.approved_commit, c.result], ['developing', null, null, null]);
  const texts = []; await withFetch(() => flush(e), async (u, init) => { texts.push(JSON.parse(init.body).text); return new Response('{}'); });
  assert.match(texts[0], /dev1[\s\S]*要重新送審/);
});

test('重新接到最新主線、內容沒變：排隊器回 pending，放行保留，退回回到自測中', async () => {
  const e = mkenv(); await approved(e, 'c1');
  await ev(e, 'c1', { kind: 'conflict', approved_sha: SHA, detail: '撞檔 x' });
  assert.equal(await stageOf(e, 'c1'), 'rejected');
  await ev(e, 'c1', { kind: 'pushed', approved_sha: SHA, commit: 'eeeeeee' });
  const c = await getCard(e, 'c1');
  assert.deepEqual([c.stage, c.approved_commit], ['selftesting', SHA]);
});

test('暫停（halted）：stage 仍是退回但標 halted，通知管理者；撞檔也是退回；重測可用', async () => {
  const e = mkenv({ ADMIN_THREADS: 'boss', ROUTINE_ID: 'i', ROUTINE_KEY: 'k', WAKE_BATCH_S: 0 }); await approved(e, 'c1', 'dev1'); await approved(e, 'c2', 'dev2');
  await ev(e, 'c1', { kind: 'halted', approved_sha: SHA, detail: '批測紅兩次', failed_items: [{ item_id: 'u' }] });
  await ev(e, 'c2', { kind: 'conflict', approved_sha: SHA, detail: '撞檔 x' });
  const c1 = await getCard(e, 'c1'), c2 = await getCard(e, 'c2');
  assert.deepEqual([c1.stage, c1.rejected.halted, c1.rejected.reason, c1.rejected.failed_items[0].item_id], ['rejected', true, '批測紅兩次', 'u']);
  assert.deepEqual([c2.stage, c2.rejected.halted], ['rejected', false]);
  const texts = []; await withFetch(() => flush(e), async (u, init) => { texts.push(JSON.parse(init.body).text); return new Response('{}'); });
  assert.ok(texts.some(t => t.includes('boss') && t.includes('暫停')));      // 暫停通知管理者
  assert.ok(texts.some(t => t.includes('dev2') && t.includes('撞檔')));      // 撞檔通知開發者
  assert.ok(!texts.some(t => t.includes('dev1')));
  assert.equal((await (await act(e, 'c1', 'retest')).json()).stage, 'selftesting');
});

test('父卡擋住、排隊器自己出問題：通知管理者，卡片不動', async () => {
  const e = mkenv({ ADMIN_THREADS: 'boss', ROUTINE_ID: 'i', ROUTINE_KEY: 'k', WAKE_BATCH_S: 0 }); await approved(e, 'c1', 'dev1');
  await ev(e, 'c1', { kind: 'parent_blocked', approved_sha: SHA });
  await hook(e, [{ id: 900, kind: 'queue_error', branch: null, detail: '磁碟滿' }]);
  assert.equal(await stageOf(e, 'c1'), 'selftesting');
  const texts = []; await withFetch(() => flush(e), async (u, init) => { texts.push(JSON.parse(init.body).text); return new Response('{}'); });
  assert.equal(texts.length, 1);
  assert.match(texts[0], /boss[\s\S]*父卡[\s\S]*磁碟滿/);
});

test('合併是結局：任何動作都 409（含放棄、還卡、送審）', async () => {
  const e = mkenv(); await approved(e, 'c1');
  await ev(e, 'c1', { kind: 'merged', approved_sha: SHA });
  for (const a of ['submit', 'reject', 'approve', 'revoke', 'retest']) assert.equal((await act(e, 'c1', a, { commit: SHA, reason: 'x' })).status, 409, a);
  assert.equal((await call(e, 'PATCH', '/api/cards/c1', { status: 'dropped' })).status, 409);
  assert.equal((await call(e, 'PATCH', '/api/cards/c1', { status: 'open' })).status, 409);
});

test('還卡：審查中、退回可以；自測／批測中不行（要先撤回放行）；清送審放行結果、分支保留', async () => {
  const e = mkenv(); await approved(e, 'c1');
  assert.equal((await call(e, 'PATCH', '/api/cards/c1', { status: 'open' })).status, 409);
  await act(e, 'c1', 'revoke');
  const o = await (await call(e, 'PATCH', '/api/cards/c1', { status: 'open' })).json();
  assert.deepEqual([o.stage, o.owner, o.submitted_commit, o.branch], ['new', null, null, 'dev/c1']);
});

test('?stage= 過濾；送審叫醒審查串（攢批依串合成）', async () => {
  const e = mkenv({ REVIEW_THREADS: 'rv1, rv2', ROUTINE_ID: 'i', ROUTINE_KEY: 'k', WAKE_BATCH_S: 0 });
  await claim(e, 'c1'); await claim(e, 'c2'); await act(e, 'c1', 'submit', { commit: SHA }); await act(e, 'c2', 'submit', { commit: SHA2 });
  assert.deepEqual((await (await call(e, 'GET', '/api/cards?stage=reviewing')).json()).map(c => c.id).sort(), ['c1', 'c2']);
  assert.equal((await (await call(e, 'GET', '/api/cards?stage=developing,merged')).json()).length, 0);
  const texts = []; await withFetch(() => flush(e), async (u, init) => { texts.push(JSON.parse(init.body).text); return new Response('{}'); });
  assert.equal(texts.length, 2);   // rv1、rv2 各一則（各含兩張卡）
  assert.match(texts.find(t => t.includes('rv1')), /c1[\s\S]*送審待審[\s\S]*c2/);
});

test('排隊器拉清單：已領、未合併、未放棄；帶父卡分支（父卡合併後省略）、放行版本、retest', async () => {
  const e = mkenv({ READ_TOKEN: 'rd' });
  await approved(e, 'P'); await claim(e, 'K', 'a', { parent: 'P' });
  await act(e, 'K', 'submit', { commit: SHA }); await act(e, 'K', 'approve', { commit: SHA, actor: 'rev' });
  await call(e, 'POST', '/api/cards', { id: 'O', title: 'o' });                                  // 未領：不在
  await claim(e, 'D'); await drop(e, 'D');           // 放棄：不在
  await approved(e, 'M'); await ev(e, 'M', { kind: 'merged', approved_sha: SHA });              // 已合併：不在
  await claim(e, 'N');                                                                          // 開發中（沒放行）：在，但不帶 approved_sha
  assert.equal((await call(e, 'GET', '/api/queue/desired', undefined, 'bad')).status, 401);
  assert.equal((await call(e, 'GET', '/api/queue/desired', undefined, 't')).status, 200);       // 寫入權杖也能讀（只讀端點）
  const a = await (await call(e, 'GET', '/api/queue/desired', undefined, 'h')).json();
  assert.deepEqual(a, [{ branch: 'dev/p', approved_sha: SHA, priority: 100, retest: 0 }, { branch: 'dev/k', parent: 'dev/p', approved_sha: SHA, priority: 100, retest: 0 }, { branch: 'dev/n', priority: 100, retest: 0 }]);
  assert.deepEqual(await (await call(e, 'GET', '/api/queue/desired', undefined, 'rd')).json(), a);
  await ev(e, 'P', { kind: 'merged', approved_sha: SHA });                                      // 父卡合併後子卡的 parent 省略
  assert.equal((await (await call(e, 'GET', '/api/queue/desired', undefined, 'h')).json()).find(x => x.branch === 'dev/k').parent, undefined);
});

test('拉清單出錯回非 200，不回空清單', async () => {
  const e = mkenv(); e.DB = { prepare() { throw new Error('db down'); } };
  assert.equal((await call(e, 'GET', '/api/queue/desired', undefined, 'h')).status, 500);
});

test('結果帶紅項、提交、to：存在卡片上，/tests 回存下來的最新結果；approved／revoked 事件不蓋結果', async () => {
  const e = mkenv(); await approved(e, 'c1');
  await ev(e, 'c1', { kind: 'queued', approved_sha: SHA, commit: 'deadbeef', from: 'selftest_green', to: 'batching' });
  await ev(e, 'c1', { kind: 'approved', approved_sha: SHA });
  const t = await (await call(e, 'GET', '/api/cards/c1/tests')).json();
  assert.deepEqual([t.phase, t.result.kind, t.result.commit, t.approved_commit], ['batching', 'queued', 'deadbeef', SHA]);
  assert.equal((await call(e, 'GET', '/api/cards/zzz/tests')).status, 404);
});

test('叫醒：沒設定靜默略過；沒滿批次不送；依負責串各一則；失敗保留；已送不重送；每小時上限', async () => {
  const e = mkenv(); await approved(e, 'c1', 'thread-a'); await approved(e, 'c2', 'thread-b');
  await ev(e, 'c1', { kind: 'tested_red', approved_sha: SHA, detail: '紅項 x' }); await ev(e, 'c2', { kind: 'conflict', approved_sha: SHA });
  assert.deepEqual(await flush(e), { skipped: 'not configured' });
  Object.assign(e, { ROUTINE_ID: 'routine-x', ROUTINE_KEY: 'k', WAKE_BATCH_S: 300 });
  assert.deepEqual(await flush(e), { waiting: true });
  e.WAKE_BATCH_S = 0;
  assert.equal((await withFetch(() => flush(e), async () => new Response('', { status: 500 }))).sent, 0);
  const calls = [];
  assert.equal((await withFetch(() => flush(e), async (u, init) => { calls.push({ u, init, b: JSON.parse(init.body) }); return new Response('{}'); })).sent, 2);
  assert.equal(calls[0].u, 'https://api.anthropic.com/v1/claude_code/routines/routine-x/fire');
  assert.equal(calls[0].init.headers['anthropic-beta'], 'experimental-cc-routine-2026-04-01');
  assert.match(calls.map(c => c.b.text).join('\n'), /thread-a[\s\S]*c1[\s\S]*dev\/c1[\s\S]*自測紅[\s\S]*紅項 x/);
  assert.equal((await withFetch(() => flush(e), async () => new Response('{}'))).sent ?? 0, 0);
  const e2 = mkenv({ ROUTINE_ID: 'i', ROUTINE_KEY: 'k', WAKE_BATCH_S: 0, WAKE_MAX_PER_HOUR: 1 });
  await approved(e2, 'c1', 'a'); await approved(e2, 'c2', 'b');
  await ev(e2, 'c1', { kind: 'rejected', approved_sha: SHA }); await ev(e2, 'c2', { kind: 'rejected', approved_sha: SHA });
  let n = 0; await withFetch(() => flush(e2), async () => { n++; return new Response('{}'); });
  assert.equal(n, 1);
});

test('合併不叫醒', async () => {
  const e = mkenv({ ROUTINE_ID: 'i', ROUTINE_KEY: 'k', WAKE_BATCH_S: 0 }); await approved(e, 'c1', 'a');
  await ev(e, 'c1', { kind: 'merged', approved_sha: SHA });
  assert.equal((await e.DB.prepare('SELECT count(*) AS n FROM outbox').first()).n, 0);
});

test('卡住提醒：開發中、審查中、退回超過時數才通知管理串，同一次卡住只提醒一次；自測中不算', async () => {
  const e = mkenv({ ADMIN_THREADS: 'boss', STUCK_HOURS: 6 });
  await claim(e, 'c1'); await claim(e, 'c2'); await act(e, 'c2', 'submit', { commit: SHA }); await approved(e, 'c3');
  assert.deepEqual(await stuckCheck(e), { notified: 0 });
  await e.DB.prepare('UPDATE cards SET updated_at=updated_at-7*3600').run();
  await act(e, 'c3', 'reject', { reason: 'x', actor: 'rev' }); await e.DB.prepare('UPDATE cards SET updated_at=updated_at-7*3600').run();   // c3 退回
  assert.deepEqual(await stuckCheck(e), { notified: 3 });      // c1 開發中、c2 審查中、c3 退回
  assert.deepEqual(await stuckCheck(e), { notified: 0 });
  assert.deepEqual(await stuckCheck(mkenv()), { skipped: true });
});

test('設父卡：可改可清空且放行保留；拒絕自己、不存在、已放棄、循環', async () => {
  const e = mkenv(); await approved(e, 'A'); await claim(e, 'B', 'b', { parent: 'A' }); await claim(e, 'C');
  const patch = (id, parent) => call(e, 'PATCH', `/api/cards/${id}`, { parent });
  assert.equal((await patch('A', 'A')).status, 409);          // 自己
  assert.equal((await patch('A', 'zzz')).status, 409);        // 不存在
  assert.equal((await patch('A', 'B')).status, 409);          // 循環：B 的父卡是 A
  await claim(e, 'D'); await drop(e, 'D');
  assert.equal((await patch('C', 'D')).status, 409);          // 已放棄
  assert.equal((await call(e, 'POST', '/api/cards', { id: 'E', title: 'e', parent: 'D' })).status, 409);
  assert.equal((await patch('B', 'C')).status, 200);          // 改成別張卡
  assert.equal((await getCard(e, 'B')).parent, 'C');
  const r = await (await patch('A', null)).json();            // 清空；放行保留
  assert.deepEqual([r.parent, r.stage, r.approved_commit], [null, 'selftesting', SHA]);
  assert.equal((await getCard(e, 'B')).parent, 'C');
});

test('對照文檔第 6 節「自己的事」補測：審查中改審新版本、還卡三種來源、批測紅、沒輪到不變、結局後拒絕', async () => {
  const e = mkenv();
  await claim(e, 'c1'); await act(e, 'c1', 'submit', { commit: SHA }); await act(e, 'c1', 'submit', { commit: SHA2 });
  const c = await getCard(e, 'c1');
  assert.deepEqual([c.stage, c.submitted_commit], ['reviewing', SHA2]);                    // 審查中：改審新版本
  await act(e, 'c1', 'approve', { commit: SHA2, actor: 'rev' });
  await ev(e, 'c1', { kind: 'tested_green', approved_sha: SHA2 });
  await ev(e, 'c1', { kind: 'deferred', approved_sha: SHA2, detail: '這批沒輪到' });          // 沒輪到、同批別人紅：不變
  assert.equal(await stageOf(e, 'c1'), 'batching');
  await ev(e, 'c1', { kind: 'rejected', approved_sha: SHA2, detail: '批測是它紅', failed_items: [{ item_id: 'x' }] });
  const r = await getCard(e, 'c1');
  assert.deepEqual([r.stage, r.rejected.source], ['rejected', 'queue']);                    // 批測找出是它紅
  assert.equal((await call(e, 'PATCH', '/api/cards/c1', { status: 'open' })).status, 200);   // 退回也能還卡
  await claim(e, 'c2'); assert.equal((await call(e, 'PATCH', '/api/cards/c2', { status: 'open' })).status, 200);   // 開發中還卡
  await claim(e, 'c3'); await drop(e, 'c3');
  for (const a of ['submit', 'approve', 'reject', 'revoke', 'retest']) assert.equal((await act(e, 'c3', a, { commit: SHA, reason: 'x' })).status, 409, a);   // 放棄後任何動作拒絕
});

test('對照文檔第 6 節「父卡的事」：等父卡、父卡進 main、父卡被還卡、父卡被放棄', async () => {
  const e = mkenv({ ADMIN_THREADS: 'boss', ROUTINE_ID: 'i', ROUTINE_KEY: 'k', WAKE_BATCH_S: 0 });
  await claim(e, 'P'); await approved(e, 'K', 'kt', { parent: 'P' });
  let k = await getCard(e, 'K');
  assert.deepEqual([k.stage, k.parent, k.parent_stage, k.waiting_parent], ['selftesting', 'P', 'developing', true]);   // 父卡還沒放行：子卡放行後停在自測中等，且看得到在等父卡
  const d = await (await call(e, 'GET', '/api/queue/desired', undefined, 'h')).json();
  assert.equal(d.find(x => x.branch === 'dev/k').parent, 'dev/p');                                                    // 排隊器靠 parent 排順序
  await call(e, 'PATCH', '/api/cards/P', { status: 'open' });                                                         // 父卡被還卡：子卡照樣等，不動
  k = await getCard(e, 'K');
  assert.deepEqual([k.stage, k.parent_stage, k.waiting_parent, k.approved_commit], ['selftesting', 'new', true, SHA]);
  await call(e, 'POST', '/api/claim', { id: 'P', owner: 'w2', owner_thread: 'pt' });
  await act(e, 'P', 'submit', { commit: SHA }); await act(e, 'P', 'approve', { commit: SHA, actor: 'rev' });
  await ev(e, 'P', { kind: 'merged', approved_sha: SHA });                                                            // 父卡進 main：子卡變普通卡，放行有效
  k = await getCard(e, 'K');
  assert.deepEqual([k.stage, k.waiting_parent, k.approved_commit], ['selftesting', false, SHA]);
  // 父卡被放棄：子卡被擋住，通知管理者改父卡
  await claim(e, 'Q'); await claim(e, 'R', 'rt', { parent: 'Q' });
  await drop(e, 'Q');
  const r = await getCard(e, 'R');
  assert.deepEqual([r.parent_stage, r.parent_blocked], ['dropped', true]);
  const texts = []; await withFetch(() => flush(e), async (u, init) => { texts.push(JSON.parse(init.body).text); return new Response('{}'); });
  assert.match(texts.join('\n'), /boss[\s\S]*R[\s\S]*父卡 Q 被放棄/);
});

const raw = (e, method, path, body) => handle(new Request('http://x' + path, { method, headers: { authorization: 'Bearer t' }, body: JSON.stringify(body) }), e, {});

test('審計①：父卡不在清單上（沒領、已釋放、已放棄）→ desired 帶 parent 與 parent_status；已合併省略', async () => {
  const e = mkenv();
  await call(e, 'POST', '/api/cards', { id: 'P', title: 'P' });
  await claim(e, 'K', 'tk', { parent: 'P' });
  const get = async () => (await (await call(e, 'GET', '/api/queue/desired', undefined, 'h')).json()).find(x => x.branch === br('K'));
  assert.deepEqual([(await get()).parent, (await get()).parent_status], [br('P'), 'open']);   // 父卡沒領過
  await call(e, 'POST', '/api/claim', { id: 'P', owner: 'p', owner_thread: 'tp' });
  assert.equal((await get()).parent_status, undefined);                                        // 父卡在清單上：只有 parent
  await call(e, 'PATCH', '/api/cards/P', { status: 'open' });
  assert.equal((await get()).parent_status, 'open');                                           // 已釋放
  await drop(e, 'P');
  assert.equal((await get()).parent_status, 'dropped');
  await e.DB.prepare("UPDATE cards SET phase='merged' WHERE id='P'").run();
  assert.equal((await get()).parent, undefined);                                               // 已合併：省略
});

test('審計②：merged 事件一律接受（不看放行版本與重測計數）', async () => {
  const e = mkenv(); await approved(e, 'c1');
  const r = await (await ev(e, 'c1', { kind: 'merged', approved_sha: 'fffffff', retest: 9 })).json();
  assert.equal(r.applied, 1); assert.equal(await stageOf(e, 'c1'), 'merged');
});

test('稽核：merged 的 commit 不等放行版本 → 另記告警事件（不擋合入）', async () => {
  const e = mkenv({ ADMIN_THREADS: 'admin-1' }); await approved(e, 'c1');        // 放行版本＝SHA
  const r = await (await ev(e, 'c1', { kind: 'merged', commit: SHA2, approved_sha: SHA })).json();
  assert.equal(r.applied, 1); assert.equal(await stageOf(e, 'c1'), 'merged');    // 照常接受，不擋
  const notes = (await e.DB.prepare("SELECT note FROM events WHERE card_id='c1' AND note LIKE '稽核告警%'").all()).results;
  assert.equal(notes.length, 1);
  assert.match(notes[0].note, /不是放行版本/);
  const box = (await e.DB.prepare("SELECT owner_thread,kind FROM outbox WHERE kind='queue_error' AND card_id='c1'").all()).results;
  assert.equal(box.length, 1); assert.equal(box[0].owner_thread, 'admin-1');     // 通知管理者看得到
});

test('稽核：merged 的 commit 等於放行版本 → 沒有告警', async () => {
  const e = mkenv({ ADMIN_THREADS: 'admin-1' }); await approved(e, 'c1');
  await ev(e, 'c1', { kind: 'merged', commit: SHA, approved_sha: SHA });
  assert.equal((await e.DB.prepare("SELECT count(*) n FROM events WHERE note LIKE '稽核告警%'").first()).n, 0);
  assert.equal((await e.DB.prepare("SELECT count(*) n FROM outbox WHERE kind='queue_error'").first()).n, 0);
});

test('審計③：併發送審／放行，輸家 409，放行版本永遠等於送審版本', async () => {
  const e = mkenv(); await claim(e, 'c1'); await act(e, 'c1', 'submit', { commit: SHA, actor: 'w' });
  const [a, b] = await Promise.all([act(e, 'c1', 'approve', { commit: SHA, actor: 'rev' }), act(e, 'c1', 'submit', { commit: SHA2, actor: 'w' })]);
  const c = await getCard(e, 'c1');
  if (c.approved_commit) assert.equal(c.approved_commit, c.submitted_commit);
  assert.ok([a.status, b.status].includes(200));
  // 讀到舊狀態後卡被別人改掉：寫入落空回 409
  await claim(e, 'c2'); await act(e, 'c2', 'submit', { commit: SHA, actor: 'w' });
  const real = e.DB.prepare.bind(e.DB);
  await real("UPDATE cards SET submitted_commit='eeeeeee' WHERE id='c2'").run();   // 模擬輸掉競態：讀完之後版本被換
  const r = await act(e, 'c2', 'approve', { commit: SHA, actor: 'rev' });
  assert.equal(r.status, 409);
  assert.equal((await getCard(e, 'c2')).approved_commit, null);
});

test('審計④：actor 必填，空白或 unknown 回 400', async () => {
  const e = mkenv(); await claim(e, 'c1');
  for (const actor of [undefined, '', '  ', 'unknown', 'Unknown']) assert.equal((await raw(e, 'POST', '/api/cards/c1/submit', { commit: SHA, actor })).status, 400);
  assert.equal((await raw(e, 'POST', '/api/cards', { id: 'z', title: 'z' })).status, 400);
  assert.equal((await raw(e, 'PATCH', '/api/cards/c1', { title: 'x' })).status, 400);
  assert.equal((await raw(e, 'POST', '/api/cards/c1/submit', { commit: SHA, actor: 'w' })).status, 200);
});

test('審計⑤：攢批預設 120 秒', async () => {
  const e = mkenv({ ROUTINE_ID: 'r', ROUTINE_KEY: 'k' }); let n = 0;
  await claim(e, 'c1', 'tc'); await approved(e, 'c9', 'tc9');
  await ev(e, 'c9', { kind: 'tested_red' });
  await withFetch(async () => {
    await e.DB.prepare('UPDATE outbox SET at=at-100').run();
    assert.equal((await flush(e)).waiting, true);
    await e.DB.prepare('UPDATE outbox SET at=at-30').run();
    assert.notEqual((await flush(e)).waiting, true);
  }, async () => { n++; return new Response('{}', { status: 200 }); });
  assert.equal(n, 1);
});

test('審計⑥：去重鍵用完整事件編號字串（"12" 與 "123" 不互相吃）', async () => {
  const e = mkenv(); await approved(e, 'c1');
  const r = await (await hook(e, [{ id: 'q:12', kind: 'tested_green', branch: br('c1') }, { id: 'q:123', kind: 'tested_green', branch: br('c1') }, { id: 'q:12', kind: 'tested_green', branch: br('c1') }])).json();
  assert.deepEqual([r.applied, r.duplicate], [2, 1]);
});

test('審計⑦：父卡釋放不通知管理者，放棄才通知', async () => {
  const e = mkenv({ ADMIN_THREADS: 'adm' }); await claim(e, 'P', 'tp'); await claim(e, 'K', 'tk', { parent: 'P' });
  await call(e, 'PATCH', '/api/cards/P', { status: 'open' });
  assert.equal((await e.DB.prepare('SELECT * FROM outbox').all()).results.length, 0);
  await call(e, 'POST', '/api/claim', { id: 'P', owner: 'p', owner_thread: 'tp' });
  await drop(e, 'P');
  assert.equal((await e.DB.prepare("SELECT * FROM outbox WHERE kind='parent_blocked'").all()).results.length, 1);
});

test('審計 L4／L6：已合併、已放棄的卡不能再改欄位；匯入重複分支被略過', async () => {
  const e = mkenv(); await claim(e, 'c1'); await claim(e, 'c2');
  await drop(e, 'c1');
  assert.equal((await call(e, 'PATCH', '/api/cards/c1', { title: 'x' })).status, 409);
  await e.DB.prepare("UPDATE cards SET phase='merged' WHERE id='c2'").run();
  assert.equal((await call(e, 'PATCH', '/api/cards/c2', { priority: 1 })).status, 409);
  const r = await (await call(e, 'POST', '/api/import', { cards: [{ id: 'z', title: 'z', branch: br('c2') }] })).json();
  assert.equal(r.added, 0);
});

test('信箱：claim 每收件串一則、領了不重給、5 分鐘沒 ack 再給、ack 後不再給；不再主動 fire', async () => {
  const e = mkenv({ ADMIN_THREADS: 'adm', ROUTINE_ID: 'r', ROUTINE_KEY: 'k' });
  await approved(e, 'c1', 'th1'); await approved(e, 'c2', 'th1'); await approved(e, 'c3', 'th3');
  await ev(e, 'c1', { kind: 'tested_red', detail: 'x', approved_sha: SHA }); await ev(e, 'c2', { kind: 'conflict', approved_sha: SHA }); await ev(e, 'c3', { kind: 'halted' });
  let fired = 0;
  await withFetch(async () => { const { autoFlush } = await import('../src/queue.js'); await autoFlush(e); }, async () => { fired++; return new Response('{}'); });
  assert.equal(fired, 0);                                                         // 預設不打 routine fire
  assert.equal((await raw(e, 'POST', '/api/outbox/claim', {})).status, 400);        // actor 必填
  const a = await (await call(e, 'POST', '/api/outbox/claim', { actor: '傳令' })).json();
  const th1 = a.messages.find(m => m.to_thread === 'th1');
  assert.equal(th1.card_ids.length, 2); assert.match(th1.text, /c1[\s\S]*下一步[\s\S]*c2/);
  assert.ok(a.messages.some(m => m.to_thread === 'adm'));                           // halted 給管理者
  assert.equal((await (await call(e, 'POST', '/api/outbox/claim', { actor: '傳令' })).json()).messages.length, 0);   // 領了不重給
  await e.DB.prepare('UPDATE outbox SET claimed_at=claimed_at-400').run();           // 5 分鐘沒 ack：再給
  const b = await (await call(e, 'POST', '/api/outbox/claim', { actor: '傳令' })).json();
  assert.equal(b.messages.length, a.messages.length);
  const ack = await (await call(e, 'POST', '/api/outbox/ack', { actor: '傳令', ids: b.messages.flatMap(m => m.ids) })).json();
  assert.ok(ack.acked >= 3);
  await e.DB.prepare('UPDATE outbox SET claimed_at=claimed_at-400').run();
  assert.equal((await (await call(e, 'POST', '/api/outbox/claim', { actor: '傳令' })).json()).messages.length, 0);   // ack 後不再給
  assert.equal((await call(e, 'POST', '/api/outbox/claim', { actor: 'x' }, 'bad')).status, 401);
});

test('信箱：同一收件串同一張卡的舊通知被新的取代（只送最新一則，舊的直接標成已送）', async () => {
  const e = mkenv({ ADMIN_THREADS: 'adm' });
  await approved(e, 'c1', 'th1'); await approved(e, 'c2', 'th1');
  await ev(e, 'c1', { kind: 'conflict', approved_sha: SHA });
  await ev(e, 'c1', { kind: 'tested_red', detail: 'latest-c1', approved_sha: SHA });
  await ev(e, 'c2', { kind: 'conflict', approved_sha: SHA });
  const a = await (await call(e, 'POST', '/api/outbox/claim', { actor: '傳令' })).json();
  assert.equal(a.messages.length, 1);                                      // 同一收件串合成一則
  assert.deepEqual([...a.messages[0].card_ids].sort(), ['c1', 'c2']);
  assert.equal(a.messages[0].ids.length, 2);                               // c1 兩則只剩最新一則
  assert.match(a.messages[0].text, /latest-c1/);
  assert.equal((await e.DB.prepare('SELECT count(*) AS n FROM outbox WHERE sent_at IS NOT NULL').first()).n, 1);   // 被取代的那則直接標成已送
});

test('信箱限額：min_gap_s 同收件串攢批、max_messages 分輪、release 放回去不丟', async () => {
  const e = mkenv({ ADMIN_THREADS: 'adm' });
  await approved(e, 'c1', 'th1'); await approved(e, 'c2', 'th2'); await approved(e, 'c3', 'th3');
  for (const c of ['c1', 'c2', 'c3']) await ev(e, c, { kind: 'conflict', approved_sha: SHA });
  const cl = b => call(e, 'POST', '/api/outbox/claim', { actor: '傳令', ...b }).then(r => r.json());
  const a = await cl({ max_messages: 2 });
  assert.equal(a.messages.length, 2);                                            // 一次最多 2 個收件串
  const left = await cl({});
  assert.equal(left.messages.length, 1);                                         // 沒輪到的立刻能領，不用等 5 分鐘
  // 發送失敗（被限額）：release 放回去
  const rel = await (await call(e, 'POST', '/api/outbox/release', { actor: '傳令', ids: left.messages.flatMap(m => m.ids) })).json();
  assert.equal(rel.released, left.messages[0].ids.length);
  assert.equal((await cl({})).messages.length, 1);                               // 馬上又領得到
  // ack 前兩個後，同一收件串的新通知在 min_gap_s 內不給（攢到下一輪）
  await call(e, 'POST', '/api/outbox/ack', { actor: '傳令', ids: a.messages.flatMap(m => m.ids) });
  const first = a.messages[0].to_thread;
  const card = { th1: 'c1', th2: 'c2', th3: 'c3' }[first];
  await ev(e, card, { kind: 'tested_red', detail: 'y', approved_sha: SHA });
  const gap = await cl({ min_gap_s: 600 });
  assert.ok(!gap.messages.some(m => m.to_thread === first));                     // 剛發過，先攢著
  const later = await cl({});
  assert.ok(later.messages.some(m => m.to_thread === first));   // 沒帶 min_gap_s 就給（攢的東西沒丟）
  // hold_s：release 後 hold 秒內不再給
  const r2 = await cl({});
  assert.equal(r2.messages.length, 0);
});

test('信箱 pending：HOOK／READ／TOKEN 都能查，不改狀態；領走後變 0', async () => {
  const e = mkenv({ READ_TOKEN: 'rd' }); await approved(e, 'c1', 'th1'); await ev(e, 'c1', { kind: 'tested_red', approved_sha: SHA });
  const g = tk => call(e, 'GET', '/api/outbox/pending', undefined, tk);
  assert.equal((await g('bad')).status, 401);
  for (const tk of ['h', 'rd', 't']) { const r = await (await g(tk)).json(); assert.deepEqual([r.pending, r.latest_id > 0], [1, true]); }
  assert.equal((await (await g('h')).json()).pending, 1);                         // 查詢不改狀態
  assert.equal((await call(e, 'POST', '/api/outbox/pending', {}, 'h')).status, 405);
  await call(e, 'POST', '/api/outbox/claim', { actor: '傳令' });
  assert.deepEqual(await (await g('h')).json(), { pending: 0, latest_id: 0 });
});

test('信箱 signal：不用權杖、只回 pending 與 latest_id（不含內容）、領走後歸 0、只准 GET', async () => {
  const e = mkenv({ READ_TOKEN: 'rd' }); await approved(e, 'c1', 'th1'); await ev(e, 'c1', { kind: 'tested_red', detail: '祕密內容', approved_sha: SHA });
  const g = () => call(e, 'GET', '/api/outbox/signal');
  const res = await g();
  assert.equal(res.status, 200);
  const txt = await res.text();
  const r = JSON.parse(txt);
  assert.deepEqual(Object.keys(r).sort(), ['latest_id', 'pending']);
  assert.deepEqual([r.pending, r.latest_id > 0], [1, true]);
  assert.ok(!txt.includes('祕密') && !txt.includes('th1') && !txt.includes('c1'));
  assert.match(res.headers.get('cache-control') || '', /max-age=\d+/);
  assert.equal((await call(e, 'POST', '/api/outbox/signal', {})).status, 405);
  // 5 秒內再來：不查資料庫（領走了也還是回舊值）；過了 5 秒才重查
  const real = Date.now; let t0 = real();
  try {
    Date.now = () => t0;
    const e2 = mkenv(); await approved(e2, 'c1', 'th1'); await ev(e2, 'c1', { kind: 'tested_red', approved_sha: SHA });
    let reads = 0; const prep = e2.DB.prepare.bind(e2.DB);
    e2.DB.prepare = q => { if (/FROM outbox/.test(q)) reads++; return prep(q); };
    const g2 = () => call(e2, 'GET', '/api/outbox/signal').then(r => r.json());
    assert.equal((await g2()).pending, 1); assert.equal(reads, 1);
    await call(e2, 'POST', '/api/outbox/claim', { actor: '傳令' }); reads = 0;
    Date.now = () => t0 + 4000;
    assert.equal((await g2()).pending, 1); assert.equal(reads, 0);        // 快取內：不碰 DB
    Date.now = () => t0 + 5100;
    assert.equal((await g2()).pending, 0); assert.equal(reads, 1);        // 過期：重查
  } finally { Date.now = real; }
});

test('放棄防呆：沒送審直接放棄；送審過要帶 superseded_by 或 discard_reason，否則 400；放棄待查不算已放棄', async () => {
  const e = mkenv({ ADMIN_THREADS: 'adm' });
  await claim(e, 'n1');                                                                    // 領了沒送審：也要先查（舊分支補的卡、領了的卡都一樣）
  assert.equal((await call(e, 'PATCH', '/api/cards/n1', { status: 'dropped' })).status, 400);
  assert.equal((await (await call(e, 'PATCH', '/api/cards/n1', { status: 'dropped', discard_reason: '開錯：卡號寫錯，本身不再需要' })).json()).stage, 'dropping');
  // 例外：建卡人（actor 相同）在卡還是 new、10 分鐘內放棄 → 直接放棄；別人、或超過 10 分鐘都要查
  await call(e, 'POST', '/api/cards', { id: 'x1', title: 'x1', actor: 'maker' });
  assert.equal((await call(e, 'PATCH', '/api/cards/x1', { status: 'dropped', actor: 'other' })).status, 400);
  await call(e, 'POST', '/api/cards', { id: 'x2', title: 'x2', actor: 'maker' }); await e.DB.prepare("UPDATE cards SET created_at=created_at-700 WHERE id='x2'").run();
  assert.equal((await call(e, 'PATCH', '/api/cards/x2', { status: 'dropped', actor: 'maker' })).status, 400);
  assert.equal((await (await call(e, 'PATCH', '/api/cards/x1', { status: 'dropped', actor: 'maker' })).json()).stage, 'dropped');
  // 沒人領、branch 欄空的卡：進待查，用 dev/<卡號小寫> 當分支名送查；待查中不能被領走
  await call(e, 'POST', '/api/cards', { id: 'Old-1', title: 'old', actor: 'maker' }); await e.DB.prepare("UPDATE cards SET created_at=created_at-700 WHERE id='Old-1'").run();
  await call(e, 'PATCH', '/api/cards/Old-1', { status: 'dropped', discard_reason: '舊的：已被新版本整個取代' });
  const dc = (await (await call(e, 'GET', '/api/queue/desired?with=drop_checks', undefined, 'h')).json()).drop_checks.find(x => x.card === 'Old-1');
  assert.equal(dc.branch, 'dev/old-1');
  assert.equal((await call(e, 'POST', '/api/claim', { id: 'Old-1', owner: 'z' })).status, 409);
  assert.equal((await (await ev(e, 'Old-1', { kind: 'drop_checked', unmerged: false, covered: true, dropping_at: dc.dropping_at })).json()).applied, 1);   // 分支不存在：自然放行
  assert.equal(await stageOf(e, 'Old-1'), 'dropped');
  await claim(e, 'c1', 'th1'); await act(e, 'c1', 'submit', { commit: SHA });
  const r = await call(e, 'PATCH', '/api/cards/c1', { status: 'dropped' });
  assert.equal(r.status, 400); assert.match((await r.json()).error, /superseded_by|discard_reason/);
  assert.equal((await call(e, 'PATCH', '/api/cards/c1', { status: 'dropped', discard_reason: '  ' })).status, 400);
  assert.equal((await call(e, 'PATCH', '/api/cards/c1', { status: 'dropped', superseded_by: 'nope' })).status, 409);
  assert.equal((await call(e, 'PATCH', '/api/cards/c1', { status: 'dropped', superseded_by: 'c1' })).status, 409);
  await claim(e, 'c2', 'th2');
  const d = await (await call(e, 'PATCH', '/api/cards/c1', { status: 'dropped', superseded_by: 'c2' })).json();
  assert.equal(d.stage, 'dropping'); assert.equal(d.dropped.superseded_by, 'c2'); assert.notEqual(d.status, 'dropped');
  assert.equal((await act(e, 'c1', 'submit', { commit: SHA2 })).status, 409);               // 待查中不能動
  const list = await (await call(e, 'GET', '/api/queue/desired', undefined, 'h')).json();
  assert.ok(!list.some(x => x.branch === br('c1')));                                         // 不再被測或合
  const v2 = await (await call(e, 'GET', '/api/queue/desired?with=drop_checks', undefined, 'h')).json();
  assert.deepEqual(v2.drop_checks.filter(x => x.card === 'c1').map(({ dropping_at, ...r }) => r), [{ card: 'c1', branch: br('c1'), superseded_by_branch: br('c2') }]);
  assert.ok(v2.cards.some(x => x.branch === br('c2')));
});

test('放棄防呆：drop_checked——covered 才放棄，否則回原階段並通知；只帶 discard_reason 一律放棄，有漏的通知總指揮', async () => {
  const e = mkenv({ ADMIN_THREADS: 'adm' });
  await claim(e, 'k', 'thk', { parent: 'c1' }).catch(() => {});
  await claim(e, 'c1', 'th1'); await claim(e, 'c2', 'th2'); await act(e, 'c1', 'submit', { commit: SHA });
  await call(e, 'PATCH', '/api/cards/c1', { status: 'dropped', superseded_by: 'c2' });
  const bad = await (await ev(e, 'c1', { kind: 'drop_checked', unmerged: true, covered: false, missing_count: 2, missing_files: ['a.gd', 'b.gd'] })).json();
  assert.equal(bad.applied, 1);
  const c1 = await getCard(e, 'c1');
  assert.notEqual(c1.stage, 'dropped'); assert.equal(c1.stage, 'reviewing'); assert.equal(c1.dropped, null);   // 回到原階段
  const box = (await e.DB.prepare("SELECT * FROM outbox WHERE kind='drop_rejected'").all()).results;
  assert.ok(box.some(b => b.owner_thread === 'th1') && box.some(b => b.owner_thread === 'adm') && /a\.gd、b\.gd/.test(box[0].detail));
  await call(e, 'PATCH', '/api/cards/c1', { status: 'dropped', superseded_by: 'c2' });
  await ev(e, 'c1', { kind: 'drop_checked', unmerged: true, covered: true });
  const ok = await getCard(e, 'c1'); assert.equal(ok.stage, 'waiting_parent'); assert.equal(ok.dropped.unmerged, true);   // 接手卡 c2 還沒進 main
  // 過期／重複的查驗結果不動卡
  assert.equal((await (await ev(e, 'c1', { kind: 'drop_checked', unmerged: true, covered: false })).json()).stale, 1);
  assert.equal((await getCard(e, 'c1')).stage, 'waiting_parent');
  // 接手卡已放棄：等待父卡的卡可以改放棄（不回 409），換接手卡或沿用原因
  await call(e, 'PATCH', '/api/cards/c2', { status: 'dropped', discard_reason: '方向作廢：定案已撤掉這項功能' });
  await ev(e, 'c2', { kind: 'drop_checked', unmerged: false, covered: true });
  assert.equal(await stageOf(e, 'c2'), 'dropped');
  const dead = await call(e, 'PATCH', '/api/cards/c1', { status: 'dropped' });
  assert.notEqual(dead.status, 409);
  assert.equal((await getCard(e, 'c1')).stage, 'dropping');
  // 只帶 discard_reason：一律放棄；有漏的通知總指揮
  await claim(e, 'd1', 'thd'); await act(e, 'd1', 'submit', { commit: SHA });
  await call(e, 'PATCH', '/api/cards/d1', { status: 'dropped', discard_reason: '方向作廢：定案已撤掉這項功能' });
  await ev(e, 'd1', { kind: 'drop_checked', unmerged: true, covered: false, missing_count: 3, missing_files: ['x'] });
  assert.equal(await stageOf(e, 'd1'), 'dropped');
  assert.equal((await e.DB.prepare("SELECT * FROM outbox WHERE kind='drop_discarded'").all()).results.length, 1);
  // 沒漏：不通知
  await claim(e, 'd2', 'thd2'); await act(e, 'd2', 'submit', { commit: SHA });
  await call(e, 'PATCH', '/api/cards/d2', { status: 'dropped', discard_reason: '測試用：這張卡本身不再需要' });
  await ev(e, 'd2', { kind: 'drop_checked', unmerged: false, covered: true });
  assert.equal((await e.DB.prepare("SELECT * FROM outbox WHERE kind='drop_discarded'").all()).results.length, 1);
});

test('放棄防呆補強：待查中擋改欄位；晚到的上一輪查驗結果不套到這一輪', async () => {
  const e = mkenv({ ADMIN_THREADS: 'adm' });
  await claim(e, 'c1', 'th1'); await claim(e, 'c2', 'th2'); await claim(e, 'c3', 'th3'); await act(e, 'c1', 'submit', { commit: SHA });
  await call(e, 'PATCH', '/api/cards/c1', { status: 'dropped', superseded_by: 'c2' });
  for (const b of [{ priority: 1 }, { title: 'x' }, { parent: 'c3' }]) assert.equal((await call(e, 'PATCH', '/api/cards/c1', b)).status, 409);
  assert.equal((await call(e, 'PATCH', '/api/cards/c1', { status: 'dropped', superseded_by: 'c2' })).status, 200);   // 重送放棄請求不算錯
  const first = (await (await call(e, 'GET', '/api/queue/desired?with=drop_checks', undefined, 'h')).json()).drop_checks[0];
  await ev(e, 'c1', { kind: 'drop_checked', unmerged: true, covered: false, dropping_at: first.dropping_at });   // 第一輪被駁回
  assert.equal(await stageOf(e, 'c1'), 'reviewing');
  await call(e, 'PATCH', '/api/cards/c1', { status: 'dropped', superseded_by: 'c3' });                            // 第二輪改別張接手
  const late = await (await ev(e, 'c1', { kind: 'drop_checked', unmerged: false, covered: true, dropping_at: first.dropping_at - 1 })).json();   // 上一輪晚到
  assert.equal(late.stale, 1); assert.equal(await stageOf(e, 'c1'), 'dropping');
  const late2 = await (await ev(e, 'c1', { kind: 'drop_checked', unmerged: false, covered: true, target: br('c2') })).json();   // 沒帶 dropping_at 但 target 不是現在的接手卡
  assert.equal(late2.stale, 1); assert.equal(await stageOf(e, 'c1'), 'dropping');
  const cur = (await (await call(e, 'GET', '/api/queue/desired?with=drop_checks', undefined, 'h')).json()).drop_checks[0];
  await ev(e, 'c1', { kind: 'drop_checked', unmerged: true, covered: true, target: br('c3'), dropping_at: cur.dropping_at });
  assert.equal(await stageOf(e, 'c1'), 'waiting_parent');   // 接手卡 c3 還沒進 main：等待父卡，不算放棄
});

test('放棄防呆：接手分支還不存在時 target 是 main，仍算對得上這一輪', async () => {
  const e = mkenv(); await claim(e, 'c1', 'th1'); await call(e, 'POST', '/api/cards', { id: 'c9', title: 'c9' });
  await call(e, 'PATCH', '/api/cards/c1', { status: 'dropped', superseded_by: 'c9' });
  const r = await (await ev(e, 'c1', { kind: 'drop_checked', unmerged: false, covered: true, target: 'main' })).json();
  assert.equal(r.applied, 1); assert.equal(await stageOf(e, 'c1'), 'waiting_parent');
});

test('desired 唯讀：TOKEN 也能讀，壞權杖 401', async () => {
  const e = mkenv({ READ_TOKEN: 'rd' });
  for (const tk of ['t', 'h', 'rd']) assert.equal((await call(e, 'GET', '/api/queue/desired', undefined, tk)).status, 200);
  assert.equal((await call(e, 'GET', '/api/queue/desired', undefined, 'bad')).status, 401);
});

test('放棄查驗事件的處理結果記進 hook_log（過期與收下都留原文）', async () => {
  const e = mkenv(); await claim(e, 'c1', 'th1'); await act(e, 'c1', 'submit', { commit: SHA });
  await ev(e, 'c1', { kind: 'drop_checked', unmerged: false, covered: true });   // 不在待查：過期
  await call(e, 'PATCH', '/api/cards/c1', { status: 'dropped', discard_reason: '測試用：這張卡本身不再需要' });
  await ev(e, 'c1', { kind: 'drop_checked', unmerged: false, covered: true });
  const rows = (await e.DB.prepare('SELECT outcome FROM hook_log ORDER BY n').all()).results.map(r => r.outcome);
  assert.match(rows[0], /過期/); assert.equal(rows[1], '收下');
});

test('hook 一批 50 筆：D1 往返只有個位數、同批多事件依序生效、整批重送不重複', async () => {
  const e = mkenv({ ADMIN_THREADS: 'adm' });
  for (let i = 0; i < 50; i++) await approved(e, `b${i}`, `th${i}`);
  // 計 D1 往返：prepare 出來的 run／all／first 各算一次，batch 算一次
  let trips = 0; const real = e.DB;
  e.DB = { prepare: sql => { const st = real.prepare(sql); const w = { bind: (...a) => { st.bind(...a); return w; }, _run: () => st._run(), run: () => { trips++; return st.run(); }, all: () => { trips++; return st.all(); }, first: () => { trips++; return st.first(); } }; return w; }, batch: l => { trips++; return real.batch(l.map(x => x)); } };
  const events = [];
  for (let i = 0; i < 50; i++) events.push({ id: `bt:${i}:1`, branch: br(`b${i}`), kind: 'tested_red', approved_sha: SHA, commit: SHA, detail: 'x', failed_items: [{ item_id: 'f' + i }] }, { id: `bt:${i}:2`, branch: br(`b${i}`), kind: 'rejected', approved_sha: SHA, commit: SHA });
  const r = await (await hook(e, events)).json();
  assert.deepEqual([r.applied, r.processed, r.remaining], [100, 100, 0]);
  assert.ok(trips <= 10, `D1 往返 ${trips} 次`);
  const c = await getCard(e, 'b7');
  assert.equal(c.stage, 'rejected'); assert.equal(c.rejected.failed_items[0].item_id, 'f7');   // 同批後面的事件沒帶紅項，沿用前面的
  const again = await (await hook(e, events)).json();
  assert.deepEqual([again.applied, again.duplicate], [0, 100]);                                  // 整批重送：全部判重複，不重複寫
  assert.equal((await e.DB.prepare("SELECT count(*) n FROM outbox WHERE card_id='b7' AND kind='tested_red'").first()).n, 1);
  const over = await (await hook(e, Array.from({ length: 205 }, (_, i) => ({ id: `ov:${i}`, kind: 'queue_error' })))).json();
  assert.deepEqual([over.processed, over.remaining], [200, 5]);                                  // 超過 200 筆回報還剩幾筆讓對方續傳
});

test('hook 併發：同一批事件同時送兩次，通知與紀錄只寫一份，後到的判重複', async () => {
  const e = mkenv({ ADMIN_THREADS: 'adm' });
  await approved(e, 'p1', 'th1'); await approved(e, 'p2', 'th2');
  const events = [{ id: 'cc:1', branch: br('p1'), kind: 'tested_red', approved_sha: SHA, commit: SHA }, { id: 'cc:2', branch: br('p2'), kind: 'conflict', approved_sha: SHA, commit: SHA }];
  const [a, b] = await Promise.all([hook(e, events).then(r => r.json()), hook(e, events).then(r => r.json())]);
  assert.equal(a.applied + b.applied, 2); assert.equal(a.duplicate + b.duplicate, 2);
  assert.equal((await e.DB.prepare("SELECT count(*) n FROM outbox WHERE kind IN ('tested_red','conflict')").first()).n, 2);
  assert.equal((await e.DB.prepare("SELECT count(*) n FROM events WHERE note LIKE 'tested_red%'").first()).n, 1);
});

test('放棄查驗：送出前卡被人取消放棄，結果不覆蓋、不發通知', async () => {
  const e = mkenv({ ADMIN_THREADS: 'adm' }); await claim(e, 'c1', 'th1'); await claim(e, 'k', 'thk', { parent: 'c1' });
  await act(e, 'c1', 'submit', { commit: SHA });
  await call(e, 'PATCH', '/api/cards/c1', { status: 'dropped', discard_reason: '測試用：這張卡本身不再需要' });
  const real = e.DB.batch.bind(e.DB);
  e.DB.batch = async l => { await e.DB.prepare("UPDATE cards SET dropping_at=NULL,discard_reason=NULL WHERE id='c1'").run(); return real(l); };   // 預載之後、送出之前，有人把放棄取消了
  await ev(e, 'c1', { kind: 'drop_checked', unmerged: false, covered: true });
  assert.notEqual(await stageOf(e, 'c1'), 'dropped');
  assert.equal((await e.DB.prepare("SELECT count(*) n FROM outbox WHERE kind='parent_blocked'").first()).n, 0);
});

test('放棄待查中再放棄一次：換原因或接手卡會覆蓋並開新一輪；內容一樣當重送；缺欄位的查驗結果不放行', async () => {
  const e = mkenv(); await claim(e, 'c1', 'th1'); await claim(e, 'c2', 'th2'); await act(e, 'c1', 'submit', { commit: SHA });
  const d1 = await (await call(e, 'PATCH', '/api/cards/c1', { status: 'dropped', superseded_by: 'c2' })).json();
  const same = await (await call(e, 'PATCH', '/api/cards/c1', { status: 'dropped', superseded_by: 'c2' })).json();
  assert.equal(same.dropping_at, d1.dropping_at);                                              // 一樣：重送
  const d2 = await (await call(e, 'PATCH', '/api/cards/c1', { status: 'dropped', discard_reason: '真的不要：內容已在 main 的某提交' })).json();
  assert.equal(d2.stage, 'dropping'); assert.equal(d2.dropped.superseded_by, null); assert.equal(d2.dropped.discard_reason, '真的不要：內容已在 main 的某提交');
  assert.ok(d2.dropping_at > d1.dropping_at);                                                  // 新一輪
  assert.equal((await call(e, 'PATCH', '/api/cards/c1', { status: 'dropped', superseded_by: 'c1' })).status, 409);   // 覆蓋也照樣驗證
  const bad = await (await ev(e, 'c1', { kind: 'drop_checked', detail: '有 None 個檔不在 None', dropping_at: d2.dropping_at })).json();   // 缺 unmerged／covered
  assert.equal(bad.stale, 1); assert.equal(await stageOf(e, 'c1'), 'dropping');
  assert.equal((await (await ev(e, 'c1', { kind: 'drop_checked', unmerged: false, covered: true, dropping_at: d1.dropping_at })).json()).stale, 1);   // 上一輪的
  await ev(e, 'c1', { kind: 'drop_checked', unmerged: false, covered: true, dropping_at: d2.dropping_at });
  assert.equal(await stageOf(e, 'c1'), 'dropped');
});

test('放棄查驗事件沒帶 card、card 的 branch 欄是空的：用推導的分支名認得', async () => {
  const e = mkenv(); await call(e, 'POST', '/api/cards', { id: 'Old-2', title: 'o', actor: 'maker' }); await e.DB.prepare("UPDATE cards SET created_at=created_at-700 WHERE id='Old-2'").run();
  await call(e, 'PATCH', '/api/cards/Old-2', { status: 'dropped', discard_reason: '測試用：這張卡本身不再需要' });
  const r = await (await hook(e, [{ id: 'dn:1', kind: 'drop_checked', branch: 'dev/old-2', unmerged: false, covered: true }])).json();
  assert.equal(r.applied, 1); assert.equal(await stageOf(e, 'Old-2'), 'dropped');
});

test('放棄待查太久沒結果通知管理者一次；舊一輪的查驗結果不會套到新一輪', async () => {
  const e = mkenv({ ADMIN_THREADS: 'adm' }); await claim(e, 'c1', 'th1'); await act(e, 'c1', 'submit', { commit: SHA });
  await call(e, 'PATCH', '/api/cards/c1', { status: 'dropped', discard_reason: '測試用：這張卡本身不再需要' });
  assert.equal((await stuckCheck(e)).notified, 0);
  await e.DB.prepare('UPDATE cards SET dropping_at=dropping_at-3600').run();
  assert.equal((await stuckCheck(e)).notified, 1);
  assert.equal((await stuckCheck(e)).notified, 0);                                         // 同一輪不重複
  const old = (await getCard(e, 'c1')).dropping_at;
  // 預載後、送出前有人開了新一輪：UPDATE 條件帶 dropping_at，舊一輪的結果落空
  const real = e.DB.batch.bind(e.DB);
  e.DB.batch = async l => { await e.DB.prepare("UPDATE cards SET dropping_at=? WHERE id='c1'").bind(old + 100).run(); return real(l); };
  await ev(e, 'c1', { kind: 'drop_checked', unmerged: false, covered: true, dropping_at: old });
  assert.equal(await stageOf(e, 'c1'), 'dropping');
});

test('desired：一次讀卡，D1 往返固定幾次，與卡數無關（卡再多也不慢）', async () => {
  const e = mkenv();
  for (let i = 0; i < 40; i++) await claim(e, `d${i}`, `t${i}`, i ? { parent: `d${i - 1}` } : {});
  let trips = 0; const real = e.DB;
  e.DB = { prepare: sql => { const st = real.prepare(sql); const w = { bind: (...a) => { st.bind(...a); return w; }, all: () => { trips++; return st.all(); }, first: () => { trips++; return st.first(); }, run: () => { trips++; return st.run(); } }; return w; }, batch: l => real.batch(l) };
  const r = await (await call(e, 'GET', '/api/queue/desired?with=drop_checks', undefined, 'h')).json();
  assert.equal(r.cards.length, 40); assert.ok(trips <= 4);   // 已認領一次＋放棄待查一次＋（缺的父卡一次）＋紅燈判斷一次，與卡數無關
});

test('superseded 的現版跟放行版本是同一個提交：不採信，送審與放行保留', async () => {
  const e = mkenv(); await approved(e, 'c1', 'th1');
  const r = await (await ev(e, 'c1', { kind: 'superseded', commit: SHA, approved_sha: SHA, detail: '放行版本 abc1234 的內容跟目前 abc1234 不同' })).json();
  assert.equal(r.stale, 1); assert.equal(await stageOf(e, 'c1'), 'selftesting');
  const r2 = await (await ev(e, 'c1', { kind: 'superseded', commit: SHA2, approved_sha: SHA })).json();   // 真的換了版本：照樣失效
  assert.equal(r2.applied, 1); assert.equal(await stageOf(e, 'c1'), 'developing');
});

test('信箱：一次領／ack／release 上百筆（D1 一句最多 100 個參數，要分段）', async () => {
  const e = mkenv();
  // 把 D1 的參數上限也裝進假的 D1，確保沒分段會炸
  const real = e.DB; e.DB = { prepare: sql => { if ((sql.match(/\?/g) || []).length > 100) throw new Error('too many SQL variables'); return real.prepare(sql); }, batch: l => real.batch(l) };
  for (let i = 0; i < 150; i++) await e.DB.prepare('INSERT INTO outbox(owner_thread,card_id,branch,kind,detail,at) VALUES(?,?,?,?,?,?)').bind('th1', 'c1', 'dev/c1', 'tested_red', 'x' + i, 1).run();   // 同串同卡 150 筆：只送最新一則
  const a = await (await call(e, 'POST', '/api/outbox/claim', { actor: '傳令' })).json();
  assert.equal(a.messages.length, 1); assert.equal(a.messages[0].ids.length, 1); assert.match(a.messages[0].text, /x149/);
  assert.equal((await e.DB.prepare('SELECT count(*) n FROM outbox WHERE sent_at IS NOT NULL').first()).n, 149);   // 舊的都標成已送
  for (let i = 0; i < 150; i++) await e.DB.prepare('INSERT INTO outbox(owner_thread,card_id,branch,kind,detail,at) VALUES(?,?,?,?,?,?)').bind('th' + i, 'k' + i, null, 'stuck', 'y', 1).run();
  const b = await (await call(e, 'POST', '/api/outbox/claim', { actor: '傳令' })).json();
  assert.equal(b.messages.length, 150);
  const ids = b.messages.flatMap(m => m.ids);
  assert.equal((await (await call(e, 'POST', '/api/outbox/release', { actor: '傳令', ids })).json()).released, 150);
  const c = await (await call(e, 'POST', '/api/outbox/claim', { actor: '傳令' })).json();
  assert.equal((await (await call(e, 'POST', '/api/outbox/ack', { actor: '傳令', ids: c.messages.flatMap(m => m.ids) })).json()).acked, 150);
});

test('放棄理由要寫清楚：只寫卡號或太短的 400；已放棄的卡只能補寫 discard_reason 這一欄', async () => {
  const e = mkenv();
  await claim(e, 'r1', 'th'); await act(e, 'r1', 'submit', { commit: SHA });
  for (const bad of ['r1', '短短的', 'HS10-SMOKE']) {
    const r = await call(e, 'PATCH', '/api/cards/r1', { status: 'dropped', discard_reason: bad });
    assert.equal(r.status, 400);
  }
  await drop(e, 'r1');
  assert.equal((await getCard(e, 'r1')).stage, 'dropped');
  // 補寫：只改 discard_reason；其他欄位或狀態仍不能改
  assert.equal((await call(e, 'PATCH', '/api/cards/r1', { discard_reason: 'r1' })).status, 400);
  assert.equal((await call(e, 'PATCH', '/api/cards/r1', { title: 'x' })).status, 409);
  assert.equal((await call(e, 'PATCH', '/api/cards/r1', { discard_reason: '已被 r2 取代，內容全在 main', title: 'x' })).status, 409);
  const ok = await call(e, 'PATCH', '/api/cards/r1', { discard_reason: '內容已在 main：逐檔比對 0 檔不同' });
  assert.equal(ok.status, 200);
  assert.equal((await getCard(e, 'r1')).dropped.discard_reason, '內容已在 main：逐檔比對 0 檔不同');
  // 已合併的卡不能補寫
  assert.equal((await call(e, 'PATCH', '/api/cards/nope', { discard_reason: '內容已在 main：逐檔比對 0 檔不同' })).status, 404);
});

test('重送審時，審查通知帶上次退回原因', async () => {
  const e = { ...mkenv(), REVIEW_THREADS: 'rv' };
  await claim(e, 'q1', 'th'); await act(e, 'q1', 'submit', { commit: SHA, actor: 'w' });
  await call(e, 'POST', '/api/cards/q1/reject', { actor: 'rev', reason: '常數 MOVE_EPS 與父類撞名，請改名' });
  const SHA2 = 'b'.repeat(40);
  await act(e, 'q1', 'submit', { commit: SHA2, actor: 'w' });
  const rows = (await e.DB.prepare("SELECT detail FROM outbox WHERE kind='review_requested' ORDER BY rowid").all()).results;
  assert.equal(rows.length, 2);
  assert.ok(!rows[0].detail.includes('上次退回'));
  assert.match(rows[1].detail, /上次退回原因.*MOVE_EPS 與父類撞名/);
});

test('等待父卡：接手卡沒進 main 先列等待父卡，接手卡合併後自動結案並通知；理由寫等父卡會 400', async () => {
  const e = mkenv({ ADMIN_THREADS: 'adm' });
  await claim(e, 'w1', 'thw'); await claim(e, 'w2', 'th2');
  await act(e, 'w2', 'submit', { commit: SHA, actor: 'w' }); await act(e, 'w2', 'approve', { commit: SHA, actor: 'rev' });
  for (const bad of ['等父卡合併後再做這張', '父卡還沒進 main 先放著', '等 w2 合併再說吧']) assert.equal((await call(e, 'PATCH', '/api/cards/w1', { status: 'dropped', discard_reason: bad })).status, 400);
  await call(e, 'PATCH', '/api/cards/w1', { status: 'dropped', superseded_by: 'w2' });
  await ev(e, 'w1', { kind: 'drop_checked', unmerged: true, covered: true });
  assert.equal(await stageOf(e, 'w1'), 'waiting_parent');
  assert.equal((await call(e, 'PATCH', '/api/cards/w1', { title: 'x' })).status, 409);
  const d = await (await call(e, 'GET', '/api/queue/desired?with=drop_checks', undefined, 'h')).json();
  assert.equal(d.drop_checks.length, 0); assert.ok(!d.cards.some(c => c.branch === br('w1')));
  await ev(e, 'w2', { kind: 'merged', commit: SHA, approved_sha: SHA });
  assert.equal(await stageOf(e, 'w2'), 'merged');
  assert.equal(await stageOf(e, 'w1'), 'dropped');
  const box = (await e.DB.prepare("SELECT owner_thread FROM outbox WHERE kind='waiting_done'").all()).results.map(r => r.owner_thread);
  assert.ok(box.includes('thw') && box.includes('adm'));
});

test('等待父卡接龍：A 等 B、B 等 C，C 合併後一路結案；接手卡被直接放棄時通知等它的卡', async () => {
  const e = mkenv({ ADMIN_THREADS: 'adm' });
  for (const id of ['A', 'B', 'C']) await claim(e, id, 'th' + id);
  await act(e, 'C', 'submit', { commit: SHA, actor: 'w' }); await act(e, 'C', 'approve', { commit: SHA, actor: 'rev' });
  for (const [x, y] of [['B', 'C'], ['A', 'B']]) {
    await call(e, 'PATCH', `/api/cards/${x}`, { status: 'dropped', superseded_by: y });
    await ev(e, x, { kind: 'drop_checked', unmerged: true, covered: true });
    assert.equal(await stageOf(e, x), 'waiting_parent');
  }
  await ev(e, 'C', { kind: 'merged', commit: SHA, approved_sha: SHA });
  assert.equal(await stageOf(e, 'B'), 'dropped'); assert.equal(await stageOf(e, 'A'), 'dropped');
  // 接手卡走「建卡人 10 分鐘內放棄」直接放棄：通知等它的卡
  await call(e, 'POST', '/api/cards', { id: 'N1', title: 'N1' }); await claim(e, 'W1', 'thw');
  await act(e, 'W1', 'submit', { commit: SHA, actor: 'w' });
  await e.DB.prepare("UPDATE cards SET status='waiting',superseded_by='N1' WHERE id='W1'").run();
  await call(e, 'PATCH', '/api/cards/N1', { status: 'dropped' });
  const box = (await e.DB.prepare("SELECT card_id FROM outbox WHERE kind='parent_blocked'").all()).results.map(r => r.card_id);
  assert.ok(box.includes('W1'));
});

test('流程模式與背景循環：workflow_status 回報、/api/workflow 讀取；loop_culprit 自動開急修卡並通知；loop_red／loop_green 記 main 紅狀態，同一個只開一次', async () => {
  const e = mkenv({ ADMIN_THREADS: 'adm' });
  assert.equal((await (await call(e, 'GET', '/api/workflow')).json()).mode, null);
  const bad = await (await hook(e, [{ id: 'w0', kind: 'workflow_status', mode: 'zzz' }])).json();
  assert.equal(bad.stale, 1);
  await hook(e, [{ id: 'w1', kind: 'workflow_status', mode: 'direct_merge', loop: { state: 'running', last_result: 'green', main_sha: 'abc' } }]);
  let w = await (await call(e, 'GET', '/api/workflow')).json();
  assert.equal(w.mode, 'direct_merge'); assert.equal(w.loop.state, 'running'); assert.deepEqual(w.open_hotfix, []);
  // 跑的時候 last_result 一律 null（上一輪別的 commit 的結果不能當現在的），上一輪放 previous_result，並帶 running_sha
  assert.equal(w.loop.last_result, null); assert.equal(w.loop.previous_result, 'green'); assert.equal(w.loop.running_sha, 'abc');
  await claim(e, 'cul', 'thcul');
  const red = { id: 'r1', kind: 'loop_culprit', main_sha: 'deadbeefcafe1234', culprit_card: 'cul', culprit_commit: '1234567abcdef', failed_items: [{ item: 'unit_x' }], detail: 'bisect 找到' };
  const r1 = await (await hook(e, [red])).json();
  assert.equal(r1.applied, 1);
  const hf = (await (await call(e, 'GET', '/api/cards')).json()).find(c => c.id === 'HOTFIX-deadbeef');
  assert.equal(hf.priority, 0); assert.equal(hf.area, 'hotfix'); assert.match(hf.body, /unit_x/); assert.equal(hf.owner_thread, 'thcul');
  const box = (await e.DB.prepare("SELECT owner_thread FROM outbox WHERE kind='loop_culprit'").all()).results.map(r => r.owner_thread);
  assert.ok(box.includes('thcul') && box.includes('adm'));
  const r2 = await (await hook(e, [{ ...red, id: 'r2' }])).json();   // 同一個 main 紅燈重報：不再開
  assert.equal(r2.applied, 0); assert.equal(r2.stale, 1);
  w = await (await call(e, 'GET', '/api/workflow')).json();
  assert.deepEqual(w.open_hotfix.map(x => x.id), ['HOTFIX-deadbeef']);
  const dupBatch = await (await hook(e, [{ id: 'r2a', kind: 'loop_culprit', main_sha: 'aaaabbbbcccc', culprit_card: 'cul' }, { id: 'r2b', kind: 'loop_culprit', main_sha: 'aaaabbbbcccc', culprit_card: 'cul' }])).json();   // 同批兩筆同 id：只開一次、不整批回滾
  assert.equal(dupBatch.applied, 1); assert.equal(dupBatch.stale, 1);
  // 兇手分支名（事件的 branch）也認得
  await claim(e, 'cul2', 'thcul2');
  await hook(e, [{ id: 'r3', kind: 'loop_culprit', branch: br('cul2'), main_sha: 'feedface00', failed_items: ['t1'] }]);
  assert.equal((await (await call(e, 'GET', '/api/cards')).json()).find(c => c.id === 'HOTFIX-feedface').owner_thread, 'thcul2');
  // main 紅狀態：loop_red 記錄、loop_green 或 workflow_status 綠清除
  assert.equal(w.main_red, null);
  await hook(e, [{ id: 'r4', kind: 'loop_red', main_sha: 'deadbeefcafe1234', failed_items: [{ item: 'unit_x' }] }]);
  assert.equal((await (await call(e, 'GET', '/api/workflow')).json()).main_red.main_sha, 'deadbeefcafe1234');
  await hook(e, [{ id: 'r5', kind: 'loop_green' }]);
  assert.equal((await (await call(e, 'GET', '/api/workflow')).json()).main_red, null);
  await hook(e, [{ id: 'r6', kind: 'loop_red', main_sha: 'x' }, { id: 'r7', kind: 'workflow_status', mode: 'direct_merge', loop: { state: 'green' } }]);
  assert.equal((await (await call(e, 'GET', '/api/workflow')).json()).main_red, null);
});

test('blocked: disk：workflow_status 帶超額告警，/api/workflow 看得到與清掉', async () => {
  const e = mkenv({ ADMIN_THREADS: 'adm' });
  assert.equal((await (await call(e, 'GET', '/api/workflow')).json()).blocked, null);
  await hook(e, [{ id: 'bd1', kind: 'workflow_status', mode: 'direct_merge', loop: { state: 'idle' },
    blocked: { blocked: 'disk', usage_mb: 150, quota_mb: 100, waited_min: 12, undeletable: [{ path: '/x/wt_a', reason: 'git status 不乾淨（有未提交改動）' }] } }]);
  let w = await (await call(e, 'GET', '/api/workflow')).json();
  assert.equal(w.blocked.blocked, 'disk');
  assert.deepEqual([w.blocked.usage_mb, w.blocked.quota_mb, w.blocked.waited_min], [150, 100, 12]);
  assert.equal(w.blocked.undeletable[0].path, '/x/wt_a');
  await hook(e, [{ id: 'bd2', kind: 'workflow_status', mode: 'direct_merge', loop: { state: 'idle' }, blocked: null }]);   // 恢復派單：清掉
  w = await (await call(e, 'GET', '/api/workflow')).json();
  assert.equal(w.blocked, null);
});

test('blocked 頂端紅字：滿 20 分才出現（任一原因、原因／幾分鐘／前 5 棵）、恢復就消失', async () => {
  const e = mkenv({ ADMIN_THREADS: 'adm' });
  const und = [1, 2, 3, 4, 5, 6].map(i => ({ path: `/x/wt_${i}`, reason: '未推上遠端', branch: `dev/b${i}`, size_mb: 100 * i }));
  const send = blocked => hook(e, [{ id: 'ba' + Math.random(), kind: 'workflow_status', mode: 'direct_merge', loop: { state: 'idle' }, blocked }]);
  await send({ blocked: 'disk', usage_mb: 300, quota_mb: 100, waited_min: 12, undeletable: und });
  let w = await (await call(e, 'GET', '/api/workflow')).json();
  assert.equal(w.blocked_alert, null);                                   // 還沒滿 20 分鐘：紅字不出現
  assert.equal(w.blocked.blocked, 'disk');
  assert.deepEqual([w.blocked.undeletable[0].branch, w.blocked.undeletable[0].size_mb], ['dev/b1', 100]);
  await send({ blocked: 'disk', usage_mb: 300, quota_mb: 100, waited_min: 25, undeletable: und });
  w = await (await call(e, 'GET', '/api/workflow')).json();
  assert.equal(Object.keys(w)[0], 'blocked_alert');                      // 頂端第一個欄位
  assert.match(w.blocked_alert, /blocked: disk 持續 25 分鐘/);
  assert.match(w.blocked_alert, /用量 300 MB／額度 100 MB/);
  assert.match(w.blocked_alert, /\/x\/wt_5（dev\/b5） 約500MB/);
  assert.doesNotMatch(w.blocked_alert, /wt_6/);                          // 只列前 5 棵
  await send({ blocked: 'queue', waited_min: 30, undeletable: [] });     // 任一原因（不只 disk）
  w = await (await call(e, 'GET', '/api/workflow')).json();
  assert.match(w.blocked_alert, /blocked: queue 持續 30 分鐘/);
  await send(null);                                                      // 恢復派單：消失
  w = await (await call(e, 'GET', '/api/workflow')).json();
  assert.equal(w.blocked_alert, null);
  assert.equal(w.blocked, null);
});

test('紅燈判斷：loop_triage 存下並通知管理者；總指揮 POST /api/triage 回報嫌疑；排隊器 GET 讀；culprit 後結案、loop_green 清掉', async () => {
  const e = mkenv({ ADMIN_THREADS: 'adm' });
  assert.equal((await call(e, 'POST', '/api/triage', { verdict: 'unknown' })).status, 404);   // 沒有待判斷
  const tri = { id: 't1', kind: 'loop_triage', main_sha: 'abcdef1234567890', last_green_sha: '0123456789abcdef', range: [{ commit: 'c1', branch: 'dev/a', subject: '改 a' }, { commit: 'c2', branch: 'dev/b', subject: '改 b' }], failed_items: [{ item: 'unit_x', summary: 'boom' }], detail: '紅了' };
  await hook(e, [tri]);
  const box = (await e.DB.prepare("SELECT owner_thread,detail FROM outbox WHERE kind='loop_triage'").all()).results;
  assert.equal(box.length, 1); assert.equal(box[0].owner_thread, 'adm'); assert.match(box[0].detail, /dev\/a、dev\/b/);
  let g = await (await call(e, 'GET', '/api/triage', undefined, 'h')).json();   // 排隊器用 HOOK_TOKEN 讀
  assert.equal(g.triage.status, 'pending'); assert.equal(g.triage.range.length, 2);
  assert.equal((await call(e, 'GET', '/api/triage', undefined, 'bad')).status, 401);
  assert.equal((await call(e, 'POST', '/api/triage', { main_sha: 'ffff', verdict: 'unknown' })).status, 409);
  assert.equal((await call(e, 'POST', '/api/triage', { main_sha: 'abcdef12', verdict: 'maybe' })).status, 400);
  assert.equal((await call(e, 'POST', '/api/triage', { main_sha: 'abcdef12', verdict: 'suspects', suspects: [] })).status, 400);
  const ok = await call(e, 'POST', '/api/triage', { main_sha: 'abcdef12', verdict: 'suspects', suspects: [{ branch: 'dev/b', commit: 'c2', reason: '改了 x 的常數' }] });
  assert.equal(ok.status, 200);
  g = await (await call(e, 'GET', '/api/triage', undefined, 'h')).json();
  assert.equal(g.triage.status, 'answered'); assert.equal(g.triage.suspects[0].branch, 'dev/b'); assert.equal(g.triage.answered_by, 'tester');
  assert.equal((await (await call(e, 'GET', '/api/workflow')).json()).triage.verdict, 'suspects');
  const des = await (await call(e, 'GET', '/api/queue/desired?with=drop_checks', undefined, 'h')).json();   // 排隊器從 desired 頂層讀嫌疑
  assert.deepEqual(des.loop_suspect, { main_sha: 'abcdef1234567890', branch: 'dev/b' });
  // 排隊器實際欄位名：green_sha／commits[{sha,branch,subject}]／failed_items[{item_id,summary}]
  await hook(e, [{ id: 't1b', kind: 'loop_triage', main_sha: 'ffffeeeedddd', green_sha: '1111', commits: [{ sha: 'z1', branch: 'dev/q', subject: 's' }], failed_items: [{ item_id: 'unit_y', summary: 'x' }], deadline_at: 123 }]);
  const t2 = (await (await call(e, 'GET', '/api/triage', undefined, 'h')).json()).triage;
  assert.equal(t2.status, 'pending'); assert.equal(t2.range[0].branch, 'dev/q'); assert.equal(t2.failed_items[0].item, 'unit_y'); assert.equal(t2.last_green_sha, '1111'); assert.equal(t2.deadline_at, 123);
  assert.equal((await (await call(e, 'GET', '/api/queue/desired?with=drop_checks', undefined, 'h')).json()).loop_suspect, undefined);   // 新一輪待判斷：舊嫌疑不再給
  await call(e, 'POST', '/api/triage', { verdict: 'suspects', suspects: [{ branch: 'dev/b' }] });
  await hook(e, [{ id: 't2', kind: 'loop_culprit', main_sha: 'ffffeeeedddd', branch: 'dev/b' }]);
  assert.equal((await (await call(e, 'GET', '/api/triage', undefined, 'h')).json()).triage.status, 'resolved');
  await hook(e, [{ id: 't3', kind: 'loop_green' }]);
  assert.equal((await (await call(e, 'GET', '/api/triage', undefined, 'h')).json()).triage, null);
});

test('紅燈判斷：最大的 loop_triage 讀回來仍是完整 JSON；急修卡已存在時 loop_culprit 仍結案判斷', async () => {
  const e = mkenv({ ADMIN_THREADS: 'adm' });
  const big = { id: 'b1', kind: 'loop_triage', main_sha: 'a'.repeat(40), green_sha: 'b'.repeat(40), detail: 'd'.repeat(900),
    commits: Array.from({ length: 150 }, (_, i) => ({ sha: 'c'.repeat(60), branch: 'b'.repeat(200), subject: 's'.repeat(300) })),
    failed_items: Array.from({ length: 30 }, (_, i) => ({ item_id: 'i'.repeat(200), summary: 'x'.repeat(3000) })) };
  await hook(e, [big]);
  const g = (await (await call(e, 'GET', '/api/triage', undefined, 'h')).json()).triage;
  assert.ok(g && g.range.length === 100 && g.failed_items.length === 20);
  await hook(e, [{ id: 'k1', kind: 'loop_culprit', main_sha: 'a'.repeat(40) }]);   // 開卡並結案
  await hook(e, [{ id: 'b2', kind: 'loop_triage', main_sha: 'a'.repeat(40), green_sha: 'b', commits: [], failed_items: [] }]);   // 同 sha 又來一輪判斷
  await call(e, 'POST', '/api/triage', { verdict: 'suspects', suspects: [{ branch: 'dev/z' }] });
  await hook(e, [{ id: 'k2', kind: 'loop_culprit', main_sha: 'a'.repeat(40) }]);   // 急修卡已存在，仍要把判斷標 resolved
  assert.equal((await (await call(e, 'GET', '/api/triage', undefined, 'h')).json()).triage.status, 'resolved');
});

test('/api/workflow：main 紅項與誰在修（急修卡、嫌疑分支）', async () => {
  const e = mkenv({ ADMIN_THREADS: 'adm' });
  await claim(e, 'cul', 'thcul');
  await hook(e, [{ id: 'x1', kind: 'loop_red', main_sha: 'abcdef1234567890', failed_items: [{ item: 'unit_a', summary: 'boom' }, { item: 'unit_b' }] }]);
  let w = await (await call(e, 'GET', '/api/workflow')).json();
  assert.deepEqual(w.red_items.map(r => [r.item, r.fixers.length]), [['unit_a', 0], ['unit_b', 0]]);
  await hook(e, [{ id: 'x2', kind: 'loop_culprit', main_sha: 'abcdef1234567890', culprit_card: 'cul', failed_items: [{ item: 'unit_a' }] }]);
  w = await (await call(e, 'GET', '/api/workflow')).json();
  const a = w.red_items.find(r => r.item === 'unit_a'), b = w.red_items.find(r => r.item === 'unit_b');
  assert.equal(a.fixers.length, 1); assert.equal(a.fixers[0].id, 'HOTFIX-abcdef12'); assert.equal(b.fixers.length, 0);
  // 名稱是別項的前綴不能誤配：紅項 unit 不等於 unit_a
  await hook(e, [{ id: 'x2b', kind: 'loop_red', main_sha: 'abcdef1234567890', failed_items: [{ item: 'unit' }, { item: '' }] }]);
  w = await (await call(e, 'GET', '/api/workflow')).json();
  assert.deepEqual(w.red_items.map(r => r.fixers.length), [0, 0]);
  await hook(e, [{ id: 'x3', kind: 'loop_green' }]);
  w = await (await call(e, 'GET', '/api/workflow')).json();
  assert.deepEqual(w.red_items, []);
});

test('背景測試效能：loop_perf 存下、/api/perf 回各輪與最慢項目排行', async () => {
  const e = mkenv();
  assert.deepEqual(await (await call(e, 'GET', '/api/perf')).json(), { runs: [], slowest: [], lowest_fps: [], most_draw_calls: [], streak_green: 0 });
  assert.equal((await (await hook(e, [{ id: 'p0', kind: 'loop_perf', main_sha: 'a', perf: {} }])).json()).stale, 1);
  await hook(e, [{ id: 'p1', kind: 'loop_perf', main_sha: 'aaa', perf: { kind: 'full', wall_s: 600, cores: 16, cpu_util: 0.5, items: 100, top: [{ item: 'slow_a', secs: 100 }, { item: 'slow_b', secs: 50 }] } }]);
  await hook(e, [{ id: 'p2', kind: 'loop_perf', main_sha: 'bbb', perf: { kind: 'full', wall_s: 500, cores: 16, cpu_util: 40, items: 100, top: [{ item_id: 'slow_a', secs: 60 }, { item: 'slow_c', secs: 70 }] } }]);
  const p = await (await call(e, 'GET', '/api/perf')).json();
  assert.equal(p.runs.length, 2); assert.equal(p.runs[0].main_sha, 'bbb');   // 新的在前
  assert.deepEqual(p.slowest.map(s => [s.item, s.avg_s, s.max_s, s.last_s, s.runs]), [['slow_a', 80, 100, 60, 2], ['slow_c', 70, 70, 70, 1], ['slow_b', 50, 50, 50, 1]]);
  assert.equal((await call(e, 'GET', '/api/perf', undefined, 'bad')).status, 401);
});

test('背景測試效能：畫面量測（FPS、繪製數）存下並出排行與趨勢資料', async () => {
  const e = mkenv();
  const m = (fa, da, low, hi) => ({ items: 2, fps_avg: fa, fps_min: fa - 10, draw_calls_avg: da, draw_calls_max: da + 50, lowest_fps: low, most_draw_calls: hi });
  await hook(e, [{ id: 'm1', kind: 'loop_perf', main_sha: 'a', perf: { wall_s: 10, metrics: m(40, 200, [{ item: 'shop_a', value: 20 }, { item: 'shop_b', value: 35 }], [{ item: 'shop_a', value: 300 }]) } }]);
  await hook(e, [{ id: 'm2', kind: 'loop_perf', main_sha: 'b', perf: { wall_s: 11, metrics: m(45, 180, [{ item: 'shop_a', value: 30 }], [{ item: 'shop_a', value: 250 }, { item: 'shop_c', value: 260 }]) } }]);
  await hook(e, [{ id: 'm3', kind: 'loop_perf', main_sha: 'c', perf: { wall_s: 12 } }]);   // 沒帶畫面量測也收
  const p = await (await call(e, 'GET', '/api/perf')).json();
  assert.equal(p.runs.length, 3); assert.equal(p.runs[2].metrics.fps_avg, 40); assert.equal(p.runs[0].metrics, null);
  assert.deepEqual(p.lowest_fps.map(s => [s.item, s.avg, s.min, s.last, s.runs]), [['shop_a', 25, 20, 30, 2], ['shop_b', 35, 35, 35, 1]]);
  assert.deepEqual(p.most_draw_calls.map(s => [s.item, s.avg, s.max, s.last]), [['shop_a', 275, 300, 250], ['shop_c', 260, 260, 260]]);
});

test('TOOL-JET-PERF-NOTES：loop_perf 的 notes 存下、/api/perf 回出（沒帶的是 null）', async () => {
  const e = mkenv();
  const notes = [{ item: 'x_item_seg3', line: 'NOTE demo_cost seg=3 sec=310.2 spawn=78' }, { item: 'x_item_seg2', line: 'NOTE demo_cost seg=2 sec=446.2 spawn=98' }];
  await hook(e, [{ id: 'pn1', kind: 'loop_perf', main_sha: 'aaa', perf: { kind: 'baseline', result: 'green', wall_s: 600, notes } }]);
  await hook(e, [{ id: 'pn2', kind: 'loop_perf', main_sha: 'bbb', perf: { kind: 'baseline', result: 'green', wall_s: 500 } }]);
  const p = await (await call(e, 'GET', '/api/perf')).json();
  try {
    assert.equal(p.runs[0].notes, null);   // 沒帶 notes 的那輪（新到舊第一筆）回 null
    assert.deepEqual(p.runs[1].notes, notes);
  } catch (err) { console.log('PN_TEST case=board_roundtrip ok=0'); throw err; }
  console.log('PN_TEST case=board_roundtrip ok=1');
});

test('放行要完整 hash：送審是完整的，放行帶短前綴就補成完整；兩邊都短就拒收', async () => {
  const e = mkenv();
  await claim(e, 'h1', 'th'); await act(e, 'h1', 'submit', { commit: SHA, actor: 'w' });
  const ok = await act(e, 'h1', 'approve', { commit: SHA.slice(0, 10), actor: 'rev' });
  assert.equal(ok.status, 200);
  assert.equal((await getCard(e, 'h1')).approved_commit, SHA);   // 存的是完整 40 碼
  await claim(e, 'h2', 'th2'); await act(e, 'h2', 'submit', { commit: 'abc1234def', actor: 'w' });   // 送審本身就是短的
  const bad = await act(e, 'h2', 'approve', { commit: 'abc1234def', actor: 'rev' });
  assert.equal(bad.status, 400); assert.match((await bad.json()).error, /完整/);
  assert.equal((await getCard(e, 'h2')).stage, 'reviewing');
});

test('BD-01：合併後 status 變 merged，不在 desired／卡住提醒的掃描範圍，父卡已合併的子卡仍省略 parent', async () => {
  const e = mkenv();
  await approved(e, 'P'); await claim(e, 'K', 'a', { parent: 'P' });
  await ev(e, 'P', { kind: 'merged', approved_sha: SHA });
  const row = await e.DB.prepare("SELECT status,phase FROM cards WHERE id='P'").first();
  assert.deepEqual([row.status, row.phase], ['merged', 'merged']);
  assert.equal((await e.DB.prepare("SELECT count(*) n FROM cards WHERE status='claimed'").first()).n, 1);   // 只剩真的在動的 K
  const d = await (await call(e, 'GET', '/api/queue/desired', undefined, 'h')).json();
  assert.deepEqual(d, [{ branch: 'dev/k', priority: 100, retest: 0 }]);                                    // P 不在、K 不帶 parent
  assert.equal(await stageOf(e, 'P'), 'merged');
  assert.equal((await call(e, 'PATCH', '/api/cards/P', { status: 'dropped', discard_reason: '測試用：已合併的卡不能放棄' })).status, 409);
  assert.equal((await ev(e, 'P', { kind: 'tested_green', approved_sha: SHA }).then(r => r.json())).stale, 1);   // 已合併後的過期事件丟掉
  assert.equal((await ev(e, 'P', { kind: 'merged', approved_sha: SHA }).then(r => r.json())).applied, 1);       // merged 事實重送仍接受
});

test('BD-01：事件表有 card_id 索引；migrate_015 把舊的已合併卡改成 merged', async () => {
  const e = mkenv();
  const idx = (await e.DB.prepare("SELECT name FROM sqlite_master WHERE type='index' AND name='events_card'").first());
  assert.ok(idx);
  await claim(e, 'OLD'); await e.DB.prepare("UPDATE cards SET phase='merged' WHERE id='OLD'").run();
  const { readFileSync } = await import('node:fs');
  for (const stmt of readFileSync(new URL('../migrate_015.sql', import.meta.url), 'utf8').split(';').map(s => s.replace(/--.*$/gm, '').trim()).filter(Boolean)) await e.DB.prepare(stmt).run();
  assert.equal((await e.DB.prepare("SELECT status FROM cards WHERE id='OLD'").first()).status, 'merged');
});

test('BD-02：列表預設只回進行中的卡；?all=1、?stage=merged,dropped 取歷史；父卡已合併仍補得到', async () => {
  const e = mkenv();
  await approved(e, 'P'); await claim(e, 'K', 'a', { parent: 'P' });
  await claim(e, 'D'); await drop(e, 'D');
  await call(e, 'POST', '/api/cards', { id: 'O', title: 'o' });
  await ev(e, 'P', { kind: 'merged', approved_sha: SHA });
  const ids = async q => (await (await call(e, 'GET', '/api/cards' + q)).json()).map(c => c.id).sort();
  assert.deepEqual(await ids(''), ['K', 'O']);
  assert.deepEqual(await ids('?all=1'), ['D', 'K', 'O', 'P']);
  assert.deepEqual(await ids('?stage=merged'), ['P']);
  assert.deepEqual(await ids('?stage=merged,dropped'), ['D', 'P']);
  assert.deepEqual(await ids('?stage=new,developing'), ['K', 'O']);
  const k = (await (await call(e, 'GET', '/api/cards')).json()).find(c => c.id === 'K');
  assert.deepEqual([k.parent_stage, k.waiting_parent], ['merged', false]);                  // 父卡不在列表裡，用 IN 補查
  const st = await (await call(e, 'GET', '/api/stats')).json();
  assert.deepEqual([st.stages.merged, st.stages.dropped, st.stages.developing, st.stages.new, st.total], [1, 1, 1, 1, 4]);
});

// ---- BD-03：版本號 rev 與 304 ----
const revOf = async e => Number((await e.DB.prepare("SELECT value FROM meta WHERE key='rev'").first()).value);
const getRaw = (e, path, headers = {}, token = 't') => handle(new Request('http://x' + path, { headers: { authorization: `Bearer ${token}`, ...headers } }), e, {});

test('BD-03：任何卡片動作、排隊器事件、流程狀態之後 rev 都會變', async () => {
  const e = mkenv(); const seen = [await revOf(e)];
  const bumped = async what => { const r = await revOf(e); assert.ok(r > seen[seen.length - 1], what); seen.push(r); };
  await call(e, 'POST', '/api/cards', { id: 'c1', title: 'c1' }); await bumped('開卡');
  await call(e, 'POST', '/api/claim', { id: 'c1', owner: 'w', owner_thread: 'a' }); await bumped('領卡');
  await act(e, 'c1', 'submit', { commit: SHA, actor: 'w' }); await bumped('送審');
  await act(e, 'c1', 'approve', { commit: SHA, actor: 'rev' }); await bumped('放行');
  await ev(e, 'c1', { kind: 'tested_green', approved_sha: SHA }); await bumped('排隊器事件');
  await hook(e, [{ id: 9001, kind: 'workflow_status', mode: 'direct_merge', loop: { state: 'green' } }]); await bumped('流程狀態（meta 寫入）');
  await hook(e, [{ id: 9002, kind: 'loop_perf', main_sha: 'a'.repeat(40), perf: { kind: 'loop', wall_s: 12 } }]); await bumped('效能（loop_perf）');
  await e.DB.prepare("DELETE FROM meta WHERE key='workflow'").run(); await bumped('meta 刪除');
  await e.DB.prepare("DELETE FROM cards WHERE id='c1'").run(); await bumped('卡片刪除');
  assert.equal(Number((await e.DB.prepare("SELECT count(*) n FROM meta WHERE key='rev'").first()).n), 1);   // rev 自己不會被複製或遞迴
});

test('BD-03：讀取端點帶 etag；If-None-Match 或 ?rev= 相同回 304，不同或沒帶回 200；沒權杖照樣 401', async () => {
  const e = mkenv(); await claim(e, 'c1');
  for (const path of ['/api/cards', '/api/stats', '/api/workflow', '/api/perf', '/api/queue/desired']) {
    const r1 = await getRaw(e, path); assert.equal(r1.status, 200, path);
    const et = r1.headers.get('etag'); assert.ok(et, path + ' 要帶 etag');
    const r2 = await getRaw(e, path, { 'if-none-match': et }); assert.equal(r2.status, 304, path); assert.equal(await r2.text(), '');
    assert.equal((await getRaw(e, path + (path.includes('?') ? '&' : '?') + 'rev=' + (await revOf(e)))).status, 304, path + ' ?rev=');
    assert.equal((await getRaw(e, path, { 'if-none-match': 'W/"0"' })).status, 200, path);
    assert.equal((await getRaw(e, path, { 'if-none-match': et }, 'bad')).status, 401, path + ' 沒權杖不能靠 304 探測');
  }
  const et = (await getRaw(e, '/api/cards')).headers.get('etag');
  await call(e, 'POST', '/api/cards', { id: 'c2', title: 'c2' });
  const r3 = await getRaw(e, '/api/cards', { 'if-none-match': et }); assert.equal(r3.status, 200); assert.notEqual(r3.headers.get('etag'), et);
  assert.equal((await r3.json()).length, 2);
});

test('BD-03：沒有 rev（還沒跑 migrate_016）時照常回答，不帶 etag；閒置輪詢讀取列數為 1', async () => {
  const e = mkenv(); await claim(e, 'c1');
  const et = (await getRaw(e, '/api/queue/desired')).headers.get('etag');
  let reads = 0; const real = e.DB.prepare.bind(e.DB);
  e.DB.prepare = sql => { reads++; return real(sql); };
  assert.equal((await getRaw(e, '/api/queue/desired', { 'if-none-match': et })).status, 304);
  assert.equal(reads, 1, '304 只做一次查詢（讀 rev 一列）');
  e.DB.prepare = real;
  await e.DB.prepare("DELETE FROM meta WHERE key='rev'").run();
  const r = await getRaw(e, '/api/queue/desired'); assert.equal(r.status, 200); assert.equal(r.headers.get('etag'), null);
});

// ---- BD-06：排隊器現況快照對帳 ----
const snap = (e, branches, extra = {}) => hook(e, [{ id: ++ev.n, kind: 'state_snapshot', branches, ...extra }]);
const phaseOf = async (e, id) => (await e.DB.prepare('SELECT phase FROM cards WHERE id=?').bind(id).first()).phase;
const pending = async e => (await e.DB.prepare("SELECT kind,card_id FROM outbox WHERE sent_at IS NULL ORDER BY n").all()).results;

test('BD-06：進度事件被當成過期丟掉後，下一份快照把階段修正', async () => {
  const e = mkenv(); await approved(e, 'c1');
  await ev(e, 'c1', { kind: 'tested_green', approved_sha: SHA, retest: 5 });                     // retest 對不上：被當成過期丟掉
  assert.equal(await stageOf(e, 'c1'), 'selftesting'); assert.equal(await phaseOf(e, 'c1'), null);
  const r = await (await snap(e, [{ branch: 'dev/c1', state: 'selftest_green', commit: SHA, approved_sha: SHA, retest: 0 }])).json();
  assert.equal(r.applied, 1);
  assert.equal(await phaseOf(e, 'c1'), 'selftest_green'); assert.equal(await stageOf(e, 'c1'), 'batching');
  assert.ok((await getCard(e, 'c1')).events.some(x => x.note.includes('快照對帳：階段 無 → selftest_green')));
  assert.equal((await (await snap(e, [{ branch: 'dev/c1', state: 'selftest_green', approved_sha: SHA, retest: 0 }])).json()).applied, 0);   // 同樣的快照再來：沒東西可改
  await snap(e, [{ branch: 'dev/c1', state: 'merged', approved_sha: SHA, retest: 0 }]);
  assert.equal(await stageOf(e, 'c1'), 'merged');
  assert.equal((await e.DB.prepare("SELECT status FROM cards WHERE id='c1'").first()).status, 'merged');   // 同 BD-01：離開 claimed
});

test('BD-06：快照不會覆蓋已重新送審、版本或重測對不上的卡', async () => {
  const e = mkenv(); await approved(e, 'c1'); await approved(e, 'c2'); await approved(e, 'c3');
  await act(e, 'c1', 'submit', { commit: SHA2, actor: 'w' });                                    // c1 重新送審：放行清掉
  await snap(e, [
    { branch: 'dev/c1', state: 'batching', approved_sha: SHA, retest: 0 },                       // 舊放行版本的快照
    { branch: 'dev/c2', state: 'batching', approved_sha: SHA2, retest: 0 },                      // 版本對不上
    { branch: 'dev/c3', state: 'batching', approved_sha: SHA, retest: 3 }]);                     // 重測次數對不上
  for (const id of ['c1', 'c2', 'c3']) assert.equal(await phaseOf(e, id), null, id);
  assert.equal(await stageOf(e, 'c1'), 'reviewing');
  await e.DB.prepare("UPDATE cards SET phase_at=? WHERE id='c3'").bind(Math.floor(Date.now() / 1000) + 100).run();   // 卡的階段比快照新：不覆蓋
  await snap(e, [{ branch: 'dev/c3', state: 'batching', approved_sha: SHA, retest: 0 }], { at: Math.floor(Date.now() / 1000) });
  assert.equal(await phaseOf(e, 'c3'), null);
  assert.equal((await (await snap(e, 'bad')).json()).stale, 1);                                  // 格式不對
});

test('BD-06：已放行超過 10 分鐘卻不在快照裡：發一次 queue_error，同一個放行版本不重發', async () => {
  const e = mkenv({ ADMIN_THREADS: 'boss' }); await approved(e, 'c1'); await approved(e, 'c2');
  await e.DB.prepare("UPDATE cards SET approved_at=? WHERE id='c1'").bind(Math.floor(Date.now() / 1000) - 700).run();   // c1 放行 11 分鐘前；c2 剛放行
  await snap(e, [{ branch: 'dev/c2', state: 'selftesting', approved_sha: SHA, retest: 0 }]);
  assert.deepEqual((await pending(e)).filter(x => x.kind === 'queue_error').map(x => x.card_id), ['c1']);
  await snap(e, []); await snap(e, []);
  assert.equal((await pending(e)).filter(x => x.kind === 'queue_error' && x.card_id === 'c1').length, 1);
});

test('BD-06：快照補上接手卡的 merged 時，等它的卡一樣自動結案並收到 waiting_done', async () => {
  const e = mkenv({ ADMIN_THREADS: 'boss' });
  await approved(e, 'B'); await claim(e, 'A', 'dev-a');
  await call(e, 'PATCH', '/api/cards/A', { status: 'dropped', superseded_by: 'B', discard_reason: '測試用：改由 B 接手這張卡的內容' });
  await ev(e, 'A', { kind: 'drop_checked', unmerged: true, covered: true });
  assert.equal(await stageOf(e, 'A'), 'waiting_parent');
  await snap(e, [{ branch: 'dev/b', state: 'merged', approved_sha: SHA, retest: 0 }]);
  assert.equal(await stageOf(e, 'B'), 'merged');
  assert.equal(await stageOf(e, 'A'), 'dropped');
  assert.ok((await pending(e)).some(x => x.kind === 'waiting_done' && x.card_id === 'A'));
});

// ---- BD-07：串號轉址 ----
const mailTo = async (e, claimBody = { actor: 'courier' }) => (await (await call(e, 'POST', '/api/outbox/claim', claimBody)).json()).messages;

test('BD-07：登記轉址後，寄給舊串的信領出來是新串，未結案卡的負責串一起改', async () => {
  const e = mkenv({ ADMIN_THREADS: 'adm-old' });
  await claim(e, 'c1', 'dev-old'); await claim(e, 'c2', 'dev-old');
  await drop(e, 'c2');                                                                   // 已結案（放棄）的卡不改
  assert.equal((await call(e, 'POST', '/api/redirect', { from: 'dev-old', to: 'dev-new' }, 'bad')).status, 401);
  assert.equal((await call(e, 'POST', '/api/redirect', { from: 'dev-old' })).status, 400);
  assert.equal((await call(e, 'POST', '/api/redirect', { from: 'x', to: 'x' })).status, 400);
  const r = await (await call(e, 'POST', '/api/redirect', { from: 'dev-old', to: 'dev-new' })).json();
  assert.deepEqual([r.resolved, r.cards_updated], ['dev-new', 1]);
  assert.equal((await e.DB.prepare("SELECT owner_thread o FROM cards WHERE id='c1'").first()).o, 'dev-new');
  assert.equal((await e.DB.prepare("SELECT owner_thread o FROM cards WHERE id='c2'").first()).o, 'dev-old');
  // 舊信（寄給舊串）與環境變數裡的舊管理者串號，都轉到新串
  await e.DB.prepare("INSERT INTO outbox(owner_thread,card_id,kind,at) VALUES('dev-old','c1','stuck',1)").run();
  await call(e, 'POST', '/api/redirect', { from: 'adm-old', to: 'adm-new' });
  await e.DB.prepare("INSERT INTO outbox(owner_thread,card_id,kind,at) VALUES('','c1','stuck',2)").run();   // 空收件人走管理者
  const to = (await mailTo(e)).map(m => m.to_thread).sort();
  assert.deepEqual(to, ['adm-new', 'dev-new']);
  assert.equal((await (await call(e, 'GET', '/api/redirect')).json()).length, 2);
});

test('BD-07：鏈式轉址一路解析、超過 10 跳或繞圈不卡死', async () => {
  const e = mkenv();
  await call(e, 'POST', '/api/redirect', { from: 'a', to: 'b' }); await call(e, 'POST', '/api/redirect', { from: 'b', to: 'c' });
  await e.DB.prepare("INSERT INTO outbox(owner_thread,card_id,kind,at) VALUES('a','k1','stuck',1)").run();
  assert.deepEqual((await mailTo(e)).map(m => m.to_thread), ['c']);
  assert.equal((await call(e, 'POST', '/api/redirect', { from: 'c', to: 'a' })).status, 409);   // 會繞圈：拒絕
  // 資料庫裡已經有環（手動改過）：解析停在環前，不無限迴圈
  await e.DB.prepare("INSERT INTO thread_redirect(from_thread,to_thread,at) VALUES('c','a',1)").run();
  await e.DB.prepare("INSERT INTO outbox(owner_thread,card_id,kind,at) VALUES('a','k2','stuck',2)").run();
  assert.equal((await mailTo(e)).length, 1);
  // 超過 10 跳
  const e2 = mkenv(); for (let i = 0; i < 15; i++) await e2.DB.prepare('INSERT INTO thread_redirect(from_thread,to_thread,at) VALUES(?,?,1)').bind('n' + i, 'n' + (i + 1)).run();
  await e2.DB.prepare("INSERT INTO outbox(owner_thread,card_id,kind,at) VALUES('n0','k1','stuck',1)").run();
  assert.equal((await mailTo(e2))[0].to_thread, 'n10');
});

// ---- NIGHT-02：每晚完整層結果 ----
test('NIGHT-02：full_result 存下，/api/nightly 回最新一次與歷史（最多 14 次），rev 與 304 照常', async () => {
  const e = mkenv();
  const empty = await (await call(e, 'GET', '/api/nightly')).json(); assert.deepEqual(empty, { latest: null, history: [] });
  const full = (i, extra = {}) => hook(e, [{ id: 7000 + i, kind: 'full_result', main_sha: SHA, started_at: 100 + i, finished_at: 200 + i, total: 50, red: [{ item: 'godot_x', summary: '炸了' }], timeouts: [{ item: 'perf_y' }], ...extra }]);
  const before = await revOf(e);
  assert.equal((await (await full(1)).json()).applied, 1);
  assert.ok(await revOf(e) > before);
  const n = await (await call(e, 'GET', '/api/nightly')).json();
  assert.deepEqual([n.latest.main_sha, n.latest.total, n.latest.red[0].item, n.latest.red[0].summary, n.latest.timeouts[0].item, n.latest.started_at], [SHA, 50, 'godot_x', '炸了', 'perf_y', 101]);
  assert.equal((await (await full(2, { red: [{ summary: '沒名字' }] })).json()).stale, 1);       // 紅項沒名字：拒收
  assert.equal((await (await full(3, { main_sha: undefined })).json()).stale, 1);
  assert.equal((await (await full(1)).json()).duplicate, 1);                                           // 同編號重送去重
  for (let i = 10; i < 30; i++) await full(i);
  const h = await (await call(e, 'GET', '/api/nightly')).json(); assert.equal(h.history.length, 14); assert.equal(h.latest.started_at, 129);
  const r1 = await getRaw(e, '/api/nightly'); assert.equal((await getRaw(e, '/api/nightly', { 'if-none-match': r1.headers.get('etag') })).status, 304);
});

// ---- BD-04：清理與額度防呆 ----
test('BD-04：hook_seen 記時間，整理只刪 7 天前的；7 天內去重仍有效', async () => {
  const e = mkenv(); await claim(e, 'c1');
  await ev(e, 'c1', { kind: 'pushed' });
  const id = ev.n, T = Math.floor(Date.now() / 1000);
  assert.ok((await e.DB.prepare('SELECT at FROM hook_seen WHERE key=?').bind(`queue:${id}`).first()).at >= T - 5);
  await e.DB.prepare("INSERT INTO hook_seen(key,at) VALUES('queue:old',?)").bind(T - 8 * 86400).run();
  await e.DB.prepare("INSERT INTO hook_seen(key,at) VALUES('queue:six',?)").bind(T - 6 * 86400).run();
  await e.DB.prepare("INSERT INTO hook_seen(key,at) VALUES('queue:legacy',NULL)").run();
  await stuckCheck(e);   // 先確認不誤刪
  const { housekeeping } = await import('../src/queue.js'); await housekeeping(e);
  const keys = (await e.DB.prepare('SELECT key FROM hook_seen').all()).results.map(r => r.key).sort();
  assert.deepEqual(keys, ['queue:' + id, 'queue:legacy', 'queue:six'].sort());
  assert.equal((await (await hook(e, [{ id, branch: br('c1'), card: 'c1', kind: 'pushed' }])).json()).duplicate, 1);   // 7 天內重送仍去重
});

test('BD-04：資料庫額度用完回 503 {error:"d1_quota"}；其他錯誤不被吞掉', async () => {
  const e = mkenv();
  e.DB = { prepare() { throw new Error('D1_ERROR: Exceeded the daily rows_read limit of your free plan'); } };
  const r = await call(e, 'GET', '/api/cards'); assert.equal(r.status, 503); assert.equal((await r.json()).error, 'd1_quota');
  assert.equal((await hook(e, [{ id: 1, kind: 'pushed', branch: 'dev/x' }])).status, 503);
  const e2 = mkenv(); e2.DB = { prepare() { throw new Error('boom'); } };
  await assert.rejects(() => call(e2, 'GET', '/api/cards/zzz'), /boom/);
});

test('回歸：D1 的 meta.changes 含觸發器列數時，領卡／送審／放行／重測／匯入／轉址／信箱 claim-ack 仍正確，事件有記', async () => {
  const e = mkenv({ ADMIN_THREADS: 'adm' });
  const w = await e.DB.prepare("UPDATE cards SET updated_at=updated_at WHERE 0").run(); assert.equal(w.meta.changes, 0);
  await call(e, 'POST', '/api/cards', { id: 'r1', title: 'r1' });
  const probe = await e.DB.prepare("UPDATE cards SET title='r1' WHERE id='r1'").run();
  assert.ok(probe.meta.changes >= 2, '假 D1 要像真的一樣把觸發器的列算進 changes');
  assert.equal((await call(e, 'POST', '/api/claim', { id: 'r1', owner: 'w', owner_thread: 't1' })).status, 200);
  assert.equal((await call(e, 'POST', '/api/claim', { id: 'r1', owner: 'x' })).status, 409);              // 輸家仍是 409
  assert.equal((await act(e, 'r1', 'submit', { commit: SHA, actor: 'w' })).status, 200);
  assert.equal((await act(e, 'r1', 'approve', { commit: SHA, actor: 'rev' })).status, 200);
  await ev(e, 'r1', { kind: 'tested_red', approved_sha: SHA, detail: 'x' });
  assert.equal((await act(e, 'r1', 'retest', { actor: 'rev', commit: SHA })).status, 200);
  const notes = (await getCard(e, 'r1')).events.map(x => x.note).join('|');
  for (const k of ['認領', '送審', '放行']) assert.ok(notes.includes(k), k + ' 事件要記：' + notes);
  const imp = await (await call(e, 'POST', '/api/import', { cards: [{ id: 'i1', title: 'a' }, { id: 'i1', title: 'dup' }] })).json();
  assert.deepEqual([imp.added, imp.skipped], [1, 1]);
  const rd = await (await call(e, 'POST', '/api/redirect', { from: 't1', to: 't2' })).json(); assert.equal(rd.cards_updated, 1);
  const msgs = (await (await call(e, 'POST', '/api/outbox/claim', { actor: 'c' })).json()).messages;
  assert.ok(msgs.length > 0);
  const ids = msgs.flatMap(m => m.ids);
  assert.equal((await (await call(e, 'POST', '/api/outbox/ack', { actor: 'c', ids })).json()).acked, ids.length);
});

test('idle_blocked：開發機沒有可測的卡 → 叫醒審查串與擋路卡的負責串；同一批 10 分鐘內不重送；缺 blockers 不處理', async () => {
  const e = mkenv({ REVIEW_THREADS: 'rev1,rev2', ADMIN_THREADS: 'adm' });
  await claim(e, 'par', 'dev-par'); await act(e, 'par', 'submit', { commit: SHA, actor: 'w' });
  const blockers = [{ branch: br('par'), state: 'pending', approved: false, descendants: 3, approved_descendants: 2 },
                    { branch: 'dev/ghost', state: 'rejected', approved: false, descendants: 1, approved_descendants: 1 }];
  const r1 = await (await hook(e, [{ id: 'ib1', kind: 'idle_blocked', pending: 5, approved_pending: 3, blockers, detail: 'x' }])).json();
  assert.equal(r1.applied, 1);
  const box = (await e.DB.prepare("SELECT owner_thread, detail, branch FROM outbox WHERE kind='idle_blocked' ORDER BY owner_thread").all()).results;
  assert.deepEqual(box.map(r => r.owner_thread).sort(), ['adm', 'rev1', 'rev2']);                       // 擋路卡只是等審查：只叫審查串＋管理者，不叫（可能已收工的）負責串
  assert.match(box[0].detail, /開發機沒有可測的卡/);
  assert.match(box[0].detail, new RegExp(br('par')));
  assert.equal(box[0].branch, br('par'));
  // 同一批擋路清單馬上又來：不重送
  const r2 = await (await hook(e, [{ id: 'ib2', kind: 'idle_blocked', pending: 5, approved_pending: 3, blockers }])).json();
  assert.equal(r2.applied, 0);
  assert.equal((await e.DB.prepare("SELECT COUNT(*) AS n FROM outbox WHERE kind='idle_blocked'").first()).n, 3);
  // 只有計數／放行變了（集合同一批）：不重送
  const r3a = await (await hook(e, [{ id: 'ib3a', kind: 'idle_blocked', pending: 4, approved_pending: 2, blockers: [{ ...blockers[0], approved: true, approved_descendants: 1 }, blockers[1]] }])).json();
  assert.equal(r3a.applied, 0);
  // 擋路卡集合變了：立即重送
  const r3 = await (await hook(e, [{ id: 'ib3', kind: 'idle_blocked', pending: 4, approved_pending: 2, blockers: [blockers[0]] }])).json();
  assert.equal(r3.applied, 1);
  // 擋路的卡被退回（要開發者修）：這時才叫它的負責串
  const r3b = await (await hook(e, [{ id: 'ib3b', kind: 'idle_blocked', pending: 4, approved_pending: 2, blockers: [{ ...blockers[0], state: 'rejected' }] }])).json();
  assert.equal(r3b.applied, 1);
  const dev = (await e.DB.prepare("SELECT owner_thread FROM outbox WHERE kind='idle_blocked' AND at>=0 ORDER BY n DESC LIMIT 4").all()).results.map(r => r.owner_thread);
  assert.ok(dev.includes('dev-par'));
  // 沒有 blockers：當過期、不處理
  const r4 = await (await hook(e, [{ id: 'ib4', kind: 'idle_blocked', pending: 4 }])).json();
  assert.equal(r4.applied, 0);
  assert.equal(r4.stale, 1);
});

test('main-red-ack：總指揮解除紅燈；清單（with=drop_checks）帶 main_red_ack，id 每次遞增；要有 actor 與寫入權杖', async () => {
  const e = mkenv();
  await hook(e, [{ id: 'k1', kind: 'loop_red', main_sha: 'deadbeefcafe1234', failed_items: [{ item: 'godot_bgm' }] }]);
  assert.ok((await (await call(e, 'GET', '/api/workflow')).json()).main_red);
  assert.equal((await call(e, 'POST', '/api/main-red-ack', { actor: '' })).status, 400);                              // 沒 actor
  assert.equal((await call(e, 'POST', '/api/main-red-ack', { actor: 'cmd' }, 'h')).status, 401);           // 排隊器權杖不能寫
  const r = await (await call(e, 'POST', '/api/main-red-ack', { actor: 'cmd', note: '誤判' })).json();
  assert.equal(r.ok, true); assert.equal(r.ack.main_sha, 'deadbeefcafe1234');
  assert.equal((await (await call(e, 'GET', '/api/workflow')).json()).main_red, null);
  const d = await (await call(e, 'GET', '/api/queue/desired?with=drop_checks', undefined, 'h')).json();
  assert.equal(d.main_red_ack.id, r.ack.id); assert.equal(d.main_red_ack.actor, 'cmd');
  const r2 = await (await call(e, 'POST', '/api/main-red-ack', { actor: 'cmd' })).json();
  assert.ok(r2.ack.id > r.ack.id);
});

test('背景閘門連續綠：loop_perf 的 result 存下，/api/perf 回 result 與 streak_green（只數 baseline、紅與已知紅歸零、result 空的略過、探測不算）', async () => {
  const e = mkenv();
  const run = (id, kind, result, sha) => hook(e, [{ id, kind: 'loop_perf', main_sha: sha, perf: { kind, result, wall_s: 10 } }]);
  await run('s0', 'baseline', 'red', 'a');
  await run('s1', 'baseline', 'green', 'b');
  await run('s2', 'loopprobe', null, 'b');          // 探測不算也不打斷
  await run('s3', 'baseline', 'green', 'b');         // 同 sha 重跑算一輪
  await run('s4', 'baseline', 'green', 'c');
  let p = await (await call(e, 'GET', '/api/perf')).json();
  assert.equal(p.streak_green, 3);
  assert.equal(p.runs[0].result, 'green'); assert.equal(p.runs[0].kind, 'baseline');
  await run('s4b', 'baseline', null, 'c');           // infra／換版砍掉的一輪：不算也不斷
  p = await (await call(e, 'GET', '/api/perf')).json();
  assert.equal(p.streak_green, 3);
  await run('s5', 'baseline', 'known_red', 'c');      // 沒新紅但有已知紅：不算綠、歸零
  p = await (await call(e, 'GET', '/api/perf')).json();
  assert.equal(p.streak_green, 0);
  await run('s6', 'baseline', 'green', 'c');
  await run('s7', 'baseline', 'red', 'c');            // 紅（含逾時）：歸零
  p = await (await call(e, 'GET', '/api/perf')).json();
  assert.equal(p.streak_green, 0);
});

test('loop-reset：看板發出重置二分的指令；清單（with=drop_checks）帶 loop_reset，id 每次遞增；要有 actor 與寫入權杖', async () => {
  const e = mkenv();
  assert.equal((await call(e, 'POST', '/api/loop-reset', { actor: '' })).status, 400);
  assert.equal((await call(e, 'POST', '/api/loop-reset', { actor: 'cmd' }, 'h')).status, 401);
  const r = await (await call(e, 'POST', '/api/loop-reset', { actor: 'cmd', note: '偶發' })).json();
  assert.equal(r.ok, true); assert.equal(r.loop_reset.actor, 'cmd');
  const d = await (await call(e, 'GET', '/api/queue/desired?with=drop_checks', undefined, 'h')).json();
  assert.equal(d.loop_reset.id, r.loop_reset.id);
  const r2 = await (await call(e, 'POST', '/api/loop-reset', { actor: 'cmd' })).json();
  assert.ok(r2.loop_reset.id > r.loop_reset.id);
});

// ---- 提早撞檔（EARLY-CONFLICT）----
test('提早撞檔：沒放行的卡收到 conflict_early → 記錄＋通知開發串，階段不變；同版本送審被拒、換版本可送', async () => {
  const e = mkenv(); await claim(e, 'ec1', 'dev-ec1');
  const r = await ev(e, 'ec1', { kind: 'conflict_early', commit: SHA, base: 'main', files: ['a.gd', 'b.py'], count: 2, detail: '現在合進 main 會撞 2 個檔：a.gd、b.py' });
  assert.equal(r.status, 200);
  assert.equal(await stageOf(e, 'ec1'), 'developing');
  const out = (await e.DB.prepare("SELECT * FROM outbox WHERE kind='conflict_early'").all()).results;
  assert.equal(out.length, 1); assert.equal(out[0].owner_thread, 'dev-ec1'); assert.match(out[0].detail, /a\.gd/);
  const bad = await act(e, 'ec1', 'submit', { commit: SHA, actor: 'w' });
  assert.equal(bad.status, 409); assert.match((await bad.json()).error, /撞檔.*a\.gd/);
  assert.equal(await stageOf(e, 'ec1'), 'developing');
  const ok = await act(e, 'ec1', 'submit', { commit: SHA2, actor: 'w' });
  assert.equal(ok.status, 200); assert.equal(await stageOf(e, 'ec1'), 'reviewing');
});

test('提早撞檔：conflict_cleared 之後同版本可以送審；已放行的卡不理 conflict_early', async () => {
  const e = mkenv(); await claim(e, 'ec2', 'dev-ec2');
  await ev(e, 'ec2', { kind: 'conflict_early', commit: SHA, base: 'main', files: ['a.gd'], count: 1 });
  await ev(e, 'ec2', { kind: 'conflict_cleared', commit: SHA, base: 'main' });
  assert.equal((await act(e, 'ec2', 'submit', { commit: SHA, actor: 'w' })).status, 200);
  const e2 = mkenv(); await approved(e2, 'ec3', 'dev-ec3');
  await ev(e2, 'ec3', { kind: 'conflict_early', commit: SHA, base: 'main', files: ['a.gd'], count: 1 });
  assert.equal((await e2.DB.prepare("SELECT count(*) AS n FROM outbox WHERE kind='conflict_early'").first()).n, 0);
  assert.equal((await e2.DB.prepare("SELECT count(*) AS n FROM meta WHERE key LIKE 'early_conflict:%'").first()).n, 0);
  assert.equal(await stageOf(e2, 'ec3'), 'selftesting');
});

test('提早撞檔：審查中的卡收到也只通知，不退回、不清送審', async () => {
  const e = mkenv(); await claim(e, 'ec4', 'dev-ec4'); await act(e, 'ec4', 'submit', { commit: SHA, actor: 'w' });
  await ev(e, 'ec4', { kind: 'conflict_early', commit: SHA, base: 'main', files: ['a.gd'], count: 1 });
  const c = await getCard(e, 'ec4');
  assert.equal(c.stage, 'reviewing'); assert.equal(c.submitted_commit, SHA);
  assert.equal((await e.DB.prepare("SELECT count(*) AS n FROM outbox WHERE kind='conflict_early'").first()).n, 1);
});

// ---- 舊放行沿用／作廢（TOOL-MERGE-DAG）----
const SHA3 = 'cde3456'.padEnd(40, '0');
test('舊放行沿用：approval_carried 記原因與新頭；合入那個新頭不發稽核告警', async () => {
  const e = mkenv(); await approved(e, 'ac1', 'dev-ac1');
  await ev(e, 'ac1', { kind: 'approval_carried', commit: SHA3, approved_sha: SHA, reason: 'clean_merge', detail: '放行之後只有乾淨併 main' });
  const logs = (await e.DB.prepare("SELECT note FROM events WHERE card_id='ac1' AND note LIKE 'approval_carried%'").all()).results;
  assert.equal(logs.length, 1); assert.match(logs[0].note, /reason=clean_merge/);
  const c = await getCard(e, 'ac1'); assert.equal(c.approved_commit, SHA);   // 放行欄位不動
  await ev(e, 'ac1', { kind: 'merged', commit: SHA3, approved_sha: SHA });
  assert.equal((await e.DB.prepare("SELECT count(*) n FROM events WHERE card_id='ac1' AND note LIKE '稽核告警%'").first()).n, 0);
  assert.equal(await stageOf(e, 'ac1'), 'merged');
});

test('舊放行作廢：approval_void 記原因碼、通知開發串；合入別的頭照樣稽核告警', async () => {
  const e = mkenv(); await approved(e, 'av1', 'dev-av1');
  await ev(e, 'av1', { kind: 'approval_void', commit: SHA3, approved_sha: SHA, reason: 'tree_differs', detail: '放行版本不能沿用（reason=tree_differs）' });
  const logs = (await e.DB.prepare("SELECT note FROM events WHERE card_id='av1' AND note LIKE 'approval_void%'").all()).results;
  assert.equal(logs.length, 1); assert.match(logs[0].note, /reason=tree_differs/);
  const out = (await e.DB.prepare("SELECT * FROM outbox WHERE kind='approval_void'").all()).results;
  assert.equal(out.length, 1); assert.equal(out[0].owner_thread, 'dev-av1');
  await ev(e, 'av1', { kind: 'merged', commit: SHA3, approved_sha: SHA });
  assert.equal((await e.DB.prepare("SELECT count(*) n FROM events WHERE card_id='av1' AND note LIKE '稽核告警%'").first()).n, 1);
});

test('舊放行沿用：沒放行的卡、放行版本對不上的事件不採信', async () => {
  const e = mkenv(); await claim(e, 'ac2', 'dev-ac2');
  await ev(e, 'ac2', { kind: 'approval_carried', commit: SHA3, approved_sha: SHA, reason: 'clean_merge' });
  const e2 = mkenv(); await approved(e2, 'ac3', 'dev-ac3');
  await ev(e2, 'ac3', { kind: 'approval_carried', commit: SHA3, approved_sha: SHA2, reason: 'clean_merge' });
  assert.equal((await e.DB.prepare("SELECT count(*) n FROM meta WHERE key LIKE 'approval_carried:%'").first()).n, 0);
  assert.equal((await e2.DB.prepare("SELECT count(*) n FROM meta WHERE key LIKE 'approval_carried:%'").first()).n, 0);
});
