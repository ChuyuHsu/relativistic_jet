// 穩定線（STABLE-ADVANCE）：驗收記在卡的欄位上（取代手寫驗收帳），排隊器回報閘門結論。
import test from 'node:test';
import assert from 'node:assert/strict';
import { handle } from '../src/worker.js';
import { fakeD1 } from './faked1.mjs';

const mkenv = (extra = {}) => ({ DB: fakeD1(), TOKEN: 't', HOOK_TOKEN: 'h', ADMIN_THREADS: 'coord', ...extra });
const call = (e, method, path, body, token = 't') =>
  handle(new Request('http://x' + path, { method, headers: { authorization: `Bearer ${token}` }, body: body ? JSON.stringify(method === 'GET' ? body : { actor: 'tester', ...body }) : undefined }), e, {});
const hook = (e, events) => call(e, 'POST', '/hooks/queue', { events }, 'h');
const act = (e, id, a, body = {}, method = 'POST') => call(e, method, `/api/cards/${id}/${a}`, body);
const getCard = async (e, id) => (await call(e, 'GET', `/api/cards/${id}`)).json();
const SHA = 'abc1234'.padEnd(40, '0'), TARGET = 'fed9876'.padEnd(40, '0');
const br = id => `dev/${id.toLowerCase()}`;
let n = 0;
async function merged(e, id) {
  await call(e, 'POST', '/api/cards', { id, title: id });
  await call(e, 'POST', '/api/claim', { id, owner: 'w', owner_thread: 'dev-' + id });
  await act(e, id, 'submit', { commit: SHA, actor: 'w' });
  await act(e, id, 'approve', { commit: SHA, actor: 'rev' });
  await hook(e, [{ id: ++n, branch: br(id), kind: 'merged', commit: SHA, approved_sha: SHA }]);
}
const PUSHED = { kind: 'stable_advance', state: 'pushed', target: TARGET, stable_before: SHA, new_red: 0, unaccepted: 0, lag_cards: 2, oldest_min: 40,
  blockers: [], round: 'baseline#7', auto_accepted: ['AUTO-1'], ledger_line: '12-21 12:00 fed9876 baseline#7 AUTO-1、EYES-1' };

test('目的：審查看過畫面後在卡上記驗收，卡多出三個欄位；一般卡只收已合併的卡、不能是領卡的人、要寫看到什麼', async () => {
  const e = mkenv(); await merged(e, 'EYES-1');
  await call(e, 'POST', '/api/cards', { id: 'OPEN-1', title: 'x' }); await call(e, 'POST', '/api/claim', { id: 'OPEN-1', owner: 'w', owner_thread: 'd' });
  let c = await getCard(e, 'EYES-1');
  assert.deepEqual([c.accepted_merge_sha, c.accepted_job, c.accepted_by], [null, null, null]);
  assert.equal((await act(e, 'OPEN-1', 'accept', { actor: 'rev', note: 'x' })).status, 409);       // 還沒合入
  assert.equal((await act(e, 'EYES-1', 'accept', { actor: 'w', note: 'x' })).status, 409);         // 領卡的人
  assert.equal((await act(e, 'EYES-1', 'accept', { actor: 'rev' })).status, 400);                  // 沒寫看到什麼
  assert.equal((await act(e, 'EYES-1', 'accept', { actor: 'rev', job: 'Jtq123456', note: '鏡頭有跟上，沒穿模' })).status, 200);
  c = await getCard(e, 'EYES-1');
  assert.deepEqual([c.accepted_merge_sha, c.accepted_job, c.accepted_by], [SHA, 'Jtq123456', 'review']);
  assert.ok(c.events.some(x => /驗收過/.test(x.note) && /鏡頭有跟上/.test(x.note)));
  const list = await (await call(e, 'GET', '/api/cards?stage=merged')).json();
  assert.equal(list.find(x => x.id === 'EYES-1').accepted_by, 'review');
  assert.equal((await act(e, 'EYES-1', 'accept', { actor: 'rev' }, 'DELETE')).status, 400);        // 撤回要寫原因
  assert.equal((await act(e, 'EYES-1', 'accept', { actor: 'rev', reason: '看錯輪次' }, 'DELETE')).status, 200);
  assert.equal((await getCard(e, 'EYES-1')).accepted_by, null);
});

test('DIRECT 放行卡未合入也可記驗收：審查帶 merge_sha 記、進行中列表讀得到、撤回清空；一般未合併卡仍 409、缺提交 400、領卡人自記 409', async () => {
  const e = mkenv();
  const did = `DIRECT-${SHA.slice(0, 8).toUpperCase()}`;
  await call(e, 'POST', '/api/cards', { id: did, title: '直推放行' });
  await call(e, 'POST', '/api/claim', { id: did, owner: 'w', owner_thread: 'dev-direct' });
  await call(e, 'POST', '/api/cards', { id: 'OPEN-1', title: 'x' });
  await call(e, 'POST', '/api/claim', { id: 'OPEN-1', owner: 'w', owner_thread: 'd' });
  assert.equal((await act(e, 'OPEN-1', 'accept', { actor: 'rev', note: 'x' })).status, 409);      // 一般卡未合入仍不收
  assert.equal((await act(e, did, 'accept', { actor: 'rev', note: '看過' })).status, 400);          // 沒 merge_sha、卡上也沒 submitted／result commit
  assert.equal((await act(e, did, 'accept', { actor: 'w', merge_sha: SHA, job: 'Jtq123456', note: '看過' })).status, 409);  // 領卡的人不能自記
  assert.equal((await act(e, did, 'accept', { actor: 'rev', merge_sha: SHA, job: 'Jtq123456', note: '看過' })).status, 200);
  let c = await getCard(e, did);
  assert.deepEqual([c.accepted_by, c.accepted_merge_sha, c.accepted_job], ['review', SHA, 'Jtq123456']);
  assert.ok(Number.isFinite(c.accepted_at) && c.accepted_at > 0);
  const listed = (await (await call(e, 'GET', '/api/cards')).json()).find(x => x.id === did);    // 預設進行中列表（stable_gate --board 走這份）
  assert.deepEqual([listed.accepted_by, listed.accepted_merge_sha, listed.accepted_job], ['review', SHA, 'Jtq123456']);
  assert.ok(Number.isFinite(listed.accepted_at) && listed.accepted_at > 0);
  assert.equal((await act(e, did, 'accept', { actor: 'rev', reason: '記錯提交' }, 'DELETE')).status, 200);
  c = await getCard(e, did);
  assert.deepEqual([c.accepted_by, c.accepted_merge_sha, c.accepted_job, c.accepted_at], [null, null, null, null]);
});

test('DIRECT 放行卡沒帶 merge_sha 時用卡上 submitted_commit；merge_sha 非十六進位 400、短碼存原值', async () => {
  const e = mkenv();
  const sha2 = 'def5678'.padEnd(40, '0');
  const did = `DIRECT-${sha2.slice(0, 8).toUpperCase()}`;
  await call(e, 'POST', '/api/cards', { id: did, title: '直推放行' });
  await call(e, 'POST', '/api/claim', { id: did, owner: 'w', owner_thread: 'dev-direct' });
  assert.equal((await act(e, did, 'submit', { commit: sha2, actor: 'w' })).status, 200);
  assert.equal((await act(e, did, 'accept', { actor: 'rev', merge_sha: 'nothex!', note: '看過' })).status, 400);
  assert.equal((await act(e, did, 'accept', { actor: 'rev', note: '看過' })).status, 200);
  assert.equal((await getCard(e, did)).accepted_merge_sha, sha2);
  assert.equal((await act(e, did, 'accept', { actor: 'rev', reason: '改用短碼重記' }, 'DELETE')).status, 200);
  const short = sha2.slice(0, 8);
  assert.equal((await act(e, did, 'accept', { actor: 'rev', merge_sha: short, note: '看過' })).status, 200);
  assert.equal((await getCard(e, did)).accepted_merge_sha, short);
});

test('排隊器回報 stable 快轉：記前進帳、通知管理者、登記項全綠的卡自動記驗收（round），人工記過的不蓋', async () => {
  const e = mkenv(); await merged(e, 'AUTO-1'); await merged(e, 'EYES-1');
  await act(e, 'EYES-1', 'accept', { actor: 'rev', note: '看過' });
  const r = await (await hook(e, [{ id: ++n, ...PUSHED, auto_accepted: ['AUTO-1', 'EYES-1', 'NO-SUCH'] }])).json();
  assert.equal(r.applied, 1);
  const a = await getCard(e, 'AUTO-1');
  assert.deepEqual([a.accepted_by, a.accepted_merge_sha, a.accepted_job], ['round', TARGET, 'baseline#7']);
  assert.equal((await getCard(e, 'EYES-1')).accepted_by, 'review');
  const st = await (await call(e, 'GET', '/api/stable')).json();
  assert.equal(st.stable.state, 'pushed'); assert.equal(st.stable.target, TARGET);
  assert.equal(st.ledger.length, 1); assert.match(st.ledger[0].line, /baseline#7/);
  const out = (await e.DB.prepare("SELECT * FROM outbox WHERE kind='stable_advance'").all()).results;
  assert.equal(out.length, 1); assert.equal(out[0].owner_thread, 'coord');
});

test('沒過（hold）與只印不推（would_push）：只更新現況、不通知、不記驗收、不記前進帳；被拒（refused）要通知', async () => {
  const e = mkenv(); await merged(e, 'AUTO-1');
  await hook(e, [{ id: ++n, kind: 'stable_advance', state: 'hold', target: TARGET, stable_before: SHA, new_red: 1, unaccepted: 1, lag_cards: 5, oldest_min: 300, blockers: ['GB-EYES', 'exp_flow:perf'], auto_accepted: ['AUTO-1'] }]);
  let st = await (await call(e, 'GET', '/api/stable')).json();
  assert.deepEqual([st.stable.state, st.stable.lag_cards, st.stable.oldest_min], ['hold', 5, 300]);
  assert.deepEqual(st.stable.blockers, ['GB-EYES', 'exp_flow:perf']);
  await hook(e, [{ id: ++n, ...PUSHED, state: 'would_push' }]);
  assert.equal((await getCard(e, 'AUTO-1')).accepted_by, null);
  assert.equal((await (await call(e, 'GET', '/api/stable')).json()).ledger.length, 0);
  assert.equal((await e.DB.prepare("SELECT count(*) AS n FROM outbox WHERE kind='stable_advance'").first()).n, 0);
  await hook(e, [{ id: ++n, kind: 'stable_advance', state: 'refused', refused: 'nonff', target: TARGET, stable_before: SHA }]);
  assert.equal((await e.DB.prepare("SELECT count(*) AS n FROM outbox WHERE kind='stable_advance'").first()).n, 1);
});

test('格式不對的 stable_advance 不收', async () => {
  const e = mkenv();
  const r = await (await hook(e, [{ id: ++n, kind: 'stable_advance', state: 'forced', target: TARGET }, { id: ++n, kind: 'stable_advance', state: 'pushed' }])).json();
  assert.equal(r.applied, 0);
  assert.equal((await (await call(e, 'GET', '/api/stable')).json()).stable, null);
});
