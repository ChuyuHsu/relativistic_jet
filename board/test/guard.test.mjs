// 護欄檔閘門（GUARD-FILES）：排隊器回報 card_class → 看板標示、通知、簽核；擋與免放行兩個開關預設關。
import test from 'node:test';
import assert from 'node:assert/strict';
import { handle } from '../src/worker.js';
import { fakeD1 } from './faked1.mjs';

const mkenv = (extra = {}) => ({ DB: fakeD1(), TOKEN: 't', HOOK_TOKEN: 'h', ...extra });
const call = (e, method, path, body, token = 't') =>
  handle(new Request('http://x' + path, { method, headers: { authorization: `Bearer ${token}` }, body: body ? JSON.stringify(method === 'GET' ? body : { actor: 'tester', ...body }) : undefined }), e, {});
const hook = (e, events) => call(e, 'POST', '/hooks/queue', { events }, 'h');
const act = (e, id, a, body = {}) => call(e, 'POST', `/api/cards/${id}/${a}`, body);
const getCard = async (e, id) => (await call(e, 'GET', `/api/cards/${id}`)).json();
const SHA = 'abc1234'.padEnd(40, '0'), SHA2 = 'bcd2345'.padEnd(40, '0');
const br = id => `dev/${id.toLowerCase()}`;
let n = 0;
const ev = (e, id, o) => hook(e, [{ id: ++n, branch: br(id), ...o }]);
async function claim(e, id) {
  await call(e, 'POST', '/api/cards', { id, title: id });
  return (await call(e, 'POST', '/api/claim', { id, owner: 'w', owner_thread: 'dev-' + id })).json();
}
const GUARD = { kind: 'card_class', commit: SHA, card_kind: 'tool', guard: true, count: 1,
  files: [{ path: 'tests/perf_budget.json', group: '基準與門檻', why: '改了（+1 −1）' }], thresholds: ['tests/perf_budget.json：seg2.fps_min 30→20'] };
const PLAIN = { kind: 'card_class', commit: SHA, card_kind: 'general', guard: false, count: 0, files: [], thresholds: [] };
const desired = async e => (await call(e, 'GET', '/api/queue/desired', null, 'h')).json();
const entry = async (e, id) => (await desired(e)).find(x => x.branch === br(id));

test('目的：故意改門檻的假卡被標成護欄卡，卡上看得到檔名與前後值，審查串收到通知，階段不變', async () => {
  const e = mkenv({ REVIEWER_THREADS: 'rev-thread' }); await claim(e, 'g1');
  const before = (await getCard(e, 'g1')).stage;
  const r = await (await ev(e, 'g1', GUARD)).json();
  assert.equal(r.applied, 1);
  const c = await getCard(e, 'g1');
  assert.equal(c.stage, before);
  assert.equal(c.guard.guard, true);
  assert.equal(c.guard.files[0].path, 'tests/perf_budget.json');
  assert.match(c.guard.thresholds[0], /30→20/);
  assert.ok(c.events.some(x => /護欄卡/.test(x.note)));
  const out = (await e.DB.prepare("SELECT * FROM outbox WHERE kind='guard_card'").all()).results;
  assert.equal(out.length, 1);
  assert.match(out[0].detail, /perf_budget/);
  const listed = await (await call(e, 'GET', '/api/cards?guard=1')).json();
  assert.deepEqual(listed.map(x => x.id), ['g1']);
});

test('一般卡回報沒碰護欄檔：不通知、清單 ?guard=1 不列；同一版本重送不重複通知', async () => {
  const e = mkenv(); await claim(e, 'p1'); await claim(e, 'g2');
  await ev(e, 'p1', PLAIN); await ev(e, 'g2', GUARD); await ev(e, 'g2', GUARD);
  assert.equal((await getCard(e, 'p1')).guard.guard, false);
  assert.equal((await e.DB.prepare("SELECT count(*) AS n FROM outbox WHERE kind='guard_card'").first()).n, 1);
  assert.deepEqual((await (await call(e, 'GET', '/api/cards?guard=1')).json()).map(x => x.id), ['g2']);
  assert.equal((await getCard(e, 'p1')).events.filter(x => /護欄/.test(x.note)).length, 0);
});

test('沒量到不算過：guard 不是布林（分類壞了）記成 null，當護欄卡列出來、照樣通知', async () => {
  const e = mkenv(); await claim(e, 'u1');
  await ev(e, 'u1', { kind: 'card_class', commit: SHA, guard: undefined, detail: '分類指令回傳碼 2' });
  const c = await getCard(e, 'u1');
  assert.equal(c.guard.guard, null);
  assert.equal((await e.DB.prepare("SELECT count(*) AS n FROM outbox WHERE kind='guard_card'").first()).n, 1);
  assert.equal((await (await call(e, 'GET', '/api/cards?guard=1')).json()).length, 1);
});

test('預設（只標示）：護欄卡照舊放行、照舊進排隊器清單', async () => {
  const e = mkenv(); await claim(e, 'g3'); await ev(e, 'g3', GUARD);
  await act(e, 'g3', 'submit', { commit: SHA, actor: 'w' });
  assert.equal((await act(e, 'g3', 'approve', { commit: SHA, actor: 'rev' })).status, 200);
  assert.equal((await entry(e, 'g3')).approved_sha, SHA);
});

test('簽護欄卡：版本要對、不能是領卡的人、有名單時只收名單上的人；簽了卡上看得到', async () => {
  const e = mkenv({ GUARD_SIGNERS: 'opus-high' }); await claim(e, 'g4'); await claim(e, 'p4');
  await ev(e, 'g4', GUARD); await ev(e, 'p4', PLAIN);
  assert.equal((await act(e, 'p4', 'guard-sign', { commit: SHA, actor: 'opus-high' })).status, 409);   // 不是護欄卡
  assert.equal((await act(e, 'g4', 'guard-sign', { commit: SHA2, actor: 'opus-high' })).status, 409);  // 版本不對
  assert.equal((await act(e, 'g4', 'guard-sign', { commit: SHA, actor: 'w' })).status, 409);           // 領卡的人
  assert.equal((await act(e, 'g4', 'guard-sign', { commit: SHA, actor: 'rev' })).status, 403);         // 不在名單
  assert.equal((await act(e, 'g4', 'guard-sign', { commit: SHA, actor: 'opus-high' })).status, 200);
  assert.equal((await getCard(e, 'g4')).guard.signed.by, 'opus-high');
  await ev(e, 'g4', { ...GUARD, commit: SHA2 });                                                      // 換了版本：舊簽核不算
  assert.equal((await getCard(e, 'g4')).guard.signed, null);
});

test('擋的開關（GUARD_GATE=block，預設關）：護欄卡沒簽不把放行交給排隊器，簽了才給；一般卡要等排隊器回報過才給', async () => {
  const e = mkenv({ GUARD_GATE: 'block' }); await claim(e, 'g5'); await claim(e, 'p5'); await claim(e, 'x5');
  for (const id of ['g5', 'p5', 'x5']) { await act(e, id, 'submit', { commit: SHA, actor: 'w' }); await act(e, id, 'approve', { commit: SHA, actor: 'rev' }); }
  await ev(e, 'g5', { ...GUARD, approved_sha: SHA }); await ev(e, 'p5', { ...PLAIN, approved_sha: SHA });
  assert.equal((await entry(e, 'g5')).approved_sha, undefined);     // 護欄卡沒簽：先不給
  assert.equal((await entry(e, 'p5')).approved_sha, SHA);           // 沒碰護欄檔：照給
  assert.equal((await entry(e, 'x5')).approved_sha, undefined);     // 排隊器還沒回報：不算過
  await act(e, 'g5', 'guard-sign', { commit: SHA, actor: 'opus' });
  assert.equal((await entry(e, 'g5')).approved_sha, SHA);
  assert.equal((await getCard(e, 'g5')).stage, (await getCard(e, 'p5')).stage);   // 卡片階段不因為擋而改
});

test('免放行（AUTO_APPROVE_UNGUARDED=1，預設關）：沒碰護欄檔的一般卡送審就自動放行；護欄卡、工具卡、判不出來的照舊等人', async () => {
  const e = mkenv({ AUTO_APPROVE_UNGUARDED: '1' });
  for (const id of ['a1', 'a2', 'a3', 'a4', 'a5']) await claim(e, id);
  await ev(e, 'a1', PLAIN);                                                   // 先回報、後送審
  await act(e, 'a1', 'submit', { commit: SHA, actor: 'w' });
  let c = await getCard(e, 'a1');
  assert.equal(c.approved_commit, SHA); assert.equal(c.approved_by, 'auto:unguarded');
  assert.equal((await entry(e, 'a1')).approved_sha, SHA);
  await act(e, 'a2', 'submit', { commit: SHA, actor: 'w' });                  // 先送審、後回報
  assert.equal((await getCard(e, 'a2')).approved_commit, null);
  await ev(e, 'a2', PLAIN);
  assert.equal((await getCard(e, 'a2')).approved_commit, SHA);
  await ev(e, 'a3', GUARD); await act(e, 'a3', 'submit', { commit: SHA, actor: 'w' });            // 護欄卡
  assert.equal((await getCard(e, 'a3')).approved_commit, null);
  await ev(e, 'a4', { ...PLAIN, card_kind: 'tool' }); await act(e, 'a4', 'submit', { commit: SHA, actor: 'w' });   // 工具卡照舊全審
  assert.equal((await getCard(e, 'a4')).approved_commit, null);
  await ev(e, 'a5', PLAIN); await act(e, 'a5', 'submit', { commit: SHA2, actor: 'w' });           // 回報的不是送審的版本
  assert.equal((await getCard(e, 'a5')).approved_commit, null);
});

test('免放行預設關：沒設開關時一般卡照舊要人放行', async () => {
  const e = mkenv(); await claim(e, 'n1'); await ev(e, 'n1', PLAIN);
  await act(e, 'n1', 'submit', { commit: SHA, actor: 'w' });
  assert.equal((await getCard(e, 'n1')).approved_commit, null);
});
