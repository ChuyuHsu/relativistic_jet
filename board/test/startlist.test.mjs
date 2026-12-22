// 起跑名單的來源（STABLE-ADVANCE 補件）：修卡登記要修的紅、審查點頭；合入或放棄就不再列。
import test from 'node:test';
import assert from 'node:assert/strict';
import { handle } from '../src/worker.js';
import { fakeD1 } from './faked1.mjs';

const mkenv = (extra = {}) => ({ DB: fakeD1(), TOKEN: 't', HOOK_TOKEN: 'h', ADMIN_THREADS: 'coord', RED_ACKERS: 'rev-tool', ...extra });
const call = (e, method, path, body, token = 't') =>
  handle(new Request('http://x' + path, { method, headers: { authorization: `Bearer ${token}` }, body: body ? JSON.stringify(method === 'GET' ? body : { actor: 'tester', ...body }) : undefined }), e, {});
const hook = (e, events) => call(e, 'POST', '/hooks/queue', { events }, 'h');
const act = (e, id, a, body = {}, method = 'POST') => call(e, method, `/api/cards/${id}/${a}`, body);
const getCard = async (e, id) => (await call(e, 'GET', `/api/cards/${id}`)).json();
const startlist = async e => (await call(e, 'GET', '/api/stable/startlist')).json();
const SHA = 'abc1234'.padEnd(40, '0');
const br = id => `dev/${id.toLowerCase()}`;
let n = 0;
async function claimed(e, id) {
  await call(e, 'POST', '/api/cards', { id, title: id });
  await call(e, 'POST', '/api/claim', { id, owner: 'w', owner_thread: 'dev-' + id });
}
async function merge(e, id) {
  await act(e, id, 'submit', { commit: SHA, actor: 'w' });
  await act(e, id, 'approve', { commit: SHA, actor: 'rev' });
  await hook(e, [{ id: ++n, branch: br(id), kind: 'merged', commit: SHA, approved_sha: SHA }]);
}
// 修測試（裁定 2）：看板回的每一項多了伺服器填的 added_at，比內容時先拿掉它
const noAt = xs => xs.map(({ added_at, ...x }) => x);
const RED = [{ item: 'ob_bot', signature: 'ob_bot.*timeout', kind: 'regression', jobs: ['Jab12345'] }];

test('目的：修卡登記紅、審查點頭後出現在名單來源；卡合入就自動不見', async () => {
  const e = mkenv(); await claimed(e, 'FIX-OB');
  let c = await getCard(e, 'FIX-OB');
  assert.deepEqual([c.red_items, c.red_ack], [[], null]);
  assert.equal((await act(e, 'FIX-OB', 'red', { actor: 'red-triage', items: RED })).status, 200);
  let l = await startlist(e);
  assert.deepEqual(l.cards.map(x => [x.id, x.red_items.length, x.red_ack]), [['FIX-OB', 1, null]]);   // 沒點頭也列出來，夠不夠格由閘門判
  assert.equal((await act(e, 'FIX-OB', 'red_ack', { actor: 'rev-tool' })).status, 200);
  c = await getCard(e, 'FIX-OB');
  assert.equal(c.red_ack.by, 'rev-tool');
  assert.deepEqual(noAt(c.red_items), RED);
  assert.ok(c.events.some(x => /點頭/.test(x.note)));
  l = await startlist(e);
  assert.equal(l.cards[0].red_ack.by, 'rev-tool');
  const list = await (await call(e, 'GET', '/api/cards')).json();
  assert.equal(list.find(x => x.id === 'FIX-OB').red_ack.by, 'rev-tool');
  await merge(e, 'FIX-OB');
  assert.deepEqual((await startlist(e)).cards, []);
  assert.equal((await act(e, 'FIX-OB', 'red', { actor: 'red-triage', items: RED })).status, 409);   // 合入後不能再登記
});

test('放棄的修卡也不再列', async () => {
  const e = mkenv(); await claimed(e, 'FIX-DROP');
  await act(e, 'FIX-DROP', 'red', { actor: 'red-triage', items: RED });
  await act(e, 'FIX-DROP', 'red_ack', { actor: 'rev-tool' });
  assert.equal((await startlist(e)).cards.length, 1);
  await e.DB.prepare("UPDATE cards SET status='dropped' WHERE id=?").bind('FIX-DROP').run();
  assert.deepEqual((await startlist(e)).cards, []);
});

test('誰可以點頭：只有 RED_ACKERS 上的人；沒設就不收；不能是領卡的人或登記的人', async () => {
  const e = mkenv({ RED_ACKERS: 'rev-tool,w,red-triage' }); await claimed(e, 'FIX-A');
  assert.equal((await act(e, 'FIX-A', 'red_ack', { actor: 'rev-tool' })).status, 409);              // 還沒登記紅
  await act(e, 'FIX-A', 'red', { actor: 'red-triage', items: RED });
  assert.equal((await act(e, 'FIX-A', 'red_ack', { actor: 'someone' })).status, 403);
  assert.equal((await act(e, 'FIX-A', 'red_ack', { actor: 'w' })).status, 409);                     // 領卡的人
  assert.equal((await act(e, 'FIX-A', 'red_ack', { actor: 'red-triage' })).status, 409);            // 登記的人（紅燈串不能自己加）
  assert.equal((await act(e, 'FIX-A', 'red_ack', { actor: 'rev-tool' })).status, 200);
  const e2 = mkenv({ RED_ACKERS: '' }); await claimed(e2, 'FIX-B');
  await act(e2, 'FIX-B', 'red', { actor: 'red-triage', items: RED });
  assert.equal((await act(e2, 'FIX-B', 'red_ack', { actor: 'rev-tool' })).status, 403);
});

test('紅的內容一改，點頭就作廢；重送一樣的不作廢；撤回點頭要寫原因；DELETE 整份拿掉', async () => {
  const e = mkenv(); await claimed(e, 'FIX-C');
  await act(e, 'FIX-C', 'red', { actor: 'red-triage', items: RED });
  await act(e, 'FIX-C', 'red_ack', { actor: 'rev-tool' });
  await act(e, 'FIX-C', 'red', { actor: 'red-triage', items: RED });
  assert.equal((await getCard(e, 'FIX-C')).red_ack.by, 'rev-tool');
  await act(e, 'FIX-C', 'red', { actor: 'red-triage', items: [{ ...RED[0], signature: '.*' }] });
  assert.equal((await getCard(e, 'FIX-C')).red_ack, null);
  await act(e, 'FIX-C', 'red_ack', { actor: 'rev-tool' });
  assert.equal((await act(e, 'FIX-C', 'red_ack', {}, 'DELETE')).status, 400);
  assert.equal((await act(e, 'FIX-C', 'red_ack', { reason: '看錯' }, 'DELETE')).status, 200);
  assert.equal((await getCard(e, 'FIX-C')).red_ack, null);
  assert.equal((await act(e, 'FIX-C', 'red', {}, 'DELETE')).status, 200);
  assert.deepEqual((await startlist(e)).cards, []);
});

test('形狀不對不收：空陣列、沒項目名、重複、壞正規式、不認得的 kind', async () => {
  const e = mkenv(); await claimed(e, 'FIX-D');
  for (const items of [[], [{}], [RED[0], RED[0]], [{ item: 'x', signature: '(' }], [{ item: 'x', signature: 'x', kind: 'severe' }], 'x'])
    assert.equal((await act(e, 'FIX-D', 'red', { items })).status, 400);
  const r = await (await act(e, 'FIX-D', 'red', { items: [{ item: ' x ', signature: ' x fail ', jobs: ['J1', 'J1', ''] }] })).json();
  assert.deepEqual(noAt(r.red_items), [{ item: 'x', signature: 'x fail', kind: 'regression', jobs: ['J1'] }]);
});

test('signature 必填：沒寫、空字串、只有空白都不收，錯誤訊息寫明要填什麼（閘門也不收空的，兩邊一致）', async () => {
  const e = mkenv(); await claimed(e, 'FIX-E');
  for (const signature of [undefined, null, '', '   ']) {
    const res = await act(e, 'FIX-E', 'red', { items: [{ item: 'ob_bot', signature, jobs: ['J1'] }] });
    assert.equal(res.status, 400);
    assert.match((await res.json()).error, /沒寫 signature.*正規式.*失敗原行/);
  }
  assert.deepEqual((await startlist(e)).cards, []);
});

// TOOL-STAGING-CYCLE（裁定 1 第 6 條）：8+9 tools/dev/cycle_hook.py 打 /red 的 body 照這裡的 schema 驗。
// 下面的樣本跟 cycle_hook.py 的 RED_BODY_SAMPLE 一字不差（兩邊改一邊就要改另一邊）。
const CYCLE_HOOK_RED_BODY = { actor: 'cycle_hook', items: [{ item: 'exp_flow:netpair', signature: 'exp_flow:netpair', kind: 'flaky', jobs: ['JA', 'JB'] }] };
test('cycle_hook 開修測試卡後送的 /red body 看板收得下、原樣存', async () => {
  const e = mkenv();
  await call(e, 'POST', '/api/cards', { id: 'FIX-FLAKY-EXP-FLOW-NETPAIR', title: 'x', body: 'y', actor: 'cycle_hook' });
  const res = await call(e, 'POST', '/api/cards/FIX-FLAKY-EXP-FLOW-NETPAIR/red', CYCLE_HOOK_RED_BODY);
  assert.equal(res.status, 200);
  assert.deepEqual(noAt((await res.json()).red_items), CYCLE_HOOK_RED_BODY.items);
  assert.deepEqual(noAt((await getCard(e, 'FIX-FLAKY-EXP-FLOW-NETPAIR')).red_items), CYCLE_HOOK_RED_BODY.items);
  assert.equal((await call(e, 'POST', '/api/cards/FIX-FLAKY-EXP-FLOW-NETPAIR/red', { red_items: CYCLE_HOOK_RED_BODY.items })).status, 400);   // 舊的猜法（red_items 欄）看板不收
});

test('added_at 由伺服器填：第一次出現時填，同一項再更新兩次不變，用戶端送的不收（裁定 2）', async () => {
  const e = mkenv(); await claimed(e, 'FIX-AT');
  const it = { item: 'ob_bot', signature: 'ob_bot', kind: 'flaky', jobs: ['J1', 'J2'] };
  const r1 = await (await act(e, 'FIX-AT', 'red', { items: [{ ...it, added_at: 1 }] })).json();
  const t1 = r1.red_items[0].added_at;
  assert.equal(typeof t1, 'number'); assert.notEqual(t1, 1);
  await new Promise(r => setTimeout(r, 1100));
  const r2 = await (await act(e, 'FIX-AT', 'red', { items: [{ ...it, jobs: ['J1', 'J3'] }, { item: 'new_x', signature: 'new_x', kind: 'flaky', jobs: ['J4', 'J5'] }] })).json();
  const r3 = await (await act(e, 'FIX-AT', 'red', { items: [{ ...it, jobs: ['J1', 'J9'] }, { item: 'new_x', signature: 'new_x', kind: 'flaky', jobs: ['J4', 'J5'] }] })).json();
  assert.equal(r2.red_items[0].added_at, t1); assert.equal(r3.red_items[0].added_at, t1);
  assert.ok(r2.red_items[1].added_at >= t1); assert.equal(r3.red_items[1].added_at, r2.red_items[1].added_at);
});
