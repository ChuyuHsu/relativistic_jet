import test from 'node:test';
import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import { handle } from '../src/worker.js';

import { fakeD1 } from './faked1.mjs';
const env = () => ({ DB: fakeD1(), TOKEN: 't' });
const call = (e, method, path, body, token = 't') =>
  handle(new Request('http://x' + path, { method, headers: { authorization: `Bearer ${token}` }, body: body ? JSON.stringify(method === 'GET' ? body : { actor: 'tester', ...body }) : undefined }), e);
const mk = (e, id, priority = 100, area = '') => call(e, 'POST', '/api/cards', { id, title: id, priority, area });

test('沒權杖不能寫也不能讀；READ_TOKEN 只能讀', async () => {
  const e = { ...env(), READ_TOKEN: 'rd' };
  assert.equal((await call(e, 'POST', '/api/cards', { id: 'a', title: 'a' }, 'bad')).status, 401);
  assert.equal((await call(e, 'GET', '/api/cards', undefined, 'bad')).status, 401);
  assert.equal((await handle(new Request('http://x/api/cards'), e)).status, 401);
  assert.equal((await call(e, 'GET', '/api/cards/x/tests', undefined, 'bad')).status, 401);
  assert.equal((await call(e, 'GET', '/api/cards', undefined, 'rd')).status, 200);
  assert.equal((await call(e, 'POST', '/api/cards', { id: 'a', title: 'a' }, 'rd')).status, 401);
  assert.equal((await call(e, 'GET', '/api/cards')).status, 200);
});

test('建立、重複 id 回 409', async () => {
  const e = env();
  assert.equal((await mk(e, 'c1')).status, 201);
  assert.equal((await mk(e, 'c1')).status, 409);
});

test('建立時資料庫出其他錯誤：回 500 與原因，不能誤報「id 已存在」', async () => {
  const e = env();
  const real = e.DB.prepare.bind(e.DB);
  e.DB.prepare = (sql) => {
    if (/^INSERT INTO cards\(/.test(sql)) return { bind: () => ({ run: async () => { throw new Error('D1_ERROR: transient'); } }) };
    return real(sql);
  };
  const r = await mk(e, 'fresh');
  assert.equal(r.status, 500);
  assert.match((await r.json()).error, /建立失敗/);
});

test('依優先序認領，同一張只有一人拿到', async () => {
  const e = env();
  await mk(e, 'low', 200); await mk(e, 'high', 1);
  const a = await (await call(e, 'POST', '/api/claim', { owner: 'A' })).json();
  assert.equal(a.id, 'high');
  const b = await (await call(e, 'POST', '/api/claim', { owner: 'B' })).json();
  assert.equal(b.id, 'low');
  assert.equal((await call(e, 'POST', '/api/claim', { owner: 'C' })).status, 404);
});

test('指定 id 搶同一張：第二個 409', async () => {
  const e = env();
  await mk(e, 'x');
  const rs = await Promise.all([call(e, 'POST', '/api/claim', { id: 'x', owner: 'A' }), call(e, 'POST', '/api/claim', { id: 'x', owner: 'B' })]);
  assert.deepEqual(rs.map(r => r.status).sort(), [200, 409]);
});

test('依區域認領', async () => {
  const e = env();
  await mk(e, 'm1', 1, 'map'); await mk(e, 'u1', 2, 'ui');
  const r = await (await call(e, 'POST', '/api/claim', { owner: 'A', area: 'ui' })).json();
  assert.equal(r.id, 'u1');
});

test('PATCH status 只能是還卡 open 或放棄 dropped；放棄是結局；還卡保留分支名', async () => {
  const e = env();
  await mk(e, 'c');
  assert.equal((await call(e, 'PATCH', '/api/cards/c', { status: 'merged' })).status, 400);
  assert.equal((await call(e, 'PATCH', '/api/cards/c', { status: 'claimed' })).status, 400);
  const c1 = await (await call(e, 'POST', '/api/claim', { id: 'c', owner: 'A', branch: 'ignored' })).json();
  assert.equal(c1.branch, 'dev/c');                                          // 分支名由看板給，不收呼叫端的
  assert.equal((await call(e, 'PATCH', '/api/cards/c', { branch: 'x' })).status, 400);
  const o = await (await call(e, 'PATCH', '/api/cards/c', { status: 'open' })).json();
  assert.deepEqual([o.stage, o.owner, o.branch], ['new', null, 'dev/c']);    // 還卡：清負責人，分支名保留
  assert.equal((await call(e, 'PATCH', '/api/cards/c', { status: 'open' })).status, 200);   // 重送：結果一樣
  const c2 = await (await call(e, 'POST', '/api/claim', { id: 'c', owner: 'B' })).json();
  assert.equal(c2.branch, 'dev/c');                                          // 重領拿到同一條
  assert.equal((await call(e, 'PATCH', '/api/cards/c', { status: 'dropped', discard_reason: '測試用：這張卡本身不再需要' })).status, 200);
  assert.equal((await call(e, 'PATCH', '/api/cards/c', { status: 'dropped', discard_reason: '測試用：這張卡本身不再需要' })).status, 200);
  assert.equal((await call(e, 'PATCH', '/api/cards/c', { status: 'open' })).status, 409);   // 放棄後任何動作都拒絕
});

test('通用匯入：略過重複與不合法', async () => {
  const e = env();
  const r = await (await call(e, 'POST', '/api/import', { cards: [{ id: 'a', title: 'A', status: 'claimed' }, { id: 'a', title: 'A2' }, { title: 'x' }, { id: 'b', title: 'B', status: 'zzz' }] })).json();
  assert.deepEqual(r, { added: 1, skipped: 3 });
});

// TOOL-BOARD-DOC-MERGED-CLAIM：純文件卡收 merged＋審查認領欄
const SHA40 = '0123456789abcdef0123456789abcdef01234567';
const SHA40B = 'fedcba9876543210fedcba9876543210fedcba98';
const getCardBdm = async (e, id) => (await call(e, 'GET', `/api/cards/${id}`)).json();
async function reviewingCard(e, id, owner = 'dev-a') {
  await mk(e, id);
  await call(e, 'POST', '/api/claim', { id, owner });
  const sub = await call(e, 'POST', `/api/cards/${id}/submit`, { commit: SHA40, actor: owner });
  assert.equal(sub.status, 200);
  const c = await getCardBdm(e, id);
  assert.equal(c.stage, 'reviewing');
  return c;
}

test('BDM 純文件卡：無分支 open／claimed 加 40 碼 hash 收 merged；有分支 409、壞 hash 400、審查中 409', async () => {
  const e = env();
  await mk(e, 'docopen');
  assert.equal((await call(e, 'PATCH', '/api/cards/docopen', { status: 'merged', merged_commit: 'xyz', actor: 'OpusHigh' })).status, 400);
  assert.equal((await call(e, 'PATCH', '/api/cards/docopen', { status: 'merged', merged_commit: 'abc1234', actor: 'OpusHigh' })).status, 400);
  const ok = await call(e, 'PATCH', '/api/cards/docopen', { status: 'merged', merged_commit: SHA40, actor: 'OpusHigh' });
  assert.equal(ok.status, 200);
  const okBody = await ok.json();
  assert.deepEqual([okBody.status, okBody.phase, okBody.stage], ['merged', 'merged', 'merged']);
  const evNotes = (await getCardBdm(e, 'docopen')).events.map(x => x.note).join('\n');
  assert.match(evNotes, new RegExp(`純文件直推 main ${SHA40.slice(0, 9)}`));
  const mergedList = await (await call(e, 'GET', '/api/cards?stage=merged')).json();
  assert.ok(mergedList.some(c => c.id === 'docopen'));
  assert.equal((await call(e, 'PATCH', '/api/cards/docopen', { status: 'merged', merged_commit: SHA40, actor: 'OpusHigh' })).status, 409);   // 已 merged 再收也 409
  await call(e, 'POST', '/api/import', { cards: [{ id: 'docclaimed', title: '純文件卡', status: 'claimed' }] });
  const ok2 = await call(e, 'PATCH', '/api/cards/docclaimed', { status: 'merged', merged_commit: SHA40B, actor: 'coordinator' });
  assert.equal(ok2.status, 200);
  assert.equal((await ok2.json()).stage, 'merged');
  console.log('BDM doc_merged=ok');
  await mk(e, 'branched');
  await call(e, 'POST', '/api/claim', { id: 'branched', owner: 'A' });
  const br = await call(e, 'PATCH', '/api/cards/branched', { status: 'merged', merged_commit: SHA40, actor: 'OpusHigh' });
  assert.equal(br.status, 409);
  assert.match((await br.json()).error, /有分支的卡由排隊器收 merged/);
  console.log(`BDM branch_merged=${br.status}`);
  await call(e, 'POST', '/api/import', { cards: [{ id: 'docrev', title: '審查中卡', status: 'claimed' }] });
  assert.equal((await call(e, 'POST', '/api/cards/docrev/submit', { commit: SHA40, actor: 'dev-a' })).status, 200);
  assert.equal((await getCardBdm(e, 'docrev')).stage, 'reviewing');
  assert.equal((await call(e, 'PATCH', '/api/cards/docrev', { status: 'merged', merged_commit: SHA40, actor: 'OpusHigh' })).status, 409);
});

test('BDM 審查認領：空欄認領、同人再認領、別人搶 409 帶認領人與分鐘、放行清空', async () => {
  const e = env();
  const c = await reviewingCard(e, 'rev1');
  assert.deepEqual([c.reviewer, c.reviewer_at, c.reviewer_unclaimed], [null, null, true]);
  const list = await (await call(e, 'GET', '/api/cards?stage=reviewing')).json();
  const inList = list.find(x => x.id === 'rev1');
  assert.deepEqual([inList.reviewer, inList.reviewer_unclaimed], [null, true]);
  const claim1 = await call(e, 'PATCH', '/api/cards/rev1', { reviewer: 'OpenCode-Session4', actor: 'OpenCode-Session4' });
  assert.equal(claim1.status, 200);
  const c1 = await claim1.json();
  assert.equal(c1.reviewer, 'OpenCode-Session4');
  assert.ok(c1.reviewer_at > 0);
  assert.equal(c1.reviewer_unclaimed, false);
  assert.match((await getCardBdm(e, 'rev1')).events.map(x => x.note).join('\n'), /認領審查 OpenCode-Session4/);
  assert.equal((await call(e, 'PATCH', '/api/cards/rev1', { reviewer: 'OpenCode-Session4', actor: 'OpenCode-Session4' })).status, 200);   // 同一個人再認領也行
  const steal = await call(e, 'PATCH', '/api/cards/rev1', { reviewer: '審查串X', actor: '審查串X' });
  assert.equal(steal.status, 409);
  const stealBody = await steal.json();
  assert.match(stealBody.error, /OpenCode-Session4/);
  assert.match(stealBody.error, /認領 \d+ 分鐘/);
  const ap = await call(e, 'POST', '/api/cards/rev1/approve', { commit: SHA40, actor: 'rev-b' });
  assert.equal(ap.status, 200);
  const after = await ap.json();
  assert.deepEqual([after.stage, after.reviewer, after.reviewer_at], ['selftesting', null, null]);
  console.log('BDM claim=ok');
});

test('BDM 審查認領：OpusHigh／協調者設定／名冊總指揮可覆蓋；放手、退回與重送清空、非審查中 409、progress 頁標示', async () => {
  const e = { ...env(), GRANT_ACTORS: 'boss-coord' };
  await reviewingCard(e, 'rev2');
  assert.equal((await call(e, 'PATCH', '/api/cards/rev2', { reviewer: 'OpenCode-Session4', actor: 'OpenCode-Session4' })).status, 200);
  const ov1 = await call(e, 'PATCH', '/api/cards/rev2', { reviewer: 'OpenCode-Session9', actor: 'OpusHigh' });
  assert.equal(ov1.status, 200);
  assert.equal((await ov1.json()).reviewer, 'OpenCode-Session9');
  assert.match((await getCardBdm(e, 'rev2')).events.map(x => x.note).join('\n'), /覆蓋 OpenCode-Session4，由 OpusHigh 覆蓋/);
  assert.equal((await call(e, 'PATCH', '/api/cards/rev2', { reviewer: '審查串Y', actor: 'boss-coord' })).status, 200);   // GRANT_ACTORS 名單上的協調者可覆蓋
  assert.equal((await call(e, 'PATCH', '/api/cards/rev2', { reviewer: '別人', actor: '別人' })).status, 409);
  const rel = await call(e, 'PATCH', '/api/cards/rev2', { reviewer: null, actor: '路人' });
  assert.equal(rel.status, 200);
  assert.deepEqual([(await rel.json()).reviewer, (await getCardBdm(e, 'rev2')).reviewer_unclaimed], [null, true]);
  assert.equal((await call(e, 'PATCH', '/api/cards/rev2', { reviewer: 'OpenCode-Session4', actor: 'OpenCode-Session4' })).status, 200);
  const rj = await call(e, 'POST', '/api/cards/rev2/reject', { reason: '要補測試', actor: 'rev-b' });
  assert.equal(rj.status, 200);
  const rjBody = await rj.json();
  assert.deepEqual([rjBody.stage, rjBody.reviewer, rjBody.reviewer_at], ['rejected', null, null]);
  assert.equal((await call(e, 'POST', '/api/cards/rev2/submit', { commit: SHA40B, actor: 'dev-a' })).status, 200);
  assert.equal((await call(e, 'PATCH', '/api/cards/rev2', { reviewer: 'OpenCode-Session4', actor: 'OpenCode-Session4' })).status, 200);
  const resub = await call(e, 'POST', '/api/cards/rev2/submit', { commit: SHA40, actor: 'dev-a' });
  assert.equal(resub.status, 200);
  assert.equal((await resub.json()).reviewer, null);   // 重送新版本清空認領
  assert.equal((await call(e, 'PATCH', '/api/cards/rev2', { reviewer: 'OpenCode-Session4', actor: 'OpenCode-Session4' })).status, 200);
  const sameResub = await call(e, 'POST', '/api/cards/rev2/submit', { commit: SHA40, actor: 'dev-a' });
  assert.equal(sameResub.status, 200);
  assert.equal((await sameResub.json()).reviewer, null);   // 同一版本重送也清空認領
  await mk(e, 'devonly');
  await call(e, 'POST', '/api/claim', { id: 'devonly', owner: 'dev-a' });
  assert.equal((await call(e, 'PATCH', '/api/cards/devonly', { reviewer: 'OpenCode-Session4', actor: 'OpenCode-Session4' })).status, 409);   // 非 reviewing 不能認領
  const e2 = env();
  assert.equal((await call(e2, 'POST', '/api/roster', { actor: 'cmd-thread', roster: { commander: 'cmd-thread', reviewers: [{ name: 'r', thread: 'rev-thread', letters: '*' }], devs: [], others: [], messengers: [] } })).status, 200);
  await reviewingCard(e2, 'rev3');
  assert.equal((await call(e2, 'PATCH', '/api/cards/rev3', { reviewer: 'OpenCode-Session4', actor: 'OpenCode-Session4' })).status, 200);
  assert.equal((await call(e2, 'PATCH', '/api/cards/rev3', { reviewer: '總指揮接手', actor: 'cmd-thread' })).status, 200);   // 名冊總指揮串可覆蓋
  const html = readFileSync(new URL('../public/progress.html', import.meta.url), 'utf8');
  assert.match(html, /c\.reviewer/);
  assert.match(html, /未認領/);
});
