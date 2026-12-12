import test from 'node:test';
import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import vm from 'node:vm';
import { handle } from '../src/worker.js';
import { fakeD1 } from './faked1.mjs';

const env = () => ({ DB: fakeD1(), TOKEN: 't', READ_TOKEN: 'rd' });
const call = (e, method, path, body, token = 't') =>
  handle(new Request('http://x' + path, { method, headers: { authorization: `Bearer ${token}` }, body: body ? JSON.stringify(body) : undefined }), e);

test('progress-note：寫了讀得回，key 白名單、長度上限、沒權杖 401', async () => {
  const e = env();
  assert.equal((await call(e, 'POST', '/api/progress-note', { actor: 'a', key: 'focus', text: '重點一句' })).status, 200);
  assert.equal((await call(e, 'POST', '/api/progress-note', { actor: 'a', key: 'release', text: 'abc1234 build 9' })).status, 200);
  const g = await (await call(e, 'GET', '/api/progress-note', undefined, 'rd')).json();
  assert.equal(g.focus.text, '重點一句'); assert.equal(g.focus.actor, 'a'); assert.ok(g.focus.updated_at);
  assert.equal(g.release.text, 'abc1234 build 9'); assert.equal(g.waiting_user, null);
  assert.equal((await call(e, 'POST', '/api/progress-note', { actor: 'a', key: 'other', text: 'x' })).status, 400);
  assert.equal((await call(e, 'POST', '/api/progress-note', { actor: 'a', key: 'focus', text: '字'.repeat(200) })).status, 200);
  assert.equal((await call(e, 'POST', '/api/progress-note', { actor: 'a', key: 'focus', text: '字'.repeat(201) })).status, 400);
  assert.equal((await call(e, 'POST', '/api/progress-note', { key: 'focus', text: 'x' })).status, 400);
  assert.equal((await call(e, 'POST', '/api/progress-note', { actor: 'a', key: 'focus', text: 'x' }, 'bad')).status, 401);
  assert.equal((await call(e, 'POST', '/api/progress-note', { actor: 'a', key: 'focus', text: 'x' }, 'rd')).status, 401);
  assert.equal((await call(e, 'GET', '/api/progress-note', undefined, 'bad')).status, 401);
});

// 頁面：用假資料跑 render，數六塊與卡行
function page() {
  const html = readFileSync(new URL('../public/progress.html', import.meta.url), 'utf8');
  const els = {};
  for (const id of ['at', 'cards', 'main', 'jobs', 'release', 'focus', 'waiting', 'b-waiting']) els[id] = { innerHTML: '', textContent: '', hidden: id === 'b-waiting' };
  const ctx = { module: {}, document: { getElementById: id => els[id] }, localStorage: { getItem: () => '', setItem() {} }, location: { hash: '', pathname: '/progress', search: '' }, history: { replaceState() {} }, URLSearchParams, Date, Math, Promise, Infinity };
  vm.createContext(ctx);
  vm.runInContext(html.match(/<script>([\s\S]*)<\/script>/)[1] + ';this.render=render;', ctx);
  return { els, render: ctx.render };
}
const N = 1000000;
const fake = (n, notes) => ({
  cards: Array.from({ length: n }, (_, i) => ({ id: 'C' + i, title: '假卡標題'.repeat(8), stage: i % 2 ? 'reviewing' : 'developing', submitted_at: N - 60 * (i * 10), claimed_at: N - 60 * (i * 10), created_at: N - 99999 })).concat([{ id: 'M', stage: 'merged' }]),
  workflow: { loop: { state: 'green', main_sha: 'abcdef1234567', last_run_at: N - 600, last_result: 'green' } },
  perf: { streak_green: 3 }, jobs: [{ status: 'queued', created_at: N - 300 }, { status: 'running', created_at: N - 100 }], notes,
});

test('頁面六塊：有等使用者的事時六塊都有內容，卡數對得上、超過 30 分標紅', () => {
  const { els, render } = page();
  render(fake(5, { release: { text: 'r', updated_at: N }, focus: { text: 'f', updated_at: N }, waiting_user: { text: 'w', updated_at: N } }), N);
  assert.equal((els.cards.innerHTML.match(/card-row/g) || []).length, 5);
  assert.equal((els.cards.innerHTML.match(/ late/g) || []).length, 1);   // 只有停 40 分那張
  assert.match(els.main.innerHTML, /abcdef123/); assert.match(els.main.innerHTML, /連綠 <b>3/);
  assert.match(els.jobs.innerHTML, /排隊 <b>1<\/b>　跑著 <b>1<\/b>　最舊等 <b>5<\/b>/);
  assert.match(els.release.innerHTML, /^r /); assert.match(els.focus.innerHTML, /^f /);
  assert.equal(els['b-waiting'].hidden, false); assert.match(els.waiting.innerHTML, /^w /);
});

test('頁面：超過 8 張只列 8 張加「還有 N 張」；沒有等使用者的事就藏起第 6 塊', () => {
  const { els, render } = page();
  render(fake(11, {}), N);
  assert.equal((els.cards.innerHTML.match(/card-row/g) || []).length, 8);
  assert.match(els.cards.innerHTML, /還有 3 張/);
  assert.equal(els['b-waiting'].hidden, true);
});

test('頁面排序：審查中→自測→退回→做中，同階段最近有動的在前；待認領只一行總數', () => {
  const { els, render } = page();
  const c = (id, stage, t) => ({ id, stage, title: id, updated_at: N - t, submitted_at: N - t, claimed_at: N - t, phase_at: N - t, rejected_at: N - t, created_at: N - t });
  const cards = [c('D1', 'developing', 900), c('N1', 'new', 10), c('R2', 'reviewing', 500), c('X1', 'rejected', 50), c('D2', 'developing', 60), c('N2', 'new', 20),
    c('S1', 'selftesting', 3000), c('N3', 'new', 30), c('R1', 'reviewing', 100), c('D3', 'developing', 9000), c('N4', 'new', 40), c('N5', 'new', 50), c('N6', 'new', 60)];
  render({ ...fake(0, {}), cards }, N);
  const ids = [...els.cards.innerHTML.matchAll(/<b>([^<]*)<\/b>/g)].map(m => m[1]);
  assert.deepEqual(ids, ['R1', 'R2', 'S1', 'X1', 'D2', 'D1', 'D3']);
  assert.match(els.cards.innerHTML, /待認領 6 張/);
  assert.doesNotMatch(els.cards.innerHTML, /還有/);
});

test('頁面：只有待認領時不寫「沒有進行中的卡」，只寫總數', () => {
  const { els, render } = page();
  render({ ...fake(0, {}), cards: [{ id: 'N', stage: 'new', created_at: N }] }, N);
  assert.equal((els.cards.innerHTML.match(/card-row/g) || []).length, 0);
  assert.match(els.cards.innerHTML, /待認領 1 張/);
});
