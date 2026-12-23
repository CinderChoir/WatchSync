import assert from 'node:assert/strict';
import { test } from 'node:test';

const { mergeHistory, MAX_CHAT_ITEMS } = await import('../src/lib/chat.ts');

let id = 0;
const chat = (text, ts, clientId = 'bob-0001') => ({ id: ++id, kind: 'chat', nickname: 'bob', text, clientId, ts, mine: false });
const system = (text, ts) => ({ id: ++id, kind: 'system', text, ts, mine: false });
const texts = (items) => items.map((m) => m.text);

test('a reconnect fills in what was missed', () => {
  const local = [chat('one', 1), chat('two', 2)];
  const merged = mergeHistory(local, [chat('one', 1), chat('two', 2), chat('missed', 3)]);
  assert.deepEqual(texts(merged), ['one', 'two', 'missed']);
  assert.equal(merged[0], local[0], 'messages already shown are kept as they are');
});

test('missed messages go before the notice of our own return', () => {
  const local = [chat('one', 1), system('me joined', 9)];
  const history = [chat('one', 1), system('me left', 4), chat('missed', 5), system('me joined', 9)];
  assert.deepEqual(texts(mergeHistory(local, history)), ['one', 'me left', 'missed', 'me joined']);
});

test('the same words said twice are two messages', () => {
  assert.deepEqual(texts(mergeHistory([chat('lol', 1)], [chat('lol', 1), chat('lol', 2)])), ['lol', 'lol']);
});

test('nothing missed leaves the log untouched', () => {
  const local = [chat('one', 1)];
  assert.equal(mergeHistory(local, [chat('one', 1)]), local);
});

test('older messages than the server still has are kept, up to the cap', () => {
  const local = Array.from({ length: MAX_CHAT_ITEMS }, (_, i) => chat(`m${i}`, i));
  const merged = mergeHistory(local, [chat('new', 1000)]);
  assert.equal(merged.length, MAX_CHAT_ITEMS);
  assert.equal(merged[0].text, 'm1');
  assert.equal(merged.at(-1).text, 'new');
});
