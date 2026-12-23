// Loading the caption languages: what the CC menu is told when that fails.

import assert from 'node:assert/strict';
import { beforeEach, test } from 'node:test';

globalThis.window ??= globalThis;
const stored = new Map();
globalThis.localStorage = {
  getItem: (k) => stored.get(k) ?? null,
  setItem: (k, v) => stored.set(k, v),
  removeItem: (k) => stored.delete(k),
};
const { captions } = await import('../src/lib/captions.ts');
const { useStore } = await import('../src/store.ts');

const TRACK = { lang: 'de', name: 'German', kind: 'manual', url: 'https://a.example/de.vtt' };
const reply = (status, body) => new Response(typeof body === 'string' ? body : JSON.stringify(body), { status });
let requests;
let answer;
let video = 0;

beforeEach(() => {
  requests = [];
  globalThis.fetch = async (url, init) => {
    requests.push({ url, init });
    return answer();
  };
  captions.onMedia({ kind: 'youtube', source: `https://www.youtube.com/watch?v=${++video}`, start: 0, title: '' });
});
const shown = () => {
  const { captionTracks, captionsError, captionsLoading } = useStore.getState();
  return { tracks: captionTracks?.length, error: captionsError, loading: captionsLoading };
};

test('a blocked lookup says so, and opening the menu again retries', async () => {
  answer = () => reply(503, { error: 'YouTube is blocking this' });
  await captions.loadTracks();
  assert.deepEqual(shown(), { tracks: 0, error: 'YouTube is blocking this', loading: false });

  answer = () => reply(200, { tracks: [TRACK] });
  await captions.loadTracks();
  assert.deepEqual(shown(), { tracks: 1, error: null, loading: false });
});

test('a video without subtitles is an answer, not an error', async () => {
  answer = () => reply(200, { tracks: [] });
  await captions.loadTracks();
  await captions.loadTracks();
  assert.deepEqual(shown(), { tracks: 0, error: null, loading: false });
  assert.equal(requests.length, 1, 'asked once');
});

test('other failures get a general message', async () => {
  for (const bad of [() => reply(502, { error: 'subtitle listing failed' }), () => reply(502, '<html>'), () => Promise.reject(new Error('offline'))]) {
    answer = bad;
    await captions.loadTracks();
    assert.equal(shown().error, 'Subtitles could not be loaded — try again later.');
  }
});

test('the video link travels in the body, not in the address', async () => {
  answer = () => reply(200, { tracks: [] });
  await captions.loadTracks();
  assert.equal(requests[0].url, '/api/subtitles');
  assert.equal(requests[0].init.method, 'POST');
  assert.match(JSON.parse(requests[0].init.body).url, /watch\?v=/);
});
