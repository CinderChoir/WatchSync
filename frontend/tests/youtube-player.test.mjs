// YouTubePlayer: telling the viewer's own actions from everything else that
// makes the IFrame player change state. The fake below raises the events the
// real one does; positions only change when a test (or a seek) moves them.

import assert from 'node:assert/strict';
import { afterEach, beforeEach, describe, mock, test } from 'node:test';

globalThis.window ??= globalThis;
globalThis.document ??= { visibilityState: 'visible' };
if (!globalThis.navigator) globalThis.navigator = { language: 'en' };
const { YouTubePlayer } = await import('../src/sync/players/YouTubePlayer.ts');

const S = { UNSTARTED: -1, ENDED: 0, PLAYING: 1, PAUSED: 2, BUFFERING: 3, CUED: 5 };
let yt;

class FakeYT {
  time = 0;
  rate = 1;
  state = S.UNSTARTED;
  /** How long a seek buffers before playback goes on. */
  seekMs = 600;
  constructor(_id, opts) {
    this.on = opts.events;
    yt = this;
  }
  set(state) {
    this.state = state;
    this.on.onStateChange({ data: state });
  }
  /** Let the video run. */
  run(ms) {
    for (let left = ms; left > 0; left -= 50) {
      if (this.state === S.PLAYING) this.time += 0.05 * this.rate;
      mock.timers.tick(50);
    }
  }
  /** What a seek does to the player, whoever asked for it. */
  seek(t) {
    if (this.state === S.PAUSED) {
      this.time = t; // no event at all
      return;
    }
    setTimeout(() => {
      this.time = t;
      this.set(S.BUFFERING);
    }, 40);
    setTimeout(() => this.state === S.BUFFERING && this.set(S.PLAYING), this.seekMs);
  }
  seekTo(t) {
    this.seek(t);
  }
  playVideo() {
    if (this.state !== S.PLAYING && this.state !== S.BUFFERING) setTimeout(() => this.set(S.PLAYING), 30);
  }
  pauseVideo() {
    // Nothing to pause yet: a pending autoplay still starts afterwards.
    if (this.state === S.UNSTARTED) return;
    if (this.state !== S.PAUSED) setTimeout(() => this.set(S.PAUSED), 30);
  }
  getCurrentTime() { return this.time; }
  getPlaybackRate() { return this.rate; }
  setPlaybackRate(r) { this.rate = r; }
  getPlayerState() { return this.state; }
  getVideoData() { return { title: 't' }; }
  isMuted() { return false; }
  mute() {}
  unMute() {}
  destroy() {}
}
globalThis.YT = { Player: FakeYT, PlayerState: S };

let player;
let events;
const intents = () => events.filter((e) => ['play', 'pause', 'seek'].includes(e.type));
const media = (extra = {}) => ({ kind: 'youtube', id: 'aaaaaaaaaaa', source: 'u', start: 0, title: 't', ...extra });

async function mount(extra) {
  player = new YouTubePlayer({ innerHTML: '', style: {} });
  events = [];
  for (const type of ['play', 'pause', 'seek', 'buffering', 'ended']) {
    player.events.addEventListener(type, (e) => events.push({ type, time: e.detail?.currentTime, buffering: e.detail?.buffering }));
  }
  await player.load(media(extra));
  yt.on.onReady();
}

/** Mounted and playing in step with the room, at `time`. */
async function playing(time = 60, extra) {
  await mount(extra);
  player.applyState({ currentTime: time, paused: false, rate: 1 });
  yt.time = time;
  yt.set(S.PLAYING);
  yt.run(3000);
  events.length = 0;
}

beforeEach(() => mock.timers.enable({ apis: ['setTimeout', 'setInterval', 'Date'], now: 1_000_000 }));
afterEach(() => {
  player.unload();
  mock.timers.reset();
});

describe('what the room does is not echoed back', () => {
  test('a seek by someone else, however long it buffers', async () => {
    for (const seekMs of [100, 600, 4000]) {
      await playing();
      yt.seekMs = seekMs;
      player.applyState({ currentTime: 200, paused: false, rate: 1 });
      yt.run(8000);
      assert.deepEqual(intents(), [], `buffering for ${seekMs}ms`);
      player.unload();
    }
  });

  test('pause and play by someone else', async () => {
    await playing();
    player.applyState({ currentTime: yt.time, paused: true, rate: 1 });
    yt.run(3000);
    player.applyState({ currentTime: yt.time, paused: false, rate: 1 });
    yt.run(3000);
    assert.deepEqual(intents(), []);
  });

  test('a seek in a paused room', async () => {
    await playing();
    player.applyState({ currentTime: yt.time, paused: true, rate: 1 });
    yt.run(3000);
    player.applyState({ currentTime: 300, paused: true, rate: 1 });
    yt.run(12000);
    assert.deepEqual(intents(), []);
  });

  test('autoplay starting late in a paused room', async () => {
    await mount();
    player.applyState({ currentTime: 0, paused: true, rate: 1 });
    yt.run(1200);
    yt.set(S.PLAYING);
    yt.set(S.PAUSED);
    yt.run(3000);
    assert.deepEqual(intents(), []);
  });
});

describe('a stall is not an action', () => {
  test('recovering from one reports buffering and nothing else', async () => {
    await playing();
    yt.set(S.BUFFERING);
    yt.run(5000);
    yt.set(S.PLAYING);
    yt.run(3000);
    assert.deepEqual(events.map((e) => [e.type, e.buffering]), [['buffering', true], ['buffering', false]]);
  });

  test('neither is an ad that holds the clock without a state change', async () => {
    await playing();
    const hold = yt.time;
    for (let i = 0; i < 100; i++) {
      yt.run(100);
      yt.time = hold;
    }
    assert.deepEqual(intents(), []);
  });
});

describe('what the viewer does reaches the room', () => {
  test('pause and play', async () => {
    await playing();
    yt.set(S.PAUSED);
    yt.run(5000);
    yt.set(S.PLAYING);
    assert.deepEqual(intents().map((e) => e.type), ['pause', 'play']);
  });

  test('a seek on the progress bar, forwards and back', async () => {
    for (const target of [200, 5]) {
      await playing();
      yt.seek(target);
      yt.run(3000);
      assert.deepEqual(intents(), [{ type: 'seek', time: target, buffering: undefined }]);
      player.unload();
    }
  });

  test('a seek on the progress bar while paused', async () => {
    await playing();
    yt.set(S.PAUSED);
    yt.run(2000);
    events.length = 0;
    yt.seek(200);
    yt.run(3000);
    assert.deepEqual(intents().map((e) => [e.type, e.time]), [['seek', 200]]);
  });

  /** Regression: YouTube raises no event for it, so the room never heard and
   *  the next heartbeat put the viewer back. */
  test('an arrow key while paused', async () => {
    await playing();
    yt.set(S.PAUSED);
    yt.run(2000);
    events.length = 0;
    const from = yt.time;
    player.seekBy(5);
    yt.run(12000);
    assert.deepEqual(intents().map((e) => [e.type, e.time]), [['seek', from + 5]]);
  });

  test('a held arrow key adds up and is reported as start and end', async () => {
    await playing();
    const from = yt.time;
    for (let i = 0; i < 10; i++) {
      player.seekBy(5);
      mock.timers.tick(30);
    }
    yt.run(5000);
    assert.deepEqual(intents().map((e) => [e.type, Math.round(e.time - from)]), [['seek', 5], ['seek', 50]]);
  });

  test('a pause right after someone else seeked', async () => {
    await playing();
    player.applyState({ currentTime: 200, paused: false, rate: 1 });
    yt.run(1500);
    yt.set(S.PAUSED);
    assert.deepEqual(intents().map((e) => e.type), ['pause']);
  });
});

test('a live stream has no position to report', async () => {
  await playing(60, { is_live: true });
  yt.set(S.BUFFERING);
  yt.time += 30;
  yt.set(S.PLAYING);
  yt.run(2000);
  assert.deepEqual(intents(), []);
});
