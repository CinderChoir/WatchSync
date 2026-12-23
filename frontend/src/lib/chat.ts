// Chat log bookkeeping shared by the client and the store.

import type { ChatItem } from '../types';

/** Messages kept in the browser; the oldest go first. */
export const MAX_CHAT_ITEMS = 300;

/** Identity of a message across the live feed and the replayed history. Both
 *  carry the server's own timestamp, so the same message has the same key. */
const keyOf = (m: ChatItem) => `${m.ts}|${m.kind}|${m.clientId ?? ''}|${m.text}`;

/** Add the messages of a replayed `history` that `local` does not have yet, in
 *  order. Sorted rather than appended: on a late reconnect our own "joined"
 *  notice arrives ahead of the history, newer than everything we missed. */
export function mergeHistory(local: ChatItem[], history: ChatItem[]): ChatItem[] {
  const known = new Set(local.map(keyOf));
  const missed = history.filter((m) => !known.has(keyOf(m)));
  if (missed.length === 0) return local;
  return [...local, ...missed].sort((a, b) => a.ts - b.ts).slice(-MAX_CHAT_ITEMS);
}
