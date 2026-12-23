// Pasted media links, made acceptable to the server (which wants http(s)), and
// the room id in our own.

/** A bare host with at least one dot, optional port, then a path or nothing. */
const BARE_HOST = /^(?:[a-z0-9](?:[a-z0-9-]*[a-z0-9])?\.)+[a-z]{2,}(?::\d{1,5})?(?:[/?#]|$)/i;

/** `youtube.com/watch?v=…` and `//cdn.example/a.m3u8` gain `https://`; text
 *  that already has a scheme, or does not look like a link at all, is only
 *  trimmed (the server explains what is wrong with it). */
export function normalizeMediaUrl(raw: string): string {
  const url = raw.trim();
  if (!url) return url;
  // Host shape first: `cdn.example.org:8443/…` also parses as a URI scheme.
  if (BARE_HOST.test(url)) return `https://${url}`;
  if (url.startsWith('//')) return `https:${url}`;
  return url;
}

/** The room a `/r/<id>` path points at. Ids and claimed names are all lowercase,
 *  so a link typed with capitals means the same room. Hyphens included:
 *  registered custom slugs allow them. */
export function roomIdFromPath(pathname: string): string | null {
  const m = pathname.match(/^\/r\/([a-z0-9-]+)$/i);
  return m ? m[1].toLowerCase() : null;
}
