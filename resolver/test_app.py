#!/usr/bin/env python3
"""Tests for the resolver's SSRF gate.

Runs without yt-dlp installed (it is stubbed below) so it works on a bare host:
    python3 -m unittest discover -s resolver -v
"""

import io
import sys
import types
import unittest
import urllib.error
import urllib.request

# app.py imports yt_dlp at module scope; stub it so these tests need no deps.
if "yt_dlp" not in sys.modules:
    _stub = types.ModuleType("yt_dlp")
    _stub.YoutubeDL = object
    sys.modules["yt_dlp"] = _stub

import app  # noqa: E402


class SchemeGate(unittest.TestCase):
    """Only http(s) may ever reach a fetcher, regardless of ALLOW_PRIVATE_URLS."""

    def test_non_http_schemes_rejected(self):
        for url in ("file:///etc/passwd", "ftp://example.com/x", "gopher://a/",
                    "concat:a|b", "data:text/plain,hi", "//example.com/x",
                    "jar:http://x/!/y", ""):
            with self.subTest(url=url):
                self.assertFalse(app.url_host_allowed(url))

    def test_scheme_gate_applies_even_when_private_urls_allowed(self):
        original = app.ALLOW_PRIVATE_URLS
        app.ALLOW_PRIVATE_URLS = True
        try:
            self.assertFalse(app.url_host_allowed("file:///etc/passwd"))
            self.assertTrue(app.url_host_allowed("http://127.0.0.1/x"))
        finally:
            app.ALLOW_PRIVATE_URLS = original


class HostGate(unittest.TestCase):
    def test_internal_hosts_rejected(self):
        for url in ("http://127.0.0.1/x", "http://localhost/x",
                    "http://169.254.169.254/latest/meta-data/", "http://[::1]/x",
                    "http://0.0.0.0/x", "http://10.0.0.5/x", "http://192.168.1.1/x",
                    "http://172.16.0.1/x", "http://100.64.0.1/x"):
            with self.subTest(url=url):
                self.assertFalse(app.url_host_allowed(url))

    def test_public_hosts_allowed(self):
        for url in ("http://example.com/x", "https://www.youtube.com/watch?v=a"):
            with self.subTest(url=url):
                self.assertTrue(app.url_host_allowed(url))

    def test_ipv4_mapped_v6_is_unwrapped(self):
        self.assertFalse(app.url_host_allowed("http://[::ffff:127.0.0.1]/x"))


class RedirectGate(unittest.TestCase):
    """urllib follows redirects transparently; each hop must be re-gated."""

    def setUp(self):
        self.handler = app._SafeRedirectHandler()
        self.req = urllib.request.Request("https://example.com/a.vtt")

    def _redirect_to(self, newurl):
        return self.handler.redirect_request(
            self.req, io.BytesIO(b""), 302, "Found", {}, newurl)

    def test_redirect_to_internal_host_blocked(self):
        for target in ("http://127.0.0.1:3000/api/health",
                       "http://watchsync-server:3000/api/health",
                       "http://169.254.169.254/latest/meta-data/",
                       "file:///etc/passwd"):
            with self.subTest(target=target):
                with self.assertRaises(urllib.error.HTTPError):
                    self._redirect_to(target)

    def test_public_redirect_still_followed(self):
        self.assertIsNotNone(self._redirect_to("https://example.com/b.vtt"))


class LogRedaction(unittest.TestCase):
    """The privacy policy promises that what people watch is not logged."""

    def test_links_are_reduced_to_their_host(self):
        for line, expected in (
            ('"GET /resolve?url=https%3A%2F%2Fvimeo.com%2F12345%3Fh%3Dabc HTTP/1.1" 200 -',
             '"GET /resolve?url=<vimeo.com> HTTP/1.1" 200 -'),
            ('"GET /subtitles/get?url=https%3A%2F%2Fwww.youtube.com%2Fwatch%3Fv%3DdQw4w9WgXcQ&lang=de HTTP/1.1" 200 -',
             '"GET /subtitles/get?url=<www.youtube.com>&lang=de HTTP/1.1" 200 -'),
            ("resolve failed: DownloadError: ERROR: [youtube] dQw4w9WgXcQ: Video unavailable",
             "resolve failed: DownloadError: ERROR: [youtube] <id>: Video unavailable"),
            ("Unsupported URL: https://user:pw@a.example/watch?v=1&t=2", "Unsupported URL: <a.example>"),
            ("bad https://[oops link", "bad <url> link"),
            ("busy: no extraction slot within 20.0s for /resolve", "busy: no extraction slot within 20.0s for /resolve"),
        ):
            with self.subTest(line=line):
                self.assertEqual(app.redact(line), expected)

    def test_yt_dlp_does_not_print_on_its_own(self):
        for options in (app.YDL_OPTS, app.SUBS_YDL_OPTS):
            self.assertIsInstance(options["logger"], app._YdlLogger)


class BlockedLookups(unittest.TestCase):
    """A bot check must not pass for a video without subtitles."""

    URL = "https://www.youtube.com/watch?v=abc"
    WARNING = "[youtube] Sign in to confirm you\u2019re not a bot. This helps protect our community."

    def setUp(self):
        self.calls = 0
        self.warning = None
        self.info = {}
        case = self

        class FakeYoutubeDL:
            def __init__(self, params):
                self.logger = params["logger"]

            def __enter__(self):
                return self

            def __exit__(self, *exc):
                return False

            def extract_info(self, url, download):
                case.calls += 1
                if case.warning:
                    self.logger.warning(case.warning)
                return case.info

        original = app.yt_dlp.YoutubeDL
        app.yt_dlp.YoutubeDL = FakeYoutubeDL
        self.addCleanup(setattr, app.yt_dlp, "YoutubeDL", original)
        app._subs_cache.clear()
        self.addCleanup(app._subs_cache.clear)

    def _age_cache(self, seconds):
        stamp, tracks = app._subs_cache[self.URL]
        app._subs_cache[self.URL] = (stamp - seconds, tracks)

    def test_a_blocked_lookup_is_an_error_and_soon_retried(self):
        self.warning = self.WARNING
        for _ in range(3):
            with self.assertRaises(app.Blocked):
                app.subtitle_tracks(self.URL)
        self.assertEqual(self.calls, 1, "not asked again for every viewer")

        self._age_cache(app.BLOCKED_CACHE_TTL + 1)
        self.warning = None
        self.info = {"subtitles": {"de": [{"ext": "vtt", "url": "https://a.example/de.vtt", "name": "German"}]}}
        self.assertEqual(list(app.subtitle_tracks(self.URL)), ["de"])

    def test_a_video_without_subtitles_is_not_an_error(self):
        self.assertEqual(app.subtitle_tracks(self.URL), {})
        self._age_cache(app.BLOCKED_CACHE_TTL + 1)
        self.assertEqual(app.subtitle_tracks(self.URL), {})
        self.assertEqual(self.calls, 1, "a real answer is kept for the full time")

    def test_a_warning_does_not_discard_what_was_found(self):
        self.warning = self.WARNING
        self.info = {"subtitles": {"en": [{"ext": "vtt", "url": "https://a.example/en.vtt"}]}}
        self.assertEqual(list(app.subtitle_tracks(self.URL)), ["en"])


class EmptyTracks(unittest.TestCase):
    def test_an_empty_file_is_a_failure_and_not_cached(self):
        bodies = [b"", b"\n", b"WEBVTT\n\n00:01.000 --> 00:02.000\nhi\n"]
        opener = types.SimpleNamespace(open=lambda req, timeout: io.BytesIO(bodies.pop(0)))
        track = {"de": {"url": "https://a.example/de.vtt"}}
        for name, value in (("_SAFE_OPENER", opener), ("subtitle_tracks", lambda url: track),
                            ("url_host_allowed", lambda url: True)):
            self.addCleanup(setattr, app, name, getattr(app, name))
            setattr(app, name, value)
        self.addCleanup(app._body_cache.clear)
        for _ in range(2):
            with self.assertRaises(ValueError):
                app.fetch_subtitle("https://a.example/v", "de")
        self.assertIn(b"hi", app.fetch_subtitle("https://a.example/v", "de"))
        self.assertIn(b"hi", app.fetch_subtitle("https://a.example/v", "de"), "now from the cache")


if __name__ == "__main__":
    unittest.main()
