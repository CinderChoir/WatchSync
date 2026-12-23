//! Input hardening. Every value that originates from a client and is later
//! echoed to other clients passes through here first: HTML tags and control
//! characters are stripped, lengths are capped, and identifiers are restricted
//! to a safe alphabet so nothing can be used as an injection vector.

/// Strip `<...>` tags and ASCII/C1 control characters, trim, then cap length
/// (by Unicode scalar values, not bytes).
///
/// The length cap is applied FIRST, not last. Every step below allocates a
/// fresh String the size of its input, so capping at the end meant a 64 MB
/// frame (axum's default max_message_size) cost ~200 MB of transient
/// allocation before being truncated to a 32-character nickname. The cap is
/// generous -- 4x max_len -- so that tags and control characters stripped
/// later cannot push legitimate input over the limit.
pub fn sanitize_text(input: &str, max_len: usize) -> String {
    let cap = max_len.saturating_mul(4);
    let bounded: String = input.chars().take(cap).collect();
    // The cap can cut a tag in half; its beginning is still markup, not text.
    let was_cut = input.chars().nth(cap).is_some();
    let no_tags = strip_tags(&bounded, was_cut);
    let cleaned: String = no_tags.chars().filter(|c| !is_control_like(*c)).collect();
    let trimmed = cleaned.trim();
    trimmed.chars().take(max_len).collect()
}

pub fn sanitize_nickname(input: &str, max_len: usize) -> String {
    let cleaned = sanitize_text(input, max_len);
    if cleaned.is_empty() {
        "guest".to_string()
    } else {
        cleaned
    }
}

pub fn sanitize_chat(input: &str, max_len: usize) -> String {
    sanitize_text(input, max_len)
}

/// Must be an absolute http(s) URL; capped before validation so a megabyte
/// "URL" can't slip through.
pub fn sanitize_url(input: &str, max_len: usize) -> Option<String> {
    let trimmed: String = input.trim().chars().take(max_len).collect();
    let lower = trimmed.to_ascii_lowercase();
    if lower.starts_with("http://") || lower.starts_with("https://") {
        Some(trimmed)
    } else {
        None
    }
}

/// A browser-generated stable identity. Restrict to `[A-Za-z0-9_-]` and length
/// so it can never carry a payload when echoed to other clients. Returns `None`
/// for anything shorter than 8 valid characters.
pub fn sanitize_client_id(input: &str) -> Option<String> {
    let cleaned: String = input
        .chars()
        .filter(|c| c.is_ascii_alphanumeric() || *c == '_' || *c == '-')
        .take(64)
        .collect();
    if cleaned.len() >= 8 {
        Some(cleaned)
    } else {
        None
    }
}

/// Reactions are short emoji (possibly multi-codepoint, e.g. ❤️). Strip markup
/// and control chars and keep it tiny so it can't carry a wall of text.
pub fn sanitize_reaction(input: &str) -> Option<String> {
    // Capped first, like sanitize_text: a frame can carry 64 KB.
    let bounded: String = input.chars().take(64).collect();
    let no_tags = strip_tags(&bounded, false);
    let cleaned: String = no_tags
        .chars()
        .filter(|c| !is_control_like(*c))
        .collect();
    let trimmed = cleaned.trim();
    if trimmed.is_empty() {
        return None;
    }
    Some(trimmed.chars().take(8).collect())
}

/// Remove markup: everything from a `<` that opens a tag to the next `>`.
///
/// A `<` opens a tag only when what follows could be one (a letter, `/`, `!`,
/// `?`, or `>` right away) and a `>` does follow. It used to swallow everything
/// after any `<`, so "I <3 this movie" reached the room as "I", and "<3" on its
/// own never arrived. The client renders text as text, never as HTML, so what
/// is left in cannot act as markup there.
///
/// `was_cut`: the input was truncated, so a tag still open at its end is
/// removed too.
fn strip_tags(input: &str, was_cut: bool) -> String {
    let mut out = String::with_capacity(input.len());
    // Where each `<` that could still open a tag sits in `out`.
    let mut opens: Vec<usize> = Vec::new();
    let first_tag = |out: &str, opens: &[usize]| opens.iter().position(|&at| opens_tag(&out[at + 1..]));
    for c in input.chars() {
        if c == '>' {
            if let Some(i) = first_tag(&out, &opens) {
                out.truncate(opens[i]);
                // Any `<` before it stays a candidate: removing this tag may
                // have just completed another one ("<<b>i>").
                opens.truncate(i);
                continue;
            }
            opens.clear();
        } else if c == '<' {
            opens.push(out.len());
        }
        out.push(c);
    }
    if was_cut {
        if let Some(i) = first_tag(&out, &opens) {
            out.truncate(opens[i]);
        }
    }
    out
}

/// Whether the text after a `<` (up to its `>`) makes it a tag.
fn opens_tag(rest: &str) -> bool {
    rest.chars()
        .next()
        .is_none_or(|c| c.is_ascii_alphabetic() || matches!(c, '/' | '!' | '?'))
}

/// ASCII C0 controls (0x00–0x1F), DEL (0x7F), and the C1 range (0x80–0x9F).
fn is_control_like(c: char) -> bool {
    let n = c as u32;
    n <= 0x1f || (0x7f..=0x9f).contains(&n)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn caps_length_by_scalar_values() {
        assert_eq!(sanitize_text("abcdef", 3), "abc");
        assert_eq!(sanitize_text("héllo wörld", 5).chars().count(), 5);
    }

    /// The pre-cap must not change results for input within the limit, even
    /// when most of it is stripped as tags or control characters.
    #[test]
    fn early_cap_does_not_truncate_legitimate_input() {
        let noisy = "<b><i><em><strong>hi</strong></em></i></b>";
        assert_eq!(sanitize_text(noisy, 8), "hi");
        let controls = "a\u{0}\u{1}\u{2}\u{3}\u{4}\u{5}\u{6}\u{7}b";
        assert_eq!(sanitize_text(controls, 4), "ab");
    }

    #[test]
    fn huge_input_is_bounded_and_still_correct() {
        let huge = "x".repeat(1_000_000);
        assert_eq!(sanitize_text(&huge, 32).chars().count(), 32);
    }

    #[test]
    fn strips_tags_and_controls() {
        assert_eq!(sanitize_text("<script>alert(1)</script>hi", 64), "alert(1)hi");
        assert_eq!(sanitize_text("  spaced  ", 64), "spaced");
    }

    #[test]
    fn nickname_falls_back_to_guest() {
        assert_eq!(sanitize_nickname("   ", 32), "guest");
        assert_eq!(sanitize_nickname("<>", 32), "guest");
        assert_eq!(sanitize_nickname("Ada", 32), "Ada");
    }

    /// Regression: any `<` swallowed the rest of the message.
    #[test]
    fn a_less_than_sign_is_not_a_tag() {
        for text in ["I <3 this movie", "<3", "5 < 10 and 7 > 2", "a <- b -> c", ">_<", "a<b", "<3 <3 >"] {
            assert_eq!(sanitize_chat(text, 500), text);
        }
    }

    #[test]
    fn tags_are_still_stripped() {
        assert_eq!(sanitize_chat("<3 <b>bold</b> <3", 500), "<3 bold <3");
        assert_eq!(sanitize_chat("a<br/>b<!-- c -->d", 500), "abd");
        assert_eq!(sanitize_chat("<img src=x onerror=alert(1)>hi", 500), "hi");
        // Removing the inner tag must not leave a new one behind.
        for nested in ["<<b>script>x", "<scr<b>ipt>x", "<<<i>b>u>x"] {
            let out = sanitize_chat(nested, 500);
            assert!(!out.contains("<s") && !out.contains("<u") && !out.contains("<b"), "{nested} -> {out}");
        }
    }
}
