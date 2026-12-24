//! Whether a text names a repository: used where a ticket, a task or a
//! message says in words which one it is for.

fn is_word_char(c: char) -> bool {
    c.is_ascii_alphanumeric() || c == '-' || c == '_'
}

/// True when `needle` occurs in `hay` as a whole token: not glued to other
/// name characters on either side (a trailing sentence period is fine).
pub fn contains_token(hay: &str, needle: &str) -> bool {
    if needle.is_empty() {
        return false;
    }
    let hay = hay.to_ascii_lowercase();
    let needle = needle.to_ascii_lowercase();
    let mut from = 0;
    while let Some(off) = hay[from..].find(&needle) {
        let start = from + off;
        let end = start + needle.len();
        let before_ok = hay[..start]
            .chars()
            .next_back()
            .map(|c| !(is_word_char(c) || c == '/' || c == '.'))
            .unwrap_or(true);
        let mut rest = hay[end..].chars();
        let after_ok = match rest.next() {
            None => true,
            Some('.') => rest.next().map(|c| !is_word_char(c)).unwrap_or(true),
            Some(c) => !(is_word_char(c) || c == '/'),
        };
        if before_ok && after_ok {
            return true;
        }
        from = start + needle.len().max(1);
    }
    false
}

pub fn slug(full_name: &str) -> &str {
    full_name
        .rsplit_once('/')
        .map(|(_, n)| n)
        .unwrap_or(full_name)
}

/// A bare repo name is only trusted as a deterministic mention when it can't
/// be an ordinary word: it carries a separator or a digit. Plain-word names
/// ("docs", "web") are left to the model to judge.
pub fn distinctive_slug(s: &str) -> bool {
    s.chars()
        .any(|c| c == '-' || c == '_' || c == '.' || c.is_ascii_digit())
}
