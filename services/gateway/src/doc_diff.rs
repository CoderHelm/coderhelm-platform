//! What a generated document says that the committed one doesn't, for the
//! failure of the test that compares them: a CI log is then enough to bring
//! the file up to date.

/// The changes, each as `@ line, lines out` and the lines put in there.
/// Lines are the committed file's, from 1.
pub fn diff(committed: &str, generated: &str) -> String {
    let a: Vec<&str> = committed.lines().collect();
    let b: Vec<&str> = generated.lines().collect();
    let (mut i, mut j) = (0, 0);
    let mut out = String::new();
    while i < a.len() || j < b.len() {
        if i < a.len() && j < b.len() && a[i] == b[j] {
            i += 1;
            j += 1;
            continue;
        }
        let (gone, new) = next_match(&a[i..], &b[j..]);
        out.push_str(&format!("@ {}, {gone} out\n", i + 1));
        for line in &b[j..j + new] {
            out.push_str(&format!("+{line}\n"));
        }
        i += gone;
        j += new;
    }
    out
}

/// The fewest lines to pass on each side until several lines agree again
/// (one alone may be a bracket).
fn next_match(a: &[&str], b: &[&str]) -> (usize, usize) {
    const AGREE: usize = 4;
    for total in 1..a.len() + b.len() {
        for gone in total.saturating_sub(b.len())..=total.min(a.len()) {
            let (x, y) = (&a[gone..], &b[total - gone..]);
            let n = AGREE.min(x.len()).min(y.len());
            if n > 0 && x[..n] == y[..n] {
                return (gone, total - gone);
            }
        }
    }
    (a.len(), b.len())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn it_names_the_lines_put_in_and_taken_out() {
        assert_eq!(diff("a\nb\nc\n", "a\nb\nc\n"), "");
        assert_eq!(diff("a\nb\nc\n", "a\nx\ny\nb\nc\n"), "@ 2, 0 out\n+x\n+y\n");
        assert_eq!(diff("a\nb\nc\n", "a\nc\n"), "@ 2, 1 out\n");
        assert_eq!(diff("a\nb\n", "a\nz\n"), "@ 2, 1 out\n+z\n");
        assert_eq!(diff("", "a\n"), "@ 1, 0 out\n+a\n");
    }
}
