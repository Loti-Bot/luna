//! Case-insensitive text matching that gives the same answer on every backend.
//!
//! Server case rules depend on things Luna does not control: SQLite's `LIKE` and `NOCASE` only
//! fold ASCII, and Postgres's `lower` and `ILIKE` follow the database locale. So the engine
//! decides instead: two characters match when they fold to the same character, and SQL backends
//! receive that decision as explicit character classes (`[eE]`) rather than as a case rule.
//!
//! Folding is one character to one character (`É` and `é` match). Mappings that change the
//! length, such as `ß` to `SS`, are left out, because a class can only stand for one character.

use std::collections::HashMap;
use std::sync::LazyLock;

fn single(mut chars: impl Iterator<Item = char>) -> Option<char> {
    let c = chars.next()?;
    chars.next().is_none().then_some(c)
}

/// Lowercase of the uppercase, so `ς`, `σ` and `Σ`, or `K` and the Kelvin sign, agree. This is
/// Unicode's simple case folding except for the dotless `ı`, which Unicode keeps apart from `i`
/// and so does this.
pub fn fold(c: char) -> char {
    if c == 'ı' {
        return c;
    }
    let upper = single(c.to_uppercase()).unwrap_or(c);
    single(upper.to_lowercase()).unwrap_or(upper)
}

/// Every character, grouped by its fold, for the groups with more than one member. Built once,
/// on the first case-insensitive query; it scans every code point, which takes milliseconds.
static GROUPS: LazyLock<HashMap<char, Box<[char]>>> = LazyLock::new(|| {
    let mut groups: HashMap<char, Vec<char>> = HashMap::new();
    for c in (0..=u32::from(char::MAX)).filter_map(char::from_u32) {
        let f = fold(c);
        if f != c {
            groups.entry(f).or_default().push(c);
        }
    }
    groups
        .into_iter()
        .filter_map(|(f, mut members)| {
            if !members.contains(&f) && fold(f) == f {
                members.push(f);
            }
            members.sort_unstable();
            (members.len() > 1).then(|| (f, members.into_boxed_slice()))
        })
        .collect()
});

/// The characters that match `c` ignoring case, `c` included, in code point order.
pub fn variants(c: char) -> Vec<char> {
    GROUPS.get(&fold(c)).map_or_else(|| vec![c], |g| g.to_vec())
}

/// `s` with every character folded, for the in-memory engine.
pub fn fold_str(s: &str) -> String {
    s.chars().map(fold).collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn folds_beyond_ascii() {
        assert_eq!(variants('e'), ['E', 'e']);
        assert_eq!(variants('É'), ['É', 'é']);
        assert_eq!(variants('σ'), ['Σ', 'ς', 'σ'], "final sigma folds with sigma");
        assert_eq!(variants('k'), ['K', 'k', '\u{212A}'], "the Kelvin sign is a K");
        assert_eq!(variants('1'), ['1']);
        assert_eq!(variants('ß'), ['ß', 'ẞ'], "no length-changing mapping to SS");
        assert_eq!(fold_str("ΟΔΟΣ"), fold_str("οδος"));
        assert_eq!(variants('ı'), ['ı'], "dotless i stays apart, as in Unicode case folding");
        assert_eq!(variants('i'), ['I', 'i']);
    }

    /// The SQL classes and the in-memory comparison must be the same relation.
    #[test]
    fn variants_are_exactly_the_characters_with_the_same_fold() {
        for c in (0..=u32::from(char::MAX)).filter_map(char::from_u32) {
            let f = fold(c);
            let v = variants(c);
            assert!(v.contains(&c), "{c:?}");
            assert!(v.iter().all(|&x| fold(x) == f), "{c:?}: {v:?}");
        }
        for (f, group) in GROUPS.iter() {
            assert!(group.iter().all(|&x| fold(x) == *f));
        }
    }
}
