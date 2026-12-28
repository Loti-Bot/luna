//! Case folding decided here instead of by the server, whose rules differ by backend and locale.

use std::collections::HashMap;
use std::sync::LazyLock;

fn only_character(mut characters: impl Iterator<Item = char>) -> Option<char> {
    let first = characters.next()?;
    characters.next().is_none().then_some(first)
}

/// Lowercase of the uppercase, so `ς`, `σ` and `Σ`, or `K` and the Kelvin sign, agree. Mappings
/// that change the length (`ß` to `SS`) are left out: a SQL character class stands for one character.
pub fn fold(character: char) -> char {
    // Unicode's simple case folding keeps the dotless i apart from `i`.
    if character == 'ı' {
        return character;
    }

    let upper = only_character(character.to_uppercase()).unwrap_or(character);
    only_character(upper.to_lowercase()).unwrap_or(upper)
}

/// Characters that share a fold, for folds with more than one. Building it scans every code
/// point, which takes milliseconds.
static GROUPS: LazyLock<HashMap<char, Box<[char]>>> = LazyLock::new(|| {
    let mut groups: HashMap<char, Vec<char>> = HashMap::new();

    for character in (0..=u32::from(char::MAX)).filter_map(char::from_u32) {
        let folded = fold(character);
        if folded != character {
            groups.entry(folded).or_default().push(character);
        }
    }

    groups
        .into_iter()
        .filter_map(|(folded, mut members)| {
            if !members.contains(&folded) && fold(folded) == folded {
                members.push(folded);
            }
            members.sort_unstable();

            (members.len() > 1).then(|| (folded, members.into_boxed_slice()))
        })
        .collect()
});

/// The characters that match `character` ignoring case, itself included, in code point order.
pub fn variants(character: char) -> Vec<char> {
    GROUPS.get(&fold(character)).map_or_else(|| vec![character], |group| group.to_vec())
}

pub fn fold_str(text: &str) -> String {
    text.chars().map(fold).collect()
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
        for character in (0..=u32::from(char::MAX)).filter_map(char::from_u32) {
            let folded = fold(character);
            let variants = variants(character);
            assert!(variants.contains(&character), "{character:?}");
            assert!(variants.iter().all(|&variant| fold(variant) == folded), "{character:?}: {variants:?}");
        }

        for (folded, group) in GROUPS.iter() {
            assert!(group.iter().all(|&member| fold(member) == *folded));
        }
    }
}
