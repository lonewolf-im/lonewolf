// SPDX-License-Identifier: Apache-2.0

use std::borrow::Cow;
use std::sync::Arc;

use lonewolf_xmpp::jid::{JidError, normalize_resourcepart};
use stringprep::tables::{bidi_r_or_al, unassigned_code_point};

/// The nickname in an occupant address.
#[derive(Clone, Debug, Eq, PartialEq)]
pub(super) struct Nick<'a> {
    /// As the sender wrote it. Only a reply to the sender repeats it.
    asked: &'a str,
    /// None when no occupant can have it.
    prepared: Option<Cow<'a, str>>,
}

impl<'a> Nick<'a> {
    pub(super) fn new(asked: &'a str) -> Self {
        Self {
            asked,
            prepared: prepare(asked),
        }
    }

    pub(super) const fn is_usable(&self) -> bool {
        self.prepared.is_some()
    }

    /// The form that the room knows. A nickname that no occupant can have stays as it is and finds nobody.
    pub(super) fn known(&self) -> &str {
        self.prepared.as_deref().unwrap_or(self.asked)
    }

    /// The known form, when it is not the one that the sender wrote.
    pub(super) fn adapted(&self) -> Option<&str> {
        match &self.prepared {
            Some(Cow::Owned(prepared)) => Some(prepared),
            _ => None,
        }
    }

    /// The form that the sender wrote, then the known form. Equal forms share one allocation.
    pub(super) fn shared(&self) -> (Arc<str>, Arc<str>) {
        let known = Arc::from(self.known());
        let asked = match self.adapted() {
            Some(_) => Arc::from(self.asked),
            None => Arc::clone(&known),
        };
        (asked, known)
    }
}

/// The form of a nickname from the payload of a request that finds its occupant.
pub(super) fn looked_up(nick: &str) -> Result<Arc<str>, JidError> {
    Ok(Arc::from(Nick::new(&normalize_resourcepart(nick)?).known()))
}

/// The form of a normalized nickname that a room uses, which is what servers that prepare addresses with RFC 6122 make
/// of it. Preparing the result again, with RFC 6122 or RFC 7622, does not change it. None when no occupant can have it.
pub(super) fn prepare(nick: &str) -> Option<Cow<'_, str>> {
    let prepared = match resourceprep(nick)? {
        prepared if prepared == nick => Cow::Borrowed(nick),
        prepared if resourceprep(&prepared)? == prepared => prepared,
        _ => return None,
    };
    let is_stable = normalize_resourcepart(&prepared).is_ok_and(|again| again == prepared);
    (is_stable && is_visible(&prepared)).then_some(prepared)
}

fn resourceprep(nick: &str) -> Option<Cow<'_, str>> {
    // The crate looks for characters newer than Unicode 3.2 only after it has replaced some of them with older ones.
    if nick.chars().any(unassigned_code_point) {
        return None;
    }
    let prepared = stringprep::resourceprep(nick).ok()?;
    // RFC 3454 gives these two letters a left-to-right direction, and the tables of the crate give them none.
    let mixes_directions =
        prepared.contains(['\u{1885}', '\u{1886}']) && prepared.contains(bidi_r_or_al);
    (!mixes_directions).then_some(prepared)
}

/// A nick needs at least one character that is not whitespace, a control character or an invisible format mark.
fn is_visible(nick: &str) -> bool {
    nick.chars().any(|character| {
        !character.is_whitespace()
            && !character.is_control()
            && !matches!(
                character,
                '\u{ad}'
                    | '\u{200b}'..='\u{200f}'
                    | '\u{202a}'..='\u{202e}'
                    | '\u{2060}'..='\u{2064}'
                    | '\u{feff}'
            )
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn nicks_need_a_visible_character() {
        assert!(is_visible("firstwitch"));
        assert!(is_visible(" a "));
        assert!(!is_visible(" "));
        assert!(!is_visible("\u{200b}\u{a0}"));
        assert!(!is_visible(""));
    }

    #[track_caller]
    fn assert_prepared(asked: &str, expected: Option<&str>) {
        assert_eq!(normalize_resourcepart(asked).as_deref(), Ok(asked));
        let prepared = prepare(asked);
        assert_eq!(prepared.as_deref(), expected, "{asked:?}");
        let is_copied = matches!(prepared, Some(Cow::Owned(_)));
        assert_eq!(is_copied, expected.is_some_and(|nick| nick != asked));
    }

    #[test]
    fn names_in_many_scripts_are_kept() {
        for nick in [
            "firstwitch",
            "1st witch!",
            "xX_o'Brien-99_Xx",
            "José",
            "Zoë",
            "Straße",
            "Łukasz",
            "İpek",
            "Nguyễn Đức",
            "Иван",
            "Їжак",
            "Γιώργος",
            "小明",
            "山田太郎",
            "さくら",
            "サーバー",
            "김민준",
            "लक्ष्मी",
            "สมชาย",
            "გიორგი",
            "\u{5de}\u{5e9}\u{5d4} \u{5db}\u{5d4}\u{5df}",
            "\u{5de}\u{5b9}\u{5e9}\u{5b6}\u{5c1}\u{5d4}",
            "\u{645}\u{62d}\u{645}\u{62f}",
            "\u{622}\u{631}\u{634}",
            "\u{641}\u{627}\u{637}\u{645}\u{647}",
            "\u{661}\u{662}\u{663}",
            "☺",
            "❤",
            "★witch★",
        ] {
            assert_prepared(nick, Some(nick));
        }
    }

    #[test]
    fn characters_that_resourceprep_replaces_or_deletes_are_adapted() {
        for (asked, expected) in [
            ("\u{210c}eath", "Heath"),
            ("wait\u{2026}", "wait..."),
            ("\u{fb01}rstwitch", "firstwitch"),
            ("\u{bd}", "1\u{2044}2"),
            ("witch\u{2122}", "witchTM"),
            ("\u{b5}", "\u{3bc}"),
            ("\u{ff21}lice", "Alice"),
            ("\u{ff7b}\u{ff78}\u{ff97}", "サクラ"),
            (
                "\u{e2d}\u{e33}\u{e1e}\u{e25}",
                "\u{e2d}\u{e4d}\u{e32}\u{e1e}\u{e25}",
            ),
            ("\u{587}", "\u{565}\u{582}"),
            ("\u{fef7}", "\u{644}\u{623}"),
            (
                "\u{639}\u{644}\u{6cc}\u{200c}\u{631}\u{636}\u{627}",
                "\u{639}\u{644}\u{6cc}\u{631}\u{636}\u{627}",
            ),
            ("\u{915}\u{94d}\u{200d}\u{937}", "\u{915}\u{94d}\u{937}"),
            ("\u{182e}\u{1806}\u{1823}", "\u{182e}\u{1823}"),
            ("\u{2135}", "\u{5d0}"),
        ] {
            assert_prepared(asked, Some(expected));
        }
    }

    #[test]
    fn characters_that_resourceprep_refuses_are_refused() {
        for nick in [
            "\u{1f600}",
            "witch\u{1f47b}",
            "\u{2b50}",
            "\u{26a1}",
            "\u{20b9}",
            "STRA\u{1e9e}E",
            "\u{7ca}\u{7cb}",
            "\u{1019}\u{1031}\u{102c}\u{1004}\u{103a}",
            "\u{fffd}",
            "\u{fffc}",
            "\u{2ff0}",
        ] {
            assert_prepared(nick, None);
        }
    }

    #[test]
    fn a_character_newer_than_unicode_3_2_is_refused_even_when_it_stands_for_an_older_one() {
        assert_prepared("\u{1f130}", None);
        assert_prepared("\u{1f201}", None);
    }

    #[test]
    fn a_result_that_is_not_a_stable_resourcepart_is_refused() {
        assert_prepared("\u{314b}\u{314b}", None);
        assert_prepared("\u{140}", None);
        assert_prepared("\u{140}l", Some("l\u{b7}l"));
        assert_eq!(prepare("\u{b7}"), None);
        assert_prepared(&"\u{fdfa}".repeat(31), Some(&"\u{635}\u{644}\u{649} \u{627}\u{644}\u{644}\u{647} \u{639}\u{644}\u{64a}\u{647} \u{648}\u{633}\u{644}\u{645}".repeat(31)));
        assert_prepared(&"\u{fdfa}".repeat(32), None);
    }

    #[test]
    fn a_result_without_a_visible_character_is_refused() {
        assert_prepared(" ", None);
        assert_prepared(" \u{1806} ", None);
        assert_prepared("\u{1806}", None);
    }

    #[test]
    fn a_nick_follows_the_direction_rule_of_rfc_3454_section_6() {
        for nick in [
            "a\u{5d0}",
            "\u{5d0}a",
            "\u{5d0}a\u{5d0}",
            "a\u{633}",
            "\u{633}a",
            "\u{5d0}1",
            "1\u{5d0}",
            "\u{633}\u{663}",
            "\u{5d0}\u{263a}",
            "\u{263a}\u{5d0}",
            "\u{5d0}\u{5d1}!",
            "\u{5d0} ",
            "\u{5d0}\u{5b8}",
            "\u{2135}a",
            "\u{5d0}\u{2122}\u{5d0}",
            "\u{5d0}\u{1885}\u{5d0}",
            "\u{5d0}\u{1886}\u{5d0}",
            "\u{2135}\u{1885}\u{2135}",
        ] {
            assert_prepared(nick, None);
        }
        for nick in [
            "\u{5d0}1\u{5d1}",
            "\u{5d0}\u{263a}\u{5d1}",
            "\u{5d0}-\u{5d1}",
            "\u{1885}\u{1886}",
        ] {
            assert_prepared(nick, Some(nick));
        }
    }

    #[test]
    fn the_result_is_stable_for_every_character() {
        for character in '\0'..=char::MAX {
            let mut buffer = [0; 4];
            let Ok(asked) = normalize_resourcepart(character.encode_utf8(&mut buffer)) else {
                continue;
            };
            let Some(nick) = prepare(&asked) else {
                continue;
            };
            assert_eq!(prepare(&nick), Some(Cow::Borrowed(&*nick)), "{asked:?}");
            assert_eq!(normalize_resourcepart(&nick).as_deref(), Ok(&*nick));
        }
    }

    #[test]
    fn equal_forms_share_one_allocation_and_an_unusable_nick_stays_as_it_is() {
        for (asked, known, usable, shares) in [
            ("firstwitch", "firstwitch", true, true),
            ("\u{210c}eath", "Heath", true, false),
            ("\u{1f600}", "\u{1f600}", false, true),
        ] {
            let nick = Nick::new(asked);
            assert_eq!(nick.known(), known);
            assert_eq!(nick.is_usable(), usable, "{asked:?}");
            assert_eq!(nick.adapted(), (!shares).then_some(known));
            let (written, kept) = nick.shared();
            assert_eq!((&*written, &*kept), (asked, known));
            assert_eq!(Arc::ptr_eq(&written, &kept), shares, "{asked:?}");
        }
    }
}
