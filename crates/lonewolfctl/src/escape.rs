// SPDX-License-Identifier: Apache-2.0

use std::borrow::Cow;
use std::fmt::Write as _;
use std::io;

use serde_json::ser::Formatter;

/// Writes `text`, which a stranger may have chosen, as one word that Bash and Zsh read back unchanged. The word holds
/// only visible characters, so it cannot control the terminal.
pub(crate) fn shell_word(text: &str) -> Cow<'_, str> {
    if !text.is_empty() && text.bytes().all(is_plain) {
        return Cow::Borrowed(text);
    }
    if text.chars().all(|c| c != '\'' && is_visible(c)) {
        return Cow::Owned(format!("'{text}'"));
    }
    let mut word = String::with_capacity(text.len() + 8);
    word.push_str("$'");
    for c in text.chars() {
        if matches!(c, '\'' | '\\') {
            word.extend(['\\', c]);
        } else if is_visible(c) {
            word.push(c);
        } else {
            for byte in c.encode_utf8(&mut [0; 4]).bytes() {
                let _ = write!(word, "\\{byte:03o}");
            }
        }
    }
    word.push('\'');
    Cow::Owned(word)
}

/// Leaves out what a shell reads as a comment, a pattern or a home directory.
fn is_plain(byte: u8) -> bool {
    byte.is_ascii_alphanumeric() || b"_-./:@%+,".contains(&byte)
}

fn is_visible(c: char) -> bool {
    matches!(c, '\'' | '"' | '\\') || c.escape_debug().eq([c])
}

/// Writes compact JSON that escapes every character that is not visible, which JSON itself does not ask for.
pub(crate) struct VisibleFormatter;

impl Formatter for VisibleFormatter {
    fn write_string_fragment<W: ?Sized + io::Write>(
        &mut self,
        writer: &mut W,
        fragment: &str,
    ) -> io::Result<()> {
        let mut rest = fragment;
        while let Some(at) = rest.find(|c| !is_visible(c)) {
            let (visible, hidden) = rest.split_at(at);
            writer.write_all(visible.as_bytes())?;
            let mut hidden = hidden.chars();
            if let Some(c) = hidden.next() {
                for unit in c.encode_utf16(&mut [0; 2]) {
                    write!(writer, "\\u{unit:04x}")?;
                }
            }
            rest = hidden.as_str();
        }
        writer.write_all(rest.as_bytes())
    }
}

#[cfg(test)]
mod tests {
    use std::process::Command;

    use serde::Serialize;
    use serde_json::Serializer;

    use super::*;

    const NAMES: [(&str, &str); 14] = [
        ("urn:xmpp:avatar:metadata", "urn:xmpp:avatar:metadata"),
        (
            "http://jabber.org/protocol/tune",
            "http://jabber.org/protocol/tune",
        ),
        ("a b", "'a b'"),
        ("a#b", "'a#b'"),
        ("~", "'~'"),
        ("$(reboot)`x`;&*?!\"", "'$(reboot)`x`;&*?!\"'"),
        ("back\\slash", "'back\\slash'"),
        ("it's", "$'it\\'s'"),
        ("it's\\1", "$'it\\'s\\\\1'"),
        ("caf\u{e9}", "'caf\u{e9}'"),
        ("a\n\u{1b}[2J1", "$'a\\012\\033[2J1'"),
        ("\u{7f}\u{9b}31m", "$'\\177\\302\\23331m'"),
        (
            "\u{202e}gpj.\u{200b}",
            "$'\\342\\200\\256gpj.\\342\\200\\213'",
        ),
        ("", "''"),
    ];

    #[test]
    fn shell_words_are_visible_and_quoted_only_when_needed() {
        for (name, word) in NAMES {
            assert_eq!(shell_word(name), word);
        }
    }

    #[test]
    fn bash_reads_shell_words_back_unchanged() -> io::Result<()> {
        for (name, _) in NAMES {
            let script = format!("printf %s {}", shell_word(name));
            let output = match Command::new("bash").args(["-c", &script]).output() {
                Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(()),
                output => output?,
            };
            assert_eq!(output.stdout, name.as_bytes(), "{script}");
        }
        Ok(())
    }

    #[test]
    fn json_escapes_what_is_not_visible_and_keeps_its_value() -> Result<(), serde_json::Error> {
        for (name, json) in [
            ("caf\u{e9} \"\\/", r#""café \"\\/""#),
            ("a\n\u{1b}[2J", r#""a\n\u001b[2J""#),
            ("\u{7f}x\u{9b}31m", r#""\u007fx\u009b31m""#),
            ("\u{202e}gpj.\u{e0001}", r#""\u202egpj.\udb40\udc01""#),
        ] {
            let mut output = Vec::new();
            name.serialize(&mut Serializer::with_formatter(
                &mut output,
                VisibleFormatter,
            ))?;
            assert_eq!(String::from_utf8_lossy(&output), json);
            assert_eq!(serde_json::from_slice::<String>(&output)?, name);
        }
        Ok(())
    }
}
