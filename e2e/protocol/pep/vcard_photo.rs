// SPDX-License-Identifier: Apache-2.0

use base64::Engine as _;
use base64::engine::general_purpose::STANDARD;
use sha1::{Digest, Sha1};

use crate::blocking::change_rule;
use crate::support::federation::{FederatedPair, PairOptions};
use crate::support::{C2sSuite, Client, PASSWORD, TestResult, mutually_subscribe};
use crate::vcard::{assert_raw, seed};

use super::fixtures::{
    EXTENSIONS, TUNE, close, commits, configure, create, expect_items, expect_news, expect_silence,
    item, item_with, manage, publish, publish_options, publish_with, receive_other_than_presence,
    receive_raw, regroup, retract, retrieve, retrieve_from, stored, suite, user, want,
};

pub(super) const DATA: &str = "urn:xmpp:avatar:data";
pub(super) const METADATA: &str = "urn:xmpp:avatar:metadata";
const ALICE: &str = "alice@localhost";
const DESK: &str = "alice@localhost/desk";
const BOB: &str = "bob@localhost/desk";
const NAME: &str = "<FN>Same Name</FN>";
pub(super) const NO_METADATA: &str = "<metadata xmlns='urn:xmpp:avatar:metadata'/>";

/// A picture that clients can send.
pub(super) struct Photo {
    pub(super) id: String,
    bytes: usize,
    media_type: &'static str,
    base64: String,
}

impl Photo {
    pub(super) fn new(media_type: &'static str, signature: &[u8], size: usize) -> Self {
        let mut image = signature.to_vec();
        image.resize(size, 0xa5);
        let id = Sha1::digest(&image);
        Self {
            id: id.iter().map(|byte| format!("{byte:02x}")).collect(),
            bytes: size,
            media_type,
            base64: STANDARD.encode(&image),
        }
    }

    pub(super) fn png(size: usize) -> Self {
        Self::new("image/png", b"\x89PNG\r\n\x1a\n", size)
    }

    /// The Base64 in lines, as some clients write it.
    fn lines(&self) -> TestResult<String> {
        let lines: Vec<_> = self.base64.as_bytes().chunks(76).collect();
        Ok(String::from_utf8(lines.join(&b"&#13;\n"[..]))?)
    }

    pub(super) fn data(&self) -> String {
        format!("<data xmlns='{DATA}'>{}</data>", self.base64)
    }

    pub(super) fn info(&self) -> String {
        let Self {
            id,
            bytes,
            media_type,
            ..
        } = self;
        format!("<info bytes='{bytes}' id='{id}' type='{media_type}'/>")
    }

    pub(super) fn metadata(&self) -> String {
        format!("<metadata xmlns='{METADATA}'>{}</metadata>", self.info())
    }

    /// The element as the server writes it in an answer.
    pub(super) fn element(&self) -> String {
        format!(
            "<PHOTO><TYPE>{}</TYPE><BINVAL>{}</BINVAL></PHOTO>",
            self.media_type, self.base64
        )
    }
}

pub(super) fn with_vcard(options: &str) -> String {
    format!(
        "[hosts.localhost]\nextensions = [{EXTENSIONS}, 'blocking', 'vcard']\n[hosts.localhost.pep]\n{options}"
    )
}

pub(super) fn start(options: &str) -> TestResult<C2sSuite> {
    C2sSuite::with_hosts(&with_vcard(options))
}

/// Starts with stored vCards of these accounts, as an earlier version left them.
fn start_with_cards(cards: &[(&str, &str)]) -> TestResult<C2sSuite> {
    C2sSuite::with_hosts_and_setup(&with_vcard(""), |path| {
        let cards: Vec<_> = cards
            .iter()
            .map(|(jid, fields)| (*jid, stored_card(fields)))
            .collect();
        let cards: Vec<_> = cards
            .iter()
            .map(|(jid, card)| (*jid, card.as_bytes()))
            .collect();
        seed(path, &cards)
    })
}

fn stored_card(fields: &str) -> String {
    format!("<vCard xmlns=\"vcard-temp\" xml:lang=\"\" xml:space=\"default\">{fields}</vCard>")
}

/// Publishes the avatar as clients do, with this access model for both nodes.
pub(super) fn publish_avatar(client: &mut Client, photo: &Photo, access: &str) -> TestResult {
    let options = publish_options(&[
        ("pubsub#access_model", access),
        ("pubsub#roster_groups_allowed", "Friends"),
    ]);
    publish_with(client, DATA, &photo.id, &photo.data(), &options)?;
    publish_with(client, METADATA, &photo.id, &photo.metadata(), &options)
}

/// Returns the exact answer to a request for the vCard of `to`, or of the client's own account.
pub(super) fn answer(client: &mut Client, to: Option<&str>) -> TestResult<String> {
    let to = to.map(|to| format!(" to='{to}'")).unwrap_or_default();
    client.send(&format!(
        "<iq type='get' id='card'{to}><vCard xmlns='vcard-temp'/></iq>"
    ))?;
    receive_raw(client)
}

fn photo_in(answer: &str) -> Option<&str> {
    let start = answer.find("<PHOTO")?;
    let end = answer.rfind("</PHOTO>")? + "</PHOTO>".len();
    Some(&answer[start..end])
}

#[track_caller]
pub(super) fn assert_photo(answer: &str, photo: Option<&Photo>) {
    assert!(answer.contains("type=\"result\""), "{answer}");
    let expected = photo.map(Photo::element);
    let is_expected = photo_in(answer) == expected.as_deref();
    assert!(is_expected, "{}", &answer[..answer.len().min(600)]);
}

/// Checks that the client cannot tell the account `alice` from `plain`, which has the same vCard without an avatar.
#[track_caller]
fn assert_hidden(client: &mut Client) -> TestResult {
    let hidden = answer(client, Some(ALICE))?;
    let plain = answer(client, Some("plain@localhost"))?;
    assert_eq!(hidden, plain.replace("plain@", "alice@"));
    assert!(!hidden.contains("PHOTO"));
    Ok(())
}

fn send_card(client: &mut Client, fields: &str) -> TestResult {
    client.send(&format!(
        "<iq type='set' id='save'><vCard xmlns='vcard-temp'>{fields}</vCard></iq>"
    ))
}

pub(super) fn save(client: &mut Client, fields: &str) -> TestResult {
    send_card(client, fields)?;
    let reply = receive_other_than_presence(client)?;
    assert_eq!(reply.attribute("id"), Some("save"), "{reply:?}");
    assert_eq!(reply.attribute("type"), Some("result"), "{reply:?}");
    Ok(())
}

/// Returns the text of the refusal.
fn expect_unsaved(client: &mut Client, fields: &str, condition: &str) -> TestResult<String> {
    const STANZAS: &str = "urn:ietf:params:xml:ns:xmpp-stanzas";
    send_card(client, fields)?;
    let reply = receive_other_than_presence(client)?;
    assert_eq!(reply.attribute("id"), Some("save"), "{reply:?}");
    let error = reply.child("jabber:client", "error")?;
    error.child(STANZAS, condition)?;
    Ok(error.child(STANZAS, "text")?.text.clone())
}

#[test]
fn a_published_avatar_is_the_photo_of_the_vcard_with_the_type_of_its_content() -> TestResult {
    let suite = start("")?;
    let mut alice = user(&suite, "alice")?;
    let mut bob = user(&suite, "bob")?;
    save(&mut alice, NAME)?;
    assert_photo(&answer(&mut bob, Some(ALICE))?, None);

    for (media_type, signature) in [
        ("image/png", &b"\x89PNG\r\n\x1a\n"[..]),
        ("image/jpeg", b"\xff\xd8\xff"),
        ("image/gif", b"GIF87a"),
        ("image/gif", b"GIF89a"),
        ("image/webp", b"RIFF\0\0\0\0WEBP"),
    ] {
        let photo = Photo::new(media_type, signature, 3_000);
        let lines = photo.lines()?;
        let options = publish_options(&[("pubsub#access_model", "open")]);
        let data = format!("<data xmlns='{DATA}'>\n{lines}\n</data>");
        let metadata = format!(
            "<metadata xmlns='{METADATA}'><info bytes='7' id='{}' type='image/x-other' width='1' height='1'/></metadata>",
            photo.id
        );
        publish_with(&mut alice, DATA, &photo.id, &data, &options)?;
        publish_with(&mut alice, METADATA, &photo.id, &metadata, &options)?;
        for client in [&mut alice, &mut bob] {
            let card = answer(client, Some(ALICE))?;
            assert_photo(&card, Some(&photo));
            assert!(card.contains(NAME), "{card}");
        }
    }
    close([alice, bob])
}

#[test]
fn an_avatar_with_an_id_in_capitals_is_the_same_avatar() -> TestResult {
    let suite = start("")?;
    let mut alice = user(&suite, "alice")?;
    let photo = Photo::png(900);
    let capitals = Photo {
        id: photo.id.to_uppercase(),
        ..Photo::png(900)
    };
    publish_avatar(&mut alice, &capitals, "open")?;
    assert_photo(&answer(&mut alice, None)?, Some(&photo));
    save(&mut alice, &photo.element())?;
    let page = retrieve(&mut alice, &format!("<items node='{METADATA}'/>"))?;
    assert_eq!(page.ids(), [&capitals.id]);
    close([alice])
}

#[test]
fn an_avatar_shows_without_a_stored_vcard() -> TestResult {
    let suite = start("")?;
    let mut alice = user(&suite, "alice")?;
    let mut bob = user(&suite, "bob")?;
    assert!(answer(&mut alice, None)?.contains("<item-not-found "));
    let photo = Photo::png(500);
    publish_avatar(&mut alice, &photo, "open")?;
    assert_photo(&answer(&mut alice, None)?, Some(&photo));
    assert_photo(&answer(&mut bob, Some(ALICE))?, Some(&photo));
    close([alice, bob])
}

#[test]
fn a_reader_of_only_one_avatar_node_learns_nothing_of_the_avatar() -> TestResult {
    let old = Photo::png(700);
    let fields = [NAME, &old.element()].concat();
    let suite = start_with_cards(&[(ALICE, &fields), ("plain@localhost", NAME)])?;
    let mut alice = suite.connect("alice", PASSWORD, "desk")?;
    let mut contact = user(&suite, "bob")?;
    let mut stranger = user(&suite, "stranger")?;
    mutually_subscribe(&mut alice, "alice", &mut contact, "bob")?;
    let photo = Photo::png(900);

    publish_avatar(&mut alice, &photo, "presence")?;
    assert_photo(&answer(&mut contact, Some(ALICE))?, Some(&photo));
    assert_hidden(&mut stranger)?;

    for (data, metadata) in [("open", "whitelist"), ("whitelist", "open")] {
        configure(&mut alice, DATA, &[("pubsub#access_model", data)])?;
        configure(&mut alice, METADATA, &[("pubsub#access_model", metadata)])?;
        assert_hidden(&mut contact)?;
        assert_hidden(&mut stranger)?;
        assert_photo(&answer(&mut alice, None)?, Some(&photo));
    }

    let friends = [
        ("pubsub#access_model", "roster"),
        ("pubsub#roster_groups_allowed", "Friends"),
    ];
    configure(&mut alice, METADATA, &[("pubsub#access_model", "open")])?;
    configure(&mut alice, DATA, &friends)?;
    assert_hidden(&mut contact)?;
    regroup(&mut alice, "bob@localhost", "Friends")?;
    assert_photo(&answer(&mut contact, Some(ALICE))?, Some(&photo));
    assert_hidden(&mut stranger)?;
    close([alice, contact, stranger])
}

#[test]
fn a_hidden_avatar_without_a_stored_vcard_looks_like_no_vcard() -> TestResult {
    let suite = start("")?;
    let mut alice = user(&suite, "alice")?;
    let plain = user(&suite, "plain")?;
    let mut stranger = user(&suite, "stranger")?;
    publish_avatar(&mut alice, &Photo::png(900), "presence")?;
    assert_hidden(&mut stranger)?;
    assert!(answer(&mut stranger, Some(ALICE))?.contains("<service-unavailable "));
    close([alice, plain, stranger])
}

#[test]
fn a_blocked_reader_gets_the_same_error_with_and_without_an_avatar() -> TestResult {
    let suite = start("")?;
    let mut alice = user(&suite, "alice")?;
    let mut plain = user(&suite, "plain")?;
    let mut bob = user(&suite, "bob")?;
    publish_avatar(&mut alice, &Photo::png(900), "open")?;
    for client in [&mut alice, &mut plain] {
        change_rule(client, "block", "bob@localhost")?;
    }
    assert_hidden(&mut bob)?;
    assert!(answer(&mut bob, Some(ALICE))?.contains("<service-unavailable "));
    close([alice, plain, bob])
}

#[test]
fn metadata_that_names_no_stored_picture_shows_no_photo() -> TestResult {
    let suite = start("")?;
    let mut alice = user(&suite, "alice")?;
    let mut plain = user(&suite, "plain")?;
    let mut bob = user(&suite, "bob")?;
    for client in [&mut alice, &mut plain] {
        save(client, NAME)?;
    }
    let photo = Photo::png(900);
    let elsewhere = format!(
        "<metadata xmlns='{METADATA}'><info bytes='9' id='{}' type='image/png' url='https://a.example/a.png'/></metadata>",
        photo.id
    );
    let wrong = photo.data().replacen("pa", "aa", 1);
    publish_avatar(&mut alice, &photo, "open")?;
    for (data, metadata) in [
        (photo.data(), elsewhere.clone()),
        (photo.data(), Photo::png(700).metadata()),
        (wrong, photo.metadata()),
        (format!("<data xmlns='{DATA}'>?</data>"), photo.metadata()),
    ] {
        publish(&mut alice, DATA, &photo.id, &data)?;
        publish(&mut alice, METADATA, &photo.id, &metadata)?;
        assert_hidden(&mut bob)?;
        assert_photo(&answer(&mut alice, None)?, None);
    }
    publish(&mut alice, DATA, &photo.id, &photo.data())?;
    assert_photo(&answer(&mut bob, Some(ALICE))?, Some(&photo));

    publish(&mut alice, METADATA, "elsewhere", &elsewhere)?;
    save(&mut alice, NAME)?;
    let page = retrieve(&mut alice, &format!("<items node='{METADATA}'/>"))?;
    assert_eq!(page.ids(), ["elsewhere"]);
    close([alice, plain, bob])
}

#[test]
fn a_photo_that_does_not_fit_in_the_answer_is_left_out() -> TestResult {
    let limits = "\n[hosts.localhost.vcard]\nmax_bytes = 2_000";
    let suite = start(limits)?;
    let mut alice = user(&suite, "alice")?;
    let mut bob = user(&suite, "bob")?;
    save(&mut alice, NAME)?;
    publish_avatar(&mut alice, &Photo::png(1_500), "open")?;
    let card = answer(&mut bob, Some(ALICE))?;
    assert_photo(&card, None);
    assert!(card.contains(NAME), "{card}");
    let photo = Photo::png(1_200);
    publish_avatar(&mut alice, &photo, "open")?;
    assert_photo(&answer(&mut bob, Some(ALICE))?, Some(&photo));
    close([alice, bob])
}

#[test]
fn a_photo_that_does_not_fit_in_the_memory_of_the_answer_is_left_out() -> TestResult {
    let suite = start("")?;
    let mut alice = user(&suite, "alice")?;
    let mut bob = user(&suite, "bob")?;
    let dense = "<a b='c' d='e'>f</a>".repeat(12_000);
    save(&mut alice, &dense)?;
    publish_avatar(&mut alice, &Photo::png(60_000), "open")?;
    for client in [&mut alice, &mut bob] {
        let card = answer(client, Some(ALICE))?;
        assert_photo(&card, None);
        assert_eq!(card.matches("<a ").count(), 12_000);
    }
    close([alice, bob])
}

#[test]
fn a_vcard_shows_the_png_among_the_pictures_of_an_avatar() -> TestResult {
    let suite = start("")?;
    let mut alice = user(&suite, "alice")?;
    let mut bob = user(&suite, "bob")?;
    let png = Photo::png(900);
    let jpeg = Photo::new("image/jpeg", b"\xff\xd8\xff", 800);
    let avif = Photo::new("image/avif", b"\0\0\0\x20ftypavif", 700);
    let options = publish_options(&[("pubsub#access_model", "open"), ("pubsub#max_items", "3")]);
    for photo in [&png, &jpeg, &avif] {
        publish_with(&mut alice, DATA, &photo.id, &photo.data(), &options)?;
    }
    let options = publish_options(&[("pubsub#access_model", "open")]);
    let publish_all = |alice: &mut Client, photos: &[&Photo]| -> TestResult<String> {
        let infos: String = photos.iter().map(|photo| photo.info()).collect();
        let metadata = format!("<metadata xmlns='{METADATA}'>{infos}</metadata>");
        publish_with(alice, METADATA, &png.id, &metadata, &options)?;
        let metadata = stored(&metadata);
        Ok(format!("<item id='{}'>{metadata}</item>", png.id))
    };
    for (photos, shown) in [
        (&[&avif, &png][..], &png),
        (&[&jpeg, &avif, &png], &png),
        (&[&png, &jpeg], &png),
        (&[&jpeg, &avif], &jpeg),
    ] {
        let metadata = publish_all(&mut alice, photos)?;
        assert_photo(&answer(&mut bob, Some(ALICE))?, Some(shown));
        save(&mut alice, &[NAME, &shown.element()].concat())?;
        expect_items(&mut alice, METADATA, &metadata)?;
    }

    publish_all(&mut alice, &[&avif])?;
    assert_photo(&answer(&mut bob, Some(ALICE))?, None);
    save(&mut alice, NAME)?;
    expect_items(&mut alice, DATA, "")?;
    close([alice, bob])
}

#[test]
fn a_saved_vcard_publishes_its_photo_once_and_removes_it() -> TestResult {
    let suite = start("")?;
    let mut alice = user(&suite, "alice")?;
    let mut bob = user(&suite, "bob")?;
    let mut stranger = user(&suite, "stranger")?;
    mutually_subscribe(&mut alice, "alice", &mut bob, "bob")?;
    want(&mut bob, BOB, &[DATA, METADATA, "end"], &[])?;
    let route = [ALICE, BOB, DESK];

    for photo in [Photo::png(900), Photo::png(81_003)] {
        let fields = [NAME, &photo.element()].concat();
        let before = commits(&suite)?;
        save(&mut alice, &fields)?;
        assert_eq!(commits(&suite)?, before + 1);
        let data = item_with(DATA, &photo.id, &photo.data());
        expect_news(&mut bob, route, &data)?;
        let metadata = item_with(METADATA, &photo.id, &photo.metadata());
        expect_news(&mut bob, route, &metadata)?;
        for (node, id) in [(DATA, &photo.id), (METADATA, &photo.id)] {
            let page = retrieve_from(
                &mut stranger,
                Some(ALICE),
                &format!("<items node='{node}'/>"),
            )?;
            assert_eq!(page.ids(), [id]);
        }
        assert_photo(&answer(&mut stranger, Some(ALICE))?, Some(&photo));

        save(&mut alice, &fields)?;
        let text = ["<FN>Other</FN>", &photo.element()].concat();
        save(&mut alice, &text)?;
        assert!(answer(&mut stranger, Some(ALICE))?.contains("<FN>Other</FN>"));
        publish(&mut alice, "end", &photo.id, TUNE)?;
        expect_news(&mut bob, route, &item("end", &photo.id))?;
    }

    save(&mut alice, NAME)?;
    expect_news(&mut bob, route, &format!("<purge node='{DATA}'/>"))?;
    let id = retrieve(&mut alice, &format!("<items node='{METADATA}'/>"))?.ids()[0].to_owned();
    expect_news(&mut bob, route, &item_with(METADATA, &id, NO_METADATA))?;
    assert_photo(&answer(&mut stranger, Some(ALICE))?, None);

    save(&mut alice, NAME)?;
    save(&mut alice, "<PHOTO><TYPE>image/png</TYPE><BINVAL/></PHOTO>")?;
    publish(&mut alice, "end", "1", TUNE)?;
    expect_news(&mut bob, route, &item("end", "1"))?;
    close([alice, bob, stranger])
}

#[test]
fn a_photo_goes_only_to_the_readers_that_the_other_avatar_node_has() -> TestResult {
    let suite = start("")?;
    let mut alice = user(&suite, "alice")?;
    let mut plain = user(&suite, "plain")?;
    let mut bob = user(&suite, "bob")?;
    let mut stranger = user(&suite, "stranger")?;
    mutually_subscribe(&mut alice, "alice", &mut bob, "bob")?;
    regroup(&mut alice, "bob@localhost", "Friends")?;
    save(&mut plain, NAME)?;
    let photo = Photo::png(900);
    let fields = [NAME, &photo.element()].concat();
    for (kept, missing) in [(DATA, METADATA), (METADATA, DATA)] {
        let friends = [
            ("pubsub#access_model", "roster"),
            ("pubsub#roster_groups_allowed", "Friends"),
        ];
        create(&mut alice, kept, &friends)?;
        save(&mut alice, &fields)?;
        super::fixtures::expect_settings(
            &mut alice,
            missing,
            &[
                ("pubsub#access_model", &["roster"]),
                ("pubsub#roster_groups_allowed", &["Friends"]),
            ],
        )?;
        assert_photo(&answer(&mut bob, Some(ALICE))?, Some(&photo));
        assert_hidden(&mut stranger)?;
        for node in [DATA, METADATA] {
            manage(&mut alice, &format!("<delete node='{node}'/>"))?;
        }
    }
    close([alice, plain, bob, stranger])
}

#[test]
fn the_first_photo_with_data_counts_and_a_link_is_no_photo() -> TestResult {
    let suite = start("")?;
    let mut alice = user(&suite, "alice")?;
    let mut bob = user(&suite, "bob")?;
    let photo = Photo::new("image/jpeg", b"\xff\xd8\xff", 900);
    let claimed = photo.element().replace("image/jpeg", "image/png");
    let claimed = claimed.replace(&photo.base64, &photo.lines()?);
    let other = Photo::png(700).element();
    let link = "<PHOTO><EXTVAL>https://a.example/a.png</EXTVAL></PHOTO>";
    let empty = "<PHOTO><TYPE>image/png</TYPE><BINVAL/></PHOTO>";
    save(&mut alice, &[NAME, link, empty, &claimed, &other].concat())?;
    for client in [&mut alice, &mut bob] {
        assert_photo(&answer(client, Some(ALICE))?, Some(&photo));
    }
    for (node, payload) in [(DATA, photo.data()), (METADATA, photo.metadata())] {
        let payload = stored(&payload);
        let items = format!("<item id='{}'>{payload}</item>", photo.id);
        expect_items(&mut alice, node, &items)?;
    }

    save(&mut alice, &[NAME, link].concat())?;
    for client in [&mut alice, &mut bob] {
        let card = answer(client, Some(ALICE))?;
        assert_photo(&card, None);
        assert!(card.contains(NAME), "{card}");
    }
    expect_items(&mut alice, DATA, "")?;
    close([alice, bob])
}

#[test]
fn an_avatar_with_needless_markup_shows_no_photo_until_a_vcard_changes_it() -> TestResult {
    let suite = start("")?;
    let mut alice = user(&suite, "alice")?;
    let mut plain = user(&suite, "plain")?;
    let mut bob = user(&suite, "bob")?;
    save(&mut plain, NAME)?;
    let photo = Photo::png(900);
    let (data, metadata) = (photo.data(), photo.metadata());
    let with = |xml: &str, more: &str| xml.replacen("'>", &format!("'>{more}"), 1);
    let other_sizes =
        "<info bytes='9' id='a' type='image/png' url='https://a.example/a'/>".repeat(20);
    let replaced = [NAME, &photo.element()].concat();
    for (data, metadata, is_shown) in [
        (&data, with(&metadata, &other_sizes), true),
        (&data, with(&metadata, &"<a/>".repeat(1_024)), false),
        (&with(&data, "<a/>"), metadata.clone(), false),
        (&with(&data, "&amp;"), metadata.clone(), false),
    ] {
        for fields in [&*replaced, NAME] {
            save(&mut alice, NAME)?;
            publish_avatar(&mut alice, &photo, "open")?;
            publish(&mut alice, DATA, &photo.id, data)?;
            publish(&mut alice, METADATA, &photo.id, &metadata)?;
            if is_shown {
                assert_photo(&answer(&mut bob, Some(ALICE))?, Some(&photo));
            } else {
                assert_hidden(&mut bob)?;
            }

            save(&mut alice, fields)?;
            let is_replaced = fields != NAME;
            let card = answer(&mut bob, Some(ALICE))?;
            assert_photo(&card, is_replaced.then_some(&photo));
            let page = retrieve(&mut alice, &format!("<items node='{DATA}'/>"))?;
            assert_eq!(page.ids().len(), usize::from(is_replaced));
        }
    }
    close([alice, plain, bob])
}

#[test]
fn a_photo_that_cannot_be_an_avatar_leaves_the_vcard_as_it_was() -> TestResult {
    let suite = start("max_item_bytes = 4_000")?;
    let mut alice = user(&suite, "alice")?;
    let mut bob = user(&suite, "bob")?;
    let photo = Photo::png(900);
    save(&mut alice, &[NAME, &photo.element()].concat())?;
    let before = commits(&suite)?;
    let large = Photo::png(3_000);
    for (binval, condition, text) in [
        (
            "not base64!",
            "not-acceptable",
            "The photo of a vCard must be a PNG, JPEG, GIF or WebP picture in Base64.",
        ),
        (
            "aGVsbG8=",
            "not-acceptable",
            "The photo of a vCard must be a PNG, JPEG, GIF or WebP picture in Base64.",
        ),
        (
            &large.base64,
            "resource-constraint",
            "The photo of the vCard exceeds the 4000-byte limit, which counts Base64 data. Use a smaller picture.",
        ),
    ] {
        let fields = format!("<FN>New</FN><PHOTO><BINVAL>{binval}</BINVAL></PHOTO>");
        assert_eq!(expect_unsaved(&mut alice, &fields, condition)?, text);
    }
    assert_eq!(commits(&suite)?, before);
    let card = answer(&mut bob, Some(ALICE))?;
    assert_photo(&card, Some(&photo));
    assert!(card.contains(NAME));
    close([alice, bob])
}

#[test]
fn a_vcard_whose_photo_has_no_room_changes_nothing() -> TestResult {
    let suite = start("max_nodes = 3")?;
    let mut alice = user(&suite, "alice")?;
    let mut bob = user(&suite, "bob")?;
    mutually_subscribe(&mut alice, "alice", &mut bob, "bob")?;
    want(&mut bob, BOB, &[DATA, METADATA], &[])?;
    save(&mut alice, NAME)?;
    for node in ["first", "second"] {
        create(&mut alice, node, &[])?;
    }
    let before = commits(&suite)?;
    let fields = ["<FN>New</FN>", &Photo::png(900).element()].concat();
    expect_unsaved(&mut alice, &fields, "resource-constraint")?;
    assert_eq!(commits(&suite)?, before);
    let card = answer(&mut alice, None)?;
    assert_photo(&card, None);
    assert!(card.contains(NAME), "{card}");
    super::fixtures::expect_nothing_found(&mut alice, &format!("<items node='{DATA}'/>"))?;
    expect_silence(&mut bob)?;
    close([alice, bob])
}

#[test]
fn a_photo_from_before_never_shows_and_leaves_with_the_next_saved_vcard() -> TestResult {
    let old = Photo::png(100_000);
    let fields = [NAME, &old.element()].concat();
    let mut suite = start_with_cards(&[(ALICE, &fields), ("plain@localhost", NAME)])?;
    let mut alice = suite.connect("alice", PASSWORD, "desk")?;
    let mut bob = user(&suite, "bob")?;
    // Too large together with the old one.
    let photo = Photo::png(110_000);

    assert_hidden(&mut bob)?;
    assert_photo(&answer(&mut alice, None)?, None);
    publish_avatar(&mut alice, &photo, "open")?;
    for client in [&mut alice, &mut bob] {
        assert_photo(&answer(client, Some(ALICE))?, Some(&photo));
    }
    publish(&mut alice, METADATA, "none", NO_METADATA)?;
    assert_hidden(&mut bob)?;
    assert_photo(&answer(&mut alice, None)?, None);

    save(&mut alice, &fields)?;
    assert_photo(&answer(&mut bob, Some(ALICE))?, Some(&old));
    close([alice, bob])?;
    suite.stop()?;
    assert_raw(suite.fixture_path(), ALICE, stored_card(NAME).as_bytes())
}

#[test]
fn a_vcard_with_only_a_photo_from_before_is_empty_for_everyone() -> TestResult {
    let old = Photo::png(700).element();
    let suite = start_with_cards(&[(ALICE, &old), ("plain@localhost", "")])?;
    let mut alice = suite.connect("alice", PASSWORD, "desk")?;
    let mut bob = user(&suite, "bob")?;
    assert_hidden(&mut bob)?;
    for client in [&mut alice, &mut bob] {
        assert_photo(&answer(client, Some(ALICE))?, None);
    }
    close([alice, bob])
}

/// Deletes both nodes as the operator and returns the status of each answer.
pub(super) fn delete_nodes(suite: &C2sSuite, account: &str) -> TestResult<[u16; 2]> {
    let account = account.replace('@', "%40");
    let delete = |node: &str| {
        let node = node.replace(':', "%3A");
        suite.admin_delete(&format!("/v1/accounts/{account}/nodes/{node}"), None)
    };
    Ok([delete(DATA)?.0, delete(METADATA)?.0])
}

pub(super) type Removal = fn(&C2sSuite, &str, &mut Client, &Photo) -> TestResult;

pub(super) const REMOVALS: [Removal; 10] = [
    |_, _, alice, _| publish(alice, METADATA, "none", NO_METADATA),
    |_, _, alice, photo| retract(alice, METADATA, &photo.id),
    |_, _, alice, photo| retract(alice, DATA, &photo.id),
    |_, _, alice, _| manage(alice, &format!("<purge node='{METADATA}'/>")),
    |_, _, alice, _| manage(alice, &format!("<purge node='{DATA}'/>")),
    |_, _, alice, _| manage(alice, &format!("<delete node='{METADATA}'/>")),
    |_, _, alice, _| manage(alice, &format!("<delete node='{DATA}'/>")),
    |suite, account, _, _| {
        assert_eq!(delete_nodes(suite, account)?, [204, 204]);
        Ok(())
    },
    |_, _, alice, _| save(alice, NAME),
    |_, _, alice, _| {
        manage(alice, &format!("<delete node='{DATA}'/>"))?;
        save(alice, NAME)
    },
];

#[test]
fn every_removal_of_the_avatar_removes_it_from_the_vcard() -> TestResult {
    let suite = start("")?;
    let mut alice = user(&suite, "alice")?;
    let mut bob = user(&suite, "bob")?;
    save(&mut alice, NAME)?;
    let photo = Photo::png(900);
    for remove in REMOVALS {
        publish_avatar(&mut alice, &photo, "open")?;
        assert_photo(&answer(&mut bob, Some(ALICE))?, Some(&photo));
        remove(&suite, ALICE, &mut alice, &photo)?;
        for client in [&mut alice, &mut bob] {
            assert_photo(&answer(client, Some(ALICE))?, None);
        }
        delete_nodes(&suite, ALICE)?;
    }
    close([alice, bob])
}

#[test]
fn users_of_another_server_see_the_photo_under_the_same_rules() -> TestResult {
    const ALICE: &str = "alice@a.test";
    let mut pair = FederatedPair::start(
        "a.test",
        "b.test",
        PairOptions {
            a_extensions: format!("{EXTENSIONS}, 'vcard'"),
            b_extensions: "'roster'".into(),
            ..PairOptions::default()
        },
    )?;
    for name in ["alice", "plain"] {
        pair.a.create_account(name, PASSWORD)?;
    }
    for name in ["bob", "stranger"] {
        pair.b.create_account(name, PASSWORD)?;
    }
    let mut alice = pair.a.connect("alice", PASSWORD, "desk")?;
    let mut plain = pair.a.connect("plain", PASSWORD, "desk")?;
    let mut bob = pair.b.connect("bob", PASSWORD, "desk")?;
    let mut stranger = pair.b.connect("stranger", PASSWORD, "desk")?;
    for client in [&mut alice, &mut plain] {
        save(client, NAME)?;
    }
    alice.send("<presence type='subscribed' to='bob@b.test'/>")?;
    expect_silence(&mut alice)?;
    bob.send("<iq type='get' id='roster'><query xmlns='jabber:iq:roster'/></iq><presence type='subscribe' to='alice@a.test'/>")?;
    while bob.receive()?.attribute("type") != Some("subscribed") {}
    bob.send("<iq type='get' id='settled'><query xmlns='urn:test:settled'/></iq>")?;
    while bob.receive()?.attribute("id") != Some("settled") {}

    // As large as clients of personal eventing may publish.
    let photo = Photo::png(179_000);
    publish_avatar(&mut alice, &photo, "presence")?;
    assert_photo(&answer(&mut bob, Some(ALICE))?, Some(&photo));
    let hidden = answer(&mut stranger, Some(ALICE))?;
    let without = answer(&mut stranger, Some("plain@a.test"))?;
    assert_eq!(hidden, without.replace("plain@", "alice@"));
    assert_photo(&hidden, None);

    for node in [DATA, METADATA] {
        configure(&mut alice, node, &[("pubsub#access_model", "open")])?;
    }
    assert_photo(&answer(&mut stranger, Some(ALICE))?, Some(&photo));
    close([alice, plain, bob, stranger])?;
    pair.stop()
}

#[test]
fn a_host_without_personal_eventing_keeps_the_photo_in_the_vcard() -> TestResult {
    let suite = C2sSuite::with_hosts(&format!(
        "[hosts.localhost]\nextensions = ['disco', 'vcard']\n[hosts.'other.localhost']\nextensions = [{EXTENSIONS}, 'vcard']\n[hosts.'other.localhost'.tls]\ncertificate_chain_path = 'certificate.pem'\nprivate_key_path = 'private-key.pem'"
    ))?;
    let mut alice = user(&suite, "alice")?;
    let photo = "<PHOTO><TYPE>image/x-any</TYPE><BINVAL>any text</BINVAL></PHOTO>";
    save(&mut alice, photo)?;
    let card = answer(&mut alice, None)?;
    assert_eq!(photo_in(&card), Some(photo));
    close([alice])
}

#[test]
fn an_account_without_vcard_support_publishes_avatars_as_before() -> TestResult {
    let suite = suite("")?;
    let mut alice = user(&suite, "alice")?;
    let photo = Photo::png(900);
    publish_avatar(&mut alice, &photo, "open")?;
    retract(&mut alice, METADATA, &photo.id)?;
    expect_items(&mut alice, METADATA, "")?;
    close([alice])
}
