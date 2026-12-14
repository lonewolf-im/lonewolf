// SPDX-License-Identifier: Apache-2.0

use std::alloc::Layout;
use std::cell::RefCell;
use std::num::NonZeroUsize;
use std::sync::Arc;
use std::time::{Instant, SystemTime, UNIX_EPOCH};

use futures_executor::block_on;
use lonewolf_storage::RedbStorage;
use lonewolf_util::arena::{Arena, ArenaConfig, Chunk, ChunkAllocator};
use lonewolf_util::pool::{BUCKET_SIZES, MIN_POOL_SIZE, PoolConfig, PooledChunkAllocator};
use lonewolf_xmpp::stanza::{
    IqType, MessageType, PresenceType, RoutedStanza, StanzaNamespace, StanzaType,
};
use parking_lot::Mutex as PlMutex;
use tempfile::TempDir;

use super::rooms::{
    ALICE, BOB, CAROL, FIRSTWITCH, HEATH, HEATHWITCH, OWNER, ROOM, SECONDWITCH, THIRDWITCH,
};
use super::support::{El, SERVICE, Task, describe, el, run_until_stalled, stanza_built_in};
use crate::HostOptions;
use crate::delivery::{DeliveryError, DeliveryFuture, HandlerError, HostLookup};
use crate::muc::Muc;
use crate::service::{Sent, ServiceContext, ServiceHandler, ServiceOutbound, ServiceSender};
use crate::{ExtensionFuture, muc};

type P = Arc<PooledChunkAllocator>;

const DATA: &str = "jabber:x:data";
const ROOMCONFIG: &str = "http://jabber.org/protocol/muc#roomconfig";
const FILL: u8 = 0xa5;
const PASSWORD: &str = "fog-and-filthy-air";

/// A pool small enough to search whole, with every byte initialized so that a search can read it.
struct Pool(P);

impl Pool {
    fn new() -> Self {
        let config = PoolConfig {
            total_bytes: NonZeroUsize::new(MIN_POOL_SIZE).unwrap(),
            shards_per_bucket: NonZeroUsize::MIN,
        };
        let pool = Self(Arc::new(PooledChunkAllocator::try_new(config).unwrap()));
        let chunks = pool.take_all();
        for chunk in &chunks {
            unsafe { chunk.as_ptr().write_bytes(FILL, chunk.capacity()) };
        }
        pool.give_back(chunks);
        pool
    }

    fn take_all(&self) -> Vec<Chunk> {
        let stats = self.0.stats();
        let mut chunks = Vec::new();
        for (bucket, chunk_bytes) in stats.buckets.iter().zip(BUCKET_SIZES) {
            let layout = Layout::from_size_align(chunk_bytes, 1).unwrap();
            for _ in 0..bucket.available_chunks {
                chunks.push(self.0.allocate(layout).unwrap());
            }
        }
        assert_eq!(
            self.0.stats().heap_allocation_count,
            stats.heap_allocation_count,
            "every chunk comes from the pool"
        );
        chunks
    }

    fn give_back(&self, chunks: Vec<Chunk>) {
        for chunk in chunks {
            unsafe { self.0.deallocate(chunk) };
        }
    }

    /// Whether a chunk that no arena holds still contains `text`.
    fn holds(&self, text: &str) -> bool {
        let chunks = self.take_all();
        let found = chunks.iter().any(|chunk| {
            let bytes = unsafe { std::slice::from_raw_parts(chunk.as_ptr(), chunk.capacity()) };
            bytes
                .windows(text.len())
                .any(|window| window == text.as_bytes())
        });
        self.give_back(chunks);
        found
    }

    fn arena(&self) -> Arena<P> {
        Arena::try_new_in(ArenaConfig::default(), Arc::clone(&self.0)).unwrap()
    }
}

/// Records what the rooms sent as text and drops each stanza at once.
struct PooledSender {
    pool: P,
    sent: PlMutex<Vec<String>>,
    origin: Instant,
}

impl ServiceSender<P> for PooledSender {
    fn arena(&self) -> Result<Arena<P>, DeliveryError> {
        Ok(Arena::try_new_in(
            ArenaConfig::default(),
            Arc::clone(&self.pool),
        )?)
    }

    fn send<'a>(&'a self, stanza: RoutedStanza<P>) -> ExtensionFuture<'a, Sent> {
        self.sent.lock().push(describe(&stanza).2);
        Box::pin(async { Sent::Delivered })
    }

    fn wall_now(&self) -> SystemTime {
        UNIX_EPOCH
    }

    fn now(&self) -> Instant {
        self.origin
    }

    fn sleep_until(&self, _deadline: Instant) -> ExtensionFuture<'_, ()> {
        Box::pin(std::future::pending())
    }
}

struct PooledOutbound {
    pool: P,
    sender: Arc<PooledSender>,
    tasks: RefCell<Vec<Task>>,
}

impl HostLookup for PooledOutbound {
    fn is_local_host(&self, domain: &str) -> bool {
        domain == "localhost"
    }
}

impl ServiceOutbound<P> for PooledOutbound {
    fn arena(&self) -> Result<Arena<P>, DeliveryError> {
        Ok(Arena::try_new_in(
            ArenaConfig::default(),
            Arc::clone(&self.pool),
        )?)
    }

    fn route<'a>(&'a self, stanza: RoutedStanza<P>) -> DeliveryFuture<'a> {
        self.sender.sent.lock().push(describe(&stanza).2);
        Box::pin(async { Ok(()) })
    }

    fn sender(&self) -> Option<Arc<dyn ServiceSender<P>>> {
        Some(Arc::clone(&self.sender) as Arc<dyn ServiceSender<P>>)
    }

    fn detach(&self, task: Task) -> Result<(), Task> {
        self.tasks.borrow_mut().push(task);
        Ok(())
    }
}

struct PooledHarness {
    pool: Pool,
    muc: Muc<P>,
    outbound: PooledOutbound,
    storage: RedbStorage,
    _directory: TempDir,
}

impl PooledHarness {
    fn new() -> Self {
        let pool = Pool::new();
        let muc = Muc::<P>::from_hosts(&[HostOptions {
            domain: "localhost",
            options: None,
        }])
        .map_err(|error| error.reason)
        .unwrap();
        let sender = Arc::new(PooledSender {
            pool: Arc::clone(&pool.0),
            sent: PlMutex::default(),
            origin: Instant::now(),
        });
        let outbound = PooledOutbound {
            pool: Arc::clone(&pool.0),
            sender,
            tasks: RefCell::default(),
        };
        let directory = tempfile::tempdir().unwrap();
        let storage = RedbStorage::open(directory.path().join("lonewolf.dat")).unwrap();
        Self {
            pool,
            muc,
            outbound,
            storage,
            _directory: directory,
        }
    }

    fn stanza(
        &self,
        stanza_type: StanzaType,
        namespace: StanzaNamespace,
        from: &str,
        to: &str,
        children: &[El],
    ) -> RoutedStanza<P> {
        stanza_built_in(
            self.pool.arena(),
            stanza_type,
            namespace,
            from,
            to,
            Some("s1"),
            None,
            children,
        )
    }

    fn join(&self, namespace: StanzaNamespace, from: &str, to: &str, password: Option<&str>) {
        let mut x = el("x", muc::NAMESPACE);
        if let Some(password) = password {
            x = x.child(el("password", muc::NAMESPACE).text(password));
        }
        let presence = StanzaType::Presence(PresenceType::Available);
        self.send(self.stanza(presence, namespace, from, to, &[x]))
            .unwrap();
    }

    fn owner(&self, kind: IqType, from: &str, query: El) -> Result<(), HandlerError> {
        let client = StanzaNamespace::Client;
        self.send(self.stanza(StanzaType::Iq(kind), client, from, ROOM, &[query]))
    }

    /// Hands the stanza to the service, lets every room act on it, and returns its result.
    fn send(&self, stanza: RoutedStanza<P>) -> Result<(), HandlerError> {
        let result = block_on(<Muc<P> as ServiceHandler<P, RedbStorage>>::route(
            &self.muc,
            stanza,
            ServiceContext {
                domain: SERVICE,
                storage: &self.storage,
                outbound: &self.outbound,
            },
        ));
        run_until_stalled(&self.outbound.tasks);
        result
    }

    fn sent(&self) -> Vec<String> {
        std::mem::take(&mut *self.outbound.sender.sent.lock())
    }
}

fn field(var: &str, value: &str) -> El {
    el("field", DATA)
        .attr("var", var)
        .child(el("value", DATA).text(value))
}

fn submission(fields: Vec<El>) -> El {
    let form_type = field("FORM_TYPE", ROOMCONFIG).attr("type", "hidden");
    let form = fields.into_iter().fold(
        el("x", DATA).attr("type", "submit").child(form_type),
        El::child,
    );
    el("query", OWNER).child(form)
}

fn protect(h: &PooledHarness) {
    h.join(StanzaNamespace::Client, ALICE, FIRSTWITCH, None);
    let fields = vec![
        field("muc#roomconfig_passwordprotectedroom", "1"),
        field("muc#roomconfig_roomsecret", PASSWORD),
    ];
    h.owner(IqType::Set, ALICE, submission(fields)).unwrap();
    assert!(
        h.sent()
            .iter()
            .any(|xml| xml.contains("type=\"result\"") && xml.contains(&format!("to=\"{ALICE}\""))),
        "the owner's submission is accepted"
    );
    assert!(!h.pool.holds(PASSWORD), "the submitted form");
}

#[test]
fn released_stanzas_without_a_room_password_stay_in_the_pool() {
    let h = PooledHarness::new();
    let status = "skirting-the-heath";
    let presence = StanzaType::Presence(PresenceType::Available);
    let children = [
        el("x", muc::NAMESPACE),
        el("status", "jabber:client").text(status),
    ];
    h.send(h.stanza(
        presence,
        StanzaNamespace::Client,
        ALICE,
        FIRSTWITCH,
        &children,
    ))
    .unwrap();

    assert!(h.sent().iter().any(|xml| xml.contains(status)));
    assert!(h.pool.holds(status));
}

#[test]
fn a_submitted_password_and_the_form_that_shows_it_leave_no_copy_in_the_pool() {
    let h = PooledHarness::new();
    protect(&h);

    h.owner(IqType::Get, ALICE, el("query", OWNER)).unwrap();
    assert!(h.sent().iter().any(|xml| xml.contains(PASSWORD)));
    assert!(!h.pool.holds(PASSWORD), "the form reply");
}

#[test]
fn owner_requests_that_carry_a_password_leave_no_copy_in_the_pool() {
    let h = PooledHarness::new();
    protect(&h);
    let refused = submission(vec![field("muc#roomconfig_roomsecret", PASSWORD)]);
    let destroy = el("query", OWNER).child(
        el("destroy", OWNER)
            .attr("jid", "coven@conference.localhost")
            .child(el("password", OWNER).text(PASSWORD)),
    );
    for (from, query) in [(BOB, refused), (ALICE, destroy)] {
        h.owner(IqType::Set, from, query).unwrap();
        let answered = format!("to=\"{from}\"");
        assert!(
            h.sent().iter().any(|xml| xml.contains(&answered)),
            "{from} is answered"
        );
        assert!(!h.pool.holds(PASSWORD), "{from}");
    }
}

#[test]
fn joins_that_carry_a_password_leave_no_copy_in_the_pool() {
    let h = PooledHarness::new();
    protect(&h);
    let wrong = format!("{PASSWORD}!");
    let oversized = PASSWORD.repeat(20);
    let joins = [
        (StanzaNamespace::Client, BOB, THIRDWITCH, PASSWORD),
        (StanzaNamespace::Server, HEATH, HEATHWITCH, PASSWORD),
        (StanzaNamespace::Client, CAROL, SECONDWITCH, wrong.as_str()),
        (
            StanzaNamespace::Client,
            CAROL,
            SECONDWITCH,
            oversized.as_str(),
        ),
        (StanzaNamespace::Client, CAROL, ROOM, PASSWORD),
    ];
    for (namespace, from, to, password) in joins {
        h.join(namespace, from, to, Some(password));
        let answered = format!("to=\"{from}\"");
        assert!(
            h.sent().iter().any(|xml| xml.contains(&answered)),
            "{from} to {to} is answered"
        );
        assert!(!h.pool.holds(PASSWORD), "{from} to {to} in {namespace:?}");
    }
}

#[test]
fn an_invitation_that_carries_the_password_leaves_no_copy_in_the_pool() {
    let h = PooledHarness::new();
    protect(&h);
    let invite = el("x", muc::USER_NAMESPACE).child(
        el("invite", muc::USER_NAMESPACE)
            .attr("to", "hecate@localhost")
            .child(el("reason", muc::USER_NAMESPACE).text("Join the coven")),
    );
    h.send(h.stanza(
        StanzaType::Message(MessageType::Normal),
        StanzaNamespace::Client,
        ALICE,
        ROOM,
        &[invite],
    ))
    .unwrap();
    let sent = h.sent();
    assert!(
        sent.iter()
            .any(|xml| xml.contains("to=\"hecate@localhost\"") && xml.contains(PASSWORD)),
        "{sent:?}"
    );
    assert!(!h.pool.holds(PASSWORD));
}

#[test]
fn an_invitation_returned_with_an_error_leaves_no_copy_in_the_pool() {
    let h = PooledHarness::new();
    let returned = [
        el("x", muc::USER_NAMESPACE)
            .child(el("invite", muc::USER_NAMESPACE).attr("from", "alice@localhost"))
            .child(el("password", muc::USER_NAMESPACE).text(PASSWORD)),
        el("error", "jabber:client")
            .attr("type", "cancel")
            .child(el(
                "service-unavailable",
                "urn:ietf:params:xml:ns:xmpp-stanzas",
            )),
    ];
    h.send(h.stanza(
        StanzaType::Message(MessageType::Error),
        StanzaNamespace::Client,
        "hecate@localhost",
        ROOM,
        &returned,
    ))
    .unwrap();
    assert!(!h.pool.holds(PASSWORD));
}
