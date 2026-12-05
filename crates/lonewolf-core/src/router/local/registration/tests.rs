// SPDX-License-Identifier: Apache-2.0

use std::error::Error;
use std::num::NonZeroUsize;

use compio::runtime::Runtime;
use lonewolf_util::arena::GlobalChunkAllocator;

use super::*;
use crate::retention_fixtures;

type Allocator = GlobalChunkAllocator;
type TestResult = Result<(), Box<dyn Error>>;

const QUEUE_CAPACITY: usize = 64;
const SOFT_ENTRIES: usize = 48;
const COUNTED: MailboxBudget = MailboxBudget::entries(SOFT_ENTRIES, QUEUE_CAPACITY);

struct Fixture {
    sender: MailboxSender<Allocator>,
    inbound: Receiver<MailboxEntry<Allocator>>,
    metrics: Arc<RouterMetrics>,
}

impl Fixture {
    fn new(budget: MailboxBudget) -> Self {
        let metrics = Arc::new(RouterMetrics::new(1, NonZeroUsize::MIN));
        let (outbound, inbound) = async_channel::unbounded();
        Self {
            sender: MailboxSender::new(outbound, budget, Arc::clone(&metrics)),
            inbound,
            metrics,
        }
    }

    fn rejections(&self, outcome: MailboxOutcome) -> u64 {
        self.metrics.mailbox_rejections(outcome)
    }
}

async fn presence(kind: &str) -> Result<RoutedStanza<Allocator>, Box<dyn Error>> {
    let kind = if kind.is_empty() {
        String::new()
    } else {
        format!(" type='{kind}'")
    };
    let content = if kind.contains("error") {
        "<error type='cancel'><service-unavailable xmlns='urn:ietf:params:xml:ns:xmpp-stanzas'/></error>"
    } else {
        ""
    };
    let parsed = retention_fixtures::parse(
        &format!(
            "<presence from='bob@localhost/desk' to='alice@localhost'{kind}>{content}</presence>"
        ),
        GlobalChunkAllocator,
    )
    .await?;
    Ok(RoutedStanza::from_parsed(parsed))
}

async fn dense() -> Result<RoutedStanza<Allocator>, Box<dyn Error>> {
    retention_fixtures::dense(
        "<message from='bob@remote.test/desk' to='alice@localhost/desk' type='chat'>",
        GlobalChunkAllocator,
    )
    .await
}

#[test]
fn droppable_sends_are_dropped_at_the_soft_budget_without_error() -> TestResult {
    Runtime::new()?.block_on(async {
        let fixture = Fixture::new(COUNTED);
        let stanza = presence("").await?;
        for _ in 0..SOFT_ENTRIES {
            fixture
                .sender
                .try_send_droppable(MailboxEntry::new(stanza.clone()))
                .map_err(|_| "refused")?;
        }
        assert_eq!(fixture.inbound.len(), SOFT_ENTRIES);
        for _ in 0..4 {
            fixture
                .sender
                .try_send_droppable(MailboxEntry::new(stanza.clone()))
                .map_err(|_| "refused")?;
        }
        assert_eq!(fixture.inbound.len(), SOFT_ENTRIES);
        assert_eq!(fixture.rejections(MailboxOutcome::Dropped), 4);
        assert_eq!(fixture.rejections(MailboxOutcome::Refused), 0);
        Ok(())
    })
}

#[test]
fn droppable_sends_are_dropped_over_the_byte_budget_without_error() -> TestResult {
    Runtime::new()?.block_on(async {
        let fixture = Fixture::new(MailboxBudget::PRODUCTION);
        let stanza = dense().await?;
        for _ in 0..16 {
            fixture
                .sender
                .try_send_droppable(MailboxEntry::new(stanza.clone()))
                .map_err(|_| "refused")?;
        }
        let admitted = fixture.inbound.len();
        assert!((1..SOFT_ENTRIES).contains(&admitted), "{admitted}");
        assert!(fixture.sender.used.load(Ordering::Relaxed) <= MailboxBudget::PRODUCTION.soft);
        assert_eq!(
            fixture.rejections(MailboxOutcome::Dropped),
            (16 - admitted) as u64
        );
        assert_eq!(fixture.rejections(MailboxOutcome::Refused), 0);
        Ok(())
    })
}

#[test]
fn droppable_sends_report_a_closed_mailbox() -> TestResult {
    Runtime::new()?.block_on(async {
        let fixture = Fixture::new(COUNTED);
        fixture.sender.close();
        let result = fixture
            .sender
            .try_send_droppable(MailboxEntry::new(presence("").await?));
        assert!(matches!(result, Err(TrySendError::Closed(_))));
        Ok(())
    })
}

#[test]
fn required_entries_are_admitted_after_droppable_sends_filled_the_queue() -> TestResult {
    Runtime::new()?.block_on(async {
        let fixture = Fixture::new(COUNTED);
        let stanza = presence("unavailable").await?;
        for _ in 0..QUEUE_CAPACITY {
            fixture
                .sender
                .try_send_droppable(MailboxEntry::new(stanza.clone()))
                .map_err(|_| "refused")?;
        }
        assert_eq!(fixture.inbound.len(), SOFT_ENTRIES);
        for _ in SOFT_ENTRIES..QUEUE_CAPACITY {
            fixture
                .sender
                .try_send_stateful(MailboxEntry::new(stanza.clone()))
                .map_err(|_| "refused")?;
        }
        assert_eq!(fixture.inbound.len(), QUEUE_CAPACITY);
        assert!(matches!(
            fixture.sender.try_send_stateful(MailboxEntry::new(stanza)),
            Err(TrySendError::Full(_))
        ));
        assert_eq!(fixture.rejections(MailboxOutcome::Refused), 1);
        Ok(())
    })
}

#[test]
fn required_entries_use_the_byte_headroom_after_droppable_sends_filled_the_budget() -> TestResult {
    Runtime::new()?.block_on(async {
        let fixture = Fixture::new(MailboxBudget::PRODUCTION);
        let stanza = dense().await?;
        for _ in 0..16 {
            fixture
                .sender
                .try_send_droppable(MailboxEntry::new(stanza.clone()))
                .map_err(|_| "refused")?;
        }
        let droppable = fixture.inbound.len();
        let mut required = 0;
        while fixture
            .sender
            .try_send_stateful(MailboxEntry::new(stanza.clone()))
            .is_ok()
        {
            required += 1;
            assert!(required < 16);
        }
        assert!(required >= 1, "{droppable}");
        assert!(fixture.sender.used.load(Ordering::Relaxed) <= MailboxBudget::PRODUCTION.hard);
        assert_eq!(fixture.rejections(MailboxOutcome::Refused), 1);
        assert_eq!(fixture.rejections(MailboxOutcome::OverBudget), required);
        Ok(())
    })
}

#[test]
fn plain_entries_are_refused_as_full_at_the_soft_budget() -> TestResult {
    Runtime::new()?.block_on(async {
        let fixture = Fixture::new(COUNTED);
        let stanza = presence("").await?;
        for _ in 0..SOFT_ENTRIES {
            fixture
                .sender
                .try_send(MailboxEntry::new(stanza.clone()))
                .map_err(|_| "refused")?;
        }
        assert!(matches!(
            fixture.sender.try_send(MailboxEntry::new(stanza)),
            Err(TrySendError::Full(_))
        ));
        assert_eq!(fixture.inbound.len(), SOFT_ENTRIES);
        Ok(())
    })
}

#[test]
fn required_entries_are_admitted_after_plain_entries_filled_the_queue() -> TestResult {
    Runtime::new()?.block_on(async {
        let fixture = Fixture::new(COUNTED);
        let stanza = presence("unavailable").await?;
        for _ in 0..QUEUE_CAPACITY {
            let _ = fixture.sender.try_send(MailboxEntry::new(stanza.clone()));
        }
        assert_eq!(fixture.inbound.len(), SOFT_ENTRIES);
        for _ in SOFT_ENTRIES..QUEUE_CAPACITY {
            fixture
                .sender
                .try_send_stateful(MailboxEntry::new(stanza.clone()))
                .map_err(|_| "refused")?;
        }
        assert_eq!(fixture.inbound.len(), QUEUE_CAPACITY);
        Ok(())
    })
}

#[test]
fn required_entries_still_report_a_full_queue() -> TestResult {
    Runtime::new()?.block_on(async {
        let fixture = Fixture::new(COUNTED);
        let stanza = presence("unavailable").await?;
        for _ in 0..QUEUE_CAPACITY {
            fixture
                .sender
                .try_send_stateful(MailboxEntry::new(stanza.clone()))
                .map_err(|_| "refused")?;
        }
        assert!(matches!(
            fixture
                .sender
                .try_send_stateful(MailboxEntry::new(stanza.clone())),
            Err(TrySendError::Full(_))
        ));
        assert!(matches!(
            fixture
                .sender
                .try_send_own_presence(MailboxEntry::new(stanza)),
            Err(TrySendError::Full(_))
        ));
        Ok(())
    })
}

#[test]
fn own_presence_is_state_bearing_only_when_unavailable() -> TestResult {
    Runtime::new()?.block_on(async {
        let filler = presence("unavailable").await?;
        for kind in [
            "",
            "error",
            "subscribe",
            "subscribed",
            "unsubscribe",
            "unsubscribed",
        ] {
            let fixture = Fixture::new(COUNTED);
            for _ in 0..SOFT_ENTRIES {
                fixture
                    .sender
                    .try_send_stateful(MailboxEntry::new(filler.clone()))
                    .map_err(|_| "refused")?;
            }
            fixture
                .sender
                .try_send_own_presence(MailboxEntry::new(presence(kind).await?))
                .map_err(|_| format!("{kind:?} was refused"))?;
            assert_eq!(fixture.inbound.len(), SOFT_ENTRIES, "{kind:?}");
            assert_eq!(fixture.rejections(MailboxOutcome::Dropped), 1, "{kind:?}");
        }
        let fixture = Fixture::new(COUNTED);
        for _ in 0..SOFT_ENTRIES {
            fixture
                .sender
                .try_send_stateful(MailboxEntry::new(filler.clone()))
                .map_err(|_| "refused")?;
        }
        for _ in SOFT_ENTRIES..QUEUE_CAPACITY {
            fixture
                .sender
                .try_send_own_presence(MailboxEntry::new(filler.clone()))
                .map_err(|_| "unavailable was refused below the hard budget")?;
        }
        assert_eq!(fixture.inbound.len(), QUEUE_CAPACITY);
        assert!(matches!(
            fixture
                .sender
                .try_send_own_presence(MailboxEntry::new(filler)),
            Err(TrySendError::Full(_))
        ));
        assert_eq!(fixture.rejections(MailboxOutcome::Dropped), 0);
        Ok(())
    })
}

#[test]
fn a_queue_takes_1024_one_chunk_entries_below_the_soft_budget() -> TestResult {
    Runtime::new()?.block_on(async {
        let fixture = Fixture::new(MailboxBudget::PRODUCTION);
        let stanza = presence("").await?;
        for _ in 0..1024 {
            fixture
                .sender
                .try_send(MailboxEntry::new(stanza.clone()))
                .map_err(|_| "refused")?;
        }
        assert!(matches!(
            fixture.sender.try_send(MailboxEntry::new(stanza)),
            Err(TrySendError::Full(_))
        ));
        assert_eq!(fixture.inbound.len(), 1024);
        assert_eq!(fixture.rejections(MailboxOutcome::Refused), 1);
        Ok(())
    })
}

#[test]
fn state_bearing_entries_are_taken_up_to_2048() -> TestResult {
    Runtime::new()?.block_on(async {
        let fixture = Fixture::new(MailboxBudget::PRODUCTION);
        let stanza = presence("unavailable").await?;
        for _ in 0..1024 {
            fixture
                .sender
                .try_send(MailboxEntry::new(stanza.clone()))
                .map_err(|_| "refused")?;
        }
        for admitted in 1..=1024 {
            fixture
                .sender
                .try_send_stateful(MailboxEntry::new(stanza.clone()))
                .map_err(|_| format!("state-bearing entry {admitted} was refused"))?;
            assert_eq!(fixture.rejections(MailboxOutcome::OverBudget), admitted);
        }
        assert!(matches!(
            fixture.sender.try_send_stateful(MailboxEntry::new(stanza)),
            Err(TrySendError::Full(_))
        ));
        assert_eq!(fixture.inbound.len(), 2048);
        Ok(())
    })
}

#[test]
fn an_entry_that_shares_its_arena_is_charged_one_chunk() -> TestResult {
    use lonewolf_util::arena::ArenaConfig;
    use lonewolf_xmpp::stanza::{MessageType, Stanza, StanzaNamespace};
    Runtime::new()?.block_on(async {
        let fixture = Fixture::new(MailboxBudget::entries(2, 2));
        let mut arena = Arena::try_new_in(ArenaConfig::default(), GlobalChunkAllocator)?;
        let mut build = || {
            Stanza::builder_in(
                StanzaType::Message(MessageType::Chat),
                StanzaNamespace::Client,
                &mut arena,
            )
            .build()
        };
        let (first, second) = (build()?, build()?);
        let (first, second) = RoutedStanza::from_parts_pair(first, second, arena);
        assert_eq!(first.reserved_bytes(), 4096);
        for (stanza, used) in [(first, 4096), (second, 8192)] {
            fixture
                .sender
                .try_send(MailboxEntry::new(stanza))
                .map_err(|_| "refused")?;
            assert_eq!(fixture.sender.used.load(Ordering::Relaxed), used);
        }
        assert!(matches!(
            fixture
                .sender
                .try_send(MailboxEntry::new(presence("").await?)),
            Err(TrySendError::Full(_))
        ));
        Ok(())
    })
}
