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
const BEST_EFFORT_ENTRIES: usize = 48;

struct Fixture {
    sender: MailboxSender<Allocator>,
    inbound: Receiver<MailboxEntry<Allocator>>,
    metrics: Arc<RouterMetrics>,
}

impl Fixture {
    fn new() -> Self {
        let metrics = Arc::new(RouterMetrics::new(1, NonZeroUsize::MIN));
        let (outbound, inbound) = async_channel::bounded(QUEUE_CAPACITY);
        Self {
            sender: MailboxSender::new(outbound, Arc::clone(&metrics)),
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
fn best_effort_entries_are_dropped_at_the_entry_headroom_without_error() -> TestResult {
    Runtime::new()?.block_on(async {
        let fixture = Fixture::new();
        let stanza = presence("").await?;
        for _ in 0..BEST_EFFORT_ENTRIES {
            fixture
                .sender
                .try_send_best_effort(MailboxEntry::new(stanza.clone()))
                .map_err(|_| "refused")?;
        }
        assert_eq!(fixture.inbound.len(), BEST_EFFORT_ENTRIES);
        for _ in 0..4 {
            fixture
                .sender
                .try_send_best_effort(MailboxEntry::new(stanza.clone()))
                .map_err(|_| "refused")?;
        }
        assert_eq!(fixture.inbound.len(), BEST_EFFORT_ENTRIES);
        assert_eq!(fixture.rejections(MailboxOutcome::Dropped), 4);
        assert_eq!(fixture.rejections(MailboxOutcome::Refused), 0);
        Ok(())
    })
}

#[test]
fn best_effort_entries_are_dropped_over_the_byte_budget_without_error() -> TestResult {
    Runtime::new()?.block_on(async {
        let fixture = Fixture::new();
        let stanza = dense().await?;
        for _ in 0..16 {
            fixture
                .sender
                .try_send_best_effort(MailboxEntry::new(stanza.clone()))
                .map_err(|_| "refused")?;
        }
        let admitted = fixture.inbound.len();
        assert!((1..BEST_EFFORT_ENTRIES).contains(&admitted), "{admitted}");
        assert!(fixture.sender.used.load(Ordering::Relaxed) <= RESOURCE_QUEUE_BYTES);
        assert_eq!(
            fixture.rejections(MailboxOutcome::Dropped),
            (16 - admitted) as u64
        );
        assert_eq!(fixture.rejections(MailboxOutcome::Refused), 0);
        Ok(())
    })
}

#[test]
fn best_effort_entries_report_a_closed_mailbox() -> TestResult {
    Runtime::new()?.block_on(async {
        let fixture = Fixture::new();
        fixture.sender.close();
        let result = fixture
            .sender
            .try_send_best_effort(MailboxEntry::new(presence("").await?));
        assert!(matches!(result, Err(TrySendError::Closed(_))));
        Ok(())
    })
}

#[test]
fn required_entries_are_admitted_after_best_effort_entries_filled_the_queue() -> TestResult {
    Runtime::new()?.block_on(async {
        let fixture = Fixture::new();
        let stanza = presence("unavailable").await?;
        for _ in 0..QUEUE_CAPACITY {
            fixture
                .sender
                .try_send_best_effort(MailboxEntry::new(stanza.clone()))
                .map_err(|_| "refused")?;
        }
        assert_eq!(fixture.inbound.len(), BEST_EFFORT_ENTRIES);
        for _ in BEST_EFFORT_ENTRIES..QUEUE_CAPACITY {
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
        assert_eq!(fixture.rejections(MailboxOutcome::Refused), 0);
        Ok(())
    })
}

#[test]
fn required_entries_use_the_byte_headroom_after_best_effort_entries_filled_the_budget() -> TestResult
{
    Runtime::new()?.block_on(async {
        let fixture = Fixture::new();
        let stanza = dense().await?;
        for _ in 0..16 {
            fixture
                .sender
                .try_send_best_effort(MailboxEntry::new(stanza.clone()))
                .map_err(|_| "refused")?;
        }
        let best_effort = fixture.inbound.len();
        let mut required = 0;
        while fixture
            .sender
            .try_send_stateful(MailboxEntry::new(stanza.clone()))
            .is_ok()
        {
            required += 1;
            assert!(required < 16);
        }
        assert!(required >= 1, "{best_effort}");
        assert!(fixture.sender.used.load(Ordering::Relaxed) <= RESOURCE_HARD_BYTES);
        assert_eq!(fixture.rejections(MailboxOutcome::Refused), 1);
        assert_eq!(fixture.rejections(MailboxOutcome::OverBudget), required);
        Ok(())
    })
}

#[test]
fn plain_entries_are_refused_as_full_at_the_entry_headroom() -> TestResult {
    Runtime::new()?.block_on(async {
        let fixture = Fixture::new();
        let stanza = presence("").await?;
        for _ in 0..BEST_EFFORT_ENTRIES {
            fixture
                .sender
                .try_send(MailboxEntry::new(stanza.clone()))
                .map_err(|_| "refused")?;
        }
        assert!(matches!(
            fixture.sender.try_send(MailboxEntry::new(stanza)),
            Err(TrySendError::Full(_))
        ));
        assert_eq!(fixture.inbound.len(), BEST_EFFORT_ENTRIES);
        Ok(())
    })
}

#[test]
fn required_entries_are_admitted_after_plain_entries_filled_the_queue() -> TestResult {
    Runtime::new()?.block_on(async {
        let fixture = Fixture::new();
        let stanza = presence("unavailable").await?;
        for _ in 0..QUEUE_CAPACITY {
            let _ = fixture.sender.try_send(MailboxEntry::new(stanza.clone()));
        }
        assert_eq!(fixture.inbound.len(), BEST_EFFORT_ENTRIES);
        for _ in BEST_EFFORT_ENTRIES..QUEUE_CAPACITY {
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
        let fixture = Fixture::new();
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
                .try_send_presence(MailboxEntry::new(stanza), Delivery::Required),
            Err(TrySendError::Full(_))
        ));
        Ok(())
    })
}

#[test]
fn presence_kinds_follow_their_delivery_class() -> TestResult {
    Runtime::new()?.block_on(async {
        for (kind, delivery, required) in [
            ("", Delivery::Required, false),
            ("error", Delivery::Required, false),
            ("subscribe", Delivery::Required, false),
            ("subscribed", Delivery::Required, false),
            ("unsubscribe", Delivery::Required, false),
            ("unsubscribed", Delivery::Required, false),
            ("unavailable", Delivery::BestEffort, false),
            ("unavailable", Delivery::Required, true),
        ] {
            let fixture = Fixture::new();
            let filler = presence("unavailable").await?;
            for _ in 0..BEST_EFFORT_ENTRIES {
                fixture
                    .sender
                    .try_send_stateful(MailboxEntry::new(filler.clone()))
                    .map_err(|_| "refused")?;
            }
            fixture
                .sender
                .try_send_presence(MailboxEntry::new(presence(kind).await?), delivery)
                .map_err(|_| format!("{kind:?} {delivery:?} was refused"))?;
            assert_eq!(
                fixture.inbound.len(),
                BEST_EFFORT_ENTRIES + usize::from(required),
                "{kind:?} {delivery:?}"
            );
        }
        Ok(())
    })
}
