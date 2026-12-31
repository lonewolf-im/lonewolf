// SPDX-License-Identifier: Apache-2.0

use std::array;
use std::cell::Cell;
use std::error::Error;
use std::future::poll_fn;
use std::hash::{BuildHasher, RandomState};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::task::Poll;
use std::thread;

use async_lock::Mutex;
use compio::runtime::Runtime;
use futures_util::future::try_join_all;
use lonewolf_auth::scram::{
    SCRAM_POLICY_ITERATIONS, ScramCredentials, ScramSha1Verifier, ScramVerifier,
};
use lonewolf_storage::account::{AccountKey, AccountReads, AccountWrites, NewAccount};
use lonewolf_storage::blocking::{BlockChange, BlockingReads, BlockingWrites};
use lonewolf_storage::roster::RosterJid;
use lonewolf_storage::{RedbStorage, Storage, WriteTransaction};
use lonewolf_util::arena::{Arena, ArenaConfig};
use lonewolf_xmpp::jid::{Jid, JidRef};
use redb::Database;
use redb::backends::InMemoryBackend;

use super::Order;

type TestResult<T = ()> = Result<T, Box<dyn Error + Send + Sync>>;

/// Set it to the seed of a failed run to repeat the same operations. The threads can still interleave differently.
const SEED: &str = "LONEWOLF_ORDER_SEED";
const SENDER: &str = "alice@example.com";
const OWNERS: [&str; 3] = ["bob@example.com", "carol@example.com", "dave@example.com"];
const THREADS: usize = 4;
const TASKS: usize = 4;
const STEPS: usize = 300;

struct Random(Cell<u64>);

impl Random {
    fn below(&self, limit: u64) -> u64 {
        let mut state = self.0.get();
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        self.0.set(state);
        state % limit
    }

    async fn pause(&self) {
        let mut turns = self.below(1 << self.below(8));
        poll_fn(|context| {
            if turns == 0 {
                return Poll::Ready(());
            }
            turns -= 1;
            context.waker().wake_by_ref();
            Poll::Pending
        })
        .await;
    }
}

struct Owner {
    account: AccountKey,
    /// The last version whose turn has come.
    delivered: AtomicU64,
    has_sessions: AtomicBool,
}

/// The blocklist of an owner holds one rule, which names its version. A deleted account has none.
struct Server {
    order: Arc<Order>,
    storage: RedbStorage,
    sender: AccountKey,
    owners: Vec<Owner>,
    versions: AtomicU64,
    /// The server deletes one account at a time.
    deletions: Mutex<()>,
}

fn jid<T>(value: &str, convert: impl FnOnce(JidRef<'_>) -> T) -> TestResult<T> {
    let mut arena = Arena::try_new(ArenaConfig::default())?;
    let jid = Jid::parse_in(value, &mut arena)?;
    Ok(convert(jid.resolve(&arena)?))
}

async fn version(view: &impl BlockingReads, owner: &Owner) -> TestResult<Option<u64>> {
    let rules = view.blocklist(&owner.account).await?;
    let version = rules
        .first()
        .map(|rule| rule.as_str().trim_end_matches(".example").parse());
    Ok(version.transpose()?)
}

impl Server {
    fn new() -> TestResult<Self> {
        let owners = OWNERS.iter().map(|owner| {
            Ok(Owner {
                account: jid(owner, |jid| AccountKey::try_from(jid))??,
                delivered: AtomicU64::new(0),
                has_sessions: AtomicBool::new(false),
            })
        });
        Ok(Self {
            order: Order::new(),
            storage: RedbStorage::new(
                Database::builder().create_with_backend(InMemoryBackend::new())?,
            )?,
            sender: jid(SENDER, |jid| AccountKey::try_from(jid))??,
            owners: owners.collect::<TestResult<_>>()?,
            versions: AtomicU64::new(0),
            deletions: Mutex::new(()),
        })
    }

    async fn play(&self, random: &Random) -> TestResult {
        for _ in 0..STEPS {
            let owner = &self.owners[random.below(OWNERS.len() as u64) as usize];
            match random.below(20) {
                0 => self.delete(owner, random).await?,
                1..3 => self.change(owner, false, random).await?,
                3..5 => self.change(owner, true, random).await?,
                5..8 => self.come_online(owner, random).await?,
                _ => self.send(owner, random).await?,
            }
        }
        Ok(())
    }

    async fn send(&self, owner: &Owner, random: &Random) -> TestResult {
        let accounts = vec![self.sender.clone(), owner.account.clone()];
        let (view, mut ticket) = self
            .order
            .read(accounts, async || {
                random.pause().await;
                let view = self.storage.begin_read().await?;
                random.pause().await;
                TestResult::Ok(view)
            })
            .await?;
        let seen = version(&view, owner).await?;
        random.pause().await;
        ticket.turn().await;
        let delivered = owner.delivered.load(Ordering::SeqCst);
        match seen {
            Some(seen) if seen < delivered => {
                Err(format!("a message that saw {seen} came after {delivered}").into())
            }
            None if owner.has_sessions.load(Ordering::SeqCst) => {
                Err("a message that saw a deletion reached a session".into())
            }
            _ => Ok(()),
        }
    }

    async fn change(&self, owner: &Owner, blocks: bool, random: &Random) -> TestResult {
        let mut write = self.storage.begin_write().await?;
        if write.account(&owner.account).await?.is_none() {
            let verifier =
                ScramSha1Verifier::new([1; 16], SCRAM_POLICY_ITERATIONS, [2; 20], [3; 20]);
            let account = NewAccount {
                key: owner.account.clone(),
                credentials: ScramCredentials::new(ScramVerifier::Sha1(verifier)),
            };
            write.create_account(account).await?;
        }
        let next = self.versions.fetch_add(1, Ordering::SeqCst) + 1;
        let rule = jid(&format!("{next}.example"), |jid| RosterJid::from(jid))?;
        write
            .change_blocklist(&owner.account, BlockChange::Clear)
            .await?;
        write
            .change_blocklist(&owner.account, BlockChange::Block(&[rule]))
            .await?;
        random.pause().await;
        let accounts = vec![owner.account.clone()];
        let mut ticket = if blocks {
            let extend = async |_, _: &mut _| random.pause().await;
            self.order
                .fix_block(&owner.account, accounts, write.commit(), extend)
                .await?
        } else {
            self.order.fix(accounts, write.commit()).await?.1
        };
        random.pause().await;
        ticket.turn().await;
        let delivered = owner.delivered.swap(next, Ordering::SeqCst);
        owner.has_sessions.store(true, Ordering::SeqCst);
        if delivered > next {
            return Err(format!("change {next} came after {delivered}").into());
        }
        Ok(())
    }

    async fn come_online(&self, owner: &Owner, random: &Random) -> TestResult {
        let accounts = vec![owner.account.clone()];
        let (view, mut ticket) = self.order.fix(accounts, self.storage.begin_read()).await?;
        let seen = version(&view, owner).await?;
        random.pause().await;
        ticket.turn().await;
        let exists = owner.has_sessions.load(Ordering::SeqCst);
        let delivered = exists.then(|| owner.delivered.load(Ordering::SeqCst));
        if seen != delivered {
            return Err(format!("a session that saw {seen:?} came after {delivered:?}").into());
        }
        Ok(())
    }

    async fn delete(&self, owner: &Owner, random: &Random) -> TestResult {
        let _deletion = self.deletions.lock().await;
        let mut write = self.storage.begin_write().await?;
        if write.account(&owner.account).await?.is_some() {
            write.delete_account(&owner.account).await?;
        }
        write.delete_blocklist(&owner.account).await?;
        let _mark = self.order.mark_deletion(&owner.account);
        let ((), mut ticket) = self.order.fix_all(write.commit()).await?;
        ticket.turn().await;
        random.pause().await;
        owner.has_sessions.store(false, Ordering::SeqCst);
        Ok(())
    }
}

#[test]
fn views_match_the_order_of_messages_changes_blocks_and_deletions() -> TestResult {
    let seed = match std::env::var(SEED) {
        Ok(seed) => seed.parse()?,
        Err(_) => RandomState::new().hash_one(SEED),
    };
    let server = Server::new()?;
    let play = |thread: usize| {
        Runtime::new()?.block_on(try_join_all((0..TASKS).map(|task| {
            let number = (thread * TASKS + task + 1) as u64;
            let state = seed ^ number.wrapping_mul(0x9E37_79B9_7F4A_7C15);
            let random = Random(Cell::new(state.max(1)));
            let server = &server;
            async move { server.play(&random).await }
        })))
    };
    let played = thread::scope(|scope| {
        let threads: [_; THREADS] = array::from_fn(|thread| scope.spawn(move || play(thread)));
        for thread in threads {
            thread.join().map_err(|_| "a thread panicked")??;
        }
        TestResult::Ok(())
    });
    if let Err(error) = played {
        return Err(format!("{SEED}={seed}: {error}").into());
    }
    assert!(server.order.lines.lock().waiting.is_empty());
    Ok(())
}
