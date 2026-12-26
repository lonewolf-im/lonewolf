// SPDX-License-Identifier: Apache-2.0

use std::collections::BTreeSet;

use ::redb::{ReadableTable, Table, TableDefinition, WriteTransaction};
use lonewolf_xmpp::jid::JidRef;

use super::{
    BlockChange, BlockDelta, BlockError, BlockingReads, BlockingWrites, MAX_BLOCKLIST_ITEM_BYTES,
    MAX_BLOCKLIST_ITEMS,
};
use crate::StorageError;
use crate::account::AccountKey;
use crate::account::redb::account_exists;
use crate::redb::{
    RedbBackendRead, RedbBackendWrite, decode_contact, report_skipped, storage_error,
};
use crate::roster::RosterJid;

pub(crate) const ITEMS: TableDefinition<(&str, &str), ()> =
    TableDefinition::new("lonewolf_blocklist");

pub(crate) fn initialize(transaction: &WriteTransaction) -> Result<(), StorageError> {
    transaction.open_table(ITEMS).map_err(storage_error)?;
    Ok(())
}

struct LookupJid {
    text: Box<str>,
    bare_end: usize,
    domain_start: usize,
}

impl LookupJid {
    fn new(jid: JidRef<'_>) -> Self {
        let bare_end = jid.bare().as_str().len();
        Self {
            text: Box::from(jid.as_str()),
            bare_end,
            domain_start: bare_end - jid.domainpart().len(),
        }
    }

    fn is_blocked(
        &self,
        table: &impl ReadableTable<(&'static str, &'static str), ()>,
        owner: &str,
    ) -> Result<bool, StorageError> {
        let full = self.text.as_ref();
        let bare = &full[..self.bare_end];
        let domain = &bare[self.domain_start..];
        if table.get((owner, full)).map_err(storage_error)?.is_some() {
            return Ok(true);
        }
        if full != bare && table.get((owner, bare)).map_err(storage_error)?.is_some() {
            return Ok(true);
        }
        Ok(bare != domain && table.get((owner, domain)).map_err(storage_error)?.is_some())
    }
}

macro_rules! blocking_reads {
    ($handle:ty) => {
        impl BlockingReads for $handle {
            async fn blocklist(&self, owner: &AccountKey) -> Result<Vec<RosterJid>, BlockError> {
                let owner = owner.clone();
                self.read(move |transaction| {
                    let table = transaction.open_table(ITEMS).map_err(storage_error)?;
                    load_rules(&table, owner.as_str()).map_err(BlockError::from)
                })
                .await
            }

            async fn is_blocked(
                &self,
                owner: &AccountKey,
                peer: JidRef<'_>,
            ) -> Result<bool, BlockError> {
                let owner = owner.clone();
                let peer = LookupJid::new(peer);
                self.read(move |transaction| {
                    let table = transaction.open_table(ITEMS).map_err(storage_error)?;
                    peer.is_blocked(&table, owner.as_str())
                        .map_err(BlockError::from)
                })
                .await
            }
        }
    };
}

blocking_reads!(RedbBackendRead);
blocking_reads!(RedbBackendWrite);

enum OwnedChange {
    Block(Vec<RosterJid>),
    Unblock(Vec<RosterJid>),
    Clear,
}

impl BlockingWrites for RedbBackendWrite {
    async fn change_blocklist(
        &mut self,
        owner: &AccountKey,
        change: BlockChange<'_>,
    ) -> Result<BlockDelta, BlockError> {
        let change = match change {
            BlockChange::Block(items) => OwnedChange::Block(distinct_block_items(items)?),
            BlockChange::Unblock(items) => OwnedChange::Unblock(items.to_vec()),
            BlockChange::Clear => OwnedChange::Clear,
        };
        let owner = owner.clone();
        self.run(move |transaction| update(transaction, owner.as_str(), change))
            .await
    }

    async fn delete_blocklist(&mut self, owner: &AccountKey) -> Result<(), StorageError> {
        let owner = owner.clone();
        self.run(move |transaction| {
            let mut table = transaction.open_table(ITEMS).map_err(storage_error)?;
            erase_rules(&mut table, owner.as_str())
        })
        .await
    }
}

fn distinct_block_items(items: &[RosterJid]) -> Result<Vec<RosterJid>, BlockError> {
    let mut unique = BTreeSet::new();
    for item in items {
        unique.insert(item);
        if unique.len() > MAX_BLOCKLIST_ITEMS {
            return Err(BlockError::QuotaExceeded);
        }
    }
    Ok(unique.into_iter().cloned().collect())
}

fn load_rules(
    table: &impl ReadableTable<(&'static str, &'static str), ()>,
    owner: &str,
) -> Result<Vec<RosterJid>, StorageError> {
    let end = owner_end(owner);
    let mut rules = Vec::new();
    let mut skipped = 0;
    for entry in table
        .range((owner, "")..(end.as_str(), ""))
        .map_err(storage_error)?
    {
        let (key, _) = entry.map_err(storage_error)?;
        match decode_contact(key.value().1)? {
            Some(rule) => rules.push(rule),
            None => skipped += 1,
        }
    }
    report_skipped(owner, "blocklist", skipped);
    Ok(rules)
}

fn erase_rules(table: &mut Table<'_, (&str, &str), ()>, owner: &str) -> Result<(), StorageError> {
    let end = owner_end(owner);
    table
        .retain_in((owner, "")..(end.as_str(), ""), |_, _| false)
        .map_err(storage_error)
}

// Appending NUL gives the exclusive upper bound for a canonical owner.
fn owner_end(owner: &str) -> String {
    format!("{owner}\0")
}

fn update(
    transaction: &WriteTransaction,
    owner: &str,
    change: OwnedChange,
) -> Result<BlockDelta, BlockError> {
    if matches!(change, OwnedChange::Block(_)) && !account_exists(transaction, owner)? {
        return Err(BlockError::NoAccount);
    }
    let mut table = transaction.open_table(ITEMS).map_err(storage_error)?;
    let mut unchanged = load_rules(&table, owner)?;
    let mut delta = BlockDelta::default();
    match change {
        OwnedChange::Block(mut items) => {
            items.retain(|item| unchanged.binary_search(item).is_err());
            let count = unchanged.len() + items.len();
            if !items.is_empty()
                && (count > MAX_BLOCKLIST_ITEMS
                    || unchanged
                        .iter()
                        .chain(&items)
                        .map(item_bytes)
                        .sum::<usize>()
                        > MAX_BLOCKLIST_ITEM_BYTES)
            {
                return Err(BlockError::QuotaExceeded);
            }
            for item in &items {
                table
                    .insert((owner, item.as_str()), ())
                    .map_err(storage_error)?;
            }
            delta.inserted = items;
        }
        OwnedChange::Unblock(mut items) => {
            items.sort_unstable();
            delta.removed = unchanged
                .extract_if(.., |item| items.binary_search(item).is_ok())
                .collect();
            for item in &delta.removed {
                table
                    .remove((owner, item.as_str()))
                    .map_err(storage_error)?;
            }
        }
        OwnedChange::Clear => {
            // Rules that cannot be read are not in the list, but must not outlive it.
            erase_rules(&mut table, owner)?;
            delta.removed = std::mem::take(&mut unchanged);
        }
    }
    delta.unchanged = unchanged;
    Ok(delta)
}

fn item_bytes(item: &RosterJid) -> usize {
    let text = item.as_str();
    // Match the stanza writer's escaping for double-quoted attributes.
    let escaped_bytes = text
        .bytes()
        .map(|byte| match byte {
            b'&' | b'\t' | b'\n' | b'\r' => 4,
            b'<' | b'>' => 3,
            b'"' => 5,
            _ => 0,
        })
        .sum::<usize>();
    br#"<item jid=""/>"#.len() + text.len() + escaped_bytes
}
