// SPDX-License-Identifier: Apache-2.0

pub mod redb;

use std::fmt;
use std::future::Future;
use std::num::NonZeroUsize;

use crate::StorageError;
use crate::account::AccountKey;
use crate::error::domain_error;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct PrivateXmlQuota {
    pub max_items: NonZeroUsize,
    /// Counts the stored XML bytes of all elements of one account.
    pub max_bytes: NonZeroUsize,
}

impl PrivateXmlQuota {
    /// Whether an account can go from `before` to `after`, each a number of elements and their bytes. An account above
    /// the quota can still change what it has, if it does not grow.
    pub fn allows(&self, before: (usize, usize), after: (usize, usize)) -> bool {
        after.0 <= self.max_items.get().max(before.0)
            && after.1 <= self.max_bytes.get().max(before.1)
    }
}

impl Default for PrivateXmlQuota {
    fn default() -> Self {
        Self {
            max_items: const { NonZeroUsize::new(50).unwrap() },
            max_bytes: const { NonZeroUsize::new(2_097_152).unwrap() },
        }
    }
}

#[derive(Clone, Copy)]
pub struct PrivateXmlChange<'a> {
    pub namespace: &'a str,
    pub name: &'a str,
    /// `None` removes the element.
    pub xml: Option<&'a str>,
}

impl fmt::Debug for PrivateXmlChange<'_> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("PrivateXmlChange")
            .finish_non_exhaustive()
    }
}

#[derive(Eq, PartialEq)]
pub struct StoredPrivateXml {
    pub xml: Box<str>,
}

impl fmt::Debug for StoredPrivateXml {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("StoredPrivateXml")
            .finish_non_exhaustive()
    }
}

#[derive(Eq, PartialEq)]
pub struct PrivateXmlEntry {
    pub namespace: Box<str>,
    pub name: Box<str>,
    /// Counts the stored XML, as [`PrivateXmlQuota::max_bytes`] does.
    pub bytes: usize,
}

impl fmt::Debug for PrivateXmlEntry {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("PrivateXmlEntry")
            .finish_non_exhaustive()
    }
}

#[derive(Debug)]
pub enum PrivateXmlError {
    NoAccount,
    QuotaExceeded,
    Storage(StorageError),
}

pub trait PrivateXmlReads {
    /// Returns UTF-8 data without checking XML, account existence, or current quotas.
    fn private_xml(
        &self,
        owner: &AccountKey,
        namespace: &str,
        name: &str,
    ) -> impl Future<Output = Result<Option<StoredPrivateXml>, PrivateXmlError>> + Send;

    /// Lists every stored element without its XML, and nothing for a missing account.
    fn private_xml_entries(
        &self,
        owner: &AccountKey,
    ) -> impl Future<Output = Result<Vec<PrivateXmlEntry>, PrivateXmlError>> + Send;
}

/// Drop the transaction after a [`PrivateXmlError::Storage`] error to abort every change.
pub trait PrivateXmlWrites {
    /// Applies changes in order, so the last change to an element wins.
    ///
    /// Requires an account; element count and byte total must each fit the quota or not grow.
    /// `NoAccount` and `QuotaExceeded` leave the transaction unchanged and committable.
    fn update_private_xml(
        &mut self,
        owner: &AccountKey,
        changes: &[PrivateXmlChange<'_>],
        quota: PrivateXmlQuota,
    ) -> impl Future<Output = Result<(), PrivateXmlError>> + Send;

    /// Removes every element without reading it and succeeds when nothing is stored.
    fn clear_private_xml(
        &mut self,
        owner: &AccountKey,
    ) -> impl Future<Output = Result<(), PrivateXmlError>> + Send;
}

domain_error!(PrivateXmlError, "private XML storage failed", {
    NoAccount => "private XML owner has no account",
    QuotaExceeded => "private XML exceeds the account quota",
});

#[cfg(test)]
mod tests;
