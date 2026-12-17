// SPDX-License-Identifier: Apache-2.0

//! Separates account metadata from credentials and defines atomic mutations.

pub mod redb;

use std::future::Future;
use std::num::NonZeroUsize;

use lonewolf_auth::scram::{ScramCredentials, ScramHash, ScramVerifier};

use crate::StorageError;
use crate::error::domain_error;

mod key;

pub use key::{AccountKey, AccountKeyError};

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Account {
    pub key: AccountKey,
}

#[derive(Debug)]
pub struct NewAccount {
    pub key: AccountKey,
    pub credentials: ScramCredentials,
}

#[derive(Debug)]
pub enum AccountError {
    AlreadyExists,
    NotFound,
    UnsupportedIterations,
    Storage(StorageError),
}

/// Account reads available on any transaction.
pub trait AccountReads {
    /// Returns `None` if the account is absent.
    ///
    /// # Errors
    ///
    /// Returns [`AccountError::Storage`] if storage fails or the stored record is invalid.
    fn account(
        &self,
        key: &AccountKey,
    ) -> impl Future<Output = Result<Option<Account>, AccountError>> + Send;

    /// Returns `None` if the account or the requested hash is absent.
    ///
    /// # Errors
    ///
    /// Returns [`AccountError::Storage`] if storage fails or the stored record is invalid.
    fn scram(
        &self,
        key: &AccountKey,
        hash: ScramHash,
    ) -> impl Future<Output = Result<Option<ScramVerifier>, AccountError>> + Send;

    /// Returns up to `limit` accounts in canonical key order, starting after `after`.
    ///
    /// A missing `after` key is a valid cursor: listing resumes at the next stored key.
    /// A key whose username is no longer valid is listed as stored, so that the account can be deleted.
    ///
    /// # Errors
    ///
    /// Returns [`AccountError::Storage`] if storage fails or a stored record or any other key is
    /// invalid.
    fn accounts_after(
        &self,
        after: Option<&AccountKey>,
        limit: NonZeroUsize,
    ) -> impl Future<Output = Result<Vec<Account>, AccountError>> + Send;
}

/// Account writes, each taking effect when the transaction commits.
pub trait AccountWrites {
    /// Creates the account and its credentials without replacement.
    ///
    /// # Errors
    ///
    /// Returns [`AccountError::AlreadyExists`] if the key exists,
    /// [`AccountError::UnsupportedIterations`] for a non-policy verifier,
    /// or [`AccountError::Storage`] if storage fails.
    fn create_account(
        &mut self,
        account: NewAccount,
    ) -> impl Future<Output = Result<(), AccountError>> + Send;

    /// Removes the account and all its credentials.
    ///
    /// # Errors
    ///
    /// Returns [`AccountError::NotFound`] if the account is absent,
    /// or [`AccountError::Storage`] if storage fails.
    fn delete_account(
        &mut self,
        key: &AccountKey,
    ) -> impl Future<Output = Result<(), AccountError>> + Send;

    /// Replaces all credentials, removing any omitted hashes.
    ///
    /// # Errors
    ///
    /// Returns [`AccountError::NotFound`] if the account is absent,
    /// [`AccountError::UnsupportedIterations`] for a non-policy verifier,
    /// or [`AccountError::Storage`] if storage fails.
    fn replace_credentials(
        &mut self,
        key: &AccountKey,
        credentials: ScramCredentials,
    ) -> impl Future<Output = Result<(), AccountError>> + Send;
}

domain_error!(AccountError, "account storage failed", {
    AlreadyExists => "account already exists",
    NotFound => "account not found",
    UnsupportedIterations => "SCRAM iteration count is not supported",
});

#[cfg(test)]
mod tests;
