// SPDX-License-Identifier: Apache-2.0

mod account_delivery;
mod addresses;
pub(crate) mod archive;
mod authentication;
mod binding;
mod component;
mod direct_tls;
mod extensions;
mod header_attributes;
mod lifecycle;
mod metrics;
mod observers;
mod policy;
mod prefixed_content;
mod presence;
mod routing;
mod s2s;
mod s2s_services;
pub(crate) mod services;
mod sessions;
mod stanza_rate;
mod stanza_refusals;
mod stream;
mod stream_errors;
mod stream_opening;
mod tls_hosts;
