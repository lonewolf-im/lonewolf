// SPDX-License-Identifier: Apache-2.0

use std::fmt;

use prometheus_client::encoding::{DescriptorEncoder, EncodeLabelSet, EncodeMetric};
use prometheus_client::metrics::MetricType;
use prometheus_client::metrics::counter::ConstCounter;

/// Declares a metric label enum whose `ALL` keeps declaration order, so a value's discriminant indexes its counter.
macro_rules! label {
    ($(#[$meta:meta])* $vis:vis $name:ident { $($(#[$note:meta])* $value:ident => $text:literal,)+ }) => {
        $(#[$meta])*
        #[derive(Clone, Copy, Debug, Eq, PartialEq)]
        $vis enum $name {
            $($(#[$note])* $value,)+
        }

        impl $name {
            $vis const ALL: [Self; [$($text),+].len()] = [$(Self::$value),+];

            $vis fn as_str(self) -> &'static str {
                match self {
                    $(Self::$value => $text,)+
                }
            }
        }
    };
}

pub(crate) use label;

/// Leaves out the samples that are zero, and the whole family when all are.
pub(crate) fn encode_counter<L: EncodeLabelSet>(
    encoder: &mut DescriptorEncoder<'_>,
    name: &str,
    help: &str,
    samples: impl IntoIterator<Item = (L, u64)>,
) -> Result<(), fmt::Error> {
    let mut samples = samples
        .into_iter()
        .filter(|(_, value)| *value != 0)
        .peekable();
    if samples.peek().is_none() {
        return Ok(());
    }
    let mut family = encoder.encode_descriptor(name, help, None, MetricType::Counter)?;
    for (labels, value) in samples {
        ConstCounter::new(value).encode(family.encode_family(&labels)?)?;
    }
    Ok(())
}
