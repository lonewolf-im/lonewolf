// SPDX-License-Identifier: Apache-2.0

pub(crate) struct Random(pub(crate) u64);

impl Random {
    pub(crate) fn below(&mut self, limit: usize) -> usize {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        (self.0 % limit as u64) as usize
    }

    pub(crate) fn pick<'a, T: AsRef<str>>(&mut self, values: &'a [T]) -> &'a str {
        values[self.below(values.len())].as_ref()
    }
}

pub(crate) fn declarations(count: usize) -> String {
    (0..count)
        .map(|index| format!(" xmlns:p{index}='urn:test:{index}'"))
        .collect()
}
