// SPDX-License-Identifier: Apache-2.0

use std::ops::Range;

use lonewolf_xmpp::stanza::rsm::{Page, Reply};

/// One page asked of a list whose UIDs are in byte order.
#[derive(Clone, Debug, Eq, PartialEq)]
pub(in crate::muc) struct PageRequest {
    /// False when the request had no `<set/>`.
    pub(in crate::muc) paged: bool,
    /// Already clamped to the page maximum.
    pub(in crate::muc) max: usize,
    pub(in crate::muc) position: PagePosition,
    /// The bytes left for items and the `<set/>` once the rest of the reply is counted.
    pub(in crate::muc) budget: usize,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(in crate::muc) enum PagePosition {
    Start,
    After(Box<str>),
    Before(Box<str>),
    /// The page that ends with the last item.
    End,
    /// The page that starts at this zero-based position.
    Index(usize),
}

impl PageRequest {
    pub(in crate::muc) fn uid_len(&self) -> usize {
        match &self.position {
            PagePosition::After(uid) | PagePosition::Before(uid) => uid.len(),
            PagePosition::Start | PagePosition::End | PagePosition::Index(_) => 0,
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(in crate::muc) struct ListPage<T> {
    pub(in crate::muc) items: Vec<T>,
    /// None when the reply carries no `<set/>`.
    pub(in crate::muc) set: Option<PageSet>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(in crate::muc) struct PageSet {
    /// Position of the first item in the full list; None for a page without items.
    pub(in crate::muc) index: Option<usize>,
    pub(in crate::muc) count: usize,
}

/// The positions of one page in a list, and the `<set/>` its reply carries.
#[derive(Debug, Eq, PartialEq)]
pub(in crate::muc) struct Selection {
    pub(in crate::muc) range: Range<usize>,
    pub(in crate::muc) set: Option<PageSet>,
}

/// Selects the page that `request` asks of `list`, which is in byte order of `uid` with no UID repeated.
///
/// An unpaged request gets the whole list when it fits without a `<set/>`. Otherwise the first item of a page is taken
/// whatever its length, so paging always moves on, and each later item only while the page's items and its `<set/>`
/// fit the budget. A page stops at the first item that does not fit, so it never skips one.
pub(in crate::muc) fn select<T>(
    list: &[T],
    uid: impl Fn(&T) -> &str,
    item_len: impl Fn(&T) -> usize,
    request: &PageRequest,
) -> Selection {
    let count = list.len();
    if count == 0 {
        return Selection {
            range: 0..0,
            set: None,
        };
    }
    let whole = |range: &Range<usize>| !request.paged && range.start == 0 && range.end == count;
    let fits = |range: Range<usize>, used: usize| {
        let set = Reply {
            page: Some(Page {
                first: uid(&list[range.start]),
                index: Some(range.start),
                last: uid(&list[range.end - 1]),
            }),
            count: Some(count),
        };
        used + set.written_len() <= request.budget
    };
    let forward = |start: usize| {
        let (mut end, mut used) = (start, 0);
        while end < count && end - start < request.max {
            used += item_len(&list[end]);
            if end > start && !fits(start..end + 1, used) {
                break;
            }
            end += 1;
        }
        start..end
    };
    let backward = |end: usize| {
        let (mut start, mut used) = (end, 0);
        while start > 0 && end - start < request.max {
            used += item_len(&list[start - 1]);
            if start < end && !fits(start - 1..end, used) {
                break;
            }
            start -= 1;
        }
        start..end
    };
    let range = match &request.position {
        PagePosition::Start
            if !request.paged
                && count <= request.max
                && list.iter().map(&item_len).sum::<usize>() <= request.budget =>
        {
            0..count
        }
        PagePosition::Start => forward(0),
        PagePosition::After(after) => forward(list.partition_point(|item| uid(item) <= &**after)),
        PagePosition::Index(index) => forward((*index).min(count)),
        PagePosition::End => backward(count),
        PagePosition::Before(before) => {
            backward(list.partition_point(|item| uid(item) < &**before))
        }
    };
    let set = if range.is_empty() {
        Some(PageSet { index: None, count })
    } else if whole(&range) {
        None
    } else {
        Some(PageSet {
            index: Some(range.start),
            count,
        })
    };
    Selection { range, set }
}

#[cfg(test)]
mod tests;
