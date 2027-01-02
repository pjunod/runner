//! A file's article list: shared, and copied only by the file that changes.
use crate::{Segment, SegmentState};
use serde::{Deserialize, Deserializer, Serialize, Serializer};
use std::sync::{Arc, Weak};

/// Article records are nearly all of a large queue (millions of message ids),
/// and whole jobs are copied constantly: for every save, rollback image and
/// API read. Cloning this list only takes a reference.
///
/// There is deliberately no `DerefMut`: each mutation must say so, because the
/// first one after a clone copies this file's records.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SegmentList(Arc<Box<[Segment]>>);

/// Recognizes one exact [`SegmentList`] value without keeping its records: the
/// boxed slice leaves only a pointer in the allocation a `Weak` holds on to.
#[derive(Debug, Clone)]
pub struct SegmentListId(Weak<Box<[Segment]>>);

impl SegmentList {
    /// Exclusive access, copying the records if anyone else still holds them.
    pub fn make_mut(&mut self) -> &mut [Segment] {
        let records: &mut Box<[Segment]> = Arc::make_mut(&mut self.0);
        records
    }

    /// Set every state for which `next` returns a different one. A pass that
    /// changes nothing leaves the list shared.
    pub fn update_states(&mut self, mut next: impl FnMut(&Segment) -> Option<SegmentState>) {
        for index in 0..self.0.len() {
            if let Some(state) = next(&self.0[index]) {
                if self.0[index].state != state {
                    self.make_mut()[index].state = state;
                }
            }
        }
    }

    pub fn article(&self, number: u32) -> Option<&Segment> {
        self.iter().find(|segment| segment.number == number)
    }

    /// Set one article's state; false when the list has no such article.
    pub fn set_state(&mut self, number: u32, state: SegmentState) -> bool {
        let Some(index) = self.iter().position(|segment| segment.number == number) else {
            return false;
        };
        if self[index].state != state {
            self.make_mut()[index].state = state;
        }
        true
    }

    pub fn retain(&mut self, mut keep: impl FnMut(&Segment) -> bool) {
        if !self.0.iter().all(&mut keep) {
            *self = self.iter().filter(|s| keep(s)).cloned().collect();
        }
    }

    pub fn id(&self) -> SegmentListId {
        SegmentListId(Arc::downgrade(&self.0))
    }

    /// Whether this is still the value `id` was taken from, unmodified.
    ///
    /// The allocation cannot be reused while `id` exists, and `Arc` never
    /// grants in-place mutation while any other reference, weak ones included,
    /// is alive. The same address therefore means the same records.
    pub fn is(&self, id: &SegmentListId) -> bool {
        std::ptr::eq(Arc::as_ptr(&self.0), id.0.as_ptr())
    }
}

impl Default for SegmentList {
    fn default() -> Self {
        Vec::new().into()
    }
}

impl std::ops::Deref for SegmentList {
    type Target = [Segment];
    fn deref(&self) -> &[Segment] {
        &self.0
    }
}

impl From<Vec<Segment>> for SegmentList {
    fn from(segments: Vec<Segment>) -> Self {
        Self(Arc::new(segments.into_boxed_slice()))
    }
}

impl FromIterator<Segment> for SegmentList {
    fn from_iter<I: IntoIterator<Item = Segment>>(segments: I) -> Self {
        Self::from(Vec::from_iter(segments))
    }
}

impl<'a> IntoIterator for &'a SegmentList {
    type Item = &'a Segment;
    type IntoIter = std::slice::Iter<'a, Segment>;
    fn into_iter(self) -> Self::IntoIter {
        self.0.iter()
    }
}

impl Serialize for SegmentList {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        (**self).serialize(serializer)
    }
}

impl<'de> Deserialize<'de> for SegmentList {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        Vec::deserialize(deserializer).map(Self::from)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn list() -> SegmentList {
        (1..=3)
            .map(|number| Segment {
                message_id: format!("{number}@example").into(),
                number,
                size: 10,
                state: SegmentState::Pending,
            })
            .collect()
    }

    #[test]
    fn a_clone_shares_until_one_side_changes() {
        let mut list = list();
        let copy = list.clone();
        assert!(copy.is(&list.id()));
        list.make_mut()[1].state = SegmentState::Failed;
        assert_eq!(copy[1].state, SegmentState::Pending);
        assert_eq!(list[1].state, SegmentState::Failed);
        assert!(!copy.is(&list.id()));
    }

    #[test]
    fn an_id_never_matches_a_changed_or_replaced_list() {
        let mut first = list();
        let id = first.id();
        // Sole owner: only the id itself prevents an in-place change.
        first.make_mut()[0].state = SegmentState::Failed;
        assert!(!first.is(&id));
        first.make_mut()[0].state = SegmentState::Pending;
        assert!(!first.is(&id));
        drop(first);
        for _ in 0..64 {
            assert!(!list().is(&id), "a freed list's address is not reused");
        }
    }

    #[test]
    fn passes_that_change_nothing_keep_sharing() {
        let mut list = list();
        let id = list.id();
        list.update_states(|_| None);
        list.update_states(|_| Some(SegmentState::Pending));
        list.retain(|_| true);
        assert!(list.is(&id));
        list.update_states(|s| (s.number == 2).then_some(SegmentState::Failed));
        list.retain(|s| s.number != 1);
        assert_eq!(list.len(), 2);
        assert_eq!(list[0].state, SegmentState::Failed);
    }

    #[test]
    fn the_json_form_is_a_plain_array() {
        let list = list();
        let json = serde_json::to_string(&list).unwrap();
        assert_eq!(json, serde_json::to_string(&list.to_vec()).unwrap());
        assert_eq!(serde_json::from_str::<SegmentList>(&json).unwrap(), list);
    }
}
