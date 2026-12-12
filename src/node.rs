use crate::ids::{Index, NodeId, Term};
use crate::message::{
    AppendEntries, AppendReply, EntryRef, Message, Outgoing, RequestVote, VoteReply,
};
use crate::role::{Progress, Role};
use crate::storage::{CompactError, Storage};
use crate::traits::ActionSink;

// the driver keeps the bytes; a node only borrows them for its lifetime.
#[derive(Debug)]
pub struct Node<'a, R, const P: usize, const L: usize, const C: usize>
where
    R: Role<P>,
{
    pub(crate) id: NodeId,
    pub(crate) storage: &'a mut Storage<P, L, C>,
    pub(crate) role: R,
}

impl<'a, R, const P: usize, const L: usize, const C: usize> Node<'a, R, P, L, C>
where
    R: Role<P>,
{
    pub(crate) fn new(id: NodeId, storage: &'a mut Storage<P, L, C>, role: R) -> Self {
        Self { id, storage, role }
    }

    pub fn id(&self) -> NodeId {
        self.id
    }

    pub fn term(&self) -> Term {
        self.storage.term
    }

    pub fn role(&self) -> &R {
        &self.role
    }

    #[must_use]
    pub fn storage(&self) -> &Storage<P, L, C> {
        &*self.storage
    }

    pub(crate) fn step<'e, S: ActionSink>(
        self,
        event: R::Event<'e>,
        sink: &mut S,
    ) -> R::Outcome<'a, L, C> {
        R::apply(self, event, sink)
    }

    pub(crate) fn change_role<New: Role<P>>(self, role: New) -> Node<'a, New, P, L, C> {
        let Node { id, storage, .. } = self;
        Node { id, storage, role }
    }

    pub(crate) fn observe_term<S: ActionSink>(&mut self, term: Term, sink: &mut S) {
        if term > self.storage.term {
            self.storage.term = term;
            self.storage.voted_for = None;
            sink.persist(term, None);
        }
    }

    pub(crate) fn merge_entries(&mut self, msg: &AppendEntries<'_>) -> bool {
        if !self.storage.log.matches(msg.prev_index, msg.prev_term) {
            return false;
        }
        let mut first_new = msg.entries.len();
        for (offset, wire) in msg.entries.iter().enumerate() {
            let index = Index(msg.prev_index.0.saturating_add(1 + offset as u64));
            if wire.index != index {
                return false;
            }
            match self.storage.log.term_at(index) {
                Some(term) if term == wire.term => {}
                Some(_) | None => {
                    first_new = offset;
                    break;
                }
            }
        }
        let new_entries = &msg.entries[first_new..];
        if !new_entries.is_empty() {
            let Some(index) = first_new
                .checked_add(1)
                .and_then(|offset| msg.prev_index.0.checked_add(offset as u64))
                .map(Index)
            else {
                return false;
            };
            let base = self.storage.log.base().0.saturating_add(1);
            let Some(local_len) = usize::try_from(index.0.saturating_sub(base)).ok() else {
                return false;
            };
            if local_len.saturating_add(new_entries.len()) > L {
                return false;
            }
            if new_entries.iter().any(|wire| wire.command.len() > C) {
                return false;
            }
            self.storage.log.truncate_from(index);
            for wire in new_entries {
                if self
                    .storage
                    .log
                    .append(wire.term, wire.request, wire.command)
                    .is_err()
                {
                    return false;
                }
            }
        }
        true
    }

    pub(crate) fn apply_committed<S: ActionSink>(&mut self, sink: &mut S) {
        while self.storage.applied.0 < self.storage.commit.0 {
            let next = Index(self.storage.applied.0 + 1);
            let Some(entry) = self.storage.log.get(next) else {
                break;
            };
            let reply = if R::REPLIES_TO_CLIENTS {
                entry.request
            } else {
                None
            };
            sink.apply(next, entry.command.as_slice(), reply);
            self.storage.applied = next;
        }
    }

    /// # Errors
    /// `CompactError` when the index is outside the snapshot boundary or the term does not match.
    pub fn compact_log(&mut self, index: Index, term: Term) -> Result<(), CompactError> {
        if index > self.storage.applied {
            return Err(CompactError::BeyondApplied);
        }
        self.storage.log.compact_to(index, term)
    }

    pub(crate) fn apply_entries<S: ActionSink>(
        &mut self,
        leader: NodeId,
        msg: &AppendEntries<'_>,
        sink: &mut S,
    ) -> bool {
        self.observe_term(msg.term, sink);
        sink.reset_election_timer();
        let ok = self.merge_entries(msg);
        let match_index = if ok {
            let new_entries = u64::try_from(msg.entries.len()).unwrap_or(u64::MAX);
            let last_new = Index(msg.prev_index.0.saturating_add(new_entries));
            let target = if msg.leader_commit.0 < last_new.0 {
                msg.leader_commit
            } else {
                last_new
            };
            if target.0 > self.storage.commit.0 {
                self.storage.commit = target;
                self.apply_committed(sink);
            }
            last_new
        } else {
            Index(0)
        };
        self.send_append_reply(leader, ok, match_index, sink);
        ok
    }

    pub(crate) fn send_vote_reply<S: ActionSink>(&self, to: NodeId, granted: bool, sink: &mut S) {
        let reply = VoteReply {
            from: self.id,
            term: self.storage.term,
            granted,
        };
        let version = self.storage.version_for(to);
        let outgoing = Outgoing::with_version(self.id, version, Message::VoteReply(&reply));
        sink.send(to, &outgoing);
    }

    pub(crate) fn send_append_reply<S: ActionSink>(
        &self,
        to: NodeId,
        ok: bool,
        match_index: Index,
        sink: &mut S,
    ) {
        let reply = AppendReply {
            from: self.id,
            term: self.storage.term,
            ok,
            match_index,
        };
        let version = self.storage.version_for(to);
        let outgoing = Outgoing::with_version(self.id, version, Message::AppendReply(&reply));
        sink.send(to, &outgoing);
    }

    // wire entries are views into the log; the stack buffer holds their handles.
    pub(crate) fn send_append_entries<S: ActionSink>(&self, to: NodeId, prev: Index, sink: &mut S) {
        if prev < self.storage.log.base() {
            sink.send_snapshot(
                to,
                self.storage.term,
                self.storage.log.base(),
                self.storage.log.base_term(),
            );
            return;
        }
        let mut wire = [EntryRef::EMPTY; L];
        let source = self.storage.log.entries_after(prev);
        let count = source.len().min(L);
        for (slot, entry) in wire[..count].iter_mut().zip(source.iter().take(count)) {
            *slot = entry.as_ref();
        }
        let entries = &wire[..count];
        let msg = AppendEntries {
            term: self.storage.term,
            leader: self.id,
            prev_index: prev,
            prev_term: self.storage.log.term_at(prev).unwrap_or(Term(0)),
            entries,
            leader_commit: self.storage.commit,
        };
        let version = self.storage.version_for(to);
        let outgoing = Outgoing::with_version(self.id, version, Message::AppendEntries(&msg));
        sink.send(to, &outgoing);
    }

    pub(crate) fn broadcast_request_vote<S: ActionSink>(&self, sink: &mut S) {
        let request = RequestVote {
            from: self.id,
            last_index: self.storage.log.last_index(),
            last_term: self.storage.log.last_term(),
            term: self.storage.term,
        };
        for peer in self.storage.peers.iter() {
            let version = self.storage.version_for(peer);
            let outgoing = Outgoing::with_version(self.id, version, Message::RequestVote(&request));
            sink.send(peer, &outgoing);
        }
    }

    pub(crate) fn advance_leader_commit<S: ActionSink>(
        &mut self,
        progress: &[Progress; P],
        sink: &mut S,
    ) {
        let quorum = self.storage.peers.quorum();
        let peer_count = self.storage.peers.len();
        let self_index = self.storage.log.last_index();
        let mut consumed = [false; P];
        let mut self_used = false;
        let mut candidate = Index(0);
        // pick the quorum-th largest match index without sorting into a new buffer.
        for _ in 0..quorum {
            let mut best = Index(0);
            let mut from_self = false;
            let mut chosen_peer = None;
            if !self_used && self_index.0 >= best.0 {
                best = self_index;
                from_self = true;
            }
            for slot in 0..peer_count {
                if !consumed[slot] && progress[slot].matched.0 >= best.0 {
                    best = progress[slot].matched;
                    from_self = false;
                    chosen_peer = Some(slot);
                }
            }
            candidate = best;
            if from_self {
                self_used = true;
            } else if let Some(slot) = chosen_peer {
                consumed[slot] = true;
            }
        }
        let current_term = self.storage.term;
        if candidate.0 > self.storage.commit.0
            && self.storage.log.term_at(candidate) == Some(current_term)
        {
            self.storage.commit = candidate;
            self.apply_committed(sink);
        }
    }
}
