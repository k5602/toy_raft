use crate::ids::{Index, NodeId, RequestId, Term};
use crate::message::{EntryRef, WIRE_VERSION};

#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub enum Capacity {
    LogFull,
    CommandTooLong,
}

#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub enum PeerSetError {
    TooMany,
    Duplicate,
    IsSelf,
}

#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub enum StorageError {
    Peers(PeerSetError),
    CommitBeforeBase,
    CommitBeyondLog,
    AppliedBeforeBase,
    AppliedBeyondCommit,
}

impl From<PeerSetError> for StorageError {
    fn from(error: PeerSetError) -> Self {
        Self::Peers(error)
    }
}

#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub enum CompactError {
    BeforeBase,
    BeyondLog,
    BeyondApplied,
    TermMismatch,
}

#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub struct FixedBytes<const C: usize> {
    buf: [u8; C],
    len: usize,
}

impl<const C: usize> FixedBytes<C> {
    pub const EMPTY: Self = Self {
        buf: [0; C],
        len: 0,
    };

    #[must_use]
    pub fn new(bytes: &[u8]) -> Option<Self> {
        if bytes.len() > C {
            return None;
        }
        let mut out = Self::EMPTY;
        out.buf[..bytes.len()].copy_from_slice(bytes);
        out.len = bytes.len();
        Some(out)
    }

    #[must_use]
    pub fn as_slice(&self) -> &[u8] {
        &self.buf[..self.len]
    }
}

#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub struct StoredEntry<const C: usize> {
    pub index: Index,
    pub term: Term,
    pub request: Option<RequestId>,
    pub command: FixedBytes<C>,
}

impl<const C: usize> StoredEntry<C> {
    pub const EMPTY: Self = Self {
        index: Index(0),
        term: Term(0),
        request: None,
        command: FixedBytes::EMPTY,
    };

    #[must_use]
    pub fn as_ref(&self) -> EntryRef<'_> {
        EntryRef {
            index: self.index,
            term: self.term,
            request: self.request,
            command: self.command.as_slice(),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Log<const L: usize, const C: usize> {
    entries: [StoredEntry<C>; L],
    len: usize,
    base: Index,
    base_term: Term,
}

impl<const L: usize, const C: usize> Log<L, C> {
    #[must_use]
    pub const fn new() -> Self {
        Self::with_base(Index(0), Term(0))
    }

    // a restored log starts after a snapshot, so entries append at base + 1.
    #[must_use]
    pub const fn with_base(base: Index, base_term: Term) -> Self {
        Self {
            entries: [StoredEntry::<C>::EMPTY; L],
            len: 0,
            base,
            base_term,
        }
    }

    #[must_use]
    pub fn base(&self) -> Index {
        self.base
    }

    #[must_use]
    pub fn base_term(&self) -> Term {
        self.base_term
    }

    #[must_use]
    pub fn last_index(&self) -> Index {
        Index(self.base.0.saturating_add(self.len as u64))
    }

    #[must_use]
    pub fn last_term(&self) -> Term {
        if self.len == 0 {
            self.base_term
        } else {
            self.entries[self.len - 1].term
        }
    }

    #[must_use]
    pub fn term_at(&self, index: Index) -> Option<Term> {
        if index == self.base {
            Some(self.base_term)
        } else {
            self.get(index).map(|entry| entry.term)
        }
    }

    #[must_use]
    pub fn get(&self, index: Index) -> Option<&StoredEntry<C>> {
        if index.0 <= self.base.0 || index.0 > self.last_index().0 {
            return None;
        }
        let slot = usize::try_from(index.0 - self.base.0 - 1).ok()?;
        self.entries.get(slot)
    }

    /// # Errors
    /// `CommandTooLong` when `command` exceeds `C`, `LogFull` when the log holds `L` entries.
    pub fn append(
        &mut self,
        term: Term,
        request: Option<RequestId>,
        command: &[u8],
    ) -> Result<Index, Capacity> {
        if command.len() > C {
            return Err(Capacity::CommandTooLong);
        }
        if self.len >= L {
            return Err(Capacity::LogFull);
        }
        let command = FixedBytes::new(command).ok_or(Capacity::CommandTooLong)?;
        let index = Index(self.base.0.saturating_add(self.len as u64 + 1));
        self.entries[self.len] = StoredEntry {
            index,
            term,
            request,
            command,
        };
        self.len += 1;
        Ok(index)
    }

    pub(crate) fn set_base(&mut self, index: Index, term: Term) {
        self.base = index;
        self.base_term = term;
        self.len = 0;
    }

    /// # Errors
    /// `BeforeBase`, `BeyondLog`, or `TermMismatch` when the index is invalid.
    pub(crate) fn compact_to(&mut self, index: Index, term: Term) -> Result<(), CompactError> {
        if index < self.base {
            return Err(CompactError::BeforeBase);
        }
        if index > self.last_index() {
            return Err(CompactError::BeyondLog);
        }
        if self.term_at(index) != Some(term) {
            return Err(CompactError::TermMismatch);
        }
        let Ok(start) = usize::try_from(index.0 - self.base.0) else {
            return Err(CompactError::BeyondLog);
        };
        self.entries.copy_within(start..self.len, 0);
        self.len -= start;
        self.base = index;
        self.base_term = term;
        Ok(())
    }

    pub fn truncate_from(&mut self, index: Index) {
        if index.0 <= self.base.0 {
            return;
        }
        let Ok(new_len) = usize::try_from(index.0 - self.base.0 - 1) else {
            return;
        };
        if new_len < self.len {
            self.len = new_len;
        }
    }

    // prev is the last index the peer has, so the slice starts one past it.
    #[must_use]
    pub fn entries_after(&self, prev: Index) -> &[StoredEntry<C>] {
        if prev.0 < self.base.0 {
            return &[];
        }
        let Ok(start) = usize::try_from(prev.0 - self.base.0) else {
            return &[];
        };
        if start >= self.len {
            &[]
        } else {
            &self.entries[start..self.len]
        }
    }

    #[must_use]
    pub fn matches(&self, prev_index: Index, prev_term: Term) -> bool {
        if prev_index == self.base {
            prev_term == self.base_term
        } else {
            self.get(prev_index).is_some_and(|e| e.term == prev_term)
        }
    }

    #[must_use]
    pub fn is_up_to_date(&self, last_index: Index, last_term: Term) -> bool {
        let local_term = self.last_term();
        let local_index = self.last_index();
        last_term.0 > local_term.0 || (last_term.0 == local_term.0 && last_index.0 >= local_index.0)
    }
}

impl<const L: usize, const C: usize> Default for Log<L, C> {
    fn default() -> Self {
        Self::new()
    }
}

#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub struct PeerSet<const P: usize> {
    ids: [NodeId; P],
    len: usize,
    majority: usize,
}

impl<const P: usize> PeerSet<P> {
    /// # Errors
    /// `TooMany`, `Duplicate`, or `IsSelf` when membership is invalid.
    pub fn new(self_id: NodeId, ids: &[NodeId]) -> Result<Self, PeerSetError> {
        if ids.len() > P {
            return Err(PeerSetError::TooMany);
        }
        let majority = ids.len().div_ceil(2) + 1;
        let mut set = Self {
            ids: [NodeId(0); P],
            len: 0,
            majority,
        };
        for &id in ids {
            if id == self_id {
                return Err(PeerSetError::IsSelf);
            }
            if set.ids[..set.len].contains(&id) {
                return Err(PeerSetError::Duplicate);
            }
            set.ids[set.len] = id;
            set.len += 1;
        }
        Ok(set)
    }

    #[must_use]
    pub fn len(&self) -> usize {
        self.len
    }

    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.len == 0
    }

    #[must_use]
    pub fn quorum(&self) -> usize {
        self.majority
    }

    #[must_use]
    pub fn index_of(&self, id: NodeId) -> Option<usize> {
        self.ids[..self.len].iter().position(|&peer| peer == id)
    }

    pub fn iter(&self) -> impl Iterator<Item = NodeId> + '_ {
        self.ids[..self.len].iter().copied()
    }
}

#[derive(Debug)]
pub struct Storage<const P: usize, const L: usize, const C: usize> {
    pub(crate) peers: PeerSet<P>,
    pub(crate) term: Term,
    pub(crate) voted_for: Option<NodeId>,
    pub(crate) log: Log<L, C>,
    pub(crate) commit: Index,
    pub(crate) applied: Index,
    pub(crate) version: u16,
    pub(crate) peer_versions: [u16; P],
}

impl<const P: usize, const L: usize, const C: usize> Storage<P, L, C> {
    /// # Errors
    /// Propagates `PeerSetError` from membership validation.
    pub fn new(self_id: NodeId, peers: &[NodeId], term: Term) -> Result<Self, PeerSetError> {
        Self::with_version(self_id, peers, term, WIRE_VERSION)
    }

    /// # Errors
    /// Propagates `PeerSetError` from membership validation.
    pub fn with_version(
        self_id: NodeId,
        peers: &[NodeId],
        term: Term,
        version: u16,
    ) -> Result<Self, PeerSetError> {
        Ok(Self {
            peers: PeerSet::new(self_id, peers)?,
            term,
            voted_for: None,
            log: Log::new(),
            commit: Index(0),
            applied: Index(0),
            version,
            peer_versions: [version; P],
        })
    }

    /// # Errors
    /// `StorageError` when membership or log bounds are invalid.
    pub fn restore(
        self_id: NodeId,
        peers: &[NodeId],
        term: Term,
        voted_for: Option<NodeId>,
        log: Log<L, C>,
        commit: Index,
        applied: Index,
    ) -> Result<Self, StorageError> {
        if commit < log.base() {
            return Err(StorageError::CommitBeforeBase);
        }
        if commit > log.last_index() {
            return Err(StorageError::CommitBeyondLog);
        }
        if applied < log.base() {
            return Err(StorageError::AppliedBeforeBase);
        }
        if applied > commit {
            return Err(StorageError::AppliedBeyondCommit);
        }
        Ok(Self {
            peers: PeerSet::new(self_id, peers)?,
            term,
            voted_for,
            log,
            commit,
            applied,
            version: WIRE_VERSION,
            peer_versions: [WIRE_VERSION; P],
        })
    }

    #[must_use]
    pub fn term(&self) -> Term {
        self.term
    }

    #[must_use]
    pub fn voted_for(&self) -> Option<NodeId> {
        self.voted_for
    }

    #[must_use]
    pub fn log(&self) -> &Log<L, C> {
        &self.log
    }

    #[must_use]
    pub fn commit(&self) -> Index {
        self.commit
    }

    #[must_use]
    pub fn applied(&self) -> Index {
        self.applied
    }

    #[must_use]
    pub fn peers(&self) -> &PeerSet<P> {
        &self.peers
    }

    pub(crate) fn version_for(&self, peer: NodeId) -> u16 {
        self.peers.index_of(peer).map_or(self.version, |slot| {
            self.peer_versions[slot].min(self.version)
        })
    }
}
