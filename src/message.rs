use crate::ids::{Index, NodeId, RequestId, Term};

pub const WIRE_VERSION: u16 = 1;

#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub struct Outgoing<'a> {
    pub from: NodeId,
    pub version: u16,
    pub msg: Message<'a>,
}

impl<'a> Outgoing<'a> {
    #[must_use]
    pub fn new(from: NodeId, msg: Message<'a>) -> Self {
        Self::with_version(from, WIRE_VERSION, msg)
    }

    #[must_use]
    pub fn with_version(from: NodeId, version: u16, msg: Message<'a>) -> Self {
        Self { from, version, msg }
    }
}

#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub struct Envelope<'a> {
    pub from: NodeId,
    pub to: NodeId,
    pub version: u16,
    pub msg: Message<'a>,
}

impl<'a> Envelope<'a> {
    #[must_use]
    pub fn new(version: u16, from: NodeId, to: NodeId, msg: Message<'a>) -> Self {
        Self {
            from,
            to,
            version,
            msg,
        }
    }

    #[must_use]
    pub fn from_outgoing(outgoing: Outgoing<'a>, to: NodeId) -> Self {
        Self {
            from: outgoing.from,
            to,
            version: outgoing.version,
            msg: outgoing.msg,
        }
    }
}

#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub enum Message<'a> {
    RequestVote(&'a RequestVote),
    VoteReply(&'a VoteReply),
    AppendEntries(&'a AppendEntries<'a>),
    AppendReply(&'a AppendReply),
    InstallSnapshot(&'a InstallSnapshot<'a>),
}

#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub struct RequestVote {
    pub candidate: NodeId,
    pub from: NodeId,
    pub last_index: Index,
    pub last_term: Term,
    pub term: Term,
}

#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub struct VoteReply {
    pub from: NodeId,
    pub term: Term,
    pub granted: bool,
}

#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub struct AppendEntries<'a> {
    pub term: Term,
    pub leader: NodeId,
    pub prev_index: Index,
    pub prev_term: Term,
    pub entries: &'a [EntryRef<'a>],
    pub leader_commit: Index,
}

#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub struct AppendReply {
    pub from: NodeId,
    pub term: Term,
    pub ok: bool,
    pub match_index: Index,
}

#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub struct InstallSnapshot<'a> {
    pub term: Term,
    pub leader: NodeId,
    pub last_index: Index,
    pub last_term: Term,
    pub bytes: &'a [u8],
}

#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub struct EntryRef<'a> {
    pub index: Index,
    pub term: Term,
    pub request: Option<RequestId>,
    pub command: &'a [u8],
}

impl EntryRef<'_> {
    pub const EMPTY: Self = Self {
        index: Index(0),
        term: Term(0),
        request: None,
        command: &[],
    };
}

#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub struct TimeStamp {
    now: std::time::SystemTime,
}

impl TimeStamp {
    #[must_use]
    pub fn new(now: std::time::SystemTime) -> Self {
        Self { now }
    }

    #[must_use]
    pub fn get(self) -> std::time::SystemTime {
        self.now
    }
}
