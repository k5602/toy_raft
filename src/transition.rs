use crate::ids::{Index, NodeId, RequestId, Term};
use crate::message::{AppendEntries, AppendReply, RequestVote, VoteReply};
use crate::node::Node;
use crate::role::{
    Candidate, CandidateEvent, CandidateNext, Follower, FollowerEvent, FollowerNext, Leader,
    LeaderEvent, LeaderNext, Progress, Role,
};
use crate::storage::{CompactError, Storage};
use crate::traits::ActionSink;

pub(crate) fn handle_vote_request<'a, R, S, const P: usize, const L: usize, const C: usize>(
    mut node: Node<'a, R, P, L, C>,
    req: &RequestVote,
    sink: &mut S,
) -> Node<'a, R, P, L, C>
where
    R: Role<P>,
    S: ActionSink,
{
    node.observe_term(req.term, sink);
    let grant = req.term == node.storage.term
        && node
            .storage
            .log
            .is_up_to_date(req.last_index, req.last_term)
        && node.storage.voted_for.is_none_or(|voted| voted == req.from);
    if grant {
        if node.storage.voted_for != Some(req.from) {
            node.storage.voted_for = Some(req.from);
            sink.persist(node.storage.term, Some(req.from));
        }
        sink.reset_election_timer();
    }
    node.send_vote_reply(req.from, grant, sink);
    node
}

pub(crate) fn start_election<'a, R, S, const P: usize, const L: usize, const C: usize>(
    node: Node<'a, R, P, L, C>,
    sink: &mut S,
) -> Result<Node<'a, Candidate<P>, P, L, C>, Node<'a, R, P, L, C>>
where
    R: Role<P>,
    S: ActionSink,
{
    let Some(term) = node.storage.term.next() else {
        return Err(node);
    };
    node.storage.term = term;
    node.storage.voted_for = Some(node.id);
    sink.persist(term, Some(node.id));
    sink.reset_election_timer();
    node.broadcast_request_vote(sink);
    Ok(node.change_role(Candidate::new()))
}

pub(crate) fn become_follower<R, const P: usize, const L: usize, const C: usize>(
    node: Node<'_, R, P, L, C>,
    leader: Option<NodeId>,
) -> Node<'_, Follower, P, L, C>
where
    R: Role<P>,
{
    node.change_role(Follower::new(leader))
}

pub(crate) fn become_leader<'a, S, const P: usize, const L: usize, const C: usize>(
    node: Node<'a, Candidate<P>, P, L, C>,
    sink: &mut S,
) -> Node<'a, Leader<P>, P, L, C>
where
    S: ActionSink,
{
    // an empty entry in the new term lets earlier-term entries commit.
    let before = node.storage.log.last_index();
    let _ = node.storage.log.append(node.storage.term, None, &[]);
    let next = Index(node.storage.log.last_index().0 + 1);
    let mut progress = [Progress::EMPTY; P];
    progress.fill(Progress {
        next,
        matched: Index(0),
    });
    let mut leader = node.change_role(Leader::new(progress));
    for slot in 0..P {
        let Some(peer) = leader.storage.peers.iter().nth(slot) else {
            break;
        };
        leader.send_append_entries(peer, before, sink);
    }
    let progress = leader.role.progress;
    leader.advance_leader_commit(&progress, sink);
    leader
}

pub(crate) fn record_peer_version<R, const P: usize, const L: usize, const C: usize>(
    node: Node<'_, R, P, L, C>,
    peer: NodeId,
    version: u16,
) -> Node<'_, R, P, L, C>
where
    R: Role<P>,
{
    if let Some(slot) = node.storage.peers.index_of(peer) {
        node.storage.peer_versions[slot] = version.min(node.storage.version);
    }
    node
}

pub(crate) fn emit_snapshot<R, S, const P: usize, const L: usize, const C: usize>(
    node: &Node<'_, R, P, L, C>,
    sink: &mut S,
) where
    R: Role<P>,
    S: ActionSink,
{
    sink.snapshot(node.storage.applied);
}

pub(crate) fn install_snapshot<'a, R, S, const P: usize, const L: usize, const C: usize>(
    mut node: Node<'a, R, P, L, C>,
    term: Term,
    leader: NodeId,
    last_index: Index,
    last_term: Term,
    bytes: &[u8],
    sink: &mut S,
) -> Node<'a, Follower, P, L, C>
where
    R: Role<P>,
    S: ActionSink,
{
    node.observe_term(term, sink);
    sink.reset_election_timer();
    if last_index.0 <= node.storage.commit.0 {
        let follower = node.change_role(Follower::new(Some(leader)));
        follower.send_append_reply(leader, true, last_index, sink);
        return follower;
    }
    if sink.restore(last_index, bytes).is_err() {
        let follower = node.change_role(Follower::new(Some(leader)));
        follower.send_append_reply(leader, false, Index(0), sink);
        return follower;
    }
    node.storage.log.set_base(last_index, last_term);
    node.storage.commit = last_index;
    node.storage.applied = last_index;
    let follower = node.change_role(Follower::new(Some(leader)));
    follower.send_append_reply(leader, true, last_index, sink);
    follower
}

#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub enum EventKind {
    ElectionTimeout,
    VoteRequest,
    VoteReply,
    Entries,
    AppendReply,
    ClientCommand,
    Tick,
    PeerVersion,
    SnapshotRequested,
    InstallSnapshot,
}

#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub enum AnyEvent<'e> {
    ElectionTimeout,
    VoteRequest(&'e RequestVote),
    VoteReply(&'e VoteReply),
    Entries(&'e AppendEntries<'e>),
    AppendReply(&'e AppendReply),
    ClientCommand {
        request: RequestId,
        command: &'e [u8],
    },
    Tick,
    PeerVersion {
        peer: NodeId,
        version: u16,
    },
    SnapshotRequested,
    InstallSnapshot {
        term: Term,
        leader: NodeId,
        last_index: Index,
        last_term: Term,
        bytes: &'e [u8],
    },
}

impl AnyEvent<'_> {
    fn kind(&self) -> EventKind {
        match self {
            Self::ElectionTimeout => EventKind::ElectionTimeout,
            Self::VoteRequest(_) => EventKind::VoteRequest,
            Self::VoteReply(_) => EventKind::VoteReply,
            Self::Entries(_) => EventKind::Entries,
            Self::AppendReply(_) => EventKind::AppendReply,
            Self::ClientCommand { .. } => EventKind::ClientCommand,
            Self::Tick => EventKind::Tick,
            Self::PeerVersion { .. } => EventKind::PeerVersion,
            Self::SnapshotRequested => EventKind::SnapshotRequested,
            Self::InstallSnapshot { .. } => EventKind::InstallSnapshot,
        }
    }

    fn peer(&self) -> Option<NodeId> {
        match self {
            Self::VoteRequest(req) => Some(req.from),
            Self::VoteReply(reply) => Some(reply.from),
            Self::Entries(msg) => Some(msg.leader),
            Self::AppendReply(reply) => Some(reply.from),
            Self::PeerVersion { peer, .. } => Some(*peer),
            Self::InstallSnapshot { leader, .. } => Some(*leader),
            Self::ElectionTimeout
            | Self::ClientCommand { .. }
            | Self::Tick
            | Self::SnapshotRequested => None,
        }
    }
}

#[derive(Debug)]
pub enum AnyNode<'a, const P: usize, const L: usize, const C: usize> {
    Follower(Node<'a, Follower, P, L, C>),
    Candidate(Node<'a, Candidate<P>, P, L, C>),
    Leader(Node<'a, Leader<P>, P, L, C>),
}

#[derive(Debug)]
pub enum StepError<'a, const P: usize, const L: usize, const C: usize> {
    IllegalEvent {
        node: AnyNode<'a, P, L, C>,
        kind: EventKind,
    },
    UnknownPeer {
        node: AnyNode<'a, P, L, C>,
        peer: NodeId,
        kind: EventKind,
    },
}

impl<'a, const P: usize, const L: usize, const C: usize> AnyNode<'a, P, L, C> {
    pub fn follower(id: NodeId, storage: &'a mut Storage<P, L, C>, leader: Option<NodeId>) -> Self {
        AnyNode::Follower(Node::new(id, storage, Follower::new(leader)))
    }

    #[must_use]
    pub fn id(&self) -> NodeId {
        match self {
            AnyNode::Follower(node) => node.id(),
            AnyNode::Candidate(node) => node.id(),
            AnyNode::Leader(node) => node.id(),
        }
    }

    #[must_use]
    pub fn term(&self) -> Term {
        match self {
            AnyNode::Follower(node) => node.term(),
            AnyNode::Candidate(node) => node.term(),
            AnyNode::Leader(node) => node.term(),
        }
    }

    #[must_use]
    pub fn storage(&self) -> &Storage<P, L, C> {
        match self {
            AnyNode::Follower(node) => node.storage(),
            AnyNode::Candidate(node) => node.storage(),
            AnyNode::Leader(node) => node.storage(),
        }
    }

    /// # Errors
    /// `CompactError` when the index is outside the snapshot boundary or the term does not match.
    pub fn compact_log(&mut self, index: Index, term: Term) -> Result<(), CompactError> {
        match self {
            AnyNode::Follower(node) => node.compact_log(index, term),
            AnyNode::Candidate(node) => node.compact_log(index, term),
            AnyNode::Leader(node) => node.compact_log(index, term),
        }
    }

    /// # Errors
    /// `StepError` carries the node back when the peer is unknown or the event does not fit.
    pub fn step<'e, S: ActionSink>(
        self,
        event: AnyEvent<'e>,
        sink: &mut S,
    ) -> Result<Self, StepError<'a, P, L, C>> {
        let kind = event.kind();
        if let Some(peer) = event.peer()
            && self.storage().peers().index_of(peer).is_none()
        {
            return Err(StepError::UnknownPeer {
                node: self,
                peer,
                kind,
            });
        }
        if let AnyEvent::InstallSnapshot {
            term,
            leader,
            last_index,
            last_term,
            bytes,
        } = &event
        {
            if *term < self.term() {
                self.send_stale_append_reply(*leader, sink);
                return Ok(self);
            }
            return Ok(self.install(*term, *leader, *last_index, *last_term, bytes, sink));
        }
        match (self, event) {
            (AnyNode::Follower(node), AnyEvent::ElectionTimeout) => {
                Ok(node.step(FollowerEvent::ElectionTimeout, sink).into())
            }
            (AnyNode::Follower(node), AnyEvent::VoteRequest(req)) => {
                Ok(node.step(FollowerEvent::VoteRequest(req), sink).into())
            }
            (AnyNode::Follower(node), AnyEvent::Entries(msg)) => {
                Ok(node.step(FollowerEvent::Entries(msg), sink).into())
            }
            (AnyNode::Candidate(node), AnyEvent::ElectionTimeout) => {
                Ok(node.step(CandidateEvent::ElectionTimeout, sink).into())
            }
            (AnyNode::Candidate(node), AnyEvent::VoteRequest(req)) => {
                Ok(node.step(CandidateEvent::VoteRequest(req), sink).into())
            }
            (AnyNode::Candidate(node), AnyEvent::VoteReply(reply)) => {
                Ok(node.step(CandidateEvent::VoteReply(reply), sink).into())
            }
            (AnyNode::Candidate(node), AnyEvent::Entries(msg)) => {
                Ok(node.step(CandidateEvent::Entries(msg), sink).into())
            }
            (AnyNode::Leader(node), AnyEvent::Tick) => {
                Ok(node.step(LeaderEvent::Tick, sink).into())
            }
            (AnyNode::Leader(node), AnyEvent::VoteRequest(req)) => {
                Ok(node.step(LeaderEvent::VoteRequest(req), sink).into())
            }
            (AnyNode::Leader(node), AnyEvent::Entries(msg)) => {
                Ok(node.step(LeaderEvent::Entries(msg), sink).into())
            }
            (AnyNode::Leader(node), AnyEvent::AppendReply(reply)) => {
                Ok(node.step(LeaderEvent::AppendReply(reply), sink).into())
            }
            (AnyNode::Leader(node), AnyEvent::ClientCommand { request, command }) => Ok(node
                .step(LeaderEvent::ClientCommand { request, command }, sink)
                .into()),
            (AnyNode::Follower(node), AnyEvent::PeerVersion { peer, version }) => {
                Ok(AnyNode::Follower(record_peer_version(node, peer, version)))
            }
            (AnyNode::Candidate(node), AnyEvent::PeerVersion { peer, version }) => {
                Ok(AnyNode::Candidate(record_peer_version(node, peer, version)))
            }
            (AnyNode::Leader(node), AnyEvent::PeerVersion { peer, version }) => {
                Ok(AnyNode::Leader(record_peer_version(node, peer, version)))
            }
            (AnyNode::Follower(node), AnyEvent::SnapshotRequested) => {
                emit_snapshot(&node, sink);
                Ok(AnyNode::Follower(node))
            }
            (AnyNode::Candidate(node), AnyEvent::SnapshotRequested) => {
                emit_snapshot(&node, sink);
                Ok(AnyNode::Candidate(node))
            }
            (AnyNode::Leader(node), AnyEvent::SnapshotRequested) => {
                emit_snapshot(&node, sink);
                Ok(AnyNode::Leader(node))
            }
            (node, _) => Err(StepError::IllegalEvent { node, kind }),
        }
    }

    fn send_stale_append_reply<S: ActionSink>(&self, to: NodeId, sink: &mut S) {
        match self {
            AnyNode::Follower(node) => node.send_append_reply(to, false, Index(0), sink),
            AnyNode::Candidate(node) => node.send_append_reply(to, false, Index(0), sink),
            AnyNode::Leader(node) => node.send_append_reply(to, false, Index(0), sink),
        }
    }

    fn install<S: ActionSink>(
        self,
        term: Term,
        leader: NodeId,
        last_index: Index,
        last_term: Term,
        bytes: &[u8],
        sink: &mut S,
    ) -> Self {
        match self {
            AnyNode::Follower(node) => AnyNode::Follower(install_snapshot(
                node, term, leader, last_index, last_term, bytes, sink,
            )),
            AnyNode::Candidate(node) => AnyNode::Follower(install_snapshot(
                node, term, leader, last_index, last_term, bytes, sink,
            )),
            AnyNode::Leader(node) => AnyNode::Follower(install_snapshot(
                node, term, leader, last_index, last_term, bytes, sink,
            )),
        }
    }
}

impl<'a, const P: usize, const L: usize, const C: usize> From<FollowerNext<'a, P, L, C>>
    for AnyNode<'a, P, L, C>
{
    fn from(next: FollowerNext<'a, P, L, C>) -> Self {
        match next {
            FollowerNext::Follower(node) => AnyNode::Follower(node),
            FollowerNext::Candidate(node) => AnyNode::Candidate(node),
            FollowerNext::Leader(node) => AnyNode::Leader(node),
        }
    }
}

impl<'a, const P: usize, const L: usize, const C: usize> From<CandidateNext<'a, P, L, C>>
    for AnyNode<'a, P, L, C>
{
    fn from(next: CandidateNext<'a, P, L, C>) -> Self {
        match next {
            CandidateNext::Candidate(node) => AnyNode::Candidate(node),
            CandidateNext::Follower(node) => AnyNode::Follower(node),
            CandidateNext::Leader(node) => AnyNode::Leader(node),
        }
    }
}

impl<'a, const P: usize, const L: usize, const C: usize> From<LeaderNext<'a, P, L, C>>
    for AnyNode<'a, P, L, C>
{
    fn from(next: LeaderNext<'a, P, L, C>) -> Self {
        match next {
            LeaderNext::Leader(node) => AnyNode::Leader(node),
            LeaderNext::Follower(node) => AnyNode::Follower(node),
        }
    }
}
