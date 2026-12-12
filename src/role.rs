use crate::ids::{Index, NodeId, RequestId};
use crate::message::{AppendEntries, AppendReply, RequestVote, VoteReply};
use crate::node::Node;
use crate::traits::ActionSink;
use crate::transition::{become_follower, become_leader, handle_vote_request, start_election};

pub(crate) mod sealed {
    pub trait Sealed<const P: usize> {}
}

// a role owns the state that only that role can have. the trait is sealed outside the crate.
pub trait Role<const P: usize>: sealed::Sealed<P> + Sized {
    type Event<'e>;
    type Outcome<'a, const L: usize, const C: usize>;

    const REPLIES_TO_CLIENTS: bool;

    fn apply<'a, S: ActionSink, const L: usize, const C: usize>(
        node: Node<'a, Self, P, L, C>,
        event: Self::Event<'_>,
        sink: &mut S,
    ) -> Self::Outcome<'a, L, C>;
}

#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub struct Follower {
    pub(crate) leader: Option<NodeId>,
}

impl Follower {
    #[must_use]
    pub fn new(leader: Option<NodeId>) -> Self {
        Self { leader }
    }

    #[must_use]
    pub fn leader(&self) -> Option<NodeId> {
        self.leader
    }
}

#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub struct Candidate<const P: usize> {
    pub(crate) votes: usize,
    pub(crate) voters: [bool; P],
}

impl<const P: usize> Candidate<P> {
    #[must_use]
    pub(crate) fn new() -> Self {
        Self {
            votes: 1,
            voters: [false; P],
        }
    }
}

#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub struct Progress {
    pub(crate) next: Index,
    pub(crate) matched: Index,
}

impl Progress {
    pub const EMPTY: Self = Self {
        next: Index(1),
        matched: Index(0),
    };
}

#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub struct Leader<const P: usize> {
    pub(crate) progress: [Progress; P],
}

impl<const P: usize> Leader<P> {
    #[must_use]
    pub(crate) fn new(progress: [Progress; P]) -> Self {
        Self { progress }
    }
}

impl<const P: usize> sealed::Sealed<P> for Follower {}
impl<const P: usize> sealed::Sealed<P> for Candidate<P> {}
impl<const P: usize> sealed::Sealed<P> for Leader<P> {}

#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub enum FollowerEvent<'e> {
    ElectionTimeout,
    VoteRequest(&'e RequestVote),
    Entries(&'e AppendEntries<'e>),
}

#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub enum CandidateEvent<'e> {
    ElectionTimeout,
    VoteRequest(&'e RequestVote),
    VoteReply(&'e VoteReply),
    Entries(&'e AppendEntries<'e>),
}

#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub enum LeaderEvent<'e> {
    Tick,
    VoteRequest(&'e RequestVote),
    Entries(&'e AppendEntries<'e>),
    AppendReply(&'e AppendReply),
    ClientCommand {
        request: RequestId,
        command: &'e [u8],
    },
}

#[derive(Debug)]
pub enum FollowerNext<'a, const P: usize, const L: usize, const C: usize> {
    Follower(Node<'a, Follower, P, L, C>),
    Candidate(Node<'a, Candidate<P>, P, L, C>),
    Leader(Node<'a, Leader<P>, P, L, C>),
}

#[derive(Debug)]
pub enum CandidateNext<'a, const P: usize, const L: usize, const C: usize> {
    Candidate(Node<'a, Candidate<P>, P, L, C>),
    Follower(Node<'a, Follower, P, L, C>),
    Leader(Node<'a, Leader<P>, P, L, C>),
}

#[derive(Debug)]
pub enum LeaderNext<'a, const P: usize, const L: usize, const C: usize> {
    Leader(Node<'a, Leader<P>, P, L, C>),
    Follower(Node<'a, Follower, P, L, C>),
}

impl<const P: usize> Role<P> for Follower {
    type Event<'e> = FollowerEvent<'e>;
    type Outcome<'a, const L: usize, const C: usize> = FollowerNext<'a, P, L, C>;

    const REPLIES_TO_CLIENTS: bool = false;

    fn apply<'a, S: ActionSink, const L: usize, const C: usize>(
        mut node: Node<'a, Self, P, L, C>,
        event: Self::Event<'_>,
        sink: &mut S,
    ) -> Self::Outcome<'a, L, C> {
        match event {
            FollowerEvent::ElectionTimeout => {
                let candidate = match start_election(node, sink) {
                    Ok(candidate) => candidate,
                    Err(node) => return FollowerNext::Follower(node),
                };
                if candidate.role.votes >= candidate.storage.peers.quorum() {
                    FollowerNext::Leader(become_leader(candidate, sink))
                } else {
                    FollowerNext::Candidate(candidate)
                }
            }
            FollowerEvent::VoteRequest(req) => {
                if req.term > node.storage.term {
                    node.role.leader = None;
                }
                FollowerNext::Follower(handle_vote_request(node, req, sink))
            }
            FollowerEvent::Entries(msg) => {
                if msg.term >= node.storage.term {
                    node.role.leader = Some(msg.leader);
                    node.apply_entries(msg.leader, msg, sink);
                } else {
                    node.send_append_reply(msg.leader, false, Index(0), sink);
                }
                FollowerNext::Follower(node)
            }
        }
    }
}

impl<const P: usize> Role<P> for Candidate<P> {
    type Event<'e> = CandidateEvent<'e>;
    type Outcome<'a, const L: usize, const C: usize> = CandidateNext<'a, P, L, C>;

    const REPLIES_TO_CLIENTS: bool = false;

    fn apply<'a, S: ActionSink, const L: usize, const C: usize>(
        mut node: Node<'a, Self, P, L, C>,
        event: Self::Event<'_>,
        sink: &mut S,
    ) -> Self::Outcome<'a, L, C> {
        match event {
            CandidateEvent::ElectionTimeout => {
                let candidate = match start_election(node, sink) {
                    Ok(candidate) => candidate,
                    Err(node) => return CandidateNext::Candidate(node),
                };
                if candidate.role.votes >= candidate.storage.peers.quorum() {
                    CandidateNext::Leader(become_leader(candidate, sink))
                } else {
                    CandidateNext::Candidate(candidate)
                }
            }
            CandidateEvent::VoteRequest(req) => {
                let higher = req.term > node.storage.term;
                if higher {
                    node.observe_term(req.term, sink);
                    let follower = become_follower(node, None);
                    CandidateNext::Follower(handle_vote_request(follower, req, sink))
                } else {
                    node.send_vote_reply(req.from, false, sink);
                    CandidateNext::Candidate(node)
                }
            }
            CandidateEvent::VoteReply(reply) => {
                if reply.term > node.storage.term {
                    node.observe_term(reply.term, sink);
                    CandidateNext::Follower(become_follower(node, None))
                } else if reply.term == node.storage.term && reply.granted {
                    let slot = if reply.from == node.id {
                        None
                    } else {
                        node.storage.peers.index_of(reply.from)
                    };
                    if let Some(slot) = slot
                        && !node.role.voters[slot]
                    {
                        node.role.voters[slot] = true;
                        node.role.votes += 1;
                    }
                    if node.role.votes >= node.storage.peers.quorum() {
                        CandidateNext::Leader(become_leader(node, sink))
                    } else {
                        CandidateNext::Candidate(node)
                    }
                } else {
                    CandidateNext::Candidate(node)
                }
            }
            CandidateEvent::Entries(msg) => {
                let higher = msg.term >= node.storage.term;
                if higher {
                    let mut follower = become_follower(node, Some(msg.leader));
                    follower.apply_entries(msg.leader, msg, sink);
                    CandidateNext::Follower(follower)
                } else {
                    node.send_append_reply(msg.leader, false, Index(0), sink);
                    CandidateNext::Candidate(node)
                }
            }
        }
    }
}

impl<const P: usize> Role<P> for Leader<P> {
    type Event<'e> = LeaderEvent<'e>;
    type Outcome<'a, const L: usize, const C: usize> = LeaderNext<'a, P, L, C>;

    const REPLIES_TO_CLIENTS: bool = true;

    fn apply<'a, S: ActionSink, const L: usize, const C: usize>(
        mut node: Node<'a, Self, P, L, C>,
        event: Self::Event<'_>,
        sink: &mut S,
    ) -> Self::Outcome<'a, L, C> {
        match event {
            LeaderEvent::Tick => {
                for slot in 0..P {
                    let Some(peer) = node.storage.peers.iter().nth(slot) else {
                        break;
                    };
                    let prev = Index(node.role.progress[slot].next.0.saturating_sub(1));
                    node.send_append_entries(peer, prev, sink);
                }
                LeaderNext::Leader(node)
            }
            LeaderEvent::VoteRequest(req) => {
                let higher = req.term > node.storage.term;
                if higher {
                    node.observe_term(req.term, sink);
                    let follower = become_follower(node, None);
                    LeaderNext::Follower(handle_vote_request(follower, req, sink))
                } else {
                    node.send_vote_reply(req.from, false, sink);
                    LeaderNext::Leader(node)
                }
            }
            LeaderEvent::Entries(msg) => {
                let higher = msg.term >= node.storage.term;
                if higher {
                    let mut follower = become_follower(node, Some(msg.leader));
                    follower.apply_entries(msg.leader, msg, sink);
                    LeaderNext::Follower(follower)
                } else {
                    node.send_append_reply(msg.leader, false, Index(0), sink);
                    LeaderNext::Leader(node)
                }
            }
            LeaderEvent::AppendReply(reply) => {
                if reply.term > node.storage.term {
                    node.observe_term(reply.term, sink);
                    return LeaderNext::Follower(become_follower(node, None));
                }
                if reply.term < node.storage.term {
                    return LeaderNext::Leader(node);
                }
                if let Some(slot) = node.storage.peers.index_of(reply.from) {
                    if reply.ok {
                        let last = node.storage.log.last_index();
                        let matched = reply.match_index.min(last);
                        if matched.0 > node.role.progress[slot].matched.0 {
                            node.role.progress[slot].matched = matched;
                        }
                        node.role.progress[slot].next =
                            Index(node.role.progress[slot].matched.0.saturating_add(1));
                        let progress = node.role.progress;
                        node.advance_leader_commit(&progress, sink);
                    } else {
                        let next = node.role.progress[slot].next;
                        let floor = node.role.progress[slot].matched.0.saturating_add(1);
                        if next.0 > floor {
                            let retried = Index(next.0 - 1);
                            node.role.progress[slot].next = retried;
                            let prev = Index(retried.0.saturating_sub(1));
                            node.send_append_entries(reply.from, prev, sink);
                        } else if next <= node.storage.log.base() {
                            node.send_append_entries(
                                reply.from,
                                Index(next.0.saturating_sub(1)),
                                sink,
                            );
                        }
                    }
                }
                LeaderNext::Leader(node)
            }
            LeaderEvent::ClientCommand { request, command } => {
                if node
                    .storage
                    .log
                    .append(node.storage.term, Some(request), command)
                    .is_ok()
                {
                    for slot in 0..P {
                        let Some(peer) = node.storage.peers.iter().nth(slot) else {
                            break;
                        };
                        let prev = Index(node.role.progress[slot].next.0.saturating_sub(1));
                        node.send_append_entries(peer, prev, sink);
                    }
                    let progress = node.role.progress;
                    node.advance_leader_commit(&progress, sink);
                } else {
                    sink.reject(request);
                }
                LeaderNext::Leader(node)
            }
        }
    }
}
