// boundary traits: the driver owns time and transport and the state machine.
use crate::ids::{Index, NodeId, RequestId, Term};
use crate::message::{Envelope, Outgoing, TimeStamp};

pub trait Transport {
    fn send(&mut self, to: NodeId, env: &Envelope<'_>);

    fn broadcast(&mut self, to: &[NodeId], env: &Envelope<'_>) {
        for peer in to {
            self.send(*peer, env);
        }
    }

    // raft accepts every envelope; the bft fork would check signatures and n >= 3f + 1.
    #[must_use]
    fn verify(&self, _env: &Envelope<'_>) -> bool {
        true
    }
}

// logical time only. advance drives the deterministic harness; now never moves backward.
pub trait Clock {
    fn now(&self) -> TimeStamp;
    fn advance(&mut self, by: u64) -> TimeStamp;
    fn election_timeout(&mut self) -> u64;
}

// the core emits actions only, the driver owns the applied state.
pub trait StateMachine {
    fn apply(&mut self, index: Index, command: &[u8]) -> Vec<u8>;
    fn snapshot(&self) -> Vec<u8>;

    /// # Errors
    /// implementation-defined restore failure.
    fn restore(&mut self, bytes: &[u8]) -> Result<(), String>;
}

// buffer actions, persist term, vote and log, then apply and flush sends and replies.
pub trait ActionSink {
    fn send(&mut self, to: NodeId, outgoing: &Outgoing<'_>);
    fn reset_election_timer(&mut self);
    // reply is Some only for a leader's committed client command.
    fn apply(&mut self, index: Index, command: &[u8], reply: Option<RequestId>);
    fn persist(&mut self, term: Term, voted_for: Option<NodeId>);
    fn reject(&mut self, request: RequestId);
    fn snapshot(&mut self, index: Index);
    fn send_snapshot(&mut self, to: NodeId, term: Term, last_index: Index, last_term: Term);

    /// # Errors
    /// implementation-defined restore failure. the core rejects the snapshot and keeps its state.
    fn restore(&mut self, index: Index, bytes: &[u8]) -> Result<(), String>;
}

#[derive(Copy, Clone, Default, Debug)]
pub struct NoopSink;

impl ActionSink for NoopSink {
    fn send(&mut self, _to: NodeId, _outgoing: &Outgoing<'_>) {}

    fn reset_election_timer(&mut self) {}

    fn apply(&mut self, _index: Index, _command: &[u8], _reply: Option<RequestId>) {}

    fn persist(&mut self, _term: Term, _voted_for: Option<NodeId>) {}

    fn reject(&mut self, _request: RequestId) {}

    fn snapshot(&mut self, _index: Index) {}

    fn send_snapshot(&mut self, _to: NodeId, _term: Term, _last_index: Index, _last_term: Term) {}

    fn restore(&mut self, _index: Index, _bytes: &[u8]) -> Result<(), String> {
        Ok(())
    }
}
