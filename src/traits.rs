// boundary traits: the driver owns time and transport and the state machine.
use crate::ids::{Index, NodeId, RequestId, Term};
use crate::message::{Envelope, Outgoing, TimeStamp};

pub trait Transport {
    fn send(&mut self, to: NodeId, env: &Envelope<'_>);
}

// logical time only.
pub trait Clock {
    fn now(&self) -> TimeStamp;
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

// buffer actions, persist term, vote and log, then flush.
pub trait ActionSink {
    fn send(&mut self, to: NodeId, outgoing: &Outgoing<'_>);
    fn reset_election_timer(&mut self);
    fn apply(&mut self, index: Index, command: &[u8]) -> Vec<u8>;
    fn persist(&mut self, term: Term, voted_for: Option<NodeId>);
    fn reply(&mut self, request: RequestId, result: &[u8]);
    fn reject(&mut self, request: RequestId);
    fn snapshot(&mut self, index: Index);
    fn restore(&mut self, index: Index, bytes: &[u8]);
}

#[derive(Copy, Clone, Default, Debug)]
pub struct NoopSink;

impl ActionSink for NoopSink {
    fn send(&mut self, _to: NodeId, _outgoing: &Outgoing<'_>) {}

    fn reset_election_timer(&mut self) {}

    fn apply(&mut self, _index: Index, _command: &[u8]) -> Vec<u8> {
        Vec::new()
    }

    fn persist(&mut self, _term: Term, _voted_for: Option<NodeId>) {}

    fn reply(&mut self, _request: RequestId, _result: &[u8]) {}

    fn reject(&mut self, _request: RequestId) {}

    fn snapshot(&mut self, _index: Index) {}

    fn restore(&mut self, _index: Index, _bytes: &[u8]) {}
}
