use std::time::{Duration, UNIX_EPOCH};

use toy_raft::ids::{Index, NodeId, RequestId, Term};
use toy_raft::message::{Envelope, Message, Outgoing, TimeStamp, VoteReply};
use toy_raft::traits::{ActionSink, Clock, StateMachine, Transport};

#[derive(Default)]
struct FakeTransport {
    sent: Vec<NodeId>,
}

impl Transport for FakeTransport {
    fn send(&mut self, to: NodeId, _env: &Envelope<'_>) {
        self.sent.push(to);
    }
}

struct FakeClock {
    ticks: u64,
}

impl Clock for FakeClock {
    fn now(&self) -> TimeStamp {
        TimeStamp::new(UNIX_EPOCH + Duration::from_secs(self.ticks))
    }

    fn advance(&mut self, by: u64) -> TimeStamp {
        self.ticks += by;
        self.now()
    }

    fn election_timeout(&mut self) -> u64 {
        10
    }
}

#[derive(Default)]
struct FakeStateMachine;

impl StateMachine for FakeStateMachine {
    fn apply(&mut self, _index: Index, command: &[u8]) -> Vec<u8> {
        command.to_vec()
    }

    fn snapshot(&self) -> Vec<u8> {
        Vec::new()
    }

    fn restore(&mut self, _bytes: &[u8]) -> Result<(), String> {
        Ok(())
    }
}

struct Adapter {
    transport: FakeTransport,
    clock: FakeClock,
    machine: FakeStateMachine,
    applied: Vec<Index>,
    replies: Vec<(RequestId, Vec<u8>)>,
}

impl Adapter {
    fn new() -> Self {
        Self {
            transport: FakeTransport::default(),
            clock: FakeClock { ticks: 0 },
            machine: FakeStateMachine,
            applied: Vec::new(),
            replies: Vec::new(),
        }
    }
}

impl ActionSink for Adapter {
    fn send(&mut self, to: NodeId, outgoing: &Outgoing<'_>) {
        let env = Envelope::from_outgoing(*outgoing, to);
        if self.transport.verify(&env) {
            self.transport.send(to, &env);
        }
    }

    fn reset_election_timer(&mut self) {
        let _ = self.clock.election_timeout();
    }

    fn apply(&mut self, index: Index, command: &[u8], reply: Option<RequestId>) {
        let result = self.machine.apply(index, command);
        self.applied.push(index);
        if let Some(request) = reply {
            self.replies.push((request, result));
        }
    }

    fn persist(&mut self, _term: Term, _voted_for: Option<NodeId>) {}

    fn reject(&mut self, _request: RequestId) {}

    fn snapshot(&mut self, _index: Index) {
        let _ = self.machine.snapshot();
    }

    fn send_snapshot(&mut self, _to: NodeId, _term: Term, _last_index: Index, _last_term: Term) {}

    fn restore(&mut self, _index: Index, bytes: &[u8]) -> Result<(), String> {
        self.machine.restore(bytes)
    }
}

#[test]
fn driver_adapter_uses_the_dec_001_interface() {
    let reply = VoteReply {
        from: NodeId(2),
        granted: false,
        term: Term(1),
    };
    let outgoing = Outgoing::new(NodeId(1), Message::VoteReply(&reply));
    let env = Envelope::from_outgoing(outgoing, NodeId(3));

    let mut adapter = Adapter::new();
    adapter.send(NodeId(3), &outgoing);
    adapter.transport.broadcast(&[NodeId(2), NodeId(3)], &env);

    assert_eq!(adapter.transport.sent.len(), 3);
    assert!(adapter.transport.verify(&env));

    let before = adapter.clock.now();
    let after = adapter.clock.advance(5);
    assert_ne!(before.get(), after.get());

    adapter.apply(Index(1), b"cmd", Some(RequestId(4)));
    assert_eq!(adapter.applied, vec![Index(1)]);
    assert_eq!(adapter.replies, vec![(RequestId(4), b"cmd".to_vec())]);
    assert_eq!(adapter.machine.snapshot(), Vec::new());
}
