use toy_raft::ids::{Index, NodeId, RequestId, Term};
use toy_raft::message::{AppendEntries, Message, Outgoing, RequestVote, VoteReply};
use toy_raft::storage::{Capacity, Log, Storage};
use toy_raft::traits::ActionSink;
use toy_raft::transition::{AnyEvent, AnyNode, EventKind, StepError};

#[derive(Copy, Clone, Debug, PartialEq, Eq)]
enum WireKind {
    RequestVote,
    VoteReply,
    AppendEntries,
    AppendReply { ok: bool, match_index: Index },
    InstallSnapshot,
}

#[derive(Clone, Debug, PartialEq, Eq)]
enum Action {
    Send {
        to: NodeId,
        kind: WireKind,
    },
    ResetTimer,
    Apply {
        index: Index,
        command: Vec<u8>,
        reply: Option<RequestId>,
    },
    Persist {
        term: Term,
        voted_for: Option<NodeId>,
    },
    Reject(RequestId),
    Snapshot(Index),
    SendSnapshot {
        to: NodeId,
        term: Term,
        last_index: Index,
        last_term: Term,
    },
    Restore {
        index: Index,
        ok: bool,
    },
}

struct Recording {
    actions: Vec<Action>,
    restore_ok: bool,
}

impl Recording {
    fn ok() -> Self {
        Self {
            actions: Vec::new(),
            restore_ok: true,
        }
    }

    fn failing() -> Self {
        Self {
            actions: Vec::new(),
            restore_ok: false,
        }
    }
}

fn wire_kind(msg: &Message<'_>) -> WireKind {
    match msg {
        Message::RequestVote(_) => WireKind::RequestVote,
        Message::VoteReply(_) => WireKind::VoteReply,
        Message::AppendEntries(_) => WireKind::AppendEntries,
        Message::AppendReply(reply) => WireKind::AppendReply {
            ok: reply.ok,
            match_index: reply.match_index,
        },
        Message::InstallSnapshot(_) => WireKind::InstallSnapshot,
    }
}

impl ActionSink for Recording {
    fn send(&mut self, to: NodeId, outgoing: &Outgoing<'_>) {
        self.actions.push(Action::Send {
            to,
            kind: wire_kind(&outgoing.msg),
        });
    }

    fn reset_election_timer(&mut self) {
        self.actions.push(Action::ResetTimer);
    }

    fn apply(&mut self, index: Index, command: &[u8], reply: Option<RequestId>) {
        self.actions.push(Action::Apply {
            index,
            command: command.to_vec(),
            reply,
        });
    }

    fn persist(&mut self, term: Term, voted_for: Option<NodeId>) {
        self.actions.push(Action::Persist { term, voted_for });
    }

    fn reject(&mut self, request: RequestId) {
        self.actions.push(Action::Reject(request));
    }

    fn snapshot(&mut self, index: Index) {
        self.actions.push(Action::Snapshot(index));
    }

    fn send_snapshot(&mut self, to: NodeId, term: Term, last_index: Index, last_term: Term) {
        self.actions.push(Action::SendSnapshot {
            to,
            term,
            last_index,
            last_term,
        });
    }

    fn restore(&mut self, index: Index, _bytes: &[u8]) -> Result<(), String> {
        self.actions.push(Action::Restore {
            index,
            ok: self.restore_ok,
        });
        if self.restore_ok {
            Ok(())
        } else {
            Err("corrupt snapshot".to_owned())
        }
    }
}

fn install_event(term: Term, last_index: Index) -> AnyEvent<'static> {
    AnyEvent::InstallSnapshot {
        term,
        leader: NodeId(2),
        last_index,
        last_term: Term(2),
        bytes: b"snap",
    }
}

#[test]
fn term_cap_refuses_election_without_touching_the_vote() {
    let mut storage = Storage::<2, 8, 64>::restore(
        NodeId(1),
        &[NodeId(2)],
        Term(u64::MAX),
        None,
        Log::new(),
        Index(0),
        Index(0),
    )
    .unwrap();
    let mut sink = Recording::ok();

    let node = AnyNode::follower(NodeId(1), &mut storage, None);
    let node = node.step(AnyEvent::ElectionTimeout, &mut sink).unwrap();

    assert_eq!(node.term(), Term(u64::MAX));
    assert_eq!(node.storage().voted_for(), None);
    assert_eq!(sink.actions, [] as [Action; 0]);
}

#[test]
fn failed_restore_rejects_snapshot_without_moving_state() {
    let mut storage = Storage::<2, 8, 64>::new(NodeId(1), &[NodeId(2)], Term(1)).unwrap();
    let mut sink = Recording::failing();

    let node = AnyNode::follower(NodeId(1), &mut storage, None);
    let node = node
        .step(install_event(Term(2), Index(5)), &mut sink)
        .unwrap();

    assert!(matches!(node, AnyNode::Follower(_)));
    assert_eq!(node.storage().log().base(), Index(0));
    assert_eq!(node.storage().commit(), Index(0));
    assert_eq!(node.storage().applied(), Index(0));
    assert!(sink.actions.contains(&Action::Send {
        to: NodeId(2),
        kind: WireKind::AppendReply {
            ok: false,
            match_index: Index(0),
        },
    }));
}

#[test]
fn successful_restore_installs_snapshot_and_replies() {
    let mut storage = Storage::<2, 8, 64>::new(NodeId(1), &[NodeId(2)], Term(1)).unwrap();
    let mut sink = Recording::ok();

    let node = AnyNode::follower(NodeId(1), &mut storage, None);
    let node = node
        .step(install_event(Term(2), Index(5)), &mut sink)
        .unwrap();

    assert_eq!(node.storage().log().base(), Index(5));
    assert_eq!(node.storage().commit(), Index(5));
    assert_eq!(node.storage().applied(), Index(5));
    assert!(sink.actions.contains(&Action::Send {
        to: NodeId(2),
        kind: WireKind::AppendReply {
            ok: true,
            match_index: Index(5),
        },
    }));
}

#[test]
fn unknown_peer_is_refused_before_a_handler_runs() {
    let mut storage = Storage::<2, 8, 64>::new(NodeId(1), &[NodeId(2)], Term(1)).unwrap();
    let mut sink = Recording::ok();
    let request = RequestVote {
        from: NodeId(9),
        last_index: Index(0),
        last_term: Term(0),
        term: Term(1),
    };

    let node = AnyNode::follower(NodeId(1), &mut storage, None);
    let error = node
        .step(AnyEvent::VoteRequest(&request), &mut sink)
        .unwrap_err();
    let node = match error {
        StepError::UnknownPeer { node, .. } => node,
        StepError::IllegalEvent { .. } => panic!("expected unknown peer"),
    };

    assert_eq!(node.storage().voted_for(), None);
    assert_eq!(sink.actions, [] as [Action; 0]);
}

#[test]
fn wrong_role_returns_a_typed_event_kind() {
    let mut storage = Storage::<2, 8, 64>::new(NodeId(1), &[NodeId(2)], Term(1)).unwrap();
    let mut sink = Recording::ok();
    let reply = VoteReply {
        from: NodeId(2),
        granted: true,
        term: Term(1),
    };

    let node = AnyNode::follower(NodeId(1), &mut storage, None);
    let error = node
        .step(AnyEvent::VoteReply(&reply), &mut sink)
        .unwrap_err();

    assert!(matches!(
        error,
        StepError::IllegalEvent {
            kind: EventKind::VoteReply,
            ..
        }
    ));
}

#[test]
fn committed_command_is_applied_with_a_reply_token() {
    let mut storage = Storage::<1, 8, 64>::new(NodeId(1), &[], Term(1)).unwrap();
    let mut sink = Recording::ok();

    let node = AnyNode::follower(NodeId(1), &mut storage, None);
    let node = node.step(AnyEvent::ElectionTimeout, &mut sink).unwrap();
    let _node = node
        .step(
            AnyEvent::ClientCommand {
                request: RequestId(7),
                command: b"x",
            },
            &mut sink,
        )
        .unwrap();

    assert!(sink.actions.iter().any(|action| matches!(
        action,
        Action::Apply {
            index: Index(2),
            command,
            reply: Some(RequestId(7)),
        } if command.as_slice() == b"x"
    )));
    assert!(sink.actions.iter().any(|action| matches!(
        action,
        Action::Apply {
            index: Index(1),
            reply: None,
            ..
        }
    )));
}

#[test]
fn capacity_errors_are_comparable() {
    assert_eq!(Capacity::LogFull, Capacity::LogFull);
    assert_ne!(Capacity::LogFull, Capacity::CommandTooLong);
}

#[test]
fn append_reply_reports_verified_index_not_uncommitted_tail() {
    let mut log = Log::<8, 64>::new();
    log.append(Term(1), None, b"a").unwrap();
    log.append(Term(1), None, b"b").unwrap();
    log.append(Term(1), None, b"c").unwrap();
    let mut storage = Storage::<2, 8, 64>::restore(
        NodeId(1),
        &[NodeId(2)],
        Term(1),
        None,
        log,
        Index(0),
        Index(0),
    )
    .unwrap();
    let mut sink = Recording::ok();

    let heartbeat = AppendEntries {
        entries: &[],
        leader: NodeId(2),
        leader_commit: Index(0),
        prev_index: Index(1),
        prev_term: Term(1),
        term: Term(2),
    };
    let node = AnyNode::follower(NodeId(1), &mut storage, None);
    let _node = node.step(AnyEvent::Entries(&heartbeat), &mut sink).unwrap();

    assert!(sink.actions.contains(&Action::Send {
        to: NodeId(2),
        kind: WireKind::AppendReply {
            ok: true,
            match_index: Index(1),
        },
    }));
}

#[test]
fn leader_requests_snapshot_when_peer_lags_behind_compacted_base() {
    let log = Log::<8, 64>::with_base(Index(5), Term(2));
    let mut storage = Storage::<2, 8, 64>::restore(
        NodeId(1),
        &[NodeId(2)],
        Term(2),
        None,
        log,
        Index(5),
        Index(5),
    )
    .unwrap();
    let mut sink = Recording::ok();

    let node = AnyNode::follower(NodeId(1), &mut storage, None);
    let node = node.step(AnyEvent::ElectionTimeout, &mut sink).unwrap();
    sink.actions.clear();
    let node = node
        .step(
            AnyEvent::VoteReply(&VoteReply {
                from: NodeId(2),
                granted: true,
                term: Term(3),
            }),
            &mut sink,
        )
        .unwrap();
    // Force peer progress below compacted base by rejecting AppendEntries until next <= base.
    sink.actions.clear();
    let node = node
        .step(
            AnyEvent::AppendReply(&toy_raft::message::AppendReply {
                from: NodeId(2),
                term: Term(3),
                ok: false,
                match_index: Index(0),
            }),
            &mut sink,
        )
        .unwrap();
    let _node = node
        .step(
            AnyEvent::AppendReply(&toy_raft::message::AppendReply {
                from: NodeId(2),
                term: Term(3),
                ok: false,
                match_index: Index(0),
            }),
            &mut sink,
        )
        .unwrap();

    assert!(sink.actions.contains(&Action::SendSnapshot {
        to: NodeId(2),
        term: Term(3),
        last_index: Index(5),
        last_term: Term(2),
    }));
}

#[test]
fn stale_snapshot_at_or_below_commit_acknowledges_without_restore() {
    let mut log = Log::<8, 64>::with_base(Index(5), Term(2));
    log.append(Term(2), None, b"x").unwrap();
    let mut storage = Storage::<2, 8, 64>::restore(
        NodeId(1),
        &[NodeId(2)],
        Term(2),
        None,
        log,
        Index(5),
        Index(5),
    )
    .unwrap();
    let mut sink = Recording::ok();

    let node = AnyNode::follower(NodeId(1), &mut storage, None);
    let _node = node
        .step(install_event(Term(2), Index(5)), &mut sink)
        .unwrap();

    assert!(
        !sink
            .actions
            .iter()
            .any(|action| matches!(action, Action::Restore { .. }))
    );
    assert!(sink.actions.contains(&Action::Send {
        to: NodeId(2),
        kind: WireKind::AppendReply {
            ok: true,
            match_index: Index(5),
        },
    }));
}

#[test]
fn lower_term_install_snapshot_sends_rejection_reply() {
    let mut storage = Storage::<2, 8, 64>::new(NodeId(1), &[NodeId(2)], Term(3)).unwrap();
    let mut sink = Recording::ok();

    let node = AnyNode::follower(NodeId(1), &mut storage, None);
    let node = node
        .step(install_event(Term(2), Index(5)), &mut sink)
        .unwrap();

    assert_eq!(node.term(), Term(3));
    assert!(sink.actions.contains(&Action::Send {
        to: NodeId(2),
        kind: WireKind::AppendReply {
            ok: false,
            match_index: Index(0),
        },
    }));
}
