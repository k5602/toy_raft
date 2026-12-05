# toy_raft

`toy_raft` is a small Raft consensus core written as a typestate state machine. It implements the protocol only "used as a ref". The driver owns storage, time, transport, and the state machine. The core steps events and emits actions through an `ActionSink`.

## Quick start

```rust
use toy_raft::ids::{NodeId, Term};
use toy_raft::storage::Storage;
use toy_raft::transition::{AnyEvent, AnyNode};
use toy_raft::traits::NoopSink;

let mut storage = Storage::<2, 8, 64>::new(NodeId(1), &[NodeId(2), NodeId(3)], Term(0)).unwrap();
let mut sink = NoopSink;
let mut node = Some(AnyNode::follower(NodeId(1), &mut storage, None));

if let Some(n) = node.take() {
    node = Some(n.step(AnyEvent::ElectionTimeout, &mut sink).unwrap());
}
```

`step` consumes the node and returns the next one, so the driver keeps it in an `Option`. A real `ActionSink` sends messages, resets timers, applies commands, persists term and vote state, replies to clients, and writes snapshots.

## Design

- **Typestate roles.** `Node<'a, R, P, L, C>` holds a role value `R` and a mutable borrow of `Storage<P, L, C>`. `Role<P>` is sealed. `Node<R>::step` accepts only `R::Event`, so a `VoteReply` sent to a `Follower` does not compile. `AnyNode` is the driver-facing enum. `AnyNode::follower` is the public entry point.
- **Fixed capacity.** `P` peer slots, `L` log slots, `C` command bytes. The core does not allocate. Outbound `AppendEntries` uses a stack array of `EntryRef` values. Capacity errors are explicit: `Capacity::LogFull` and `Capacity::CommandTooLong`.
- **Driver ownership.** The driver supplies `Transport`, `Clock`, `StateMachine`, and an `ActionSink` adapter. The core never opens sockets, reads clocks, or writes disk.
- **Layout.** `ids` holds ids; `message` holds wire types; `traits` holds boundary traits; `storage` holds the log, peer set, and storage; `node` holds `Node`; `transition` holds role transitions and `AnyNode`; `role` holds roles and events.

## Behavior

- Persistent state is current term, voted-for, and log. Read it while the node exists with `AnyNode::storage()`, or directly from `Storage` before the node is created. Restore it with `Storage::restore`.
- To persist safely, buffer `ActionSink` calls during `step`, write term, vote and log, then flush the buffered sends and replies.
- Volatile state is commit index, last applied index, and leader `nextIndex` and `matchIndex`.
- The core handles RequestVote and AppendEntries with log freshness, previous-log matching, conflict truncation, and commit bounds. Stale replies with an older term are ignored.
- Elections cover follower timeout, candidate timeout, single-node election, majority transition, step-down on a higher term, and heartbeats.
- The leader replicates from `nextIndex`, retries after a failed reply, commits single-node writes, and commits only entries from the current term.
- A new leader appends one empty entry in its term. This lets earlier-term entries commit without a client write. The state machine must treat an empty command as a no-op.
- The leader replies after the matching entry is applied, keyed by `RequestId`. Followers apply without replying.
- A full log or an oversized command rejects the client request through `ActionSink::reject`.
- A compacted log is restored with `Log::with_base` followed by `append`.
- `AnyEvent::SnapshotRequested` emits `sink.snapshot(applied)`. After the snapshot is persisted, `AnyNode::compact_log(index, term)` drops the log prefix through `index`.
- `AnyEvent::InstallSnapshot { term, leader, last_index, last_term, bytes }` uses `term` for the leader's term, installs the snapshot at `last_index`/`last_term`, and sends an `AppendReply` to `leader` so the leader's progress recovers. A snapshot at or below the current commit index is ignored. `Message::InstallSnapshot` carries the same fields for the driver's wire path.
- `WIRE_VERSION` defaults to 1. The driver reports `AnyEvent::PeerVersion { peer, version }` after decoding an envelope. The core stores one version per peer and sends `min(local, peer)`.

## Limits

The crate provides the protocol core, for reference that our coming college project. Concrete `Transport`, `Clock`, `StateMachine`, and `ActionSink` implementations, timer scheduling, and startup replay are still absent. Snapshot transfer, chunking, and metadata belong to the driver.

The core does not filter unknown peers. The driver should check `AnyNode::storage().peers().index_of(...)` before stepping a message. Raft is crash-fault tolerant; no signatures or authentication are implemented.

A full log at election time skips the no-op. The leader still takes office, but earlier-term entries stay uncommitted until the driver compacts and frees a slot.

The crate is not `no_std`. `TimeStamp` wraps `SystemTime`. `AnyNode::step` consumes the node, so the driver needs an `Option` slot.

## Verification

```sh
cargo test
cargo clippy --all-targets -- -W clippy::pedantic
cargo fmt --check
```

## License

BSD-3-Clause. See [LICENSE](LICENSE).
