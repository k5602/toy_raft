#![forbid(unsafe_code)]

//! toy-raft core
//! the driver owns storage, time, transport and the state machine.
//! nodes borrow their log buffers and emit actions through a sink.

pub mod ids;
pub mod message;
pub mod node;
pub mod role;
pub mod storage;
pub mod traits;
pub mod transition;
