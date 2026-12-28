//! `replica` is verified. `server` and `disk` are ordinary async code, which `tests/` runs under faults.
pub mod direct;
pub mod disk;
pub mod replica;
pub mod server;
