# Verus core, Tokio shell

A small TCP server that appends numbers to a log on disk, and answers `durable N` once the first N entries are synced.

| File | Checked by |
|---|---|
| `src/replica.rs` | Verified with Verus. A synchronous state machine: events in, actions out. |
| `src/server.rs`, `src/disk.rs` | Tests only. The Tokio code around the core, which does all the IO. |
| `src/direct.rs` | Verified. A sample `async fn` whose Tokio call has a trusted contract. |
| `tests/faults.rs` | Simulates crashes, power loss, disk errors and network faults, from a seed |
| `tests/process.rs` | Kills the real program, and fills its disk |

## Running it

```sh
cargo run -- 127.0.0.1:7000 replica.log    # then send it numbers, one per line
cargo test                                 # 300 fault schedules, and the real program
FAULT_SEEDS=1200 cargo test --test faults  # more schedules
FAULT_SEED=17 cargo test --test faults one_seed -- --nocapture   # replay one
```

To check the proofs, put [Verus](https://github.com/verus-lang/verus/releases) 0.2026.12.23.ee52eac on your `PATH`:

```sh
cargo verus focus
```

`cargo verus verify` also verifies Verus's standard library, which takes much longer.

## What isn't covered

- **Corruption**: entries have no checksums, and the simulated disk only loses or cuts off data that wasn't synced.
- **Retries**: a client that resends after a timeout can store its value twice.
- **Replication**: there is only one server.
