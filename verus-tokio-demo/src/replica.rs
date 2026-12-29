//! The verified core: no IO, no async, no clocks. Everything the outside world does arrives as an `Event`.
use vstd::prelude::*;

verus! {

pub enum Event {
    /// A client asks to append a value.
    Append { value: u64 },
    /// The disk reports that the first `len` entries are synced.
    Synced { len: usize },
}

pub enum Action {
    Nothing,
    /// Write this entry, then report `Synced { len: index + 1 }`.
    Persist { index: usize, value: u64 },
    /// Tell clients that the first `len` entries are durable.
    Ack { len: usize },
}

pub struct Replica {
    log: Vec<u64>,
    durable: usize,
}

impl Replica {
    /// The fields are private, `recover` establishes this and `step` keeps it. So the unverified shell,
    /// which Verus doesn't check, can't break it (unless it catches a panic from inside `step`).
    pub closed spec fn wf(self) -> bool {
        self.durable <= self.log@.len()
    }

    pub closed spec fn log(self) -> Seq<u64> {
        self.log@
    }

    pub closed spec fn durable(self) -> nat {
        self.durable as nat
    }

    /// Restarts from entries that are already on disk and synced.
    pub fn recover(log: Vec<u64>) -> (r: Self)
        ensures r.wf(), r.log() == log@, r.durable() == log@.len(),
    {
        let durable = log.len();
        Replica { log, durable }
    }

    /// Accepts any event in any order, since the async code that calls this is unverified.
    pub fn step(&mut self, event: Event) -> (action: Action)
        requires old(self).wf(),
        ensures
            final(self).wf(),
            // entries are never lost or rewritten, and durability never goes back
            old(self).log().is_prefix_of(final(self).log()),
            old(self).durable() <= final(self).durable() <= final(self).log().len(),
            match action {
                // only a full log, or a sync report that is stale or impossible, may be ignored
                Action::Nothing => final(self).log() == old(self).log()
                    && final(self).durable() == old(self).durable()
                    && match event {
                        Event::Append { .. } => old(self).log().len() == usize::MAX,
                        Event::Synced { len } => len <= old(self).durable() || len > old(self).log().len(),
                    },
                Action::Persist { index, value } => event == (Event::Append { value })
                    && index == old(self).log().len()
                    && final(self).durable() == old(self).durable()
                    && final(self).log() == old(self).log().push(value),
                // an ack is only sent for what the disk has confirmed
                Action::Ack { len } => event == (Event::Synced { len })
                    && len == final(self).durable()
                    && final(self).log() == old(self).log(),
            },
    {
        match event {
            Event::Append { value } => {
                if self.log.len() == usize::MAX {
                    return Action::Nothing;
                }
                let index = self.log.len();
                self.log.push(value);
                Action::Persist { index, value }
            }
            Event::Synced { len } => {
                // stale, duplicated or impossible completions are ignored
                if len <= self.durable || len > self.log.len() {
                    return Action::Nothing;
                }
                self.durable = len;
                Action::Ack { len }
            }
        }
    }
}

} // verus!
