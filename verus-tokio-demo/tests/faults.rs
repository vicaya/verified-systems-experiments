//! Runs the server on a simulated network, disk and clock. Each seed picks a schedule of faults, and running
//! it again replays it exactly. Each seed has a process of its own, since Tokio numbers its tasks across the
//! whole process and closes a stopped server's connections in an order that depends on those numbers.
//!
//! `FAULT_SEEDS=5000 cargo test --release --test faults` tries more seeds, and `FAULT_SEED=17` just one.
use std::collections::{BTreeMap, BTreeSet};
use std::hash::{DefaultHasher, Hash, Hasher};
use std::io;
use std::process::Command;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::time::{sleep, timeout};
use turmoil::net::{TcpListener, TcpStream};
use verus_tokio_demo::{disk::Disk, server};

const PORT: u16 = 7000;
const CLIENTS: u64 = 4;
const FAULTY: Duration = Duration::from_secs(4);
/// After the faults stop, each client has to get an ack within this time.
const RECOVERY: Duration = Duration::from_secs(5);

/// SplitMix64.
struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9e3779b97f4a7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58476d1ce4e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d049bb133111eb);
        z ^ (z >> 31)
    }
    fn below(&mut self, n: u64) -> u64 {
        self.next() % n
    }
    fn chance(&mut self, percent: u64) -> bool {
        self.below(100) < percent
    }
}

/// What the tests share: the disk's contents, and what the clients have seen.
struct World {
    rng: Rng,
    faults: bool,
    /// What survives a power loss.
    durable: Vec<u8>,
    /// What a read gives: also what isn't synced yet.
    cached: Vec<u8>,
    sent: BTreeSet<u64>,
    acked: BTreeMap<u64, u64>,
    seen: BTreeMap<&'static str, u64>,
    trace: DefaultHasher,
}

type Shared = Arc<Mutex<World>>;

fn lock(world: &Shared) -> MutexGuard<'_, World> {
    world.lock().unwrap_or_else(|poisoned| poisoned.into_inner())
}

impl World {
    fn new(seed: u64) -> Shared {
        Arc::new(Mutex::new(World {
            rng: Rng(seed),
            faults: true,
            durable: Vec::new(),
            cached: Vec::new(),
            sent: BTreeSet::new(),
            acked: BTreeMap::new(),
            seen: BTreeMap::new(),
            trace: DefaultHasher::new(),
        }))
    }

    /// Counts an event and adds it to the trace, so that a test can tell that it happened and when.
    fn note(&mut self, what: &'static str, detail: u64) {
        *self.seen.entry(what).or_default() += 1;
        (what, detail, turmoil::sim_elapsed()).hash(&mut self.trace);
    }

    fn fault(&mut self, percent: u64) -> bool {
        self.faults && self.rng.chance(percent)
    }

    /// Keeps the synced bytes and some prefix of the rest, which may end inside an entry.
    fn lose_power(&mut self) {
        if self.cached.starts_with(&self.durable) {
            let unsynced = (self.cached.len() - self.durable.len()) as u64;
            let kept = self.durable.len() + self.rng.below(unsynced + 1) as usize;
            self.durable = self.cached[..kept].to_vec();
            if kept % 8 != 0 {
                self.note("torn write", kept as u64);
            }
        }
        self.cached = self.durable.clone();
    }

    /// The safety properties, of what a power loss right now would leave.
    fn check(&self) -> Result<(), String> {
        let log: Vec<u64> = self.durable.chunks_exact(8).map(|e| u64::from_le_bytes(e.try_into().unwrap())).collect();
        for (&index, value) in &self.acked {
            if log.get(index as usize - 1) != Some(value) {
                return Err(format!("entry {index} was acknowledged as {value}, but the disk has {:?}", log.get(index as usize - 1)));
            }
        }
        let mut once = BTreeSet::new();
        for value in log {
            if !self.sent.contains(&value) {
                return Err(format!("{value} is in the log, but no client sent it"));
            }
            if !once.insert(value) {
                return Err(format!("{value} was sent once, but is in the log twice"));
            }
        }
        Ok(())
    }
}

/// One opening of the simulated file.
struct SimDisk {
    world: Shared,
    sync_failed: bool,
}

impl SimDisk {
    fn new(world: &Shared) -> Self {
        SimDisk { world: world.clone(), sync_failed: false }
    }

    async fn delay(&self, max_ms: u64) {
        let ms = lock(&self.world).rng.below(max_ms + 1);
        sleep(Duration::from_millis(ms)).await;
    }
}

impl Disk for SimDisk {
    async fn open(&mut self) -> io::Result<Vec<u8>> {
        self.delay(5).await;
        let mut world = lock(&self.world);
        if world.fault(5) {
            world.note("open error", 0);
            return Err(io::Error::other("injected open error"));
        }
        Ok(world.cached.clone())
    }

    async fn truncate(&mut self, len: u64) -> io::Result<()> {
        lock(&self.world).cached.truncate(len as usize);
        Ok(())
    }

    async fn append(&mut self, bytes: &[u8]) -> io::Result<()> {
        self.delay(2).await;
        let mut world = lock(&self.world);
        if world.fault(1) {
            let written = world.rng.below(bytes.len() as u64 + 1) as usize;
            world.cached.extend_from_slice(&bytes[..written]);
            world.note("write error", written as u64);
            return Err(io::Error::other("injected write error"));
        }
        world.cached.extend_from_slice(bytes);
        Ok(())
    }

    async fn sync(&mut self) -> io::Result<()> {
        let written = lock(&self.world).cached.clone();
        self.delay(20).await;
        let mut world = lock(&self.world);
        if self.sync_failed {
            // As on Linux, which reports a lost page once: the next sync succeeds and proves nothing.
            return Ok(());
        }
        if world.fault(1) {
            self.sync_failed = true;
            world.note("sync error", 0);
            return Err(io::Error::other("injected sync error"));
        }
        world.durable = written;
        Ok(())
    }
}

struct SimListener {
    world: Shared,
    inner: TcpListener,
}

impl server::Listener for SimListener {
    type Stream = TcpStream;
    async fn accept(&mut self) -> io::Result<TcpStream> {
        let (stream, _) = self.inner.accept().await?;
        let mut world = lock(&self.world);
        if world.fault(5) {
            world.note("accept error", 0);
            return Err(io::Error::other("injected accept error"));
        }
        Ok(stream)
    }
}

/// Runs the server as a supervisor would, which restarts it when it gives up.
async fn supervise(world: Shared) -> turmoil::Result {
    loop {
        let inner = TcpListener::bind(("0.0.0.0", PORT)).await?;
        let listener = SimListener { world: world.clone(), inner };
        let _error = server::serve(listener, SimDisk::new(&world)).await;
        lock(&world).note("server gave up", 0);
        sleep(Duration::from_millis(50)).await;
    }
}

/// Sends new values, each only once, until one is acknowledged after the faults have stopped.
async fn client(id: u64, world: Shared) -> turmoil::Result {
    let mut next = id * 1_000_000;
    while !connection(&mut next, &world).await? {
        sleep(Duration::from_millis(50)).await;
    }
    Ok(())
}

/// Uses one connection until it fails. Returns whether the client is done.
async fn connection(next: &mut u64, world: &Shared) -> Result<bool, Box<dyn std::error::Error>> {
    let patience = Duration::from_millis(500);
    let Ok(Ok(stream)) = timeout(patience, TcpStream::connect(("server", PORT))).await else { return Ok(false) };
    let (read, mut write) = stream.into_split();
    let mut read = BufReader::new(read);
    loop {
        *next += 1;
        let value = *next;
        let after_faults = !lock(world).faults;
        let cut_off = lock(world).fault(3);
        if cut_off {
            // The client dies while it sends. The server sees a clean end after a few digits.
            lock(world).note("cut-off request", value);
            let digits = value.to_string();
            let _ = write.write_all(&digits.as_bytes()[..4]).await;
            let _ = write.shutdown().await;
            sleep(Duration::from_millis(100)).await;
            return Ok(false);
        }

        lock(world).sent.insert(value);
        if write.write_all(format!("{value}\n").as_bytes()).await.is_err() {
            return Ok(false);
        }
        let mut answer = String::new();
        match timeout(patience, read.read_line(&mut answer)).await {
            Ok(Ok(n)) if n > 0 => {}
            _ => return Ok(false),
        }
        let index: u64 = answer.strip_prefix("durable ").ok_or("unexpected answer")?.trim().parse()?;
        let mut world = lock(world);
        world.note("ack", value);
        if world.acked.insert(index, value).is_some() {
            return Err(format!("entry {index} was acknowledged twice").into());
        }
        world.check()?;
        if after_faults {
            return Ok(true);
        }
    }
}

struct Outcome {
    seen: BTreeMap<&'static str, u64>,
    trace: u64,
}

fn run(seed: u64) -> Result<Outcome, String> {
    let world = World::new(seed);
    let mut plan = Rng(!seed);
    let mut sim = turmoil::Builder::new()
        .rng_seed(seed)
        .simulation_duration(FAULTY + RECOVERY)
        .min_message_latency(Duration::from_millis(1))
        .max_message_latency(Duration::from_millis(30))
        .build();
    let shared = world.clone();
    sim.host("server", move || supervise(shared.clone()));
    let names: Vec<String> = (1..=CLIENTS).map(|id| format!("client{id}")).collect();
    for (id, name) in (1..).zip(&names) {
        sim.client(name.as_str(), client(id, world.clone()));
    }

    let mut next_fault = Duration::from_millis(plan.below(400));
    while sim.elapsed() < FAULTY {
        sim.step().map_err(|e| e.to_string())?;
        if sim.elapsed() < next_fault {
            continue;
        }
        next_fault = sim.elapsed() + Duration::from_millis(50 + plan.below(500));
        let name = names[plan.below(CLIENTS) as usize].as_str();
        let what = match plan.below(6) {
            0 | 1 if sim.is_host_running("server") => {
                sim.crash("server");
                if plan.chance(70) {
                    lock(&world).lose_power();
                    "power loss"
                } else {
                    "process killed"
                }
            }
            0..=2 => {
                sim.bounce("server");
                "started"
            }
            3 => {
                sim.partition("server", name);
                "partition"
            }
            4 => {
                sim.hold("server", name);
                "messages held"
            }
            _ => {
                sim.release("server", name);
                sim.repair("server", name);
                "network repaired"
            }
        };
        let world = &mut *lock(&world);
        *world.seen.entry(what).or_default() += 1;
        (what, sim.elapsed()).hash(&mut world.trace);
        world.check()?;
    }

    // From here on nothing fails, so everyone has to make progress again.
    lock(&world).faults = false;
    for name in &names {
        sim.release("server", name.as_str());
        sim.repair("server", name.as_str());
    }
    if !sim.is_host_running("server") {
        sim.bounce("server");
    }
    sim.run().map_err(|e| format!("after the faults stopped: {e}"))?;

    let mut world = lock(&world);
    world.lose_power();
    world.check()?;
    let world = &mut *world;
    world.durable.hash(&mut world.trace);
    Ok(Outcome { seen: world.seen.clone(), trace: world.trace.finish() })
}

fn setting(name: &str) -> Option<u64> {
    std::env::var(name).ok().map(|text| text.parse().expect("the seed settings are numbers"))
}

/// Runs only if `FAULT_SEED` is set, which is how the other tests start it.
#[test]
fn one_seed() {
    let Some(seed) = setting("FAULT_SEED") else { return };
    match run(seed) {
        Ok(outcome) => {
            outcome.seen.iter().for_each(|(what, n)| println!("seen:{what}:{n}"));
            println!("trace:{}", outcome.trace);
        }
        Err(error) => panic!("seed {seed}: {error}"),
    }
}

/// The lines that `one_seed` prints.
fn run_in_process(seed: u64) -> Result<Vec<String>, String> {
    let output = Command::new(std::env::current_exe().unwrap())
        .args(["one_seed", "--exact", "--nocapture"])
        .env("FAULT_SEED", seed.to_string())
        .output()
        .unwrap();
    if !output.status.success() {
        let error = String::from_utf8_lossy(&output.stderr);
        return Err(format!("{error}\nreplay it with: FAULT_SEED={seed} cargo test --test faults one_seed"));
    }
    let lines = String::from_utf8(output.stdout).unwrap();
    Ok(lines.lines().filter(|l| l.starts_with("seen:") || l.starts_with("trace:")).map(String::from).collect())
}

#[test]
fn survives_faults() {
    if setting("FAULT_SEED").is_some() {
        return;
    }
    let seeds = setting("FAULT_SEEDS").unwrap_or(300);
    let next = AtomicU64::new(0);
    let results = Mutex::new((BTreeMap::<String, u64>::new(), BTreeMap::<u64, String>::new()));
    std::thread::scope(|scope| {
        for _ in 0..std::thread::available_parallelism().map_or(1, |n| n.get()) {
            scope.spawn(|| loop {
                let seed = next.fetch_add(1, Ordering::Relaxed);
                if seed >= seeds {
                    return;
                }
                let result = run_in_process(seed);
                let (seen, failed) = &mut *results.lock().unwrap();
                match result {
                    Ok(lines) => {
                        for line in lines.iter().filter_map(|line| line.strip_prefix("seen:")) {
                            let (what, n) = line.split_once(':').unwrap();
                            *seen.entry(what.into()).or_default() += n.parse::<u64>().unwrap();
                        }
                    }
                    Err(error) => {
                        failed.insert(seed, error);
                    }
                }
            });
        }
    });
    let (seen, failed) = results.into_inner().unwrap();
    if let Some(error) = failed.values().next() {
        panic!("{} of {seeds} seeds failed: {:?}\n{error}", failed.len(), failed.keys());
    }
    println!("{seen:#?}");
    // A fault that never happens tests nothing. A few seeds may miss some.
    if seeds >= 100 {
        for what in [
            "ack", "accept error", "cut-off request", "messages held", "open error", "partition", "power loss",
            "process killed", "server gave up", "sync error", "torn write", "write error",
        ] {
            assert!(seen.contains_key(what), "no seed had: {what}");
        }
    }
}

#[test]
fn a_seed_replays_exactly() {
    if setting("FAULT_SEED").is_some() {
        return;
    }
    let traces: BTreeSet<Vec<String>> = (0..20)
        .map(|seed| {
            let first = run_in_process(seed).unwrap();
            assert_eq!(first, run_in_process(seed).unwrap(), "seed {seed}");
            first
        })
        .collect();
    assert_eq!(traces.len(), 20, "each seed has a schedule of its own");
}
