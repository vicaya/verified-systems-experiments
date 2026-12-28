//! The unverified shell. One task owns the `Replica`, and everything that happens reaches it as a message.
use crate::disk::Disk;
use crate::replica::{Action, Event, Replica};
use std::collections::BTreeMap;
use std::future::Future;
use std::io::{self, ErrorKind};
use std::time::Duration;
use tokio::io::{AsyncBufReadExt, AsyncRead, AsyncWrite, AsyncWriteExt, BufReader};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{mpsc, oneshot};
use tokio::task::JoinSet;

const ENTRY: usize = 8;

/// A trait so that tests can use a simulated network.
pub trait Listener: Send {
    type Stream: AsyncRead + AsyncWrite + Send + 'static;
    fn accept(&mut self) -> impl Future<Output = io::Result<Self::Stream>> + Send;
}

impl Listener for TcpListener {
    type Stream = TcpStream;
    async fn accept(&mut self) -> io::Result<TcpStream> {
        Ok(TcpListener::accept(self).await?.0)
    }
}

enum Msg {
    Append(u64, oneshot::Sender<usize>),
    Synced(usize),
}

/// Serves until the disk fails, and returns why. By then every client is disconnected, so none waits for an
/// ack that can't come. It is safe to call again with a fresh `Disk`, which recovers from what was stored.
pub async fn serve(mut listener: impl Listener, mut disk: impl Disk) -> io::Error {
    let log = match recover(&mut disk).await {
        Ok(log) => log,
        Err(error) => return error,
    };
    let first = log.len();
    let (inbox, messages) = mpsc::channel(128);
    let (disk_jobs, jobs) = mpsc::channel(128);
    // Dropping these futures, and the clients' `JoinSet` in `accept_clients`, stops everything.
    tokio::select! {
        biased;
        error = write_entries(disk, first, jobs, inbox.clone()) => error,
        () = run_replica(Replica::recover(log), messages, disk_jobs) => stopped(),
        () = accept_clients(&mut listener, inbox) => stopped(),
    }
}

fn stopped() -> io::Error {
    io::Error::new(ErrorKind::BrokenPipe, "the replica stopped")
}

async fn recover(disk: &mut impl Disk) -> io::Result<Vec<u64>> {
    let bytes = disk.open().await?;
    let entries = bytes.chunks_exact(ENTRY);
    let torn = entries.remainder().len();
    if torn != 0 {
        // A crash cut off the last write, which was never acknowledged.
        disk.truncate((bytes.len() - torn) as u64).await?;
    }
    // What we read may only be in the cache, if the last process died before its sync.
    disk.sync().await?;
    Ok(entries.map(|entry| u64::from_le_bytes(entry.try_into().unwrap())).collect())
}

async fn run_replica(mut replica: Replica, mut inbox: mpsc::Receiver<Msg>, disk: mpsc::Sender<(usize, u64)>) {
    let mut waiting: BTreeMap<usize, oneshot::Sender<usize>> = BTreeMap::new();
    while let Some(msg) = inbox.recv().await {
        let (event, reply) = match msg {
            Msg::Append(value, reply) => (Event::Append { value }, Some(reply)),
            Msg::Synced(len) => (Event::Synced { len }, None),
        };
        // Synchronous, so no await can interleave with a transition or cancel it halfway.
        match replica.step(event) {
            Action::Nothing => {}
            Action::Persist { index, value } => {
                if let Some(reply) = reply {
                    waiting.insert(index + 1, reply);
                }
                if disk.send((index, value)).await.is_err() {
                    return;
                }
            }
            Action::Ack { len } => {
                let later = waiting.split_off(&(len + 1));
                for (n, reply) in std::mem::replace(&mut waiting, later) {
                    let _ = reply.send(n);
                }
            }
        }
    }
}

/// Writes in order, syncs, and only then reports back. Any error ends the server: a failed write or sync
/// leaves the end of the file unknown, so nothing may be written after it.
async fn write_entries(
    mut disk: impl Disk,
    first: usize,
    mut jobs: mpsc::Receiver<(usize, u64)>,
    done: mpsc::Sender<Msg>,
) -> io::Error {
    let mut next = first;
    while let Some((index, value)) = jobs.recv().await {
        assert_eq!(index, next, "entries must reach the disk in order");
        next += 1;
        if let Err(error) = disk.append(&value.to_le_bytes()).await {
            return error;
        }
        if let Err(error) = disk.sync().await {
            return error;
        }
        // Waiting here could deadlock, since the replica may be waiting for room in `jobs`. These may arrive out
        // of order, which the replica allows for.
        let done = done.clone();
        tokio::spawn(async move { done.send(Msg::Synced(index + 1)).await });
    }
    stopped()
}

async fn accept_clients(listener: &mut impl Listener, replica: mpsc::Sender<Msg>) {
    let mut clients = JoinSet::new();
    loop {
        tokio::select! {
            biased;
            Some(_) = clients.join_next() => {}
            accepted = listener.accept() => match accepted {
                Ok(stream) => {
                    clients.spawn(client(stream, replica.clone()));
                }
                // One client's failed handshake or a shortage of descriptors mustn't stop the others.
                Err(_) => tokio::time::sleep(Duration::from_millis(50)).await,
            },
        }
    }
}

async fn client(stream: impl AsyncRead + AsyncWrite, replica: mpsc::Sender<Msg>) -> io::Result<()> {
    let (read, mut write) = tokio::io::split(stream);
    let mut read = BufReader::new(read);
    let mut line = Vec::new();
    loop {
        line.clear();
        read.read_until(b'\n', &mut line).await?;
        // With no newline, the client was cut off, and `12` may be the start of `1234`.
        let Some(request) = line.strip_suffix(b"\n") else { return Ok(()) };
        let Some(value) = std::str::from_utf8(request).ok().and_then(|text| text.trim().parse().ok()) else {
            write.write_all(b"error\n").await?;
            continue;
        };
        let (reply, acked) = oneshot::channel();
        if replica.send(Msg::Append(value, reply)).await.is_err() {
            return Ok(());
        }
        let Ok(len) = acked.await else { return Ok(()) };
        write.write_all(format!("durable {len}\n").as_bytes()).await?;
    }
}
