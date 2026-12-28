//! Runs the real program on real files and sockets, for what the simulation replaces: `FileDisk` and `main`.
use std::io::{BufRead, BufReader, Write};
use std::net::{TcpListener, TcpStream};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::thread::sleep;
use std::time::{Duration, Instant};

struct Server {
    child: Child,
    port: u16,
}

impl Server {
    /// `before` is shell code, for limits.
    fn start(log: &Path, before: &str) -> Server {
        let port = TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap().port();
        let child = Command::new("bash")
            .args(["-c", &format!("{before}\nexec \"$0\" \"$@\""), env!("CARGO_BIN_EXE_verus-tokio-demo")])
            .arg(format!("127.0.0.1:{port}"))
            .arg(log)
            .stderr(Stdio::null())
            .spawn()
            .unwrap();
        Server { child, port }
    }

    fn connect(&self) -> BufReader<TcpStream> {
        let start = Instant::now();
        loop {
            match TcpStream::connect(("127.0.0.1", self.port)) {
                Ok(stream) => {
                    stream.set_read_timeout(Some(Duration::from_secs(10))).unwrap();
                    return BufReader::new(stream);
                }
                Err(error) => assert!(start.elapsed() < Duration::from_secs(10), "{error}"),
            }
            sleep(Duration::from_millis(10));
        }
    }
}

impl Drop for Server {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

/// The acknowledged index, or `None` if the server hung up. Panics if it doesn't answer.
fn append(stream: &mut BufReader<TcpStream>, value: u64) -> Option<u64> {
    stream.get_mut().write_all(format!("{value}\n").as_bytes()).ok()?;
    let mut answer = String::new();
    match stream.read_line(&mut answer) {
        Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => panic!("the server left a client waiting"),
        Err(_) | Ok(0) => None,
        Ok(_) => Some(answer.strip_prefix("durable ").unwrap().trim().parse().unwrap()),
    }
}

fn log(name: &str) -> PathBuf {
    let path = Path::new(env!("CARGO_TARGET_TMPDIR")).join(name);
    let _ = std::fs::remove_file(&path);
    path
}

fn entries(path: &Path) -> Vec<u64> {
    std::fs::read(path).unwrap().chunks_exact(8).map(|e| u64::from_le_bytes(e.try_into().unwrap())).collect()
}

#[test]
fn a_killed_server_keeps_its_log() {
    let path = log("killed.log");
    let server = Server::start(&path, "");
    let mut client = server.connect();
    assert_eq!(append(&mut client, 11), Some(1));
    assert_eq!(append(&mut client, 22), Some(2));
    drop(server); // SIGKILL
    std::fs::OpenOptions::new().append(true).open(&path).unwrap().write_all(&[9; 3]).unwrap(); // a torn entry

    let server = Server::start(&path, "");
    assert_eq!(append(&mut server.connect(), 33), Some(3));
    assert_eq!(entries(&path), [11, 22, 33]);
}

#[test]
fn a_full_disk_is_never_acknowledged() {
    let path = log("full.log");
    // Files may have 1,024 bytes, or 128 entries. A longer write fails, as on a full disk.
    let mut server = Server::start(&path, "trap '' XFSZ; ulimit -f 1");
    let mut client = server.connect();
    let acked = (1..=200).map_while(|value| append(&mut client, value)).count();
    assert_eq!(acked, 128);
    assert_eq!(entries(&path), (1..=128).collect::<Vec<_>>());
    assert!(!server.child.wait().unwrap().success(), "the program has to report the failure");
}
