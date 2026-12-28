use tokio::net::TcpListener;
use verus_tokio_demo::{direct, disk::FileDisk, server};

#[tokio::main]
async fn main() -> std::io::Result<()> {
    let mut args = std::env::args().skip(1);
    let addr = args.next().unwrap_or("127.0.0.1:7000".into());
    let path = args.next().unwrap_or("replica.log".into());
    assert!(direct::remaining(10).await <= 10);

    let listener = TcpListener::bind(addr).await?;
    Err(server::serve(listener, FileDisk::new(path)).await)
}
