//! The log's storage, as a trait so that tests can make it fail.
use std::future::Future;
use std::io::{self, ErrorKind};
use std::path::{Path, PathBuf};
use tokio::fs::{File, OpenOptions};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

pub trait Disk: Send {
    /// Opens the log, creating it if needed, and returns its bytes. The other methods come after this.
    fn open(&mut self) -> impl Future<Output = io::Result<Vec<u8>>> + Send;
    fn truncate(&mut self, len: u64) -> impl Future<Output = io::Result<()>> + Send;
    fn append(&mut self, bytes: &[u8]) -> impl Future<Output = io::Result<()>> + Send;
    /// Once this returns `Ok`, all earlier changes survive a power loss. After an error, nothing is known
    /// about them, and calling it again proves nothing: the caller has to give up and reopen.
    fn sync(&mut self) -> impl Future<Output = io::Result<()>> + Send;
}

pub struct FileDisk {
    path: PathBuf,
    file: Option<File>,
}

impl FileDisk {
    pub fn new(path: impl Into<PathBuf>) -> Self {
        FileDisk { path: path.into(), file: None }
    }

    fn file(&mut self) -> io::Result<&mut File> {
        self.file.as_mut().ok_or_else(|| io::Error::new(ErrorKind::NotConnected, "the log isn't open"))
    }
}

impl Disk for FileDisk {
    async fn open(&mut self) -> io::Result<Vec<u8>> {
        let mut file = OpenOptions::new().create(true).read(true).append(true).open(&self.path).await?;
        // A new file's name is only durable once its directory is synced.
        let parent = self.path.parent().filter(|p| !p.as_os_str().is_empty()).unwrap_or(Path::new("."));
        File::open(parent).await?.sync_all().await?;
        let mut bytes = Vec::new();
        file.read_to_end(&mut bytes).await?;
        self.file = Some(file);
        Ok(bytes)
    }

    async fn truncate(&mut self, len: u64) -> io::Result<()> {
        self.file()?.set_len(len).await
    }

    async fn append(&mut self, bytes: &[u8]) -> io::Result<()> {
        let file = self.file()?;
        file.write_all(bytes).await?;
        // `write_all` returns before the write has happened. Only `flush` reports its error: `sync_data` drops it.
        file.flush().await
    }

    async fn sync(&mut self) -> io::Result<()> {
        self.file()?.sync_data().await
    }
}
