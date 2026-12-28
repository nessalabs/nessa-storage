use std::collections::BTreeMap;
use std::io;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::{Receiver, SyncSender, sync_channel};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use nessa_storage_project::coordinated::{
    Access, Attr, Client, Coordinator, Fault, LeaseClock, Request, Response,
};
use nessa_storage_project::{
    Blob, Entry, Journal, Pending, Publish, Snapshot, Span, Store, Workspace, chunks_blob,
    local_blob,
};

pub const WAIT: Duration = Duration::from_secs(5);
pub const READ_WRITE: Access = Access {
    read: true,
    write: true,
    truncate: false,
};

#[derive(Default)]
pub struct Fixture {
    pub store: Arc<MemoryStore>,
    pub journal: Arc<MemoryJournal>,
}

impl Fixture {
    pub fn start(&self) -> Arc<Coordinator> {
        self.start_with_clock(Arc::new(TestClock::default()))
            .unwrap()
    }

    pub fn start_with_clock(&self, clock: Arc<dyn LeaseClock>) -> Result<Arc<Coordinator>, Fault> {
        Coordinator::new(
            Workspace::open(
                self.store.clone(),
                self.journal.clone(),
                "coordinator".into(),
            )
            .unwrap(),
            clock,
        )
        .map(Arc::new)
    }
}

#[derive(Default)]
pub struct TestClock {
    time: Mutex<Duration>,
    waits: Mutex<Vec<Duration>>,
    return_waits: Mutex<Vec<Duration>>,
    pub next_wait: Mutex<Option<Wait>>,
    pub next_now: Mutex<Option<Fault>>,
}

pub enum Wait {
    Block(Gate),
    BlockFor(Gate, Duration),
    Advance(Duration),
    Rewind(Duration),
    Reject,
}

impl TestClock {
    pub fn advance(&self, elapsed: Duration) {
        *self.time.lock().unwrap() += elapsed;
    }

    pub fn take_waits(&self) -> Vec<Duration> {
        std::mem::take(&mut *self.waits.lock().unwrap())
    }

    pub fn take_return_waits(&self) -> Vec<Duration> {
        std::mem::take(&mut *self.return_waits.lock().unwrap())
    }
}

impl LeaseClock for TestClock {
    fn now(&self) -> Result<Duration, Fault> {
        if let Some(error) = self.next_now.lock().unwrap().take() {
            return Err(error);
        }
        Ok(*self.time.lock().unwrap())
    }

    fn wait(&self, delay: Duration) -> Result<(), Fault> {
        self.waits.lock().unwrap().push(delay);
        let next = self.next_wait.lock().unwrap().take();
        match next {
            Some(Wait::Block(gate)) => gate.pause(),
            Some(Wait::BlockFor(gate, elapsed)) => {
                gate.pause();
                self.advance(elapsed);
                return Ok(());
            }
            Some(Wait::Advance(elapsed)) => {
                self.advance(elapsed);
                return Ok(());
            }
            Some(Wait::Rewind(elapsed)) => {
                *self.time.lock().unwrap() -= elapsed;
                return Ok(());
            }
            Some(Wait::Reject) => return Err(Fault::Io),
            None => {}
        }
        self.advance(delay);
        Ok(())
    }

    fn wait_for_return(&self, delay: Duration) -> Result<(), Fault> {
        self.return_waits.lock().unwrap().push(delay);
        self.wait(delay)
    }
}

pub struct Gate {
    entered: SyncSender<()>,
    resume: Receiver<()>,
}

impl Gate {
    pub fn new() -> (Self, Receiver<()>, SyncSender<()>) {
        let (entered, wait) = sync_channel(1);
        let (resume, paused) = sync_channel(0);
        (
            Self {
                entered,
                resume: paused,
            },
            wait,
            resume,
        )
    }

    fn pause(self) {
        self.entered.send(()).unwrap();
        self.resume.recv_timeout(WAIT).unwrap();
    }
}

pub enum Save {
    Block(Gate),
    Reject,
    LoseReply,
}

#[derive(Default)]
pub struct MemoryJournal {
    pub next: Mutex<Option<Save>>,
    pending: Mutex<Option<Pending>>,
}

impl Journal for MemoryJournal {
    fn load(&self) -> io::Result<Option<Pending>> {
        Ok(self.pending.lock().unwrap().clone())
    }

    fn save(&self, pending: &Pending) -> io::Result<()> {
        let outcome = self.next.lock().unwrap().take();
        let lose_reply = matches!(outcome, Some(Save::LoseReply));
        match outcome {
            Some(Save::Block(gate)) => gate.pause(),
            Some(Save::Reject) => return Err(io::Error::other("journal rejected save")),
            Some(Save::LoseReply) | None => {}
        }
        *self.pending.lock().unwrap() = Some(pending.clone());
        if lose_reply {
            return Err(io::Error::other("journal save response lost"));
        }
        Ok(())
    }

    fn clear(&self) -> io::Result<()> {
        *self.pending.lock().unwrap() = None;
        Ok(())
    }
}

#[derive(Default)]
struct History {
    revisions: BTreeMap<u64, Snapshot>,
    spans: BTreeMap<Span, Arc<[u8]>>,
}

impl History {
    fn insert(&mut self, candidate: &Snapshot) -> Snapshot {
        let mut snapshot = candidate.clone();
        let mut offset = 0;
        for entry in snapshot.tree.values_mut() {
            if let Entry::File { blob, .. } = entry {
                *blob = match &*blob {
                    Blob::Chunks { parts, .. } => chunks_blob(
                        parts
                            .iter()
                            .map(|part| self.store_piece(part, candidate.revision, &mut offset))
                            .collect(),
                    )
                    .unwrap(),
                    whole => self.store_piece(whole, candidate.revision, &mut offset),
                };
            }
        }
        self.revisions.insert(snapshot.revision, snapshot.clone());
        snapshot
    }

    fn store_piece(&mut self, blob: &Blob, revision: u64, offset: &mut u64) -> Blob {
        let Blob::Local { data, digest } = blob else {
            return blob.clone();
        };
        let span = Span {
            revision,
            offset: *offset,
            size: data.len() as u64,
            digest: *digest,
        };
        self.spans.insert(span, data.clone());
        *offset += span.size;
        Blob::Stored(span)
    }
}

pub enum Read {
    Block(Gate),
    Reject,
}

#[derive(Default)]
pub struct MemoryStore {
    pub gate: Mutex<Option<Gate>>,
    pub reject_publish: AtomicBool,
    pub lose_publish_reply: AtomicBool,
    pub reject_next_latest: AtomicBool,
    pub next_read: Mutex<Option<Read>>,
    reject_next_revision: AtomicBool,
    history: Mutex<History>,
}

impl MemoryStore {
    pub fn seed_stored_files(&self, names: &[String], parts: usize, data: Vec<u8>) {
        let mut history = self.history.lock().unwrap();
        let mut offset = 0;
        let piece = history.store_piece(&local_blob(data), 1, &mut offset);
        let tree = names
            .iter()
            .map(|name| {
                let blob = chunks_blob(vec![piece.clone(); parts]).unwrap();
                (
                    name.clone(),
                    Entry::File {
                        blob,
                        executable: false,
                    },
                )
            })
            .collect();
        history.insert(&Snapshot {
            revision: 1,
            author: "seed".into(),
            tree,
        });
    }
}

impl Store for MemoryStore {
    fn latest(&self) -> io::Result<Snapshot> {
        if self.reject_next_latest.swap(false, Ordering::SeqCst) {
            return Err(io::Error::other("latest revision unavailable"));
        }
        Ok(self
            .history
            .lock()
            .unwrap()
            .revisions
            .last_key_value()
            .map_or_else(Snapshot::empty, |(_, snapshot)| snapshot.clone()))
    }

    fn revision(&self, revision: u64) -> io::Result<Option<Snapshot>> {
        if self.reject_next_revision.swap(false, Ordering::SeqCst) {
            return Err(io::Error::other("revision unavailable"));
        }
        Ok(self
            .history
            .lock()
            .unwrap()
            .revisions
            .get(&revision)
            .cloned())
    }

    fn publish(&self, candidate: &Snapshot) -> io::Result<Publish> {
        if self.reject_publish.load(Ordering::SeqCst) {
            return Err(io::Error::other("publication unavailable"));
        }
        let gate = self.gate.lock().unwrap().take();
        if let Some(gate) = gate {
            gate.pause();
        }
        let mut history = self.history.lock().unwrap();
        if history.revisions.contains_key(&candidate.revision) {
            return Ok(Publish::Occupied);
        }
        let created = history.insert(candidate);
        if self.lose_publish_reply.swap(false, Ordering::SeqCst) {
            self.reject_next_revision.store(true, Ordering::SeqCst);
            return Err(io::Error::other("publication response lost"));
        }
        Ok(Publish::Created(created))
    }

    fn read(&self, span: Span) -> io::Result<Arc<[u8]>> {
        let next = self.next_read.lock().unwrap().take();
        match next {
            Some(Read::Block(gate)) => gate.pause(),
            Some(Read::Reject) => return Err(io::Error::other("payload unavailable")),
            None => {}
        }
        self.history
            .lock()
            .unwrap()
            .spans
            .get(&span)
            .cloned()
            .ok_or_else(|| io::Error::new(io::ErrorKind::NotFound, "missing span"))
    }
}

#[derive(Clone, Copy)]
pub struct File {
    pub ino: u64,
    pub handle: u64,
}

impl File {
    pub fn create(client: &dyn Client, parent: u64, name: &str) -> Self {
        Self::opened(
            client
                .call(&Request::Create {
                    parent,
                    name: name.into(),
                    executable: false,
                    exclusive: true,
                    access: READ_WRITE,
                })
                .unwrap(),
        )
    }

    pub fn open(client: &dyn Client, ino: u64, access: Access) -> Self {
        Self::opened(client.call(&Request::Open { ino, access }).unwrap())
    }

    fn opened(response: Response) -> Self {
        let Response::Opened { attr, handle } = response else {
            panic!("expected an open handle, got {response:?}");
        };
        Self {
            ino: attr.ino,
            handle,
        }
    }

    pub fn write_request(self, offset: u64, data: &[u8], append: bool, sync: bool) -> Request {
        Request::Write {
            ino: self.ino,
            handle: self.handle,
            offset,
            data: data.to_vec(),
            append,
            sync,
        }
    }

    pub fn write(self, client: &dyn Client, offset: u64, data: &[u8]) {
        assert_eq!(
            client.call(&self.write_request(offset, data, false, false)),
            Ok(Response::Written(data.len() as u32))
        );
    }

    pub fn append(self, client: &dyn Client, data: &[u8]) {
        assert_eq!(
            client.call(&self.write_request(0, data, true, false)),
            Ok(Response::Written(data.len() as u32))
        );
    }

    pub fn read_request(self, size: u32) -> Request {
        self.conditional_read(0, size, None, false)
    }

    pub fn conditional_read(
        self,
        offset: u64,
        size: u32,
        known: Option<u64>,
        delegate: bool,
    ) -> Request {
        Request::Read {
            ino: self.ino,
            handle: self.handle,
            offset,
            size,
            known,
            delegate,
        }
    }

    pub fn read(self, client: &dyn Client, size: u32) -> Vec<u8> {
        self.read_data(client, 0, size).2
    }

    pub fn read_data(self, client: &dyn Client, offset: u64, size: u32) -> (u64, u64, Vec<u8>) {
        let result = client
            .call(&self.conditional_read(offset, size, None, false))
            .unwrap();
        let Response::Data {
            generation,
            file_size,
            bytes: Some(bytes),
            delegated: false,
        } = result
        else {
            panic!("expected file data, got {result:?}");
        };
        (generation, file_size, bytes)
    }

    pub fn attr(self, client: &dyn Client) -> Attr {
        attr(
            client,
            &Request::Attr {
                ino: self.ino,
                handle: Some(self.handle),
            },
        )
    }

    pub fn close(self, client: &dyn Client) {
        assert_eq!(
            client.call(&Request::Close {
                ino: self.ino,
                handle: self.handle,
            }),
            Ok(Response::Done)
        );
    }
}

pub fn attr(client: &dyn Client, request: &Request) -> Attr {
    let response = client.call(request).unwrap();
    let Response::Attr(attr) = response else {
        panic!("expected attributes, got {response:?}");
    };
    attr
}

pub fn lookup(parent: u64, name: &str) -> Request {
    Request::Lookup {
        parent,
        name: name.into(),
    }
}

pub fn rename(parent: u64, name: &str, new_parent: u64, new_name: &str) -> Request {
    Request::Rename {
        parent,
        name: name.into(),
        new_parent,
        new_name: new_name.into(),
        exclusive: false,
    }
}

pub fn unlink(parent: u64, name: &str) -> Request {
    Request::Remove {
        parent,
        name: name.into(),
        directory: false,
    }
}
