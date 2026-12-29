use super::{
    Arc, Duration, Gate, Journal, JournalMemory, OpenFlags, Ordering, Project, ROOT, Store,
    StoreMemory, create, io, mpsc, project, read, thread,
};
use crate::{ProjectFinalSyncFailure, ProjectMountSetupFailure, SyncEvent};

const DEADLINE: Duration = Duration::from_secs(3);

fn observe(project: &mut Project) -> mpsc::Receiver<SyncEvent> {
    let (events, observed) = mpsc::channel();
    project.events = Some(Arc::new(move |event| {
        let _ = events.send(event);
    }));
    observed
}

#[test]
fn spec_reconnect_001_outcomes() {
    let store = Arc::new(StoreMemory::default());
    let journal = Arc::new(JournalMemory::default());
    let mut mounted = project(&store, "alice", Arc::clone(&journal));
    let observed = observe(&mut mounted);

    mounted
        .serve(Duration::from_millis(10), |filesystem, attached| {
            attached(None)?;
            assert_eq!(observed.try_recv().unwrap(), SyncEvent::Attached);
            assert_eq!(
                observed.recv_timeout(DEADLINE).unwrap(),
                SyncEvent::Connected
            );

            store.unavailable.store(true, Ordering::Relaxed);
            let (ino, handle) = create(&filesystem, ROOT, "note", b"offline edit");
            filesystem.release(ino, handle)?;
            assert_eq!(
                observed.recv_timeout(DEADLINE).unwrap(),
                SyncEvent::Retrying
            );
            assert_eq!(read(&filesystem, ROOT, "note"), b"offline edit");
            assert!(journal.load()?.is_some());
            assert_eq!(
                observed.recv_timeout(Duration::from_millis(75)),
                Err(mpsc::RecvTimeoutError::Timeout)
            );

            store.unavailable.store(false, Ordering::Relaxed);
            assert_eq!(
                observed.recv_timeout(DEADLINE).unwrap(),
                SyncEvent::Connected
            );
            Ok(())
        })
        .unwrap();
    assert!(observed.try_recv().is_err());
    assert_eq!(store.latest().unwrap().revision, 1);
    assert!(journal.load().unwrap().is_none());
}

#[test]
fn spec_reconnect_003_stop() {
    let (done, finished) = mpsc::channel();
    let worker = thread::spawn(move || {
        let store = Arc::new(StoreMemory::default());
        let mut mounted = project(&store, "alice", Arc::default());
        let observed = observe(&mut mounted);
        let result = mounted.serve(Duration::from_secs(60), |filesystem, attached| {
            attached(None)?;
            let (ino, handle) = create(&filesystem, ROOT, "note", b"final edit");
            filesystem.release(ino, handle)
        });
        done.send((
            result,
            observed.try_iter().collect::<Vec<_>>(),
            store.latest().unwrap().revision,
        ))
        .unwrap();
    });
    let (result, event, revision) = finished.recv_timeout(DEADLINE).unwrap();
    result.unwrap();
    assert_eq!(event, [SyncEvent::Attached, SyncEvent::Connected]);
    assert_eq!(revision, 1);
    worker.join().unwrap();
}

#[test]
fn spec_reconnect_003_journal() {
    let store = Arc::new(StoreMemory::default());
    let journal = Arc::new(JournalMemory::default());
    let mut mounted = project(&store, "alice", Arc::clone(&journal));
    let observed = observe(&mut mounted);
    store.unavailable.store(true, Ordering::Relaxed);

    let error = mounted
        .serve(Duration::from_secs(60), |filesystem, attached| {
            attached(None)?;
            let (ino, handle) = create(&filesystem, ROOT, "note", b"recovered edit");
            filesystem.release(ino, handle)?;
            Err(io::ErrorKind::BrokenPipe.into())
        })
        .unwrap_err();
    let (sync, session) = error
        .downcast::<ProjectFinalSyncFailure>()
        .unwrap()
        .into_parts();
    assert_eq!(observed.try_recv().unwrap(), SyncEvent::Attached);
    assert_eq!(sync.kind(), io::ErrorKind::ConnectionRefused);
    assert_eq!(session.unwrap().kind(), io::ErrorKind::BrokenPipe);
    assert_eq!(
        observed.recv_timeout(DEADLINE).unwrap(),
        SyncEvent::Retrying
    );
    assert!(journal.load().unwrap().is_some());
    drop(mounted);

    store.unavailable.store(false, Ordering::Relaxed);
    let recovered = project(&store, "alice", journal);
    assert_eq!(read(&recovered, ROOT, "note"), b"recovered edit");
    recovered.sync(true).unwrap();
    assert_eq!(store.latest().unwrap().revision, 1);
}

#[test]
fn spec_reconnect_005_conflict() {
    let store = Arc::new(StoreMemory::default());
    let alice = project(&store, "alice", Arc::default());
    let mut bob = project(&store, "bob", Arc::default());
    let observed = observe(&mut bob);
    for (mounted, bytes) in [(&alice, &b"alice"[..]), (&bob, &b"bob"[..])] {
        let (ino, handle) = create(mounted, ROOT, "note", bytes);
        mounted.release(ino, handle).unwrap();
    }
    alice.sync(false).unwrap();
    bob.serve(Duration::from_secs(60), |_, attached| attached(None))
        .unwrap();

    assert_eq!(observed.try_recv().unwrap(), SyncEvent::Attached);
    assert_eq!(
        observed.recv_timeout(DEADLINE).unwrap(),
        SyncEvent::Conflict
    );
    assert_eq!(
        observed.recv_timeout(DEADLINE).unwrap(),
        SyncEvent::Connected
    );
    assert_eq!(read(&bob, ROOT, "note"), b"alice");
    assert_eq!(read(&bob, ROOT, "note.conflict-bob"), b"bob");
}

#[test]
fn spec_reconnect_003_in_flight() {
    let store = Arc::new(StoreMemory::default());
    let mounted = project(&store, "alice", Arc::default());
    let (ino, handle) = create(&mounted, ROOT, "earlier", b"poll edit");
    mounted.release(ino, handle).unwrap();
    let (publishing, finish_publish) = Gate::pause(&store.publishing);
    let (closing, started_closing) = mpsc::channel();
    let (done, finished) = mpsc::channel();
    let worker = thread::spawn(move || {
        let result = mounted.serve(Duration::from_millis(10), |filesystem, attached| {
            attached(None)?;
            publishing.recv_timeout(DEADLINE).unwrap();
            create(&filesystem, ROOT, "later", b"final edit");
            closing.send(()).unwrap();
            Ok(())
        });
        done.send(result).unwrap();
    });

    started_closing.recv_timeout(DEADLINE).unwrap();
    assert!(matches!(
        finished.recv_timeout(Duration::from_millis(75)),
        Err(mpsc::RecvTimeoutError::Timeout)
    ));
    assert_eq!(store.latest().unwrap().revision, 0);
    finish_publish.send(()).unwrap();
    finished.recv_timeout(DEADLINE).unwrap().unwrap();
    worker.join().unwrap();

    let peer = project(&store, "bob", Arc::default());
    assert_eq!(read(&peer, ROOT, "earlier"), b"poll edit");
    assert_eq!(read(&peer, ROOT, "later"), b"final edit");
}

#[test]
fn spec_reconnect_005_stale_handle() {
    let store = Arc::new(StoreMemory::default());
    let mut alice = project(&store, "alice", Arc::default());
    let (ino, handle) = create(&alice, ROOT, "note", b"starting");
    alice.fsync_file(ino, handle).unwrap();
    alice.release(ino, handle).unwrap();

    let writer = alice
        .open(ino, OpenFlags(libc::O_RDWR | libc::O_TRUNC))
        .unwrap();
    let bob = project(&store, "bob", Arc::default());
    let peer = bob.lookup(ROOT, "note".as_ref()).unwrap().ino;
    let peer_writer = bob
        .open(peer, OpenFlags(libc::O_RDWR | libc::O_TRUNC))
        .unwrap();
    bob.write(peer, peer_writer, 0, b"peer edit").unwrap();
    bob.fsync_file(peer, peer_writer).unwrap();
    bob.release(peer, peer_writer).unwrap();

    alice.sync(false).unwrap();
    let (notify, observed) = mpsc::channel();
    let state = Arc::clone(&alice.state);
    alice.events = Some(Arc::new(move |event| {
        assert!(state.try_lock().is_ok());
        notify.send(event).unwrap();
    }));
    alice.write(ino, writer, 0, b"stale edit").unwrap();
    alice.flush(ino, writer).unwrap();
    assert_eq!(observed.try_recv().unwrap(), SyncEvent::Conflict);
    alice.fsync_file(ino, writer).unwrap();
    alice.release(ino, writer).unwrap();
    assert!(observed.try_recv().is_err());
    assert_eq!(read(&alice, ROOT, "note"), b"peer edit");
    assert_eq!(read(&alice, ROOT, "note.conflict-alice"), b"stale edit");
}

#[test]
fn spec_reconnect_008_attached() {
    let store = Arc::new(StoreMemory::default());
    let mut mounted = project(&store, "alice", Arc::default());
    let observed = observe(&mut mounted);
    mounted
        .serve(Duration::from_secs(60), |_, attached| {
            assert!(observed.try_recv().is_err());
            attached(None)?;
            assert_eq!(observed.try_recv().unwrap(), SyncEvent::Attached);
            assert!(observed.try_recv().is_err());
            Ok(())
        })
        .unwrap();
    assert_eq!(observed.try_recv().unwrap(), SyncEvent::Connected);
    assert!(observed.try_recv().is_err());
}

#[test]
fn spec_reconnect_008_unattached() {
    let store = Arc::new(StoreMemory::default());
    let mut mounted = project(&store, "alice", Arc::default());
    let observed = observe(&mut mounted);
    let error = mounted
        .serve(Duration::from_secs(60), |_, _| {
            Err(io::ErrorKind::PermissionDenied.into())
        })
        .unwrap_err();
    assert_eq!(
        error
            .downcast::<ProjectMountSetupFailure>()
            .unwrap()
            .into_inner()
            .kind(),
        io::ErrorKind::PermissionDenied
    );
    assert!(observed.try_recv().is_err());
}
