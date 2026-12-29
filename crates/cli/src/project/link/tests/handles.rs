use nessa_storage_project::coordinated::HandleOperation;

use super::*;

const OPERATIONS: [HandleOperation; 3] = [
    HandleOperation::Open { ino: 2 },
    HandleOperation::Close { ino: 3, handle: 7 },
    HandleOperation::Open { ino: 4 },
];

fn opened(ino: u64, handle: u64, generation: u64) -> Response {
    Response::Opened {
        attr: Attr {
            ino,
            kind: Kind::File,
            size: 8,
            executable: false,
            linked: true,
            generation,
        },
        handle,
    }
}

fn browsed(reply: Response) -> Response {
    Response::Browsed {
        window: BrowseWindow::Short,
        epoch: 7,
        delegated: true,
        reply: Box::new(reply),
    }
}

fn expect_batch(server: &UnixStream, sequence: u64, with_grant: bool) {
    let body = frame::read_frame(server, test_deadline()).unwrap();
    let request = Request::HandleBatch(OPERATIONS.to_vec());
    let expected = if with_grant {
        Request::Browse(BrowseWindow::Short, Box::new(request))
    } else {
        request
    };
    assert_eq!(codec::decode_request(&body).unwrap(), (sequence, expected));
}

#[test]
fn spec_reopen_003_roundtrip() {
    let (client, server) = UnixStream::pair().unwrap();
    let remote = Remote::from_stream(
        client,
        NO_HEARTBEAT,
        TEST_TIMEOUT,
        TEST_TIMEOUT,
        Some(Arc::new(FakeClock::default())),
    )
    .unwrap();
    let replies = vec![
        Ok(opened(2, 8, 3)),
        Err(Fault::BadHandle),
        Ok(opened(4, 9, 7)),
    ];
    thread::scope(|scope| {
        scope.spawn(|| {
            expect_batch(&server, 1, true);
            send_result(&server, 1, Ok(browsed(Response::Handles(replies.clone()))));
            let body = frame::read_frame(&server, test_deadline()).unwrap();
            assert_eq!(codec::decode_request(&body).unwrap(), (2, Request::Stat));
            send_result(
                &server,
                2,
                Ok(Response::Stat {
                    entries: 3,
                    capacity: 9,
                }),
            );
        });
        assert_eq!(remote.call_handles(&OPERATIONS), Ok(replies.clone()));
        assert_eq!(
            remote.call(&Request::Stat),
            Ok(Response::Stat {
                entries: 3,
                capacity: 9
            })
        );
    });
}

#[test]
fn spec_reopen_003_invalid() {
    for invalid in [
        vec![Ok(opened(2, 8, 3)), Ok(Response::Done)],
        vec![Ok(opened(4, 9, 7)), Ok(Response::Done), Ok(opened(2, 8, 3))],
        vec![Ok(opened(2, 8, 3)), Ok(Response::Done), Ok(opened(4, 9, 8))],
        vec![Ok(opened(2, 8, 3)), Ok(Response::Done), Ok(opened(4, 8, 7))],
        vec![
            Ok(opened(2, 8, 3)),
            Ok(opened(3, 7, 7)),
            Ok(opened(4, 9, 7)),
        ],
    ] {
        let (client, server) = UnixStream::pair().unwrap();
        let remote = Remote::from_stream(
            client,
            NO_HEARTBEAT,
            TEST_TIMEOUT,
            TEST_TIMEOUT,
            Some(Arc::new(FakeClock::default())),
        )
        .unwrap();
        thread::scope(|scope| {
            scope.spawn(|| {
                expect_batch(&server, 1, true);
                send_result(&server, 1, Ok(browsed(Response::Handles(invalid))));
                assert_closed(&server);
            });
            assert_eq!(remote.call_handles(&OPERATIONS), Err(Fault::Disconnected));
            assert_eq!(remote.call(&Request::Stat), Err(Fault::Disconnected));
        });
    }
}

#[test]
fn spec_reopen_003_lost() {
    let (client, server) = UnixStream::pair().unwrap();
    let remote =
        Remote::from_stream(client, NO_HEARTBEAT, TEST_TIMEOUT, TEST_TIMEOUT, None).unwrap();
    thread::scope(|scope| {
        scope.spawn(|| {
            expect_batch(&server, 1, false);
            server.shutdown(Shutdown::Write).unwrap();
            assert_closed(&server);
        });
        assert_eq!(remote.call_handles(&OPERATIONS), Err(Fault::Disconnected));
        assert_eq!(remote.call_handles(&OPERATIONS), Err(Fault::Disconnected));
    });
}

#[test]
fn outer_handle_batch_fault_fences_the_connection() {
    for clock in [
        None,
        Some(Arc::new(FakeClock::default()) as Arc<dyn LeaseClock>),
    ] {
        let with_grant = clock.is_some();
        let (client, server) = UnixStream::pair().unwrap();
        let remote =
            Remote::from_stream(client, NO_HEARTBEAT, TEST_TIMEOUT, TEST_TIMEOUT, clock).unwrap();
        thread::scope(|scope| {
            scope.spawn(|| {
                expect_batch(&server, 1, with_grant);
                send_result(&server, 1, Err(Fault::Invalid));
                assert_closed(&server);
            });
            assert_eq!(remote.call_handles(&OPERATIONS), Err(Fault::Disconnected));
            assert_eq!(remote.call(&Request::Stat), Err(Fault::Disconnected));
        });
    }
}

#[test]
fn unsent_invalid_handle_batch_preserves_the_connection_and_sequence() {
    let (client, server) = UnixStream::pair().unwrap();
    let remote =
        Remote::from_stream(client, NO_HEARTBEAT, TEST_TIMEOUT, TEST_TIMEOUT, None).unwrap();
    let malformed = [
        HandleOperation::Open { ino: 0 },
        HandleOperation::Close { ino: 3, handle: 7 },
    ];
    thread::scope(|scope| {
        scope.spawn(|| {
            receive_stat(&server);
            send_result(&server, 1, Err(Fault::Denied));
        });
        assert_eq!(remote.call_handles(&malformed), Err(Fault::Invalid));
        assert_eq!(remote.call(&Request::Stat), Err(Fault::Denied));
    });
}
