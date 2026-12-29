use std::sync::Mutex;

use nessa_storage_project::coordinated::{Attr, Kind};

use super::*;

#[derive(Default)]
struct Recorder {
    calls: Mutex<Vec<Request>>,
    batch: Option<Result<Vec<Result<Response, Fault>>, Fault>>,
}

impl Client for Recorder {
    fn call(&self, request: &Request) -> Result<Response, Fault> {
        self.calls.lock().unwrap().push(request.clone());
        match request {
            Request::Open { ino, .. } => Ok(opened(*ino)),
            Request::Close { .. } | Request::Sync { .. } => Ok(Response::Done),
            _ => unreachable!("{request:?}"),
        }
    }

    fn call_handles(
        &self,
        operations: &[HandleOperation],
    ) -> Result<Vec<Result<Response, Fault>>, Fault> {
        self.calls
            .lock()
            .unwrap()
            .push(Request::HandleBatch(operations.to_vec()));
        if let Some(batch) = &self.batch {
            return batch.clone();
        }
        Ok(operations
            .iter()
            .map(|operation| match *operation {
                HandleOperation::Open { ino } => Ok(opened(ino)),
                HandleOperation::Close { .. } => Ok(Response::Done),
            })
            .collect())
    }
}

fn opened(ino: u64) -> Response {
    Response::Opened {
        attr: Attr {
            ino,
            kind: Kind::File,
            size: 0,
            executable: false,
            linked: true,
            generation: 0,
        },
        handle: ino + 17,
    }
}

fn start(queue: &Queue) -> Runner<'_> {
    let mut state = queue.0.lock().unwrap();
    assert!(!state.running);
    state.running = true;
    Runner {
        queue,
        healthy: true,
    }
}

fn wait_in_queue(queue: &Queue, action: Action) -> mpsc::Receiver<Wake> {
    let Admission::Wait(completion) = queue.admit(action).unwrap() else {
        panic!("expected waiting caller");
    };
    completion
}

fn run(
    queue: &Queue,
    client: &dyn Client,
    completion: mpsc::Receiver<Wake>,
) -> Result<Response, Fault> {
    let Wake::Run(work) = completion.try_recv().unwrap() else {
        panic!("expected work");
    };
    queue.run(client, work)
}

fn reply(completion: mpsc::Receiver<Wake>) -> Result<Response, Fault> {
    let Wake::Reply(result) = completion.try_recv().unwrap() else {
        panic!("expected reply");
    };
    result
}

#[test]
fn spec_reopen_001_queued() {
    let queue = Queue::default();
    let client = Recorder::default();
    let first = HandleOperation::Open { ino: 2 };
    assert_eq!(queue.call(&client, Action::Handle(first)), Ok(opened(2)));
    let runner = start(&queue);
    let close = HandleOperation::Close { ino: 2, handle: 19 };
    let open = HandleOperation::Open { ino: 3 };
    let close_reply = wait_in_queue(&queue, Action::Handle(close));
    let open_reply = wait_in_queue(&queue, Action::Handle(open));

    assert!(matches!(
        close_reply.try_recv(),
        Err(mpsc::TryRecvError::Empty)
    ));
    drop(runner);
    assert_eq!(run(&queue, &client, close_reply), Ok(Response::Done));
    assert_eq!(reply(open_reply), Ok(opened(3)));
    assert_eq!(
        *client.calls.lock().unwrap(),
        [first.request(), Request::HandleBatch(vec![close, open])]
    );
}

#[test]
fn spec_reopen_001_boundary() {
    let queue = Queue::default();
    let client = Recorder::default();
    let runner = start(&queue);
    let operations: Vec<_> = (2..=(MAX_HANDLE_BATCH as u64 + 6))
        .map(|ino| HandleOperation::Open { ino })
        .collect();
    let mut waiters = VecDeque::new();
    for operation in &operations[..MAX_HANDLE_BATCH + 1] {
        waiters.push_back(wait_in_queue(&queue, Action::Handle(*operation)));
    }
    let sync = Request::Sync { ino: 2, handle: 19 };
    let sync_reply = wait_in_queue(&queue, Action::Request(sync.clone()));
    let flush_reply = wait_in_queue(&queue, Action::Flush);
    for operation in &operations[MAX_HANDLE_BATCH + 1..] {
        waiters.push_back(wait_in_queue(&queue, Action::Handle(*operation)));
    }
    drop(runner);

    assert_eq!(
        run(&queue, &client, waiters.pop_front().unwrap()),
        Ok(opened(2))
    );
    for ino in 3..(2 + MAX_HANDLE_BATCH as u64) {
        assert_eq!(reply(waiters.pop_front().unwrap()), Ok(opened(ino)));
    }
    assert_eq!(
        run(&queue, &client, waiters.pop_front().unwrap()),
        Ok(opened(2 + MAX_HANDLE_BATCH as u64))
    );
    assert_eq!(run(&queue, &client, sync_reply), Ok(Response::Done));
    assert_eq!(run(&queue, &client, flush_reply), Ok(Response::Done));
    assert_eq!(
        run(&queue, &client, waiters.pop_front().unwrap()),
        Ok(opened(3 + MAX_HANDLE_BATCH as u64))
    );
    for ino in (4 + MAX_HANDLE_BATCH as u64)..=(6 + MAX_HANDLE_BATCH as u64) {
        assert_eq!(reply(waiters.pop_front().unwrap()), Ok(opened(ino)));
    }
    assert_eq!(
        *client.calls.lock().unwrap(),
        [
            Request::HandleBatch(operations[..MAX_HANDLE_BATCH].to_vec()),
            operations[MAX_HANDLE_BATCH].request(),
            sync,
            Request::HandleBatch(operations[MAX_HANDLE_BATCH + 1..].to_vec()),
        ]
    );
}

#[test]
fn uncertain_batch_wakes_and_fences_waiters() {
    for batch in [
        Err(Fault::Disconnected),
        Ok(vec![Ok(opened(2))]),
        Ok(vec![Ok(opened(2)), Ok(opened(2))]),
        Ok(vec![Ok(opened(2)), Err(Fault::Disconnected)]),
    ] {
        let client = Recorder {
            batch: Some(batch),
            ..Recorder::default()
        };
        let queue = Queue::default();
        let runner = start(&queue);
        let first = wait_in_queue(&queue, Action::Handle(HandleOperation::Open { ino: 2 }));
        let second = wait_in_queue(&queue, Action::Handle(HandleOperation::Open { ino: 3 }));
        let flush = wait_in_queue(&queue, Action::Flush);
        drop(runner);

        assert_eq!(run(&queue, &client, first), Err(Fault::Disconnected));
        assert_eq!(reply(second), Err(Fault::Disconnected));
        assert_eq!(reply(flush), Err(Fault::Disconnected));
        assert_eq!(queue.call(&client, Action::Flush), Err(Fault::Disconnected));
        assert!(queue.fenced());
        assert_eq!(client.calls.lock().unwrap().len(), 1);
    }
}

#[test]
fn batch_item_faults_do_not_fence_other_members() {
    let client = Recorder {
        batch: Some(Ok(vec![Err(Fault::BadHandle), Ok(opened(3))])),
        ..Recorder::default()
    };
    let queue = Queue::default();
    let runner = start(&queue);
    let close = wait_in_queue(
        &queue,
        Action::Handle(HandleOperation::Close { ino: 2, handle: 21 }),
    );
    let open = wait_in_queue(&queue, Action::Handle(HandleOperation::Open { ino: 3 }));
    drop(runner);

    assert_eq!(run(&queue, &client, close), Err(Fault::BadHandle));
    assert_eq!(reply(open), Ok(opened(3)));
    assert_eq!(queue.call(&client, Action::Flush), Ok(Response::Done));
    assert!(!queue.fenced());
}

#[test]
fn spec_reopen_001_panic() {
    use std::panic::{AssertUnwindSafe, catch_unwind};

    struct Panicking;
    impl Client for Panicking {
        fn call(&self, _: &Request) -> Result<Response, Fault> {
            panic!("injected failure");
        }
    }

    let queue = Queue::default();
    let runner = start(&queue);
    let leader = wait_in_queue(&queue, Action::Handle(HandleOperation::Open { ino: 2 }));
    let follower = wait_in_queue(&queue, Action::Handle(HandleOperation::Open { ino: 3 }));
    let flush = wait_in_queue(&queue, Action::Flush);
    drop(runner);

    assert!(catch_unwind(AssertUnwindSafe(|| run(&queue, &Panicking, leader))).is_err());
    assert!(matches!(
        follower.try_recv(),
        Err(mpsc::TryRecvError::Disconnected)
    ));
    assert_eq!(reply(flush), Err(Fault::Disconnected));
    assert_eq!(
        queue.call(&Panicking, Action::Flush),
        Err(Fault::Disconnected)
    );
    assert!(queue.fenced());
}
