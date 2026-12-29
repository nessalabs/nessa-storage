use std::{
    collections::VecDeque,
    sync::{Mutex, mpsc},
};

use nessa_storage_project::coordinated::{
    Client, Fault, HandleOperation, MAX_HANDLE_BATCH, Request, Response,
};

#[derive(Default)]
pub(super) struct Queue(Mutex<State>);

#[derive(Default)]
struct State {
    pending: VecDeque<Pending>,
    running: bool,
    fenced: bool,
}

pub(super) enum Action {
    Request(Request),
    Handle(HandleOperation),
    Flush,
}

struct Pending {
    action: Action,
    waiter: mpsc::Sender<Wake>,
}

enum Admission {
    Run(Work),
    Wait(mpsc::Receiver<Wake>),
}

enum Wake {
    Run(Work),
    Reply(Result<Response, Fault>),
}

enum Work {
    Single(Action),
    Handles(HandleOperation, Vec<(HandleOperation, mpsc::Sender<Wake>)>),
}

struct Runner<'a> {
    queue: &'a Queue,
    healthy: bool,
}

impl Queue {
    pub(super) fn call(&self, client: &dyn Client, action: Action) -> Result<Response, Fault> {
        let work = match self.admit(action)? {
            Admission::Run(work) => work,
            Admission::Wait(completion) => {
                match completion.recv().map_err(|_| Fault::Disconnected)? {
                    Wake::Run(work) => work,
                    Wake::Reply(result) => return result,
                }
            }
        };
        self.run(client, work)
    }

    fn admit(&self, action: Action) -> Result<Admission, Fault> {
        let mut state = self.0.lock().unwrap();
        if state.fenced {
            return Err(Fault::Disconnected);
        }
        if state.running {
            let (waiter, completion) = mpsc::channel();
            state.pending.push_back(Pending { action, waiter });
            return Ok(Admission::Wait(completion));
        }
        state.running = true;
        Ok(Admission::Run(Work::Single(action)))
    }

    fn run(&self, client: &dyn Client, work: Work) -> Result<Response, Fault> {
        let mut runner = Runner {
            queue: self,
            healthy: false,
        };
        let result = work.execute(client);
        runner.healthy = result != Err(Fault::Disconnected);
        result
    }

    pub(super) fn fenced(&self) -> bool {
        self.0.lock().unwrap().fenced
    }
}

impl State {
    fn next(&mut self) -> Option<(mpsc::Sender<Wake>, Work)> {
        let Pending { action, waiter } = self.pending.pop_front()?;
        let work = match action {
            Action::Handle(first) => {
                let mut followers = Vec::new();
                while followers.len() < MAX_HANDLE_BATCH - 1 {
                    let Some(Pending {
                        action: Action::Handle(operation),
                        waiter,
                    }) = self
                        .pending
                        .pop_front_if(|pending| matches!(pending.action, Action::Handle(_)))
                    else {
                        break;
                    };
                    followers.push((operation, waiter));
                }
                if followers.is_empty() {
                    Work::Single(Action::Handle(first))
                } else {
                    Work::Handles(first, followers)
                }
            }
            action => Work::Single(action),
        };
        Some((waiter, work))
    }
}

impl Work {
    fn execute(self, client: &dyn Client) -> Result<Response, Fault> {
        match self {
            Self::Single(Action::Request(request)) => call(client, request),
            Self::Single(Action::Handle(operation)) => call(client, operation.request()),
            Self::Single(Action::Flush) => Ok(Response::Done),
            Self::Handles(first, followers) => {
                let operations: Vec<_> = std::iter::once(first)
                    .chain(followers.iter().map(|(operation, _)| *operation))
                    .collect();
                match validated_handles(client, operations) {
                    Ok(replies) => {
                        let mut replies = replies.into_iter();
                        let first = replies.next().expect("validated handle batch");
                        for ((_, waiter), result) in followers.into_iter().zip(replies) {
                            let _ = waiter.send(Wake::Reply(result));
                        }
                        first
                    }
                    Err(fault) => {
                        for (_, waiter) in followers {
                            let _ = waiter.send(Wake::Reply(Err(fault)));
                        }
                        Err(fault)
                    }
                }
            }
        }
    }
}

fn call(client: &dyn Client, request: Request) -> Result<Response, Fault> {
    let reply = client.call(&request)?;
    request
        .accepts(&reply)
        .then_some(reply)
        .ok_or(Fault::Disconnected)
}

fn validated_handles(
    client: &dyn Client,
    operations: Vec<HandleOperation>,
) -> Result<Vec<Result<Response, Fault>>, Fault> {
    let replies = client.call_handles(&operations)?;
    let request = Request::HandleBatch(operations);
    let response = Response::Handles(replies);
    if !request.accepts(&response) {
        return Err(Fault::Disconnected);
    }
    let Response::Handles(replies) = response else {
        unreachable!();
    };
    Ok(replies)
}

impl Drop for Runner<'_> {
    fn drop(&mut self) {
        let mut state = self.queue.0.lock().unwrap();
        if self.healthy {
            let Some((waiter, work)) = state.next() else {
                state.running = false;
                return;
            };
            if waiter.send(Wake::Run(work)).is_ok() {
                return;
            }
        }
        state.fenced = true;
        state.running = false;
        for Pending { waiter, .. } in state.pending.drain(..) {
            let _ = waiter.send(Wake::Reply(Err(Fault::Disconnected)));
        }
    }
}

#[cfg(test)]
mod tests;
