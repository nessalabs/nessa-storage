use std::{sync::Barrier, thread};

use aws_smithy_runtime_api::client::result::ConnectorError;
use nessa_storage_project::digest;

use super::{
    Arc, ETAG, ErrorKind, HttpConnector, HttpConnectorFuture, HttpRequest, HttpResponse, Mutex,
    S3Project, SdkBody, SharedHttpConnector, Store, TEST_TIMEOUT, io, response, transport,
};

use crate::ProjectCacheBudget;

#[derive(Debug, Default)]
struct ClaimState {
    stored: Option<Vec<u8>>,
    lose_put_reply: bool,
    next_get: Option<HttpResponse>,
}

#[derive(Debug)]
struct ClaimConnector(Arc<Mutex<ClaimState>>);

impl HttpConnector for ClaimConnector {
    fn call(&self, request: HttpRequest) -> HttpConnectorFuture {
        let uri = request.uri();
        assert!(
            uri.split('?')
                .next()
                .unwrap()
                .ends_with("/test-key/.nessa/write-claim")
        );
        let mut state = self.0.lock().unwrap();
        let reply = match request.method() {
            "PUT" => {
                assert_eq!(request.headers().get("if-none-match"), Some("*"));
                let bytes = request.body().bytes().unwrap();
                assert_eq!(bytes.len(), 33);
                if state.stored.is_some() {
                    response(412, [], SdkBody::empty())
                } else {
                    state.stored = Some(bytes.to_vec());
                    if state.lose_put_reply {
                        let error =
                            io::Error::new(ErrorKind::ConnectionReset, "fixture lost reply");
                        return HttpConnectorFuture::ready(Err(ConnectorError::io(error.into())));
                    }
                    response(200, [("etag", ETAG)], SdkBody::empty())
                }
            }
            "GET" => {
                assert!(request.headers().get("range").is_none());
                state.next_get.take().unwrap_or_else(|| {
                    let stored = state.stored.clone().expect("claim wrote before GET");
                    let length = stored.len().to_string();
                    let mut reply = response(200, [], SdkBody::from(stored));
                    reply.headers_mut().insert("content-length", length);
                    reply
                })
            }
            method => panic!("unexpected claim operation {method}"),
        };
        HttpConnectorFuture::ready(Ok(reply))
    }
}

fn project(state: &Arc<Mutex<ClaimState>>) -> S3Project {
    let location = "s3://test-bucket/test-key".parse().unwrap();
    let connector = SharedHttpConnector::new(ClaimConnector(state.clone()));
    S3Project::with_transport(
        &location,
        transport(connector, TEST_TIMEOUT),
        ProjectCacheBudget::default(),
    )
}

#[test]
fn spec_coord_006_competing() {
    let state = Arc::new(Mutex::new(ClaimState::default()));
    let first = project(&state);
    let second = project(&state);
    let owners = [Some([11; 32]), Some([29; 32])];
    let ready = Barrier::new(2);
    let results = thread::scope(|scope| {
        let a = scope.spawn(|| {
            ready.wait();
            first.claim(owners[0])
        });
        let b = scope.spawn(|| {
            ready.wait();
            second.claim(owners[1])
        });
        (a.join().unwrap(), b.join().unwrap())
    });
    let winner = match results {
        (Ok(()), Err(error)) if error.kind() == ErrorKind::AlreadyExists => 0,
        (Err(error), Ok(())) if error.kind() == ErrorKind::AlreadyExists => 1,
        unexpected => panic!("expected one claim winner, got {unexpected:?}"),
    };
    assert!(project(&state).claim(owners[winner]).is_ok());
    assert_eq!(
        project(&state)
            .claim(owners[1 - winner])
            .unwrap_err()
            .kind(),
        ErrorKind::AlreadyExists
    );
}

#[test]
fn spec_coord_006_mixed() {
    let coordinator = Some([0; 32]);
    for (winner, loser) in [(None, coordinator), (coordinator, None)] {
        let state = Arc::new(Mutex::new(ClaimState::default()));
        let admitted = project(&state);
        admitted.claim(winner).unwrap();
        assert_eq!(
            admitted.claim(loser).unwrap_err().kind(),
            ErrorKind::AlreadyExists
        );
        assert_eq!(
            project(&state).claim(loser).unwrap_err().kind(),
            ErrorKind::AlreadyExists
        );
        project(&state).claim(winner).unwrap();
    }
}

#[test]
fn project_refuses_published_digest_as_owner_identity() {
    let state = Arc::new(Mutex::new(ClaimState::default()));
    let owner_id = [19; 32];
    project(&state).claim(Some(owner_id)).unwrap();
    let published: [u8; 32] = state.lock().unwrap().stored.as_ref().unwrap()[1..]
        .try_into()
        .unwrap();
    assert_eq!(published, digest(&owner_id));
    assert_eq!(
        project(&state).claim(Some(published)).unwrap_err().kind(),
        ErrorKind::AlreadyExists
    );
    project(&state).claim(Some(owner_id)).unwrap();
}

#[test]
fn project_recovers_lost_claim_creation_reply() {
    let state = Arc::new(Mutex::new(ClaimState {
        lose_put_reply: true,
        ..ClaimState::default()
    }));
    let owner = Some([17; 32]);
    project(&state).claim(owner).unwrap();
    project(&state).claim(owner).unwrap();
    assert_eq!(
        project(&state).claim(None).unwrap_err().kind(),
        ErrorKind::AlreadyExists
    );
}

#[test]
fn project_refuses_missing_or_malformed_claim_evidence() {
    let short = response(200, [("content-length", "33")], SdkBody::from(vec![0; 32]));
    let trailing = response(200, [("content-length", "33")], SdkBody::from(vec![0; 34]));
    let oversized = response(
        200,
        [("content-length", "65536")],
        SdkBody::from(vec![0; 33]),
    );
    let unknown = response(200, [("content-length", "33")], SdkBody::from(vec![2; 33]));
    let partial = response(206, [("content-length", "33")], SdkBody::from(vec![0; 33]));
    let absent = response(404, [], SdkBody::empty());
    for reply in [short, trailing, oversized, unknown, partial, absent] {
        let state = Arc::new(Mutex::new(ClaimState {
            stored: Some(vec![0; 33]),
            next_get: Some(reply),
            ..ClaimState::default()
        }));
        assert!(project(&state).claim(None).is_err());
        assert!(state.lock().unwrap().next_get.is_none());
    }
}
