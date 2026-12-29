use super::*;

const ROOT: &str = "s3://bucket/base";
const STATE: &str = "/private/tenant-project";
const SOCKET: &str = "/private/tenant-project/project.sock";
const JOURNAL: &str = "/private/tenant-project/project.pending";

fn args<'a>(tenant: &'a str, project: &'a str, root: &'a str, state: &'a str) -> [&'a str; 11] {
    [
        "serve-tenant",
        "--root",
        root,
        "--tenant",
        tenant,
        "--project",
        project,
        "--state-dir",
        state,
        "--agent",
        "alice",
    ]
}

#[test]
fn spec_scope_001_separation() {
    for (tenant, project) in [
        ("tenant-a", "work"),
        ("tenant-b", "work"),
        ("tenant-a", "other"),
    ] {
        let fixture = Fixture::default();
        let (result, stdout) = fixture.run(&args(tenant, project, ROOT, STATE));
        result.unwrap();
        assert!(stdout.is_empty());
        let location: ObjectLocation = format!("{ROOT}/tenants/{tenant}/projects/{project}")
            .parse()
            .unwrap();
        assert_eq!(
            fixture.store_locations.borrow().as_slice(),
            std::slice::from_ref(&location)
        );
        assert_eq!(
            *fixture.store.requests.lock().unwrap(),
            [
                Request::ValidateScopeSocket(SOCKET.into()),
                Request::OpenCoordinatorJournal(location, JOURNAL.into(), SOCKET.into()),
                Request::Latest,
                Request::Wait(MAX_SERVER_WINDOW),
                Request::Bind(SOCKET.into()),
                Request::Claim(Some(OWNER_ID)),
                Request::ServeScoped(
                    SOCKET.into(),
                    tenant.into(),
                    project.into(),
                    None,
                    None,
                    false
                ),
                Request::DropListener(SOCKET.into()),
            ]
        );
    }
}

#[test]
fn spec_scope_001_invalid() {
    let fixture = Fixture::default();
    for invalid in [
        "",
        ".",
        "..",
        "a/b",
        "a\\b",
        "a%2fb",
        "a b",
        "Tenant",
        "é",
        &"a".repeat(65),
    ] {
        for args in [
            args(invalid, "work", ROOT, STATE),
            args("tenant", invalid, ROOT, STATE),
        ] {
            let (result, stdout) = fixture.run(&args);
            assert_eq!(result.unwrap_err().kind(), ErrorKind::InvalidInput);
            assert!(stdout.is_empty());
        }
    }
    for root in [
        "file:///base",
        "s3://bucket/base/",
        "s3://bucket/a/../base",
        "s3://bucket/.nessa/base",
        &format!("s3://bucket/{}", "r".repeat(990)),
    ] {
        let (result, stdout) = fixture.run(&args("tenant", "work", root, STATE));
        assert_eq!(result.unwrap_err().kind(), ErrorKind::InvalidInput);
        assert!(stdout.is_empty());
    }
    for state in ["relative", "/private/../state"] {
        let (result, stdout) = fixture.run(&args("tenant", "work", ROOT, state));
        assert_eq!(result.unwrap_err().kind(), ErrorKind::InvalidInput);
        assert!(stdout.is_empty());
    }
    let args = args("tenant", "work", ROOT, STATE);
    assert!(parse(&[args.as_slice(), &["--fork", "build"]].concat()).is_err());
    assert!(parse(&[args.as_slice(), &["--from", "2"]].concat()).is_err());
    let (result, stdout) =
        fixture.run(&[args.as_slice(), &["--fork", "../build", "--from", "2"]].concat());
    assert_eq!(result.unwrap_err().kind(), ErrorKind::InvalidInput);
    assert!(stdout.is_empty());
    fixture.assert_no_effects();
}

#[test]
fn spec_scope_001_fork() {
    let fixture = Fixture::with_history();
    let args = args("tenant", "work", ROOT, STATE);
    let (result, stdout) =
        fixture.run(&[args.as_slice(), &["--fork", "build", "--from", "2"]].concat());
    result.unwrap();
    assert!(stdout.is_empty());
    let parent = "s3://bucket/base/tenants/tenant/projects/work"
        .parse()
        .unwrap();
    let fork = Fork::new(&parent, "build", NonZeroU64::new(2).unwrap()).unwrap();
    assert_eq!(
        fork.location().key(),
        "base/tenants/tenant/projects/work/.nessa/forks/2/build"
    );
    assert_eq!(
        *fixture.store.requests.lock().unwrap(),
        [
            Request::ValidateScopeSocket(SOCKET.into()),
            Request::OpenCoordinatorJournal(fork.location().clone(), JOURNAL.into(), SOCKET.into()),
            Request::OpenFork(fork),
            Request::Latest,
            Request::Wait(MAX_SERVER_WINDOW),
            Request::Bind(SOCKET.into()),
            Request::Claim(Some(OWNER_ID)),
            Request::ServeScoped(
                SOCKET.into(),
                "tenant".into(),
                "work".into(),
                Some("build".into()),
                Some(2),
                false,
            ),
            Request::DropListener(SOCKET.into()),
        ]
    );
}

#[test]
fn scoped_mount_trace_flag_reaches_the_listener() {
    let fixture = Fixture::default();
    let args = args("tenant", "work", ROOT, STATE);
    let (result, stdout) = fixture.run(&[args.as_slice(), &["--trace-mount-reads"]].concat());
    result.unwrap();
    assert!(stdout.is_empty());
    assert!(
        fixture
            .store
            .requests
            .lock()
            .unwrap()
            .contains(&Request::ServeScoped(
                SOCKET.into(),
                "tenant".into(),
                "work".into(),
                None,
                None,
                true,
            ))
    );
}
