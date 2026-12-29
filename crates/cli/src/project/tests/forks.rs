use super::*;

const PINNED: &[&str] = &["--fork", "build", "--from", "2"];

fn fork() -> Fork {
    Fork::new(&URI.parse().unwrap(), "build", NonZeroU64::new(2).unwrap()).unwrap()
}

#[test]
fn spec_fork_002_mount() {
    let fixture = Fixture::with_history();
    let selected = fork();
    let (result, stdout) = fixture.run(&[MOUNT_ARGS, PINNED].concat());

    result.unwrap();
    assert!(stdout.is_empty());
    assert_eq!(
        *fixture.journal_attempts.borrow(),
        [(
            selected.location().clone(),
            "alice".into(),
            "/mount".into(),
            JOURNAL.into()
        )],
    );
    assert_eq!(
        *fixture.store.requests.lock().unwrap(),
        [
            Request::OpenFork(selected),
            Request::Latest,
            Request::Claim(None)
        ],
    );
    assert_eq!(
        *fixture.mount_attempts.borrow(),
        [(
            "/mount".into(),
            2,
            MountOptions {
                poll: Duration::from_millis(100),
                sync_events: false,
                backend: ProjectMountBackend::Default,
            },
        )],
    );

    let fixture = Fixture::with_history();
    let fork = fork();
    let (result, stdout) = fixture.run(&[SERVE_ARGS, PINNED].concat());
    result.unwrap();
    assert!(stdout.is_empty());
    assert_eq!(
        *fixture.store.requests.lock().unwrap(),
        [
            Request::OpenCoordinatorJournal(fork.location().clone(), JOURNAL.into(), SOCKET.into()),
            Request::OpenFork(fork),
            Request::Latest,
            Request::Wait(MAX_SERVER_WINDOW),
            Request::Bind(SOCKET.into()),
            Request::Claim(Some(OWNER_ID)),
            Request::Serve(SOCKET.into()),
            Request::DropListener(SOCKET.into()),
        ],
    );
}

#[test]
fn spec_fork_002_refusal() {
    for args in [MOUNT_ARGS, SERVE_ARGS] {
        let fixture = Fixture {
            missing_fork_base: true,
            refuse_recovery: true,
            ..Fixture::with_history()
        };
        let (result, stdout) = fixture.run(&[args, PINNED].concat());
        assert_eq!(result.unwrap_err().kind(), ErrorKind::NotFound);
        assert!(stdout.is_empty());
        let fork = fork();
        let mut expected = Vec::new();
        if args == SERVE_ARGS {
            expected.push(Request::OpenCoordinatorJournal(
                fork.location().clone(),
                JOURNAL.into(),
                SOCKET.into(),
            ));
        }
        expected.push(Request::OpenFork(fork));
        assert_eq!(*fixture.store.requests.lock().unwrap(), expected);
        assert!(fixture.mount_attempts.borrow().is_empty());
    }
}

#[test]
fn project_fork_requires_both_arguments_and_validates_the_selector_before_effects() {
    let fixture = Fixture::default();
    for args in [
        MOUNT_ARGS,
        SERVE_ARGS,
        &["cat", URI, PATH],
        &["log", URI],
        &["snapshot", URI, "/mount", "--revision", "1"],
    ] {
        for flags in [["--fork", "build"], ["--from", "2"]] {
            assert!(parse(&[args, &flags].concat()).is_err());
        }
        assert!(parse(&[args, &["--fork", "build", "--from", "0"]].concat()).is_err());
        for flags in [
            ["--fork", "build/stage", "--from", "2"],
            ["--fork", "build", "--from", "18446744073709551615"],
        ] {
            let (result, stdout) = fixture.run(&[args, &flags].concat());
            assert_eq!(result.unwrap_err().kind(), ErrorKind::InvalidInput);
            assert!(stdout.is_empty());
        }
    }
    fixture.assert_no_effects();
}

#[test]
fn project_fork_readers_open_the_selected_fork() {
    for (args, expected_requests, expected_stdout) in [
        (
            &["cat", URI, PATH, "--revision", "1"][..],
            vec![Request::Revision(1), Request::Read(file_span())],
            DATA.as_slice(),
        ),
        (
            &["log", URI, "--limit", "1"],
            vec![Request::Latest],
            b"[{\"author\":\"bob\",\"revision\":2}]\n",
        ),
        (
            &["snapshot", URI, "/mount", "--revision", "2"],
            vec![
                Request::Revision(2),
                Request::MountSnapshot("/mount".into(), 2),
            ],
            b"",
        ),
    ] {
        let fixture = Fixture::with_history();
        let (result, stdout) = fixture.run(&[args, PINNED].concat());
        result.unwrap();
        assert_eq!(stdout, expected_stdout);
        assert_eq!(
            *fixture.store.requests.lock().unwrap(),
            [[Request::OpenFork(fork())].as_slice(), &expected_requests].concat(),
        );
    }
}

#[test]
fn project_fork_help_shows_both_required_flags_in_examples() {
    for command in ["mount", "serve", "cat", "log", "snapshot"] {
        let error = parse(&[command, "--help"]).err().expect("help requested");
        assert_eq!(error.kind(), clap::error::ErrorKind::DisplayHelp);
        assert!(error.to_string().contains("--fork build --from 42"));
    }
}
