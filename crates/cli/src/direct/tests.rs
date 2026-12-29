use std::{cell::RefCell, io::Cursor};

use super::*;
use crate::{Command, parse_command};

type Answer = fn(&mut dyn Output) -> io::Result<()>;

#[derive(Default)]
struct FakeEffects {
    default_socket: Option<PathBuf>,
    calls: RefCell<Vec<(PathBuf, DirectRequest)>>,
    answer: Option<Answer>,
}

impl SocketSelection for FakeEffects {
    fn default_socket(&self) -> Option<PathBuf> {
        self.default_socket.clone()
    }
}

impl Effects for FakeEffects {
    fn request(
        &self,
        socket: &Path,
        request: &DirectRequest,
        output: &mut dyn Output,
    ) -> io::Result<()> {
        self.calls
            .borrow_mut()
            .push((socket.to_owned(), request.clone()));
        self.answer.map_or(Ok(()), |answer| answer(output))
    }
}

struct UnexpectedInput;

impl Read for UnexpectedInput {
    fn read(&mut self, _: &mut [u8]) -> io::Result<usize> {
        panic!("unexpected read from stdin");
    }
}

fn command(
    args: &[&str],
    effects: &FakeEffects,
    stdin: &mut dyn Read,
) -> (ExitCode, Vec<u8>, String) {
    let mut stdout = Vec::new();
    let mut stderr = Vec::new();
    let code = match parse_command(
        ["nessa-storage"].into_iter().chain(args.iter().copied()),
        &mut stdout,
        &mut stderr,
    ) {
        Ok(Command::Direct(command)) => run(command, effects, stdin, &mut stdout, &mut stderr),
        Ok(_) => panic!("expected a direct command"),
        Err(code) => code,
    };
    (code, stdout, String::from_utf8(stderr).unwrap())
}

#[test]
fn spec_direct_006_help() {
    let effects = FakeEffects::default();
    let (code, stdout, stderr) = command(&["--help"], &effects, &mut UnexpectedInput);
    let stdout = String::from_utf8(stdout).unwrap();
    assert_eq!(code, ExitCode::SUCCESS);
    assert!(stderr.is_empty());
    assert!(stdout.contains(r#"export NESSA_SOCKET="$HOME/.nessa-live/project.sock""#));
    assert!(stdout.contains("nessa-storage ls"));
    assert!(stdout.contains("nessa-storage search TODO README.md"));
    assert!(stdout.contains("nessa-storage cat README.md"));

    for (name, example, limits) in [
        (
            "search",
            "search 'fn main' src tests",
            vec![
                format!("1 to {MAX_NEEDLE_BYTES} bytes"),
                format!("Up to {MAX_SEARCH_PATHS} project-relative"),
            ],
        ),
        ("ls", "ls src --json", vec![]),
        ("cat", "cat src/main.rs --offset 16 --length 80", vec![]),
        (
            "put",
            "put notes.txt --create-only < local-notes.txt",
            vec![format!("{MAX_IO} bytes")],
        ),
    ] {
        let (code, stdout, stderr) = command(&[name, "--help"], &effects, &mut UnexpectedInput);
        let stdout = String::from_utf8(stdout).unwrap();
        assert_eq!(code, ExitCode::SUCCESS);
        assert!(stderr.is_empty());
        assert!(stdout.contains(example));
        assert!(stdout.contains("--socket <PATH>"));
        assert!(stdout.contains("NESSA_SOCKET"));
        let prose = stdout.split_whitespace().collect::<Vec<_>>().join(" ");
        for limit in limits {
            assert!(prose.contains(&limit), "{name} help is missing {limit:?}");
        }
    }
    assert!(effects.calls.borrow().is_empty());
}

#[test]
fn spec_direct_006_output() {
    let mut effects = FakeEffects {
        default_socket: Some("env.sock".into()),
        answer: Some(|output| {
            for path in ["a", "with\nnewline"] {
                output.emit(Item::Match(path)).unwrap();
            }
            Ok(())
        }),
        ..FakeEffects::default()
    };
    for (args, expected) in [
        (&["search", "text", "src"][..], &b"a\nwith\nnewline\n"[..]),
        (
            &["search", "text", "src", "--null"][..],
            &b"a\0with\nnewline\0"[..],
        ),
        (
            &["search", "text", "src", "--json"][..],
            &b"{\"path\":\"a\"}\n{\"path\":\"with\\nnewline\"}\n"[..],
        ),
    ] {
        let (code, stdout, stderr) = command(args, &effects, &mut UnexpectedInput);
        assert_eq!(code, ExitCode::SUCCESS);
        assert_eq!(stdout, expected);
        assert!(stderr.is_empty());
    }
    let calls = effects.calls.take();
    assert!(calls.iter().all(|(socket, request)| {
        socket == Path::new("env.sock")
            && request
                == &(DirectRequest::Search {
                    needle: b"text".to_vec(),
                    paths: vec!["src".into()],
                })
    }));
    assert_eq!(calls.len(), 3);

    effects.answer = Some(|output| {
        output
            .emit(Item::Listing {
                path: "src/bin",
                kind: Kind::File,
                size: 42,
                executable: true,
            })
            .unwrap();
        output
            .emit(Item::Listing {
                path: "src/examples",
                kind: Kind::Directory,
                size: 0,
                executable: false,
            })
            .unwrap();
        Ok(())
    });
    let (code, stdout, stderr) = command(
        &["ls", "src", "--json", "--socket", "explicit.sock"],
        &effects,
        &mut UnexpectedInput,
    );
    assert_eq!(code, ExitCode::SUCCESS);
    assert!(stderr.is_empty());
    let records: Vec<serde_json::Value> = std::str::from_utf8(&stdout)
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    assert_eq!(
        records,
        [
            json!({"path": "src/bin", "kind": "file", "size": 42, "executable": true}),
            json!({"path": "src/examples", "kind": "directory", "size": 0, "executable": false}),
        ]
    );
    assert_eq!(
        effects.calls.take(),
        [(
            "explicit.sock".into(),
            DirectRequest::List { path: "src".into() }
        ),]
    );
    let (code, stdout, stderr) = command(&["ls", "."], &effects, &mut UnexpectedInput);
    assert_eq!(code, ExitCode::SUCCESS);
    assert_eq!(stdout, b"src/bin\nsrc/examples\n");
    assert!(stderr.is_empty());
    assert_eq!(
        effects.calls.take(),
        [(
            "env.sock".into(),
            DirectRequest::List {
                path: String::new()
            }
        ),]
    );

    effects.answer = Some(|output| {
        output.emit(Item::Bytes(&[0, 255])).unwrap();
        output.emit(Item::Bytes(&[2, 10])).unwrap();
        Ok(())
    });
    let (code, stdout, stderr) = command(
        &["cat", "example", "--offset", "2", "--length", "4"],
        &effects,
        &mut UnexpectedInput,
    );
    assert_eq!(code, ExitCode::SUCCESS);
    assert!(stderr.is_empty());
    assert_eq!(stdout, [0, 255, 2, 10]);
    assert_eq!(
        effects.calls.take(),
        [(
            "env.sock".into(),
            DirectRequest::Cat {
                path: "example".into(),
                offset: 2,
                length: Some(4)
            }
        ),]
    );
}

#[test]
fn spec_direct_006_input() {
    let effects = FakeEffects {
        default_socket: Some("env.sock".into()),
        ..FakeEffects::default()
    };
    let data = vec![255; MAX_IO];
    let (code, stdout, stderr) = command(
        &["put", "notes", "--create-only"],
        &effects,
        &mut Cursor::new(&data),
    );
    assert_eq!(code, ExitCode::SUCCESS);
    assert!(stdout.is_empty());
    assert!(stderr.is_empty());
    assert_eq!(
        effects.calls.take(),
        [(
            "env.sock".into(),
            DirectRequest::Put {
                path: "notes".into(),
                data,
                create_only: true
            }
        ),]
    );

    let mut input = Cursor::new(vec![0; MAX_IO + 2]);
    let (code, stdout, stderr) = command(&["put", "notes"], &effects, &mut input);
    assert_eq!(code, ExitCode::from(2));
    assert!(stdout.is_empty());
    assert!(stderr.contains("stdin exceeds"));
    assert_eq!(input.position(), MAX_IO as u64 + 1);
    assert!(effects.calls.borrow().is_empty());

    let input = io::Error::other("input failure");
    let (code, stdout, stderr) =
        command(&["put", "notes"], &effects, &mut FailingInput(Some(input)));
    assert_eq!(code, ExitCode::from(2));
    assert!(stdout.is_empty());
    assert!(stderr.contains("reading stdin: input failure"));
    assert!(effects.calls.borrow().is_empty());
}

struct FailingInput(Option<io::Error>);

impl Read for FailingInput {
    fn read(&mut self, _: &mut [u8]) -> io::Result<usize> {
        Err(self.0.take().unwrap())
    }
}

#[test]
fn spec_direct_006_errors() {
    let mut effects = FakeEffects::default();
    for (args, message) in [
        (
            &["put", "../notes"][..],
            "invalid project-relative file path",
        ),
        (&["put", "notes"][..], "NESSA_SOCKET"),
        (
            &["search", "text", "--json", "--null"][..],
            "cannot be used with",
        ),
    ] {
        let (code, stdout, stderr) = command(args, &effects, &mut UnexpectedInput);
        assert_eq!(code, ExitCode::from(2));
        assert!(stdout.is_empty());
        assert!(stderr.contains(message));
    }
    assert!(effects.calls.borrow().is_empty());

    effects.default_socket = Some("env.sock".into());
    let (code, stdout, stderr) =
        command(&["search", "absent", "."], &effects, &mut UnexpectedInput);
    assert_eq!(code, ExitCode::from(1));
    assert!(stdout.is_empty());
    assert!(stderr.is_empty());
    assert_eq!(
        effects.calls.take(),
        [(
            "env.sock".into(),
            DirectRequest::Search {
                needle: b"absent".to_vec(),
                paths: vec![]
            }
        ),]
    );

    effects.answer = Some(|output| {
        output.emit(Item::Match("partial")).unwrap();
        Err(io::Error::new(
            ErrorKind::UnexpectedEof,
            "coordinator disconnected",
        ))
    });
    let (code, stdout, stderr) = command(&["search", "text"], &effects, &mut UnexpectedInput);
    assert_eq!(code, ExitCode::from(2));
    assert_eq!(stdout, b"partial\n");
    assert!(stderr.contains("coordinator disconnected"));

    effects.answer = Some(|_| {
        Err(io::Error::new(
            ErrorKind::UnexpectedEof,
            "publication is uncertain",
        ))
    });
    let (code, stdout, stderr) = command(&["put", "notes"], &effects, &mut Cursor::new(b"bytes"));
    assert_eq!(code, ExitCode::from(2));
    assert!(stdout.is_empty());
    assert!(stderr.contains("publication is uncertain"));
    assert_eq!(effects.calls.borrow().len(), 2);
}
