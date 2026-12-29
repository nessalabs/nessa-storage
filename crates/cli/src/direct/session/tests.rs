use std::{
    cell::{Cell, RefCell},
    io::{Cursor, ErrorKind},
    path::PathBuf,
};

use nessa_storage_project::coordinated::{Fault, Kind, direct::Item};
use serde_json::{Value, json};

use crate::{Command, parse_command};

use super::*;

#[derive(Default)]
struct FakeEffects {
    sockets: RefCell<Vec<PathBuf>>,
    calls: RefCell<Vec<DirectRequest>>,
    closed: Cell<usize>,
    refuse: bool,
    fail_put: bool,
    interrupt_cat: bool,
}

impl SocketSelection for FakeEffects {
    fn default_socket(&self) -> Option<PathBuf> {
        Some(PathBuf::from("default.sock"))
    }
}

impl SessionEffects for FakeEffects {
    fn open_session(&self, socket: &Path) -> io::Result<Box<dyn Session + '_>> {
        self.sockets.borrow_mut().push(socket.into());
        if self.refuse {
            return Err(io::Error::new(
                ErrorKind::ConnectionRefused,
                "coordinator refused",
            ));
        }
        Ok(Box::new(FakeSession(self)))
    }
}

struct FakeSession<'a>(&'a FakeEffects);

impl Drop for FakeSession<'_> {
    fn drop(&mut self) {
        self.0.closed.set(self.0.closed.get() + 1);
    }
}

impl Session for FakeSession<'_> {
    fn request(&mut self, request: &DirectRequest, output: &mut dyn Output) -> io::Result<()> {
        self.0.calls.borrow_mut().push(request.clone());
        let emit = |output: &mut dyn Output, item| {
            output.emit(item).map_err(|fault| {
                assert_eq!(fault, Fault::Io);
                io::Error::other("substitute failed to write")
            })
        };
        match request {
            DirectRequest::Search { needle, .. } if needle == b"hit" => {
                emit(output, Item::Match("src/with\nnewline"))?;
            }
            DirectRequest::List { .. } => {
                emit(
                    output,
                    Item::Listing {
                        path: "src/example",
                        kind: Kind::File,
                        size: 4,
                        executable: true,
                    },
                )?;
            }
            DirectRequest::Cat { .. } => {
                emit(output, Item::Bytes(&[0, 255]))?;
                if self.0.interrupt_cat {
                    return Err(io::Error::new(
                        ErrorKind::UnexpectedEof,
                        "connection ended before completion",
                    ));
                }
                emit(output, Item::Bytes(&[13, 10]))?;
            }
            DirectRequest::Put { .. } if self.0.fail_put => {
                return Err(io::Error::new(
                    ErrorKind::UnexpectedEof,
                    "publication is uncertain",
                ));
            }
            _ => {}
        }
        Ok(())
    }
}

#[derive(Default)]
struct Records {
    bytes: Vec<u8>,
    flushed: Vec<usize>,
}

impl Write for Records {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        self.bytes.write(bytes)
    }

    fn flush(&mut self) -> io::Result<()> {
        self.flushed.push(self.bytes.len());
        Ok(())
    }
}

impl Records {
    fn lines(&self) -> Vec<Value> {
        std::str::from_utf8(&self.bytes)
            .unwrap()
            .lines()
            .map(|line| serde_json::from_str(line).unwrap())
            .collect()
    }
}

fn run(
    args: &[&str],
    effects: &FakeEffects,
    stdin: &mut dyn Read,
    stdout: &mut dyn Write,
) -> (ExitCode, String) {
    let mut stderr = Vec::new();
    let code = match parse_command(
        ["nessa-storage"].into_iter().chain(args.iter().copied()),
        stdout,
        &mut stderr,
    ) {
        Ok(Command::Session(session)) => session.run(effects, stdin, stdout, &mut stderr),
        Ok(_) => panic!("expected the session command"),
        Err(code) => code,
    };
    (code, String::from_utf8(stderr).unwrap())
}

struct UnexpectedInput;

impl Read for UnexpectedInput {
    fn read(&mut self, _: &mut [u8]) -> io::Result<usize> {
        panic!("help read stdin");
    }
}

#[test]
fn spec_agent_002_help() {
    let effects = FakeEffects::default();
    for args in [&["--help"][..], &["session", "--help"]] {
        let mut stdout = Records::default();
        let (code, diagnostic) = run(args, &effects, &mut UnexpectedInput, &mut stdout);
        assert_eq!(code, ExitCode::SUCCESS);
        assert!(diagnostic.is_empty());
        let help = std::str::from_utf8(&stdout.bytes).unwrap();
        assert!(help.contains("session"));
        if args[0] == "session" {
            assert!(help.contains("NESSA_SOCKET"));
            assert!(help.contains(&MAX_LINE_BYTES.to_string()));
            assert!(help.contains(r#"{"op":"search","text":"TODO","paths":["src"]}"#));
            assert!(help.contains(r#"{"done":false}"#));
            assert!(help.contains(&format!(
                "after {} seconds",
                crate::project::link::DirectSession::IDLE_TIMEOUT.as_secs(),
            )));
            assert!(help.contains("never retried automatically"));
        }
    }
    assert!(effects.sockets.borrow().is_empty());
}

#[test]
fn spec_agent_002_roundtrip() {
    let effects = FakeEffects::default();
    let mut stdout = Records::default();
    let commands = r#"{"op":"put","path":"src/example","hex":"00fF0d0a","create_only":true}
{"op":"ls","path":"."}
{"op":"search","text":"hit","paths":["src"]}
{"op":"search","text":"absent","paths":["."]}
{"op":"put","path":"notes","text":"élan"}
{"op":"cat","path":"src/example","length":4}"#;
    let (code, diagnostic) = run(
        &["session", "--socket", "explicit.sock"],
        &effects,
        &mut commands.as_bytes(),
        &mut stdout,
    );
    assert_eq!(code, ExitCode::SUCCESS);
    assert!(diagnostic.is_empty());
    assert_eq!(*effects.sockets.borrow(), [PathBuf::from("explicit.sock")]);
    assert_eq!(effects.closed.get(), 1);
    assert_eq!(
        *effects.calls.borrow(),
        [
            DirectRequest::Put {
                path: "src/example".into(),
                data: vec![0, 255, 13, 10],
                create_only: true,
            },
            DirectRequest::List {
                path: String::new()
            },
            DirectRequest::Search {
                needle: b"hit".to_vec(),
                paths: vec!["src".into()]
            },
            DirectRequest::Search {
                needle: b"absent".to_vec(),
                paths: vec![]
            },
            DirectRequest::Put {
                path: "notes".into(),
                data: "élan".as_bytes().to_vec(),
                create_only: false,
            },
            DirectRequest::Cat {
                path: "src/example".into(),
                offset: 0,
                length: Some(4)
            },
        ]
    );
    let done = json!({ "done": true });
    assert_eq!(
        stdout.lines(),
        [
            done.clone(),
            json!({"path":"src/example","kind":"file","size":4,"executable":true}),
            done.clone(),
            json!({"path":"src/with\nnewline"}),
            done.clone(),
            done.clone(),
            done.clone(),
            json!({"hex":"00ff"}),
            json!({"hex":"0d0a"}),
            done,
        ],
    );
    let ends: Vec<_> = stdout
        .bytes
        .split_inclusive(|&byte| byte == b'\n')
        .scan(0, |position, line| {
            *position += line.len();
            Some((line, *position))
        })
        .filter_map(|(line, position)| (line == b"{\"done\":true}\n").then_some(position))
        .collect();
    assert_eq!(stdout.flushed, ends);

    let effects = FakeEffects::default();
    let mut empty_output = Records::default();
    assert_eq!(
        run(&["session"], &effects, &mut io::empty(), &mut empty_output),
        (ExitCode::SUCCESS, String::new())
    );
    assert!(effects.sockets.borrow().is_empty());
    assert!(empty_output.bytes.is_empty());
}

fn assert_refused(mut input: &[u8], effects: &FakeEffects) -> String {
    let mut stdout = Records::default();
    let (code, diagnostic) = run(&["session"], effects, &mut input, &mut stdout);
    assert_eq!(code, ExitCode::from(2));
    assert!(diagnostic.starts_with("nessa-storage session: "));
    assert_eq!(stdout.lines(), [json!({"done": false})]);
    assert_eq!(stdout.flushed, [stdout.bytes.len()]);
    assert!(effects.sockets.borrow().is_empty());
    diagnostic
}

#[test]
fn spec_agent_002_invalid() {
    let effects = FakeEffects::default();
    for input in [
        "",
        "[]",
        r#"{"op":"ls","secret":"fixture-private"}"#,
        r#"{"op":"fixture-private"}"#,
        r#"{"op":{"ls":null}}"#,
        r#"{"op":{"put":null},"path":"a","text":"data"}"#,
        r#"{"op":"ls"}{}"#,
        r#"{"op":"ls","op":"ls"}"#,
        r#"{"op":"put","path":"a","hex":"ab","hex":"cd"}"#,
        r#"{"op":"cat","path":"a","length":null}"#,
        r#"{"op":"cat","path":"a","offset":18446744073709551615,"length":1}"#,
        r#"{"op":"ls","path":"../a"}"#,
        r#"{"op":"ls","path":null}"#,
        r#"{"op":"ls","text":"a"}"#,
        r#"{"op":"search","text":"a","paths":null}"#,
        r#"{"op":"search","text":"a","create_only":false}"#,
        r#"{"op":"search","text":""}"#,
        r#"{"op":"search","text":"a","paths":[".","a"]}"#,
        r#"{"op":"put","path":"a"}"#,
        r#"{"op":"put","path":"a","text":"","hex":""}"#,
        r#"{"op":"put","path":"a","text":"text","hex":null}"#,
        r#"{"op":"put","path":"a","hex":"x"}"#,
        r#"{"op":"put","path":"a","hex":"1x"}"#,
    ] {
        let input = format!("{input}\n{{\"op\":\"ls\"}}\n");
        let diagnostic = assert_refused(input.as_bytes(), &effects);
        assert!(!diagnostic.contains("fixture-private"));
    }

    let first_paths = r#""p","#.repeat(MAX_SEARCH_PATHS);
    let path_prefix = format!(r#"{{"op":"search","text":"a","paths":[{first_paths}"#);
    let excessive = format!(r#"{path_prefix}"p"]}}"#);
    assert_refused(excessive.as_bytes(), &effects);

    let deep_value = "[".repeat(MAX_LINE_BYTES / 2);
    for prefix in [path_prefix.as_str(), r#"{"op":"ls","extra":"#] {
        let nested = format!("{prefix}{deep_value}");
        let diagnostic = assert_refused(nested.as_bytes(), &effects);
        let position: usize = diagnostic
            .rsplit(' ')
            .next()
            .unwrap()
            .trim()
            .parse()
            .unwrap();
        assert!(position <= prefix.len(), "{diagnostic}");
    }

    for (field, byte) in [("text", "x"), ("hex", "ff")] {
        let data = byte.repeat(MAX_IO + 1);
        let input = format!(r#"{{"op":"put","path":"a","{field}":"{data}"}}"#);
        let diagnostic = assert_refused(input.as_bytes(), &effects);
        assert!(diagnostic.contains(&format!("put takes at most {MAX_IO} bytes")));
    }

    let mut oversized = Cursor::new(vec![b' '; MAX_LINE_BYTES + 65_536]);
    let mut stdout = Records::default();
    let (code, diagnostic) = run(&["session"], &effects, &mut oversized, &mut stdout);
    assert_eq!(code, ExitCode::from(2));
    assert!(diagnostic.contains("session line exceeds"));
    assert_eq!(stdout.lines(), [json!({"done": false})]);
    assert!(
        oversized.position() <= (MAX_LINE_BYTES + BufReader::new(io::empty()).capacity()) as u64
    );
    assert!(effects.sockets.borrow().is_empty());

    let mut line = format!("{}]}}", path_prefix.trim_end_matches(',')).into_bytes();
    line.resize(MAX_LINE_BYTES, b' ');
    line.push(b'\n');
    let mut stdout = Records::default();
    assert_eq!(
        run(&["session"], &effects, &mut line.as_slice(), &mut stdout),
        (ExitCode::SUCCESS, String::new())
    );
    assert_eq!(stdout.lines(), [json!({"done": true})]);
}

#[test]
fn spec_agent_002_failure() {
    let effects = FakeEffects {
        fail_put: true,
        ..FakeEffects::default()
    };
    let mut stdout = Records::default();
    let commands = br#"{"op":"search","text":"hit"}
{"op":"put","path":"notes","text":"data"}
{"op":"ls"}"#;
    let (code, diagnostic) = run(
        &["session"],
        &effects,
        &mut commands.as_slice(),
        &mut stdout,
    );
    assert_eq!(code, ExitCode::from(2));
    assert!(diagnostic.contains("publication is uncertain"));
    assert_eq!(
        stdout.lines(),
        [
            json!({"path":"src/with\nnewline"}),
            json!({"done": true}),
            json!({"done": false}),
        ]
    );
    assert_eq!(stdout.flushed.len(), 2);
    assert_eq!(*effects.sockets.borrow(), [PathBuf::from("default.sock")]);
    assert_eq!(effects.calls.borrow().len(), 2);
    assert_eq!(effects.closed.get(), 1);

    let effects = FakeEffects {
        refuse: true,
        ..FakeEffects::default()
    };
    let mut stdout = Records::default();
    let (code, diagnostic) = run(
        &["session"],
        &effects,
        &mut commands.as_slice(),
        &mut stdout,
    );
    assert_eq!(code, ExitCode::from(2));
    assert!(diagnostic.contains("coordinator refused"));
    assert_eq!(stdout.lines(), [json!({"done": false})]);
    assert_eq!(*effects.sockets.borrow(), [PathBuf::from("default.sock")]);
    assert!(effects.calls.borrow().is_empty());

    let effects = FakeEffects {
        interrupt_cat: true,
        ..FakeEffects::default()
    };
    let mut stdout = Records::default();
    let commands = br#"{"op":"cat","path":"notes"}
{"op":"ls"}"#;
    let (code, diagnostic) = run(
        &["session"],
        &effects,
        &mut commands.as_slice(),
        &mut stdout,
    );
    assert_eq!(code, ExitCode::from(2));
    assert!(diagnostic.contains("connection ended before completion"));
    assert_eq!(
        stdout.lines(),
        [json!({"hex":"00ff"}), json!({"done": false})]
    );
    assert_eq!(stdout.flushed, [stdout.bytes.len()]);
    assert_eq!(effects.calls.borrow().len(), 1);
    assert_eq!(effects.closed.get(), 1);
}
