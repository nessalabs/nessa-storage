use std::{
    fmt,
    io::{self, BufRead, BufReader, Read, Write},
    path::Path,
    process::ExitCode,
};

use clap::Args;
use nessa_storage_core::project::MAX_PATH_BYTES;
use nessa_storage_project::coordinated::{
    MAX_IO,
    direct::{DirectRequest, MAX_SEARCH_PATHS, Output},
};
use serde::{
    Deserialize, Deserializer,
    de::{DeserializeSeed, Error, SeqAccess, Visitor},
};

use super::{
    CommandOutput, Connection, Format, SocketSelection, command_exit, flush_stdout, invalid,
    socket_error, validate,
};

#[cfg(test)]
mod tests;

pub(crate) trait Session {
    fn request(&mut self, request: &DirectRequest, output: &mut dyn Output) -> io::Result<()>;
}

pub(crate) trait SessionEffects: SocketSelection {
    fn open_session(&self, socket: &Path) -> io::Result<Box<dyn Session + '_>>;
}

const MAX_LINE_BYTES: usize = 6 * (MAX_IO + MAX_PATH_BYTES) + 256;

#[derive(Args)]
#[command(after_help = help())]
pub(crate) struct SessionCommand {
    #[command(flatten)]
    connection: Connection,
}

fn help() -> String {
    let idle_seconds = super::DirectSession::IDLE_TIMEOUT.as_secs();
    format!(
        r#"Send one UTF-8 JSON object per line, up to {MAX_LINE_BYTES} bytes per line.

  {{"op":"search","text":"TODO","paths":["src"]}}
  {{"op":"ls","path":"."}}
  {{"op":"cat","path":"notes.txt","offset":0,"length":16}}
  {{"op":"put","path":"notes.txt","text":"hello","create_only":true}}
  {{"op":"put","path":"image","hex":"00ff"}}

Omit paths or path to search or list the project root. For cat, offset defaults
to zero and length defaults to the rest of the file. For put, provide exactly
one of text or hex, up to {MAX_IO} decoded bytes. create_only defaults to false.

Results are JSON lines. Search emits path records, ls emits path, kind, size
and executable records, and cat emits hex chunks. Each command ends with
{{"done":true}} on success or {{"done":false}} on error. An error ends the
session with status 2 and a diagnostic on stderr. The coordinator closes an
idle connection after {idle_seconds} seconds. A put whose publication status
is uncertain is never retried automatically."#
    )
}

#[derive(Deserialize)]
#[serde(try_from = "String")]
enum Operation {
    Search,
    Ls,
    Cat,
    Put,
}

impl TryFrom<String> for Operation {
    type Error = &'static str;

    fn try_from(operation: String) -> Result<Self, Self::Error> {
        match operation.as_str() {
            "search" => Ok(Self::Search),
            "ls" => Ok(Self::Ls),
            "cat" => Ok(Self::Cat),
            "put" => Ok(Self::Put),
            _ => Err("unknown session operation"),
        }
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Input {
    op: Operation,
    #[serde(default, deserialize_with = "present")]
    path: Option<String>,
    #[serde(default, deserialize_with = "present")]
    paths: Option<SearchPaths>,
    #[serde(default, deserialize_with = "present")]
    text: Option<String>,
    #[serde(default, deserialize_with = "present")]
    hex: Option<String>,
    #[serde(default, deserialize_with = "present")]
    offset: Option<u64>,
    #[serde(default, deserialize_with = "present")]
    length: Option<u64>,
    #[serde(default, deserialize_with = "present")]
    create_only: Option<bool>,
}

struct SearchPaths(Vec<String>);

impl<'de> Deserialize<'de> for SearchPaths {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        deserializer.deserialize_seq(PathsVisitor)
    }
}

struct PathsVisitor;

impl<'de> Visitor<'de> for PathsVisitor {
    type Value = SearchPaths;

    fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "a list of up to {MAX_SEARCH_PATHS} paths")
    }

    fn visit_seq<A: SeqAccess<'de>>(self, mut sequence: A) -> Result<Self::Value, A::Error> {
        let mut paths = Vec::new();
        while paths.len() < MAX_SEARCH_PATHS {
            let Some(path) = sequence.next_element()? else {
                return Ok(SearchPaths(paths));
            };
            paths.push(path);
        }

        sequence.next_element_seed(EndPaths)?;
        Ok(SearchPaths(paths))
    }
}

struct EndPaths;

impl<'de> DeserializeSeed<'de> for EndPaths {
    type Value = ();

    fn deserialize<D: Deserializer<'de>>(self, _: D) -> Result<(), D::Error> {
        Err(D::Error::custom(format_args!(
            "search takes at most {MAX_SEARCH_PATHS} paths"
        )))
    }
}

fn present<'de, D, T>(deserializer: D) -> Result<Option<T>, D::Error>
where
    D: Deserializer<'de>,
    T: Deserialize<'de>,
{
    T::deserialize(deserializer).map(Some)
}

impl Input {
    fn prepare(self) -> io::Result<(DirectRequest, Format)> {
        let (mut request, format) = match self {
            Self {
                op: Operation::Search,
                path: None,
                paths,
                text: Some(text),
                hex: None,
                offset: None,
                length: None,
                create_only: None,
            } => (
                DirectRequest::Search {
                    needle: text.into_bytes(),
                    paths: paths.map_or_else(Vec::new, |paths| paths.0),
                },
                Format::MatchJson,
            ),
            Self {
                op: Operation::Ls,
                path,
                paths: None,
                text: None,
                hex: None,
                offset: None,
                length: None,
                create_only: None,
            } => (
                DirectRequest::List {
                    path: path.unwrap_or_default(),
                },
                Format::Listing { json: true },
            ),
            Self {
                op: Operation::Cat,
                path: Some(path),
                paths: None,
                text: None,
                hex: None,
                offset,
                length,
                create_only: None,
            } => (
                DirectRequest::Cat {
                    path,
                    offset: offset.unwrap_or_default(),
                    length,
                },
                Format::Hex,
            ),
            Self {
                op: Operation::Put,
                path: Some(path),
                paths: None,
                text,
                hex,
                offset: None,
                length: None,
                create_only,
            } => {
                let data = match (text, hex) {
                    (Some(text), None) => text.into_bytes(),
                    (None, Some(hex)) => decode_hex(&hex)?,
                    _ => return Err(invalid("put requires exactly one of text or hex")),
                };
                (
                    DirectRequest::Put {
                        path,
                        data,
                        create_only: create_only.unwrap_or_default(),
                    },
                    Format::Silent,
                )
            }
            _ => {
                return Err(invalid(
                    "missing or unexpected fields for session operation",
                ));
            }
        };
        validate(&mut request)?;
        Ok((request, format))
    }
}

impl SessionCommand {
    pub(crate) fn run(
        self,
        effects: &dyn SessionEffects,
        stdin: &mut dyn Read,
        stdout: &mut dyn Write,
        stderr: &mut dyn Write,
    ) -> ExitCode {
        command_exit(
            "session",
            self.execute(effects, stdin, stdout)
                .map(|()| ExitCode::SUCCESS),
            stderr,
        )
    }

    fn execute(
        self,
        effects: &dyn SessionEffects,
        stdin: &mut dyn Read,
        stdout: &mut dyn Write,
    ) -> io::Result<()> {
        let mut stdin = BufReader::new(stdin);
        let mut line = Vec::new();
        let Some(mut command) =
            read_command(&mut stdin, &mut line).or_else(|error| fail(stdout, error))?
        else {
            return Ok(());
        };
        let socket = self
            .connection
            .resolve(effects)
            .or_else(|error| fail(stdout, error))?;
        let mut session = effects
            .open_session(&socket)
            .map_err(|error| socket_error(&socket, error))
            .or_else(|error| fail(stdout, error))?;

        loop {
            let (request, format) = command;
            let mut output = CommandOutput {
                format,
                writer: stdout,
                matched: false,
                failure: None,
            };
            let result = session.request(&request, &mut output);
            output.check_write()?;
            result
                .map_err(|error| socket_error(&socket, error))
                .or_else(|error| fail(stdout, error))?;
            terminal(stdout, true)?;
            let Some(next) =
                read_command(&mut stdin, &mut line).or_else(|error| fail(stdout, error))?
            else {
                return Ok(());
            };
            command = next;
        }
    }
}

fn read_command(
    input: &mut dyn BufRead,
    line: &mut Vec<u8>,
) -> io::Result<Option<(DirectRequest, Format)>> {
    line.clear();
    if input
        .take((MAX_LINE_BYTES + 1) as u64)
        .read_until(b'\n', line)
        .map_err(|error| io::Error::new(error.kind(), format!("reading stdin: {error}")))?
        == 0
    {
        return Ok(None);
    }
    let line = line.strip_suffix(b"\n").unwrap_or(line);
    if line.len() > MAX_LINE_BYTES {
        return Err(invalid(format!(
            "session line exceeds {MAX_LINE_BYTES} bytes"
        )));
    }
    if line.iter().find(|byte| !byte.is_ascii_whitespace()) != Some(&b'{') {
        return Err(invalid("expected a JSON object"));
    }
    let input: Input = serde_json::from_slice(line)
        .map_err(|error| invalid(format!("invalid session JSON at column {}", error.column())))?;
    input.prepare().map(Some)
}

fn terminal(writer: &mut dyn Write, done: bool) -> io::Result<()> {
    let record: &[u8] = if done {
        b"{\"done\":true}\n"
    } else {
        b"{\"done\":false}\n"
    };
    writer
        .write_all(record)
        .map_err(|error| io::Error::new(error.kind(), format!("writing stdout: {error}")))?;
    flush_stdout(writer)
}

fn fail<T>(writer: &mut dyn Write, error: io::Error) -> io::Result<T> {
    terminal(writer, false)
        .map_err(|output_error| io::Error::new(error.kind(), format!("{error}. {output_error}")))?;
    Err(error)
}

pub(super) fn encode_hex(bytes: &[u8]) -> String {
    const DIGITS: &[u8; 16] = b"0123456789abcdef";
    let mut hex = String::with_capacity(bytes.len() * 2);
    for &byte in bytes {
        hex.push(char::from(DIGITS[usize::from(byte >> 4)]));
        hex.push(char::from(DIGITS[usize::from(byte & 15)]));
    }
    hex
}

fn decode_hex(hex: &str) -> io::Result<Vec<u8>> {
    let digits = hex.as_bytes();
    if digits.len() > MAX_IO * 2 {
        return Err(invalid(format!("put takes at most {MAX_IO} bytes")));
    }
    let invalid_hex = || invalid("put hex requires pairs of hexadecimal digits");
    let (pairs, remainder) = digits.as_chunks::<2>();
    if !remainder.is_empty() {
        return Err(invalid_hex());
    }
    pairs
        .iter()
        .map(|&[high, low]| {
            let high = char::from(high).to_digit(16).ok_or_else(invalid_hex)?;
            let low = char::from(low).to_digit(16).ok_or_else(invalid_hex)?;
            Ok((high * 16 + low) as u8)
        })
        .collect()
}
