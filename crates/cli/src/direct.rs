use std::{
    env,
    io::{self, ErrorKind, Read, Write},
    path::{Path, PathBuf},
    process::ExitCode,
};

use clap::{Args, Subcommand};
use nessa_storage_project::coordinated::{
    Fault, Kind, MAX_IO,
    direct::{DirectRequest, Item, MAX_NEEDLE_BYTES, MAX_SEARCH_PATHS, Output},
};
use serde_json::json;

#[cfg(test)]
mod tests;

#[derive(Subcommand)]
pub(super) enum DirectCommand {
    /// Find files containing literal text.
    #[command(
        after_help = "Examples:\n  nessa-storage search 'fn main' src tests\n  nessa-storage search TODO --null --socket \"$HOME/.nessa-live/project.sock\"\n\nExit status is 0 for matches, 1 for no matches, or 2 for an error."
    )]
    Search {
        #[command(flatten)]
        connection: Connection,
        #[arg(help = format!("Case-sensitive text to find in file bytes, from 1 to {MAX_NEEDLE_BYTES} bytes."))]
        text: String,
        #[arg(help = format!("Up to {MAX_SEARCH_PATHS} project-relative files or directories. Omit them or use . by itself for the whole project."))]
        paths: Vec<String>,
        /// Write one JSON object with a path field per line.
        #[arg(long, conflicts_with = "null")]
        json: bool,
        /// End paths with NUL for tools such as xargs -0.
        #[arg(long)]
        null: bool,
    },
    /// List the entries in a project directory.
    #[command(after_help = "Examples:\n  nessa-storage ls\n  nessa-storage ls src --json")]
    Ls {
        #[command(flatten)]
        connection: Connection,
        /// Project-relative directory. Defaults to the project root.
        path: Option<String>,
        /// Write one JSON object per line with path, kind, size and executable fields.
        #[arg(long)]
        json: bool,
    },
    /// Write raw bytes from a project file to stdout.
    #[command(after_help = "Example:\n  nessa-storage cat src/main.rs --offset 16 --length 80")]
    Cat {
        #[command(flatten)]
        connection: Connection,
        /// Project-relative file.
        path: String,
        /// Start at this byte offset.
        #[arg(long, default_value_t = 0)]
        offset: u64,
        /// Read at most this many bytes. Defaults to reading through the end of the file.
        #[arg(long)]
        length: Option<u64>,
    },
    /// Write stdin to a project file and wait for publication.
    #[command(
        after_help = format!("Stdin is limited to {MAX_IO} bytes.\n\nExample\n  nessa-storage put notes.txt --create-only < local-notes.txt")
    )]
    Put {
        #[command(flatten)]
        connection: Connection,
        /// Project-relative file. Its parent directory must already exist.
        path: String,
        /// Fail if an entry already exists at the path.
        #[arg(long)]
        create_only: bool,
    },
}

#[derive(Args)]
pub(super) struct Connection {
    /// Private coordinator socket. Defaults to NESSA_SOCKET.
    #[arg(long, value_name = "PATH")]
    socket: Option<PathBuf>,
}

pub(super) trait Effects {
    fn default_socket(&self) -> Option<PathBuf>;

    fn request(
        &self,
        socket: &Path,
        request: &DirectRequest,
        output: &mut dyn Output,
    ) -> io::Result<()>;
}

pub(super) struct SocketEffects;

impl Effects for SocketEffects {
    fn default_socket(&self) -> Option<PathBuf> {
        env::var_os("NESSA_SOCKET").map(PathBuf::from)
    }

    fn request(
        &self,
        socket: &Path,
        request: &DirectRequest,
        output: &mut dyn Output,
    ) -> io::Result<()> {
        super::project::link::run_direct(socket, request, output)
    }
}

pub(super) fn run(
    command: DirectCommand,
    effects: &dyn Effects,
    stdin: &mut dyn Read,
    stdout: &mut dyn Write,
    stderr: &mut dyn Write,
) -> ExitCode {
    let name = command.name();
    match command.execute(effects, stdin, stdout) {
        Ok(code) => code,
        Err(error) => {
            let _ = writeln!(stderr, "nessa-storage {name}: {error}");
            ExitCode::from(2)
        }
    }
}

impl DirectCommand {
    fn name(&self) -> &'static str {
        match self {
            Self::Search { .. } => "search",
            Self::Ls { .. } => "ls",
            Self::Cat { .. } => "cat",
            Self::Put { .. } => "put",
        }
    }

    fn execute(
        self,
        effects: &dyn Effects,
        stdin: &mut dyn Read,
        stdout: &mut dyn Write,
    ) -> io::Result<ExitCode> {
        let (connection, mut request, format) = self.prepare()?;
        let socket = connection
            .socket
            .or_else(|| effects.default_socket())
            .filter(|path| !path.as_os_str().is_empty())
            .ok_or_else(|| {
                invalid("set --socket PATH or NESSA_SOCKET to a private coordinator socket")
            })?;

        if let DirectRequest::Put { data, .. } = &mut request {
            stdin
                .take(MAX_IO as u64 + 1)
                .read_to_end(data)
                .map_err(|error| io::Error::new(error.kind(), format!("reading stdin: {error}")))?;
            if data.len() > MAX_IO {
                return Err(invalid(format!(
                    "stdin exceeds the maximum of {MAX_IO} bytes"
                )));
            }
        }

        let mut output = CommandOutput {
            format,
            writer: stdout,
            matched: false,
            failure: None,
        };
        let result = effects.request(&socket, &request, &mut output);
        if let Some(error) = output.failure {
            return Err(io::Error::new(
                error.kind(),
                format!("writing stdout: {error}"),
            ));
        }
        result
            .map_err(|error| io::Error::new(error.kind(), format!("socket {socket:?}: {error}")))?;
        if !matches!(format, Format::Silent) {
            output.writer.flush().map_err(|error| {
                io::Error::new(error.kind(), format!("flushing stdout: {error}"))
            })?;
        }
        if matches!(request, DirectRequest::Search { .. }) && !output.matched {
            Ok(ExitCode::from(1))
        } else {
            Ok(ExitCode::SUCCESS)
        }
    }

    fn prepare(self) -> io::Result<(Connection, DirectRequest, Format)> {
        let (connection, request, format) = match self {
            Self::Search {
                connection,
                text,
                mut paths,
                json,
                null,
            } => {
                if paths == ["."] {
                    paths.clear();
                }
                (
                    connection,
                    DirectRequest::Search {
                        needle: text.into_bytes(),
                        paths,
                    },
                    match (json, null) {
                        (true, _) => Format::MatchJson,
                        (_, true) => Format::MatchNul,
                        _ => Format::MatchLine,
                    },
                )
            }
            Self::Ls {
                connection,
                path,
                json,
            } => (
                connection,
                DirectRequest::List {
                    path: path.filter(|path| path != ".").unwrap_or_default(),
                },
                Format::Listing { json },
            ),
            Self::Cat {
                connection,
                path,
                offset,
                length,
            } => (
                connection,
                DirectRequest::Cat {
                    path,
                    offset,
                    length,
                },
                Format::Bytes,
            ),
            Self::Put {
                connection,
                path,
                create_only,
            } => (
                connection,
                DirectRequest::Put {
                    path,
                    data: Vec::new(),
                    create_only,
                },
                Format::Silent,
            ),
        };
        request
            .validate()
            .map_err(|fault| match (&request, fault) {
                (DirectRequest::Search { needle, .. }, Fault::TooLarge)
                    if needle.len() > MAX_NEEDLE_BYTES =>
                {
                    invalid(format!("search text exceeds {MAX_NEEDLE_BYTES} bytes"))
                }
                (DirectRequest::Search { .. }, Fault::TooLarge) => {
                    invalid(format!("search takes at most {MAX_SEARCH_PATHS} paths"))
                }
                (DirectRequest::Search { paths, .. }, _)
                    if paths.iter().any(|path| path == ".") =>
                {
                    invalid("use . by itself to search the whole project")
                }
                (DirectRequest::Search { .. }, _) => {
                    invalid("search requires nonempty text and valid project-relative paths")
                }
                (DirectRequest::Cat { .. }, _) => invalid("invalid file path or byte range"),
                (DirectRequest::List { .. }, _) => {
                    invalid("invalid project-relative directory path")
                }
                (DirectRequest::Put { .. }, _) => invalid("invalid project-relative file path"),
            })?;
        Ok((connection, request, format))
    }
}

fn invalid(message: impl Into<String>) -> io::Error {
    io::Error::new(ErrorKind::InvalidInput, message.into())
}

#[derive(Clone, Copy)]
enum Format {
    Listing { json: bool },
    MatchJson,
    MatchLine,
    MatchNul,
    Bytes,
    Silent,
}

struct CommandOutput<'a> {
    format: Format,
    writer: &'a mut dyn Write,
    matched: bool,
    failure: Option<io::Error>,
}

impl Output for CommandOutput<'_> {
    fn emit(&mut self, item: Item<'_>) -> Result<(), Fault> {
        let result = match (self.format, item) {
            (
                Format::Listing { json: true },
                Item::Listing {
                    path,
                    kind,
                    size,
                    executable,
                },
            ) => {
                let kind = match kind {
                    Kind::File => "file",
                    Kind::Directory => "directory",
                };
                self.json_line(json!({
                    "path": path,
                    "kind": kind,
                    "size": size,
                    "executable": executable,
                }))
            }
            (Format::Listing { json: false }, Item::Listing { path, .. }) => {
                writeln!(self.writer, "{path}")
            }
            (Format::MatchJson, Item::Match(path)) => {
                self.matched = true;
                self.json_line(json!({ "path": path }))
            }
            (Format::MatchLine, Item::Match(path)) => {
                self.matched = true;
                writeln!(self.writer, "{path}")
            }
            (Format::MatchNul, Item::Match(path)) => {
                self.matched = true;
                write!(self.writer, "{path}\0")
            }
            (Format::Bytes, Item::Bytes(bytes)) => self.writer.write_all(bytes),
            _ => return Err(Fault::Invalid),
        };
        result.map_err(|error| {
            self.failure.get_or_insert(error);
            Fault::Io
        })
    }
}

impl CommandOutput<'_> {
    fn json_line(&mut self, value: serde_json::Value) -> io::Result<()> {
        serde_json::to_writer(&mut self.writer, &value)?;
        self.writer.write_all(b"\n")
    }
}
