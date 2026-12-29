use std::{
    env,
    ffi::OsString,
    io::{self, Write},
    path::{Path, PathBuf},
    process::ExitCode,
    sync::Arc,
    time::{Duration, Instant},
};

use clap::{Args, Parser, Subcommand, error::ErrorKind};
use nessa_storage_core::ObjectLocation;
use nessa_storage_reader::Reader;
use nessa_storage_s3::{S3Object, S3Settings};

mod commands;
mod direct;
mod project;

#[cfg(test)]
mod tests;

use commands::{Clock, CommandRunner, MountRunner, OpenedSource, SourceOpener};

const DEFAULT_BLOCK_SIZE: u64 = 256 * 1024;
const DEFAULT_CACHE_BYTES: u64 = 32 * 1024 * 1024;
const MAX_BLOCK_SIZE: u64 = 16 * 1024 * 1024;
const MAX_CACHE_BYTES: u64 = 512 * 1024 * 1024;
const MAX_READ_LENGTH: u64 = 64 * 1024 * 1024;
const MAX_PROBE_OFFSETS: usize = 256;
const MAX_PROBE_BYTES: u64 = 256 * 1024 * 1024;

#[derive(Parser)]
#[command(
    version,
    about = "Read S3 objects and work with shared S3 projects",
    after_help = r#"With a running coordinator
  export NESSA_SOCKET="$HOME/.nessa-live/project.sock"
  nessa-storage ls
  nessa-storage search TODO README.md
  nessa-storage cat README.md
  nessa-storage session"#
)]
struct Cli {
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    #[command(flatten)]
    Object(ObjectCommand),
    #[command(flatten)]
    Direct(direct::DirectCommand),
    /// Run sequential JSON Lines commands over one coordinator connection.
    Session(direct::SessionCommand),
    /// Mount a shared S3 project or inspect its history.
    Project {
        #[command(subcommand)]
        command: project::ProjectCommand,
    },
}

#[derive(Subcommand)]
enum ObjectCommand {
    /// Mount a single S3 object as a read-only file in the foreground.
    Mount {
        #[arg(value_name = "S3_URI")]
        object: String,
        #[arg(value_name = "EMPTY_DIR")]
        mountpoint: PathBuf,
        #[command(flatten)]
        cache: CacheSettings,
    },
    /// Write a byte range from an S3 object to stdout.
    Read {
        #[arg(value_name = "S3_URI")]
        object: String,
        /// Byte offset from the start of the object.
        #[arg(long)]
        offset: u64,
        /// Maximum number of bytes to read, capped at 67108864.
        #[arg(long, value_parser = clap::value_parser!(u64).range(0..=MAX_READ_LENGTH))]
        length: u64,
        /// Write cache statistics as JSON to stderr.
        #[arg(long)]
        stats: bool,
    },
    /// Read a sequence of byte ranges and print timings and cache statistics as JSON.
    Probe {
        #[arg(value_name = "S3_URI")]
        object: String,
        /// Comma-separated byte offsets in read order, up to 256.
        #[arg(long, value_parser = parse_offsets)]
        offsets: Offsets,
        /// Maximum bytes per read, capped at 67108864 per offset and 268435456 total.
        #[arg(long, value_parser = clap::value_parser!(u64).range(0..=MAX_READ_LENGTH))]
        length: u64,
        #[command(flatten)]
        cache: CacheSettings,
    },
}

#[derive(Args)]
struct CacheSettings {
    /// Range cache block size in bytes.
    #[arg(long, default_value_t = DEFAULT_BLOCK_SIZE, value_parser = clap::value_parser!(u64).range(1..=MAX_BLOCK_SIZE))]
    block_size: u64,
    /// Range cache capacity in bytes.
    #[arg(long, default_value_t = DEFAULT_CACHE_BYTES, value_parser = clap::value_parser!(u64).range(0..=MAX_CACHE_BYTES))]
    cache_bytes: u64,
}

impl Default for CacheSettings {
    fn default() -> Self {
        Self {
            block_size: DEFAULT_BLOCK_SIZE,
            cache_bytes: DEFAULT_CACHE_BYTES,
        }
    }
}

#[derive(Clone)]
struct Offsets(Vec<u64>);

fn parse_offsets(value: &str) -> Result<Offsets, &'static str> {
    let mut offsets = Vec::new();
    for offset in value.split(',') {
        if offsets.len() >= MAX_PROBE_OFFSETS {
            return Err("at most 256 byte offsets are allowed");
        }
        if offset.is_empty() || !offset.bytes().all(|byte| byte.is_ascii_digit()) {
            return Err("expected a comma-separated list of unsigned byte offsets");
        }
        offsets.push(
            offset
                .parse()
                .map_err(|_| "byte offsets must fit in an unsigned 64-bit integer")?,
        );
    }
    Ok(Offsets(offsets))
}

struct S3Opener(io::Result<S3Settings>);

fn aws_settings(mut lookup: impl FnMut(&str) -> Option<OsString>) -> io::Result<S3Settings> {
    let mut read = |name| {
        lookup(name)
            .map(|value| {
                value.into_string().map_err(|_| {
                    io::Error::new(
                        io::ErrorKind::InvalidInput,
                        format!("{name} must be valid UTF-8"),
                    )
                })
            })
            .transpose()
    };
    let access_key_id = read("AWS_ACCESS_KEY_ID")?.unwrap_or_default();
    let secret_access_key = read("AWS_SECRET_ACCESS_KEY")?.unwrap_or_default();
    let session_token = read("AWS_SESSION_TOKEN")?;
    let region = read("AWS_REGION")?;
    let endpoint = read("AWS_ENDPOINT_URL")?;
    S3Settings::new(
        access_key_id,
        secret_access_key,
        session_token,
        region,
        endpoint.as_deref(),
    )
}

impl S3Opener {
    fn settings(&self) -> io::Result<&S3Settings> {
        self.0
            .as_ref()
            .map_err(|error| io::Error::new(error.kind(), error.to_string()))
    }
}

impl SourceOpener for S3Opener {
    fn open(&self, location: &ObjectLocation) -> io::Result<OpenedSource> {
        let object = S3Object::open(location, self.settings()?)?;
        Ok(OpenedSource {
            size: object.size(),
            source: Arc::new(object),
        })
    }
}

struct FuseMount;

impl MountRunner for FuseMount {
    fn mount(&self, reader: Arc<Reader>, filename: &str, mountpoint: &Path) -> io::Result<()> {
        nessa_storage_mount::mount(reader, filename, mountpoint)
    }
}

struct SystemClock(Instant);

impl Clock for SystemClock {
    fn now(&self) -> Duration {
        self.0.elapsed()
    }
}

fn parse_command(
    args: impl IntoIterator<Item = impl Into<OsString> + Clone>,
    stdout: &mut dyn Write,
    stderr: &mut dyn Write,
) -> Result<Command, ExitCode> {
    match Cli::try_parse_from(args) {
        Ok(cli) => Ok(cli.command),
        Err(error)
            if matches!(
                error.kind(),
                ErrorKind::DisplayHelp | ErrorKind::DisplayVersion
            ) =>
        {
            match write!(stdout, "{error}").and_then(|()| stdout.flush()) {
                Ok(()) => Err(ExitCode::SUCCESS),
                Err(error) => {
                    let _ = writeln!(stderr, "nessa-storage: writing stdout: {error}");
                    Err(ExitCode::from(2))
                }
            }
        }
        Err(error) => {
            let _ = write!(stderr, "{error}");
            Err(ExitCode::from(2))
        }
    }
}

fn main() -> ExitCode {
    let mut stdout = io::stdout();
    let mut stderr = io::stderr();
    let command = match parse_command(env::args_os(), &mut stdout, &mut stderr) {
        Ok(command) => command,
        Err(code) => return code,
    };
    let opener = || S3Opener(aws_settings(|name| env::var_os(name)));
    match command {
        Command::Object(command) => CommandRunner {
            opener: &opener(),
            mount: &FuseMount,
            clock: &SystemClock(Instant::now()),
            stdout: &mut stdout,
            stderr: &mut stderr,
        }
        .run(command),
        Command::Direct(command) => direct::run(
            command,
            &direct::SocketEffects,
            &mut io::stdin().lock(),
            &mut stdout,
            &mut stderr,
        ),
        Command::Session(command) => command.run(
            &direct::SocketEffects,
            &mut io::stdin().lock(),
            &mut stdout,
            &mut stderr,
        ),
        Command::Project { command } => {
            let result =
                project::execute(command, &project::native::Native(&opener()), &mut stdout);
            commands::exit(result, &mut stderr)
        }
    }
}

#[cfg(test)]
mod settings_tests {
    use super::*;

    #[test]
    fn settings_accept_substitute_values_and_redact_invalid_endpoints() {
        let settings = |endpoint| {
            aws_settings(|name| match name {
                "AWS_ACCESS_KEY_ID" => Some("fixture-access-key".into()),
                "AWS_SECRET_ACCESS_KEY" => Some("fixture-secret-key".into()),
                "AWS_SESSION_TOKEN" => Some("fixture-session-token".into()),
                "AWS_REGION" => Some("us-west-2".into()),
                "AWS_ENDPOINT_URL" => Some(OsString::from(endpoint)),
                _ => None,
            })
        };

        assert!(settings("http://127.0.0.1:4566").is_ok());
        let error = settings("https://fixture-secret-key@example.com")
            .err()
            .unwrap();
        assert_eq!(error.kind(), io::ErrorKind::InvalidInput);
        assert_eq!(error.to_string(), "invalid AWS_ENDPOINT_URL");
    }

    #[test]
    fn invalid_location_precedes_settings_error() {
        let Command::Object(command) = Cli::parse_from([
            "nessa-storage",
            "read",
            "invalid-uri",
            "--offset",
            "0",
            "--length",
            "1",
        ])
        .command
        else {
            panic!("expected an object command");
        };
        let mut stdout = Vec::new();
        let mut stderr = Vec::new();
        let exit = CommandRunner {
            opener: &S3Opener(aws_settings(|_| None)),
            mount: &FuseMount,
            clock: &SystemClock(Instant::now()),
            stdout: &mut stdout,
            stderr: &mut stderr,
        }
        .run(command);

        assert_eq!(exit, ExitCode::FAILURE);
        assert!(stdout.is_empty());
        assert!(
            String::from_utf8(stderr)
                .unwrap()
                .contains("expected s3://bucket/key")
        );
    }
}
