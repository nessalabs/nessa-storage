use std::{
    io::{self, Write},
    path::PathBuf,
    process::ExitCode,
    sync::Arc,
    time::Instant,
};

use clap::{Args, Parser, Subcommand};
use nessa_storage_core::Reader;
use nessa_storage_s3::S3Object;
use serde_json::{Value, json};

const DEFAULT_BLOCK_SIZE: u64 = 256 * 1024;
const DEFAULT_CACHE_BYTES: u64 = 32 * 1024 * 1024;
const MAX_BLOCK_SIZE: u64 = 16 * 1024 * 1024;
const MAX_CACHE_BYTES: u64 = 512 * 1024 * 1024;
const MAX_READ_LENGTH: u64 = 64 * 1024 * 1024;
const MAX_PROBE_OFFSETS: usize = 256;
const MAX_PROBE_BYTES: u64 = 256 * 1024 * 1024;

#[derive(Parser)]
#[command(version, about = "Read data from an S3 object by byte range")]
struct Cli {
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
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

#[derive(Clone, Debug, PartialEq, Eq)]
struct ObjectLocation {
    bucket: String,
    key: String,
}

impl std::str::FromStr for ObjectLocation {
    type Err = io::Error;

    fn from_str(uri: &str) -> Result<Self, Self::Err> {
        let (bucket, key) = uri
            .strip_prefix("s3://")
            .and_then(|uri| uri.split_once('/'))
            .ok_or_else(|| {
                io::Error::new(io::ErrorKind::InvalidInput, "expected s3://bucket/key")
            })?;
        if bucket.is_empty()
            || !bucket
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'.' | b'-'))
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "expected an S3 bucket name",
            ));
        }
        if key.is_empty() || key.len() > 1024 || key.contains('\0') {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "expected an S3 object key of 1–1024 bytes",
            ));
        }
        Ok(Self {
            bucket: bucket.to_owned(),
            key: key.to_owned(),
        })
    }
}

impl ObjectLocation {
    fn filename(&self) -> io::Result<&str> {
        let name = self.key.rsplit('/').next().unwrap_or_default();
        if matches!(name, "" | "." | "..") || name.len() > 255 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "the last segment of the S3 key must be a valid filename of up to 255 bytes",
            ));
        }
        Ok(name)
    }

    fn open(&self, cache: &CacheSettings) -> io::Result<(Reader, u64)> {
        let object = S3Object::open(&self.bucket, &self.key)?;
        let size = object.size();
        let reader = Reader::new(
            Arc::new(object),
            size,
            cache.block_size as usize,
            cache.cache_bytes as usize,
        )?;
        Ok((reader, size))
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

fn cache_stats(reader: &Reader) -> Value {
    let stats = reader.stats();
    json!({
        "hits": stats.hits,
        "misses": stats.misses,
        "fetches": stats.fetches,
        "fetched_bytes": stats.fetched_bytes,
        "resident_bytes": stats.resident_bytes,
        "evictions": stats.evictions,
    })
}

fn write_json(mut writer: impl Write, value: &Value) -> io::Result<()> {
    serde_json::to_writer(&mut writer, value)?;
    writer.write_all(b"\n")?;
    writer.flush()
}

fn run(command: Command) -> io::Result<()> {
    match command {
        Command::Mount {
            object,
            mountpoint,
            cache,
        } => {
            let object: ObjectLocation = object.parse()?;
            let filename = object.filename()?;
            let (reader, _) = object.open(&cache)?;
            nessa_storage_mount::mount(Arc::new(reader), filename, &mountpoint)
        }
        Command::Read {
            object,
            offset,
            length,
            stats,
        } => {
            let object: ObjectLocation = object.parse()?;
            let (reader, _) = object.open(&CacheSettings::default())?;
            let bytes = reader.read_at(offset, length as usize)?;
            let mut stdout = io::stdout().lock();
            stdout.write_all(&bytes)?;
            stdout.flush()?;
            if stats {
                write_json(io::stderr().lock(), &cache_stats(&reader))?;
            }
            Ok(())
        }
        Command::Probe {
            object,
            offsets: Offsets(offsets),
            length,
            cache,
        } => {
            if length * offsets.len() as u64 > MAX_PROBE_BYTES {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "probe may read at most 268435456 bytes across all offsets",
                ));
            }
            let object: ObjectLocation = object.parse()?;
            let (reader, object_size) = object.open(&cache)?;
            let mut reads = Vec::with_capacity(offsets.len());
            for offset in offsets {
                let started = Instant::now();
                let bytes = reader.read_at(offset, length as usize)?.len();
                let elapsed_us = u64::try_from(started.elapsed().as_micros()).unwrap_or(u64::MAX);
                reads.push(json!({
                    "offset": offset,
                    "bytes": bytes,
                    "elapsed_us": elapsed_us,
                }));
            }
            let report = json!({
                "object_size": object_size,
                "length": length,
                "block_size": cache.block_size,
                "cache_bytes": cache.cache_bytes,
                "reads": reads,
                "stats": cache_stats(&reader),
            });
            write_json(io::stdout().lock(), &report)
        }
    }
}

fn main() -> ExitCode {
    match run(Cli::parse().command) {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("nessa-storage: {error}");
            ExitCode::FAILURE
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn object_key_is_literal() {
        let object: ObjectLocation = "s3://bucket//folder/é #?%2F.mov".parse().unwrap();
        assert_eq!(object.bucket, "bucket");
        assert_eq!(object.key, "/folder/é #?%2F.mov");
        assert_eq!(object.filename().unwrap(), "é #?%2F.mov");
    }

    #[test]
    fn malformed_locations_are_rejected() {
        for uri in [
            "https://bucket/key",
            "s3://bucket",
            "s3://bucket/",
            "s3:///key",
            "s3://user:secret@bucket/key",
            "s3://bucket/key\0file",
        ] {
            assert!(uri.parse::<ObjectLocation>().is_err(), "{uri:?}");
        }
    }

    #[test]
    fn unsafe_mount_filenames_are_rejected() {
        for uri in ["s3://bucket/key/", "s3://bucket/.", "s3://bucket/key/.."] {
            let object: ObjectLocation = uri.parse().unwrap();
            assert_eq!(
                object.filename().unwrap_err().kind(),
                io::ErrorKind::InvalidInput
            );
        }
    }

    #[test]
    fn probe_offsets_keep_order_and_duplicates() {
        assert_eq!(
            parse_offsets("0,1048576,0,18446744073709551615").unwrap().0,
            [0, 1_048_576, 0, u64::MAX]
        );
        for value in ["", "0,", ",0", "0,,1", "-1", "1, 2", "18446744073709551616"] {
            assert!(parse_offsets(value).is_err(), "{value:?}");
        }
        assert!(parse_offsets(&"0,".repeat(MAX_PROBE_OFFSETS)).is_err());
    }

    #[test]
    fn read_requires_both_range_arguments_and_caps_length() {
        let args = ["nessa-storage", "read", "s3://bucket/key", "--offset", "0"];
        assert!(Cli::try_parse_from(args).is_err());
        let excessive = (MAX_READ_LENGTH + 1).to_string();
        assert!(Cli::try_parse_from(args.into_iter().chain(["--length", &excessive])).is_err());
        assert!(Cli::try_parse_from(args.into_iter().chain(["--length", "0"])).is_ok());
    }

    #[test]
    fn probe_caps_total_bytes_before_opening_the_object() {
        let length = MAX_READ_LENGTH.to_string();
        let cli = Cli::try_parse_from([
            "nessa-storage",
            "probe",
            "s3://bucket/key",
            "--offsets",
            "0,0,0,0,0",
            "--length",
            &length,
        ])
        .unwrap();
        assert_eq!(
            run(cli.command).unwrap_err().kind(),
            io::ErrorKind::InvalidInput
        );
    }
}
