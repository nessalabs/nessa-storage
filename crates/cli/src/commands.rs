use std::{
    io::{self, Write},
    path::Path,
    process::ExitCode,
    sync::Arc,
    time::Duration,
};

use nessa_storage_core::{DomainError, ObjectLocation};
use nessa_storage_reader::{RangeSource, Reader};
use serde_json::{Value, json};

use super::{CacheSettings, MAX_PROBE_BYTES, ObjectCommand, Offsets};

pub(super) struct OpenedSource {
    pub size: u64,
    pub source: Arc<dyn RangeSource>,
}

pub(super) trait SourceOpener {
    fn open(&self, location: &ObjectLocation) -> io::Result<OpenedSource>;
}

pub(super) trait MountRunner {
    fn mount(&self, reader: Arc<Reader>, filename: &str, mountpoint: &Path) -> io::Result<()>;
}

pub(super) trait Clock {
    fn now(&self) -> Duration;
}

pub(super) struct CommandRunner<'a> {
    pub opener: &'a dyn SourceOpener,
    pub mount: &'a dyn MountRunner,
    pub clock: &'a dyn Clock,
    pub stdout: &'a mut dyn Write,
    pub stderr: &'a mut dyn Write,
}

pub(super) fn exit(result: io::Result<()>, stderr: &mut dyn Write) -> ExitCode {
    match result {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            let _ = writeln!(stderr, "nessa-storage: {error}");
            ExitCode::FAILURE
        }
    }
}

impl CommandRunner<'_> {
    pub(super) fn run(&mut self, command: ObjectCommand) -> ExitCode {
        exit(self.execute(command), self.stderr)
    }

    fn execute(&mut self, command: ObjectCommand) -> io::Result<()> {
        match command {
            ObjectCommand::Mount {
                object,
                mountpoint,
                cache,
            } => {
                let object: ObjectLocation = object.parse().map_err(invalid_location)?;
                let filename = object.filename().map_err(invalid_location)?;
                let reader = self.open_reader(&object, &cache)?;
                self.mount.mount(Arc::new(reader), filename, &mountpoint)
            }
            ObjectCommand::Read {
                object,
                offset,
                length,
                stats,
            } => {
                let object = object.parse().map_err(invalid_location)?;
                let reader = self.open_reader(&object, &CacheSettings::default())?;
                let bytes = reader.read_at(offset, length as usize)?;
                self.stdout.write_all(&bytes)?;
                self.stdout.flush()?;
                if stats {
                    write_json(self.stderr, &cache_stats(&reader))?;
                }
                Ok(())
            }
            ObjectCommand::Probe {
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
                let object = object.parse().map_err(invalid_location)?;
                let reader = self.open_reader(&object, &cache)?;
                let mut reads = Vec::with_capacity(offsets.len());
                for offset in offsets {
                    let started = self.clock.now();
                    let bytes = reader.read_at(offset, length as usize)?.len();
                    let elapsed = self.clock.now().saturating_sub(started);
                    let elapsed_us = u64::try_from(elapsed.as_micros()).unwrap_or(u64::MAX);
                    reads.push(json!({
                        "offset": offset,
                        "bytes": bytes,
                        "elapsed_us": elapsed_us,
                    }));
                }
                let report = json!({
                    "object_size": reader.size(),
                    "length": length,
                    "block_size": cache.block_size,
                    "cache_bytes": cache.cache_bytes,
                    "reads": reads,
                    "stats": cache_stats(&reader),
                });
                write_json(self.stdout, &report)
            }
        }
    }

    fn open_reader(&self, object: &ObjectLocation, cache: &CacheSettings) -> io::Result<Reader> {
        let OpenedSource { size, source } = self.opener.open(object)?;
        Reader::new(
            source,
            size,
            cache.block_size as usize,
            cache.cache_bytes as usize,
        )
    }
}

pub(super) fn invalid_location(error: DomainError) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidInput, error)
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

pub(super) fn write_json(mut writer: &mut dyn Write, value: &Value) -> io::Result<()> {
    serde_json::to_writer(&mut writer, value)?;
    writer.write_all(b"\n")?;
    writer.flush()
}
