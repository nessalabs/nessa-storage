use crate::{
    IndexWriter, LocalData, MAX_FILE_CHUNKS, MAX_IDENTITY_BYTES, MAX_JOURNAL_BYTES,
    MAX_JOURNAL_PAYLOAD, Pack, TRAILER_BYTES, WireEntry, WireSpan, check_snapshot, decode_entry,
    encode_entry, invalid_data, invalid_input, read_index, read_index_size,
};
use nessa_storage_project::{
    Blob, CHUNK_BYTES, Entry, MAX_CHUNKS, MAX_ENTRIES, MAX_PATH_BYTES, Pending, Snapshot, Span,
    Tree, chunks_blob, validate_path, validate_tree,
};
use serde::{Deserialize, Serialize};
use std::collections::{HashMap, HashSet};
use std::io;
use std::sync::Arc;

const PREVIOUS_OFFSET: u64 = u64::MAX;

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Delta {
    identity: String,
    base: SnapshotDelta,
    #[serde(deserialize_with = "read_changes")]
    local: Changes,
    #[serde(deserialize_with = "Deserialize::deserialize")]
    attempt: Option<SnapshotDelta>,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct SnapshotDelta {
    revision: u64,
    author: String,
    #[serde(deserialize_with = "read_changes")]
    changes: Changes,
}

type Changes = Vec<(String, Change)>;

#[derive(Serialize, Deserialize)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
enum Change {
    Remove,
    Set(WireEntry),
    Patch {
        length: usize,
        executable: bool,
        #[serde(deserialize_with = "read_parts")]
        parts: Vec<(usize, WireSpan)>,
    },
}

/// Encodes pending changes and newly introduced inline payload for the journal.
pub fn encode_delta(identity: &str, previous: &Pending, next: &Pending) -> io::Result<Vec<u8>> {
    if identity.len() > MAX_IDENTITY_BYTES {
        return Err(invalid_input("project identity exceeds size limit"));
    }
    validate_pending(previous, io::ErrorKind::InvalidInput)?;
    validate_pending(next, io::ErrorKind::InvalidInput)?;
    let payload = previous_payload(previous);
    let mut pack = Pack::new(MAX_JOURNAL_PAYLOAD);
    let mut encode = |blob: &Blob| match blob {
        Blob::Local { data, digest } => match payload.get(&(*digest, blob.size())) {
            Some(previous) if same_blob(previous, blob) => Ok(Span {
                revision: 0,
                offset: PREVIOUS_OFFSET,
                size: blob.size(),
                digest: *digest,
            }),
            Some(_) => Err(invalid_input(
                "conflicting bytes for previous journal digest",
            )),
            None => pack.push(data, *digest, 0),
        },
        Blob::Stored(span) => Ok(*span),
        Blob::Chunks { .. } => Err(invalid_input("nested journal chunks")),
    };
    let base = snapshot_delta(&previous.base.tree, &next.base, &mut encode)?;
    let local = tree_delta(&previous.local, &next.local, &mut encode)?;
    let attempt = next
        .attempt
        .as_ref()
        .map(|snapshot| snapshot_delta(attempt_baseline(previous), snapshot, &mut encode))
        .transpose()?;
    let delta = Delta {
        identity: identity.to_owned(),
        base,
        local,
        attempt,
    };
    let offset = pack.data.len();
    serde_json::to_writer(
        IndexWriter {
            data: &mut pack.data,
            remaining: MAX_JOURNAL_BYTES - TRAILER_BYTES - offset,
        },
        &delta,
    )
    .map_err(|error| {
        let kind = if error.io_error_kind() == Some(io::ErrorKind::InvalidInput) {
            io::ErrorKind::FileTooLarge
        } else {
            io::ErrorKind::InvalidInput
        };
        io::Error::new(kind, error)
    })?;
    let size = (pack.data.len() - offset) as u64;
    pack.data.extend_from_slice(&size.to_le_bytes());
    Ok(pack.data)
}

/// Reconstructs the pending state using its previous durable state and a delta.
pub fn decode_delta(identity: &str, previous: &Pending, bytes: &[u8]) -> io::Result<Pending> {
    if bytes.len() > MAX_JOURNAL_BYTES {
        return Err(invalid_data("journal delta exceeds size limit"));
    }
    let index_size = read_index_size(bytes, MAX_JOURNAL_BYTES - TRAILER_BYTES)?;
    let data_length = bytes
        .len()
        .checked_sub(index_size)
        .filter(|size| *size <= MAX_JOURNAL_PAYLOAD)
        .ok_or_else(|| invalid_data("invalid journal delta payload size"))?;
    let delta: Delta = read_index(bytes, index_size)?;
    if delta.identity != identity || identity.len() > MAX_IDENTITY_BYTES {
        return Err(invalid_data("journal belongs to another project"));
    }
    validate_pending(previous, io::ErrorKind::InvalidData)?;
    let payload = previous_payload(previous);
    let mut data = LocalData {
        data: &bytes[..data_length],
        consumed: 0,
        files: HashMap::new(),
    };
    let mut decode = |span: Span| {
        if span.revision == 0 && span.offset == PREVIOUS_OFFSET {
            return payload
                .get(&(span.digest, span.size))
                .map(|blob| (*blob).clone())
                .ok_or_else(|| invalid_data("journal delta references missing previous bytes"));
        }
        data.read(span, u64::MAX)
    };
    let base = apply_snapshot(&previous.base.tree, delta.base, &mut decode)?;
    let local = apply_tree(&previous.local, delta.local, &mut decode)?;
    let attempt = delta
        .attempt
        .map(|change| apply_snapshot(attempt_baseline(previous), change, &mut decode))
        .transpose()?;
    if data.consumed != data_length as u64 {
        return Err(invalid_data("journal delta payload has unreferenced bytes"));
    }
    let pending = Pending {
        base,
        local,
        attempt,
    };
    validate_pending(&pending, io::ErrorKind::InvalidData)?;
    Ok(pending)
}

fn attempt_baseline(previous: &Pending) -> &Tree {
    previous
        .attempt
        .as_ref()
        .map_or(&previous.local, |attempt| &attempt.tree)
}

fn validate_pending(pending: &Pending, kind: io::ErrorKind) -> io::Result<()> {
    let mut latest = pending.base.revision;
    for (snapshot, allow_empty) in std::iter::once((&pending.base, true))
        .chain(pending.attempt.iter().map(|snapshot| (snapshot, false)))
    {
        check_snapshot(
            snapshot.revision,
            &snapshot.author,
            snapshot.tree.is_empty(),
            allow_empty,
        )
        .map_err(|error| io::Error::new(kind, error))?;
        validate_journal_tree(&snapshot.tree, snapshot.revision, kind)?;
        latest = latest.max(snapshot.revision);
    }
    validate_journal_tree(&pending.local, latest, kind)
}

fn files(tree: &Tree) -> impl Iterator<Item = &Blob> {
    tree.values().filter_map(|entry| match entry {
        Entry::File { blob, .. } => Some(blob),
        Entry::Directory => None,
    })
}

fn validate_journal_tree(tree: &Tree, latest: u64, kind: io::ErrorKind) -> io::Result<()> {
    validate_tree(tree).map_err(|error| io::Error::new(kind, error))?;
    for part in files(tree).flat_map(Blob::parts) {
        if matches!(part, Blob::Stored(span) if span.revision > latest) {
            return Err(io::Error::new(
                kind,
                "journal span references a future revision",
            ));
        }
    }
    Ok(())
}

fn previous_payload(previous: &Pending) -> HashMap<([u8; 32], u64), &Blob> {
    std::iter::once(&previous.base.tree)
        .chain(std::iter::once(&previous.local))
        .chain(previous.attempt.iter().map(|attempt| &attempt.tree))
        .flat_map(files)
        .flat_map(Blob::parts)
        .filter_map(|part| match part {
            Blob::Local { .. } => Some(((part.digest(), part.size()), part)),
            _ => None,
        })
        .collect()
}

fn snapshot_delta(
    old: &Tree,
    next: &Snapshot,
    encode: &mut impl FnMut(&Blob) -> io::Result<Span>,
) -> io::Result<SnapshotDelta> {
    Ok(SnapshotDelta {
        revision: next.revision,
        author: next.author.clone(),
        changes: tree_delta(old, &next.tree, encode)?,
    })
}

fn tree_delta(
    old: &Tree,
    next: &Tree,
    encode: &mut impl FnMut(&Blob) -> io::Result<Span>,
) -> io::Result<Changes> {
    let mut previous = old.iter().peekable();
    let mut removals = Vec::new();
    let mut updates = Vec::new();
    for (path, entry) in next {
        while let Some((removed, _)) = previous.next_if(|(removed, _)| *removed < path) {
            removals.push((removed.clone(), Change::Remove));
        }
        let matching = previous
            .next_if(|(previous_path, _)| *previous_path == path)
            .map(|(_, entry)| entry);
        if !matching.is_some_and(|old_entry| same_entry(old_entry, entry)) {
            updates.push((path.clone(), entry_delta(matching, entry, encode)?));
        }
    }
    removals.extend(previous.map(|(path, _)| (path.clone(), Change::Remove)));
    removals.append(&mut updates);
    Ok(removals)
}

fn entry_delta(
    previous: Option<&Entry>,
    next: &Entry,
    encode: &mut impl FnMut(&Blob) -> io::Result<Span>,
) -> io::Result<Change> {
    if let (
        Some(Entry::File {
            blob: Blob::Chunks { parts: old, .. },
            ..
        }),
        Entry::File {
            blob: blob @ Blob::Chunks { parts, .. },
            executable,
        },
    ) = (previous, next)
    {
        if chunks_blob(parts.to_vec())?.digest() != blob.digest() {
            return Err(invalid_input("invalid chunked file digest"));
        }
        let mut changed = Vec::new();
        for (index, part) in parts.iter().enumerate() {
            if !old.get(index).is_some_and(|old| same_blob(old, part)) {
                changed.push((index, encode(part)?.into()));
            }
        }
        return Ok(Change::Patch {
            length: parts.len(),
            executable: *executable,
            parts: changed,
        });
    }
    Ok(Change::Set(encode_entry(next, encode)?))
}

fn same_entry(left: &Entry, right: &Entry) -> bool {
    match (left, right) {
        (Entry::Directory, Entry::Directory) => true,
        (
            Entry::File {
                blob: left,
                executable: left_mode,
            },
            Entry::File {
                blob: right,
                executable: right_mode,
            },
        ) => left_mode == right_mode && same_blob(left, right),
        _ => false,
    }
}

fn same_blob(left: &Blob, right: &Blob) -> bool {
    match (left, right) {
        (Blob::Stored(left), Blob::Stored(right)) => left == right,
        (
            Blob::Local {
                data: left,
                digest: left_digest,
            },
            Blob::Local {
                data: right,
                digest: right_digest,
            },
        ) => left_digest == right_digest && (Arc::ptr_eq(left, right) || *left == *right),
        (
            Blob::Chunks {
                parts: left_parts, ..
            },
            Blob::Chunks {
                parts: right_parts, ..
            },
        ) => {
            left.digest() == right.digest()
                && (Arc::ptr_eq(left_parts, right_parts)
                    || (left_parts.len() == right_parts.len()
                        && left_parts
                            .iter()
                            .zip(right_parts.iter())
                            .all(|(left, right)| same_blob(left, right))))
        }
        _ => false,
    }
}

fn apply_snapshot(
    old: &Tree,
    delta: SnapshotDelta,
    decode: &mut impl FnMut(Span) -> io::Result<Blob>,
) -> io::Result<Snapshot> {
    Ok(Snapshot {
        revision: delta.revision,
        author: delta.author,
        tree: apply_tree(old, delta.changes, decode)?,
    })
}

fn apply_tree(
    old: &Tree,
    changes: Changes,
    decode: &mut impl FnMut(Span) -> io::Result<Blob>,
) -> io::Result<Tree> {
    let mut paths = HashSet::with_capacity(changes.len());
    let mut tree = old.clone();
    for (path, change) in changes {
        validate_path(&path).map_err(|error| io::Error::new(io::ErrorKind::InvalidData, error))?;
        if !paths.insert(path.clone()) {
            return Err(invalid_data("duplicate journal delta project path"));
        }
        let entry = match change {
            Change::Remove => {
                if tree.remove(&path).is_none() {
                    return Err(invalid_data("journal delta removes a missing path"));
                }
                continue;
            }
            Change::Set(entry) => decode_entry(entry, &mut *decode)?,
            Change::Patch {
                length,
                executable,
                parts,
            } => Entry::File {
                blob: patch_file(tree.get(&path), length, parts, decode)?,
                executable,
            },
        };
        tree.insert(path, entry);
    }
    Ok(tree)
}

fn patch_file(
    entry: Option<&Entry>,
    length: usize,
    changes: Vec<(usize, WireSpan)>,
    decode: &mut impl FnMut(Span) -> io::Result<Blob>,
) -> io::Result<Blob> {
    let Some(Entry::File {
        blob: Blob::Chunks { parts, .. },
        ..
    }) = entry
    else {
        return Err(invalid_data("journal delta patch requires a chunked file"));
    };
    if !(2..=MAX_FILE_CHUNKS).contains(&length) {
        return Err(invalid_data("invalid journal delta chunk count"));
    }
    let mut changed = changes.into_iter().peekable();
    let mut next = Vec::with_capacity(length);
    for index in 0..length {
        let part = match changed.next_if(|(changed, _)| *changed == index) {
            Some((_, span)) => {
                if span.size == 0
                    || span.size > CHUNK_BYTES as u64
                    || (index + 1 < length && span.size != CHUNK_BYTES as u64)
                {
                    return Err(invalid_data("invalid journal delta chunk size"));
                }
                decode(span.into())?
            }
            None => parts
                .get(index)
                .cloned()
                .ok_or_else(|| invalid_data("missing chunk in journal delta patch"))?,
        };
        next.push(part);
    }
    if changed.next().is_some() {
        return Err(invalid_data("invalid journal delta chunk order or index"));
    }
    chunks_blob(next).map_err(|error| io::Error::new(io::ErrorKind::InvalidData, error))
}

fn read_changes<'a, D: serde::Deserializer<'a>>(deserializer: D) -> Result<Changes, D::Error> {
    struct Entries;
    impl<'a> serde::de::Visitor<'a> for Entries {
        type Value = Changes;

        fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            formatter.write_str("a bounded list of journal delta paths")
        }

        fn visit_seq<A: serde::de::SeqAccess<'a>>(self, mut seq: A) -> Result<Changes, A::Error> {
            let mut entries = Vec::new();
            let mut chunks = 0;
            while let Some((path, change)) = seq.next_element::<(String, Change)>()? {
                chunks += match &change {
                    Change::Set(WireEntry::Chunks { spans, .. }) => spans.len(),
                    Change::Patch { length, parts, .. }
                        if (2..=MAX_FILE_CHUNKS).contains(length) && parts.len() <= *length =>
                    {
                        *length
                    }
                    Change::Patch { .. } => {
                        return Err(serde::de::Error::custom("invalid delta chunk count"));
                    }
                    _ => 0,
                };
                if entries.len() == 2 * MAX_ENTRIES
                    || chunks > MAX_CHUNKS
                    || path.len() > MAX_PATH_BYTES
                {
                    return Err(serde::de::Error::custom(
                        "journal delta exceeds structural limits",
                    ));
                }
                entries.push((path, change));
            }
            Ok(entries)
        }
    }
    deserializer.deserialize_seq(Entries)
}

fn read_parts<'a, D: serde::Deserializer<'a>>(
    deserializer: D,
) -> Result<Vec<(usize, WireSpan)>, D::Error> {
    struct Parts;
    impl<'a> serde::de::Visitor<'a> for Parts {
        type Value = Vec<(usize, WireSpan)>;

        fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            formatter.write_str("a bounded list of changed chunk indexes")
        }

        fn visit_seq<A: serde::de::SeqAccess<'a>>(
            self,
            mut seq: A,
        ) -> Result<Self::Value, A::Error> {
            let mut parts = Vec::new();
            while let Some(part) = seq.next_element()? {
                if parts.len() == MAX_FILE_CHUNKS {
                    return Err(serde::de::Error::invalid_length(parts.len() + 1, &self));
                }
                parts.push(part);
            }
            Ok(parts)
        }
    }
    deserializer.deserialize_seq(Parts)
}

#[cfg(test)]
mod tests {
    use super::*;
    use nessa_storage_project::local_blob;

    const IDENTITY: &str = "project-key";

    fn file(blob: Blob) -> Entry {
        Entry::File {
            blob,
            executable: false,
        }
    }

    fn empty() -> Pending {
        Pending {
            base: Snapshot::empty(),
            local: Tree::new(),
            attempt: None,
        }
    }

    fn payload_size(bytes: &[u8]) -> usize {
        bytes.len() - read_index_size(bytes, MAX_JOURNAL_BYTES).unwrap()
    }

    fn assert_exact(actual: &Tree, expected: &Tree) {
        assert_eq!(actual.len(), expected.len());
        for (path, entry) in expected {
            assert!(same_entry(&actual[path], entry), "mismatched {path}");
        }
    }

    #[test]
    fn spec_chunk_005_delta() {
        let unchanged = local_blob(vec![1; CHUNK_BYTES]);
        let changed = local_blob(vec![2; CHUNK_BYTES]);
        let tail = local_blob(vec![3]);
        let mut previous = empty();
        previous.local.insert(
            "alpha".into(),
            file(
                chunks_blob(
                    vec![unchanged.clone(); 64]
                        .into_iter()
                        .chain([tail.clone()])
                        .collect(),
                )
                .unwrap(),
            ),
        );
        let mut next = previous.clone();
        let Entry::File { blob, .. } = &previous.local["alpha"] else {
            panic!("missing file")
        };
        let mut parts = blob.parts().to_vec();
        parts[32] = changed.clone();
        next.local
            .insert("alpha".into(), file(chunks_blob(parts).unwrap()));
        next.local.insert("beta".into(), file(changed));
        let delta = encode_delta(IDENTITY, &previous, &next).unwrap();
        assert_eq!(payload_size(&delta), CHUNK_BYTES);
        assert!(delta.len() < CHUNK_BYTES + 1024);
        let actual = decode_delta(IDENTITY, &previous, &delta).unwrap();
        assert_exact(&actual.local, &next.local);
    }

    #[test]
    fn spec_chunk_005_attempt() {
        let mut previous = empty();
        let piece = local_blob(vec![44; CHUNK_BYTES]);
        previous.local.insert("file".into(), file(piece.clone()));
        let mut captured = previous.clone();
        captured.attempt = Some(Snapshot {
            revision: 1,
            author: "author".into(),
            tree: Tree::from([("renamed".into(), file(piece.clone()))]),
        });
        let bytes = encode_delta(IDENTITY, &previous, &captured).unwrap();
        assert_eq!(payload_size(&bytes), 0);
        let actual = decode_delta(IDENTITY, &previous, &bytes).unwrap();
        assert_eq!(actual.attempt, captured.attempt);
        assert_exact(&actual.local, &captured.local);

        let stored = Blob::Stored(Span {
            revision: 1,
            offset: 43,
            size: piece.size(),
            digest: piece.digest(),
        });
        let mut published = actual.clone();
        published.base = Snapshot {
            revision: 1,
            author: "author".into(),
            tree: Tree::from([("renamed".into(), file(stored.clone()))]),
        };
        published.local.insert("file".into(), file(stored));
        published.attempt = None;
        let bytes = encode_delta(IDENTITY, &actual, &published).unwrap();
        assert_eq!(payload_size(&bytes), 0);
        let replay = decode_delta(IDENTITY, &actual, &bytes).unwrap();
        assert_eq!(replay, published);
        assert_exact(&replay.base.tree, &published.base.tree);
        assert_exact(&replay.local, &published.local);
    }

    #[test]
    fn spec_chunk_005_deletion() {
        let mut previous = empty();
        previous.local.insert("dir".into(), Entry::Directory);
        previous
            .local
            .insert("dir/file".into(), file(local_blob(vec![1])));
        let next = empty();
        let bytes = encode_delta(IDENTITY, &previous, &next).unwrap();
        assert_eq!(payload_size(&bytes), 0);
        assert_eq!(decode_delta(IDENTITY, &previous, &bytes).unwrap(), next);
        assert_eq!(
            decode_delta(IDENTITY, &next, &bytes).unwrap_err().kind(),
            io::ErrorKind::InvalidData
        );
    }

    #[test]
    fn spec_chunk_005_corrupt() {
        let previous = empty();
        let mut next = previous.clone();
        next.local
            .insert("file".into(), file(local_blob(vec![1, 2, 3])));
        let mut bytes = encode_delta(IDENTITY, &previous, &next).unwrap();
        bytes[2] ^= 1;
        assert_eq!(
            decode_delta(IDENTITY, &previous, &bytes)
                .unwrap_err()
                .kind(),
            io::ErrorKind::InvalidData
        );
        let bytes = encode_delta(
            IDENTITY,
            &next,
            &Pending {
                base: next.base.clone(),
                local: Tree::from([("renamed".into(), next.local["file"].clone())]),
                attempt: None,
            },
        )
        .unwrap();
        let mut wrong_previous = next;
        wrong_previous
            .local
            .insert("file".into(), file(local_blob(vec![4, 5, 6])));
        assert_eq!(
            decode_delta(IDENTITY, &wrong_previous, &bytes)
                .unwrap_err()
                .kind(),
            io::ErrorKind::InvalidData
        );
    }
}
