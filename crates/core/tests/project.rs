use std::sync::Arc;

use nessa_storage_core::project::{
    Blob, CHUNK_BYTES, Entry, MAX_CHUNKS, MAX_ENTRIES, MAX_FILE_BYTES, MAX_PATH_BYTES,
    MAX_PENDING_BYTES, MAX_WHOLE_BYTES, ProjectError, Span, Tree, TreeUsage, merge, merge_file,
    validate_author, validate_blob, validate_path, validate_tree,
};

fn stored(byte: u8) -> Entry {
    Entry::File {
        blob: Blob::Stored(Span {
            revision: 1,
            offset: 0,
            size: 1,
            digest: [byte; 32],
        }),
        executable: false,
    }
}

fn local(byte: u8) -> Entry {
    Entry::File {
        blob: Blob::Local {
            data: Arc::from([byte]),
            digest: [byte; 32],
        },
        executable: false,
    }
}

fn tree<const N: usize>(entries: [(&str, Entry); N]) -> Tree {
    entries
        .into_iter()
        .map(|(path, entry)| (path.to_owned(), entry))
        .collect()
}

#[test]
fn spec_project_001_invalid_path() {
    for path in [
        "", ".", "..", "/root", "a/", "a//b", "a/./b", "a/../b", "a\0b",
    ] {
        assert_eq!(
            validate_path(path),
            Err(ProjectError::InvalidPath(path.into()))
        );
    }
    for path in ["source/.gitignore", "spaces here/é.txt", "ok..."] {
        validate_path(path).unwrap();
    }
    for author in [
        "",
        ".",
        "..",
        "has space",
        "has/slash",
        "é",
        &"a".repeat(33),
    ] {
        assert_eq!(validate_author(author), Err(ProjectError::InvalidAuthor));
    }
    validate_author("Agent.01_-").unwrap();
    validate_author(&"a".repeat(32)).unwrap();
}

#[test]
fn spec_project_001_invalid_tree() {
    for invalid in [
        tree([("dir/file", stored(1))]),
        tree([("dir", stored(1)), ("dir/file", stored(2))]),
    ] {
        assert_eq!(
            validate_tree(&invalid),
            Err(ProjectError::MissingDirectory("dir/file".into()))
        );
    }
    validate_tree(&tree([("dir", Entry::Directory), ("dir/file", stored(2))])).unwrap();

    for (revision, offset, size) in [
        (0, 0, 1),
        (1, u64::MAX, 1),
        (1, MAX_PENDING_BYTES as u64, 1),
    ] {
        let file = Entry::File {
            blob: Blob::Stored(Span {
                revision,
                offset,
                size,
                digest: [1; 32],
            }),
            executable: false,
        };
        assert_eq!(
            validate_tree(&tree([("file", file)])),
            Err(ProjectError::InvalidSpan("file".into()))
        );
    }
}

#[test]
fn tree_with_valid_siblings_reports_invalid_paths_before_missing_parents() {
    let siblings = tree([
        ("root", Entry::Directory),
        ("root/a", stored(1)),
        ("root/b", stored(2)),
    ]);
    for path in ["root/c\0", "root/c/..", "root/c//leaf", "root/b/c\0"] {
        let mut entries = siblings.clone();
        entries.insert(path.into(), stored(3));
        let expected = Err(ProjectError::InvalidPath(path.into()));
        assert_eq!(validate_path(path), expected);
        assert_eq!(validate_tree(&entries), expected);
    }

    for path in ["root/b/leaf", "root/c/leaf"] {
        let mut entries = siblings.clone();
        entries.insert(path.into(), stored(3));
        validate_path(path).unwrap();
        assert_eq!(
            validate_tree(&entries),
            Err(ProjectError::MissingDirectory(path.into()))
        );
    }

    let mut entries = siblings;
    entries.insert("root/c\0".into(), Entry::Directory);
    entries.insert("root/c\0/leaf".into(), stored(3));
    assert_eq!(
        validate_tree(&entries),
        Err(ProjectError::InvalidPath("root/c\0".into()))
    );
}

#[test]
fn sibling_leaves_still_obey_the_total_path_length_limit() {
    let mut entries = Tree::new();
    let mut parent = String::new();
    for component in ["a", "b", "c", "d"] {
        if !parent.is_empty() {
            parent.push('/');
        }
        parent.push_str(&component.repeat(250));
        entries.insert(parent.clone(), Entry::Directory);
    }
    let leaf_limit = MAX_PATH_BYTES - parent.len() - 1;
    let valid = format!("{parent}/{}", "a".repeat(leaf_limit));
    entries.insert(valid, stored(1));
    validate_tree(&entries).unwrap();

    let invalid = format!("{parent}/{}", "b".repeat(leaf_limit + 1));
    entries.insert(invalid.clone(), stored(2));
    assert_eq!(
        validate_tree(&entries),
        Err(ProjectError::InvalidPath(invalid))
    );
}

#[test]
fn spec_project_001_bounds() {
    let long_component = "é".repeat(128);
    assert_eq!(
        validate_path(&long_component),
        Err(ProjectError::InvalidPath(long_component))
    );
    let path = [
        "a".repeat(255),
        "b".repeat(255),
        "c".repeat(255),
        "d".repeat(255),
    ]
    .join("/");
    assert_eq!(path.len(), MAX_PATH_BYTES - 1);
    validate_path(&path).unwrap();
    let at_limit = format!("{}/{}", &path[..MAX_PATH_BYTES - 2], "d");
    assert_eq!(at_limit.len(), MAX_PATH_BYTES);
    validate_path(&at_limit).unwrap();
    let beyond_limit = format!("{at_limit}d");
    assert_eq!(
        validate_path(&beyond_limit),
        Err(ProjectError::InvalidPath(beyond_limit))
    );

    assert_eq!(MAX_ENTRIES, 20_480);
    let mut entries: Tree = (0..MAX_ENTRIES)
        .map(|number| (number.to_string(), Entry::Directory))
        .collect();
    validate_tree(&entries).unwrap();
    entries.insert("extra".into(), Entry::Directory);
    assert_eq!(validate_tree(&entries), Err(ProjectError::TooManyEntries));

    let file = Entry::File {
        blob: Blob::Local {
            data: Arc::from(vec![1; MAX_WHOLE_BYTES]),
            digest: [1; 32],
        },
        executable: false,
    };
    let mut pending = tree([("a", file.clone()), ("b", file)]);
    validate_tree(&pending).unwrap();
    pending.insert("c".into(), local(1));
    assert_eq!(validate_tree(&pending), Err(ProjectError::PendingTooLarge));

    let too_large = Entry::File {
        blob: Blob::Stored(Span {
            revision: 1,
            offset: 0,
            size: MAX_WHOLE_BYTES as u64 + 1,
            digest: [1; 32],
        }),
        executable: false,
    };
    assert_eq!(
        validate_tree(&tree([("file", too_large)])),
        Err(ProjectError::FileTooLarge("file".into()))
    );
}

#[test]
fn spec_project_002_disjoint() {
    let base = tree([("a", stored(1)), ("b", stored(2)), ("c", stored(3))]);
    let ours = tree([("a", local(4)), ("b", stored(2))]);
    let theirs = tree([("a", stored(1)), ("b", stored(5))]);
    let result = merge(&base, &ours, &theirs, "alice").unwrap();
    assert_eq!(result.tree, tree([("a", local(4)), ("b", stored(5))]));
    assert!(result.conflicts.is_empty());

    let ours = tree([("a", local(4))]);
    let theirs = tree([("a", stored(4))]);
    let result = merge(&base, &ours, &theirs, "alice").unwrap();
    assert_eq!(result.tree, theirs);
    assert!(matches!(
        result.tree.get("a"),
        Some(Entry::File {
            blob: Blob::Stored(_),
            ..
        })
    ));
    assert!(result.conflicts.is_empty());
}

#[test]
fn spec_project_002_same_file() {
    let base = tree([("main.rs", stored(1))]);
    let ours = tree([("main.rs", local(2))]);
    let theirs = tree([("main.rs", stored(3))]);
    let result = merge(&base, &ours, &theirs, "bob").unwrap();
    assert_eq!(
        result.tree,
        tree([("main.rs", stored(3)), ("main.rs.conflict-bob", local(2))])
    );
    assert_eq!(result.conflicts, ["main.rs.conflict-bob"]);
    assert_eq!(result, merge(&base, &ours, &theirs, "bob").unwrap());
}

#[test]
fn spec_project_002_edit_delete() {
    let base = tree([("main.rs", stored(1))]);
    let edited = tree([("main.rs", local(2))]);
    let deleted = Tree::new();

    let result = merge(&base, &edited, &deleted, "bob").unwrap();
    assert_eq!(result.tree, tree([("main.rs.conflict-bob", local(2))]));
    assert_eq!(result.conflicts, ["main.rs.conflict-bob"]);

    let result = merge(&base, &deleted, &edited, "bob").unwrap();
    assert_eq!(result.tree, edited);
    assert!(result.conflicts.is_empty());
}

#[test]
fn spec_project_002_collision() {
    let base = tree([("main.rs", stored(1)), ("main.rs.conflict-bob", stored(2))]);
    let mut ours = base.clone();
    ours.insert("main.rs".into(), local(3));
    ours.insert("main.rs.conflict-bob-2".into(), local(4));
    let mut theirs = base.clone();
    theirs.insert("main.rs".into(), stored(5));
    theirs.insert("main.rs.conflict-bob-3".into(), stored(6));

    let result = merge(&base, &ours, &theirs, "bob").unwrap();
    assert_eq!(result.conflicts, ["main.rs.conflict-bob-4"]);
    assert_eq!(
        result.tree,
        tree([
            ("main.rs", stored(5)),
            ("main.rs.conflict-bob", stored(2)),
            ("main.rs.conflict-bob-2", local(4)),
            ("main.rs.conflict-bob-3", stored(6)),
            ("main.rs.conflict-bob-4", local(3)),
        ])
    );

    let mut base = Tree::new();
    let mut ours = Tree::new();
    let mut theirs = Tree::new();
    for suffix in 'a'..='z' {
        let path = format!("{}{suffix}", "界".repeat(84));
        base.insert(path.clone(), stored(1));
        ours.insert(path.clone(), local(suffix as u8));
        theirs.insert(path, stored(2));
    }
    let result = merge(&base, &ours, &theirs, "bob").unwrap();
    assert_eq!(result.conflicts.len(), 26);
    for (path, byte) in result.conflicts.iter().zip(b'a'..=b'z') {
        validate_path(path).unwrap();
        assert_eq!(result.tree[path], local(byte));
    }
    assert_eq!(result, merge(&base, &ours, &theirs, "bob").unwrap());
}

#[test]
fn spec_project_002_structural() {
    let base = tree([("dir", Entry::Directory), ("dir/file", stored(1))]);
    let edited_child = tree([("dir", Entry::Directory), ("dir/file", stored(2))]);
    let replaced_dir = tree([("dir", local(3))]);
    assert_eq!(
        merge(&base, &replaced_dir, &edited_child, "bob"),
        Err(ProjectError::StructuralConflict("dir/file".into()))
    );
    assert!(matches!(
        merge(&base, &edited_child, &Tree::new(), "bob"),
        Err(ProjectError::StructuralConflict(_))
    ));

    let added_dir = tree([("dir", Entry::Directory)]);
    assert_eq!(
        merge(&Tree::new(), &added_dir, &replaced_dir, "bob"),
        Err(ProjectError::StructuralConflict("dir".into()))
    );
}

#[test]
fn conflict_reports_when_a_sibling_cannot_fit() {
    let mut base = Tree::new();
    let mut directory = String::new();
    for width in [255, 255, 255, 254] {
        if !directory.is_empty() {
            directory.push('/');
        }
        directory.push_str(&"a".repeat(width));
        base.insert(directory.clone(), Entry::Directory);
    }
    let file = format!("{directory}/f");
    assert_eq!(file.len(), MAX_PATH_BYTES);
    base.insert(file.clone(), stored(1));
    let mut ours = base.clone();
    ours.insert(file.clone(), local(2));
    let mut theirs = base.clone();
    theirs.insert(file.clone(), stored(3));

    assert_eq!(
        merge(&base, &ours, &theirs, "bob"),
        Err(ProjectError::ConflictPathTooLong(file.clone()))
    );

    let recovered = merge_file(&base, &ours, &theirs, "bob").unwrap();
    assert_eq!(recovered.conflicts, ["f.conflict-bob"]);
    theirs.insert("f.conflict-bob".into(), local(2));
    assert_eq!(recovered.tree, theirs);
}

#[test]
fn single_file_recovery_preserves_peer_structure() {
    let base = tree([("dir", Entry::Directory), ("dir/main.rs", stored(1))]);
    let mut ours = base.clone();
    ours.insert("dir/main.rs".into(), local(2));

    for mut theirs in [
        Tree::new(),
        tree([("dir", stored(3))]),
        tree([
            ("dir", Entry::Directory),
            ("dir/main.rs", Entry::Directory),
            ("dir/main.rs/child", stored(3)),
        ]),
    ] {
        theirs.insert("main.rs.conflict-bob".into(), stored(4));
        theirs.insert("main.rs.conflict-bob-2".into(), Entry::Directory);
        assert!(matches!(
            merge(&base, &ours, &theirs, "bob"),
            Err(ProjectError::StructuralConflict(_))
        ));
        let recovered = merge_file(&base, &ours, &theirs, "bob").unwrap();
        assert_eq!(recovered.conflicts, ["main.rs.conflict-bob-3"]);
        assert_eq!(recovered, merge_file(&base, &ours, &theirs, "bob").unwrap());
        theirs.insert("main.rs.conflict-bob-3".into(), local(2));
        assert_eq!(recovered.tree, theirs);
    }
}

#[test]
fn recovery_keeps_structural_errors_for_multiple_changes() {
    let base = tree([
        ("dir", Entry::Directory),
        ("dir/main.rs", stored(1)),
        ("other", stored(3)),
    ]);
    let theirs = tree([("dir", stored(4)), ("other", stored(3))]);
    let mut ours = base.clone();
    ours.insert("dir/main.rs".into(), local(2));
    for other in [Some(local(5)), None] {
        if let Some(other) = other {
            ours.insert("other".into(), other);
        } else {
            ours.remove("other");
        }
        let result = merge_file(&base, &ours, &theirs, "bob");
        assert!(matches!(result, Err(ProjectError::StructuralConflict(_))));
    }
}

fn stored_part(byte: u8, size: usize) -> Blob {
    Blob::Stored(Span {
        revision: 1,
        offset: 0,
        size: size as u64,
        digest: [byte; 32],
    })
}

fn chunked(parts: impl Into<Arc<[Blob]>>, size: usize) -> Blob {
    Blob::Chunks {
        parts: parts.into(),
        size: size as u64,
        digest: [0; 32],
    }
}

fn file(blob: Blob) -> Entry {
    Entry::File {
        blob,
        executable: false,
    }
}

#[test]
fn spec_chunk_001_layout() {
    let full = stored_part(1, CHUNK_BYTES);
    let tail = stored_part(2, 3);
    let blob = chunked([full.clone(), tail.clone()], CHUNK_BYTES + 3);
    validate_blob(&blob).unwrap();
    assert_eq!(blob.parts(), [full.clone(), tail.clone()]);
    assert_eq!(blob.size(), CHUNK_BYTES as u64 + 3);
    assert_eq!(blob.digest(), [0; 32]);
    assert_eq!(full.parts(), std::slice::from_ref(&full));
    validate_blob(&stored_part(0, 0)).unwrap();

    let moved = Blob::Stored(Span {
        revision: 2,
        offset: 1,
        size: CHUNK_BYTES as u64,
        digest: [1; 32],
    });
    assert_eq!(blob, chunked([moved, tail], CHUNK_BYTES + 3));
    let base = tree([(
        "file",
        file(chunked(
            [full.clone(), stored_part(1, CHUNK_BYTES)],
            CHUNK_BYTES * 2,
        )),
    )]);
    let ours = tree([(
        "file",
        file(chunked(
            [stored_part(2, CHUNK_BYTES), full.clone()],
            CHUNK_BYTES * 2,
        )),
    )]);
    let theirs = tree([(
        "file",
        file(chunked(
            [full, stored_part(2, CHUNK_BYTES)],
            CHUNK_BYTES * 2,
        )),
    )]);
    let merged = merge(&base, &ours, &theirs, "writer").unwrap();
    assert_eq!(merged.conflicts, ["file.conflict-writer"]);
    assert_eq!(merged.tree["file"], theirs["file"]);
    assert_eq!(merged.tree["file.conflict-writer"], ours["file"]);
}

#[test]
fn spec_chunk_001_invalid_layout() {
    let full = stored_part(1, CHUNK_BYTES);
    let short = stored_part(2, 1);
    let nested = chunked([full.clone(), short.clone()], CHUNK_BYTES);
    for malformed in [
        chunked([], 0),
        chunked([full.clone()], CHUNK_BYTES),
        chunked([short.clone(), full.clone()], CHUNK_BYTES + 1),
        chunked([full.clone(), stored_part(2, 0)], CHUNK_BYTES),
        chunked(
            [full.clone(), stored_part(2, CHUNK_BYTES + 1)],
            CHUNK_BYTES * 2 + 1,
        ),
        chunked([full.clone(), short.clone()], CHUNK_BYTES + 2),
        chunked([nested, short.clone()], CHUNK_BYTES + 1),
    ] {
        assert!(matches!(
            validate_blob(&malformed),
            Err(ProjectError::InvalidLayout(_))
        ));
        assert_eq!(
            validate_tree(&tree([("file", file(malformed))])),
            Err(ProjectError::InvalidLayout("file".into()))
        );
    }

    for span in [
        Span {
            revision: 0,
            offset: 0,
            size: 1,
            digest: [2; 32],
        },
        Span {
            revision: 1,
            offset: u64::MAX,
            size: 1,
            digest: [2; 32],
        },
        Span {
            revision: 1,
            offset: MAX_PENDING_BYTES as u64,
            size: 1,
            digest: [2; 32],
        },
    ] {
        let malformed = chunked([full.clone(), Blob::Stored(span)], CHUNK_BYTES + 1);
        assert!(matches!(
            validate_blob(&malformed),
            Err(ProjectError::InvalidSpan(_))
        ));
    }

    for malformed in [
        chunked([full.clone(), short], MAX_FILE_BYTES + 1),
        chunked(vec![full; MAX_FILE_BYTES / CHUNK_BYTES + 1], MAX_FILE_BYTES),
    ] {
        assert!(matches!(
            validate_blob(&malformed),
            Err(ProjectError::FileTooLarge(_))
        ));
    }
}

#[test]
fn spec_chunk_001_budget() {
    let full = stored_part(1, CHUNK_BYTES);
    let maximum_file = file(chunked(
        vec![full.clone(); MAX_FILE_BYTES / CHUNK_BYTES],
        MAX_FILE_BYTES,
    ));
    let mut stored: Tree = (0..MAX_CHUNKS / (MAX_FILE_BYTES / CHUNK_BYTES))
        .map(|number| (number.to_string(), maximum_file.clone()))
        .collect();
    validate_tree(&stored).unwrap();
    stored.insert("whole".into(), file(stored_part(1, MAX_WHOLE_BYTES)));
    validate_tree(&stored).unwrap();
    stored.insert(
        "extra".into(),
        file(chunked([full.clone(), full.clone()], CHUNK_BYTES * 2)),
    );
    assert_eq!(validate_tree(&stored), Err(ProjectError::TooManyChunks));

    let local_part = Blob::Local {
        data: Arc::from(vec![1; CHUNK_BYTES]),
        digest: [1; 32],
    };
    let mut parts = vec![local_part.clone(); MAX_PENDING_BYTES / CHUNK_BYTES];
    parts.push(local_part);
    assert_eq!(
        validate_blob(&chunked(parts.clone(), MAX_PENDING_BYTES + CHUNK_BYTES)),
        Err(ProjectError::PendingTooLarge)
    );
    *parts.last_mut().unwrap() = full;
    let mixed = chunked(parts, MAX_PENDING_BYTES + CHUNK_BYTES);
    validate_blob(&mixed).unwrap();
    let mut pending = tree([("file", file(mixed))]);
    validate_tree(&pending).unwrap();
    pending.insert("extra".into(), local(1));
    assert_eq!(validate_tree(&pending), Err(ProjectError::PendingTooLarge));
}

#[test]
fn tree_usage_rejects_a_previous_entry_larger_than_the_measured_budget() {
    let empty = TreeUsage::validate(&Tree::new()).unwrap();
    let full = stored_part(1, CHUNK_BYTES);
    let stored_chunks = file(chunked([full.clone(), full], CHUNK_BYTES * 2));
    for previous in [local(1), stored_chunks] {
        let result = empty.replacing("file", Some(&previous), &Entry::Directory);
        assert!(matches!(result, Err(ProjectError::InvalidPreviousEntry(path)) if path == "file"));
    }
}
