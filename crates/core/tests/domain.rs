use nessa_storage_core::{BlockLayout, DomainError, ObjectLocation, validate_filename};
use std::num::NonZeroUsize;

#[test]
fn prop_read_001() {
    let values = (0..=32).chain((u64::MAX - 32)..=u64::MAX);
    let lengths = (0..=32).chain((usize::MAX - 32)..=usize::MAX);
    for size in values.clone() {
        let layout = BlockLayout::new(size, NonZeroUsize::new(8).unwrap());
        for offset in values.clone() {
            for length in lengths.clone() {
                let expected_start = offset.min(size);
                let expected_end = (u128::from(offset) + length as u128).min(u128::from(size));
                assert_eq!(
                    layout.clip_read(offset, length),
                    expected_start..expected_end as u64,
                    "size={size} offset={offset} length={length}",
                );
            }
        }
    }
}

#[test]
fn spec_read_006_literal_key() {
    let location: ObjectLocation = "s3://Media.example-1/folder//a %2F+?v=1#雪"
        .parse()
        .unwrap();
    assert_eq!(location.bucket(), "Media.example-1");
    assert_eq!(location.key(), "folder//a %2F+?v=1#雪");
    assert_eq!(location.filename().unwrap(), "a %2F+?v=1#雪");
    assert_eq!(
        "https://bucket/key".parse::<ObjectLocation>(),
        Err(DomainError::InvalidObjectUri)
    );
    assert_eq!(
        "s3://b ucket/key".parse::<ObjectLocation>(),
        Err(DomainError::InvalidBucket)
    );
    for uri in ["s3://bucket/", "s3://bucket/with\0nul"] {
        assert_eq!(uri.parse::<ObjectLocation>(), Err(DomainError::InvalidKey));
    }
}

#[test]
fn spec_read_006_unsafe_name() {
    for name in ["", ".", "..", "a/b", "a\0b"] {
        assert_eq!(validate_filename(name), Err(DomainError::InvalidFilename));
    }

    for key in ["folder/", "folder/.", "folder/.."] {
        let location: ObjectLocation = format!("s3://bucket/{key}").parse().unwrap();
        assert_eq!(location.key(), key);
        assert_eq!(location.filename(), Err(DomainError::InvalidFilename));
    }
}

#[test]
fn spec_read_006_unicode_limit() {
    let key = "é".repeat(512);
    let location: ObjectLocation = format!("s3://bucket/{key}").parse().unwrap();
    assert_eq!(location.key(), key);
    assert_eq!(
        format!("s3://bucket/{key}a").parse::<ObjectLocation>(),
        Err(DomainError::InvalidKey)
    );

    let name = format!("{}a", "é".repeat(127));
    let location: ObjectLocation = format!("s3://bucket/folder/{name}").parse().unwrap();
    assert_eq!(validate_filename(&name), Ok(()));
    assert_eq!(location.filename(), Ok(name.as_str()));

    let name = format!("{name}a");
    let location: ObjectLocation = format!("s3://bucket/folder/{name}").parse().unwrap();
    assert_eq!(validate_filename(&name), Err(DomainError::InvalidFilename));
    assert_eq!(location.filename(), Err(DomainError::InvalidFilename));
}
