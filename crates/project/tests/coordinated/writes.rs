use std::sync::Barrier;
use std::thread;

use nessa_storage_project::CHUNK_BYTES;
use nessa_storage_project::coordinated::{Access, Client, ROOT, Request, Response};

use super::fixture::{File, Fixture, READ_WRITE, attr};

#[test]
fn spec_coord_001_offsets() {
    let coordinator = Fixture::default().start();
    let left = coordinator.connect().unwrap();
    let right = coordinator.connect().unwrap();
    let first = File::create(&left, ROOT, "shared");
    let second = File::open(&right, first.ino, READ_WRITE);
    let start = Barrier::new(2);

    thread::scope(|scope| {
        scope.spawn(|| {
            start.wait();
            first.write(&left, 2, b"left");
        });
        start.wait();
        second.write(&right, 8, b"right");
    });

    let expected = b"\0\0left\0\0right";
    assert_eq!(first.read(&left, 32), expected);
    assert_eq!(second.read(&right, 32), expected);
    assert_eq!(
        right.call(&Request::Read {
            ino: second.ino,
            handle: second.handle,
            offset: 4,
            size: 6,
        }),
        Ok(Response::Data(b"ft\0\0ri".to_vec()))
    );
}

#[test]
fn spec_coord_001_overwrite() {
    let coordinator = Fixture::default().start();
    let left = coordinator.connect().unwrap();
    let right = coordinator.connect().unwrap();
    let first = File::create(&left, ROOT, "shared");
    let second = File::open(&right, first.ino, READ_WRITE);
    let before = first.attr(&left);
    first.write(&left, 0, b"abcdefgh");
    assert_eq!(second.read(&right, 32), b"abcdefgh");
    second.write(&right, 1, b"XXXX");
    first.write(&left, 3, b"YYY");
    assert_eq!(second.read(&right, 32), b"aXXYYYgh");
    first.write(&left, 3, b"YYY");
    second.write(&right, 1, b"XXXX");
    assert_eq!(first.read(&left, 32), b"aXXXXYgh");
    assert!(second.attr(&right).generation > before.generation);

    let start = Barrier::new(2);
    thread::scope(|scope| {
        scope.spawn(|| {
            start.wait();
            first.write(&left, 1, b"11111");
        });
        start.wait();
        second.write(&right, 2, b"2222");
    });
    let result = first.read(&left, 32);
    assert!(result == b"a11111gh" || result == b"a12222gh", "{result:?}");
    assert_eq!(second.read(&right, 32), result);
}

#[test]
fn spec_coord_001_append() {
    for prefix_len in [0, CHUNK_BYTES - 3] {
        let coordinator = Fixture::default().start();
        let left = coordinator.connect().unwrap();
        let right = coordinator.connect().unwrap();
        let seed = File::create(&left, ROOT, "records");
        let prefix = vec![0xaa; prefix_len];
        if !prefix.is_empty() {
            seed.write(&left, 0, &prefix);
        }
        let first = File::open(&left, seed.ino, READ_WRITE);
        let second = File::open(&right, seed.ino, READ_WRITE);
        let start = Barrier::new(2);

        thread::scope(|scope| {
            scope.spawn(|| {
                start.wait();
                for id in 1..=8 {
                    first.append(&left, &[id; 8]);
                }
            });
            start.wait();
            for id in 9..=16 {
                second.append(&right, &[id; 8]);
            }
        });

        let mut data = second.read(&right, (prefix_len + 129) as u32);
        assert_eq!(seed.read(&left, (prefix_len + 129) as u32), data);
        assert_eq!(data.len(), prefix_len + 128);
        let (actual_prefix, records) = data.split_at(prefix_len);
        assert_eq!(actual_prefix, prefix);
        let (records, remainder) = records.as_chunks::<8>();
        assert!(remainder.is_empty());
        let mut actual = records.to_vec();
        actual.sort_unstable();
        let expected: Vec<[u8; 8]> = (1..=16).map(|id| [id; 8]).collect();
        assert_eq!(actual, expected);
        for id in [1, 9] {
            let from_one_writer = records
                .iter()
                .map(|record| record[0])
                .filter(|record| (id..id + 8).contains(record));
            assert!(from_one_writer.eq(id..id + 8));
        }

        second.write(&right, 0, b"!");
        data[0] = b'!';
        assert_eq!(first.read(&left, (prefix_len + 129) as u32), data);
    }
}

#[test]
fn spec_coord_001_truncate() {
    let coordinator = Fixture::default().start();
    let left = coordinator.connect().unwrap();
    let right = coordinator.connect().unwrap();
    let first = File::create(&left, ROOT, "shared");
    let second = File::open(&right, first.ino, READ_WRITE);
    first.write(&left, 0, b"abcdefgh");

    let truncating = File::open(
        &right,
        first.ino,
        Access {
            truncate: true,
            ..READ_WRITE
        },
    );
    assert!(first.read(&left, 32).is_empty());
    assert!(second.read(&right, 32).is_empty());
    first.write(&left, 0, b"hello");
    let resized = attr(
        &right,
        &Request::SetAttr {
            ino: truncating.ino,
            handle: Some(truncating.handle),
            size: Some(2),
            executable: None,
        },
    );
    assert_eq!(resized.size, 2);
    assert_eq!(first.read(&left, 32), b"he");
    second.write(&right, 4, b"!");
    assert_eq!(first.read(&left, 32), b"he\0\0!");
}
