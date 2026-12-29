use nessa_storage_core::identity::{INODE_HINT_BIT, ROOT};
use nessa_storage_core::project::MAX_FILE_BYTES;

use super::*;

const ID: u64 = 0x0123_4567_89ab_cdef;
const ACCESS: Access = Access {
    read: true,
    write: true,
    truncate: true,
};
const FILE: Attr = Attr {
    ino: 3,
    kind: Kind::File,
    size: 8,
    executable: true,
    linked: true,
    generation: 6,
};

#[test]
fn request_operations_roundtrip_exactly() {
    use Request::*;
    let requests = [
        Lookup {
            parent: 1,
            name: "résumé".into(),
        },
        Lookup {
            parent: 1,
            name: "..".into(),
        },
        Forget {
            ino: 3,
            count: u64::MAX,
        },
        Attr {
            ino: 3,
            handle: None,
        },
        Create {
            parent: 1,
            name: "new".into(),
            executable: true,
            exclusive: false,
            access: ACCESS,
        },
        Mkdir {
            parent: 1,
            name: "dir".into(),
        },
        Open {
            ino: 3,
            access: ACCESS,
        },
        Read {
            ino: 3,
            handle: 5,
            offset: u64::MAX - 1,
            size: 50,
            known: None,
            delegate: false,
        },
        Write {
            ino: 3,
            handle: 5,
            offset: 11,
            data: vec![0, 255, 17],
            append: true,
            sync: true,
        },
        SetAttr {
            ino: 3,
            handle: Some(5),
            size: Some(0),
            executable: Some(false),
        },
        SetAttr {
            ino: 3,
            handle: None,
            size: None,
            executable: None,
        },
        Remove {
            parent: 1,
            name: "dir".into(),
            directory: true,
        },
        Rename {
            parent: 1,
            name: "old".into(),
            new_parent: 2,
            new_name: "new".into(),
            exclusive: true,
        },
        Lock {
            ino: 3,
            handle: 5,
            lock: self::Lock::Shared,
        },
        Lock {
            ino: 3,
            handle: 5,
            lock: self::Lock::Exclusive,
        },
        Lock {
            ino: 3,
            handle: 5,
            lock: self::Lock::Unlock,
        },
        Sync { ino: 3, handle: 5 },
        Close { ino: 3, handle: 5 },
        OpenDir { ino: 2 },
        ReadDir {
            ino: 2,
            handle: 5,
            offset: 258,
        },
        Stat,
        YieldRead,
    ];
    for request in requests {
        let mut encoded = encode_request(ID, &request).unwrap();
        assert_eq!(decode_request(&encoded).unwrap(), (ID, request));
        assert!(decode_response(&encoded).is_err());
        for end in 0..encoded.len() {
            assert!(decode_request(&encoded[..end]).is_err(), "{end}");
        }
        encoded.push(0);
        assert!(decode_request(&encoded).is_err());
    }
}

#[test]
fn responses_and_faults_roundtrip_exactly() {
    use Fault::*;
    use Response::*;
    let responses = [
        Ok(Done),
        Ok(Attr(FILE)),
        Ok(Opened {
            attr: FILE,
            handle: 5,
        }),
        Ok(Data {
            generation: 6,
            file_size: 3,
            bytes: Some(vec![0, 255, 42]),
            delegated: false,
        }),
        Ok(Data {
            generation: 6,
            file_size: 0,
            bytes: Some(Vec::new()),
            delegated: false,
        }),
        Ok(Written(11)),
        Ok(Rows(vec![Row {
            ino: 2,
            name: "..".into(),
            kind: Kind::Directory,
        }])),
        Ok(Rows(Vec::new())),
        Ok(Stat {
            entries: 256,
            capacity: 65536,
        }),
        Err(Missing),
        Err(Exists),
        Err(NotDirectory),
        Err(IsDirectory),
        Err(NotEmpty),
        Err(Invalid),
        Err(BadHandle),
        Err(Stale),
        Err(TooLarge),
        Err(Full),
        Err(Busy),
        Err(Denied),
        Err(Unsupported),
        Err(Io),
        Err(Disconnected),
    ];
    for response in responses {
        let mut encoded = encode_response(ID, &response).unwrap();
        assert_eq!(decode_response(&encoded).unwrap(), (ID, response));
        assert!(decode_request(&encoded).is_err());
        for end in 0..encoded.len() {
            assert!(decode_response(&encoded[..end]).is_err(), "{end}");
        }
        encoded.push(0);
        assert!(decode_response(&encoded).is_err());
    }
}

#[test]
fn enforces_frame_and_field_bounds() {
    let mut request = Request::Write {
        ino: 3,
        handle: 5,
        offset: 0,
        data: vec![42; MAX_IO],
        append: false,
        sync: false,
    };
    let encoded = encode_request(ID, &request).unwrap();
    assert_eq!(encoded.len(), MAX_WRITE_FRAME);
    assert_eq!(decode_request(&encoded).unwrap(), (ID, request.clone()));
    if let Request::Write { data, .. } = &mut request {
        data.push(0);
    }
    assert!(encode_request(ID, &request).is_err());

    let response = Ok(Response::Data {
        generation: 6,
        file_size: MAX_IO as u64,
        bytes: Some(vec![42; MAX_IO]),
        delegated: false,
    });
    let mut encoded = encode_response(ID, &response).unwrap();
    assert_eq!(encoded.len(), MAX_DATA_FRAME);
    assert_eq!(decode_response(&encoded).unwrap(), (ID, response));
    let length = HEADER_BYTES + 2 * ID_BYTES + 2;
    encoded[length..length + LENGTH_BYTES].copy_from_slice(&((MAX_IO + 1) as u32).to_be_bytes());
    encoded.push(0);
    assert!(decode_response(&encoded).is_err());
    assert!(
        encode_response(
            ID,
            &Ok(Response::Data {
                generation: 6,
                file_size: MAX_IO as u64 + 1,
                bytes: Some(vec![42; MAX_IO + 1]),
                delegated: false,
            })
        )
        .is_err()
    );

    let row = Row {
        ino: 3,
        name: "a".repeat(MAX_FILENAME_BYTES),
        kind: Kind::File,
    };
    let response = Ok(Response::Rows(vec![row.clone(); WINDOW]));
    let encoded = encode_response(ID, &response).unwrap();
    assert_eq!(encoded.len(), MAX_ROWS_FRAME);
    assert_eq!(decode_response(&encoded).unwrap(), (ID, response));
    assert!(encode_response(ID, &Ok(Response::Rows(vec![row; WINDOW + 1]))).is_err());

    let oversized = vec![0; MAX_FRAME + 1];
    assert!(decode_request(&oversized).is_err());
    assert!(decode_response(&oversized).is_err());

    for response in [Ok(Response::Rows(Vec::new())), Ok(Response::Written(0))] {
        let mut encoded = encode_response(ID, &response).unwrap();
        encoded[HEADER_BYTES..].copy_from_slice(&u32::MAX.to_be_bytes());
        assert!(decode_response(&encoded).is_err());
    }
}

#[test]
fn rejects_invalid_identifiers_names_and_tags() {
    assert!(encode_request(0, &Request::Stat).is_err());
    assert!(encode_request(ID, &Request::OpenDir { ino: 0 }).is_err());
    let mut encoded = encode_request(ID, &Request::Stat).unwrap();
    encoded[..ID_BYTES].fill(0);
    assert!(decode_request(&encoded).is_err());
    assert!(
        encode_response(
            ID,
            &Ok(Response::Opened {
                attr: FILE,
                handle: 0
            })
        )
        .is_err()
    );

    for name in ["", "a/b", "a\0b", &"z".repeat(MAX_FILENAME_BYTES + 1)] {
        assert!(
            encode_request(
                ID,
                &Request::Lookup {
                    parent: 1,
                    name: name.into()
                }
            )
            .is_err()
        );
    }
    assert!(
        encode_request(
            ID,
            &Request::Mkdir {
                parent: 1,
                name: "..".into()
            }
        )
        .is_err()
    );

    let mut encoded = encode_request(
        ID,
        &Request::Lookup {
            parent: 1,
            name: "a".into(),
        },
    )
    .unwrap();
    for bad_name in [b'/', 0, 255] {
        encoded[HEADER_BYTES + ID_BYTES + LENGTH_BYTES] = bad_name;
        assert!(decode_request(&encoded).is_err());
    }

    let mut encoded = encode_request(
        ID,
        &Request::Open {
            ino: 3,
            access: ACCESS,
        },
    )
    .unwrap();
    encoded[HEADER_BYTES + ID_BYTES] = 0b1000;
    assert!(decode_request(&encoded).is_err());
    encoded[ID_BYTES] = 255;
    assert!(decode_request(&encoded).is_err());

    let mut encoded = encode_request(
        ID,
        &Request::Attr {
            ino: 3,
            handle: None,
        },
    )
    .unwrap();
    encoded[HEADER_BYTES + ID_BYTES] = 2;
    assert!(decode_request(&encoded).is_err());

    let mut encoded = encode_request(
        ID,
        &Request::Write {
            ino: 3,
            handle: 5,
            offset: 0,
            data: Vec::new(),
            append: true,
            sync: false,
        },
    )
    .unwrap();
    encoded[HEADER_BYTES + 3 * ID_BYTES] = 2;
    assert!(decode_request(&encoded).is_err());

    let mut encoded = encode_response(ID, &Err(Fault::Busy)).unwrap();
    encoded[HEADER_BYTES] = 255;
    assert!(decode_response(&encoded).is_err());
}

#[test]
fn validates_reply_against_request() {
    use Request::*;
    use Response::{Data, Done, Opened, Rows, Written};

    assert!(Stat.accepts(&Response::Stat {
        entries: 10,
        capacity: 10
    }));
    assert!(!Stat.accepts(&Response::Stat {
        entries: 11,
        capacity: 10
    }));

    let read = Read {
        ino: 3,
        handle: 5,
        offset: 0,
        size: 2,
        known: None,
        delegate: false,
    };
    assert!(read.accepts(&Data {
        generation: 6,
        file_size: 1,
        bytes: Some(vec![7]),
        delegated: false,
    }));
    assert!(!read.accepts(&Data {
        generation: 6,
        file_size: 3,
        bytes: Some(vec![7; 3]),
        delegated: false,
    }));
    assert!(!read.accepts(&Done));

    let write = Write {
        ino: 3,
        handle: 5,
        offset: 0,
        data: vec![8; 2],
        append: false,
        sync: false,
    };
    assert!(write.accepts(&Written(2)));
    assert!(!write.accepts(&Written(1)));
    assert!(!write.accepts(&Written(3)));

    let resize = SetAttr {
        ino: 3,
        handle: None,
        size: Some(0),
        executable: None,
    };
    assert!(!resize.accepts(&Response::Attr(FILE)));
    assert!(resize.accepts(&Response::Attr(super::Attr { size: 0, ..FILE })));

    let opened = Opened {
        attr: FILE,
        handle: 5,
    };
    let open = Open {
        ino: 3,
        access: ACCESS,
    };
    assert!(open.accepts(&opened));
    assert!(!open.accepts(&Opened {
        attr: FILE,
        handle: 0
    }));
    assert!(
        !(Open {
            ino: 4,
            access: ACCESS
        })
        .accepts(&opened)
    );
    assert!(!(OpenDir { ino: 3 }).accepts(&opened));

    let list = ReadDir {
        ino: 3,
        handle: 5,
        offset: 0,
    };
    let dot = Row {
        ino: 3,
        name: ".".into(),
        kind: Kind::Directory,
    };
    let parent = Row {
        ino: 2,
        name: "..".into(),
        kind: Kind::Directory,
    };
    assert!(list.accepts(&Rows(vec![dot.clone(), parent.clone()])));
    assert!(!list.accepts(&Rows(vec![dot.clone()])));
    assert!(!list.accepts(&Rows(vec![dot.clone(), parent.clone(), dot.clone()])));

    let child = |index| Row {
        ino: INODE_HINT_BIT | index as u64,
        name: format!("file{index:03}"),
        kind: Kind::File,
    };
    let mut rows = vec![dot, parent];
    rows.extend((0..WINDOW - 2).map(child));
    assert!(list.accepts(&Rows(rows.clone())));
    rows.push(child(WINDOW - 2));
    assert!(!list.accepts(&Rows(rows)));

    let tail = ReadDir {
        ino: 3,
        handle: 5,
        offset: u64::MAX,
    };
    assert!(tail.accepts(&Rows(Vec::new())));
    assert!(!tail.accepts(&Rows(vec![child(0)])));
}

#[test]
fn spec_lease_004_roundtrip() {
    for (known, delegate, generation, file_size, bytes, delegated) in [
        (None, false, 0, 11, Some(vec![0, 255]), false),
        (None, false, 0, 10, Some(vec![255]), false),
        (None, false, 0, 9, Some(Vec::new()), false),
        (Some(0), true, u64::MAX, 8, Some(Vec::new()), false),
        (
            Some(u64::MAX),
            false,
            u64::MAX,
            MAX_FILE_BYTES as u64,
            None,
            false,
        ),
        (Some(0), true, 0, 11, None, true),
        (Some(0), true, 0, 11, None, false),
    ] {
        let request = Request::Read {
            ino: 3,
            handle: 5,
            offset: 9,
            size: 2,
            known,
            delegate,
        };
        let mut encoded = encode_request(ID, &request).unwrap();
        assert_eq!(decode_request(&encoded).unwrap(), (ID, request.clone()));
        for end in 0..encoded.len() {
            assert!(decode_request(&encoded[..end]).is_err(), "{end}");
        }
        encoded.push(0);
        assert!(decode_request(&encoded).is_err());

        let response = Response::Data {
            generation,
            file_size,
            bytes,
            delegated,
        };
        assert!(request.accepts(&response));
        let mut encoded = encode_response(ID, &Ok(response.clone())).unwrap();
        assert_eq!(decode_response(&encoded).unwrap(), (ID, Ok(response)));
        for end in 0..encoded.len() {
            assert!(decode_response(&encoded[..end]).is_err(), "{end}");
        }
        encoded.push(0);
        assert!(decode_response(&encoded).is_err());
    }
}

#[test]
fn spec_lease_004_invalid() {
    let read = |known, delegate| Request::Read {
        ino: 3,
        handle: 5,
        offset: 9,
        size: 2,
        known,
        delegate,
    };
    let data = |file_size, bytes, delegated| Response::Data {
        generation: 6,
        file_size,
        bytes,
        delegated,
    };
    for (request, response) in [
        (read(None, false), data(11, None, false)),
        (read(Some(7), true), data(11, None, false)),
        (read(Some(6), false), data(11, None, true)),
        (read(Some(6), true), data(9, Some(Vec::new()), false)),
        (read(Some(7), true), data(12, Some(vec![0; 3]), false)),
        (read(None, true), data(9, Some(Vec::new()), false)),
        (read(None, false), data(11, Some(vec![0]), false)),
        (read(None, false), data(9, Some(vec![0]), false)),
        (
            read(Some(6), true),
            data(MAX_FILE_BYTES as u64 + 1, None, true),
        ),
        (
            Request::Read {
                ino: 3,
                handle: 5,
                offset: 9,
                size: MAX_IO as u32 + 1,
                known: None,
                delegate: false,
            },
            data(9, Some(Vec::new()), false),
        ),
    ] {
        let (_, decoded) = decode_response(&encode_response(ID, &Ok(response)).unwrap()).unwrap();
        assert!(!request.accepts(&decoded.unwrap()));
    }

    assert!(encode_request(ID, &read(None, true)).is_err());
    let mut encoded = encode_request(ID, &read(None, false)).unwrap();
    let known_flag = HEADER_BYTES + 3 * ID_BYTES + LENGTH_BYTES;
    let delegate_flag = known_flag + 1;
    for flag in [1, 2] {
        encoded[delegate_flag] = flag;
        assert!(decode_request(&encoded).is_err());
    }
    encoded[delegate_flag] = 0;
    encoded[known_flag] = 2;
    assert!(decode_request(&encoded).is_err());
    encoded.truncate(known_flag);
    encoded[ID_BYTES] = 7;
    assert!(decode_request(&encoded).is_err());

    assert!(encode_response(ID, &Ok(data(9, Some(Vec::new()), true))).is_err());
    let mut encoded = encode_response(ID, &Ok(data(9, Some(Vec::new()), false))).unwrap();
    let delegated_flag = HEADER_BYTES + 2 * ID_BYTES;
    let bytes_flag = delegated_flag + 1;
    for flag in [1, 2] {
        encoded[delegated_flag] = flag;
        assert!(decode_response(&encoded).is_err());
    }
    encoded[delegated_flag] = 0;
    encoded[bytes_flag] = 2;
    assert!(decode_response(&encoded).is_err());
    encoded.truncate(HEADER_BYTES);
    encoded[ID_BYTES] = 132;
    encoded.extend_from_slice(&0u32.to_be_bytes());
    assert!(decode_response(&encoded).is_err());
}

const DIRECTORY: Attr = Attr {
    ino: ROOT,
    kind: Kind::Directory,
    size: 0,
    executable: true,
    linked: true,
    generation: 8,
};

fn root_dots() -> Vec<Row> {
    [".", ".."]
        .into_iter()
        .map(|name| Row {
            ino: ROOT,
            name: name.into(),
            kind: Kind::Directory,
        })
        .collect()
}

fn child(name: &str) -> Row {
    Row {
        ino: INODE_HINT_BIT,
        name: name.to_owned(),
        kind: Kind::File,
    }
}

#[test]
fn spec_meta_004_roundtrip() {
    let open = Request::OpenDir { ino: ROOT };
    let request = encode_request(ID, &open).unwrap();
    assert_eq!(decode_request(&request).unwrap(), (ID, open.clone()));

    let dots = root_dots();
    let mut full = dots.clone();
    full.extend(
        (0..WINDOW - 2)
            .map(|index| child(&format!("{index:03}{}", "x".repeat(MAX_FILENAME_BYTES - 3)))),
    );
    for rows in [None, Some(dots), Some(full)] {
        let response = Response::Directory {
            attr: DIRECTORY,
            handle: 5,
            rows,
        };
        assert!(open.accepts(&response));
        let mut encoded = encode_response(ID, &Ok(response.clone())).unwrap();
        assert_eq!(decode_response(&encoded).unwrap(), (ID, Ok(response)));
        assert!(decode_request(&encoded).is_err());
        assert!(decode_response(&encoded[..encoded.len() - 1]).is_err());
        encoded.push(0);
        assert!(decode_response(&encoded).is_err());
    }

    let surrender = Request::YieldRead;
    let encoded = encode_request(ID, &surrender).unwrap();
    assert_eq!(encoded.len(), HEADER_BYTES);
    assert_eq!(decode_request(&encoded).unwrap(), (ID, surrender.clone()));
    let response = encode_response(ID, &Ok(Response::Done)).unwrap();
    let (_, response) = decode_response(&response).unwrap();
    let response = response.unwrap();
    assert!(surrender.accepts(&response));
    assert!(!open.accepts(&response));
    assert!(!surrender.accepts(&Response::Attr(DIRECTORY)));
}

#[test]
fn spec_meta_004_invalid() {
    let open = Request::OpenDir { ino: ROOT };
    let directory = |attr, handle, rows| Response::Directory { attr, handle, rows };
    assert!(!open.accepts(&Response::Opened {
        attr: DIRECTORY,
        handle: 5
    }));
    assert!(!Request::Stat.accepts(&directory(DIRECTORY, 5, None)));

    for attr in [
        FILE,
        Attr {
            kind: Kind::File,
            ..DIRECTORY
        },
        Attr {
            ino: ROOT + 1,
            ..DIRECTORY
        },
        Attr {
            size: 1,
            ..DIRECTORY
        },
        Attr {
            executable: false,
            ..DIRECTORY
        },
        Attr {
            linked: false,
            ..DIRECTORY
        },
    ] {
        let response = encode_response(ID, &Ok(directory(attr, 5, None))).unwrap();
        let (_, response) = decode_response(&response).unwrap();
        assert!(!open.accepts(&response.unwrap()), "{attr:?}");
    }

    for ino in [0, INODE_HINT_BIT, u64::MAX] {
        let open = Request::OpenDir { ino };
        let attr = Attr { ino, ..DIRECTORY };
        assert!(!open.accepts(&directory(attr, 5, None)));
    }
    assert!(!open.accepts(&directory(DIRECTORY, 0, None)));
    assert!(encode_response(ID, &Ok(directory(DIRECTORY, 0, None))).is_err());

    let dots = root_dots();
    let mut wrong_dot = dots.clone();
    wrong_dot[0].ino += 1;
    let mut wrong_dot_kind = dots.clone();
    wrong_dot_kind[0].kind = Kind::File;
    let mut wrong_parent = dots.clone();
    wrong_parent[1].ino += 1;
    let mut wrong_parent_kind = dots.clone();
    wrong_parent_kind[1].kind = Kind::File;
    let mut parent_hint = dots.clone();
    parent_hint[1].ino = INODE_HINT_BIT;
    let mut duplicate = dots.clone();
    duplicate.extend([child("a"), child("a")]);
    let mut unordered = dots.clone();
    unordered.extend([child("z"), child("a")]);
    let mut real_child = dots.clone();
    real_child.push(Row {
        ino: ROOT + 1,
        ..child("a")
    });
    let mut invalid_hint = dots.clone();
    invalid_hint.push(Row {
        ino: u64::MAX,
        ..child("a")
    });
    let mut extra_dot = dots.clone();
    extra_dot.push(dots[0].clone());
    for rows in [
        Vec::new(),
        dots[..1].to_vec(),
        wrong_dot,
        wrong_dot_kind,
        wrong_parent,
        wrong_parent_kind,
        parent_hint,
        duplicate,
        unordered,
        real_child,
        invalid_hint,
        extra_dot,
    ] {
        let response = encode_response(ID, &Ok(directory(DIRECTORY, 5, Some(rows)))).unwrap();
        let (_, response) = decode_response(&response).unwrap();
        let response = response.unwrap();
        assert!(!open.accepts(&response), "{response:?}");
    }

    let too_many = vec![child("a"); WINDOW + 1];
    assert!(!open.accepts(&directory(DIRECTORY, 5, Some(too_many.clone()))));
    assert!(encode_response(ID, &Ok(directory(DIRECTORY, 5, Some(too_many)))).is_err());

    let response = encode_response(ID, &Ok(directory(DIRECTORY, 5, Some(dots)))).unwrap();
    let handle = HEADER_BYTES + ATTR_BYTES;
    let rows_flag = handle + ID_BYTES;
    let rows_count = rows_flag + 1;
    let mut zero_handle = response.clone();
    zero_handle[handle..rows_flag].fill(0);
    assert!(decode_response(&zero_handle).is_err());
    let mut zero_ino = response.clone();
    zero_ino[HEADER_BYTES..HEADER_BYTES + ID_BYTES].fill(0);
    assert!(decode_response(&zero_ino).is_err());
    let mut bad_flag = response.clone();
    bad_flag[rows_flag] = 2;
    assert!(decode_response(&bad_flag).is_err());
    let mut bad_count = response;
    bad_count[rows_count..rows_count + LENGTH_BYTES]
        .copy_from_slice(&((WINDOW + 1) as u32).to_be_bytes());
    assert!(decode_response(&bad_count).is_err());
}

#[test]
fn spec_browse_003_roundtrip() {
    let mut full = root_dots();
    full.extend(
        (0..WINDOW - 2)
            .map(|index| child(&format!("{index:03}{}", "x".repeat(MAX_FILENAME_BYTES - 3)))),
    );
    let pairs = [
        (
            Request::Lookup {
                parent: ROOT,
                name: "x".repeat(MAX_FILENAME_BYTES),
            },
            Response::Attr(FILE),
        ),
        (
            Request::Attr {
                ino: FILE.ino,
                handle: None,
            },
            Response::Attr(FILE),
        ),
        (
            Request::Open {
                ino: FILE.ino,
                access: Access {
                    read: true,
                    write: false,
                    truncate: false,
                },
            },
            Response::Opened {
                attr: FILE,
                handle: 3,
            },
        ),
        (
            Request::OpenDir { ino: ROOT },
            Response::Directory {
                attr: DIRECTORY,
                handle: 5,
                rows: Some(full),
            },
        ),
        (
            Request::ReadDir {
                ino: ROOT,
                handle: 5,
                offset: 0,
            },
            Response::Rows(root_dots()),
        ),
        (
            Request::Close {
                ino: ROOT,
                handle: 5,
            },
            Response::Done,
        ),
    ];
    for (request, reply) in pairs {
        for window in [BrowseWindow::Short, BrowseWindow::Long] {
            let wrapped = Request::Browse(window, Box::new(request.clone()));
            let encoded = encode_request(ID, &wrapped).unwrap();
            assert_eq!(decode_request(&encoded).unwrap(), (ID, wrapped.clone()));
            for delegated in [false, true] {
                let response = Response::Browsed {
                    window,
                    epoch: DIRECTORY.generation,
                    delegated,
                    reply: Box::new(reply.clone()),
                };
                let encoded = encode_response(ID, &Ok(response.clone())).unwrap();
                let (sequence, decoded) = decode_response(&encoded).unwrap();
                assert_eq!(sequence, ID);
                let decoded = decoded.unwrap();
                assert_eq!(decoded, response);
                assert_eq!(
                    decoded.protection(),
                    delegated.then(|| window.server_window())
                );
                assert!(wrapped.accepts(&decoded));
            }
        }
    }

    let oversized_rows = Response::Browsed {
        window: BrowseWindow::Short,
        epoch: DIRECTORY.generation,
        delegated: false,
        reply: Box::new(Response::Rows(vec![child("overflow"); WINDOW + 1])),
    };
    assert!(encode_response(ID, &Ok(oversized_rows)).is_err());
}

#[test]
fn spec_browse_003_invalid() {
    let attr = Request::Attr {
        ino: ROOT,
        handle: None,
    };
    let browse = Request::Browse(BrowseWindow::Short, Box::new(attr));
    let directory = Response::Attr(DIRECTORY);
    let browsed = Response::Browsed {
        window: BrowseWindow::Short,
        epoch: 6,
        delegated: true,
        reply: Box::new(directory),
    };
    for (frame, length_at, maximum) in [
        (
            encode_request(ID, &browse).unwrap(),
            HEADER_BYTES + 1,
            MAX_BROWSE_REQUEST,
        ),
        (
            encode_response(ID, &Ok(browsed.clone())).unwrap(),
            HEADER_BYTES + ID_BYTES + 2,
            MAX_BROWSE_REPLY,
        ),
    ] {
        let validate = |wire: &[u8]| {
            if wire[ID_BYTES] == request_tag::BROWSE {
                assert_eq!(
                    decode_request(wire).unwrap_err().kind(),
                    io::ErrorKind::InvalidData
                );
            } else {
                assert_eq!(
                    decode_response(wire).unwrap_err().kind(),
                    io::ErrorKind::InvalidData
                );
            }
        };
        for class in 2..=u8::MAX {
            let mut invalid = frame.clone();
            invalid[HEADER_BYTES] = class;
            validate(&invalid);
        }
        let payload_at = length_at + LENGTH_BYTES;
        let payload_len = frame.len() - payload_at;
        for length in [0, payload_len - 1, payload_len + 1, maximum + 1] {
            let mut invalid = frame.clone();
            invalid[length_at..payload_at].copy_from_slice(&(length as u32).to_be_bytes());
            validate(&invalid);
        }
        let mut invalid = frame.clone();
        invalid.push(0);
        validate(&invalid);
        invalid[length_at..payload_at].copy_from_slice(&((payload_len + 1) as u32).to_be_bytes());
        validate(&invalid);
        let mut invalid = frame.clone();
        invalid[payload_at] = frame[ID_BYTES];
        validate(&invalid);
        validate(&frame[..frame.len() - 1]);
    }

    let forbidden = [
        Request::Attr {
            ino: ROOT,
            handle: Some(4),
        },
        Request::Open {
            ino: 3,
            access: ACCESS,
        },
        Request::Open {
            ino: 3,
            access: Access {
                read: true,
                write: false,
                truncate: true,
            },
        },
        Request::Write {
            ino: 3,
            handle: 4,
            offset: 0,
            data: vec![42],
            append: false,
            sync: false,
        },
        Request::Stat,
        Request::YieldRead,
        browse.clone(),
    ];
    for request in forbidden {
        let plain = encode_request(ID, &request).unwrap();
        let mut wrapper = Writer::new(ID).unwrap();
        wrapper.byte(request_tag::BROWSE);
        wrapper.browse_window(BrowseWindow::Short);
        wrapper
            .bytes(&plain[ID_BYTES..], MAX_BROWSE_REQUEST)
            .unwrap();
        assert!(decode_request(&wrapper.0).is_err());
        assert!(
            encode_request(ID, &Request::Browse(BrowseWindow::Short, Box::new(request))).is_err()
        );
    }

    let invalid_replies = [
        Ok(Response::Written(1)),
        Ok(Response::Data {
            generation: 6,
            file_size: 8,
            bytes: None,
            delegated: true,
        }),
        Ok(Response::Stat {
            entries: 0,
            capacity: 1,
        }),
        Ok(browsed),
        Err(Fault::Missing),
    ];
    for reply in invalid_replies {
        let plain = encode_response(ID, &reply).unwrap();
        let mut wrapper = Writer::new(ID).unwrap();
        wrapper.byte(response_tag::BROWSED);
        wrapper.browse_window(BrowseWindow::Short);
        wrapper.u64(6);
        wrapper.flag(true);
        wrapper.bytes(&plain[ID_BYTES..], MAX_BROWSE_REPLY).unwrap();
        assert!(decode_response(&wrapper.0).is_err());
        if let Ok(reply) = reply {
            let response = Ok(Response::Browsed {
                window: BrowseWindow::Short,
                epoch: 6,
                delegated: true,
                reply: Box::new(reply),
            });
            assert!(encode_response(ID, &response).is_err());
        }
    }

    let mut invalid_flag = encode_response(
        ID,
        &Ok(Response::Browsed {
            window: BrowseWindow::Short,
            epoch: 6,
            delegated: true,
            reply: Box::new(Response::Done),
        }),
    )
    .unwrap();
    invalid_flag[HEADER_BYTES + ID_BYTES + 1] = 2;
    assert!(decode_response(&invalid_flag).is_err());
}

#[test]
fn handle_batches_reject_out_of_range_counts_and_nested_payloads() {
    let operation = HandleOperation::Open { ino: 3 };
    for count in [0, 1, MAX_HANDLE_BATCH + 1] {
        let request = Request::HandleBatch(vec![operation; count]);
        let response = Response::Handles(vec![Ok(Response::Done); count]);
        assert!(encode_request(ID, &request).is_err());
        assert!(encode_response(ID, &Ok(response)).is_err());

        let mut request = Writer::new(ID).unwrap();
        request.byte(request_tag::HANDLE_BATCH);
        request.byte(count as u8);
        for _ in 0..count {
            request.byte(request_tag::OPEN);
            request.id(3).unwrap();
        }
        assert!(decode_request(&request.0).is_err());

        let mut response = Writer::new(ID).unwrap();
        response.byte(response_tag::HANDLES);
        response.byte(count as u8);
        for ordinal in 0..count {
            response.byte(ordinal as u8);
            response.byte(response_tag::DONE);
        }
        assert!(decode_response(&response.0).is_err());
    }

    let request = Request::HandleBatch(vec![operation; 2]);
    let mut request = encode_request(ID, &request).unwrap();
    for tag in [
        request_tag::HANDLE_BATCH,
        request_tag::WRITE,
        request_tag::BROWSE,
    ] {
        request[HEADER_BYTES + 1] = tag;
        assert!(decode_request(&request).is_err());
    }

    for member in [Ok(Response::Handles(Vec::new())), Err(Fault::Disconnected)] {
        let response = Response::Handles(vec![Ok(Response::Done), member]);
        assert!(encode_response(ID, &Ok(response)).is_err());
    }

    let mut response = Writer::new(ID).unwrap();
    response.byte(response_tag::HANDLES);
    response.byte(2);
    response.byte(0);
    response.byte(response_tag::DONE);
    response.byte(1);
    response.byte(response_tag::FAULT);
    response.byte(fault_tag(Fault::Disconnected));
    assert!(decode_response(&response.0).is_err());
}

#[test]
fn handle_batch_rejects_reordered_error_slots() {
    let response = Ok(Response::Handles(vec![
        Err(Fault::Stale),
        Err(Fault::BadHandle),
    ]));
    let mut body = encode_response(ID, &response).unwrap();
    assert_eq!(decode_response(&body).unwrap(), (ID, response));
    body[HEADER_BYTES + 1..].rotate_left(3);
    assert!(decode_response(&body).is_err());
}

#[test]
fn spec_browse_004_roundtrip() {
    let window = BrowseWindow::Short;
    let lookup = Request::Lookup {
        parent: ROOT,
        name: "missing".into(),
    };
    let wrap = |request| Request::Browse(window, Box::new(request));
    let response = Response::Browsed {
        window,
        epoch: 7,
        delegated: true,
        reply: Box::new(Response::MissingChild),
    };
    let mut encoded = encode_response(ID, &Ok(response.clone())).unwrap();
    assert_eq!(
        decode_response(&encoded).unwrap(),
        (ID, Ok(response.clone()))
    );
    assert!(wrap(lookup.clone()).accepts(&response));
    assert!(!lookup.accepts(&Response::MissingChild));
    assert!(!wrap(Request::Stat).accepts(&response));
    assert!(
        !wrap(Request::Lookup {
            parent: ROOT,
            name: "..".into()
        })
        .accepts(&response)
    );
    assert!(
        !wrap(Request::Lookup {
            parent: INODE_HINT_BIT,
            name: "missing".into()
        })
        .accepts(&response)
    );

    let bare = Writer::new(ID).unwrap();
    let mut malformed = bare.0;
    malformed.push(response_tag::MISSING_CHILD);
    assert!(decode_response(&malformed).is_err());
    assert!(encode_response(ID, &Ok(Response::MissingChild)).is_err());

    encoded[HEADER_BYTES + 1 + ID_BYTES] = 0;
    assert!(decode_response(&encoded).is_err());
    let denied = Response::Browsed {
        window,
        epoch: 7,
        delegated: false,
        reply: Box::new(Response::MissingChild),
    };
    assert!(encode_response(ID, &Ok(denied.clone())).is_err());
    assert!(!wrap(lookup).accepts(&denied));
}
