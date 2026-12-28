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
        Ok(Data(vec![0, 255, 42])),
        Ok(Data(Vec::new())),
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

    for response in [
        Ok(Response::Data(Vec::new())),
        Ok(Response::Rows(Vec::new())),
        Ok(Response::Written(0)),
    ] {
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
    };
    assert!(read.accepts(&Data(vec![7])));
    assert!(!read.accepts(&Data(vec![7; 3])));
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

    let entry = Row {
        ino: 4,
        name: "file".into(),
        kind: Kind::File,
    };
    let mut rows = vec![dot, parent];
    rows.extend(std::iter::repeat_n(entry.clone(), WINDOW - 2));
    assert!(list.accepts(&Rows(rows.clone())));
    rows.push(entry.clone());
    assert!(!list.accepts(&Rows(rows)));

    let tail = ReadDir {
        ino: 3,
        handle: 5,
        offset: u64::MAX,
    };
    assert!(tail.accepts(&Rows(Vec::new())));
    assert!(!tail.accepts(&Rows(vec![entry])));
}
