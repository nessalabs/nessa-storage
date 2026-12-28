use nessa_storage_core::identity::{IdentityError, Lock, MAX_SESSIONS, ROOT, Registry};
use nessa_storage_core::project::{MAX_ENTRIES, MAX_PAGED_ENTRIES};

#[test]
fn sessions_share_lookup_identity_and_release_only_their_own_references() {
    let mut identities = Registry::<bool, ()>::new();
    let left = identities.connect().unwrap();
    let right = identities.connect().unwrap();
    let ino = identities.bind(left, "file").unwrap();
    assert_eq!(identities.bind(right, "file"), Ok(ino));
    assert_eq!(identities.bind(left, "file"), Ok(ino));
    let handle = identities.open(right, ino, true).unwrap();

    assert_eq!(
        identities.handle(left, ino, handle),
        Err(IdentityError::BadHandle)
    );
    assert_eq!(
        identities.close(right, ROOT, handle),
        Err(IdentityError::BadHandle)
    );
    identities.forget(left, ino, u64::MAX).unwrap();
    identities.forget(right, ino, 1).unwrap();
    assert_eq!(identities.path(ino), Ok(Some("file")));
    assert_eq!(identities.handle(right, ino, handle), Ok(&true));
    identities.close(right, ino, handle).unwrap();
    assert_eq!(identities.path(ino), Err(IdentityError::Stale));
    assert!(identities.bind(left, "file").unwrap() > ino);

    identities.disconnect(right);
    assert_eq!(
        identities.check_bind(right, "file"),
        Err(IdentityError::Disconnected)
    );
    assert_eq!(identities.path(ROOT), Ok(Some("")));
}

#[test]
fn rename_replace_and_unlink_preserve_only_their_open_inodes() {
    let mut identities = Registry::<(), Vec<u8>>::new();
    let left = identities.connect().unwrap();
    let right = identities.connect().unwrap();
    let source = identities.bind(left, "source").unwrap();
    let target = identities.bind(right, "target").unwrap();
    let source_handle = identities.open(left, source, ()).unwrap();
    let target_handle = identities.open(right, target, ()).unwrap();
    let target_peer = identities.open(left, target, ()).unwrap();

    identities
        .lock(right, target, target_handle, Lock::Exclusive)
        .unwrap();
    identities.rename("source", "target", Some(vec![2]));
    assert_eq!(identities.path(source), Ok(Some("target")));
    assert_eq!(identities.ino("source"), None);
    assert_eq!(identities.bind(right, "target"), Ok(source));
    assert_eq!(identities.path(target), Ok(None));
    assert_eq!(identities.detached(target), Some(&vec![2]));
    identities.detached_mut(target).unwrap().push(3);
    identities
        .lock(left, source, source_handle, Lock::Exclusive)
        .unwrap();
    assert_eq!(
        identities.lock(left, target, target_peer, Lock::Shared),
        Err(IdentityError::Busy)
    );

    identities.detach("target", Some(vec![1]));
    let fresh = identities.bind(left, "target").unwrap();
    assert!(fresh > target);
    assert_eq!(identities.path(source), Ok(None));
    assert_eq!(identities.detached(source), Some(&vec![1]));
    assert_eq!(identities.detached(fresh), None);

    identities.disconnect(right);
    assert_eq!(identities.detached(target), Some(&vec![2, 3]));
    identities
        .lock(left, target, target_peer, Lock::Shared)
        .unwrap();
    identities.close(left, target, target_peer).unwrap();
    assert_eq!(identities.detached(target), None);
    assert_eq!(identities.path(target), Err(IdentityError::Stale));
    identities.close(left, source, source_handle).unwrap();
    assert_eq!(identities.detached(source), None);
    assert_eq!(identities.path(source), Ok(None));
    assert_eq!(identities.open(left, source, ()), Err(IdentityError::Stale));
}

#[test]
fn subtree_rename_rebases_bound_descendants_without_a_bound_parent() {
    let mut identities = Registry::<(), ()>::new();
    let session = identities.connect().unwrap();
    let descendant = identities.bind(session, "dir/nested/file").unwrap();
    let sibling = identities.bind(session, "dir-extra/file").unwrap();
    let handle = identities.open(session, descendant, ()).unwrap();

    identities.set_generation(descendant, 3);
    identities.rename("dir", "moved", None);
    assert_eq!(identities.ino("dir/nested/file"), None);
    assert_eq!(identities.path(descendant), Ok(Some("moved/nested/file")));
    assert_eq!(identities.path(sibling), Ok(Some("dir-extra/file")));
    assert_eq!(identities.generation(descendant), Ok(3));
    assert_eq!(identities.handle(session, descendant, handle), Ok(&()));
}

#[test]
fn advisory_locks_follow_linux_conversion_and_descriptor_lifetime() {
    let mut identities = Registry::<(), ()>::new();
    let left = identities.connect().unwrap();
    let right = identities.connect().unwrap();
    let ino = identities.bind(left, "file").unwrap();
    let first = identities.open(left, ino, ()).unwrap();
    let second = identities.open(right, ino, ()).unwrap();
    let third = identities.open(left, ino, ()).unwrap();

    identities.lock(left, ino, first, Lock::Shared).unwrap();
    identities.lock(right, ino, second, Lock::Shared).unwrap();
    assert_eq!(
        identities.lock(left, ino, first, Lock::Exclusive),
        Err(IdentityError::Busy)
    );
    identities
        .lock(right, ino, second, Lock::Exclusive)
        .unwrap();
    assert_eq!(
        identities.lock(left, ino, third, Lock::Shared),
        Err(IdentityError::Busy)
    );
    identities.lock(right, ino, second, Lock::Shared).unwrap();
    identities.lock(left, ino, third, Lock::Shared).unwrap();
    identities.lock(left, ino, first, Lock::Unlock).unwrap();
    identities.close(left, ino, third).unwrap();
    assert_eq!(
        identities.lock(left, ino, first, Lock::Exclusive),
        Err(IdentityError::Busy)
    );
    identities.disconnect(right);
    identities.lock(left, ino, first, Lock::Exclusive).unwrap();
    identities.lock(left, ino, first, Lock::Unlock).unwrap();
    let final_handle = identities.open(left, ino, ()).unwrap();
    identities
        .lock(left, ino, final_handle, Lock::Exclusive)
        .unwrap();
}

#[test]
fn preflight_enforces_and_releases_session_and_handle_capacity() {
    let mut identities = Registry::<(), ()>::new();
    let sessions: Vec<_> = (0..MAX_SESSIONS)
        .map(|_| identities.connect().unwrap())
        .collect();
    assert_eq!(identities.connect(), Err(IdentityError::Full));
    let first = sessions[0];
    let ino = identities.bind(first, "file").unwrap();
    let handles: Vec<_> = (0..MAX_ENTRIES)
        .map_while(|_| identities.open(first, ino, ()).ok())
        .collect();
    assert!(!handles.is_empty());
    assert!(handles.len() < MAX_ENTRIES);
    assert_eq!(identities.check_open(sessions[1]), Err(IdentityError::Full));
    assert_eq!(identities.handles().count(), handles.len());

    identities.disconnect(first);
    assert_eq!(identities.path(ino), Err(IdentityError::Stale));
    assert_eq!(identities.handles().count(), 0);
    let replacement = identities.connect().unwrap();
    assert!(replacement > *sessions.last().unwrap());
    assert_eq!(identities.check_open(replacement), Ok(()));
    let rebound = identities.bind(replacement, "file").unwrap();
    assert!(identities.open(replacement, rebound, ()).unwrap() > *handles.last().unwrap());
}

#[test]
fn binding_preflight_does_not_retain_the_proposed_path() {
    let mut identities = Registry::<(), ()>::new();
    let session = identities.connect().unwrap();
    assert_eq!(
        identities.check_bind(session, "invalid/"),
        Err(IdentityError::Invalid)
    );
    assert_eq!(identities.check_bind(session, "proposed"), Ok(()));
    assert_eq!(identities.ino("proposed"), None);
}

#[test]
fn distinct_bindings_can_exceed_the_pending_working_set_and_are_released() {
    let mut identities = Registry::<(), ()>::new();
    let session = identities.connect().unwrap();
    let first = identities.bind(session, "first").unwrap();
    let mut newest = first;
    for index in 0..MAX_ENTRIES {
        newest = identities.bind(session, &format!("entry-{index}")).unwrap();
    }

    let peer = identities.connect().unwrap();
    assert_eq!(identities.bind(peer, "first"), Ok(first));
    identities.forget(session, newest, 1).unwrap();
    assert_eq!(identities.path(newest), Err(IdentityError::Stale));

    identities.disconnect(session);
    assert_eq!(identities.path(first), Ok(Some("first")));
    assert_eq!(identities.ino("entry-0"), None);
    identities.forget(peer, first, 1).unwrap();
    assert_eq!(identities.path(first), Err(IdentityError::Stale));
    assert!(identities.bind(peer, "entry-0").unwrap() > newest);
}

#[test]
fn directory_handles_pin_the_parent_independently_of_lookup_counts() {
    let mut identities = Registry::<u64, ()>::new();
    let left = identities.connect().unwrap();
    let right = identities.connect().unwrap();
    let dir = identities.bind(left, "parent/dir").unwrap();
    let first = identities.open_dir(left, dir, "parent", |ino| ino).unwrap();
    let second = identities
        .open_dir(right, dir, "parent", |ino| ino)
        .unwrap();
    let parent = *identities.handle(left, dir, first).unwrap();
    assert_eq!(identities.bind(left, "parent"), Ok(parent));
    identities.forget(left, parent, u64::MAX).unwrap();
    identities.forget(right, parent, u64::MAX).unwrap();
    assert_eq!(identities.path(parent), Ok(Some("parent")));
    assert_eq!(identities.handle(right, dir, second), Ok(&parent));

    identities.close(left, dir, first).unwrap();
    assert_eq!(identities.path(parent), Ok(Some("parent")));
    identities.disconnect(right);
    assert_eq!(identities.path(parent), Err(IdentityError::Stale));
    assert_eq!(identities.path(dir), Ok(Some("parent/dir")));
}

#[test]
fn repeated_lookups_retain_one_binding_until_the_final_forget() {
    let mut identities = Registry::<(), ()>::new();
    let session = identities.connect().unwrap();
    let ino = identities.bind(session, "file").unwrap();

    for _ in 0..MAX_PAGED_ENTRIES {
        assert_eq!(identities.bind(session, "file"), Ok(ino));
    }

    identities
        .forget(session, ino, MAX_PAGED_ENTRIES as u64)
        .unwrap();
    assert_eq!(identities.path(ino), Ok(Some("file")));
    identities.forget(session, ino, 1).unwrap();
    assert_eq!(identities.path(ino), Err(IdentityError::Stale));
}
