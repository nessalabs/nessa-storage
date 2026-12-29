use std::{
    fmt::Write,
    io::{self, Write as IoWrite},
    path::{Path, PathBuf},
    sync::Arc,
};

use nessa_storage_core::ObjectLocation;
use nessa_storage_journal::FileJournal;
use nessa_storage_mount::{
    CoordinatedWorkers, ProjectFinalSyncFailure, ProjectMountOptions,
    mount_coordinated_with_workers, mount_project, mount_snapshot, prepare_mountpoint,
};
use nessa_storage_project::coordinated::{Coordinator, LeaseClock};
use nessa_storage_project::{Journal, PublishedView, Store, Workspace, digest};
use nessa_storage_s3::{ProjectCacheBudget, S3Project, S3Settings};
use serde_json::json;

use super::{Effects, Listener, MountOptions, ProjectLocation, clock, link};
use crate::S3Opener;

pub(crate) struct Native<'a>(pub(crate) &'a S3Opener);

impl Effects for Native<'_> {
    fn open_store(
        &self,
        location: &ProjectLocation,
        budget: ProjectCacheBudget,
    ) -> io::Result<Arc<dyn Store>> {
        let settings = self.0.settings()?;
        let store = match location {
            ProjectLocation::Main(location) => {
                S3Project::open_with_cache_budget(location, settings, budget)?
            }
            ProjectLocation::Fork(fork) => {
                S3Project::open_fork_with_cache_budget(fork, settings, budget)?
            }
        };
        Ok(Arc::new(store))
    }

    fn open_journal(
        &self,
        location: &ObjectLocation,
        agent: &str,
        mountpoint: &Path,
        journal: &Path,
    ) -> io::Result<(Arc<dyn Journal>, PathBuf)> {
        let mountpoint = prepare_mountpoint(mountpoint)?;
        let identity = journal_identity(location, Some(agent), self.0.settings()?);
        Ok((
            Arc::new(FileJournal::open_outside(journal, &identity, &mountpoint)?),
            mountpoint,
        ))
    }

    fn open_coordinator_journal(
        &self,
        location: &ObjectLocation,
        journal: &Path,
        socket: &Path,
    ) -> io::Result<(Arc<dyn Journal>, [u8; 32])> {
        let identity = journal_identity(location, None, self.0.settings()?);
        let journal = FileJournal::open(journal, &identity)?;
        journal.verify_socket_path(socket)?;
        let owner_id = journal.coordinator_id()?;
        Ok((Arc::new(journal), owner_id))
    }

    fn mount(
        &self,
        workspace: Arc<Workspace>,
        mountpoint: &Path,
        options: MountOptions,
    ) -> io::Result<()> {
        let MountOptions {
            poll,
            sync_events,
            backend,
        } = options;
        #[cfg(any(target_os = "linux", target_os = "macos"))]
        let reporter = sync_events
            .then(super::sync_events::Reporter::stdout)
            .transpose()?;
        #[cfg(any(target_os = "linux", target_os = "macos"))]
        let events = reporter.as_ref().map(super::sync_events::Reporter::sink);
        #[cfg(not(any(target_os = "linux", target_os = "macos")))]
        let events = None;
        let options = ProjectMountOptions {
            poll,
            events,
            backend,
        };
        mount_project(workspace, mountpoint, options).map_err(|error| {
            if sync_events {
                error
            } else {
                match error.downcast::<ProjectFinalSyncFailure>() {
                    Ok(error) => {
                        let (sync, session) = error.into_parts();
                        if let Some(session) = session {
                            let _ = writeln!(io::stderr(), "Final project sync failed: {sync}");
                            session
                        } else {
                            sync
                        }
                    }
                    Err(error) => error,
                }
            }
        })
    }

    fn mount_snapshot(&self, published: PublishedView, mountpoint: &Path) -> io::Result<()> {
        mount_snapshot(published, mountpoint)
    }

    fn validate_scope_socket(&self, socket: &Path) -> io::Result<()> {
        link::BoundSocket::validate_scoped_path(socket)
    }

    fn bind(&self, socket: &Path) -> io::Result<Box<dyn Listener>> {
        Ok(Box::new(link::BoundSocket::bind(socket)?))
    }

    fn server_clock(&self) -> Arc<dyn LeaseClock> {
        Arc::new(clock::ServerClock::default())
    }

    #[cfg(target_os = "linux")]
    fn client_clock(&self) -> Arc<dyn LeaseClock> {
        Arc::new(clock::ClientClock)
    }

    fn attach(
        &self,
        socket: &Path,
        mountpoint: &Path,
        clock: Option<Arc<dyn LeaseClock>>,
        cache_mib: u32,
        workers: CoordinatedWorkers,
    ) -> io::Result<()> {
        let mountpoint = prepare_mountpoint(mountpoint)?;
        mount_coordinated_with_workers(
            Arc::new(link::Remote::connect_cached(socket, clock, cache_mib)?),
            &mountpoint,
            workers,
        )
    }
}

impl Listener for link::BoundSocket {
    fn serve(
        self: Box<Self>,
        coordinator: Arc<Coordinator>,
        scope: Option<link::ServiceScope>,
    ) -> io::Result<()> {
        match scope {
            Some(scope) => link::serve_scoped(*self, coordinator, scope),
            None => link::serve(*self, coordinator),
        }
    }
}

fn journal_identity(
    location: &ObjectLocation,
    agent: Option<&str>,
    settings: &S3Settings,
) -> String {
    let identity = json!([
        "nessa-s3-project-v1",
        settings.endpoint(),
        settings.endpoint().is_none().then(|| settings.region()),
        location.bucket(),
        location.key(),
        agent,
    ]);
    let mut hex = String::with_capacity(64);
    for byte in digest(identity.to_string().as_bytes()) {
        write!(&mut hex, "{byte:02x}").expect("writing a String always succeeds");
    }
    hex
}

#[cfg(test)]
mod tests {
    use std::{
        fs::{self, DirBuilder},
        num::NonZeroU64,
        os::unix::fs::{DirBuilderExt, PermissionsExt, symlink},
        sync::atomic::{AtomicU64, Ordering},
    };

    use nessa_storage_s3::Fork;

    use super::*;
    use crate::project::{ForkArgs, scope};

    struct TestDir(PathBuf);

    impl TestDir {
        fn create() -> Self {
            static NEXT: AtomicU64 = AtomicU64::new(0);
            let parent = std::env::temp_dir().canonicalize().unwrap();
            loop {
                let path = parent.join(format!(
                    "ns-p-{}-{}",
                    std::process::id(),
                    NEXT.fetch_add(1, Ordering::Relaxed),
                ));
                match DirBuilder::new().mode(0o700).create(&path) {
                    Ok(()) => return Self(path),
                    Err(error) if error.kind() == io::ErrorKind::AlreadyExists => {}
                    Err(error) => panic!("could not create a test directory: {error}"),
                }
            }
        }
    }

    impl Drop for TestDir {
        fn drop(&mut self) {
            fs::remove_dir_all(&self.0).unwrap();
        }
    }

    fn fixture_opener() -> S3Opener {
        S3Opener(S3Settings::new(
            "fixture-access-key".into(),
            "fixture-secret-key".into(),
            None,
            None,
            None,
        ))
    }

    #[test]
    fn spec_scope_001_private() {
        let fixture = TestDir::create();
        let opener = fixture_opener();
        let native = Native(&opener);
        let check = |state: &Path| native.validate_scope_socket(&state.join("project.sock"));
        check(&fixture.0).unwrap();

        let missing = fixture.0.join("missing");
        assert_eq!(check(&missing).unwrap_err().kind(), io::ErrorKind::NotFound);
        assert!(!missing.exists());

        let state = fixture.0.join("state");
        fs::create_dir(&state).unwrap();
        for mode in [0o500, 0o750, 0o777] {
            fs::set_permissions(&state, fs::Permissions::from_mode(mode)).unwrap();
            assert_eq!(
                check(&state).unwrap_err().kind(),
                io::ErrorKind::PermissionDenied
            );
        }
        fs::set_permissions(&state, fs::Permissions::from_mode(0o700)).unwrap();
        check(&state).unwrap();

        let alias = fixture.0.join("alias");
        symlink(&state, &alias).unwrap();
        assert_eq!(
            check(&alias).unwrap_err().kind(),
            io::ErrorKind::PermissionDenied
        );
        let ancestor_alias = fixture.0.join("parent-alias");
        symlink(&fixture.0, &ancestor_alias).unwrap();
        assert_eq!(
            check(&ancestor_alias.join("state")).unwrap_err().kind(),
            io::ErrorKind::PermissionDenied,
        );

        let ancestor = fixture.0.join("parent");
        let nested = ancestor.join("state");
        fs::create_dir(&ancestor).unwrap();
        DirBuilder::new().mode(0o700).create(&nested).unwrap();
        fs::set_permissions(&ancestor, fs::Permissions::from_mode(0o777)).unwrap();
        assert_eq!(
            check(&nested).unwrap_err().kind(),
            io::ErrorKind::PermissionDenied
        );
        fs::set_permissions(&ancestor, fs::Permissions::from_mode(0o1777)).unwrap();
        check(&nested).unwrap();
    }

    #[test]
    fn spec_scope_001_reuse() {
        let fixture = TestDir::create();
        let opener = fixture_opener();
        let native = Native(&opener);
        let socket = fixture.0.join("project.sock");
        let journal = fixture.0.join("project.pending");
        let open = |tenant: &str, project: &str, base: Option<NonZeroU64>| {
            let (location, _) = scope::resolve(
                "s3://bucket/base",
                tenant.into(),
                project.into(),
                ForkArgs {
                    fork: base.map(|_| "build".into()),
                    from: base,
                },
                false,
            )?;
            native.validate_scope_socket(&socket)?;
            native.open_coordinator_journal(location.journal_location(), &journal, &socket)
        };
        let (_, owner) = open("tenant", "work", None).unwrap();
        for (tenant, project, base) in [
            ("other", "work", None),
            ("tenant", "other", None),
            ("tenant", "work", NonZeroU64::new(2)),
        ] {
            assert_eq!(
                open(tenant, project, base).err().unwrap().kind(),
                io::ErrorKind::InvalidData,
            );
        }
        assert_eq!(open("tenant", "work", None).unwrap().1, owner);
    }

    #[test]
    fn native_attach_attempts_socket_connection_with_unavailable_s3_credentials() {
        let fixture = TestDir::create();
        let mount = fixture.0.join("mount");
        fs::create_dir(&mount).unwrap();
        let opener = S3Opener(Err(io::ErrorKind::PermissionDenied.into()));
        let error = Native(&opener)
            .attach(
                &fixture.0.join("missing.sock"),
                &mount,
                None,
                0,
                CoordinatedWorkers::One,
            )
            .unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::NotFound);
    }

    #[test]
    fn project_mount_preflight_precedes_journal_creation() {
        let fixture = TestDir::create();
        let mount = fixture.0.join("mount");
        let journal = fixture.0.join("work.pending");
        fs::create_dir(&mount).unwrap();
        fs::write(mount.join("existing"), b"keep").unwrap();
        let opener = fixture_opener();
        let error = Native(&opener)
            .open_journal(
                &"s3://bucket/project".parse().unwrap(),
                "alice",
                &mount,
                &journal,
            )
            .err()
            .expect("nonempty mountpoint is rejected");
        assert_eq!(error.kind(), io::ErrorKind::DirectoryNotEmpty);
        assert_eq!(fs::read_dir(&fixture.0).unwrap().count(), 1);
    }

    #[test]
    fn coordinator_journal_retains_its_owner_and_checks_project_binding() {
        let fixture = TestDir::create();
        let journal_path = fixture.0.join("work.pending");
        let socket = fixture.0.join("project.sock");
        let opener = fixture_opener();
        let native = Native(&opener);
        let location = "s3://bucket/one".parse().unwrap();

        let (journal, owner_id) = native
            .open_coordinator_journal(&location, &journal_path, &socket)
            .unwrap();
        drop(journal);
        let binding = journal_identity(&location, None, opener.settings().unwrap());
        let raw_journal = FileJournal::open(&journal_path, &binding).unwrap();
        assert_eq!(owner_id, raw_journal.coordinator_id().unwrap());
        drop(raw_journal);

        assert_eq!(
            native
                .open_coordinator_journal(&location, &journal_path, &socket)
                .unwrap()
                .1,
            owner_id,
        );
        assert!(
            native
                .open_coordinator_journal(
                    &"s3://bucket/two".parse().unwrap(),
                    &journal_path,
                    &socket,
                )
                .is_err(),
        );
    }

    #[test]
    fn spec_fork_002_identity() {
        let fixture = TestDir::create();
        let journal = fixture.0.join("work.pending");
        let socket = fixture.0.join("project.sock");
        let opener = fixture_opener();
        let native = Native(&opener);
        let parent = "s3://bucket/project".parse().unwrap();
        let fork = |name, base| Fork::new(&parent, name, NonZeroU64::new(base).unwrap()).unwrap();
        let selected = ProjectLocation::Fork(fork("build", 2));
        let (_, owner) = native
            .open_coordinator_journal(selected.journal_location(), &journal, &socket)
            .unwrap();

        for other in [
            ProjectLocation::Main(parent.clone()),
            ProjectLocation::Fork(fork("build", 1)),
            ProjectLocation::Fork(fork("test", 2)),
        ] {
            let error = native
                .open_coordinator_journal(other.journal_location(), &journal, &socket)
                .err()
                .expect("journal does not belong to the other project");
            assert_eq!(error.kind(), io::ErrorKind::InvalidData);
        }

        let (_, reopened) = native
            .open_coordinator_journal(selected.journal_location(), &journal, &socket)
            .unwrap();
        assert_eq!(owner, reopened);
    }

    #[test]
    fn coordinator_socket_cannot_occupy_journal_path() {
        let fixture = TestDir::create();
        let journal = fixture.0.join("work.pending");
        let opener = fixture_opener();
        let error = Native(&opener)
            .open_coordinator_journal(&"s3://bucket/project".parse().unwrap(), &journal, &journal)
            .err()
            .expect("socket colliding with journal is rejected");
        assert_eq!(error.kind(), io::ErrorKind::InvalidInput);
    }

    #[test]
    fn journal_identity_pins_location_agent_and_backend_independently_of_credentials() {
        let settings = |credentials: &str, region: &str, endpoint| {
            S3Settings::new(
                credentials.into(),
                credentials.into(),
                Some(credentials.into()),
                Some(region.into()),
                endpoint,
            )
            .unwrap()
        };
        let location = "s3://bucket/one".parse().unwrap();
        let identity = |settings: &S3Settings| journal_identity(&location, Some("alice"), settings);
        let first = settings("first", "us-east-1", Some("http://localhost:9000"));
        let rotated = settings("second", "us-east-1", Some("http://LOCALHOST:9000/"));
        assert_eq!(identity(&first), identity(&rotated));
        assert_ne!(
            identity(&first),
            identity(&settings(
                "first",
                "us-east-1",
                Some("http://localhost:9001")
            ))
        );
        assert_ne!(
            identity(&first),
            identity(&settings("first", "us-east-1", None))
        );
        assert_ne!(
            identity(&settings("first", "us-east-1", None)),
            identity(&settings("first", "us-west-2", None)),
        );
        assert_ne!(
            identity(&first),
            journal_identity(&location, Some("bob"), &first)
        );
        assert_ne!(
            identity(&first),
            journal_identity(&"s3://bucket/two".parse().unwrap(), Some("alice"), &first),
        );
        assert_ne!(
            identity(&first),
            journal_identity(
                &"s3://different/one".parse().unwrap(),
                Some("alice"),
                &first
            ),
        );
    }
}
