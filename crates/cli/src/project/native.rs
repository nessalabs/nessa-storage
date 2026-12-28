use std::{
    fmt::Write,
    io,
    path::{Path, PathBuf},
    sync::Arc,
    time::Duration,
};

use nessa_storage_core::ObjectLocation;
use nessa_storage_journal::FileJournal;
use nessa_storage_mount::{mount_project, prepare_mountpoint};
use nessa_storage_project::{Journal, Store, Workspace, digest};
use nessa_storage_s3::{S3Project, S3Settings};
use serde_json::json;

use super::Effects;
use crate::S3Opener;

pub(crate) struct Native<'a>(pub(crate) &'a S3Opener);

impl Effects for Native<'_> {
    fn open_store(&self, location: &ObjectLocation) -> io::Result<Arc<dyn Store>> {
        Ok(Arc::new(S3Project::open(location, self.0.settings()?)?))
    }

    fn open_journal(
        &self,
        location: &ObjectLocation,
        agent: &str,
        mountpoint: &Path,
        journal: &Path,
    ) -> io::Result<(Arc<dyn Journal>, PathBuf)> {
        let mountpoint = prepare_mountpoint(mountpoint)?;
        let identity = journal_identity(location, agent, self.0.settings()?);
        Ok((
            Arc::new(FileJournal::open_outside(journal, &identity, &mountpoint)?),
            mountpoint,
        ))
    }

    fn mount(
        &self,
        workspace: Arc<Workspace>,
        mountpoint: &Path,
        poll: Duration,
    ) -> io::Result<()> {
        mount_project(workspace, mountpoint, poll)
    }
}

fn journal_identity(location: &ObjectLocation, agent: &str, settings: &S3Settings) -> String {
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
        fs,
        sync::atomic::{AtomicU64, Ordering},
    };

    use super::*;

    struct TestDir(PathBuf);

    impl TestDir {
        fn create() -> Self {
            static NEXT: AtomicU64 = AtomicU64::new(0);
            let parent = std::env::temp_dir();
            loop {
                let path = parent.join(format!(
                    "nessa-project-cli-{}-{}",
                    std::process::id(),
                    NEXT.fetch_add(1, Ordering::Relaxed),
                ));
                match fs::create_dir(&path) {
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

    #[test]
    fn project_mount_preflight_precedes_journal_creation() {
        let fixture = TestDir::create();
        let mount = fixture.0.join("mount");
        let journal = fixture.0.join("work.pending");
        fs::create_dir(&mount).unwrap();
        fs::write(mount.join("existing"), b"keep").unwrap();
        let opener = S3Opener(S3Settings::new(
            "fixture-access-key".into(),
            "fixture-secret-key".into(),
            None,
            None,
            None,
        ));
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
        let identity = |settings: &S3Settings| journal_identity(&location, "alice", settings);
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
        assert_ne!(identity(&first), journal_identity(&location, "bob", &first));
        assert_ne!(
            identity(&first),
            journal_identity(&"s3://bucket/two".parse().unwrap(), "alice", &first),
        );
        assert_ne!(
            identity(&first),
            journal_identity(&"s3://different/one".parse().unwrap(), "alice", &first),
        );
    }
}
