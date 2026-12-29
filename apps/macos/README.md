# Nessa Storage for macOS

Mount a writable Cloudflare R2 or Railway project in Finder, or open a single S3 video as a read-only drive. Use disposable projects while Finder and live provider testing continues.

## Build and set up macFUSE

On macOS 14 or newer, install Xcode command-line tools with Swift 6, Rust 1.97 or newer, `pkgconf`, and version 5.5 or later of [macFUSE](https://macfuse.github.io/). The Rust build finds macFUSE through `pkg-config --modversion fuse`.

To use FSKit with macFUSE 5.5 on macOS 26, enable **macFUSE (local)** under **System Settings → General → Login Items & Extensions → By Category → File System Extensions**. The **By App** toggle can be unreliable. [macFUSE issue 1194](https://github.com/macfuse/macfuse/issues/1194#issuecomment-5470510841)

The app requests the FSKit backend for **Project** on macOS 15.4 or newer. Earlier versions use the macFUSE default. The signed CLI has passed a macOS 26.6 check against a disposable S3 emulator. The check covered a multi-megabyte file, replacement by rename, recovery while mounted and replay after an offline eject. Test the provider separately before storing important files.

From the repository root, build the CLI and package the app.

```sh
cargo build --release --locked -p nessa-storage
./apps/macos/package.sh
```

To package a macOS CLI built elsewhere, pass its path to `package.sh`. The script creates a locally signed `target/macos/Nessa Storage.app`.

## Mount a writable project

1. In Finder, open `Nessa Storage.app`. The app opens in **Project** mode.
2. Choose **Cloudflare R2** or **Railway**. For R2, enter the 32-digit hexadecimal account ID and select the bucket's jurisdiction. For Railway, use the bucket name from **Credentials** for the current Railway endpoint.
3. Enter the bucket, a dedicated project prefix such as `projects/main`, and the bucket's S3 key pair. Use a fresh prefix for a new project. Existing bucket files stay outside the drive. The project needs the [storage permissions for independent mounts](../../README.md#share-a-project).
4. To reconnect on app launch, select **Remember and reconnect on launch**. Click **Mount Project**, then **Open in Finder** when the drive appears.

**Read cache and local recovery** lets you set the in-memory read cache from 0 to 1024 MiB. It defaults to 48 MiB, and 0 disables retention. A separate journal on this Mac retains pending edits after they are saved locally. To recover them, mount the same provider endpoint, bucket and exact prefix. You can change the cache size or rotate keys and still use the same journal.

**Connected** means the last completed sync succeeded. **Cloud sync is retrying** means the drive remains attached while the worker retries. Reads of uncached data can fail during an outage. If a conflict notice appears, inspect the preserved copy in the project.

Close project files and previews before clicking **Disconnect**. A busy volume stays open so you can close files and retry. If final sync fails, mount the same project again to resume sync with the retained journal. Keep the app's data in `~/Library/Application Support/Nessa Storage` while pending edits need recovery. If an earlier drive still occupies the mount point, eject that drive in Finder before retrying.

The app stores one saved project and its keys in Keychain when you opt in. **Quit Nessa Storage** keeps that profile. **Disconnect**, **Forget Saved Project**, or mounting with **Remember and reconnect on launch** off clears it when Keychain allows the change. The journal remains available in each case.

## Mount a video

Export the credentials for your S3 service in the Terminal session that launches the app. The video command inherits that environment.

- Set `AWS_ACCESS_KEY_ID` and `AWS_SECRET_ACCESS_KEY`. Set `AWS_SESSION_TOKEN` for temporary credentials.
- Set the [object store endpoint and region](../../README.md#choose-an-object-store) for your provider.

Start the app from that session.

```sh
"./target/macos/Nessa Storage.app/Contents/MacOS/NessaStorage"
```

Select **Single Video**, enter an object URI such as `s3://example-bucket/media/clip.mov`, and click **Mount Video**. Click **Open in Finder** when the drive is ready. Close the file and any preview before clicking **Unmount** or choosing **Quit Nessa Storage**.

## Verification

Run `just test swift` with Swift 6 and the [development tools](../../README.md#development). The suite exercises pure transitions and fake effects on Linux and macOS. The macOS tests also exercise native path reservation and construction of child process inputs. See the [launcher feature](../../design/features/storage/launcher.md) and [lifecycle](../../docs/state/launcher.md).

On a Mac with a disposable project, check Finder writes, network interruption and recovery, busy disconnect, quit and saved reconnect. Check that one video still opens read-only and seeks in a player. The native adapter tests cover a subset of this path.
