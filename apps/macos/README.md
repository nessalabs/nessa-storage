# Nessa Storage for macOS

The launcher mounts one S3 video as a read-only volume and opens it in Finder. The CLI streams video ranges through a bounded in-memory cache.

## Build

On macOS 14 or newer, install the Xcode command-line tools, Rust 1.97 or newer, `pkgconf`, and [macFUSE](https://macfuse.github.io/). Complete any macFUSE approval prompts in System Settings. The Rust build locates macFUSE through `pkg-config --modversion fuse`.

From the repository root, build the CLI and then the launcher.

```sh
cargo build --release --locked -p nessa-storage
./apps/macos/package.sh
```

To package a CLI built elsewhere, pass its path to `package.sh`. The script builds the SwiftUI launcher and creates a locally signed `target/macos/Nessa Storage.app`.

## Mount a video

Export the credentials for your S3 service in the Terminal session that launches the app. The bundled CLI inherits these environment variables.

- `AWS_ACCESS_KEY_ID` and `AWS_SECRET_ACCESS_KEY` are required.
- `AWS_SESSION_TOKEN` is required when using temporary AWS credentials.
- Use the [object store settings](../../README.md#choose-an-object-store) for your provider. `AWS_REGION` defaults to `auto` for recognized Cloudflare R2 and Railway endpoints and `us-east-1` elsewhere.
- For R2 and current Railway buckets, set `AWS_ENDPOINT_URL` to the S3 API endpoint without the bucket name. Leave it unset for Amazon S3. For local Floci, set it to `http://127.0.0.1:4566` and export the access key and secret configured for your instance.

Start the app from that session.

```sh
"./target/macos/Nessa Storage.app/Contents/MacOS/NessaStorage"
```

Enter the video’s `s3://bucket/path/clip.mov` URI and click **Mount Video**. When the drive is ready, click **Open in Finder**, then open the displayed file in your video player.

Close the video and any Finder preview before clicking **Unmount** or choosing **Quit Nessa Storage**. If macOS reports the volume is busy, the app stays open so you can close the files and retry.

## Testing and layers

Run `just test swift` from the repository root with Swift 6 and the [development tools](../../README.md#development). On Linux, this checks [domain transitions](Sources/NessaStorageDomain/MountState.swift) and [session orchestration](Sources/NessaStorageApplication/MountController.swift) using fake effects. It requires no S3 account or macFUSE installation. On macOS, SwiftPM also includes the desktop executable.

[MountPresentation](Sources/NessaStorage/MountPresentation.swift) maps typed state to the copy and icons displayed by SwiftUI. [MacLauncherEffects](Sources/NessaStorage/MacLauncherEffects.swift) implements the platform calls. See the [launcher lifecycle](../../docs/state/launcher.md) for cleanup and quit behavior.

For an interactive check, use a disposable object. Verify that Finder opens the expected read-only file, seek in a player, hold the file open during unmount, then close it and retry. Check that the child exits and the temporary directory is removed.
