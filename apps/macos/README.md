# Nessa Storage for macOS

The launcher mounts one S3 video as a read-only volume and opens it in Finder. The CLI streams video ranges through a bounded in-memory cache.

## Build

On macOS 14 or newer, install the Xcode command-line tools, the repository's Rust toolchain, `pkgconf`, and [macFUSE](https://macfuse.github.io/). Complete any macFUSE approval prompts in System Settings. The Rust build locates macFUSE through `pkg-config --modversion fuse`.

From the repository root:

```sh
cargo build --release -p nessa-storage
./apps/macos/package.sh
```

To package a CLI built elsewhere, pass its path to `package.sh`. The script builds the SwiftUI launcher and creates a locally signed `target/macos/Nessa Storage.app`.

## Mount a video

Export the credentials for your S3 service in the Terminal session that launches the app. The bundled CLI inherits these environment variables.

- `AWS_ACCESS_KEY_ID` and `AWS_SECRET_ACCESS_KEY` are required.
- `AWS_SESSION_TOKEN` is required when using temporary AWS credentials.
- `AWS_REGION` defaults to `us-east-1` when unset.
- `AWS_ENDPOINT_URL` optionally overrides the AWS endpoint. For local Floci, set it to `http://127.0.0.1:4566` and export the access key and secret configured for your instance.

Start the app from that session.

```sh
"./target/macos/Nessa Storage.app/Contents/MacOS/NessaStorage"
```

Enter the video’s `s3://bucket/path/clip.mov` URI and click **Mount Video**. When the drive is ready, click **Open in Finder**, then open the displayed file in your video player.

Close the video and any Finder preview before clicking **Unmount** or choosing **Quit Nessa Storage**. If macOS reports the volume is busy, the app stays open so you can close the files and retry.
