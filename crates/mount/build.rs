fn main() {
    if std::env::var_os("CARGO_CFG_TARGET_OS").as_deref() == Some("macos".as_ref()) {
        println!(
            "cargo::rustc-link-search=framework=/Library/Filesystems/macfuse.fs/Contents/Frameworks"
        );
    }
}
