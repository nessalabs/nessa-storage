// swift-tools-version: 5.9
import PackageDescription

let package = Package(
    name: "NessaStorage",
    platforms: [.macOS(.v14)],
    products: [.executable(name: "NessaStorage", targets: ["NessaStorage"])],
    targets: [.executableTarget(name: "NessaStorage")]
)
