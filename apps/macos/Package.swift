// swift-tools-version: 5.9
import PackageDescription

let package = Package(
    name: "NessaStorage",
    platforms: [.macOS(.v14)],
    targets: [
        .target(name: "NessaStorageDomain"),
        .target(name: "NessaStorageApplication", dependencies: ["NessaStorageDomain"]),
        .testTarget(name: "NessaStorageDomainTests", dependencies: ["NessaStorageDomain"]),
        .testTarget(name: "NessaStorageTests", dependencies: ["NessaStorageApplication", "NessaStorageDomain"]),
    ]
)

#if os(macOS)
package.products.append(.executable(name: "NessaStorage", targets: ["NessaStorage"]))
package.targets.append(.executableTarget(
    name: "NessaStorage",
    dependencies: ["NessaStorageApplication", "NessaStorageDomain"]
))
package.targets.append(.testTarget(
    name: "NessaStorageMacTests",
    dependencies: ["NessaStorage", "NessaStorageDomain"]
))
#endif
