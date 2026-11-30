// swift-tools-version: 6.0

import PackageDescription

let package = Package(
    name: "SQLiteNow",
    platforms: [
        .iOS(.v15),
        .macOS(.v14),
    ],
    products: [
        .plugin(
            name: "SQLiteNowGeneratePlugin",
            targets: ["SQLiteNowGeneratePlugin"]
        ),
        .library(
            name: "SQLiteNowCoreRuntime",
            targets: ["SQLiteNowCoreRuntime"]
        ),
        .library(
            name: "SQLiteNowSyncRuntime",
            targets: ["SQLiteNowSyncRuntime"]
        ),
        .library(
            name: "SQLiteNowCoreSupport",
            targets: ["SQLiteNowCoreSupport"]
        ),
        .library(
            name: "SQLiteNowSyncSupport",
            targets: ["SQLiteNowSyncSupport"]
        ),
    ],
    targets: [
        .binaryTarget(
            name: "SQLiteNowCompiler",
            url: "https://github.com/mobiletoly/sqlitenow-kmp/releases/download/v0.21.0/SQLiteNowCompiler-0.21.0.artifactbundle.zip",
            checksum: "54df100e721ec1a54505d4960c9b888d3b7b0cca2603b6a8d2126d0087d46fee"
        ),
        .binaryTarget(
            name: "SQLiteNowCoreRuntime",
            url: "https://github.com/mobiletoly/sqlitenow-kmp/releases/download/v0.21.0/SQLiteNowCoreRuntime-0.21.0.xcframework.zip",
            checksum: "56f9acaf3b44597721ab21a9783d292dc6fd9b92064e1a567818d2269af3ba73"
        ),
        .binaryTarget(
            name: "SQLiteNowSyncRuntime",
            url: "https://github.com/mobiletoly/sqlitenow-kmp/releases/download/v0.21.0/SQLiteNowSyncRuntime-0.21.0.xcframework.zip",
            checksum: "0e53d408e3510df73f8c1736f130ec3d3fa353bdc03ff3a397f9a019ba691e03"
        ),
        .target(
            name: "SQLiteNowCoreSupport",
            dependencies: ["SQLiteNowCoreRuntime"],
            path: "swift/support/Sources/SQLiteNowCoreSupport"
        ),
        .target(
            name: "SQLiteNowSyncSupport",
            dependencies: ["SQLiteNowSyncRuntime"],
            path: "swift/support/Sources/SQLiteNowSyncSupport"
        ),
        .target(
            name: "SQLiteNowGenerateCore",
            path: "swift/plugin/sqlitenow-plugin/Sources/SQLiteNowGenerateCore",
            resources: [
                .copy("Resources"),
            ]
        ),
        .executableTarget(
            name: "SQLiteNowGenerateTool",
            dependencies: ["SQLiteNowGenerateCore"],
            path: "swift/plugin/sqlitenow-plugin/Sources/SQLiteNowGenerateTool"
        ),
        .plugin(
            name: "SQLiteNowGeneratePlugin",
            capability: .command(
                intent: .custom(
                    verb: "sqlitenow-generate",
                    description: "Generate SQLiteNow Swift package sources"
                ),
                permissions: [
                    .writeToPackageDirectory(reason: "Generate SQLiteNow package output under SQLiteNowGenerated"),
                ]
            ),
            dependencies: ["SQLiteNowGenerateTool", "SQLiteNowCompiler"],
            path: "swift/plugin/sqlitenow-plugin/Plugins/SQLiteNowGeneratePlugin"
        ),
        .testTarget(
            name: "SQLiteNowGenerateCoreTests",
            dependencies: ["SQLiteNowGenerateCore"],
            path: "swift/plugin/sqlitenow-plugin/Tests/SQLiteNowGenerateCoreTests"
        ),
    ]
)
