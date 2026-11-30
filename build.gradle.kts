import org.jetbrains.kotlin.gradle.targets.js.nodejs.NodeJsEnvSpec
import org.jetbrains.kotlin.gradle.targets.js.nodejs.NodeJsPlugin
import org.jetbrains.kotlin.gradle.targets.js.nodejs.NodeJsRootPlugin
import groovy.json.JsonSlurper
import java.io.File
import java.security.MessageDigest
import org.gradle.api.GradleException
import org.gradle.api.tasks.Exec

plugins {
    alias(libs.plugins.androidLibrary) apply false
    alias(libs.plugins.androidApplication) apply false
    alias(libs.plugins.androidKotlinMultiplatformLibrary) apply false
    alias(libs.plugins.jetbrainsCompose) apply false
    alias(libs.plugins.composeCompiler) apply false
    alias(libs.plugins.kotlinMultiplatform) apply false
    alias(libs.plugins.mavenPublish) apply false
    alias(libs.plugins.kotlin.jvm) apply false
    alias(libs.plugins.serialization) apply false
    alias(libs.plugins.kotlin.android) apply false
}

apply(from = "gradle/swiftpm-plugin-release.gradle.kts")

val swiftPackageDefaultAppleTargets = listOf("macosArm64", "iosArm64", "iosSimulatorArm64")
val swiftPackageDefaultMinimumIos = "15"
val swiftPackageDefaultMinimumMacos = "14"

// Kotlin/JS uses Yarn v1 internally; with Node 24+ it emits `url.parse()` deprecation warnings during `kotlinNpmInstall`.
// Pin a supported Node 22 LTS baseline for quieter, reproducible builds.
plugins.withType<NodeJsRootPlugin> {
    extensions.configure<NodeJsEnvSpec> {
        version.convention("22.15.0")
    }
}

allprojects {
    plugins.withType<NodeJsPlugin> {
        extensions.configure<NodeJsEnvSpec> {
            version.convention("22.15.0")
        }
    }
}

fun registerOversqliteExecTask(
    name: String,
    description: String,
    env: Map<String, String> = emptyMap(),
    arguments: List<String>,
    alwaysRun: Boolean = false,
) {
    tasks.register<Exec>(name) {
        group = "verification"
        this.description = description
        workingDir = rootDir
        executable = rootProject.file("gradlew").absolutePath
        args(arguments + "--no-daemon" + if (alwaysRun) listOf("--rerun-tasks") else emptyList())
        environment(env)
        if (name.startsWith("oversqliteRealserver")) {
            val requiredUrl = if (name.contains("Android")) {
                "OVERSQLITE_ANDROID_REAL_SERVER_SMOKE_BASE_URL"
            } else {
                "OVERSQLITE_REAL_SERVER_SMOKE_BASE_URL"
            }
            doFirst {
                check(!System.getenv(requiredUrl).isNullOrBlank()) {
                    "$name requires an explicit $requiredUrl for its owned authority fixture"
                }
            }
        }
    }
}

fun oversqliteWebEnv(
    platform: Boolean,
    realServer: Boolean,
    heavy: Boolean,
    baseUrl: String? = null,
): Map<String, String> =
    buildMap {
        put("OVERSQLITE_PLATFORM_TESTS", platform.toString())
        put("OVERSQLITE_REALSERVER_TESTS", realServer.toString())
        put("OVERSQLITE_REALSERVER_HEAVY", heavy.toString())
        if (baseUrl != null) {
            put("OVERSQLITE_REAL_SERVER_SMOKE_BASE_URL", baseUrl)
        }
    }

fun sha256(file: File): String {
    val digest = MessageDigest.getInstance("SHA-256")
    file.inputStream().use { input ->
        val buffer = ByteArray(64 * 1024)
        while (true) {
            val count = input.read(buffer)
            if (count < 0) break
            digest.update(buffer, 0, count)
        }
    }
    return digest.digest().joinToString("") { byte -> "%02x".format(byte) }
}

fun verifyNoLegacySqlJsProductionResidue(root: File, owner: String) {
    check(root.isDirectory) { "$owner production output is missing: $root" }
    val forbiddenAssetNames = setOf(
        "sqlitenow-sqljs.js",
        "sqlitenow-indexeddb.js",
        "sql-wasm.wasm",
    )
    val forbiddenResolutionTokens = listOf(
        "'sql.js",
        "\"sql.js",
        "require('sql.js",
        "require(\"sql.js",
        "from 'sql.js",
        "from \"sql.js",
        "SqlJsSQLiteConnection",
        "sqlitenow-sqljs",
        "sqlitenow-indexeddb",
        "sql-wasm.wasm",
    )
    val files = root.walkTopDown()
        .filter { it.isFile }
        .toList()
    val forbiddenAssets = files
        .filter { it.name in forbiddenAssetNames }
        .map { it.relativeTo(root).invariantSeparatorsPath }
    check(forbiddenAssets.isEmpty()) {
        "$owner contains forbidden SQL.js compatibility assets: ${forbiddenAssets.sorted()}"
    }
    val forbiddenMatches = files
        .filter { it.extension in setOf("json", "js", "mjs", "cjs") }
        .mapNotNull { file ->
            val text = file.readText()
            forbiddenResolutionTokens
                .firstOrNull { token -> token in text }
                ?.let { token -> "${file.relativeTo(root).invariantSeparatorsPath}: $token" }
        }
    check(forbiddenMatches.isEmpty()) {
        "$owner still resolves SQL.js or legacy assets: ${forbiddenMatches.sorted()}"
    }
}

tasks.register<Exec>("oversqliteCrossRepoConformance") {
    group = "verification"
    description = "Runs the fail-closed Oversqlite conformance checks against Go-owned Swagger and recovery authorities."
    workingDir = rootDir

    doFirst {
        val propertyPath = providers.gradleProperty("goOversyncRepo").orNull
        val environmentPath = providers.environmentVariable("GO_OVERSYNC_REPO").orNull
        val (resolution, configuredPath) = when {
            propertyPath != null -> "property" to propertyPath
            environmentPath != null -> "environment" to environmentPath
            else -> "sibling" to File(rootDir.parentFile, "go-oversync").path
        }
        val goRoot = File(configuredPath).absoluteFile.normalize()
        val goMod = File(goRoot, "go.mod")
        val swagger = File(goRoot, "swagger/two_way_sync.yaml")
        if (!goRoot.isDirectory || !goMod.isFile || !swagger.isFile) {
            throw GradleException(
                "oversqliteCrossRepoConformance requires a complete go-oversync checkout containing " +
                    "go.mod and swagger/two_way_sync.yaml; set -PgoOversyncRepo, GO_OVERSYNC_REPO, " +
                    "or check out ../go-oversync",
            )
        }

        logger.lifecycle("go_oversync_resolution=$resolution")
        logger.lifecycle("go_oversync_root=${goRoot.canonicalPath}")
        logger.lifecycle("go_mod_sha256=${sha256(goMod)}")
        logger.lifecycle("swagger_sha256=${sha256(swagger)}")
        logger.lifecycle("go_owned_fixture_inputs=none")

        executable = rootProject.file("gradlew").absolutePath
        val recordEvidence = providers.environmentVariable("SQLITENOW_CONFORMANCE_EVIDENCE").isPresent
        val ordinaryRerun = recordEvidence &&
            providers.gradleProperty("sqlitenow.ordinaryPairedRerun").orNull == "true"
        args(
            ":library-oversqlite:oversqliteCrossRepoConformanceJvm",
            "--no-daemon",
            "--console=plain",
            if (ordinaryRerun) "--rerun" else "--rerun-tasks",
        )
        if (recordEvidence) {
            args("--init-script", rootProject.file("tools/qualification/profiles/paired-conformance.init.gradle"))
        }
        environment("GO_OVERSYNC_REPO", goRoot.canonicalPath)
    }
}

val localOnlyOversqliteHeavyRealserverTaskPaths =
    setOf(
        ":oversqliteRealserverJvmHeavy",
        ":oversqliteRealserverAllHeavy",
        ":oversqliteRealserverAndroidHeavy",
        ":oversqliteRealserverJvmHarnessHeavy",
        ":oversqliteRealserverIosSimulatorArm64Heavy",
        ":oversqliteRealserverMacosArm64Heavy",
        ":oversqliteRealserverJsNodeHeavy",
        ":oversqliteRealserverWasmBrowserHeavy",
        ":library-oversqlite:jvmRealServerSharedConnectionStress",
        ":library-oversqlite:jvmRealServerSharedStress",
    )

gradle.taskGraph.whenReady {
    if (System.getenv("GITHUB_ACTIONS") != "true") return@whenReady
    val requestedHeavyTask = allTasks.firstOrNull { it.path in localOnlyOversqliteHeavyRealserverTaskPaths }
    if (requestedHeavyTask != null) {
        throw GradleException(
            "${requestedHeavyTask.path} is a local-only heavy realserver task and must not run with GITHUB_ACTIONS=true",
        )
    }
}

fun registerCorePlatformExecTask(
    name: String,
    description: String,
    arguments: List<String>,
) {
    tasks.register<Exec>(name) {
        group = "verification"
        this.description = description
        workingDir = rootDir
        executable = rootProject.file("gradlew").absolutePath
        args(arguments + "--no-daemon")
    }
}

fun findExecutableOnPath(name: String): File? =
    System.getenv("PATH")
        .orEmpty()
        .split(File.pathSeparator)
        .asSequence()
        .filter { it.isNotBlank() }
        .map { File(it, name) }
        .firstOrNull { it.isFile && it.canExecute() }

fun manifestString(manifest: Map<*, *>, key: String): String =
    manifest[key] as? String ?: error("Expected manifest $key to be a string.")

fun manifestStringList(manifest: Map<*, *>, key: String): List<String> =
    (manifest[key] as? List<*>)?.map {
        it as? String ?: error("Expected manifest $key to contain only strings.")
    } ?: error("Expected manifest $key to be a string array.")

fun requireManifestString(manifest: Map<*, *>, key: String, expected: String) {
    val actual = manifestString(manifest, key)
    require(actual == expected) {
        "Expected manifest $key=$expected, got $actual."
    }
}

fun requireManifestStringList(manifest: Map<*, *>, key: String, expected: List<String>) {
    val actual = manifestStringList(manifest, key)
    require(actual == expected) {
        "Expected manifest $key=$expected, got $actual."
    }
}

fun registerSwiftSampleManifestValidationTask(
    name: String,
    generateTaskName: String,
    generatedPackageDir: org.gradle.api.file.Directory,
    databaseName: String,
    swiftPackageName: String,
    runtimeMode: String,
    runtimeModuleName: String,
    expectedGeneratedSwiftFiles: List<String>,
    expectedSyncTables: List<Pair<String, String>> = emptyList(),
) {
    tasks.register(name) {
        group = "verification"
        description = "Validates $databaseName generated Swift package metadata."
        dependsOn(generateTaskName)

        val manifestFile = generatedPackageDir.file(".sqlitenow/package-manifest.json")
        inputs.file(manifestFile)
        inputs.file(generatedPackageDir.file("Package.swift"))
        inputs.dir(generatedPackageDir.dir("Sources"))

        doLast {
            @Suppress("UNCHECKED_CAST")
            val manifest = JsonSlurper().parse(manifestFile.asFile) as Map<*, *>
            val manifestVersion = (manifest["manifestVersion"] as? Number)?.toInt()
            require(manifestVersion == 3) {
                "Expected manifest manifestVersion=3, got $manifestVersion."
            }

            val sqliteNowVersion = providers.gradleProperty("sqlitenow.version").get()
            requireManifestString(manifest, "sqliteNowVersion", sqliteNowVersion)
            requireManifestString(manifest, "generatorVersion", sqliteNowVersion)
            requireManifestString(manifest, "databaseName", databaseName)
            requireManifestString(manifest, "packageName", swiftPackageName)
            requireManifestString(manifest, "swiftTargetName", swiftPackageName)
            requireManifestString(manifest, "runtimeMode", runtimeMode)
            requireManifestStringList(manifest, "runtimeBinaryTargets", listOf(runtimeModuleName))
            requireManifestString(manifest, "runtimeArtifactKind", "localXcframework")
            requireManifestStringList(manifest, "runtimeArtifactPaths", listOf("Binaries/$runtimeModuleName.xcframework"))
            requireManifestStringList(manifest, "requestedAppleTargets", swiftPackageDefaultAppleTargets)
            requireManifestString(manifest, "frameworkMode", "dynamic")
            requireManifestString(manifest, "generatedBy", "swift package plugin --allow-writing-to-package-directory sqlitenow-generate")

            val minimumPlatforms = manifest["minimumPlatforms"] as? Map<*, *>
                ?: error("Expected manifest minimumPlatforms object.")
            require(minimumPlatforms["iOS"] == swiftPackageDefaultMinimumIos) {
                "Expected manifest minimumPlatforms.iOS=$swiftPackageDefaultMinimumIos, got ${minimumPlatforms["iOS"]}."
            }
            require(minimumPlatforms["macOS"] == swiftPackageDefaultMinimumMacos) {
                "Expected manifest minimumPlatforms.macOS=$swiftPackageDefaultMinimumMacos, got ${minimumPlatforms["macOS"]}."
            }

            val generatedSwiftFiles = manifestStringList(manifest, "generatedSwiftFiles")
            expectedGeneratedSwiftFiles.forEach { expected ->
                require(expected in generatedSwiftFiles) {
                    "Expected generatedSwiftFiles to include $expected, got $generatedSwiftFiles."
                }
            }

            if (runtimeMode == "sync") {
                val actualSyncTables = (manifest["syncTables"] as? List<*>)
                    ?.map { table ->
                        val tableMap = table as? Map<*, *> ?: error("Expected sync table object, got $table.")
                        (tableMap["tableName"] as? String ?: error("Expected sync tableName.")) to
                            (tableMap["syncKeyColumnName"] as? String ?: error("Expected syncKeyColumnName."))
                    }
                    ?: error("Expected manifest syncTables array.")
                require(actualSyncTables == expectedSyncTables) {
                    "Expected manifest syncTables=$expectedSyncTables, got $actualSyncTables."
                }
            }
        }
    }
}

fun registerSwiftRuntimeArtifactManifestValidationTask(
    name: String,
    packageTaskPath: String,
    manifestDirectoryPath: String,
    runtimeMode: String,
    runtimeModuleName: String,
) {
    tasks.register(name) {
        group = "verification"
        description = "Validates $runtimeModuleName runtime artifact metadata defaults."
        dependsOn(packageTaskPath)

        val manifestFile = providers.gradleProperty("sqlitenow.version").map { version ->
            file("$manifestDirectoryPath/$runtimeModuleName-$version.artifact-manifest.json")
        }
        inputs.file(manifestFile)

        doLast {
            @Suppress("UNCHECKED_CAST")
            val manifest = JsonSlurper().parse(manifestFile.get()) as Map<*, *>
            val manifestVersion = (manifest["manifestVersion"] as? Number)?.toInt()
            require(manifestVersion == 1) {
                "Expected manifest manifestVersion=1, got $manifestVersion."
            }

            val sqliteNowVersion = providers.gradleProperty("sqlitenow.version").get()
            requireManifestString(manifest, "sqliteNowVersion", sqliteNowVersion)
            requireManifestString(manifest, "runtimeMode", runtimeMode)
            requireManifestString(manifest, "runtimeModuleName", runtimeModuleName)
            requireManifestString(manifest, "frameworkMode", "dynamic")
            requireManifestStringList(manifest, "requestedAppleTargets", swiftPackageDefaultAppleTargets)

            val minimumPlatforms = manifest["minimumPlatforms"] as? Map<*, *>
                ?: error("Expected manifest minimumPlatforms object.")
            require(minimumPlatforms["iOS"] == swiftPackageDefaultMinimumIos) {
                "Expected manifest minimumPlatforms.iOS=$swiftPackageDefaultMinimumIos, got ${minimumPlatforms["iOS"]}."
            }
            require(minimumPlatforms["macOS"] == swiftPackageDefaultMinimumMacos) {
                "Expected manifest minimumPlatforms.macOS=$swiftPackageDefaultMinimumMacos, got ${minimumPlatforms["macOS"]}."
            }
        }
    }
}

fun registerSwiftSampleLeakCheckTask(
    name: String,
    generateTaskName: String,
    generatedPackageDir: org.gradle.api.file.Directory,
    forbiddenTokenPatterns: List<String>,
) {
    tasks.register(name) {
        group = "verification"
        description = "Checks generated Swift package source for forbidden implementation leak tokens."
        dependsOn(generateTaskName)

        val sourceDir = generatedPackageDir.dir("Sources")
        inputs.dir(sourceDir)

        doLast {
            val forbiddenRegexes = forbiddenTokenPatterns.map { it.toRegex() }
            val leaks = sourceDir.asFile
                .walkTopDown()
                .filter { it.isFile && it.extension == "swift" }
                .flatMap { file ->
                    val text = file.readText()
                    forbiddenRegexes
                        .filter { regex -> regex.containsMatchIn(text) }
                        .map { regex -> "${file.relativeTo(sourceDir.asFile).invariantSeparatorsPath}: ${regex.pattern}" }
                }
                .toList()
            require(leaks.isEmpty()) {
                "Generated Swift package leaked forbidden support tokens:\n${leaks.joinToString("\n")}"
            }
        }
    }
}

val swiftOnlyCoreFixtureDir = layout.projectDirectory.dir("swift/fixtures/swiftpm/swift-only-core")
val swiftOnlyCoreGeneratedPackageDir = swiftOnlyCoreFixtureDir.dir("SQLiteNowGenerated/SwiftOnlyCoreDatabaseSQLiteNow")
val swiftOnlyCoreConsumerDir = swiftOnlyCoreFixtureDir.dir("Consumer")
val swiftOnlyCoreXcodeProject = swiftOnlyCoreFixtureDir.dir("XcodeConsumer/SwiftOnlyCoreXcodeApp.xcodeproj")
val swiftOnlyCoreXcodeDerivedDataDir = swiftOnlyCoreFixtureDir.dir(".build/xcode-derived-data")
val swiftOnlyCoreConsumerScratchDir = layout.buildDirectory.dir("swiftpm/swift-only-core-consumer")
val swiftOnlySyncFixtureDir = layout.projectDirectory.dir("swift/fixtures/swiftpm/swift-only-sync")
val swiftOnlySyncGeneratedPackageDir = swiftOnlySyncFixtureDir.dir("SQLiteNowGenerated/SwiftOnlySyncDatabaseSQLiteNow")
val swiftOnlySyncConsumerDir = swiftOnlySyncFixtureDir.dir("Consumer")
val swiftOnlySyncXcodeProject = swiftOnlySyncFixtureDir.dir("XcodeConsumer/SwiftOnlySyncXcodeApp.xcodeproj")
val swiftOnlySyncXcodeDerivedDataDir = swiftOnlySyncFixtureDir.dir(".build/xcode-derived-data")
val swiftOnlySyncConsumerScratchDir = layout.buildDirectory.dir("swiftpm/swift-only-sync-consumer")
val sampleSwiftDir = layout.projectDirectory.dir("swift/samples/core")
val sampleSwiftGeneratedPackageDir = sampleSwiftDir.dir("SQLiteNowGenerated/NowSampleDatabaseSQLiteNow")
val sampleSwiftXcodeProject = sampleSwiftDir.dir("iosApp/iosApp.xcodeproj")
val sampleSwiftXcodeDerivedDataDir = sampleSwiftDir.dir(".build/xcode-derived-data")
val sampleSyncSwiftDir = layout.projectDirectory.dir("swift/samples/sync")
val sampleSyncSwiftGeneratedPackageDir = sampleSyncSwiftDir.dir("SQLiteNowGenerated/NowSampleSyncDatabaseSQLiteNow")
val sampleSyncSwiftXcodeProject = sampleSyncSwiftDir.dir("iosApp/iosApp.xcodeproj")
val sampleSyncSwiftXcodeDerivedDataDir = sampleSyncSwiftDir.dir(".build/xcode-derived-data")
val swiftSampleForbiddenTokenPatterns = listOf(
    "Kotlin",
    "Ktor",
    "StateFlow",
    "Flow<",
    "Result<",
    "Throwable",
    "KotlinByteArray",
    "Coroutine",
    "\\bKt\\b",
)

registerSwiftRuntimeArtifactManifestValidationTask(
    name = "swiftCoreRuntimeDebugArtifactManifestDefaults",
    packageTaskPath = ":swift:runtime:core:packageDebugRuntimeArtifact",
    manifestDirectoryPath = "swift/runtime/core/build/runtime-artifacts",
    runtimeMode = "core",
    runtimeModuleName = "SQLiteNowCoreRuntime",
)

registerSwiftRuntimeArtifactManifestValidationTask(
    name = "swiftSyncRuntimeDebugArtifactManifestDefaults",
    packageTaskPath = ":swift:runtime:sync:packageDebugRuntimeArtifact",
    manifestDirectoryPath = "swift/runtime/sync/build/runtime-artifacts",
    runtimeMode = "sync",
    runtimeModuleName = "SQLiteNowSyncRuntime",
)

tasks.register("swiftRuntimeDebugArtifactManifestDefaults") {
    group = "verification"
    description = "Validates debug Swift runtime artifact metadata defaults."
    dependsOn(
        "swiftCoreRuntimeDebugArtifactManifestDefaults",
        "swiftSyncRuntimeDebugArtifactManifestDefaults",
    )
}

registerSwiftRuntimeArtifactManifestValidationTask(
    name = "swiftCoreRuntimeReleaseArtifactManifestDefaults",
    packageTaskPath = ":swift:runtime:core:packageReleaseRuntimeArtifact",
    manifestDirectoryPath = "swift/runtime/core/build/runtime-release-artifacts",
    runtimeMode = "core",
    runtimeModuleName = "SQLiteNowCoreRuntime",
)

registerSwiftRuntimeArtifactManifestValidationTask(
    name = "swiftSyncRuntimeReleaseArtifactManifestDefaults",
    packageTaskPath = ":swift:runtime:sync:packageReleaseRuntimeArtifact",
    manifestDirectoryPath = "swift/runtime/sync/build/runtime-release-artifacts",
    runtimeMode = "sync",
    runtimeModuleName = "SQLiteNowSyncRuntime",
)

tasks.register("swiftRuntimeReleaseArtifactManifestDefaults") {
    group = "verification"
    description = "Builds and validates release Swift runtime artifact metadata defaults."
    dependsOn(
        "swiftCoreRuntimeReleaseArtifactManifestDefaults",
        "swiftSyncRuntimeReleaseArtifactManifestDefaults",
    )
}

tasks.register("oversqliteComprehensive") {
    group = "verification"
    description = "Runs the host-side oversqlite comprehensive suite."
    dependsOn(":library-oversqlite:oversqliteComprehensiveJvm")
}

tasks.register<Exec>("swiftXcodeOnlyCoreGenerate") {
    group = "verification"
    description = "Runs the Gradle-free SwiftPM generator for the core Swift-only fixture."

    dependsOn(
        gradle.includedBuild("sqlitenow-compiler").task(":syncSwiftPmPluginCompilerJar"),
        "swiftCoreRuntimeDebugArtifactManifestDefaults",
    )

    inputs.file(swiftOnlyCoreFixtureDir.file("Package.swift"))
    inputs.file(swiftOnlyCoreFixtureDir.file("SQLiteNow.json"))
    inputs.dir(swiftOnlyCoreFixtureDir.dir("SQLiteNow"))
    outputs.dir(swiftOnlyCoreGeneratedPackageDir)
    outputs.upToDateWhen { false }

    workingDir = rootDir
    executable = findExecutableOnPath("swift")?.absolutePath ?: "swift"
    args(
        "package",
        "--package-path",
        swiftOnlyCoreFixtureDir.asFile.absolutePath,
        "plugin",
        "--allow-writing-to-package-directory",
        "sqlitenow-generate",
    )
    doFirst {
        environment.remove("SQLITENOW_COMPILER_JAR")
    }
}

tasks.register<Exec>("swiftXcodeOnlyCoreBuildGeneratedPackage") {
    group = "verification"
    description = "Builds the Gradle-free generated core Swift package with SwiftPM."

    dependsOn("swiftXcodeOnlyCoreGenerate")

    inputs.file(swiftOnlyCoreGeneratedPackageDir.file("Package.swift"))
    inputs.dir(swiftOnlyCoreGeneratedPackageDir.dir("Sources"))
    inputs.dir(swiftOnlyCoreGeneratedPackageDir.dir("Binaries"))
    outputs.upToDateWhen { false }

    workingDir = rootDir
    executable = findExecutableOnPath("swift")?.absolutePath ?: "swift"
    args(
        "build",
        "--package-path",
        swiftOnlyCoreGeneratedPackageDir.asFile.absolutePath,
    )
}

tasks.register<Exec>("swiftXcodeOnlyCoreSwiftTest") {
    group = "verification"
    description = "Runs SwiftPM tests for the Gradle-free core Swift consumer fixture."

    dependsOn("swiftXcodeOnlyCoreGenerate")

    inputs.file(swiftOnlyCoreConsumerDir.file("Package.swift"))
    inputs.dir(swiftOnlyCoreConsumerDir.dir("Tests"))
    inputs.dir(swiftOnlyCoreGeneratedPackageDir)
    outputs.upToDateWhen { false }

    workingDir = rootDir
    executable = findExecutableOnPath("swift")?.absolutePath ?: "swift"
    args(
        "test",
        "--package-path",
        swiftOnlyCoreConsumerDir.asFile.absolutePath,
        "--scratch-path",
        swiftOnlyCoreConsumerScratchDir.get().asFile.absolutePath,
    )
    doFirst {
        delete(swiftOnlyCoreConsumerScratchDir.get().asFile)
    }
}

tasks.register<Exec>("swiftXcodeOnlyCoreXcodeBuild") {
    group = "verification"
    description = "Builds the Swift-only core Xcode consumer against the generated local package."

    dependsOn("swiftXcodeOnlyCoreGenerate")

    inputs.dir(swiftOnlyCoreXcodeProject)
    inputs.dir(swiftOnlyCoreFixtureDir.dir("XcodeConsumer/SwiftOnlyCoreXcodeApp"))
    inputs.dir(swiftOnlyCoreGeneratedPackageDir)
    outputs.upToDateWhen { false }

    workingDir = rootDir
    executable = findExecutableOnPath("xcodebuild")?.absolutePath ?: "xcodebuild"
    args(
        "-project",
        swiftOnlyCoreXcodeProject.asFile.absolutePath,
        "-scheme",
        "SwiftOnlyCoreXcodeApp",
        "-destination",
        "generic/platform=iOS Simulator",
        "-derivedDataPath",
        swiftOnlyCoreXcodeDerivedDataDir.asFile.absolutePath,
        "build",
    )
    doFirst {
        delete(swiftOnlyCoreXcodeDerivedDataDir.asFile)
    }
}

tasks.register("swiftXcodeOnlyCoreSupportGate") {
    group = "verification"
    description = "Validates the Gradle-free core SwiftPM and Xcode support workflow."
    dependsOn(
        "swiftXcodeOnlyCoreBuildGeneratedPackage",
        "swiftXcodeOnlyCoreSwiftTest",
        "swiftXcodeOnlyCoreXcodeBuild",
    )
}

tasks.register<Exec>("swiftXcodeOnlySyncGenerate") {
    group = "verification"
    description = "Runs the Gradle-free SwiftPM generator for the sync Swift-only fixture."

    dependsOn(
        gradle.includedBuild("sqlitenow-compiler").task(":syncSwiftPmPluginCompilerJar"),
        "swiftSyncRuntimeDebugArtifactManifestDefaults",
    )

    inputs.file(swiftOnlySyncFixtureDir.file("Package.swift"))
    inputs.file(swiftOnlySyncFixtureDir.file("SQLiteNow.json"))
    inputs.dir(swiftOnlySyncFixtureDir.dir("SQLiteNow"))
    outputs.dir(swiftOnlySyncGeneratedPackageDir)
    outputs.upToDateWhen { false }

    workingDir = rootDir
    executable = findExecutableOnPath("swift")?.absolutePath ?: "swift"
    args(
        "package",
        "--package-path",
        swiftOnlySyncFixtureDir.asFile.absolutePath,
        "plugin",
        "--allow-writing-to-package-directory",
        "sqlitenow-generate",
    )
    doFirst {
        environment.remove("SQLITENOW_COMPILER_JAR")
    }
}

tasks.register<Exec>("swiftXcodeOnlySyncBuildGeneratedPackage") {
    group = "verification"
    description = "Builds the Gradle-free generated sync Swift package with SwiftPM."

    dependsOn("swiftXcodeOnlySyncGenerate")

    inputs.file(swiftOnlySyncGeneratedPackageDir.file("Package.swift"))
    inputs.dir(swiftOnlySyncGeneratedPackageDir.dir("Sources"))
    inputs.dir(swiftOnlySyncGeneratedPackageDir.dir("Binaries"))
    outputs.upToDateWhen { false }

    workingDir = rootDir
    executable = findExecutableOnPath("swift")?.absolutePath ?: "swift"
    args(
        "build",
        "--package-path",
        swiftOnlySyncGeneratedPackageDir.asFile.absolutePath,
    )
}

tasks.register<Exec>("swiftXcodeOnlySyncSwiftTest") {
    group = "verification"
    description = "Runs SwiftPM tests for the Gradle-free sync Swift consumer fixture."

    dependsOn("swiftXcodeOnlySyncGenerate")

    inputs.file(swiftOnlySyncConsumerDir.file("Package.swift"))
    inputs.dir(swiftOnlySyncConsumerDir.dir("Tests"))
    inputs.dir(swiftOnlySyncGeneratedPackageDir)
    outputs.upToDateWhen { false }

    workingDir = rootDir
    executable = findExecutableOnPath("swift")?.absolutePath ?: "swift"
    args(
        "test",
        "--package-path",
        swiftOnlySyncConsumerDir.asFile.absolutePath,
        "--scratch-path",
        swiftOnlySyncConsumerScratchDir.get().asFile.absolutePath,
    )
    doFirst {
        delete(swiftOnlySyncConsumerScratchDir.get().asFile)
    }
}

tasks.register<Exec>("swiftXcodeOnlySyncXcodeBuild") {
    group = "verification"
    description = "Builds the Swift-only sync Xcode consumer against the generated local package."

    dependsOn("swiftXcodeOnlySyncGenerate")

    inputs.dir(swiftOnlySyncXcodeProject)
    inputs.dir(swiftOnlySyncFixtureDir.dir("XcodeConsumer/SwiftOnlySyncXcodeApp"))
    inputs.dir(swiftOnlySyncGeneratedPackageDir)
    outputs.upToDateWhen { false }

    workingDir = rootDir
    executable = findExecutableOnPath("xcodebuild")?.absolutePath ?: "xcodebuild"
    args(
        "-project",
        swiftOnlySyncXcodeProject.asFile.absolutePath,
        "-scheme",
        "SwiftOnlySyncXcodeApp",
        "-destination",
        "generic/platform=iOS Simulator",
        "-derivedDataPath",
        swiftOnlySyncXcodeDerivedDataDir.asFile.absolutePath,
        "build",
    )
    doFirst {
        delete(swiftOnlySyncXcodeDerivedDataDir.asFile)
    }
}

tasks.register("swiftXcodeOnlySyncSupportGate") {
    group = "verification"
    description = "Validates the Gradle-free sync SwiftPM and Xcode support workflow."
    dependsOn(
        "swiftXcodeOnlySyncBuildGeneratedPackage",
        "swiftXcodeOnlySyncSwiftTest",
        "swiftXcodeOnlySyncXcodeBuild",
    )
}

tasks.register<Exec>("sampleSwiftGenerate") {
    group = "verification"
    description = "Runs the SwiftPM generator for the native Swift sample."

    dependsOn(
        gradle.includedBuild("sqlitenow-compiler").task(":syncSwiftPmPluginCompilerJar"),
        "swiftCoreRuntimeDebugArtifactManifestDefaults",
    )

    inputs.file(sampleSwiftDir.file("Package.swift"))
    inputs.file(sampleSwiftDir.file("SQLiteNow.json"))
    inputs.dir(sampleSwiftDir.dir("SQLiteNow"))
    outputs.dir(sampleSwiftGeneratedPackageDir)
    outputs.upToDateWhen { false }

    workingDir = rootDir
    executable = findExecutableOnPath("swift")?.absolutePath ?: "swift"
    args(
        "package",
        "--package-path",
        sampleSwiftDir.asFile.absolutePath,
        "plugin",
        "--allow-writing-to-package-directory",
        "sqlitenow-generate",
    )
    doFirst {
        environment.remove("SQLITENOW_COMPILER_JAR")
    }
}

tasks.register<Exec>("sampleSwiftBuildGeneratedPackage") {
    group = "verification"
    description = "Builds the generated native Swift sample package with SwiftPM."

    dependsOn("sampleSwiftGenerate")

    inputs.file(sampleSwiftGeneratedPackageDir.file("Package.swift"))
    inputs.dir(sampleSwiftGeneratedPackageDir.dir("Sources"))
    inputs.dir(sampleSwiftGeneratedPackageDir.dir("Binaries"))
    outputs.upToDateWhen { false }

    workingDir = rootDir
    executable = findExecutableOnPath("swift")?.absolutePath ?: "swift"
    args(
        "build",
        "--package-path",
        sampleSwiftGeneratedPackageDir.asFile.absolutePath,
    )
}

registerSwiftSampleManifestValidationTask(
    name = "sampleSwiftValidateGeneratedPackageManifest",
    generateTaskName = "sampleSwiftGenerate",
    generatedPackageDir = sampleSwiftGeneratedPackageDir,
    databaseName = "NowSampleDatabase",
    swiftPackageName = "NowSampleDatabaseSQLiteNow",
    runtimeMode = "core",
    runtimeModuleName = "SQLiteNowCoreRuntime",
    expectedGeneratedSwiftFiles = listOf(
        "Sources/NowSampleDatabaseSQLiteNow/NowSampleDatabase.swift",
        "Sources/NowSampleDatabaseSQLiteNow/SQLiteNowSupport.swift",
    ),
)

registerSwiftSampleLeakCheckTask(
    name = "sampleSwiftCheckGeneratedPackageLeaks",
    generateTaskName = "sampleSwiftGenerate",
    generatedPackageDir = sampleSwiftGeneratedPackageDir,
    forbiddenTokenPatterns = listOf("NowSampleDatabaseBridge") + swiftSampleForbiddenTokenPatterns,
)

tasks.register<Exec>("sampleSwiftXcodeBuild") {
    group = "verification"
    description = "Builds the native Swift sample app against the generated local package."

    dependsOn("sampleSwiftBuildGeneratedPackage")

    inputs.dir(sampleSwiftXcodeProject)
    inputs.dir(sampleSwiftDir.dir("iosApp/iosApp"))
    inputs.dir(sampleSwiftGeneratedPackageDir)
    outputs.upToDateWhen { false }

    workingDir = rootDir
    executable = findExecutableOnPath("xcodebuild")?.absolutePath ?: "xcodebuild"
    args(
        "-project",
        sampleSwiftXcodeProject.asFile.absolutePath,
        "-scheme",
        "iosApp",
        "-destination",
        "generic/platform=iOS Simulator",
        "-derivedDataPath",
        sampleSwiftXcodeDerivedDataDir.asFile.absolutePath,
        "build",
    )
    doFirst {
        delete(sampleSwiftXcodeDerivedDataDir.asFile)
    }
}

tasks.register("sampleSwiftSupportGate") {
    group = "verification"
    description = "Validates the native Swift sample generation, package metadata, leak checks, package build, and Xcode build."
    dependsOn(
        "sampleSwiftBuildGeneratedPackage",
        "sampleSwiftValidateGeneratedPackageManifest",
        "sampleSwiftCheckGeneratedPackageLeaks",
        "sampleSwiftXcodeBuild",
    )
}

tasks.register<Exec>("sampleSyncSwiftGenerate") {
    group = "verification"
    description = "Runs the SwiftPM generator for the native Swift sync sample."

    dependsOn(
        gradle.includedBuild("sqlitenow-compiler").task(":syncSwiftPmPluginCompilerJar"),
        "swiftSyncRuntimeDebugArtifactManifestDefaults",
    )

    inputs.file(sampleSyncSwiftDir.file("Package.swift"))
    inputs.file(sampleSyncSwiftDir.file("SQLiteNow.json"))
    inputs.dir(sampleSyncSwiftDir.dir("SQLiteNow"))
    outputs.dir(sampleSyncSwiftGeneratedPackageDir)
    outputs.upToDateWhen { false }

    workingDir = rootDir
    executable = findExecutableOnPath("swift")?.absolutePath ?: "swift"
    args(
        "package",
        "--package-path",
        sampleSyncSwiftDir.asFile.absolutePath,
        "plugin",
        "--allow-writing-to-package-directory",
        "sqlitenow-generate",
    )
    doFirst {
        environment.remove("SQLITENOW_COMPILER_JAR")
    }
}

tasks.register<Exec>("sampleSyncSwiftBuildGeneratedPackage") {
    group = "verification"
    description = "Builds the generated native Swift sync sample package with SwiftPM."

    dependsOn("sampleSyncSwiftGenerate")

    inputs.file(sampleSyncSwiftGeneratedPackageDir.file("Package.swift"))
    inputs.dir(sampleSyncSwiftGeneratedPackageDir.dir("Sources"))
    inputs.dir(sampleSyncSwiftGeneratedPackageDir.dir("Binaries"))
    outputs.upToDateWhen { false }

    workingDir = rootDir
    executable = findExecutableOnPath("swift")?.absolutePath ?: "swift"
    args(
        "build",
        "--package-path",
        sampleSyncSwiftGeneratedPackageDir.asFile.absolutePath,
    )
}

registerSwiftSampleManifestValidationTask(
    name = "sampleSyncSwiftValidateGeneratedPackageManifest",
    generateTaskName = "sampleSyncSwiftGenerate",
    generatedPackageDir = sampleSyncSwiftGeneratedPackageDir,
    databaseName = "NowSampleSyncDatabase",
    swiftPackageName = "NowSampleSyncDatabaseSQLiteNow",
    runtimeMode = "sync",
    runtimeModuleName = "SQLiteNowSyncRuntime",
    expectedGeneratedSwiftFiles = listOf(
        "Sources/NowSampleSyncDatabaseSQLiteNow/NowSampleSyncDatabase.swift",
        "Sources/NowSampleSyncDatabaseSQLiteNow/SQLiteNowSupport.swift",
        "Sources/NowSampleSyncDatabaseSQLiteNow/SQLiteNowSyncSupport.swift",
    ),
    expectedSyncTables = listOf(
        "comment" to "id",
        "person" to "id",
        "person_address" to "id",
    ),
)

registerSwiftSampleLeakCheckTask(
    name = "sampleSyncSwiftCheckGeneratedPackageLeaks",
    generateTaskName = "sampleSyncSwiftGenerate",
    generatedPackageDir = sampleSyncSwiftGeneratedPackageDir,
    forbiddenTokenPatterns = listOf(
        "NowSampleDatabaseBridge",
        "NowSampleSyncDatabaseBridge",
    ) + swiftSampleForbiddenTokenPatterns,
)

tasks.register<Exec>("sampleSyncSwiftXcodeBuild") {
    group = "verification"
    description = "Builds the native Swift sync sample app against the generated local package."

    dependsOn("sampleSyncSwiftBuildGeneratedPackage")

    inputs.dir(sampleSyncSwiftXcodeProject)
    inputs.dir(sampleSyncSwiftDir.dir("iosApp/iosApp"))
    inputs.dir(sampleSyncSwiftGeneratedPackageDir)
    outputs.upToDateWhen { false }

    workingDir = rootDir
    executable = findExecutableOnPath("xcodebuild")?.absolutePath ?: "xcodebuild"
    args(
        "-project",
        sampleSyncSwiftXcodeProject.asFile.absolutePath,
        "-scheme",
        "iosApp",
        "-destination",
        "generic/platform=iOS Simulator",
        "-derivedDataPath",
        sampleSyncSwiftXcodeDerivedDataDir.asFile.absolutePath,
        "build",
    )
    doFirst {
        delete(sampleSyncSwiftXcodeDerivedDataDir.asFile)
    }
}

tasks.register("sampleSyncSwiftSupportGate") {
    group = "verification"
    description = "Validates the native Swift sync sample generation, package metadata, leak checks, package build, and Xcode build."
    dependsOn(
        "sampleSyncSwiftBuildGeneratedPackage",
        "sampleSyncSwiftValidateGeneratedPackageManifest",
        "sampleSyncSwiftCheckGeneratedPackageLeaks",
        "sampleSyncSwiftXcodeBuild",
    )
}

tasks.register<Exec>("swiftStaticCoreSupportSwift6Typecheck") {
    group = "verification"
    description = "Typechecks the static Core Swift support product in Swift 6 mode."
    dependsOn(":swift:runtime:core:linkDebugFrameworkMacosArm64")

    val supportSource = layout.projectDirectory.file(
        "swift/support/Sources/SQLiteNowCoreSupport/SQLiteNowCoreSupport.swift"
    )
    val frameworkDir = layout.projectDirectory.dir(
        "swift/runtime/core/build/bin/macosArm64/debugFramework"
    )
    inputs.file(supportSource)
    inputs.dir(frameworkDir)
    outputs.upToDateWhen { false }

    workingDir = rootDir
    executable = findExecutableOnPath("xcrun")?.absolutePath ?: "xcrun"
    args(
        "swiftc",
        "-swift-version",
        "6",
        "-typecheck",
        "-F",
        frameworkDir.asFile.absolutePath,
        supportSource.asFile.absolutePath,
    )
}

tasks.register<Exec>("swiftStaticSyncSupportSwift6Typecheck") {
    group = "verification"
    description = "Typechecks the static Sync Swift support product in Swift 6 mode."
    dependsOn(
        ":swift:runtime:core:linkDebugFrameworkMacosArm64",
        ":swift:runtime:sync:linkDebugFrameworkMacosArm64",
    )

    val supportSources = files(
        "swift/support/Sources/SQLiteNowSyncSupport/SQLiteNowCoreSupport.swift",
        "swift/support/Sources/SQLiteNowSyncSupport/SQLiteNowSyncSupport.swift",
        "swift/support/Sources/SQLiteNowSyncSupport/SQLiteNowCoordinatedOpening.swift",
    )
    val coreFrameworkDir = layout.projectDirectory.dir(
        "swift/runtime/core/build/bin/macosArm64/debugFramework"
    )
    val syncFrameworkDir = layout.projectDirectory.dir(
        "swift/runtime/sync/build/bin/macosArm64/debugFramework"
    )
    inputs.files(supportSources)
    inputs.dir(coreFrameworkDir)
    inputs.dir(syncFrameworkDir)
    outputs.upToDateWhen { false }

    workingDir = rootDir
    executable = findExecutableOnPath("xcrun")?.absolutePath ?: "xcrun"
    args(
        "swiftc",
        "-swift-version",
        "6",
        "-typecheck",
        "-F",
        syncFrameworkDir.asFile.absolutePath,
        "-F",
        coreFrameworkDir.asFile.absolutePath,
    )
    args(supportSources.files.map { it.absolutePath }.sorted())
}

tasks.register("swiftStaticSupportSwift6Typecheck") {
    group = "verification"
    description = "Typechecks both static Swift support products in Swift 6 mode."
    dependsOn(
        "swiftStaticCoreSupportSwift6Typecheck",
        "swiftStaticSyncSupportSwift6Typecheck",
    )
}

tasks.register("swiftHybridSupportGate") {
    group = "verification"
    description = "Validates the supported local Swift package workflows for core and sync."
    dependsOn(
        "sampleSwiftSupportGate",
        "sampleSyncSwiftSupportGate",
        "swiftStaticSupportSwift6Typecheck",
        ":swift:runtime:core:swiftTest",
        ":swift:runtime:sync:swiftTest",
        ":swift:fixtures:package:core:swiftTest",
        ":swift:fixtures:package:sync:swiftTest",
        ":swift:runtime:sync:macosArm64Test",
        "swiftStaticSyncSupportTest",
        ":library-core:jvmTest",
        "oversqliteComprehensive",
    )
}

tasks.register("swiftHybridSupportRealserverGate") {
    group = "verification"
    description = "Runs the supported Swift hybrid gate plus the generated sync package realserver smoke."
    dependsOn(
        "swiftHybridSupportGate",
        ":swift:fixtures:package:sync:swiftRealserverSmoke",
    )
}

tasks.register("oversqlitePlatformAll") {
    group = "verification"
    description = "Runs the oversqlite platform suite across all configured runtime surfaces."
    dependsOn(
        "oversqlitePlatformAndroid",
        "oversqlitePlatformJvm",
        "oversqlitePlatformIosSimulatorArm64",
        "oversqlitePlatformMacosArm64",
        "oversqlitePlatformJsNode",
        "oversqlitePlatformJsBrowser",
        "oversqlitePlatformWasmBrowser",
    )
}

tasks.register("corePlatformAll") {
    group = "verification"
    description = "Runs the local-only SQLiteNow core platform harness across all configured runtime surfaces."
    dependsOn(
        "corePlatformAndroid",
        "corePlatformJvm",
        "corePlatformIosSimulatorArm64",
        "corePlatformMacosArm64",
        "corePlatformLinuxX64",
        "corePlatformLinuxArm64",
        "corePlatformJsNode",
        "corePlatformWasmBrowser",
    )
}

registerCorePlatformExecTask(
    name = "corePlatformAndroid",
    description = "Runs the Android SQLiteNow core platform harness.",
    arguments = listOf(":platform-core-test:harness:connectedAndroidDeviceTest"),
)

registerCorePlatformExecTask(
    name = "corePlatformJvm",
    description = "Runs the JVM SQLiteNow core platform harness.",
    arguments = listOf(":platform-core-test:harness:jvmTest"),
)

registerCorePlatformExecTask(
    name = "corePlatformIosSimulatorArm64",
    description = "Runs the iOS simulator SQLiteNow core platform harness.",
    arguments = listOf(":platform-core-test:harness:iosSimulatorArm64Test"),
)

registerCorePlatformExecTask(
    name = "corePlatformMacosArm64",
    description = "Runs the macOS SQLiteNow core platform harness.",
    arguments = listOf(":platform-core-test:harness:macosArm64Test"),
)

registerCorePlatformExecTask(
    name = "corePlatformLinuxX64",
    description = "Runs the Linux x64 SQLiteNow core platform harness on a compatible Linux host.",
    arguments = listOf(":platform-core-test:harness:linuxX64Test"),
)

registerCorePlatformExecTask(
    name = "corePlatformLinuxArm64",
    description = "Runs the Linux arm64 SQLiteNow core platform harness, or compiles and links it on other hosts.",
    arguments = listOf(
        if (
            System.getProperty("os.name").startsWith("Linux", ignoreCase = true) &&
            System.getProperty("os.arch") in setOf("aarch64", "arm64")
        ) {
            ":platform-core-test:harness:linuxArm64Test"
        } else {
            ":platform-core-test:harness:linkDebugTestLinuxArm64"
        },
    ),
)

registerCorePlatformExecTask(
    name = "corePlatformJsNode",
    description = "Runs the JS Node SQLiteNow core platform harness.",
    arguments = listOf(":platform-core-test:harness:jsNodeTest"),
)

registerCorePlatformExecTask(
    name = "corePlatformWasmBrowser",
    description = "Runs the Wasm browser SQLiteNow core platform harness.",
    arguments = listOf(":platform-core-test:harness:wasmJsBrowserTest"),
)

val obsoleteSqliteProofGeneratedPackageRoots = listOf(
    layout.buildDirectory.dir("js/packages/sqlitenow-kmp-platform-core-test-sqlite27-proof"),
    layout.buildDirectory.dir("js/packages/sqlitenow-kmp-platform-core-test-sqlite27-proof-test"),
    layout.buildDirectory.dir("wasm/packages/sqlitenow-kmp-platform-core-test-sqlite27-proof"),
    layout.buildDirectory.dir("wasm/packages/sqlitenow-kmp-platform-core-test-sqlite27-proof-test"),
)

val obsoleteSqlJsGeneratedRoots = listOf(
    layout.buildDirectory.dir("js/packages/sqlitenow-kmp-library-oversqlite-test"),
    layout.buildDirectory.dir("wasm/packages/sqlitenow-kmp-library-oversqlite-test"),
    project(":library-core").layout.buildDirectory.dir("generated/sqljs/wasm"),
)

val cleanObsoleteSqliteProofGeneratedPackages by tasks.registering(org.gradle.api.tasks.Delete::class) {
    delete(obsoleteSqliteProofGeneratedPackageRoots)
}

val cleanObsoleteSqlJsGeneratedState by tasks.registering(org.gradle.api.tasks.Delete::class) {
    delete(obsoleteSqlJsGeneratedRoots)
}

val verifyNoObsoleteSqliteProofGeneratedPackages by tasks.registering {
    group = "verification"
    description = "Requires all generated package copies of the removed SQLite 2.7 obsolete SQLite proof to be absent."

    doLast {
        val retainedRoots = obsoleteSqliteProofGeneratedPackageRoots
            .map { it.get().asFile }
            .filter { it.exists() }
            .map { it.relativeTo(rootDir).invariantSeparatorsPath }
        check(retainedRoots.isEmpty()) {
            "Removed obsolete SQLite proof generated package roots remain: ${retainedRoots.sorted()}"
        }
    }
}

val verifyNoObsoleteSqlJsGeneratedState by tasks.registering {
    group = "verification"
    description = "Requires obsolete generated SQL.js state and stale test-package residue to be absent."

    doLast {
        val generatedRoots = obsoleteSqlJsGeneratedRoots.map { it.get().asFile }
        val obsoleteFixtureRoot = generatedRoots.last()
        check(!obsoleteFixtureRoot.exists()) {
            "Obsolete generated SQL.js fixture root remains: " +
                obsoleteFixtureRoot.relativeTo(rootDir).invariantSeparatorsPath
        }

        val forbiddenAssetNames = setOf(
            "sqlitenow-sqljs.js",
            "sqlitenow-indexeddb.js",
            "sql-wasm.wasm",
        )
        val forbiddenResolutionTokens = listOf(
            "sql.js/dist/sql-wasm.js",
            "SqlJsSQLiteConnection",
            "sqlitenow-sqljs",
            "sqlitenow-indexeddb",
        )
        val genericSqlJsModuleSpecifier =
            Regex("""["'`]sql\.js(?:/[^"'`]*)?["'`]""")
        val genericResolutionRegressionCases = listOf(
            """{"dependencies":{"sql.js":"1.13.0"}}""",
            """const initSqlJs = require("sql.js")""",
            """import initSqlJs from "sql.js/dist/sql-wasm.js"""",
            """const initSqlJs = import("sql.js")""",
            """const initSqlJs = import(`sql.js`)""",
        )
        check(genericResolutionRegressionCases.all(genericSqlJsModuleSpecifier::containsMatchIn)) {
            "Generated-state SQL.js module-specifier verifier regression."
        }
        val residue = generatedRoots.dropLast(1)
            .filter { it.isDirectory }
            .flatMap { root ->
                root.walkTopDown()
                    .filter { it.isFile }
                    .mapNotNull { file ->
                        val relative = file.relativeTo(rootDir).invariantSeparatorsPath
                        when {
                            file.name in forbiddenAssetNames -> relative
                            file.extension in setOf("json", "js", "mjs", "cjs") -> {
                                val content = file.readText()
                                forbiddenResolutionTokens
                                    .firstOrNull { it in content }
                                    ?.let { "$relative: $it" }
                                    ?: genericSqlJsModuleSpecifier
                                        .find(content)
                                        ?.value
                                        ?.let { "$relative: $it" }
                            }
                            else -> null
                        }
                    }
                    .toList()
            }
        check(residue.isEmpty()) {
            "Generated Oversqlite test packages retain SQL.js residue: ${residue.sorted()}"
        }
    }
}

val refreshGeneratedProductionOutputs by tasks.registering(Exec::class) {
    group = "verification"
    description = "Regenerates exact production Core-consumer sample JS/Wasm outputs."
    dependsOn(
        ":library-core:verifySqliteWorkerPublicationAssets",
        cleanObsoleteSqliteProofGeneratedPackages,
        cleanObsoleteSqlJsGeneratedState,
    )
    workingDir = rootDir

    doFirst {
        project.delete(
            layout.buildDirectory.dir("js/packages/sqlitenow-kmp-sample-kmp-composeApp"),
            layout.buildDirectory.dir("wasm/packages/sqlitenow-kmp-sample-kmp-composeApp"),
            layout.buildDirectory.dir("js/packages/sqlitenow-kmp-samplesync-kmp-composeApp"),
            layout.buildDirectory.dir("wasm/packages/sqlitenow-kmp-samplesync-kmp-composeApp"),
            project(":sample-kmp:composeApp").layout.buildDirectory
                .dir("compileSync/js/main/productionExecutable"),
            project(":sample-kmp:composeApp").layout.buildDirectory
                .dir("compileSync/wasmJs/main/productionExecutable"),
            project(":sample-kmp:composeApp").layout.buildDirectory
                .dir("kotlin-webpack/js/productionExecutable"),
            project(":sample-kmp:composeApp").layout.buildDirectory
                .dir("kotlin-webpack/wasmJs/productionExecutable"),
            project(":samplesync-kmp:composeApp").layout.buildDirectory
                .dir("compileSync/js/main/productionExecutable"),
            project(":samplesync-kmp:composeApp").layout.buildDirectory
                .dir("compileSync/wasmJs/main/productionExecutable"),
            project(":samplesync-kmp:composeApp").layout.buildDirectory
                .dir("kotlin-webpack/js/productionExecutable"),
            project(":samplesync-kmp:composeApp").layout.buildDirectory
                .dir("kotlin-webpack/wasmJs/productionExecutable"),
        )
    }
    executable = rootProject.file("gradlew").absolutePath
    args(
        ":sample-kmp:composeApp:jsBrowserProductionWebpack",
        ":sample-kmp:composeApp:wasmJsBrowserProductionWebpack",
        ":samplesync-kmp:composeApp:jsBrowserProductionWebpack",
        ":samplesync-kmp:composeApp:wasmJsBrowserProductionWebpack",
        "--no-daemon",
        "--rerun-tasks",
        "--console=plain",
    )
}

verifyNoObsoleteSqliteProofGeneratedPackages {
    mustRunAfter(
        cleanObsoleteSqliteProofGeneratedPackages,
        refreshGeneratedProductionOutputs,
    )
}

verifyNoObsoleteSqlJsGeneratedState {
    mustRunAfter(
        cleanObsoleteSqlJsGeneratedState,
        refreshGeneratedProductionOutputs,
    )
}

tasks.register("verifyGeneratedProductionOutputs") {
    group = "verification"
    description = "Regenerates and verifies production-shaped Core and sample web outputs."
    dependsOn(
        refreshGeneratedProductionOutputs,
        verifyNoObsoleteSqliteProofGeneratedPackages,
        verifyNoObsoleteSqlJsGeneratedState,
    )

    doLast {
        listOf(
            "js" to "sqlitenow-kmp-sample-kmp-composeApp",
            "wasm" to "sqlitenow-kmp-sample-kmp-composeApp",
            "js" to "sqlitenow-kmp-samplesync-kmp-composeApp",
            "wasm" to "sqlitenow-kmp-samplesync-kmp-composeApp",
        ).forEach { (target, packageName) ->
            verifyNoLegacySqlJsProductionResidue(
                layout.buildDirectory.dir("$target/packages/$packageName").get().asFile,
                "$packageName generated $target package",
            )
        }
        listOf(
            project(":sample-kmp:composeApp"),
            project(":samplesync-kmp:composeApp"),
        ).forEach { sampleProject ->
            listOf(
                "compileSync/js/main/productionExecutable",
                "compileSync/wasmJs/main/productionExecutable",
                "kotlin-webpack/js/productionExecutable",
                "kotlin-webpack/wasmJs/productionExecutable",
            ).forEach { relativePath ->
                verifyNoLegacySqlJsProductionResidue(
                    sampleProject.layout.buildDirectory.dir(relativePath).get().asFile,
                    "${sampleProject.path} $relativePath",
                )
            }
        }
    }
}

tasks.register("oversqliteRealserverJvm") {
    group = "verification"
    description = "Runs the shared JVM oversqlite realserver suite."
    dependsOn(":library-oversqlite:oversqliteRealserverJvm")
}

tasks.register("oversqliteRealserverJvmHeavy") {
    group = "verification"
    description = "Runs the JVM heavy oversqlite realserver scenario."
    dependsOn(":library-oversqlite:jvmRealServerSharedConnectionStress")
}

tasks.register("oversqliteRealserverAll") {
    group = "verification"
    description = "Runs the oversqlite realserver suite across all configured runtime surfaces."
    dependsOn(
        "oversqliteRealserverJvm",
        "oversqliteRealserverAndroid",
        "oversqliteRealserverJvmHarness",
        "oversqliteRealserverIosSimulatorArm64",
        "oversqliteRealserverMacosArm64",
        "oversqliteRealserverJsNode",
        "oversqliteRealserverJsBrowser",
        "oversqliteRealserverWasmBrowser",
    )
}

tasks.register("oversqliteRealserverAllHeavy") {
    group = "verification"
    description = "Runs the oversqlite realserver suite in heavy mode across all configured runtime surfaces."
    dependsOn(
        "oversqliteRealserverJvm",
        "oversqliteRealserverJvmHeavy",
        "oversqliteRealserverAndroidHeavy",
        "oversqliteRealserverJvmHarnessHeavy",
        "oversqliteRealserverIosSimulatorArm64Heavy",
        "oversqliteRealserverMacosArm64Heavy",
        "oversqliteRealserverJsNodeHeavy",
        "oversqliteRealserverWasmBrowserHeavy",
    )
}

registerOversqliteExecTask(
    name = "oversqlitePlatformAndroid",
    description = "Runs the Android oversqlite platform suite.",
    arguments =
        listOf(
            ":platform-oversqlite-test:composeApp:connectedAndroidDeviceTest",
            "-Pandroid.testInstrumentationRunnerArguments.OVERSQLITE_PLATFORM_TESTS=true",
        ),
)

registerOversqliteExecTask(
    name = "oversqlitePlatformJvm",
    description = "Runs the JVM oversqlite platform suite.",
    env = mapOf("OVERSQLITE_PLATFORM_TESTS" to "true"),
    arguments = listOf(":platform-oversqlite-test:composeApp:jvmTest"),
)

registerOversqliteExecTask(
    name = "oversqlitePlatformIosSimulatorArm64",
    description = "Runs the iOS simulator oversqlite platform suite.",
    env = mapOf("SIMCTL_CHILD_OVERSQLITE_PLATFORM_TESTS" to "true"),
    arguments = listOf(":platform-oversqlite-test:composeApp:iosSimulatorArm64Test"),
)

registerOversqliteExecTask(
    name = "oversqlitePlatformMacosArm64",
    description = "Runs the macOS oversqlite platform suite.",
    env = mapOf("OVERSQLITE_PLATFORM_TESTS" to "true"),
    arguments = listOf(":platform-oversqlite-test:composeApp:macosArm64Test"),
)

registerOversqliteExecTask(
    name = "oversqlitePlatformJsNode",
    description = "Runs the JS Node default SQLite worker oversqlite platform suite.",
    alwaysRun = true,
    env = oversqliteWebEnv(
        platform = true,
        realServer = false,
        heavy = false,
    ),
    arguments = listOf(":platform-oversqlite-test:composeApp:jsNodeTest"),
)

registerOversqliteExecTask(
    name = "oversqlitePlatformJsBrowser",
    description = "Runs the JS browser default SQLite worker oversqlite platform suite.",
    alwaysRun = true,
    env = oversqliteWebEnv(
        platform = true,
        realServer = false,
        heavy = false,
    ),
    arguments = listOf(":platform-oversqlite-test:composeApp:jsBrowserTest"),
)

registerOversqliteExecTask(
    name = "oversqlitePlatformWasmBrowser",
    description = "Runs the Wasm browser default SQLite worker oversqlite platform suite.",
    alwaysRun = true,
    env = oversqliteWebEnv(
        platform = true,
        realServer = false,
        heavy = false,
    ),
    arguments = listOf(":platform-oversqlite-test:composeApp:wasmJsBrowserTest"),
)

val hostRealserverBaseUrl = System.getenv("OVERSQLITE_REAL_SERVER_SMOKE_BASE_URL").orEmpty()
val categoriesRealserverBaseUrl = System.getenv("OVERSQLITE_CATEGORIES_REAL_SERVER_SMOKE_BASE_URL").orEmpty()
val androidRealserverBaseUrl =
    System.getenv("OVERSQLITE_ANDROID_REAL_SERVER_SMOKE_BASE_URL").orEmpty()

registerOversqliteExecTask(
    name = "oversqliteRealserverAndroid",
    description = "Runs the Android oversqlite realserver suite.",
    alwaysRun = true,
    arguments =
        listOf(
            ":platform-oversqlite-test:composeApp:connectedAndroidDeviceTest",
            "-Pandroid.testInstrumentationRunnerArguments.OVERSQLITE_PLATFORM_TESTS=true",
            "-Pandroid.testInstrumentationRunnerArguments.OVERSQLITE_REALSERVER_TESTS=true",
            "-Pandroid.testInstrumentationRunnerArguments.OVERSQLITE_REAL_SERVER_SMOKE_BASE_URL=$androidRealserverBaseUrl",
            "-Pandroid.testInstrumentationRunnerArguments.OVERSQLITE_CATEGORIES_REAL_SERVER_SMOKE_BASE_URL=$categoriesRealserverBaseUrl",
        ),
)

registerOversqliteExecTask(
    name = "oversqliteRealserverAndroidHeavy",
    description = "Runs the Android oversqlite realserver suite in heavy mode.",
    alwaysRun = true,
    arguments =
        listOf(
            ":platform-oversqlite-test:composeApp:connectedAndroidDeviceTest",
            "-Pandroid.testInstrumentationRunnerArguments.OVERSQLITE_PLATFORM_TESTS=true",
            "-Pandroid.testInstrumentationRunnerArguments.OVERSQLITE_REALSERVER_TESTS=true",
            "-Pandroid.testInstrumentationRunnerArguments.OVERSQLITE_REALSERVER_HEAVY=true",
            "-Pandroid.testInstrumentationRunnerArguments.OVERSQLITE_REAL_SERVER_SMOKE_BASE_URL=$androidRealserverBaseUrl",
            "-Pandroid.testInstrumentationRunnerArguments.OVERSQLITE_CATEGORIES_REAL_SERVER_SMOKE_BASE_URL=$categoriesRealserverBaseUrl",
        ),
)

registerOversqliteExecTask(
    name = "oversqliteRealserverJvmHarness",
    description = "Runs the JVM oversqlite realserver harness suite.",
    alwaysRun = true,
    env =
        mapOf(
            "OVERSQLITE_REALSERVER_TESTS" to "true",
            "OVERSQLITE_REAL_SERVER_SMOKE_BASE_URL" to hostRealserverBaseUrl,
        ),
    arguments = listOf(":platform-oversqlite-test:composeApp:jvmTest"),
)

registerOversqliteExecTask(
    name = "oversqliteRealserverJvmHarnessHeavy",
    description = "Runs the JVM oversqlite realserver harness suite in heavy mode.",
    alwaysRun = true,
    env =
        mapOf(
            "OVERSQLITE_REALSERVER_TESTS" to "true",
            "OVERSQLITE_REALSERVER_HEAVY" to "true",
            "OVERSQLITE_REAL_SERVER_SMOKE_BASE_URL" to hostRealserverBaseUrl,
        ),
    arguments = listOf(":platform-oversqlite-test:composeApp:jvmTest"),
)

registerOversqliteExecTask(
    name = "oversqliteRealserverIosSimulatorArm64",
    description = "Runs the iOS simulator oversqlite realserver suite.",
    alwaysRun = true,
    env =
        mapOf(
            "SIMCTL_CHILD_OVERSQLITE_REALSERVER_TESTS" to "true",
            "SIMCTL_CHILD_OVERSQLITE_REAL_SERVER_SMOKE_BASE_URL" to hostRealserverBaseUrl,
            "SIMCTL_CHILD_OVERSQLITE_CATEGORIES_REAL_SERVER_SMOKE_BASE_URL" to categoriesRealserverBaseUrl,
        ),
    arguments = listOf(":platform-oversqlite-test:composeApp:iosSimulatorArm64Test"),
)

registerOversqliteExecTask(
    name = "oversqliteRealserverIosSimulatorArm64Heavy",
    description = "Runs the iOS simulator oversqlite realserver suite in heavy mode.",
    alwaysRun = true,
    env =
        mapOf(
            "SIMCTL_CHILD_OVERSQLITE_REALSERVER_TESTS" to "true",
            "SIMCTL_CHILD_OVERSQLITE_REALSERVER_HEAVY" to "true",
            "SIMCTL_CHILD_OVERSQLITE_REAL_SERVER_SMOKE_BASE_URL" to hostRealserverBaseUrl,
            "SIMCTL_CHILD_OVERSQLITE_CATEGORIES_REAL_SERVER_SMOKE_BASE_URL" to categoriesRealserverBaseUrl,
        ),
    arguments = listOf(":platform-oversqlite-test:composeApp:iosSimulatorArm64Test"),
)

registerOversqliteExecTask(
    name = "oversqliteRealserverMacosArm64",
    description = "Runs the macOS oversqlite realserver suite.",
    alwaysRun = true,
    env =
        mapOf(
            "OVERSQLITE_REALSERVER_TESTS" to "true",
            "OVERSQLITE_REAL_SERVER_SMOKE_BASE_URL" to hostRealserverBaseUrl,
        ),
    arguments = listOf(":platform-oversqlite-test:composeApp:macosArm64Test"),
)

registerOversqliteExecTask(
    name = "oversqliteRealserverMacosArm64Heavy",
    description = "Runs the macOS oversqlite realserver suite in heavy mode.",
    alwaysRun = true,
    env =
        mapOf(
            "OVERSQLITE_REALSERVER_TESTS" to "true",
            "OVERSQLITE_REALSERVER_HEAVY" to "true",
            "OVERSQLITE_REAL_SERVER_SMOKE_BASE_URL" to hostRealserverBaseUrl,
        ),
    arguments = listOf(":platform-oversqlite-test:composeApp:macosArm64Test"),
)

registerOversqliteExecTask(
    name = "oversqliteRealserverJsNode",
    description = "Runs the JS Node default SQLite worker oversqlite realserver suite.",
    alwaysRun = true,
    env = oversqliteWebEnv(
        platform = false,
        realServer = true,
        heavy = false,
        baseUrl = hostRealserverBaseUrl,
    ),
    arguments = listOf(":platform-oversqlite-test:composeApp:jsNodeTest"),
)

registerOversqliteExecTask(
    name = "oversqliteRealserverJsBrowser",
    description = "Runs the JS browser default SQLite worker oversqlite realserver suite.",
    alwaysRun = true,
    env = oversqliteWebEnv(
        platform = false,
        realServer = true,
        heavy = false,
        baseUrl = hostRealserverBaseUrl,
    ),
    arguments = listOf(":platform-oversqlite-test:composeApp:jsBrowserTest"),
)

registerOversqliteExecTask(
    name = "oversqliteRealserverJsNodeHeavy",
    description = "Runs the JS Node default SQLite worker oversqlite realserver suite in heavy mode.",
    alwaysRun = true,
    env = oversqliteWebEnv(
        platform = false,
        realServer = true,
        heavy = true,
        baseUrl = hostRealserverBaseUrl,
    ),
    arguments = listOf(":platform-oversqlite-test:composeApp:jsNodeTest"),
)

registerOversqliteExecTask(
    name = "oversqliteRealserverWasmBrowser",
    description = "Runs the Wasm browser default SQLite worker oversqlite realserver suite.",
    alwaysRun = true,
    env = oversqliteWebEnv(
        platform = false,
        realServer = true,
        heavy = false,
        baseUrl = hostRealserverBaseUrl,
    ),
    arguments = listOf(":platform-oversqlite-test:composeApp:wasmJsBrowserTest"),
)

registerOversqliteExecTask(
    name = "oversqliteRealserverWasmBrowserHeavy",
    description = "Runs the Wasm browser default SQLite worker oversqlite realserver suite in heavy mode.",
    alwaysRun = true,
    env = oversqliteWebEnv(
        platform = false,
        realServer = true,
        heavy = true,
        baseUrl = hostRealserverBaseUrl,
    ),
    arguments = listOf(":platform-oversqlite-test:composeApp:wasmJsBrowserTest"),
)


tasks.register<Exec>("swiftStaticSyncSupportTest") {
    group = "verification"
    description = "Executes shared Sync ownership races against static Swift support."
    dependsOn(":swift:runtime:sync:packageDebugRuntimeXcframework")
    workingDir(rootProject.file("swift/support"))
    commandLine("swift", "test")
    outputs.upToDateWhen { false }
}
