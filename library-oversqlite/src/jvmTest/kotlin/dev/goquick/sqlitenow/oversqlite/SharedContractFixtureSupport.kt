package dev.goquick.sqlitenow.oversqlite

import java.nio.file.Files
import java.nio.file.Path
import java.nio.file.Paths
import java.security.MessageDigest
import kotlin.io.path.isRegularFile
import kotlin.io.path.readLines
import kotlin.io.path.readText
import kotlin.test.assertEquals
import kotlinx.serialization.json.Json
import kotlinx.serialization.json.jsonObject
import kotlinx.serialization.json.jsonPrimitive

internal fun oversqliteContractFixture(relativePath: String): Path {
    val corpusRoot = configuredOversqliteContractRoot(System.getenv("OVERSQLITE_CONTRACTS_ROOT"))
    validateManifestPinnedCorpus(corpusRoot)
    return corpusRoot.resolve(relativePath)
}

internal fun validateManifestPinnedCorpus(corpusRoot: Path) {
    val manifest = corpusRoot.resolve("MANIFEST.sha256")
    check(manifest.isRegularFile()) { "missing shared Oversqlite corpus manifest: $manifest" }
    val lines = manifest.readLines()
    val paths = lines.map { line ->
        val parts = line.split("  ", limit = 2)
        check(parts.size == 2 && parts[0].matches(Regex("[0-9a-f]{64}")) && parts[1].isNotBlank()) {
            "invalid shared Oversqlite corpus manifest record: $line"
        }
        val normalized = Path.of(parts[1]).normalize().toString().replace('\\', '/')
        check(parts[1].replace('\\', '/') == parts[1] && !Path.of(parts[1]).isAbsolute &&
            normalized == parts[1] && parts[1] != "." && !parts[1].startsWith("../")) {
            "manifest path must be relative POSIX: ${parts[1]}"
        }
        parts[1]
    }
    check(paths == paths.sorted() && paths.distinct().size == paths.size) {
        "shared Oversqlite corpus manifest paths must be strictly sorted and unique"
    }
    val expected = lines.associate { line ->
        val parts = line.split("  ", limit = 2)
        parts[1] to parts[0]
    }
    check(expected.isNotEmpty()) { "shared Oversqlite corpus manifest is empty" }
    val actual = Files.walk(corpusRoot).use { paths ->
        paths.filter { it.isRegularFile() && it != manifest }
            .map { corpusRoot.relativize(it).toString().replace('\\', '/') }
            .sorted()
            .toList()
    }
    check(actual.size == expected.size) { "shared Oversqlite corpus manifest file count mismatch" }
    actual.forEach { relativePath ->
        val expectedHash = expected[relativePath]
            ?: error("shared Oversqlite corpus manifest omits $relativePath")
        val bytes = Files.readAllBytes(corpusRoot.resolve(relativePath))
        val actualHash = MessageDigest.getInstance("SHA-256").digest(bytes)
            .joinToString("") { "%02x".format(it) }
        check(actualHash == expectedHash) {
            "shared Oversqlite corpus manifest hash mismatch for $relativePath"
        }
    }
}

internal fun configuredOversqliteContractRoot(configured: String?): Path {
    check(!configured.isNullOrBlank()) { "OVERSQLITE_CONTRACTS_ROOT is required for shared contract tests" }
    return Paths.get(configured)
}

internal fun assertRecoveryAuthorityPins(pinFile: Path, owner: String, checkout: Path) {
    val pins = Json.parseToJsonElement(pinFile.readText()).jsonObject
    val expected = setOf(
        "go/AGENTS.md",
        "go/specs/p0000-oversqlite-protocol-simplification-and-efficiency.md",
        "go/specs/p0001-oversqlite-fk-safe-sync-and-automatic-resolution.md",
        "go/specs/r0001-oversqlite-durable-recovery.md",
        "go/specs/r0001-oversqlite-durable-recovery-checklist.md",
        "go/specs/r0001-oversqlite-durable-recovery-validation.md",
        "go/swagger/two_way_sync.yaml",
        "kotlin/AGENTS.md",
        "kotlin/docs-engineering/oversqlite-validation.md",
        "kotlin/specs/oversqlite-fk-safe-sync-and-automatic-resolution.md",
        "kotlin/specs/oversqlite-durable-recovery.md",
    )
    assertEquals(expected, pins.keys)
    val ownerPins = pins.filterKeys { it.startsWith("$owner/") }
    check(ownerPins.isNotEmpty()) { "No recovery authority pins for $owner" }
    for ((name, hash) in ownerPins) {
        val bytes = Files.readAllBytes(checkout.resolve(name.substringAfter('/')))
        val actual = MessageDigest.getInstance("SHA-256").digest(bytes).joinToString("") { "%02x".format(it) }
        assertEquals(hash.jsonPrimitive.content, actual, name)
    }
}
