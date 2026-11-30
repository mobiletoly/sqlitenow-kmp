#!/usr/bin/env python3
"""Prepare and restore the Swift distribution and unsigned Maven publications qualified by CI."""
from __future__ import annotations

import argparse
import hashlib
import json
import os
from pathlib import Path
import re
import subprocess
import tarfile
from tempfile import TemporaryDirectory
import tomllib
import zipfile
import xml.etree.ElementTree as ET


DISTRIBUTION = Path("build/swiftpm-plugin-distribution/sqlitenow-kmp")
MAVEN = Path("build/qualified-maven")
GROUP = "dev.goquick.sqlitenow"
MARKER = GROUP + ".gradle.plugin"
TARGETS = ("android", "iosarm64", "iossimulatorarm64", "js", "jvm", "linuxarm64", "linuxx64", "macosarm64", "wasm-js")
CHECKSUMS = {".md5", ".sha1", ".sha256", ".sha512"}


def digest(path: Path, algorithm: str = "sha256") -> str:
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, algorithm).hexdigest()


def swift_assets(version: str) -> dict[Path, Path]:
    pairs = {}
    for name, location, extension in (
        ("SQLiteNowCoreRuntime", "swift/runtime/core/build/runtime-release-artifacts", "xcframework"),
        ("SQLiteNowSyncRuntime", "swift/runtime/sync/build/runtime-release-artifacts", "xcframework"),
        ("SQLiteNowCompiler", "build/swiftpm-compiler-artifacts", "artifactbundle"),
    ):
        prefix = Path(location) / f"{name}-{version}"
        pairs[Path(f"{prefix}.{extension}.zip")] = Path(f"{prefix}.artifact-manifest.json")
    return pairs


def validate_module(directory: Path, artifact: str, version: str) -> None:
    base = f"{artifact}-{version}"
    module = json.loads((directory / f"{base}.module").read_text())
    component = module["component"]
    library = next((name for name in ("core", "oversqlite") if artifact.startswith(name + "-")), artifact)
    if (component["group"], component["module"], component["version"]) != (GROUP, library, version):
        raise ValueError(f"wrong Gradle module identity for {base}")
    def module_url(name: str) -> str:
        return f"../../{name}/{version}/{name}-{version}.module"

    if library != artifact and component.get("url") != module_url(library):
        raise ValueError(f"wrong root module reference for {base}")
    if artifact in ("core", "oversqlite"):
        targets = set()
        for variant in module["variants"]:
            ref = variant.get("available-at")
            if ref:
                name = ref["module"]
                if (ref["group"], ref["version"], ref["url"]) != (GROUP, version, module_url(name)):
                    raise ValueError(f"incorrect target reference for {base}: {name}")
                targets.add(name)
        if targets != {f"{artifact}-{target}" for target in TARGETS}:
            raise ValueError(f"incomplete target metadata for {base}")
    declared = [item for variant in module["variants"] for item in variant.get("files", [])]
    if not declared:
        raise ValueError(f"missing Gradle variant files for {base}")
    for item in declared:
        filename = item["url"]
        if Path(filename).name != filename or digest(directory / filename) != item["sha256"]:
            raise ValueError(f"artifact disagrees with Gradle module {base}: {filename}")


def maven_files(root: Path, version: str) -> list[Path]:
    group_dir = root / MAVEN / Path(*GROUP.split("."))
    artifacts = {"sqlitenow-compiler", "plugin", MARKER, "core", "oversqlite"}
    for library in ("core", "oversqlite"):
        artifacts.update(f"{library}-{target}" for target in TARGETS)
    found = {p.parent.parent.name for p in group_dir.glob(f"*/{version}/*.pom")}
    if found != artifacts:
        raise ValueError(f"Maven coordinates differ: missing={sorted(artifacts-found)}, extra={sorted(found-artifacts)}")
    files = []
    for artifact in sorted(artifacts):
        directory = group_dir / artifact / version
        base = f"{artifact}-{version}"
        pom = ET.parse(directory / f"{base}.pom")
        identity = tuple(pom.findtext(f"{{*}}{field}") for field in ("groupId", "artifactId", "version"))
        if identity != (GROUP, artifact, version):
            raise ValueError(f"wrong POM identity for {base}: {identity}")
        if artifact != MARKER:
            validate_module(directory, artifact, version)
        for file in sorted(directory.iterdir()):
            if file.is_symlink() or not file.is_file() or not file.name.startswith((base + ".", base + "-")):
                raise ValueError(f"unexpected staged Maven file: {file}")
            if file.suffix not in CHECKSUMS:
                if file.suffix == ".asc":
                    raise ValueError("staged payloads must be unsigned before protected signing")
                files.append(file.relative_to(root))
    return files


def distribution_files(root: Path) -> list[Path]:
    dist = root / DISTRIBUTION
    for name in ("Package.swift", "LICENSE", "README.md", "swift", ".sqlitenow"):
        if not (dist / name).exists():
            raise ValueError(f"missing Swift distribution input: {dist / name}")
    paths = []
    for entry in dist.rglob("*"):
        if entry.is_symlink() or entry.name == ".git":
            raise ValueError(f"unexpected Swift distribution entry: {entry}")
        if entry.is_file():
            paths.append(entry.relative_to(root))
    return paths


def validate_swift_inputs(root: Path, version: str) -> list[Path]:
    dist = root / DISTRIBUTION
    marker = (dist / ".sqlitenow/release-distribution.json").read_bytes()
    resource = dist / "swift/plugin/sqlitenow-plugin/Sources/SQLiteNowGenerateCore/Resources/release-distribution.json"
    if resource.read_bytes() != marker:
        raise ValueError("Swift generator resource disagrees with the release distribution")
    metadata = json.loads(marker)
    if metadata["sqliteNowVersion"] != version:
        raise ValueError("Swift distribution version mismatch")
    repository = os.environ.get("GITHUB_REPOSITORY", "mobiletoly/sqlitenow-kmp")
    release_url = f"https://github.com/{repository}/releases/download/v{version}"
    targets = {}
    paths = []
    for mode, (asset, manifest) in zip(("core", "sync", "compiler"), swift_assets(version).items(), strict=True):
        name = asset.name.split("-", 1)[0]
        url = f"{release_url}/{asset.name}"
        checksum = digest(root / asset)
        if mode == "compiler":
            declaration = (metadata["compilerBinaryTargetName"], metadata["compilerArtifactUrl"],
                           metadata["compilerArtifactChecksum"])
        else:
            runtime = metadata["runtimeArtifacts"][mode]
            if runtime["kind"] != "remoteZip" or runtime["sqliteNowVersion"] != version:
                raise ValueError(f"wrong Swift runtime distribution declaration: {mode}")
            declaration = (runtime["runtimeModuleName"], runtime["url"], runtime["checksum"])
        info = json.loads((root / manifest).read_text())
        if (declaration != (name, url, checksum) or info["artifactName"] != asset.name
                or info["sqliteNowVersion"] != version or info["artifactUrl"] != url
                or info["checksum"] != checksum or (mode != "compiler" and info["runtimeModuleName"] != name)):
            raise ValueError(f"Swift release inputs disagree for {asset.name}")
        targets[name] = (url, checksum)
        paths.extend((asset, manifest))

    package = (dist / "Package.swift").read_text()
    declarations = re.findall(
        r'\.binaryTarget\s*\(\s*name:\s*"([^"]+)"\s*,\s*url:\s*"([^"]+)"\s*,\s*'
        r'checksum:\s*"([0-9a-f]{64})"\s*\)', package)
    if (len(re.findall(r"\.binaryTarget\s*\(", package)) != len(targets)
            or len(declarations) != len(targets)
            or {name: (url, checksum) for name, url, checksum in declarations} != targets):
        raise ValueError("Swift public binary target mapping disagrees with the sealed assets")
    return paths


def payload_files(root: Path, version: str) -> list[Path]:
    return sorted(maven_files(root, version) + validate_swift_inputs(root, version) + distribution_files(root))


def require_clean_checkout(root: Path) -> None:
    status = subprocess.check_output(["git", "status", "--porcelain=v1", "-z", "--untracked-files=all"], cwd=root)
    if status:
        raise ValueError("release evidence requires a clean candidate checkout")


def tree_id(root: Path) -> str:
    return subprocess.check_output(["git", "rev-parse", "HEAD^{tree}"], cwd=root, text=True).strip()


def seal(root: Path, version: str, bundle: Path, receipt: Path) -> None:
    paths = payload_files(root, version)
    with tarfile.open(bundle, "x", dereference=True) as archive:
        for path in paths:
            file = root / path
            if not file.is_file() or file.is_symlink():
                raise ValueError(f"expected regular release input: {file}")
            archive.add(file, arcname=path.as_posix(), recursive=False)
    with receipt.open("x") as stream:
        json.dump({"format": 1, "tree": tree_id(root), "version": version,
                   "sha256": digest(bundle), "files": {p.as_posix(): digest(root / p) for p in paths}}, stream, indent=2)
        stream.write("\n")
    inspect_bundle(root, version, bundle, receipt)


def checked_receipt(root: Path, version: str, bundle: Path, receipt: Path) -> dict:
    proof = json.loads(receipt.read_text())
    if (proof["format"] != 1 or proof["tree"] != tree_id(root) or proof["version"] != version
            or proof["sha256"] != digest(bundle)):
        raise ValueError("release bundle differs from the qualified tree, version or bytes")
    return proof


def verify(root: Path, version: str, bundle: Path, receipt: Path) -> None:
    proof = checked_receipt(root, version, bundle, receipt)
    inventory = {p.as_posix(): digest(root / p) for p in payload_files(root, version)}
    if proof["files"] != inventory:
        raise ValueError("release inputs changed since the candidate was sealed")
    inspect_bundle(root, version, bundle, receipt)


def archive_members(archive: tarfile.TarFile, proof: dict, version: str) -> list[tarfile.TarInfo]:
    assets = swift_assets(version)
    fixed = set(assets) | set(assets.values())
    members = archive.getmembers()
    names = {member.name for member in members}
    if len(members) != len(names) or names != set(proof["files"]):
        raise ValueError("release archive member inventory mismatch")
    for member in members:
        path = Path(member.name)
        allowed = path in fixed or path.is_relative_to(DISTRIBUTION) or path.is_relative_to(MAVEN)
        if not allowed or not member.isfile() or path.is_absolute() or ".." in path.parts or path.as_posix() != member.name:
            raise ValueError(f"unexpected release destination: {member.name}")
    return members


def inspect_bundle(root: Path, version: str, bundle: Path, receipt: Path) -> None:
    proof = checked_receipt(root, version, bundle, receipt)
    with tarfile.open(bundle, "r:") as archive:
        for member in archive_members(archive, proof, version):
            with archive.extractfile(member) as stream:
                if hashlib.file_digest(stream, "sha256").hexdigest() != proof["files"][member.name]:
                    raise ValueError(f"release archive member differs from its receipt: {member.name}")


def restore(root: Path, version: str, bundle: Path, receipt: Path) -> None:
    root = root.resolve(strict=True)
    proof = checked_receipt(root, version, bundle, receipt)
    inspect_bundle(root, version, bundle, receipt)
    with tarfile.open(bundle, "r:") as archive:
        members = archive_members(archive, proof, version)
        for member in members:
            path = root / member.name
            if path.resolve() != path or path.exists():
                raise ValueError(f"unexpected release destination: {member.name}")
        archive.extractall(root, members=members, filter="data")
    verify(root, version, bundle, receipt)


def check_maven_consumer(root: Path, version: str) -> None:
    """Resolve the marker and published KMP variants without composite-build substitutions."""
    with (root / "gradle/libs.versions.toml").open("rb") as stream:
        kotlin_version = tomllib.load(stream)["versions"]["kotlin"]
    repositories = """
        exclusiveContent {
            forRepository { maven { url = uri(System.getenv("QUALIFIED_MAVEN_REPO")) } }
            filter { includeGroup("dev.goquick.sqlitenow") }
        }
        google()
        mavenCentral()
    """
    with TemporaryDirectory(prefix="sqlitenow-maven-consumer-") as temp:
        consumer = Path(temp)
        (consumer / "settings.gradle").write_text(
            "pluginManagement { repositories {" + repositories + " ; gradlePluginPortal() } }\n"
            "dependencyResolutionManagement { repositories {" + repositories + "} }\n"
            "rootProject.name = 'qualified-consumer'\n"
        )
        (consumer / "build.gradle").write_text(f"""
plugins {{
    id 'org.jetbrains.kotlin.multiplatform' version '{kotlin_version}'
    id 'dev.goquick.sqlitenow' version '{version}'
}}
kotlin {{
    jvm()
    sourceSets.commonMain.dependencies {{
        implementation 'dev.goquick.sqlitenow:core:{version}'
        implementation 'dev.goquick.sqlitenow:oversqlite:{version}'
    }}
}}
sqliteNow.databases.create("QualifiedDatabase") {{ packageName.set("consumer.db") }}
""")
        schema = consumer / "src/commonMain/sql/QualifiedDatabase/schema"
        schema.mkdir(parents=True)
        (schema / "note.sql").write_text("CREATE TABLE note (id INTEGER PRIMARY KEY NOT NULL);\n")
        source = consumer / "src/commonMain/kotlin"
        source.mkdir(parents=True)
        (source / "Bindings.kt").write_text(
            "package consumer\n"
            "import consumer.db.QualifiedDatabase\n"
            "import dev.goquick.sqlitenow.core.SafeSQLiteConnection\n"
            "import dev.goquick.sqlitenow.oversqlite.OversqliteClient\n"
            "class Bindings(val db: QualifiedDatabase, val connection: SafeSQLiteConnection, val client: OversqliteClient)\n"
        )
        env = os.environ | {"QUALIFIED_MAVEN_REPO": str(root / MAVEN)}
        subprocess.run([str(root / "gradlew"), "--project-dir", str(consumer), "--no-daemon",
                        "generateQualifiedDatabase", "compileKotlinJvm"], env=env, check=True)


def signing_fingerprint(value: str) -> str:
    if not re.fullmatch(r"(?:[0-9A-F]{40}|[0-9A-F]{64})", value):
        raise ValueError("expected an approved full signing fingerprint")
    return value


def central_bundle(root: Path, version: str, output: Path, fingerprint: str, signer_home: Path) -> None:
    """Sign staged publications once, in the caller's isolated signer keyring."""
    key = signing_fingerprint(fingerprint)
    password = os.environ.get("SQLITENOW_SIGNING_PASSWORD", "")
    with zipfile.ZipFile(output, "x", compression=zipfile.ZIP_DEFLATED, compresslevel=1) as archive:
        for relative in maven_files(root, version):
            file = root / relative
            name = relative.relative_to(MAVEN).as_posix()
            signature = subprocess.run(
                ["gpg", "--homedir", str(signer_home), "--batch", "--pinentry-mode", "loopback", "--passphrase-fd", "0",
                 "--local-user", key + "!", "--armor", "--output", "-", "--detach-sign", str(file)],
                input=(password + "\n").encode(), stdout=subprocess.PIPE, check=True,
            ).stdout
            archive.write(file, name)
            archive.writestr(name + ".asc", signature)
            for algorithm in ("md5", "sha1"):
                archive.writestr(name + "." + algorithm, digest(file, algorithm))


def verify_central_bundle(bundle: Path, maven_hashes: dict[str, str], approved: dict, keyring: Path) -> None:
    """Check the approved ZIP, its complete staged inventory and the actual signing key."""
    fingerprint = signing_fingerprint(approved["signer_fingerprint"])
    if digest(bundle) != approved["sha256"]:
        raise ValueError("signed Central ZIP differs from the approved digest")
    expected = {name + suffix for name in maven_hashes for suffix in ("", ".asc", ".md5", ".sha1")}
    with zipfile.ZipFile(bundle) as archive, TemporaryDirectory(prefix="sqlitenow-central-verify-") as scratch:
        names = archive.namelist()
        if not maven_hashes or len(names) != len(expected) or set(names) != expected:
            raise ValueError("signed Central member inventory differs from staged Maven inputs")
        payload = Path(scratch) / "payload"
        signature = Path(scratch) / "signature.asc"
        for name, sha in maven_hashes.items():
            payload.write_bytes(archive.read(name))
            if digest(payload) != sha:
                raise ValueError(f"signed Central payload differs from staged Maven input: {name}")
            for algorithm in ("md5", "sha1"):
                if archive.read(name + "." + algorithm) != digest(payload, algorithm).encode("ascii"):
                    raise ValueError(f"signed Central checksum differs: {name}.{algorithm}")
            signature.write_bytes(archive.read(name + ".asc"))
            result = subprocess.run(
                ["gpg", "--homedir", str(keyring), "--batch", "--no-auto-key-retrieve", "--status-fd", "1",
                 "--verify", str(signature), str(payload)], capture_output=True, text=True,
            )
            valid = [line.split()[2] for line in result.stdout.splitlines() if line.startswith("[GNUPG:] VALIDSIG ")]
            if result.returncode or valid != [fingerprint]:
                raise ValueError(f"signed Central payload has no valid signature from approved signer: {name}")


def staged_maven_hashes(proof: dict) -> dict[str, str]:
    return {Path(name).relative_to(MAVEN).as_posix(): sha for name, sha in proof["files"].items()
            if Path(name).is_relative_to(MAVEN)}


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=("seal", "verify", "restore", "central-bundle", "maven-consumer"))
    parser.add_argument("--version", required=True)
    parser.add_argument("--bundle", type=Path)
    parser.add_argument("--receipt", type=Path)
    parser.add_argument("--signer-fingerprint")
    parser.add_argument("--signer-home", type=Path)
    args = parser.parse_args()
    if not re.fullmatch(r"[0-9]+\.[0-9]+\.[0-9]+(?:-[0-9A-Za-z.-]+)?", args.version):
        parser.error("invalid release version")
    if args.action == "maven-consumer":
        check_maven_consumer(Path.cwd(), args.version)
        return
    if args.bundle is None:
        parser.error("--bundle is required for archive operations")
    if args.action == "central-bundle":
        if not args.signer_fingerprint or args.signer_home is None:
            parser.error("--signer-fingerprint and --signer-home are required for signing")
        central_bundle(Path.cwd(), args.version, args.bundle, args.signer_fingerprint, args.signer_home)
    else:
        if args.receipt is None:
            parser.error("--receipt is required for qualification and restoration")
        fn = {"seal": seal, "restore": restore, "verify": verify}[args.action]
        fn(Path.cwd(), args.version, args.bundle, args.receipt)


if __name__ == "__main__":
    main()
