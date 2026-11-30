"""Retain and inspect the five native JVM results for the paired Go Swagger check."""
from __future__ import annotations

import argparse
import hashlib
import json
import os
import re
from pathlib import Path
import subprocess
import time
import xml.etree.ElementTree as ET


OWNER = "dev.goquick.sqlitenow.oversqlite.GoSwaggerConformanceTest"
METHODS = {
    "discoveryPresenceAndBoundsMatchTheNormativeSwaggerContract",
    "directPushAndCompactRowsAreNormative",
    "initializationErrorsAndRemovedRoutesAreNormative",
    "defaultableQueriesAndNestedReplacementShapeMatchTheWireContract",
    "outcomeEndpointsAndProtocolHeaderBindTheCurrentLifecycle",
}
TASK = ":library-oversqlite:oversqliteCrossRepoConformanceJvm"
COMMAND = "./gradlew oversqliteCrossRepoConformance"
FILES = ("inputs.json", "runtime.json", "gradle.log", "junit.xml")


def digest(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def git(root: Path, *args: str) -> bytes:
    return subprocess.check_output(["git", *args], cwd=root)


def source(root: Path, exclusions: tuple[str, ...] = ()) -> dict:
    paths = ("--", ".", *exclusions)
    names = git(root, "ls-files", "--others", "--exclude-standard", "-z", *paths)
    untracked = {}
    for raw in names.split(b"\0"):
        if raw:
            name = os.fsdecode(raw)
            path = root / name
            untracked[name] = ({"link": os.readlink(path)} if path.is_symlink() else digest(path))
    return {
        "commit": git(root, "rev-parse", "HEAD").decode().strip(),
        "tree": git(root, "rev-parse", "HEAD^{tree}").decode().strip(),
        "tracked_diff_sha256": hashlib.sha256(git(root, "diff", "--binary", "HEAD", *paths)).hexdigest(),
        "untracked": untracked,
    }


def corpus_root(root: Path) -> Path:
    configured = os.getenv("OVERSQLITE_CONTRACTS_ROOT")
    return ((root / "library-oversqlite" / configured).resolve() if configured is not None
            else (root / "oversqlite-contracts").resolve())


def inputs(root: Path, go: Path) -> dict:
    # The hosted paired checkout is nested here and has its own independently bound identity.
    exclusions = (":(exclude).ci/go-oversync",) if go.resolve() == root / ".ci/go-oversync" else ()
    return {
        "sqlitenow": source(root, exclusions), "go": source(go),
        "go_mod_sha256": digest(go / "go.mod"), "swagger_sha256": digest(go / "swagger/two_way_sync.yaml"),
        "corpus_manifest_sha256": digest(corpus_root(root) / "MANIFEST.sha256"),
        "recovery_pins_sha256": digest(corpus_root(root) / "recovery/authority-pins.json"),
        "runner": {key: os.getenv(key) for key in ("RUNNER_OS", "RUNNER_ARCH", "ImageOS", "ImageVersion")},
    }


def origin() -> dict:
    return {key: os.getenv(key) for key in ("GITHUB_REPOSITORY", "GITHUB_WORKFLOW_REF", "GITHUB_WORKFLOW_SHA",
            "GITHUB_RUN_ID", "GITHUB_RUN_ATTEMPT", "GITHUB_EVENT_NAME", "GITHUB_REF", "GITHUB_SHA")}


def valid_entries(entries) -> bool:
    if not isinstance(entries, list) or not entries:
        return False
    for entry in entries:
        if not isinstance(entry, dict) or not isinstance(entry.get("name"), str) or not entry["name"]:
            return False
        if entry.get("kind") == "absent":
            continue
        if entry.get("kind") not in ("file", "directory") or not re.fullmatch("[0-9a-f]{64}", str(entry.get("sha256"))):
            return False
    return any(entry["kind"] != "absent" for entry in entries)


def validate_results(directory: Path) -> list[str]:
    suite = ET.parse(directory / "junit.xml").getroot()
    cases = list(suite.iter("testcase"))
    names = [case.get("name", "").removesuffix("[jvm]").removesuffix("()") for case in cases]
    if (suite.tag != "testsuite" or suite.get("tests") != str(len(METHODS))
            or any(suite.get(key, "0") != "0" for key in ("failures", "errors", "skipped"))
            or len(names) != len(METHODS) or set(names) != METHODS or
            any(case.get("classname") != OWNER for case in cases) or
            any(suite.find(".//" + tag) is not None for tag in ("skipped", "failure", "error"))):
        raise ValueError("expected five distinct passing Swagger methods")
    lines = (directory / "gradle.log").read_text().splitlines()
    if "> Task " + TASK not in lines:
        raise ValueError("fresh Swagger test task missing from Gradle log")
    start = json.loads((directory / "inputs.json").read_text())
    frozen = start["inputs"]
    if not {f"go_mod_sha256={frozen['go_mod_sha256']}", f"swagger_sha256={frozen['swagger_sha256']}"} <= set(lines):
        raise ValueError("Gradle did not report the frozen Go inputs")
    runtime = json.loads((directory / "runtime.json").read_text())
    if (runtime.get("task") != TASK or runtime.get("rerun") != start.get("rerun", "full")
            or not all(isinstance(runtime.get(k), str) and runtime[k] for k in
            ("gradle", "daemonJava", "testJava", "testJavaVendor"))
            or not re.fullmatch("[0-9a-f]{64}", str(runtime.get("testJavaReleaseSha256")))
            or not all(valid_entries(runtime.get(k)) for k in ("classpath", "testClasses"))):
        raise ValueError("missing test JVM or classpath evidence")
    if (runtime.get("goRoot") != start["go_root"] or runtime.get("corpusRoot") != start["corpus_root"] or
            any(runtime.get(actual) != frozen[expected] for actual, expected in (
                ("goModSha256", "go_mod_sha256"), ("swaggerSha256", "swagger_sha256"),
                ("corpusManifestSha256", "corpus_manifest_sha256"), ("recoveryPinsSha256", "recovery_pins_sha256")))):
        raise ValueError("test JVM selected different Go or corpus inputs")
    return sorted(names)


def write_new(path: Path, data: dict) -> None:
    with path.open("x") as out:
        json.dump(data, out, indent=2, sort_keys=True)
        out.write("\n")


def begin(directory: Path, root: Path, go: Path, ordinary_rerun: bool = False) -> None:
    directory.mkdir(parents=True, exist_ok=False)
    write_new(directory / "inputs.json", {"inputs": inputs(root, go), "origin": origin(), "started_ns": time.time_ns(),
                                          "go_root": str(go.resolve()), "corpus_root": str(corpus_root(root)),
                                          "rerun": "task" if ordinary_rerun else "full"})


def finish(directory: Path, root: Path, go: Path) -> None:
    initial = json.loads((directory / "inputs.json").read_text())
    if initial["inputs"] != inputs(root, go):
        raise ValueError("source or runner changed during conformance")
    xml = root / "library-oversqlite/build/test-results/oversqliteCrossRepoConformanceJvm" / f"TEST-{OWNER}.xml"
    if set(xml.parent.glob("TEST-*.xml")) != {xml}:
        raise ValueError("expected only the Go Swagger owner XML")
    if xml.stat().st_mtime_ns < initial["started_ns"]:
        raise ValueError("stale Swagger XML")
    with (directory / "junit.xml").open("xb") as output:
        output.write(xml.read_bytes())
    names = validate_results(directory)
    write_new(directory / "receipt.json", {
        "format": 1, "command": COMMAND, "methods": names,
        "finished_ns": time.time_ns(), "sha256": {name: digest(directory / name) for name in FILES},
    })


def main_workflow_path(value: str) -> str:
    path, delimiter, ref = value.partition("@")
    if delimiter and ref not in {"main", "refs/heads/main"}:
        raise ValueError("workflow path does not identify its main ref")
    return path


def compare_main_run(start: dict, run: dict, *, require_success: bool = True) -> None:
    repo = run["repository"]["full_name"]
    commit = start["inputs"]["sqlitenow"]["commit"]
    producers = {".github/workflows/oversqlite-conformance.yml": "push",
                 ".github/workflows/publish.yml": "workflow_dispatch"}
    workflow = main_workflow_path(run.get("path", ""))
    event = producers.get(workflow)
    expected = {
        "GITHUB_REPOSITORY": repo, "GITHUB_WORKFLOW_REF": f"{repo}/{workflow}@refs/heads/main",
        "GITHUB_WORKFLOW_SHA": commit, "GITHUB_RUN_ID": str(run["id"]), "GITHUB_RUN_ATTEMPT": str(run["run_attempt"]),
        "GITHUB_EVENT_NAME": event, "GITHUB_REF": "refs/heads/main", "GITHUB_SHA": commit,
    }
    if (event is None or run.get("event") != event or run.get("head_branch") != "main"
            or run.get("head_sha") != commit or run.get("head_repository", {}).get("full_name") != repo
            or run.get("status") != "completed" or (require_success and run.get("conclusion") != "success")
            or start["origin"] != expected):
        raise ValueError("receipt does not match the supplied main conformance producer")


def check_packet(directory: Path) -> dict:
    proof = json.loads((directory / "receipt.json").read_text())
    if (proof["format"] != 1 or proof["command"] != COMMAND or proof["sha256"] != {name: digest(directory / name) for name in FILES}
            or proof["methods"] != validate_results(directory)):
        raise ValueError("conformance receipt mismatch")
    start = json.loads((directory / "inputs.json").read_text())
    if proof["finished_ns"] < start["started_ns"]:
        raise ValueError("invalid evidence timestamps")
    return start


def inspect(directory: Path, root: Path, go: Path | None, run_file: Path | None = None) -> None:
    start = check_packet(directory)
    if go is not None and start["inputs"] != inputs(root, go):
        raise ValueError("current source or runner differs from retained inputs")
    if run_file:
        compare_main_run(start, json.loads(run_file.read_text()))
    print(json.dumps({"native_packet": "intact", "methods": sorted(METHODS), "origin": start["origin"],
                      "provider_metadata_compared": run_file is not None,
                      "source_and_runner_compared": go is not None}))


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=("begin", "finish", "inspect"))
    parser.add_argument("directory", type=Path)
    parser.add_argument("--go", type=Path)
    parser.add_argument("--ordinary-rerun", action="store_true", help="record the task-scoped ordinary entry")
    parser.add_argument("--main-run", type=Path, help="inspect against an independently downloaded Actions run-attempt response")
    args = parser.parse_args()
    if args.action != "inspect" and args.go is None:
        parser.error("--go is required to record evidence")
    root = Path.cwd().resolve()
    if args.action == "inspect":
        inspect(args.directory, root, args.go, args.main_run)
    else:
        if args.main_run:
            parser.error("--main-run applies only to inspect")
        if args.action == "begin":
            begin(args.directory, root, args.go, args.ordinary_rerun)
        else:
            if args.ordinary_rerun:
                parser.error("--ordinary-rerun applies only to begin")
            finish(args.directory, root, args.go)


if __name__ == "__main__":
    main()
