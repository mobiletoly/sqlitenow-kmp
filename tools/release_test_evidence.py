"""Retain and verify native test bodies from the exact-main rehearsal."""
from __future__ import annotations

import argparse
import json
import os
from pathlib import Path
import platform
import re
import shutil
import subprocess
import sys
import time
import xml.etree.ElementTree as ET

from tools.release_artifacts import digest, require_clean_checkout, tree_id

PROFILE = Path("tools/qualification/profiles/oversqlite-full.json")
WORKFLOW = ".github/workflows/publish.yml"
XCTEST = re.compile(r"Test Case '([^']+)' (passed|failed|skipped) \((\d+(?:\.\d+)?) seconds?\)")

GRADLE = ("./gradlew", "--no-daemon", "--no-configuration-cache", "-Dorg.gradle.vfs.watch=false")
COMPILER_TASK = ":sqlitenow-compiler:test"
COMPILER_REPORTS = Path("sqlitenow-compiler/build/test-results/test")
SWIFT = {
    "swift-plugin": ("swift", "test", "--package-path", "swift/plugin/sqlitenow-plugin"),
    "generated-core": (*GRADLE, ":swift:fixtures:package:core:swiftTest"),
    "runtime-core": ("swift", "test", "--package-path", "swift/runtime/core"),
    "generated-sync": (*GRADLE, ":swift:fixtures:package:sync:swiftTest"),
    "runtime-sync": ("swift", "test", "--package-path", "swift/runtime/sync"),
}
SUITES = {"compiler": ("compiler",), "swift": tuple(SWIFT)}
SWIFT_LIVE = {
    "-[SyncFixtureTests.CoordinatedOpeningGeneratedLiveAuthorityTests testGeneratedSwiftTwoDeviceGenerationOneToTwoJourney]",
    "-[SyncFixtureTests.SchemaEvolutionGeneratedLiveAuthorityTests testGeneratedSwiftCollisionRejectsBeforeTargetMigration]",
    "-[SyncFixtureTests.SchemaEvolutionGeneratedLiveAuthorityTests testGeneratedSwiftLocalThenAdditiveInvalidRollbackAndRetry]",
    "-[SyncFixtureTests.SyncFixtureRealserverTests testFreshReaderRestoresTypedSnapshotExactly]",
    "-[SyncFixtureTests.SyncFixtureRealserverTests testGeneratedSyncPackagePushesAndPullsAgainstRealserver]",
}
XCTEST_TOTAL = re.compile(r"Executed (\d+) tests?, with (?:(\d+) tests? skipped and )?(\d+) failures?")


def command(lane: str) -> tuple[str, ...]:
    if lane == "compiler":
        return (*GRADLE, COMPILER_TASK, "--rerun")
    return SWIFT[lane]


def tool_version(argv: list[str]) -> str:
    return subprocess.check_output(argv, stderr=subprocess.STDOUT, text=True).strip()


def body_results(lane: str, folder: Path) -> dict[str, str]:
    log = (folder / "command.log").read_text(errors="replace")
    cases = []
    if lane == "compiler":
        allowed = set()
        if f"> Task {COMPILER_TASK}" not in log.splitlines():
            raise ValueError(f"fresh Gradle test task missing for {lane}")
        for path in sorted(folder.glob("TEST-*.xml")):
            suite = ET.parse(path).getroot()
            children = suite.findall("testcase")
            total = int(suite.get("tests", "-1"))
            failed = int(suite.get("failures", "-1")) + int(suite.get("errors", "-1"))
            skipped = sum(case.find("skipped") is not None for case in children)
            if (suite.tag != "testsuite" or not children or total != len(children) or failed != 0
                    or skipped != int(suite.get("skipped", "-1"))
                    or any(suite.find(f".//{tag}") is not None for tag in ("failure", "error"))):
                raise ValueError(f"incomplete or failed Gradle suite: {path.name}")
            for case in children:
                owner, name = case.get("classname"), case.get("name")
                if not owner or not name:
                    raise ValueError(f"unnamed test body: {path.name}")
                cases.append((f"{owner}.{name.removesuffix('[jvm]').removesuffix('()')}",
                              "skipped" if case.find("skipped") is not None else "passed"))
    else:
        allowed = SWIFT_LIVE if lane == "generated-sync" else set()
        if lane.startswith("generated-") and f"> Task :swift:fixtures:package:{lane[10:]}:swiftTest" not in log.splitlines():
            raise ValueError(f"fresh generated Swift task missing for {lane}")
        cases = [(name, outcome) for name, outcome, _ in XCTEST.findall(log)]
        summaries = XCTEST_TOTAL.findall(log)
        skipped = sum(outcome == "skipped" for _, outcome in cases)
        # Swift XCTest emits the outermost aggregate last, after its per-class totals.
        if not summaries or summaries[-1] != (str(len(cases)), str(skipped) if skipped else "", "0"):
            raise ValueError(f"incomplete XCTest roster for {lane}")
    if (not any(outcome == "passed" for _, outcome in cases) or len(dict(cases)) != len(cases)
            or any(outcome == "failed" for _, outcome in cases)):
        raise ValueError(f"missing bodies, duplicate cases or failures for {lane}")
    return {name: "separate-live-owner" if outcome == "skipped" and name in allowed else outcome
            for name, outcome in cases}


def inventory(folder: Path) -> dict:
    return {path.name: digest(path) for path in sorted(folder.iterdir()) if path.name != "receipt.json"}


def record(root: Path, lane: str, folder: Path) -> None:
    require_clean_checkout(root)
    candidate = source(root)
    repository = os.environ["GITHUB_REPOSITORY"]
    origin = {key: os.environ[key] for key in ("GITHUB_REPOSITORY", "GITHUB_RUN_ID", "GITHUB_RUN_ATTEMPT",
                                               "GITHUB_WORKFLOW_REF", "GITHUB_WORKFLOW_SHA")}
    identity = {"repository": repository, "source": candidate, "workflow": WORKFLOW,
                "version": version(root), "profile_sha256": digest(root / PROFILE)}
    runner = {"os": os.environ["RUNNER_OS"], "arch": platform.machine(), "image": os.environ["ImageVersion"],
              "java": tool_version(["java", "--version"])}
    if lane in SWIFT:
        runner.update(xcode=tool_version(["xcodebuild", "-version"]), swift=tool_version(["swift", "--version"]))
    if not all(runner.values()):
        raise ValueError("rehearsal runner and toolchain identity is incomplete")
    folder.mkdir(parents=True)
    started = time.time_ns()
    with (folder / "command.log").open("wb") as output:
        with subprocess.Popen(command(lane), cwd=root, stdout=subprocess.PIPE, stderr=subprocess.STDOUT) as child:
            for line in child.stdout:
                output.write(line)
                sys.stdout.buffer.write(line)
                sys.stdout.buffer.flush()
            if child.wait():
                raise subprocess.CalledProcessError(child.returncode, command(lane))
    require_clean_checkout(root)
    if source(root) != candidate or digest(root / PROFILE) != identity["profile_sha256"]:
        raise ValueError("test command changed its candidate checkout")
    if lane == "compiler":
        for path in sorted((root / COMPILER_REPORTS).glob("TEST-*.xml")):
            if path.stat().st_mtime_ns < started:
                raise ValueError(f"stale Gradle report: {path}")
            shutil.copyfile(path, folder / path.name)
    cases = body_results(lane, folder)
    if "skipped" in cases.values():
        raise ValueError(f"unexpected skipped mandatory bodies for {lane}")
    receipt = {"format": 1, "lane": lane, "command": command(lane), "identity": identity,
               "origin": origin, "runner": runner, "cases": cases, "sha256": inventory(folder)}
    (folder / "receipt.json").write_text(json.dumps(receipt, indent=2, sort_keys=True) + "\n")


def source(root: Path) -> dict:
    commit = subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=root, text=True).strip()
    return {"commit": commit, "tree": tree_id(root)}


def version(root: Path) -> str:
    return next(line.split("=", 1)[1] for line in (root / "gradle.properties").read_text().splitlines()
                if line.startswith("sqlitenow.version="))


def compare_cases(actual: dict, expected: dict, lane: str) -> None:
    if not expected or not any(outcome == "passed" for outcome in expected.values()):
        raise ValueError(f"independent expected roster missing for {lane}")
    missing = sorted(expected.keys() - actual.keys())
    unexpected = sorted(actual.keys() - expected.keys())
    changed = sorted(name for name in actual.keys() & expected.keys() if actual[name] != expected[name])
    if missing or unexpected or changed:
        raise ValueError(f"expected case roster differs for {lane}: missing={missing}, "
                         f"unexpected={unexpected}, disposition={changed}")


def verify(folder: Path, suite: str, identity: dict, run_id: int, attempt: int, rosters: dict) -> None:
    lanes = set(SUITES[suite])
    if {path.name for path in folder.iterdir()} != lanes or set(rosters) != lanes:
        raise ValueError(f"wrong rehearsal lane or independently approved roster inventory for {suite}")
    repo = identity["repository"]
    origin = {"GITHUB_REPOSITORY": repo, "GITHUB_RUN_ID": str(run_id), "GITHUB_RUN_ATTEMPT": str(attempt),
              "GITHUB_WORKFLOW_REF": f"{repo}/{WORKFLOW}@refs/heads/main",
              "GITHUB_WORKFLOW_SHA": identity["source"]["commit"]}
    for lane in SUITES[suite]:
        path = folder / lane
        receipt = json.loads((path / "receipt.json").read_text())
        actual = body_results(lane, path)
        reviewed = rosters[lane]
        runner = receipt["runner"]
        if (receipt["format"] != 1 or receipt["lane"] != lane or receipt["command"] != list(command(lane))
                or receipt["origin"] != origin or receipt["identity"] != identity
                or reviewed["identity"] != identity or reviewed["lane"] != lane or reviewed["runner"] != runner
                or receipt["sha256"] != inventory(path) or receipt["cases"] != actual
                or runner.get("os") != "macOS" or runner.get("arch") != "arm64"
                or not all(runner.get(key) for key in
                           (("image", "java", "xcode", "swift") if lane in SWIFT else ("image", "java")))):
            raise ValueError(f"invalid rehearsal test receipt or expected roster binding: {lane}")
        compare_cases(actual, reviewed["cases"], lane)
        if "skipped" in actual.values():
            raise ValueError(f"unexpected skipped mandatory bodies for {lane}")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("suite", choices=SUITES)
    parser.add_argument("directory", type=Path)
    args = parser.parse_args()
    for lane in SUITES[args.suite]:
        record(Path.cwd(), lane, args.directory / lane)
