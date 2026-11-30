"""Verify the approved exact-main rehearsal before restoring its release bytes."""
from __future__ import annotations

import argparse
import hashlib
import json
import os
from pathlib import Path
import re
import shutil
import subprocess
from tempfile import TemporaryDirectory
import zipfile

from tools import release_artifacts, release_test_evidence
from tools.qualification import conformance_evidence
from tools.release_test_evidence import source

PROFILE = Path("tools/qualification/profiles/oversqlite-full.json")
ROOTS = {"old-kt-platform", "old-kt-live", "old-kt-heavy"}
PG17_ROLES = {"returning-devices", "mixed-generation"}
LIVE_ROLES = {"old-kt-live", "old-kt-heavy"} | PG17_ROLES
PG17_DURABILITY = {"fsync": "on", "synchronous_commit": "on", "full_page_writes": "on"}
RETURNING = {"retired-generation", "action-required-recovery", "additive-upgrade"}
DIRECTIONS = {"goG1KmpG2", "kmpG1GoG2"}
EMPTY_SHA256 = hashlib.sha256(b"").hexdigest()
WORKFLOW = release_test_evidence.WORKFLOW
MAIN_CI_WORKFLOW = ".github/workflows/gradle.yml"
GO_COMMIT = "3e6004a9b99ac0db82b04c32504cb3407c598bf7"
JOBS = {"release": {"Release SQLiteNow artifacts"}, "conformance": {"conformance", "conformance / conformance"},
        **{suite: {f"Rehearsal tests ({suite})"} for suite in release_test_evidence.SUITES}}


def sha256(value) -> bool:
    return isinstance(value, str) and re.fullmatch(r"[0-9a-f]{64}", value) is not None


def positive(value) -> bool:
    return type(value) is int and value > 0


def nonempty(value) -> bool:
    return isinstance(value, str) and bool(value.strip())


def validate_review(review: dict, root: Path, candidate: dict) -> None:
    # The owner attests the independent verdict when authorizing the exact tag.
    # These are references to reviewed signed receipts, not newly selected runtime lanes.
    if review["source"] != candidate or review["profile_sha256"] != release_artifacts.digest(root / PROFILE):
        raise ValueError("independent review does not bind the candidate and signed profile")
    verdict = review["verdict"]
    if (verdict["outcome"] != "eligible" or not nonempty(verdict["reviewer"])
            or not nonempty(verdict["reference"]) or not sha256(verdict["sha256"])):
        raise ValueError("eligible independent verdict reference required")
    references = review["evidence"]
    if set(references) != ROOTS | LIVE_ROLES:
        raise ValueError("missing required signed platform, live, heavy or PG17 evidence")
    roots = json.loads((root / PROFILE).read_text())["schedule"]["logical_roots"]
    for role, witness in references.items():
        if (not nonempty(witness["reference"]) or not sha256(witness["sha256"])
                or not positive(witness["bodies"]) or not nonempty(witness["runner"])
                or witness["cleanup"] != "passed" or not nonempty(witness["disposition"])):
            raise ValueError(f"missing reviewed native evidence for {role}")
        if role in ROOTS:
            scope = roots[role]
            if (set(witness["members"]) != set(scope["members"])
                    or len(witness["members"]) != len(scope["members"])
                    or type(witness["runner_seconds"]) not in (int, float)
                    or not 0 < witness["runner_seconds"] <= scope["inherited_cumulative_native_budget_seconds"]):
                raise ValueError(f"incomplete or infeasible signed root: {role}")
        if role in LIVE_ROLES:
            authorities = witness["authorities"]
            if not authorities or any(not sha256(item["server_sha256"]) or not nonempty(item["scope"])
                                     or not nonempty(item["database"]) for item in authorities):
                raise ValueError(f"missing reviewed live authority evidence for {role}")
            if role in PG17_ROLES:
                if any(item.get("postgres_version") != "17.11" or item.get("durability") != PG17_DURABILITY
                       for item in authorities):
                    raise ValueError(f"PG17.11 durability evidence differs for {role}")
            elif any(not nonempty(item.get("durability")) for item in authorities):
                raise ValueError(f"missing reviewed live durability evidence for {role}")
    if set(references["returning-devices"]["selectors"]) != RETURNING:
        raise ValueError("all three returning-device journeys need reviewed live evidence")
    mixed = references["mixed-generation"]
    if mixed["bodies"] != 24 or set(mixed["directions"]) != DIRECTIONS:
        raise ValueError("all 24 mixed-generation bodies in both directions are required")


def verify_review_files(review: dict, evidence_root: Path, rosters: dict) -> None:
    evidence_root = evidence_root.resolve(strict=True)
    roster_witness = review["test_rosters"]
    for witness in [review["verdict"], roster_witness, *review["evidence"].values()]:
        path = (evidence_root / witness["reference"]).resolve(strict=True)
        if not path.is_relative_to(evidence_root) or release_artifacts.digest(path) != witness["sha256"]:
            raise ValueError(f"independent review evidence changed: {witness['reference']}")
    if json.loads((evidence_root / roster_witness["reference"]).read_text()) != rosters:
        raise ValueError("approved test rosters differ from the independent review")


def validate_approval(approval: dict, root: Path, repository: str, version: str) -> None:
    candidate = source(root)
    if (approval["format"] != 1 or approval["repository"] != repository or approval["source"] != candidate
            or approval["version"] != version or not positive(approval["run_id"])
            or not positive(approval["run_attempt"]) or not sha256(approval["payload_sha256"])):
        raise ValueError("release approval does not match the exact version and checked-out candidate")
    artifacts = approval["artifacts"]
    if set(artifacts) != set(JOBS) or len({item["id"] for item in artifacts.values()}) != len(JOBS):
        raise ValueError("approval must pin distinct packaging, test and conformance artifacts")
    for item in artifacts.values():
        if (not positive(item["id"]) or not sha256(item["sha256"]) or not positive(item["attempt"])
                or item["attempt"] > approval["run_attempt"]):
            raise ValueError("invalid approved artifact identity")
    main_ci = approval["main_ci"]
    if not positive(main_ci.get("id")) or not positive(main_ci.get("attempt")):
        raise ValueError("passing exact-main CI run and attempt are required")
    signed = approval["signed_central"]
    if not nonempty(signed.get("storage_id")) or not sha256(signed.get("sha256")):
        raise ValueError("approved Central ZIP needs an immutable storage ID and digest")
    release_artifacts.signing_fingerprint(signed["signer_fingerprint"])
    if set(approval["test_rosters"]) != set(release_test_evidence.SUITES):
        raise ValueError("approval requires independently reviewed candidate test rosters")
    validate_review(approval["qualification"], root, candidate)


def gh_json(endpoint: str):
    return json.loads(subprocess.check_output(["gh", "api", endpoint]))


def validate_run(run: dict, approval: dict, attempt: int) -> None:
    repo = approval["repository"]
    if (run.get("id") != approval["run_id"] or run.get("run_attempt") != attempt
            or run.get("head_branch") != "main" or run.get("event") != "workflow_dispatch"
            or conformance_evidence.main_workflow_path(run.get("path", "")) != WORKFLOW
            or run.get("head_sha") != approval["source"]["commit"]
            or run.get("repository", {}).get("full_name") != repo
            or run.get("head_repository", {}).get("full_name") != repo or run.get("status") != "completed"
            or (attempt == approval["run_attempt"] and run.get("conclusion") != "success")):
        raise ValueError("approval requires the specified successful exact-main rehearsal")


def validate_main_ci(run: dict, approval: dict) -> None:
    repo = approval["repository"]
    pin = approval["main_ci"]
    if (run.get("id") != pin["id"] or run.get("run_attempt") != pin["attempt"]
            or run.get("head_branch") != "main" or run.get("event") != "push"
            or conformance_evidence.main_workflow_path(run.get("path", "")) != MAIN_CI_WORKFLOW
            or run.get("head_sha") != approval["source"]["commit"]
            or run.get("repository", {}).get("full_name") != repo
            or run.get("head_repository", {}).get("full_name") != repo
            or run.get("status") != "completed" or run.get("conclusion") != "success"):
        raise ValueError("approval requires the specified passing exact-main CI attempt")


def validate_artifact(info: dict, approval: dict, role: str) -> None:
    pin = approval["artifacts"][role]
    if role == "release":
        name = f"qualified-release-{approval['version']}-{pin['attempt']}"
    elif role == "conformance":
        name = f"paired-conformance-{pin['attempt']}"
    else:
        name = f"release-tests-{role}-{pin['attempt']}"
    run = info.get("workflow_run") or {}
    if (info.get("id") != pin["id"] or info.get("name") != name or info.get("expired") is not False
            or info.get("digest") != f"sha256:{pin['sha256']}" or run.get("id") != approval["run_id"]
            or run.get("head_sha") != approval["source"]["commit"]):
        raise ValueError(f"artifact differs from the approved {role} producer")


def download(endpoint: str, folder: Path, sha: str) -> None:
    folder.mkdir()
    archive_path = folder.parent / (folder.name + ".zip")
    with archive_path.open("xb") as out:
        subprocess.run(["gh", "api", endpoint], stdout=out, check=True)
    if release_artifacts.digest(archive_path) != sha:
        raise ValueError("downloaded Actions archive digest mismatch")
    with zipfile.ZipFile(archive_path) as archive:
        names = set()
        for member in archive.infolist():
            path = Path(member.filename)
            if path.is_absolute() or ".." in path.parts or "\\" in member.filename or path in names:
                raise ValueError("unexpected Actions archive member")
            names.add(path)
            if not member.is_dir():
                target = folder / path
                target.parent.mkdir(parents=True, exist_ok=True)
                with archive.open(member) as content, target.open("xb") as out:
                    shutil.copyfileobj(content, out)


def record_producer(root: Path, directory: Path, version: str) -> None:
    release_artifacts.require_clean_checkout(root)
    producer = {"source": source(root), "version": version,
                "repository": os.environ["GITHUB_REPOSITORY"], "run_id": int(os.environ["GITHUB_RUN_ID"]),
                "attempt": int(os.environ["GITHUB_RUN_ATTEMPT"]),
                "runner": {"os": os.environ["RUNNER_OS"], "arch": os.environ["RUNNER_ARCH"],
                           "image": os.environ["ImageVersion"]}}
    (directory / "producer.json").write_text(json.dumps(producer, indent=2) + "\n")


def verify_producer(directory: Path, approval: dict) -> None:
    expected = {"repository": approval["repository"], "source": approval["source"], "version": approval["version"],
                "run_id": approval["run_id"], "attempt": approval["artifacts"]["release"]["attempt"]}
    if {item.name for item in directory.iterdir()} != {"release.tar", "qualification.json", "producer.json"}:
        raise ValueError("wrong sealed package artifact inventory")
    producer = json.loads((directory / "producer.json").read_text())
    runner = producer.get("runner", {})
    if (any(producer.get(key) != value for key, value in expected.items()) or runner.get("os") != "macOS"
            or runner.get("arch") != "ARM64" or not nonempty(runner.get("image"))
            or release_artifacts.digest(directory / "release.tar") != approval["payload_sha256"]):
        raise ValueError("sealed package differs from the approved producer or payload")


def verify_rehearsal(approval: dict, root: Path, directory: Path) -> Path:
    repo = approval["repository"]
    ci = approval["main_ci"]
    validate_main_ci(gh_json(f"repos/{repo}/actions/runs/{ci['id']}/attempts/{ci['attempt']}"), approval)
    runs = f"repos/{repo}/actions/runs/{approval['run_id']}/attempts"
    artifacts = f"repos/{repo}/actions/artifacts"
    attempts = {}
    job_lists = {}
    for attempt in {approval["run_attempt"], *(item["attempt"] for item in approval["artifacts"].values())}:
        run = gh_json(f"{runs}/{attempt}")
        validate_run(run, approval, attempt)
        attempts[attempt] = run
        job_lists[attempt] = gh_json(f"{runs}/{attempt}/jobs?per_page=100")["jobs"]
    for role, names in JOBS.items():
        pin = approval["artifacts"][role]
        attempt = pin["attempt"]
        successful = [job for job in job_lists[attempt] if job["name"] in names and job["conclusion"] == "success"]
        if len(successful) != 1:
            raise ValueError(f"approved {role} job did not succeed on its producer attempt")
        endpoint = f"{artifacts}/{pin['id']}"
        validate_artifact(gh_json(endpoint), approval, role)
        received = directory / role
        download(endpoint + "/zip", received, pin["sha256"])
        if role == "conformance":
            start = conformance_evidence.check_packet(received)
            sqlite = start["inputs"]["sqlitenow"]
            if (sqlite["tree"] != approval["source"]["tree"] or sqlite["untracked"]
                    or sqlite["tracked_diff_sha256"] != EMPTY_SHA256):
                raise ValueError("paired conformance did not execute on the exact candidate checkout")
            go = start["inputs"]["go"]
            if (go["commit"] != GO_COMMIT or go["untracked"] or go["tracked_diff_sha256"] != EMPTY_SHA256):
                raise ValueError("paired conformance did not execute against the pinned Go checkout")
            corpus = root / "oversqlite-contracts"
            if (start["inputs"]["corpus_manifest_sha256"] != release_artifacts.digest(corpus / "MANIFEST.sha256")
                    or start["inputs"]["recovery_pins_sha256"] != release_artifacts.digest(corpus / "recovery/authority-pins.json")):
                raise ValueError("paired conformance used a different candidate corpus")
            conformance_evidence.compare_main_run(start, attempts[attempt], require_success=False)
        elif role in release_test_evidence.SUITES:
            identity = {"repository": repo, "source": approval["source"], "workflow": WORKFLOW,
                        "version": approval["version"], "profile_sha256": approval["qualification"]["profile_sha256"]}
            release_test_evidence.verify(received, role, identity, approval["run_id"], attempt,
                                         approval["test_rosters"][role])
    release = directory / "release"
    verify_producer(release, approval)
    release_artifacts.checked_receipt(root, approval["version"], release / "release.tar", release / "qualification.json")
    return release


def restore_signed(approved: dict, staged_proof: dict, output: Path, keyring: Path, retrieve) -> None:
    """Read back the exact approved Central ZIP from a trusted immutable storage provider."""
    with TemporaryDirectory(prefix="sqlitenow-central-restore-", dir=output.parent) as temp:
        bundle = Path(temp) / "central.zip"
        retrieve(approved["storage_id"], bundle)
        release_artifacts.verify_central_bundle(bundle, release_artifacts.staged_maven_hashes(staged_proof), approved, keyring)
        os.link(bundle, output)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=("record-producer", "inspect-rehearsal"))
    parser.add_argument("--version", required=True)
    parser.add_argument("--directory", type=Path)
    parser.add_argument("--approval-file", type=Path)
    parser.add_argument("--review-evidence-dir", type=Path)
    args = parser.parse_args()
    if not re.fullmatch(r"[0-9]+\.[0-9]+\.[0-9]+(?:-[0-9A-Za-z.-]+)?", args.version):
        parser.error("expected a release version")
    if args.action == "record-producer" and args.directory is None:
        parser.error(f"{args.action} requires --directory")
    root = Path.cwd()
    if args.action == "record-producer":
        record_producer(root, args.directory, args.version)
        return
    if args.action == "inspect-rehearsal" and (not args.approval_file or not args.review_evidence_dir):
        parser.error("inspect-rehearsal requires --approval-file and --review-evidence-dir")
    release_artifacts.require_clean_checkout(root)
    approval = json.loads(args.approval_file.read_text())
    validate_approval(approval, root, os.environ["GITHUB_REPOSITORY"], args.version)
    verify_review_files(approval["qualification"], args.review_evidence_dir, approval["test_rosters"])
    with TemporaryDirectory(prefix="sqlitenow-approved-") as temp:
        release = verify_rehearsal(approval, root, Path(temp))
        release_artifacts.inspect_bundle(root, args.version, release / "release.tar", release / "qualification.json")


if __name__ == "__main__":
    main()
