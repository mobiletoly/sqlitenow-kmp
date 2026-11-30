"""Submit approved Central bytes once and reconcile an interrupted submission."""
from __future__ import annotations

import fcntl
import json
import os
from pathlib import Path
import re
import shutil
from tempfile import NamedTemporaryFile, TemporaryDirectory

from tools import release_artifacts


def persist(journal: Path, state: dict) -> None:
    with NamedTemporaryFile(mode="w", dir=journal.parent, delete=False) as output:
        pending = Path(output.name)
        try:
            json.dump(state, output, indent=2, sort_keys=True)
            output.write("\n")
            output.flush()
            os.fsync(output.fileno())
            os.replace(pending, journal)
        finally:
            pending.unlink(missing_ok=True)
    fd = os.open(journal.parent, os.O_RDONLY | os.O_DIRECTORY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def deliver_central(approval: dict, staged_proof: dict, bundle: Path, keyring: Path, journal: Path,
                    submit, reconcile) -> str:
    """Require a shared durable journal and provider callbacks scoped to this release.

    submit(name, bundle) returns the deployment ID. reconcile(name) returns the
    uniquely matched deployment ID or None when the provider cannot establish it.
    """
    signed = approval["signed_central"]
    version = approval["version"]
    if not re.fullmatch(r"[0-9]+\.[0-9]+\.[0-9]+(?:-[0-9A-Za-z.-]+)?", version):
        raise ValueError("invalid Central release version")
    if (staged_proof["version"] != version or staged_proof["tree"] != approval["source"]["tree"]
            or staged_proof["sha256"] != approval["payload_sha256"]):
        raise ValueError("staged product differs from the approved candidate")
    journal = journal.resolve()
    name = f"SQLiteNow-{version}-{signed['sha256'][:24]}"
    binding = {"repository": approval["repository"], "version": version, "source": approval["source"],
               "signed_central": signed, "deployment_name": name}

    with TemporaryDirectory(prefix="sqlitenow-central-deliver-") as scratch:
        exact = Path(scratch) / "central.zip"
        shutil.copyfile(bundle, exact)
        release_artifacts.verify_central_bundle(exact, release_artifacts.staged_maven_hashes(staged_proof),
                                                signed, keyring)
        with journal.with_suffix(journal.suffix + ".lock").open("a") as lock:
            fcntl.flock(lock, fcntl.LOCK_EX)
            if journal.exists():
                state = json.loads(journal.read_text())
                if state.get("binding") != binding:
                    raise ValueError("Central submission journal belongs to a different approval")
                if state["status"] == "accepted" and state.get("deployment_id"):
                    return state["deployment_id"]
                if state["status"] != "submission-uncertain":
                    raise ValueError("invalid Central submission journal state")
                deployment = reconcile(name)
            else:
                state = {"binding": binding, "status": "submission-uncertain"}
                persist(journal, state)
                deployment = submit(name, exact)

            if not isinstance(deployment, str) or not deployment.strip():
                raise ValueError(f"Central submission unresolved for {name}; reconcile the original deployment")
            persist(journal, state | {"status": "accepted", "deployment_id": deployment})
            return deployment
