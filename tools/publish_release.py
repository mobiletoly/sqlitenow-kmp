"""Promote a tested main commit and its signed packages without rebuilding them."""
import base64
import concurrent.futures
import datetime as dt
import hashlib
import json
import os
from pathlib import Path
import re
import subprocess
import sys
import tempfile
import time
import urllib.error
import urllib.request
import uuid

from tools import release_artifacts as artifacts


def run(*args, data=None):
    return subprocess.check_output(args, input=data, text=True).strip()


def api(path, body=None):
    args = ["gh", "api", f"repos/{os.environ['GITHUB_REPOSITORY']}/{path}"]
    if body is not None:
        args += ["--method", "POST", "--input", "-"]
    return json.loads(run(*args, data=json.dumps(body) if body is not None else None))


def packet():
    return Path(os.environ["RUNNER_TEMP"]) / "release-packet"


def version():
    value, = re.findall(r"^sqlitenow\.version=(.+)$", Path("gradle.properties").read_text(), re.M)
    if not re.fullmatch(r"[0-9]+\.[0-9]+\.[0-9]+(?:-[a-zA-Z0-9.-]+)?", value) or "SNAPSHOT" in value.upper():
        raise ValueError(f"unpublishable version {value}")
    return value


def sign():
    folder = packet()
    proof = json.loads((folder / "receipt.json").read_text())
    with tempfile.TemporaryDirectory() as private, tempfile.TemporaryDirectory() as public:
        secret = os.environ.pop("SIGNING_KEY").replace("\\n", "\n")
        if "-----BEGIN PGP PRIVATE KEY BLOCK-----" not in secret:
            secret = base64.b64decode(secret).decode()
        run("gpg", "--homedir", private, "--batch", "--import", data=secret)
        # GPG selects the signing subkey for the configured certificate.
        status = run("gpg", "--homedir", private, "--batch", "--pinentry-mode", "loopback",
                     "--passphrase-fd", "0", "--local-user", os.environ["SIGNING_KEY_ID"], "--status-fd", "1",
                     "--output", os.devnull, "--yes", "--detach-sign", str(folder / "receipt.json"),
                     data=os.environ["SQLITENOW_SIGNING_PASSWORD"] + "\n")
        signing_key, = [line.split()[-1] for line in status.splitlines() if line.startswith("[GNUPG:] SIG_CREATED ")]
        cert = run("gpg", "--homedir", private, "--armor", "--export", os.environ["SIGNING_KEY_ID"])
        (folder / "signer.asc").write_text(cert + "\n")
        run("gpg", "--homedir", public, "--batch", "--import", data=cert)
        bundle = folder / "central.zip"
        artifacts.central_bundle(Path.cwd(), version(), bundle, signing_key, Path(private))
        approved = {"signer_fingerprint": signing_key, "sha256": artifacts.digest(bundle)}
        artifacts.verify_central_bundle(bundle, artifacts.staged_maven_hashes(proof), approved, Path(public))
        (folder / "signed.json").write_text(json.dumps(approved))


def successful_main(workflow, sha):
    runs = api(f"actions/workflows/{workflow}/runs?branch=main&event=push&head_sha={sha}&per_page=30")
    matches = [r for r in runs["workflow_runs"] if r["head_sha"] == sha and r["head_branch"] == "main"]
    if not matches or matches[0]["conclusion"] != "success":
        raise RuntimeError(f"{workflow} has no passing latest main run for {sha}")
    return matches[0]


def fetch():
    sha = os.environ["GITHUB_SHA"]
    v = version()
    ref = os.environ["GITHUB_REF"]
    if ref not in ("refs/heads/main", f"refs/tags/v{v}") or os.getenv("REQUEST_VERSION") not in ("", v, None):
        raise ValueError("requested ref or version differs from the release checkout")
    ci = successful_main("gradle.yml", sha)
    successful_main("oversqlite-conformance.yml", sha)
    results = api(f"actions/runs/{ci['id']}/artifacts?per_page=100")["artifacts"]
    # Re-running only failed jobs can retain an earlier successful package job.
    prefix = f"release-{sha}-"
    packages = [a for a in results if not a["expired"] and a["name"].startswith(prefix)
                and a["name"][len(prefix):].isdigit()]
    if not packages:
        raise ValueError("signed packages for this main commit are missing or expired")
    asset = max(packages, key=lambda a: int(a["name"][len(prefix):]))
    folder = packet()
    run("gh", "run", "download", str(ci["id"]), "--name", asset["name"], "--dir", str(folder))
    artifacts.restore(Path.cwd(), v, folder / "release.tar", folder / "receipt.json")
    proof = json.loads((folder / "receipt.json").read_text())
    signed = json.loads((folder / "signed.json").read_text())
    with tempfile.TemporaryDirectory() as public:
        run("gpg", "--homedir", public, "--batch", "--import", str(folder / "signer.asc"))
        artifacts.verify_central_bundle(folder / "central.zip", artifacts.staged_maven_hashes(proof), signed, Path(public))
    base = f"https://github.com/{os.environ['GITHUB_REPOSITORY']}/releases/download/v{v}"
    with Path(os.environ["GITHUB_ENV"]).open("a") as out:
        print(f"SQLITENOW_SWIFTPM_TAG={v}", f"SQLITENOW_SWIFT_RUNTIME_ARTIFACT_BASE_URL={base}",
              f"SQLITENOW_SWIFTPM_COMPILER_ARTIFACT_BASE_URL={base}", sep="\n", file=out)


def github():
    v = version()
    tag = "v" + v
    sha = os.environ["GITHUB_SHA"]
    refs = run("git", "ls-remote", "--tags", "origin", f"refs/tags/{tag}", f"refs/tags/{tag}^{{}}").splitlines()
    if refs:
        if refs[-1].split()[0] != sha:
            raise ValueError("existing version tag belongs to another commit")
    else:
        api("git/refs", {"ref": f"refs/tags/{tag}", "sha": sha})
    assets = artifacts.swift_assets(v)
    paths = {p.name: p for p in [*assets, *assets.values()]}
    fields = "assets,isDraft"
    release = subprocess.run(["gh", "release", "view", tag, "--json", fields], capture_output=True, text=True)
    if release.returncode:
        notes = Path(f"release-notes/{v}.md")
        args = ["--notes-file", str(notes)] if notes.exists() else ["--notes", f"SQLiteNow {v}"]
        run("gh", "release", "create", tag, "--verify-tag", "--draft", "--title", tag, *args)
    state = json.loads(run("gh", "release", "view", tag, "--json", fields))
    present = {a["name"]: a["digest"] for a in state["assets"]}
    expected = {name: "sha256:" + artifacts.digest(p) for name, p in paths.items()}
    for name, digest in present.items():
        if expected.get(name) != digest:
            raise ValueError(f"existing asset differs: {name}")
    missing = [str(p) for name, p in paths.items() if name not in present]
    if missing:
        if not state["isDraft"]:
            raise ValueError("published GitHub release is incomplete")
        run("gh", "release", "upload", tag, *missing)
    uploaded = json.loads(run("gh", "release", "view", tag, "--json", "assets"))["assets"]
    if {a["name"]: a["digest"] for a in uploaded} != expected:
        raise ValueError("GitHub release asset digest mismatch")
    if state["isDraft"]:
        run("gh", "release", "edit", tag, "--draft=false")
    print(f"GitHub assets verified at {dt.datetime.now(dt.timezone.utc).isoformat()}", flush=True)


def central_request(path, bundle=None):
    bearer = base64.b64encode(f"{os.environ['CENTRAL_USERNAME']}:{os.environ['CENTRAL_PASSWORD']}".encode()).decode()
    # Supply the header through stdin so neither it nor its encoded credentials appear in process arguments.
    args = ["curl", "--silent", "--show-error", "--fail-with-body", "--max-time", "120",
            "--request", "POST", "--config", "-", "https://central.sonatype.com/api/v1/publisher/" + path]
    if bundle is not None:
        args.extend(["--form", f"bundle=@{bundle};type=application/octet-stream"])
    return run(*args, data=f'header = "Authorization: Bearer {bearer}"\n')


def public_maven(proof):
    hashes = artifacts.staged_maven_hashes(proof)

    def verify(item):
        name, expected = item
        try:
            with urllib.request.urlopen("https://repo.maven.apache.org/maven2/" + name, timeout=20) as response:
                if hashlib.file_digest(response, "sha256").hexdigest() != expected:
                    raise ValueError("public Maven bytes differ: " + name)
                return True
        except urllib.error.HTTPError as error:
            if error.code == 404:
                return False
            raise

    with concurrent.futures.ThreadPoolExecutor(max_workers=4) as pool:
        return all(pool.map(verify, hashes.items()))


def central():
    folder = packet()
    bundle = folder / "central.zip"
    proof = json.loads((folder / "receipt.json").read_text())
    environment = "maven-central-" + version()
    sha = os.environ["GITHUB_SHA"]
    binding = {"bundle_sha256": artifacts.digest(bundle)}
    deployments = api(f"deployments?environment={environment}&per_page=100")
    if deployments:
        entry, = deployments
        if entry["sha"] != sha or entry["payload"] != binding:
            raise ValueError("existing Central submission binds another candidate")
        statuses = api(f"deployments/{entry['id']}/statuses")
        ids = {s["description"][8:] for s in statuses if s["description"].startswith("Central ")}
        if not ids:
            if public_maven(proof):
                return
            raise RuntimeError(f"submission outcome unknown for {environment}; reconcile the original upload before retry")
        deployment, = ids
    else:
        entry = api("deployments", {"ref": sha, "environment": environment, "auto_merge": False,
                                   "required_contexts": [], "payload": binding, "production_environment": True})
        if not entry.get("id"):
            raise ValueError("GitHub failed to persist Central submission intent")
        deployment = str(uuid.UUID(central_request("upload?publishingType=AUTOMATIC&name=" + environment, bundle)))
        api(f"deployments/{entry['id']}/statuses", {"state": "in_progress", "description": "Central " + deployment})
    deployment = str(uuid.UUID(deployment))
    print("Maven Central deployment", deployment, flush=True)
    for _ in range(120):
        status = json.loads(central_request("status?id=" + deployment))
        state = status["deploymentState"]
        if state == "FAILED":
            raise ValueError(f"Central rejected {deployment}: {status.get('errors')}")
        if state == "PUBLISHED" and public_maven(proof):
            api(f"deployments/{entry['id']}/statuses", {"state": "success", "description": "Central " + deployment})
            print("Public Maven files verified", dt.datetime.now(dt.timezone.utc).isoformat(), flush=True)
            return
        time.sleep(10)
    raise RuntimeError(f"Central deployment {deployment} still pending; retry resumes verification")


def timing():
    started = api("actions/runs/" + os.environ["GITHUB_RUN_ID"])["created_at"]
    seconds = (dt.datetime.now(dt.timezone.utc) - dt.datetime.fromisoformat(started)).total_seconds()
    released = os.environ.get("PUBLIC_RELEASE_COMPLETE") == "true"
    status = "released" if released else "incomplete"
    target = "met" if released and seconds <= 900 else "missed"
    with Path(os.environ["GITHUB_STEP_SUMMARY"]).open("a") as out:
        print(f"Release {status} after {seconds:.0f} seconds. 15-minute target {target}. Original trigger {started}.", file=out)


if __name__ == "__main__":
    {"sign": sign, "fetch": fetch, "github": github, "central": central, "timing": timing}[sys.argv[1]]()
