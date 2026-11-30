import json
import os
from pathlib import Path
import shutil
import subprocess
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import Mock, patch

from tools import release_approval
from tools import release_artifacts
from tools import release_delivery


@unittest.skipUnless(shutil.which("gpg"), "disposable GPG signer is required")
class ReleaseDeliveryTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        temporary = TemporaryDirectory()
        cls.addClassCleanup(temporary.cleanup)
        cls.keys = Path(temporary.name)
        cls.signer = cls.keys / "signer"
        cls.verifier = cls.keys / "public"
        for home in (cls.signer, cls.verifier):
            home.mkdir(mode=0o700)
            cls.addClassCleanup(subprocess.run, ["gpgconf", "--homedir", str(home), "--kill", "all"], check=True)
        cls.approved = cls.key("Approved SQLiteNow Test")
        cls.other = cls.key("Other SQLiteNow Test")

    @classmethod
    def key(cls, name):
        command = ["gpg", "--homedir", str(cls.signer), "--batch"]
        subprocess.run([*command, "--pinentry-mode", "loopback", "--passphrase", "",
                        "--quick-generate-key", name, "ed25519", "sign", "0"], capture_output=True, check=True)
        result = subprocess.check_output([*command, "--with-colons", "--list-keys", name], text=True)
        fingerprint = next(line.split(":")[9] for line in result.splitlines() if line.startswith("fpr:"))
        public = subprocess.check_output([*command, "--export", fingerprint])
        subprocess.run(["gpg", "--homedir", str(cls.verifier), "--batch", "--import"], input=public,
                       capture_output=True, check=True)
        return fingerprint

    def setUp(self):
        temporary = TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name)
        self.file = release_artifacts.MAVEN / "example/compiler/1.2.3/compiler-1.2.3.jar"
        staged = self.root / self.file
        staged.parent.mkdir(parents=True)
        staged.write_bytes(b"staged bytes")
        self.bundle = self.root / "storage.zip"
        self.journal = self.root / "central.json"
        self.stage = {"version": "1.2.3", "tree": "tree", "sha256": "a" * 64,
                      "files": {str(self.file): release_artifacts.digest(staged)}}
        self.approval = {"repository": "test/sqlitenow", "source": {"commit": "commit", "tree": "tree"},
                         "version": "1.2.3", "payload_sha256": self.stage["sha256"]}
        self.approval["signed_central"] = self.sign(self.bundle, self.approved)

    def sign(self, bundle, fingerprint):
        with patch.object(release_artifacts, "maven_files", return_value=[self.file]), patch.dict(
                os.environ, {"SQLITENOW_SIGNING_PASSWORD": ""}):
            release_artifacts.central_bundle(self.root, "1.2.3", bundle, fingerprint, self.signer)
        return {"storage_id": "immutable-id", "sha256": release_artifacts.digest(bundle),
                "signer_fingerprint": self.approved}

    def deliver(self, bundle, submit, reconcile):
        return release_delivery.deliver_central(self.approval, self.stage, bundle, self.verifier,
                                                self.journal, submit, reconcile)

    def test_lost_response_does_not_resign_or_resubmit_the_approved_zip(self):
        fetch = Mock(side_effect=lambda identity, destination: shutil.copyfile(self.bundle, destination))
        exact = self.root / "restored.zip"
        provider = {}

        def lost_response(name, bundle):
            self.assertEqual(release_artifacts.digest(bundle), self.approval["signed_central"]["sha256"])
            state = json.loads(self.journal.read_text())
            self.assertEqual((state["status"], state["binding"]["deployment_name"]), ("submission-uncertain", name))
            provider[name] = "accepted-once"
            raise ConnectionError("provider accepted before response was lost")

        submit = Mock(side_effect=lost_response)
        reconcile = Mock(side_effect=provider.get)
        with patch.object(release_artifacts, "central_bundle") as signer:
            release_approval.restore_signed(self.approval["signed_central"], self.stage, exact, self.verifier, fetch)
            self.assertEqual(exact.read_bytes(), self.bundle.read_bytes())
            fetch.assert_called_once()
            self.assertEqual(fetch.call_args.args[0], "immutable-id")
            with self.assertRaises(ConnectionError):
                self.deliver(exact, submit, reconcile)
            self.assertEqual(self.deliver(exact, submit, reconcile), "accepted-once")
            self.assertEqual(self.deliver(exact, submit, reconcile), "accepted-once")
            signer.assert_not_called()
        submit.assert_called_once()
        reconcile.assert_called_once()

    def test_retry_without_provider_match_preserves_original_attempt(self):
        submit = Mock(side_effect=ConnectionError("lost"))
        reconcile = Mock(return_value=None)
        with self.assertRaises(ConnectionError):
            self.deliver(self.bundle, submit, reconcile)
        before = self.journal.read_bytes()
        with self.assertRaisesRegex(ValueError, "submission unresolved"):
            self.deliver(self.bundle, submit, reconcile)
        self.assertEqual(self.journal.read_bytes(), before)
        submit.assert_called_once()

    def test_valid_wrong_signer_and_changed_zip_are_rejected_before_submission(self):
        forged = self.root / "other-signer.zip"
        pinned = self.sign(forged, self.other)
        self.approval["signed_central"] = pinned
        submit, reconcile = Mock(), Mock()
        with self.assertRaisesRegex(ValueError, "approved signer"):
            self.deliver(forged, submit, reconcile)
        with forged.open("ab") as stream:
            stream.write(b"changed ZIP")
        with self.assertRaisesRegex(ValueError, "approved digest"):
            self.deliver(forged, submit, reconcile)
        submit.assert_not_called()
        self.assertFalse(self.journal.exists())
