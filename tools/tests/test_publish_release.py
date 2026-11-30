import os
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

from tools import publish_release as release


class PublicationRecoveryTest(unittest.TestCase):
    def test_exact_main_failure_blocks_stale_green(self):
        runs = [{"head_sha": "abc", "head_branch": "main", "conclusion": status}
                for status in ("failure", "success")]
        with patch.object(release, "api", return_value={"workflow_runs": runs}):
            with self.assertRaisesRegex(RuntimeError, "passing latest main"):
                release.successful_main("gradle.yml", "abc")

    def test_unknown_submission_never_posts_again(self):
        with TemporaryDirectory() as output, patch.dict(os.environ, {"RUNNER_TEMP": output, "GITHUB_SHA": "abc"}):
            package = Path(output) / "release-packet"
            package.mkdir()
            (package / "receipt.json").write_text("{}")
            bundle = package / "central.zip"
            bundle.write_bytes(b"approved package")
            entry = {"id": 7, "sha": "abc", "payload": {"bundle_sha256": release.artifacts.digest(bundle)}}
            with patch.object(release, "api", side_effect=[[entry], []]), \
                    patch.object(release, "public_maven", return_value=False), \
                    patch.object(release, "central_request") as post:
                with self.assertRaisesRegex(RuntimeError, "unknown"):
                    release.central()
                post.assert_not_called()
