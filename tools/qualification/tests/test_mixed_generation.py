import json
import unittest

from tools.qualification import mixed_generation


class PostgresAdmissionTest(unittest.TestCase):
    def setUp(self):
        self.major = json.loads(mixed_generation.MANIFEST_PATH.read_text())["required_postgresql_major"]

    def test_release_fixture_accepts_postgres_17(self):
        self.assertEqual(17, self.major)
        result = mixed_generation.postgres_runtime("170011|17.11|on|on|on\n", self.major)
        self.assertEqual("170011", result["version_num"])

    def test_wrong_major_and_incomplete_durability_are_rejected(self):
        for output in (
            "160015|16.15|on|on|on",
            "180001|18.1|on|on|on",
            "170011|17.11|off|on|on",
            "170011|17.11|on|off|on",
            "170011|17.11|on|on|off",
            "170011|17.11",
        ):
            with self.subTest(output=output), self.assertRaisesRegex(RuntimeError, "PostgreSQL 17"):
                mixed_generation.postgres_runtime(output, self.major)
