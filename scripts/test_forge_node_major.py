"""Offline checks: python3 scripts/test_forge_node_major.py."""
from pathlib import Path
import sys
import unittest

sys.dont_write_bytecode = True
sys.path.insert(0, str(Path(__file__).resolve().parent))
from forge_node_major import node_major  # noqa: E402

ROOT = Path(__file__).resolve().parents[1]


class NodeMajorTest(unittest.TestCase):
    def test_the_app_manifest(self):
        self.assertRegex(node_major((ROOT / "grpc-confluence-forge/manifest.yml").read_text()),
                         r"^\d+$")

    def test_reads_only_app_runtime_name(self):
        text = ("modules:\n  function:\n    - key: f\n      name: nodejs18.x\n"
                "resources:\n  - key: r\n    name: nodejs20.x\n"
                "app:\n  id: x\n  runtime:\n    name: nodejs24.x\n")
        self.assertEqual(node_major(text), "24")

    def test_fails_without_a_runtime(self):
        with self.assertRaisesRegex(ValueError, "exactly one"):
            node_major("app:\n  id: x\n")

    def test_fails_on_two_runtimes(self):
        with self.assertRaisesRegex(ValueError, "exactly one"):
            node_major("app:\n  runtime:\n    name: nodejs22.x\n"
                       "app:\n  runtime:\n    name: nodejs24.x\n")

    def test_fails_on_another_runtime(self):
        with self.assertRaisesRegex(ValueError, "nodejs<major>.x"):
            node_major("app:\n  runtime:\n    name: python3.12\n")


if __name__ == "__main__":
    unittest.main()
