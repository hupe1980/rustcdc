"""Exercise the release gate against a temporary tagged repository."""
import json
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest


class SchemaGate(unittest.TestCase):
    def test_release(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            schema = root / "crates/rustcdc-server/schema/config.json"
            schema.parent.mkdir(parents=True)
            notes = root / "CHANGELOG.md"
            notes.write_text("## Unreleased\n## 0.1.0\n`config[type=kafka].topic`\n")

            def git(*args):
                subprocess.run(["git", "-c", "user.email=test@example.org", "-c",
                                "user.name=test", *args], cwd=root, check=True, capture_output=True)

            def check():
                return subprocess.run([sys.executable, Path(__file__).with_name(
                    "check-config-schema.py").resolve()], cwd=root, capture_output=True, text=True)

            git("init")
            variants = [{"properties": {"type": {"const": name}, "topic": {"type": "string"}}}
                        for name in ("kafka", "other")]

            def save():
                schema.write_text(json.dumps({"oneOf": variants}))

            save()
            git("add", ".")
            git("commit", "-m", "baseline")
            git("tag", "v0.1.0")
            variants.reverse()
            save()
            self.assertEqual(check().returncode, 0)
            variants[0]["properties"].pop("topic")
            variants[1]["properties"]["topic"]["type"] = "integer"
            save()
            failure = check()
            self.assertNotEqual(failure.returncode, 0)
            for name in ("kafka", "other"):
                self.assertIn(f"`config[type={name}].topic`", failure.stderr)
            notes.write_text("## Unreleased\nRemoved `config[type=other].topic`, "
                             "retyped `config[type=kafka].topic`.\n")
            self.assertEqual(check().returncode, 0)


if __name__ == "__main__":
    unittest.main()
