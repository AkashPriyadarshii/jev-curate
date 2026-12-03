"""Minimal offline smoke tests for the jev_curate Python extension."""

import os
import tempfile
import unittest


class TestJevCuratePython(unittest.TestCase):
    def test_import_and_init(self):
        import jev_curate

        self.assertTrue(hasattr(jev_curate, "PyJevCurator"))
        curator = jev_curate.PyJevCurator(api_key="test-key", preset="reasoning-math")
        self.assertIsNotNone(curator)

    def test_invalid_preset_raises(self):
        import jev_curate

        with self.assertRaises(ValueError):
            jev_curate.PyJevCurator(api_key="test-key", preset="nonexistent-preset")

    def test_invalid_yaml_and_json_preset_raises(self):
        import jev_curate

        with tempfile.TemporaryDirectory() as tmpdir:
            bad_yaml = os.path.join(tmpdir, "bad.yaml")
            with open(bad_yaml, "w", encoding="utf-8") as f:
                f.write(":::\n  [unclosed\n")
            with self.assertRaises(ValueError):
                jev_curate.PyJevCurator(api_key="test-key", preset=bad_yaml)

            bad_json = os.path.join(tmpdir, "bad.json")
            with open(bad_json, "w", encoding="utf-8") as f:
                f.write("{not valid json")
            with self.assertRaises(ValueError):
                jev_curate.PyJevCurator(api_key="test-key", preset=bad_json)

    def test_filter_text_offline_sanity_and_secrets(self):
        import jev_curate

        curator = jev_curate.PyJevCurator(api_key="test-key", preset="reasoning-math")

        short_res = curator.filter_text("short")
        self.assertFalse(short_res["passed"])
        self.assertTrue(
            any("Host sanity failure" in r for r in short_res["rejection_reasons"])
        )
        self.assertEqual(short_res["scores"], {})
        self.assertEqual(short_res["nouls"], {})

        blank_res = curator.filter_text("   \n  ")
        self.assertFalse(blank_res["passed"])
        self.assertTrue(
            any("Host sanity failure" in r for r in blank_res["rejection_reasons"])
        )

        secret_res = curator.filter_text("leaked token ghp_1234567890abcdef")
        self.assertFalse(secret_res["passed"])
        self.assertTrue(
            any("Secret scan" in r for r in secret_res["rejection_reasons"])
        )

    def test_filter_file_dry_run(self):
        import jev_curate

        curator = jev_curate.PyJevCurator(api_key="test-key", preset="reasoning-math")

        with tempfile.TemporaryDirectory() as tmpdir:
            input_path = os.path.join(tmpdir, "input.jsonl")
            out_dir = os.path.join(tmpdir, "out")
            with open(input_path, "w", encoding="utf-8") as f:
                f.write('{"text": "Let x = 2 and y = 3, then x + y = 5."}\n')
                f.write('{"text": "short"}\n')
                f.write('{"text": "contains secret ghp_1234567890abcdef"}\n')

            summary = curator.filter_file(input_path, out=out_dir, dry_run=True)
            self.assertEqual(
                summary,
                {"passed": 1, "rejected": 2, "errors": 0, "total": 3},
            )

            with open(os.path.join(out_dir, "clean.jsonl"), encoding="utf-8") as f:
                clean_lines = [line for line in f.read().splitlines() if line]
            with open(os.path.join(out_dir, "rejected.jsonl"), encoding="utf-8") as f:
                rejected_lines = [line for line in f.read().splitlines() if line]
            with open(os.path.join(out_dir, "errors.jsonl"), encoding="utf-8") as f:
                error_lines = [line for line in f.read().splitlines() if line]

            self.assertEqual(len(clean_lines), 1)
            self.assertEqual(len(rejected_lines), 2)
            self.assertEqual(len(error_lines), 0)


if __name__ == "__main__":
    unittest.main()
