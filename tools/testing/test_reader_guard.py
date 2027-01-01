"""Exercise the release reader probe with no database or network access."""
import os
from pathlib import Path
import subprocess
import tempfile
import unittest


GUARD = Path(__file__).resolve().parents[2] / "deploy/nodus-check-reader"
READER = "nodusdb:wal-v2:sst-checksums-v1:read-fence-v8"


class ReaderGuardTests(unittest.TestCase):
    def probe(self, script):
        with tempfile.TemporaryDirectory() as root:
            server = Path(root) / "server path with spaces"
            server.write_text("#!/bin/sh\n" + script)
            server.chmod(0o700)
            return subprocess.run(
                [GUARD, server], capture_output=True, timeout=5,
                env=dict(os.environ, NODUS_CONFIG="live.toml",
                         NODUS_STORAGE__DATA_DIR="live", NODUS_ADMIN__TOKEN="fixture"))

    def test_isolated_probe(self):
        result = self.probe(f"""
            set -eu
            test "$PWD" = /
            test "$#" -eq 1
            test "$1" = --storage-reader
            test "$NODUS_CONFIG" = /dev/null
            test "$NODUS_STORAGE__DATA_DIR" = /dev/null
            test "$NODUS_SERVER__PGWIRE_ADDR" = invalid
            test "$NODUS_SERVER__HTTP_ADDR" = invalid
            test -z "${{NODUS_ADMIN__TOKEN+x}}"
            echo '{READER}'
        """)
        self.assertEqual(result.returncode, 0, result.stderr)

    def test_unknown_or_unsuccessful_reader_is_refused(self):
        for command in ["exit 0", "echo old", f"echo '{READER}'; exit 1",
                        f"echo '{READER}'; echo trailing"]:
            with self.subTest(command=command):
                result = self.probe(command)
                self.assertEqual(result.returncode, 1)
                self.assertIn(b"Refusing incompatible", result.stderr)


if __name__ == "__main__":
    unittest.main()
