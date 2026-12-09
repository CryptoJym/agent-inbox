"""Automated public-safety leak audit test so private hosts, IPs, emails, or tokens never slip into the repo."""

from __future__ import annotations

from pathlib import Path
import importlib.util
import unittest

ROOT = Path(__file__).resolve().parents[1]


class TestPublicSafety(unittest.TestCase):
    def test_zero_leaks_across_repository(self) -> None:
        spec = importlib.util.spec_from_file_location("audit_public_safety", ROOT / "scripts" / "audit_public_safety.py")
        assert spec and spec.loader
        mod = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(mod)
        findings = mod.scan_repo(ROOT)
        self.assertEqual(findings, [], "Public-safety audit found leaks:\n" + "\n".join(findings))


if __name__ == "__main__":
    unittest.main()
