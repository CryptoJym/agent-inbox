#!/usr/bin/env python3
"""Public-safety leak scanner for the agent-inbox open-source repository.

Fails non-zero if any source/doc/config file contains private machine names, Tailscale
CGNAT IPs, hardcoded personal home paths, email addresses, private tokens/keys, or
backup artifacts.
"""

from __future__ import annotations

from pathlib import Path
import re
import sys

ROOT = Path(__file__).resolve().parents[1]

SKIP_DIRS = {".git", "__pycache__", ".pytest_cache", ".venv", "dist", "build"}
SKIP_FILES = {"audit_public_safety.py"}

# Patterns that must never appear in the public repo.
FORBIDDEN_PATTERNS: list[tuple[str, re.Pattern[str]]] = [
    ("private_home_path", re.compile(r"/Users/[a-zA-Z0-9._-]+/")),
    ("tailscale_cgnat_ip", re.compile(r"\b100\.(?:6[4-9]|[7-9]\d|1[01]\d|12[0-7])\.\d{1,3}\.\d{1,3}\b")),
    ("internal_studio_host", re.compile(r"\bstudio[0-9]\b", re.IGNORECASE)),
    ("email_address", re.compile(r"\b[A-Za-z0-9._%+-]+@(?:gmail\.com|hotmail\.com|utlyze\.com|newreward\.com|vuplicity\.com|jamesbrady\.org|noticingmind\.com)\b", re.IGNORECASE)),
    ("openai_or_anthropic_key", re.compile(r"\b(?:sk-[A-Za-z0-9_-]{20,}|ghp_[A-Za-z0-9]{20,}|gho_[A-Za-z0-9]{20,}|xox[baprs]-[A-Za-z0-9-]{10,})\b")),
    ("private_key_block", re.compile(r"-----BEGIN (?:OPENSSH|RSA|EC|DSA|PRIVATE) PRIVATE KEY-----")),
    ("bearer_secret_literal", re.compile(r"Bearer\s+ibx_[A-Za-z0-9_-]{16,}")),
    ("internal_company_or_client", re.compile(r"\b(?:utlyze|vuplicity|crastack|peopletrail|freely.?sweet|sorafit|canine.?concepts|rocky.?road|second.?string|new.?reward|white.?dove|proglass|jobsight|noticingmind|infisical|lastpass)\b", re.IGNORECASE)),
]


def scan_repo(root: Path = ROOT) -> list[str]:
    findings: list[str] = []
    for path in sorted(root.rglob("*")):
        if any(part in SKIP_DIRS for part in path.parts):
            continue
        if not path.is_file():
            continue
        rel = path.relative_to(root)
        if ".bak" in path.name or path.name.endswith(".credential.json"):
            findings.append(f"{rel}: forbidden backup/credential filename")
            continue
        if path.name in SKIP_FILES:
            continue
        try:
            text = path.read_text(encoding="utf-8")
        except UnicodeDecodeError:
            continue
        for lineno, line in enumerate(text.splitlines(), start=1):
            for label, rx in FORBIDDEN_PATTERNS:
                m = rx.search(line)
                if m:
                    findings.append(f"{rel}:{lineno}: [{label}] matched {m.group(0)!r}")
    return findings


def main() -> int:
    findings = scan_repo(ROOT)
    if findings:
        print("PUBLIC SAFETY AUDIT FAILED:", file=sys.stderr)
        for f in findings:
            print(f"  - {f}", file=sys.stderr)
        return 1
    print("PUBLIC SAFETY AUDIT PASSED: 0 leaks across repository.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
