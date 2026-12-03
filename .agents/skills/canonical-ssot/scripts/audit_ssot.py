from __future__ import annotations

import ast
import os
import re
import sys
from dataclasses import dataclass
from pathlib import Path

_IGNORE_DIRS: frozenset[str] = frozenset({
    ".git", ".next", "node_modules", "__pycache__", ".venv", "venv", "dist", "build", ".pytest_cache",
})
_PY_DUAL_LOOKUP_RE = re.compile(r"^(?:find|get|resolve|fetch)_.*_or_|by_identifier$|^derive_.*_name$|^_tombstone_")
_PY_FALLBACK_DICT_RE = re.compile(r"""\.get\(\s*["'][^"']+["']\s*,\s*[a-zA-Z0-9_.]+\.get\(""")
_TS_SMELL_PATTERNS: tuple[tuple[str, re.Pattern[str]], ...] = (
    ("hash_slice_ui", re.compile(r"\.slice\(\s*0\s*,\s*(?:8|10|12|16)\s*\)")),
    ("optional_name_fallback", re.compile(r"name\s*:\s*[^,\n]+\|\|\s*(?:null|['\"]{2})")),
    ("fallback_prop_chain", re.compile(r"[a-zA-Z0-9_.]+\.(?:role|root|id)\s*\?\?\s*[a-zA-Z0-9_.]+")),
    ("stale_token_precedence", re.compile(r"getToken\(\)\s*\|\|\s*getAdminKey\(\)")),
)


@dataclass(frozen=True, slots=True)
class Finding:
    file: str
    line: int
    code: str
    detail: str


class _PyScanner(ast.NodeVisitor):
    def __init__(self, rel_path: str) -> None:
        self.rel_path = rel_path
        self.findings: list[Finding] = []

    def _check_fn_name(self, name: str, lineno: int) -> None:
        if _PY_DUAL_LOOKUP_RE.match(name):
            self.findings.append(Finding(self.rel_path, lineno, "dual_or_legacy_fn", f"Canonical violation name '{name}'"))

    def visit_FunctionDef(self, node: ast.FunctionDef) -> None:
        self._check_fn_name(node.name, node.lineno)
        self.generic_visit(node)

    def visit_AsyncFunctionDef(self, node: ast.AsyncFunctionDef) -> None:
        self._check_fn_name(node.name, node.lineno)
        self.generic_visit(node)

    def visit_Call(self, node: ast.Call) -> None:
        if isinstance(node.func, ast.Name) and node.func.id in {"getattr", "hasattr"}:
            self.findings.append(Finding(self.rel_path, node.lineno, "dynamic_attr_fallback", f"Uses '{node.func.id}()' fallback lookup"))
        elif isinstance(node.func, ast.Name) and node.func.id == "mapped_column":
            for kw in node.keywords:
                if kw.arg == "primary_key" and any("uuid" in ast.dump(sub).lower() for sub in ast.walk(node)):
                    self.findings.append(Finding(self.rel_path, node.lineno, "uuid_pk_suspect", "Primary key uses UUID; verify canonical natural/scoped PK is unsuitable"))
        self.generic_visit(node)


def _scan_python(path: Path, rel: str) -> list[Finding]:
    try:
        source = path.read_text(encoding="utf-8")
        tree = ast.parse(source, filename=rel)
    except (OSError, SyntaxError) as exc:
        return [Finding(rel, 1, "parse_error", str(exc))]
    scanner = _PyScanner(rel)
    scanner.visit(tree)
    findings = scanner.findings
    for lineno, text in enumerate(source.splitlines(), start=1):
        if _PY_FALLBACK_DICT_RE.search(text):
            findings.append(Finding(rel, lineno, "chained_dict_fallback", text.strip()[:120]))
    return findings


def _scan_ts(path: Path, rel: str) -> list[Finding]:
    try:
        lines = path.read_text(encoding="utf-8").splitlines()
    except OSError as exc:
        return [Finding(rel, 1, "read_error", str(exc))]
    findings: list[Finding] = []
    for lineno, text in enumerate(lines, start=1):
        for code, pattern in _TS_SMELL_PATTERNS:
            if pattern.search(text):
                findings.append(Finding(rel, lineno, code, text.strip()[:120]))
    return findings


def _scan_file(full: Path, rel: str) -> list[Finding]:
    if full.name.endswith(".py"):
        return _scan_python(full, rel)
    if full.name.endswith((".ts", ".tsx", ".js", ".jsx")):
        return _scan_ts(full, rel)
    return []


def scan_root(root: Path) -> list[Finding]:
    if root.is_file():
        return _scan_file(root, root.name)
    findings: list[Finding] = []
    for dirpath, dirnames, filenames in os.walk(root):
        dirnames[:] = sorted(d for d in dirnames if d not in _IGNORE_DIRS)
        for name in sorted(filenames):
            full = Path(dirpath) / name
            rel = str(full.relative_to(root))
            findings.extend(_scan_file(full, rel))
    return findings


def main(argv: list[str]) -> int:
    if len(argv) != 2:
        sys.stderr.write("Usage: python audit_ssot.py <target_file_or_directory>\n")
        return 2
    target = Path(argv[1]).resolve()
    if not target.exists():
        sys.stderr.write(f"Target path not found: {target}\n")
        return 2
    findings = scan_root(target)
    if not findings:
        sys.stdout.write(f"OK: 0 SSOT/fallback findings under {target}\n")
        return 0
    for item in findings:
        sys.stdout.write(f"{item.file}:{item.line} [{item.code}] {item.detail}\n")
    sys.stdout.write(f"\nFound {len(findings)} potential SSOT/fallback item(s).\n")
    return 1


if __name__ == "__main__":
    raise SystemExit(main(sys.argv))
