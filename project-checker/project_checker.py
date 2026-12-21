#!/usr/bin/env python3
"""project_checker.py — static checks of a student project repository, as evidence for the grading grid.

It reads the repository (never runs student code by default) and writes a Markdown checklist mapped to the lines
of the grading grid of a *profile* (profiles/big-data-project.yml, profiles/data-mesh-project.yml):

  README sections · docker compose validity (`docker compose config`) · secrets scan · tests present ·
  pipeline entry point (Airflow DAG, dbt, Makefile, main script, Maven / Gradle build, Java main) · data layers · reproducibility command ·
  hygiene (.gitignore, large files) · profile extras (CONTRIBUTIONS.md, AI_LOG.md, decision records, CI, tag, artifacts)

The checker gives no points: each line is PASS / WARN / FAIL / INFO with evidence, for the human grader.

`--run` executes the student's tests in a throw-away container: no network, read-only mount of the repository
copied to a tmpfs, memory / CPU / process limits, all capabilities dropped, non-root user, timeout.
`--deps` (only with --run) first downloads the Python wheels listed in requirements.txt in a separate container
WITH network (pip download, binary wheels only, nothing of the student runs), then installs them offline.
`--git-history` runs gitleaks (if installed) on every commit of the clone: secrets committed then deleted.

    python project_checker.py --profile profiles/big-data-project.yml path/to/repo [more repos] --out reports/
    python project_checker.py --profile profiles/data-mesh-project.yml repo --run [--deps] [--cmd "pytest -q"]
    python project_checker.py --profile profiles/big-data-project.yml clones/team-01 --git-history   # needs gitleaks

Needs Python >= 3.9 and PyYAML; Docker only for the compose check and --run (skipped with a WARN if absent).
"""
from __future__ import annotations

import argparse
import csv
import fnmatch
import json
import os
import re
import shutil
import subprocess
import sys
import tempfile
import unicodedata
import uuid
from dataclasses import dataclass, field
from pathlib import Path

import yaml

SKIP_DIRS = {".git", "node_modules", ".venv", "venv", "env", "__pycache__", ".mypy_cache", ".pytest_cache",
             ".idea", ".vscode", "target", "dbt_packages", "logs", ".tox", "site-packages", ".ipynb_checkpoints"}
TEXT_MAX_BYTES = 2_000_000
STATUS_ICON = {"PASS": "[x]", "WARN": "[~]", "FAIL": "[ ]", "INFO": "[i]", "SKIP": "[-]"}


@dataclass
class Check:
    group: str
    label: str
    status: str                 # PASS WARN FAIL INFO SKIP
    grid: str = ""
    evidence: list[str] = field(default_factory=list)


# --------------------------------------------------------------------------------------------------
# Repository walking
# --------------------------------------------------------------------------------------------------
class Repo:
    def __init__(self, root: Path):
        self.root = root.resolve()
        self.files: list[Path] = []
        self.dirs: list[Path] = []
        for dirpath, dirnames, filenames in os.walk(self.root, followlinks=False):
            dirnames[:] = sorted(d for d in dirnames if d not in SKIP_DIRS)
            here = Path(dirpath)
            self.dirs += [here / d for d in dirnames]
            self.files += [here / f for f in sorted(filenames)]
        self._text: dict[Path, str | None] = {}

    def rel(self, p: Path) -> str:
        return p.relative_to(self.root).as_posix()

    def text(self, p: Path) -> str | None:
        if p not in self._text:
            try:
                if p.is_symlink() or p.stat().st_size > TEXT_MAX_BYTES:
                    self._text[p] = None
                else:
                    raw = p.read_bytes()
                    self._text[p] = None if b"\0" in raw[:4096] else raw.decode("utf-8", errors="replace")
            except OSError:
                self._text[p] = None
        return self._text[p]

    def glob(self, pattern: str) -> list[Path]:
        return [f for f in self.files if fnmatch.fnmatch(self.rel(f), pattern) or fnmatch.fnmatch(f.name, pattern)]

    def find(self, *names: str) -> Path | None:
        lower = {n.lower() for n in names}
        for f in self.files:
            if f.parent == self.root and f.name.lower() in lower:
                return f
        return None


# --------------------------------------------------------------------------------------------------
# 1. README
# --------------------------------------------------------------------------------------------------
def _norm(s: str) -> str:
    """Lower case, accents removed (so French headings such as "Données" match the synonym "donnees")."""
    s = "".join(ch for ch in unicodedata.normalize("NFKD", s.lower()) if not unicodedata.combining(ch))
    return re.sub(r"[^a-z0-9]+", " ", s).strip()


def readme_headings(text: str) -> list[str]:
    heads = re.findall(r"^\s{0,3}#{1,6}\s+(.+?)\s*#*\s*$", text, re.M)               # Markdown ATX
    heads += re.findall(r"^(.+)\n(?:=+|-+)\s*$", text, re.M)                          # setext / rst
    heads += re.findall(r"^\s*\*\*([^*\n]{3,60})\*\*\s*:?\s*$", text, re.M)           # bold line used as heading
    return [h.strip() for h in heads if h.strip()]


def check_readme(repo: Repo, prof: dict) -> list[Check]:
    cfg = prof.get("readme", {})
    f = repo.find(*cfg.get("files", ["README.md"]))
    if not f:
        return [Check("README", "README present", "FAIL", "documentation", ["no README at the repository root"])]
    text = repo.text(f) or ""
    words = len(re.findall(r"\w+", re.sub(r"```.*?```", " ", text, flags=re.S)))
    out = [Check("README", "README present", "PASS" if words >= cfg.get("min_words", 0) else "WARN", "documentation",
                 [f"{repo.rel(f)}: {words} words (expected >= {cfg.get('min_words', 0)})"])]
    heads = readme_headings(text)
    for sec in cfg.get("sections", []):
        syn = [_norm(s) for s in sec.get("synonyms", [])] + [_norm(sec["label"])]
        hit = next((h for h in heads if any(re.search(rf"\b{re.escape(s)}\b", _norm(h)) for s in syn if s)), None)
        out.append(Check("README", f"section: {sec['label']}", "PASS" if hit else "FAIL", sec.get("grid", ""),
                         [f"heading \"{hit}\"" if hit else f"no heading matching: {', '.join(sec.get('synonyms', [])[:6])}"]))
    return out


# --------------------------------------------------------------------------------------------------
# 2. docker compose
# --------------------------------------------------------------------------------------------------
COMPOSE_NAMES = ("docker-compose.yml", "docker-compose.yaml", "compose.yml", "compose.yaml")


def docker_available() -> bool:
    if not shutil.which("docker"):
        return False
    return subprocess.run(["docker", "info"], capture_output=True, timeout=30).returncode == 0


def check_compose(repo: Repo, prof: dict, use_docker: bool) -> list[Check]:
    cfg = prof.get("compose", {})
    grid = cfg.get("grid", "")
    files = [f for f in repo.files if f.name in COMPOSE_NAMES or re.fullmatch(r"(docker-)?compose[.-].+\.ya?ml", f.name)]
    if not files:
        return [Check("Compose", "docker compose file", "FAIL" if cfg.get("required") else "INFO", grid,
                      ["no docker-compose.yml / compose.yaml found"])]
    out = []
    for f in files:
        ev, status = [], "PASS"
        try:
            doc = yaml.safe_load(repo.text(f) or "")
            services = sorted((doc or {}).get("services", {}) or {}) if isinstance(doc, dict) else []
            ev.append(f"services: {', '.join(services) or 'none'}")
            for name, svc in ((doc or {}).get("services", {}) or {}).items() if isinstance(doc, dict) else []:
                if isinstance(svc, dict):
                    if svc.get("privileged"):
                        ev.append(f"service {name}: privileged: true (avoid)")
                        status = "WARN"
                    img = str(svc.get("image", ""))
                    if img and (":" not in img.split("/")[-1] or img.endswith(":latest")):
                        ev.append(f"service {name}: image `{img}` not pinned to a version")
                        status = "WARN"
        except yaml.YAMLError as e:
            status = "FAIL"
            ev.append("YAML error: " + str(e).splitlines()[0])
        if use_docker:
            env = {k: v for k, v in os.environ.items() if not k.startswith("COMPOSE_")}
            r = subprocess.run(["docker", "compose", "-f", str(f), "--project-directory", str(f.parent),
                                "config", "--quiet"], capture_output=True, text=True, timeout=60, env=env)
            msg = (r.stderr or r.stdout).strip().splitlines()
            if r.returncode == 0:
                ev.append("`docker compose config` OK" + (f" ({len(msg)} warning(s): {msg[0][:160]})" if msg else ""))
                if msg and status == "PASS":
                    status = "WARN"
            else:
                status = "FAIL"
                ev.append("`docker compose config` failed: " + (msg[-1][:300] if msg else f"exit {r.returncode}"))
        else:
            ev.append("Docker not available: only the YAML syntax was checked")
            if status == "PASS":
                status = "WARN"
        out.append(Check("Compose", f"compose file {repo.rel(f)}", status, grid, ev))
    return out


# --------------------------------------------------------------------------------------------------
# 3. Secrets
# --------------------------------------------------------------------------------------------------
SECRET_PATTERNS = [
    ("private key", re.compile(r"-----BEGIN (?:RSA |EC |DSA |OPENSSH |ENCRYPTED |PGP )?PRIVATE KEY(?: BLOCK)?-----")),
    ("GCP service-account key", re.compile(r"\"type\"\s*:\s*\"service_account\"[\s\S]{0,4000}?\"private_key\"\s*:")),
    ("AWS access key id", re.compile(r"\b(?:AKIA|ASIA)[0-9A-Z]{16}\b")),
    ("AWS secret key", re.compile(r"(?i)aws_secret_access_key\s*[=:]\s*['\"]?([A-Za-z0-9/+=]{40})")),
    ("GitHub token", re.compile(r"\b(?:ghp|gho|ghu|ghs|ghr)_[A-Za-z0-9]{36,}\b|\bgithub_pat_[A-Za-z0-9_]{40,}\b")),
    ("Slack token", re.compile(r"\bxox[abprs]-[A-Za-z0-9-]{10,}\b")),
    ("Google API key", re.compile(r"\bAIza[0-9A-Za-z_\-]{35}\b")),
    ("OpenAI / Anthropic key", re.compile(r"\bsk-(?:ant-|proj-)?[A-Za-z0-9_\-]{20,}\b")),
    ("HMAC key (GCS interoperability)", re.compile(r"\bGOOG[0-9A-Z]{20,}\b")),
    ("connection string with password", re.compile(r"\b[a-z][a-z0-9+.\-]*://[^\s:/@'\"]+:([^\s@'\"]{3,})@[^\s'\"]+", re.I)),
    ("hard-coded password / secret", re.compile(
        r"(?i)\b[\w.\-]*(?:password|passwd|pwd|secret|api[_-]?key|token|access[_-]?key)[\w.\-]*\b['\"]?\s*[:=]\s*['\"]([^'\"\s$<>{}]{4,})['\"]")),
    ("password / secret in env-style file", re.compile(
        r"(?im)^\s*(?:export\s+)?[A-Z0-9_]*(?:PASSWORD|PASSWD|SECRET|API_KEY|TOKEN|ACCESS_KEY)[A-Z0-9_]*\s*[=:]\s*([^\s#$<>{}'\"][^\s#]{3,})\s*$")),
]
PLACEHOLDER = re.compile(r"(?i)^(?:x+|\*+|\.+|changeme|change_me|your[_\-].*|<.*>|example|password|secret|todo|"
                         r"none|null|dummy|test|airflow|postgres|admin|redacted.*|\$\{.*\}|\{\{.*\}\})$")
SECRET_FILES = [("committed .env file", re.compile(r"(^|/)\.env(\.[\w-]+)?$")),
                ("key / keystore file", re.compile(r"\.(pem|key|p12|pfx|jks|keystore)$|(^|/)id_(rsa|dsa|ecdsa|ed25519)$"))]
ENV_TEMPLATES = re.compile(r"\.env\.(example|sample|template|dist|tpl)$")


def redact(line: str, value: str | None) -> str:
    line = line.strip()
    if value and value in line:
        line = line.replace(value, "[REDACTED]")
    return (line[:140] + "...") if len(line) > 140 else line


def check_secrets(repo: Repo, prof: dict) -> list[Check]:
    findings = []
    for f in repo.files:
        rel = repo.rel(f)
        for label, rx in SECRET_FILES:
            if rx.search(rel) and not ENV_TEMPLATES.search(rel):
                findings.append(f"{rel}: {label}")
        text = repo.text(f)
        if text is None:
            continue
        seen_lines = set()                 # one finding per line: the most specific pattern (listed first) wins
        for label, rx in SECRET_PATTERNS:
            for m in rx.finditer(text):
                value = m.group(1) if m.groups() else m.group(0)
                if label.startswith(("hard-coded", "password / secret", "connection")) and PLACEHOLDER.match(value or ""):
                    continue
                lineno = text.count("\n", 0, m.start()) + 1
                if lineno in seen_lines:
                    continue
                seen_lines.add(lineno)
                line = text.splitlines()[lineno - 1] if text.splitlines() else ""
                shown = redact(line, value) if value and len(value) < 200 else "[REDACTED block]"
                if label in ("private key", "GCP service-account key"):
                    shown = "[REDACTED block]"
                findings.append(f"{rel}:{lineno}: {label}: `{shown}`")
    gi = repo.find(".gitignore")
    gi_text = repo.text(gi) if gi else ""
    out = [Check("Secrets", "no secret committed (current files)", "FAIL" if findings else "PASS",
                 prof.get("secrets_grid", "engineering quality: no secret in the repository"),
                 findings[:30] + ([f"... {len(findings) - 30} more"] if len(findings) > 30 else []) or
                 ["no known secret pattern in the current files (the git history is scanned only with --git-history)"])]
    out.append(Check("Secrets", ".env ignored by git", "PASS" if gi_text and re.search(r"(?m)^\s*/?\.env\b", gi_text)
                     else "WARN", "engineering quality",
                     [".gitignore lists .env" if gi_text and re.search(r"(?m)^\s*/?\.env\b", gi_text)
                      else "no `.env` line in .gitignore"]))
    return out


# Keys of a repository's own .git/config that make `git log -p` (run by gitleaks) execute a program.
# A clone made by the teacher has a clean .git/config; a .git folder received in an archive may not.
GIT_CONFIG_EXEC = re.compile(r"(?im)^\s*(?:fsmonitor|external|textconv|command|pager|hookspath|sshcommand|askpass|"
                             r"editor|gpgprogram|program|helper|process|clean|smudge|alias)\b|^\s*\[(?:alias|filter|include)")


def git_dir(root: Path) -> Path | None:
    git = root / ".git"
    if git.is_file():
        m = re.match(r"gitdir:\s*(.+)", git.read_text(errors="replace").strip())
        git = (root / m.group(1)).resolve() if m else git
    return git if git.is_dir() else None


def check_git_history(repo: Repo, prof: dict, timeout: int = 600) -> Check:
    """Optional (--git-history): run gitleaks on every commit of the clone. Only rule, file, line and commit are
    reported: secret values never reach the report (gitleaks --redact, and the Secret/Match fields are not read)."""
    grid = prof.get("secrets_grid", "engineering quality: no secret in the repository")
    label = "no secret in the git history (gitleaks)"
    gdir = git_dir(repo.root)
    if gdir is None:
        return Check("Secrets", label, "SKIP", grid, ["not a git checkout (no .git): clone the repository first"])
    exe = shutil.which("gitleaks")
    if not exe:
        return Check("Secrets", label, "SKIP", grid, ["gitleaks not installed (https://github.com/gitleaks/gitleaks): "
                                                     "history not scanned"])
    cfg = gdir / "config"
    if cfg.is_file() and GIT_CONFIG_EXEC.search(cfg.read_text(errors="replace")):
        return Check("Secrets", label, "SKIP", grid, [".git/config defines a command, filter, alias or hook path: "
                                                     "refused (re-clone the repository yourself, never scan a .git "
                                                     "folder received in an archive)"])
    ev, status = [], "PASS"
    own = [n for n in (".gitleaks.toml", ".gitleaksignore") if (repo.root / n).exists()]
    if own:
        ev.append(f"the repository ships its own {', '.join(own)}: gitleaks honours it, check that it does not hide "
                  "rules or findings")
        status = "WARN"
    if (gdir / "shallow").exists():
        ev.append("shallow clone: only part of the history was scanned (clone without --depth)")
        status = "WARN"
    help_text = subprocess.run([exe, "--help"], capture_output=True, text=True, timeout=30).stdout
    with tempfile.TemporaryDirectory(prefix="lh-gitleaks-") as tmp:
        report = Path(tmp) / "report.json"
        if re.search(r"(?m)^\s+git\s", help_text):            # gitleaks >= 8.19
            cmd = [exe, "git", str(repo.root)]
        else:                                                   # gitleaks 8.x before 8.19
            cmd = [exe, "detect", "--source", str(repo.root)]
        cmd += ["--no-banner", "--no-color", "--redact", "--ignore-gitleaks-allow", "--log-level", "error",
                "--report-format", "json", "--report-path", str(report), "--exit-code", "0"]
        env = {**os.environ, "GIT_CONFIG_NOSYSTEM": "1", "GIT_TERMINAL_PROMPT": "0"}
        env.pop("GITLEAKS_CONFIG", None)
        try:
            r = subprocess.run(cmd, capture_output=True, text=True, timeout=timeout, env=env)
        except subprocess.TimeoutExpired:
            return Check("Secrets", label, "WARN", grid, ev + [f"gitleaks timed out after {timeout}s"])
        if r.returncode != 0 or not report.is_file():
            err = (r.stderr or r.stdout).strip().splitlines()
            return Check("Secrets", label, "WARN", grid, ev + ["gitleaks failed: " + (err[-1][:200] if err else
                                                                                       f"exit {r.returncode}")])
        try:
            leaks = json.loads(report.read_text() or "[]") or []
        except json.JSONDecodeError:
            return Check("Secrets", label, "WARN", grid, ev + ["gitleaks report unreadable"])
    current = {repo.rel(f) for f in repo.files}
    for lk in leaks[:30]:
        where = "still in the current files" if lk.get("File") in current else "deleted since, still in the history"
        ev.append(f"{lk.get('File', '?')}:{lk.get('StartLine', '?')}: {lk.get('RuleID', '?')} "
                  f"(commit {str(lk.get('Commit', ''))[:8]}, {str(lk.get('Date', ''))[:10]}; {where}): `[REDACTED]`")
    if len(leaks) > 30:
        ev.append(f"... {len(leaks) - 30} more")
    if leaks:
        status = "FAIL"
        ev.insert(0, f"{len(leaks)} finding(s) in the git history: a secret in history is leaked even if the file was "
                     "deleted; it must be rotated")
    else:
        ev.insert(0, "gitleaks: no finding in any commit")
    return Check("Secrets", label, status, grid, ev)


# --------------------------------------------------------------------------------------------------
# 4. Tests
# --------------------------------------------------------------------------------------------------
def check_tests(repo: Repo, prof: dict) -> list[Check]:
    cfg = prof.get("tests", {})
    ev, n_py = [], 0
    py_tests = [f for f in repo.files if re.fullmatch(r"test_.*\.py|.*_test\.py", f.name)]
    for f in py_tests:
        n_py += len(re.findall(r"(?m)^\s*(?:async\s+)?def\s+test\w*\s*\(", repo.text(f) or ""))
    if py_tests:
        ev.append(f"{len(py_tests)} Python test file(s), {n_py} test function(s): "
                  + ", ".join(repo.rel(f) for f in py_tests[:5]))
    dbt_tests, singular = 0, 0
    for f in repo.files:
        if f.suffix in (".yml", ".yaml") and "models" in f.parts:
            t = repo.text(f) or ""
            dbt_tests += len(re.findall(r"(?m)^\s*-\s*(?:unique|not_null|accepted_values|relationships|"
                                        r"dbt_utils\.\w+|dbt_expectations\.\w+)\b", t))
        if f.suffix == ".sql" and "tests" in f.parts and repo.find("dbt_project.yml"):
            singular += 1
    if dbt_tests or singular:
        ev.append(f"dbt: {dbt_tests} generic test(s) in models/*.yml, {singular} singular test(s)")
    other = [f for f in repo.files if f.name in ("great_expectations.yml", "soda.yml", "checks.yml")
             or re.search(r"(?i)expectations?/|soda/", repo.rel(f))]
    if other:
        ev.append("data quality framework files: " + ", ".join(repo.rel(f) for f in other[:3]))
    total = n_py + dbt_tests + singular + len(other)
    status = "PASS" if total else ("FAIL" if cfg.get("required") else "INFO")
    return [Check("Tests", "tests present", status, cfg.get("grid", ""), ev or ["no test found (test_*.py, dbt tests, "
                                                                            "Great Expectations / Soda)"])]


# --------------------------------------------------------------------------------------------------
# 5. Pipeline entry point
# --------------------------------------------------------------------------------------------------
def find_entry_points(repo: Repo) -> dict[str, list[str]]:
    found: dict[str, list[str]] = {}

    def add(kind, what):
        found.setdefault(kind, []).append(what)

    for f in repo.files:
        rel, t = repo.rel(f), None
        if f.suffix == ".py":
            t = repo.text(f) or ""
            if re.search(r"\bfrom\s+airflow\b|\bimport\s+airflow\b", t) and re.search(r"\bDAG\s*\(|@dag\b", t):
                ids = re.findall(r"dag_id\s*=\s*['\"]([\w.\-]+)['\"]", t) or re.findall(r"DAG\s*\(\s*['\"]([\w.\-]+)['\"]", t)
                add("airflow_dag", f"{rel}" + (f" (dag_id {', '.join(ids)})" if ids else ""))
            elif re.search(r"\bimport\s+dagfactory\b|\bfrom\s+dagfactory\b|\bload_yaml_dags\s*\(", t):
                add("airflow_dag", f"{rel} (dag-factory: DAGs built from YAML, check by hand)")
            elif re.search(r"\bfrom\s+airflow\b|\bimport\s+airflow\b", t) and (
                    re.search(r"\bglobals\(\)\s*\[", t) or "dags" in f.relative_to(repo.root).parts[:-1]):
                # DAG factory: DAG( ... ) is called in a helper module, this file registers the result
                add("airflow_dag", f"{rel} (Airflow file without a literal DAG(...): factory or helper, check by hand)")
            if re.search(r"(?m)^if\s+__name__\s*==\s*['\"]__main__['\"]", t) and not re.match(r"test_|.*_test\.py$", f.name):
                add("main_script", rel)
            if re.search(r"SparkSession\.builder", t):
                add("spark_job", rel)
        if f.name == "dbt_project.yml":
            add("dbt_project", rel)
        if f.name in ("Makefile", "makefile", "justfile", "Taskfile.yml"):
            targets = re.findall(r"(?m)^([A-Za-z][\w\-]*)\s*:(?!=)", repo.text(f) or "")
            add("makefile", f"{rel} (targets: {', '.join(targets[:8])})")
        if f.suffix == ".sh" and f.parent == repo.root:
            add("shell_script", rel)
        if f.name == "pyproject.toml" and re.search(r"(?m)^\[project\.scripts\]|^\[tool\.poetry\.scripts\]", repo.text(f) or ""):
            add("package_script", rel)
        # Java (TODO #283): Maven / Gradle builds and a main class or a Spring Boot application
        if f.name == "pom.xml":
            add("maven_build", rel)
        if f.name in ("build.gradle", "build.gradle.kts"):
            add("gradle_build", rel)
        if f.suffix in (".java", ".kt") and "test" not in f.relative_to(repo.root).parts:
            t = repo.text(f) or ""
            if re.search(r"@SpringBootApplication\b", t):
                add("spring_boot_app", rel)
            elif re.search(r"\bstatic\s+void\s+main\s*\(\s*(final\s+)?String|^\s*fun\s+main\s*\(", t, re.M):
                add("java_main", rel)
    return found


def check_entry(repo: Repo, prof: dict) -> list[Check]:
    cfg = prof.get("entry_points", {})
    found = find_entry_points(repo)
    ev = [f"{k}: {', '.join(v[:4])}" + (f" (+{len(v) - 4})" if len(v) > 4 else "") for k, v in sorted(found.items())]
    missing = [k for k in cfg.get("required", []) if k not in found]
    if missing:
        status = "FAIL"
        ev.append("required but not found: " + ", ".join(missing))
    elif cfg.get("any_required") and not found:
        status = "FAIL"
    else:
        status = "PASS" if found else "WARN"
    return [Check("Pipeline", "pipeline entry point", status, cfg.get("grid", ""), ev or ["no DAG, dbt project, "
                                                                                     "Makefile, main script or Java build found"])]


# --------------------------------------------------------------------------------------------------
# 6. Data layers
# --------------------------------------------------------------------------------------------------
def check_layers(repo: Repo, prof: dict) -> list[Check]:
    cfg = prof.get("layers", {})
    out = []
    code_files = [f for f in repo.files if f.suffix in (".py", ".sql", ".yml", ".yaml", ".scala", ".ipynb", ".json",
                                                          ".cfg", ".toml", ".sh", ".md")]
    for layer, names in (cfg.get("required") or {}).items():
        names_rx = "|".join(re.escape(n) for n in names)
        dirs = [repo.rel(d) for d in repo.dirs if re.fullmatch(rf"(?i)(\d+[_\-])?({names_rx})", d.name)]
        refs = []
        rx = re.compile(rf"(?i)(?:^|[/'\"\s.=])(?:\d+[_\-])?({names_rx})(?:/|['\"]|\b(?=\s*[,)\]]))")
        path_rx = re.compile(rf"(?i)[\w.\-]*/(?:\d+[_\-])?({names_rx})/[\w{{}}.\-/]*|(?:data|lake|bucket|gs|s3)[\w:/.\-]*/(?:\d+[_\-])?({names_rx})\b")
        for f in code_files:
            if f.suffix == ".md":
                continue
            t = repo.text(f) or ""
            m = path_rx.search(t) or (f.suffix in (".yml", ".yaml") and re.search(rf"(?im)^\s*(?:\+?schema|name)\s*:\s*['\"]?(?:\d+[_\-])?({names_rx})\b", t))
            if m:
                refs.append(f"{repo.rel(f)}:{t.count(chr(10), 0, m.start()) + 1} `{m.group(0).strip()[:60]}`")
        dbt_dirs = [repo.rel(d) for d in repo.dirs if "models" in d.parts and re.fullmatch(rf"(?i)({names_rx})", d.name)]
        ev = []
        if dirs:
            ev.append("directories: " + ", ".join(dirs[:4]))
        if refs:
            ev.append("paths in code: " + "; ".join(refs[:3]) + (f" (+{len(refs) - 3})" if len(refs) > 3 else ""))
        if dbt_dirs and not dirs:
            ev.append("dbt model folders: " + ", ".join(dbt_dirs[:3]))
        out.append(Check("Data layers", f"layer `{layer}` ({' / '.join(names[:4])})", "PASS" if ev else "FAIL",
                         cfg.get("grid", ""), ev or [f"no directory or path named {' / '.join(names)}"]))
    return out


# --------------------------------------------------------------------------------------------------
# 7. Reproducibility
# --------------------------------------------------------------------------------------------------
RUN_CMD = re.compile(r"(?m)^\s*(?:\$\s*)?(make(?:\s+[\w\-]+)?|docker[ -]compose\s+(?:-f\s+\S+\s+)?up\b.*|"
                     r"\./[\w.\-/]+\.sh\b.*|bash\s+[\w.\-/]+\.sh\b.*|dbt\s+(?:build|run|seed)\b.*|"
                     r"python3?\s+(?:-m\s+)?[\w.\-/]+.*|airflow\s+(?:dags\s+test|standalone)\b.*|uv\s+run\b.*|poetry\s+run\b.*|"
                     r"just\s+\w+|task\s+\w+|\./mvnw\b.*|mvn\s+\S.*|\./gradlew\b.*|gradle\s+\S.*|java\s+-jar\b.*)\s*$")


def check_repro(repo: Repo, prof: dict) -> list[Check]:
    out = []
    readme = repo.find(*prof.get("readme", {}).get("files", ["README.md"]))
    blocks = re.findall(r"```[^\n]*\n(.*?)```", repo.text(readme) or "", re.S) if readme else []
    cmds = [m.group(1).strip() for b in blocks for m in RUN_CMD.finditer(re.sub(r"(?m)\s+#.*$", "", b))]
    out.append(Check("Reproducibility", "run command documented in the README", "PASS" if cmds else "FAIL",
                     "reproducibility (one command)", [f"`{c[:100]}`" for c in cmds[:4]] or
                     ["no `make`, `docker compose up`, `./run.sh`, `dbt build`, `python ...` in a README code block"]))
    ev, status = [], "FAIL"
    locks = [f for f in repo.files if f.name in ("poetry.lock", "uv.lock", "Pipfile.lock", "package-lock.json",
                                                   "pnpm-lock.yaml", "yarn.lock", "conda-lock.yml", "pdm.lock")]
    if locks:
        ev.append("lock file(s): " + ", ".join(repo.rel(f) for f in locks[:3]))
        status = "PASS"
    for f in repo.files:
        if re.fullmatch(r"requirements[\w\-]*\.(txt|in)", f.name):
            lines = [l.strip() for l in (repo.text(f) or "").splitlines()
                     if l.strip() and not l.strip().startswith(("#", "-"))]
            pinned = [l for l in lines if "==" in l or "@" in l]
            ev.append(f"{repo.rel(f)}: {len(pinned)}/{len(lines)} dependencies pinned with ==")
            if lines and len(pinned) == len(lines):
                status = "PASS"
            elif lines and status != "PASS":
                status = "WARN"
    for f in repo.files:   # Java builds (TODO #283): every dependency has a version, or a parent / BOM manages it
        if f.name == "pom.xml":
            t = re.sub(r"(?s)<!--.*?-->", "", repo.text(f) or "")
            body = re.sub(r"(?s)<dependencyManagement>.*?</dependencyManagement>|<plugins>.*?</plugins>", "", t)
            deps = re.findall(r"(?s)<dependency>(.*?)</dependency>", body)
            managed = bool(re.search(r"(?s)<parent>.*?<version>[^<$]+</version>.*?</parent>", t) or
                           re.search(r"<dependencyManagement>", t))
            loose = [d for d in deps if not re.search(r"<version>[^<$]+</version>|<version>\$\{", d)]
            ok = deps and (not loose or managed)
            ev.append(f"{repo.rel(f)}: {len(deps) - len(loose)}/{len(deps)} dependencies with a version"
                      + (" (others managed by the parent / BOM)" if loose and managed else ""))
        elif f.name in ("build.gradle", "build.gradle.kts"):
            t = repo.text(f) or ""
            deps = re.findall(r"(?m)^\s*(?:implementation|api|runtimeOnly|compileOnly|testImplementation)\s*\(?\s*['\"]([^'\"]+)['\"]", t)
            loose = [d for d in deps if d.count(":") < 2]
            managed = bool(re.search(r"io\.spring\.dependency-management|org\.springframework\.boot['\"]\s*\)?\s*version|platform\(", t))
            ok = deps and (not loose or managed)
            ev.append(f"{repo.rel(f)}: {len(deps) - len(loose)}/{len(deps)} dependencies with a version"
                      + (" (others managed by the Spring Boot plugin / platform)" if loose and managed else ""))
        else:
            continue
        if ok:
            status = "PASS"
        elif deps and status != "PASS":
            status = "WARN"
    if any(f.name == "gradle.lockfile" for f in repo.files):
        ev.append("gradle.lockfile present")
        status = "PASS"
    if any(f.name == "pyproject.toml" for f in repo.files) and status == "FAIL":
        ev.append("pyproject.toml without lock file")
        status = "WARN"
    out.append(Check("Reproducibility", "dependencies pinned", status, "reproducibility",
                     ev or ["no requirements.txt, pyproject.toml, pom.xml, build.gradle or lock file"]))
    tmpl = [repo.rel(f) for f in repo.files if ENV_TEMPLATES.search(f.name)]
    needs_env = any(re.search(r"os\.environ|getenv|env_file|\$\{\w+", repo.text(f) or "") for f in repo.files
                    if f.suffix in (".py", ".yml", ".yaml", ".sh"))
    out.append(Check("Reproducibility", "configuration template (.env.example)",
                     "PASS" if tmpl else ("WARN" if needs_env else "INFO"), "reproducibility",
                     [", ".join(tmpl)] if tmpl else ["the code reads environment variables but no .env.example is "
                                                    "provided" if needs_env else "no environment variable used"]))
    return out


# --------------------------------------------------------------------------------------------------
# 8. Hygiene and profile extras
# --------------------------------------------------------------------------------------------------
def read_tags(root: Path) -> list[str] | None:
    """Tags read from .git without running git (loose refs + packed-refs). None if not a git repository."""
    git = git_dir(root)                    # also follows a worktree / submodule "gitdir: path" file
    if git is None:
        return None
    tags = [p.name for p in (git / "refs" / "tags").glob("*")] if (git / "refs" / "tags").is_dir() else []
    packed = git / "packed-refs"
    if packed.is_file():
        tags += re.findall(r"refs/tags/(\S+)", packed.read_text(errors="replace"))
    return sorted(set(tags))


def check_hygiene(repo: Repo, prof: dict) -> list[Check]:
    out = []
    gi = repo.find(".gitignore")
    out.append(Check("Hygiene", ".gitignore present", "PASS" if gi else "WARN", "engineering quality",
                     [repo.rel(gi)] if gi else ["no .gitignore at the root"]))
    limit = float(prof.get("large_file_mb", 20)) * 1_000_000
    big = sorted(((f.stat().st_size, repo.rel(f)) for f in repo.files if not f.is_symlink() and f.stat().st_size > limit),
                 reverse=True)
    out.append(Check("Hygiene", f"no committed file > {prof.get('large_file_mb', 20)} MB", "WARN" if big else "PASS",
                     "engineering quality (data in the lake, not in git)",
                     [f"{p}: {s / 1e6:.1f} MB" for s, p in big[:5]] or ["none"]))
    nb = [f for f in repo.files if f.suffix == ".ipynb"]
    if nb:
        out.append(Check("Hygiene", "notebooks", "INFO", "", [f"{len(nb)} notebook(s): pipeline logic should not live "
                                                              "only in notebooks"]))
    return out


def check_extras(repo: Repo, prof: dict) -> list[Check]:
    cfg = prof.get("extras", {}) or {}
    out = []
    for item in cfg.get("files", []) or []:
        f = next((x for x in repo.files if repo.rel(x).lower() == item["path"].lower()), None)
        words = len(re.findall(r"\w+", repo.text(f) or "")) if f else 0
        out.append(Check("Deliverables", item["path"], "PASS" if f and words >= 20 else "WARN" if f else "FAIL",
                         item.get("grid", ""), [f"{repo.rel(f)}: {words} words" if f else "missing"]))
    ci = cfg.get("ci") or {}
    if ci:
        files = [repo.rel(f) for f in repo.files if ".github/workflows/" in repo.rel(f) or f.name in
                 (".gitlab-ci.yml", "Jenkinsfile", ".pre-commit-config.yaml", "azure-pipelines.yml")]
        out.append(Check("Deliverables", "CI configuration", "PASS" if files else ("FAIL" if ci.get("required") else "INFO"),
                         ci.get("grid", ""), files or ["no .github/workflows, .gitlab-ci.yml or pre-commit config"]))
    dec = cfg.get("decisions") or {}
    if dec.get("min"):
        recs = [f for f in repo.files if f.suffix == ".md" and any(repo.rel(f).lower().startswith(d.lower() + "/")
                                                                   for d in dec.get("dirs", []))
                and f.name.lower() not in ("readme.md", "template.md", "0000-template.md")]
        out.append(Check("Deliverables", f"decision records (>= {dec['min']})",
                         "PASS" if len(recs) >= dec["min"] else "WARN" if recs else "FAIL", dec.get("grid", ""),
                         [f"{len(recs)} found: " + ", ".join(repo.rel(f) for f in recs[:6])] if recs else
                         [f"no decision record in {', '.join(dec.get('dirs', []))}"]))
    tag = cfg.get("tag") or {}
    if tag.get("name"):
        tags = read_tags(repo.root)
        if tags is None:
            out.append(Check("Deliverables", f"git tag {tag['name']}", "SKIP", tag.get("grid", ""),
                             ["not a git checkout (no .git): check the tag on the hosting platform"]))
        else:
            out.append(Check("Deliverables", f"git tag {tag['name']}", "PASS" if tag["name"] in tags else "FAIL",
                             tag.get("grid", ""), [f"tags: {', '.join(tags) or 'none'}"]))
    for art in cfg.get("artifacts", []) or []:
        hits = sorted({repo.rel(f) for g in art.get("globs", []) for f in repo.glob(g)})
        out.append(Check("Deliverables", art["label"], "PASS" if hits else ("FAIL" if art.get("required") else "INFO"),
                         art.get("grid", ""), hits[:6] or ["none found (" + ", ".join(art.get("globs", [])) + ")"]))
    return out


# --------------------------------------------------------------------------------------------------
# 9. Sandboxed run (--run)
# --------------------------------------------------------------------------------------------------
def default_command(repo: Repo) -> str:
    reqs = " ".join((repo.text(f) or "").lower() for f in repo.files if re.fullmatch(r"requirements[\w\-]*\.txt", f.name))
    if "pytest" in reqs:
        return "python -m pytest -q -p no:cacheprovider"
    if (repo.root / "tests").is_dir() and not (repo.root / "tests" / "__init__.py").exists():
        return "python -m unittest discover -s tests -v"     # discover does not enter a non-package folder
    return "python -m unittest discover -v"


def sandbox_run(repo: Repo, prof: dict, cmd: str | None, deps: bool, prefix: str, keep_log: Path | None) -> Check:
    rcfg = prof.get("run", {}) or {}
    image = rcfg.get("image", "python:3.12-slim")
    command = cmd or rcfg.get("command") or default_command(repo)
    timeout = int(rcfg.get("timeout_s", 600))
    name = f"{prefix}{uuid.uuid4().hex[:8]}"
    ev = [f"image {image}, command `{command}`, no network, memory {rcfg.get('memory', '2g')}, "
          f"{rcfg.get('cpus', '2')} CPUs, 256 processes, read-only repo copied to tmpfs, user 65534, timeout {timeout}s"]
    wheel_dir = None
    try:
        mounts = ["-v", f"{repo.root}:/src:ro"]
        setup = "cp -R /src/. /work/ && cd /work"
        if deps:
            reqs = [f for f in repo.files if f.parent == repo.root and f.name == "requirements.txt"]
            if not reqs:
                ev.append("--deps: no requirements.txt at the root, nothing installed")
            else:
                wheel_dir = Path(tempfile.mkdtemp(prefix="lh-check-wheels-"))
                os.chmod(wheel_dir, 0o777)
                dl = ["docker", "run", "--rm", "--name", name + "-dl", "--memory", "1g", "--pids-limit", "256",
                      "--cap-drop", "ALL", "--security-opt", "no-new-privileges", "--user", "65534:65534",
                      "--read-only", "--tmpfs", "/tmp:rw,size=1g,mode=1777", "-e", "HOME=/tmp",
                      "-v", f"{reqs[0]}:/req.txt:ro", "-v", f"{wheel_dir}:/wheels", image,
                      "pip", "download", "--quiet", "--only-binary=:all:", "--no-cache-dir", "-d", "/wheels", "-r", "/req.txt"]
                r = subprocess.run(dl, capture_output=True, text=True, timeout=900)
                ev.append("--deps: wheels downloaded (binary only, separate container with network)" if r.returncode == 0
                          else "--deps: pip download failed: " + (r.stderr.strip().splitlines() or ["?"])[-1][:200])
                mounts += ["-v", f"{wheel_dir}:/wheels:ro"]
                setup += (" && pip install --quiet --no-index --no-cache-dir --find-links /wheels --target /work/.deps "
                          "-r requirements.txt && export PYTHONPATH=/work/.deps:/work")
        run = ["docker", "run", "--rm", "--name", name, "--network", "none",
               "--memory", str(rcfg.get("memory", "2g")), "--memory-swap", str(rcfg.get("memory", "2g")),
               "--cpus", str(rcfg.get("cpus", "2")), "--pids-limit", "256", "--cap-drop", "ALL",
               "--security-opt", "no-new-privileges", "--read-only", "--user", "65534:65534",
               "--tmpfs", "/work:rw,exec,size=1g,mode=1777", "--tmpfs", "/tmp:rw,size=256m,mode=1777",
               "-e", "HOME=/tmp", "-e", "PYTHONDONTWRITEBYTECODE=1", "-w", "/work", *mounts,
               "--label", "lh.grader=project-checker", image, "sh", "-c", f"{setup} && {command}"]
        try:
            r = subprocess.run(run, capture_output=True, text=True, timeout=timeout)
            log, rc = (r.stdout or "") + (r.stderr or ""), r.returncode
        except subprocess.TimeoutExpired as e:
            subprocess.run(["docker", "rm", "-f", name], capture_output=True)
            dec = lambda b: b.decode(errors="replace") if isinstance(b, bytes) else (b or "")  # noqa: E731
            log, rc = dec(e.stdout) + dec(e.stderr) + f"\nTIMEOUT after {timeout}s: container killed", "timeout"
        tail = [l for l in log.strip().splitlines() if l.strip()
                and not l.startswith("WARNING: The requested image's platform")][-8:]   # Docker noise, kept in the log
        summary = next((l for l in reversed(tail) if re.search(r"(?i)\b(passed|failed|error|ok|ran \d+)\b", l)), None)
        ev.append(f"exit code {rc}" + (f": {summary.strip()[:160]}" if summary else ""))
        ev += [f"`{l[:160]}`" for l in tail[-4:]]
        if keep_log:
            keep_log.write_text(log)
            ev.append(f"full log: {keep_log}")
        return Check("Run (sandbox)", "student tests run in the sandbox", "PASS" if rc == 0 else "FAIL",
                     "engineering quality (tests pass)", ev)
    finally:
        if wheel_dir:
            shutil.rmtree(wheel_dir, ignore_errors=True)


# --------------------------------------------------------------------------------------------------
# Report
# --------------------------------------------------------------------------------------------------
def check_repo(path: Path, prof: dict, use_docker: bool, run: bool = False, cmd: str | None = None,
               deps: bool = False, prefix: str = "lh-check-", log_path: Path | None = None,
               git_history: bool = False) -> list[Check]:
    repo = Repo(path)
    checks = (check_readme(repo, prof) + check_compose(repo, prof, use_docker) + check_secrets(repo, prof)
              + ([check_git_history(repo, prof)] if git_history else [])
              + check_tests(repo, prof) + check_entry(repo, prof) + check_layers(repo, prof)
              + check_repro(repo, prof) + check_hygiene(repo, prof) + check_extras(repo, prof))
    if run:
        if use_docker:
            checks.append(sandbox_run(repo, prof, cmd, deps, prefix, log_path))
        else:
            checks.append(Check("Run (sandbox)", "student tests run in the sandbox", "SKIP", "", ["Docker not available"]))
    return checks


def to_markdown(name: str, prof: dict, checks: list[Check]) -> str:
    counts = {s: sum(c.status == s for c in checks) for s in ("PASS", "WARN", "FAIL", "INFO", "SKIP")}
    lines = [f"# Repository check: {name}", "",
             f"Profile: **{prof.get('title', prof.get('profile'))}** · "
             + " · ".join(f"{k} {v}" for k, v in counts.items() if v), "",
             "Legend: [x] pass · [~] look at it · [ ] missing / failed · [i] information · [-] not checked.",
             "This list is evidence for the grader, not a grade: every line still needs a human look "
             "(see the fairness note in tools/grading/README.md).", ""]
    group = None
    for c in checks:
        if c.group != group:
            group = c.group
            lines += ["", f"## {group}", ""]
        grid = f" — *grid: {c.grid}*" if c.grid else ""
        lines.append(f"- {STATUS_ICON[c.status]} **{c.label}** ({c.status}){grid}")
        lines += [f"    - {e}" for e in c.evidence]
    lines += ["", "## For the grader (by hand)", "",
              "- [ ] the pipeline actually runs end to end (demo / video)",
              "- [ ] the README's run command works on a clean machine",
              "- [ ] git history: secrets committed then deleted"
              + ("" if any(c.label.startswith("no secret in the git history") for c in checks)
                 else " (not scanned: re-run with --git-history, needs gitleaks)"),
              "- [ ] " + prof.get("grader_contribution_check",
                                  "who did what matches the git history and the oral"), ""]
    return "\n".join(lines)


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    ap.add_argument("repos", nargs="+", type=Path, help="student repository folder(s)")
    ap.add_argument("--profile", required=True, type=Path, help="profiles/<name>.yml")
    ap.add_argument("--out", type=Path, help="folder for <repo>.md reports + summary.csv (default: print to stdout)")
    ap.add_argument("--run", action="store_true", help="also run the student's tests in a sandboxed container")
    ap.add_argument("--deps", action="store_true", help="with --run: install requirements.txt (download with network "
                                                       "in a separate container, install offline)")
    ap.add_argument("--cmd", help="command to run with --run (default: profile run.command, else pytest/unittest)")
    ap.add_argument("--no-docker", action="store_true", help="skip every Docker call (compose config, --run)")
    ap.add_argument("--prefix", default=os.environ.get("LH_CHECK_PREFIX", "lh-check-"), help="container name prefix")
    ap.add_argument("--git-history", action="store_true", help="also scan every commit with gitleaks (must be "
                                                               "installed; use on a clone you made yourself)")
    ap.add_argument("--json", action="store_true", help="also write <repo>.json next to the Markdown")
    a = ap.parse_args(argv)
    prof = yaml.safe_load(a.profile.read_text())
    use_docker = not a.no_docker and docker_available()
    if a.out:
        a.out.mkdir(parents=True, exist_ok=True)
    summary, worst = [], 0
    for path in a.repos:
        if not path.is_dir():
            print(f"{path}: not a folder", file=sys.stderr)
            worst = 2
            continue
        name = path.resolve().name
        log = (a.out / f"{name}.run.log") if (a.out and a.run) else None
        checks = check_repo(path, prof, use_docker, a.run, a.cmd, a.deps, a.prefix, log, a.git_history)
        md = to_markdown(name, prof, checks)
        if a.out:
            (a.out / f"{name}.md").write_text(md)
            if a.json:
                (a.out / f"{name}.json").write_text(json.dumps([c.__dict__ for c in checks], indent=2))
        else:
            print(md)
        row = {"repo": name, **{s: sum(c.status == s for c in checks) for s in ("PASS", "WARN", "FAIL", "INFO", "SKIP")},
               "failed": "; ".join(c.label for c in checks if c.status == "FAIL")}
        summary.append(row)
        print(f"{name:30s} PASS {row['PASS']:2d}  WARN {row['WARN']:2d}  FAIL {row['FAIL']:2d}", file=sys.stderr)
    if a.out and summary:
        with open(a.out / "summary.csv", "w", newline="") as fh:
            w = csv.DictWriter(fh, fieldnames=list(summary[0]))
            w.writeheader()
            w.writerows(summary)
        print(f"wrote {a.out}/<repo>.md and summary.csv", file=sys.stderr)
    return worst


if __name__ == "__main__":
    sys.exit(main())
