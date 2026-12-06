"""Test setup: everything offline. A fresh synthetic warehouse is built in a temp folder,
and the environment points the agents to it BEFORE any agent module is imported."""
import os
import subprocess
import sys
import tempfile
from pathlib import Path

KIT = Path(__file__).resolve().parents[1]
TMP = Path(tempfile.mkdtemp(prefix="agentlab-tests-"))

os.environ.update({
    "DATA_BACKEND": "duckdb",
    "DUCKDB_PATH": str(TMP / "lab.duckdb"),
    "OFFLINE_LANDING": str(TMP / "landing"),
    "AUDIT_LOG": str(TMP / "audit.jsonl"),
    "MAX_ROWS": "100",
    "LLM_CLIPBOARD": "0",                              # never touch the real clipboard
    "LLM_CACHE_FILE": str(TMP / "llm_cache" / "manual.json"),
    "CLAUDE_CLI_BIN": "claude-not-called-in-tests",    # a real `claude` is never run
})
for var in ("GOOGLE_API_KEY", "MISTRAL_API_KEY", "GOOGLE_APPLICATION_CREDENTIALS", "ANTHROPIC_API_KEY",
            "OPENAI_API_KEY", "OPENAI_BASE_URL", "OPENAI_MODEL", "OLLAMA_HOST", "LLM_BACKEND",
            "GOOGLE_GENAI_USE_VERTEXAI", "MISTRAL_SERVER_URL", "ANTHROPIC_BASE_URL", "ANTHROPIC_MODEL",
            "ANTHROPIC_VERSION", "GEMINI_MODEL", "MISTRAL_MODEL", "OLLAMA_MODEL", "CLAUDE_CLI_MODEL",
            "CLAUDE_CLI_TIMEOUT", "LLM_TIMEOUT", "LLM_CACHE"):
    os.environ.pop(var, None)  # make sure no test can reach a real service

subprocess.run([sys.executable, "-I", str(KIT / "data" / "make_offline_db.py")], check=True,
               env=os.environ.copy(), capture_output=True)
sys.path.insert(0, str(KIT / "multi_agent"))


import pytest  # noqa: E402


@pytest.fixture(autouse=True)
def _no_real_llm_call(monkeypatch):
    """Safety net: an LLM backend that forgets to use a fake fails loudly instead of calling out."""
    import agentlab.llm as llm

    def refuse(*a, **k):
        raise AssertionError("a test tried a real HTTP call to an LLM: use the fake_http fixture")
    monkeypatch.setattr(llm, "_http_post", refuse)
