"""Plug your own LLM: for this lab an LLM is any function prompt -> text.

Pick one with `--llm <name>` or `LLM_BACKEND=<name>` in .env (default: manual).

  manual             FREE, no account in the kit: the kit prints the prompt (and copies it
                     to the clipboard), you paste it into any chat (Le Chat, Claude.ai,
                     Gemini, ChatGPT...) and paste the answer back. Answers are cached, so
                     the same prompt is never asked twice.
  claude-cli         your Claude Code CLI in headless mode (`claude -p`): uses YOUR Claude
                     plan's quota, no API key.
  anthropic          Anthropic API key (ANTHROPIC_API_KEY).
  gemini             Google AI Studio key (GOOGLE_API_KEY), or Vertex AI with your login.
  mistral            Mistral API key (MISTRAL_API_KEY).
  openai-compatible  any /chat/completions gateway: OPENAI_BASE_URL + OPENAI_API_KEY + OPENAI_MODEL
                     (GitHub Models, OpenRouter, a school gateway, a local server...).
  ollama             a local model on your laptop (free, no account).
  litellm            any LiteLLM model string (optional package, kept from 2026).
  canned             NO model at all: hand-written answers, for the offline demo and the tests.

All HTTP backends use the standard library only (urllib): no SDK to install. Every
failure raises LlmError with the exact fix; `python check_llm.py` tests one backend.
"""
from __future__ import annotations

import hashlib
import json
import os
import shutil
import subprocess
import sys
import tempfile
import time
import urllib.error
import urllib.request
from pathlib import Path
from typing import Callable, TextIO

Llm = Callable[[str], str]

BACKENDS = ["manual", "claude-cli", "anthropic", "gemini", "mistral", "openai-compatible",
            "ollama", "litellm", "canned"]
DEFAULT_BACKEND = "manual"

# Default models (override in .env). Checked on the public model pages, see LLM-CHOICE.md.
DEFAULTS = {
    "ANTHROPIC_MODEL": "claude-haiku-5-5",
    "GEMINI_MODEL": "gemini-3.8-flash",        # free tier on AI Studio, also GA on Vertex (pages seen 2026-12-01)
    "MISTRAL_MODEL": "mistral-small-latest",
    "OLLAMA_MODEL": "ministral-3:3b",
}


class LlmError(RuntimeError):
    """A backend failed. `fix` says exactly what to do (shown by check_llm.py and the scripts)."""

    def __init__(self, message: str, fix: str = ""):
        super().__init__(message + (f"\n  Fix: {fix}" if fix else ""))
        self.message, self.fix = message, fix


def default_backend() -> str:
    return (os.environ.get("LLM_BACKEND") or DEFAULT_BACKEND).strip().lower()


def _env(name: str, default: str | None = None) -> str | None:
    value = os.environ.get(name, "").strip()
    return value or default or DEFAULTS.get(name)


def _need(name: str, backend: str, where: str) -> str:
    value = _env(name)
    if not value or value.startswith("[REDACTED") or value.startswith("your-"):
        raise LlmError(f"--llm {backend} needs {name}, which is not set.",
                       f"put {name}=... in .env ({where}), or use --llm manual (free, no key)")
    return value


def _timeout() -> float:
    return float(os.environ.get("LLM_TIMEOUT", "120"))


# --------------------------------------------------------------------------- HTTP layer
def _urllib_post(url: str, headers: dict[str, str], body: dict, timeout: float) -> dict:
    """POST JSON, return JSON. The ONLY network call of the HTTP backends."""
    req = urllib.request.Request(url, data=json.dumps(body).encode(), method="POST",
                                 headers={"Content-Type": "application/json", **headers})
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        return json.loads(resp.read().decode("utf-8"))


_http_post = _urllib_post  # the tests replace this name with a fake (no network in tests)


HTTP_FIXES = {
    400: "the request was refused: check the model name in .env",
    401: "the key was refused: copy it again into .env (no quotes, no spaces)",
    402: "no credit on this account (Mistral's free plan has no API access): use --llm manual",
    403: "the key has no access to this model or region: check the model name / your plan",
    404: "unknown model or URL: check the model name (and the base URL) in .env",
    429: "rate limit or free quota reached: wait a minute, or switch to --llm manual",
}


def _post(backend: str, url: str, headers: dict[str, str], body: dict) -> dict:
    try:
        return _http_post(url, headers, body, _timeout())
    except urllib.error.HTTPError as e:
        detail = ""
        try:
            detail = e.read().decode("utf-8", "replace")[:300]
        except Exception:
            pass
        raise LlmError(f"{backend}: HTTP {e.code} from {url.split('?')[0]} {detail}".strip(),
                       HTTP_FIXES.get(e.code, "read the message above")) from None
    except urllib.error.URLError as e:
        raise LlmError(f"{backend}: cannot reach {url.split('?')[0]} ({e.reason})",
                       "check your network (or that the local server runs)") from None
    except TimeoutError:
        raise LlmError(f"{backend}: no answer within {_timeout():.0f} s",
                       "retry, or raise LLM_TIMEOUT in .env") from None


def _openai_chat(backend: str, base_url: str, key: str | None, model: str) -> Llm:
    """Any OpenAI-style POST {base}/chat/completions (Mistral, GitHub Models, OpenRouter...)."""
    url = base_url.rstrip("/") + "/chat/completions"
    headers = {"Authorization": f"Bearer {key}"} if key else {}

    def call(prompt: str) -> str:
        data = _post(backend, url, headers, {"model": model, "temperature": 0,
                                             "messages": [{"role": "user", "content": prompt}]})
        try:
            return data["choices"][0]["message"]["content"] or ""
        except (KeyError, IndexError, TypeError):
            raise LlmError(f"{backend}: unexpected answer {str(data)[:200]}") from None

    call.label = f"{backend}:{model}"
    return call


# --------------------------------------------------------------------------- backends
def anthropic_llm(model: str | None = None) -> Llm:
    key = _need("ANTHROPIC_API_KEY", "anthropic", "console.anthropic.com; a Claude.ai plan is NOT an API key")
    model = model or _env("ANTHROPIC_MODEL")
    url = (_env("ANTHROPIC_BASE_URL", "https://api.anthropic.com")).rstrip("/") + "/v1/messages"

    def call(prompt: str) -> str:
        # header value from the cURL example of platform.claude.com/docs/en/get-started (2026-12-01)
        data = _post("anthropic", url, {"x-api-key": key,
                                        "anthropic-version": _env("ANTHROPIC_VERSION", "2026-10-21")},
                     {"model": model, "max_tokens": 1024,
                      "messages": [{"role": "user", "content": prompt}]})
        return "".join(b.get("text", "") for b in data.get("content", []) if b.get("type") == "text")

    call.label = f"anthropic:{model}"
    return call


def gemini_llm(model: str | None = None) -> Llm:
    """GOOGLE_API_KEY set -> AI Studio REST call (stdlib). Else GOOGLE_GENAI_USE_VERTEXAI=TRUE ->
    Vertex AI via google-genai with your gcloud login (teacher's project). A personal key wins."""
    model = model or _env("GEMINI_MODEL")
    if not _env("GOOGLE_API_KEY") and os.environ.get("GOOGLE_GENAI_USE_VERTEXAI", "").upper() in ("TRUE", "1"):
        from google import genai  # installed with google-adk; reads GOOGLE_CLOUD_PROJECT / _LOCATION
        client = genai.Client()

        def vertex(prompt: str) -> str:
            return client.models.generate_content(model=model, contents=prompt).text or ""

        vertex.label = f"gemini-vertex:{model}"
        return vertex
    key = _need("GOOGLE_API_KEY", "gemini", "free key from aistudio.google.com")
    url = f"https://generativelanguage.googleapis.com/v1beta/models/{model}:generateContent"

    def call(prompt: str) -> str:
        data = _post("gemini", url, {"x-goog-api-key": key},
                     {"contents": [{"parts": [{"text": prompt}]}],
                      "generationConfig": {"temperature": 0}})
        try:
            parts = data["candidates"][0]["content"]["parts"]
        except (KeyError, IndexError, TypeError):
            raise LlmError(f"gemini: no text in the answer {str(data)[:200]}",
                           "the prompt may have been blocked; try another question") from None
        return "".join(p.get("text", "") for p in parts)

    call.label = f"gemini:{model}"
    return call


def mistral_llm(model: str | None = None) -> Llm:
    key = _need("MISTRAL_API_KEY", "mistral", "console.mistral.ai > API keys (needs pay-as-you-go credits)")
    # MISTRAL_SERVER_URL=https://api.eu.mistral.ai keeps processing in the EU (+10 %).
    base = (_env("MISTRAL_SERVER_URL", "https://api.mistral.ai")).rstrip("/") + "/v1"
    return _openai_chat("mistral", base, key, model or _env("MISTRAL_MODEL"))


def openai_compatible_llm(model: str | None = None) -> Llm:
    base = _need("OPENAI_BASE_URL", "openai-compatible", "the gateway's base URL, ending before /chat/completions")
    model = model or _need("OPENAI_MODEL", "openai-compatible", "a model id the gateway lists")
    return _openai_chat("openai-compatible", base, _env("OPENAI_API_KEY"), model)


def ollama_llm(model: str | None = None) -> Llm:
    host = (_env("OLLAMA_HOST", "http://localhost:11434")).rstrip("/")
    if not host.startswith("http"):
        host = "http://" + host
    model = model or _env("OLLAMA_MODEL")

    def call(prompt: str) -> str:
        try:
            data = _post("ollama", host + "/api/chat", {},
                         {"model": model, "stream": False, "options": {"temperature": 0},
                          "messages": [{"role": "user", "content": prompt}]})
        except LlmError as e:
            if "HTTP 404" in e.message:
                raise LlmError(f"ollama: model '{model}' is not on this laptop",
                               f"ollama pull {model}") from None
            if "cannot reach" in e.message:
                raise LlmError(f"ollama: no server at {host}",
                               "install Ollama (ollama.com/download), start it (app or `ollama serve`), "
                               f"then `ollama pull {model}`") from None
            raise
        return (data.get("message") or {}).get("content", "")

    call.label = f"ollama:{model}"
    return call


def claude_cli_llm(model: str | None = None) -> Llm:
    """Claude Code in headless mode: `claude -p` with the prompt on stdin, JSON result.

    Uses YOUR Claude plan (Pro/Max/Team...) through your Claude Code login, no API key.
    Built-in tools are switched off (`--tools ""`), MCP servers too (`--strict-mcp-config` with
    no --mcp-config), and it runs in an empty temp folder: it only answers the prompt, it never
    reads or edits the kit. Flags checked on code.claude.com/docs/en/cli-reference and
    /headless (2026-12-01) and with `claude --help` (Claude Code 2.1.330).
    """
    exe = _env("CLAUDE_CLI_BIN", "claude")
    model = model or _env("CLAUDE_CLI_MODEL", "haiku")
    timeout = float(os.environ.get("CLAUDE_CLI_TIMEOUT", "180"))

    def call(prompt: str) -> str:
        cmd = [exe, "-p", "--output-format", "json", "--model", model,
               "--no-session-persistence", "--strict-mcp-config", "--tools", ""]
        try:
            with tempfile.TemporaryDirectory(prefix="agentlab-claude-") as cwd:
                # Without ANTHROPIC_API_KEY, Claude Code uses the student's plan login, not API billing
                # (support.claude.com "Using Claude Code with your Pro or Max plan", 2026-12-01).
                env = {k: v for k, v in os.environ.items() if k != "ANTHROPIC_API_KEY"}
                proc = subprocess.run(cmd, input=prompt, capture_output=True, text=True,
                                      timeout=timeout, cwd=cwd, env=env)
        except FileNotFoundError:
            raise LlmError(f"claude-cli: the command '{exe}' was not found",
                           "install Claude Code (code.claude.com/docs), run `claude` once "
                           "and log in with your Claude account, or use --llm manual") from None
        except subprocess.TimeoutExpired:
            raise LlmError(f"claude-cli: no answer within {timeout:.0f} s",
                           "retry, or raise CLAUDE_CLI_TIMEOUT in .env") from None
        out = (proc.stdout or "").strip()
        try:
            data = json.loads(out) if out else {}
        except json.JSONDecodeError:
            data = {}
        if proc.returncode != 0 or not data or data.get("is_error"):
            msg = (data.get("result") if data else "") or (proc.stderr or out or "no output").strip()
            low = msg.lower()
            fix = "read the message above, or use --llm manual"
            if any(w in low for w in ("log in", "login", "logged", "auth", "api key", "credential")):
                fix = "run `claude` once in a terminal and log in (/login) with your Claude account"
            elif any(w in low for w in ("limit", "quota", "usage")):
                fix = "your Claude plan's usage limit is reached: wait for the reset, or use --llm manual"
            elif "model" in low:
                fix = "set CLAUDE_CLI_MODEL in .env to an alias your plan offers (haiku, sonnet, opus)"
            raise LlmError(f"claude-cli failed (exit {proc.returncode}): {msg[:300]}", fix)
        return str(data.get("result", ""))

    call.label = f"claude-cli:{model}"
    return call


def litellm_llm(model: str | None = None) -> Llm:
    """Any model LiteLLM knows (needs `pip install -r requirements-litellm.txt`)."""
    import litellm

    model = model or _env("LITELLM_MODEL", "ollama_chat/ministral-3:8b")

    def call(prompt: str) -> str:
        resp = litellm.completion(model=model, temperature=0,
                                  messages=[{"role": "user", "content": prompt}])
        return resp.choices[0].message.content

    call.label = f"litellm:{model}"
    return call


# --------------------------------------------------------------------------- manual (copy-paste)
def _copy_to_clipboard(text: str) -> bool:
    """Best effort: pbcopy (macOS), wl-copy / xclip / xsel (Linux), clip (Windows)."""
    if os.environ.get("LLM_CLIPBOARD", "1") == "0":
        return False
    for cmd in (["pbcopy"], ["wl-copy"], ["xclip", "-selection", "clipboard"],
                ["xsel", "--clipboard", "--input"], ["clip"]):
        if shutil.which(cmd[0]):
            try:
                subprocess.run(cmd, input=text, text=True, timeout=5, check=True,
                               capture_output=True)
                return True
            except (OSError, subprocess.SubprocessError):
                continue
    return False


def read_pasted_answer(stream: TextIO) -> str:
    """Read lines until an EMPTY line (or end of input: Ctrl-D, Ctrl-Z + Enter on Windows).

    Blank lines before the answer are skipped, and blank lines INSIDE a ``` fenced block do
    not end it, so an answer copied from a chat with its code block works as it is.
    """
    lines: list[str] = []
    in_fence = False
    for raw in iter(stream.readline, ""):
        line = raw.rstrip("\r\n")
        if not line.strip() and not in_fence:
            if lines:
                break
            continue
        if line.strip().startswith("```"):
            in_fence = not in_fence
        lines.append(line)
    return "\n".join(lines).strip()


class ManualLlm:
    """You are the network: the kit prints the prompt, you paste the chat's answer back.

    Answers are cached in a JSON file keyed by the prompt's hash, so re-running a command
    never asks the same prompt twice (delete the file, or LLM_CACHE=0, to ask again).
    """

    def __init__(self, cache_path: str | Path | None = None, stdin: TextIO | None = None,
                 stdout: TextIO | None = None, clipboard: bool = True):
        self.cache_path = Path(cache_path) if cache_path else None
        self.stdin, self.stdout, self.clipboard = stdin, stdout, clipboard
        self.cache: dict[str, str] = {}
        if self.cache_path and self.cache_path.exists():
            self.cache = json.loads(self.cache_path.read_text(encoding="utf-8"))
        self.planned: int | None = None   # callers may say how many pastes to expect
        self.asked = 0
        self.reused = 0
        self.label = "manual (copy-paste)"

    @staticmethod
    def key(prompt: str) -> str:
        return hashlib.sha256(prompt.strip().encode("utf-8")).hexdigest()[:16]

    def _print(self, text: str = "") -> None:
        print(text, file=self.stdout or sys.stdout, flush=True)

    def __call__(self, prompt: str) -> str:
        k = self.key(prompt)
        if k in self.cache:
            self.reused += 1
            self._print(f"[manual LLM] same prompt as before: cached answer reused ({k}).")
            return self.cache[k]
        self.asked += 1
        of = f" of {self.planned}" if self.planned else ""
        copied = self.clipboard and _copy_to_clipboard(prompt)
        bar = "=" * 72
        self._print(f"\n{bar}\n[manual LLM] paste {self.asked}{of}: copy the prompt below into any chat "
                    "(Le Chat, Claude.ai, Gemini, ChatGPT...)"
                    + ("\n             (it is already in your clipboard)" if copied else ""))
        self._print(f"{'-' * 30} prompt {'-' * 34}\n{prompt.strip()}\n{'-' * 28} end of prompt {'-' * 29}")
        self._print("Paste the chat's answer here, then press Enter on an EMPTY line (or Ctrl-D):")
        answer = read_pasted_answer(self.stdin or sys.stdin)
        if not answer:
            raise LlmError("manual: no answer was pasted",
                           "paste the chat's answer, then an empty line (Ctrl-D alone ends the input)")
        self._print(f"[manual LLM] answer received ({len(answer)} characters).\n{bar}")
        self.cache[k] = answer
        if self.cache_path:
            self.cache_path.parent.mkdir(parents=True, exist_ok=True)
            self.cache_path.write_text(json.dumps(self.cache, indent=1, ensure_ascii=False),
                                       encoding="utf-8")
        return answer


def manual_cache_path() -> Path | None:
    if os.environ.get("LLM_CACHE", "1") == "0":
        return None
    root = Path(os.environ.get("KIT_ROOT", Path(__file__).resolve().parents[2]))
    return Path(os.environ.get("LLM_CACHE_FILE", root / ".llm_cache" / "manual.json"))


# --------------------------------------------------------------------------- canned (no model)
class CannedLlm:
    """Offline stand-in: maps a question (found in the prompt) to a fixed answer."""

    def __init__(self, answers: dict[str, str], default: str = "SELECT 'no canned answer' AS info"):
        self.answers = answers
        self.default = default
        self.prompts: list[str] = []  # kept for the tests and for teaching
        self.label = "canned (hand-written answers, NOT a model)"

    def __call__(self, prompt: str) -> str:
        self.prompts.append(prompt)
        # longest match first, so "sales per country in 2024" wins over "sales per country"
        for question in sorted(self.answers, key=len, reverse=True):
            if question.lower() in prompt.lower():
                return self.answers[question]
        return self.default


# --------------------------------------------------------------------------- factory
def get_llm(name: str | None = None, canned: dict[str, str] | None = None) -> Llm:
    """Build the backend `name` (None -> LLM_BACKEND in .env, else manual)."""
    name = (name or default_backend()).strip().lower()
    factories: dict[str, Callable[[], Llm]] = {
        "manual": lambda: ManualLlm(manual_cache_path()),
        "claude-cli": claude_cli_llm,
        "anthropic": anthropic_llm,
        "gemini": gemini_llm,
        "mistral": mistral_llm,
        "openai-compatible": openai_compatible_llm,
        "ollama": ollama_llm,
        "litellm": litellm_llm,
        "canned": lambda: CannedLlm(canned or {}),
    }
    if name not in factories:
        raise LlmError(f"Unknown LLM '{name}'", f"use one of: {' | '.join(BACKENDS)}")
    return factories[name]()


def label(llm: Llm) -> str:
    return getattr(llm, "label", getattr(llm, "__name__", "llm"))


def check(llm: Llm, prompt: str = "Reply with the single word OK.") -> tuple[str, float]:
    """Send one tiny prompt; return (answer, seconds). Raises LlmError with the fix."""
    t0 = time.perf_counter()
    answer = llm(prompt)
    return (answer or "").strip(), time.perf_counter() - t0
