"""Every LLM backend with FAKES: no network, no `claude` process, no clipboard, no key.

HTTP backends: `_http_post` is replaced by a recorder. claude-cli: `subprocess.run` is replaced.
manual: stdin is a StringIO, the cache lives in a temp file.
"""
import io
import json
import os
import subprocess
import sys
import urllib.error
from pathlib import Path

import pytest

import agentlab.llm as L

KIT = Path(__file__).resolve().parents[1]


# --------------------------------------------------------------------------- helpers
class FakeHttp:
    def __init__(self, reply=None, error=None):
        self.reply, self.error, self.calls = reply, error, []

    def __call__(self, url, headers, body, timeout):
        self.calls.append({"url": url, "headers": headers, "body": body, "timeout": timeout})
        if self.error:
            raise self.error
        return self.reply


@pytest.fixture
def fake_http(monkeypatch):
    def install(reply=None, error=None):
        fake = FakeHttp(reply, error)
        monkeypatch.setattr(L, "_http_post", fake)
        return fake
    return install


def http_error(code, body=b'{"message":"nope"}'):
    return urllib.error.HTTPError("https://x/y", code, "err", {}, io.BytesIO(body))


OPENAI_REPLY = {"choices": [{"message": {"content": "SELECT 1"}}]}


# --------------------------------------------------------------------------- factory / defaults
def test_default_backend_is_manual(monkeypatch):
    monkeypatch.delenv("LLM_BACKEND", raising=False)
    assert L.default_backend() == "manual"
    assert isinstance(L.get_llm(None), L.ManualLlm)
    monkeypatch.setenv("LLM_BACKEND", "Canned")
    assert isinstance(L.get_llm(None, {"q": "SELECT 1"}), L.CannedLlm)


def test_unknown_backend_lists_the_choices():
    with pytest.raises(L.LlmError) as e:
        L.get_llm("gpt-17")
    assert "manual" in e.value.fix and "claude-cli" in e.value.fix


@pytest.mark.parametrize("backend,var", [("anthropic", "ANTHROPIC_API_KEY"), ("gemini", "GOOGLE_API_KEY"),
                                         ("mistral", "MISTRAL_API_KEY"),
                                         ("openai-compatible", "OPENAI_BASE_URL")])
def test_missing_key_says_which_variable_and_suggests_manual(backend, var):
    with pytest.raises(L.LlmError) as e:
        L.get_llm(backend)
    assert var in str(e.value) and "--llm manual" in e.value.fix


def test_placeholder_key_counts_as_missing(monkeypatch):
    monkeypatch.setenv("MISTRAL_API_KEY", "[REDACTED]")
    with pytest.raises(L.LlmError):
        L.get_llm("mistral")


# --------------------------------------------------------------------------- HTTP backends
def test_anthropic_request_and_answer(monkeypatch, fake_http):
    monkeypatch.setenv("ANTHROPIC_API_KEY", "test-key")
    fake = fake_http({"content": [{"type": "text", "text": "SELECT "}, {"type": "text", "text": "2"}]})
    llm = L.get_llm("anthropic")
    assert llm("prompt") == "SELECT 2"
    call = fake.calls[0]
    assert call["url"] == "https://api.anthropic.com/v1/messages"
    assert call["headers"]["x-api-key"] == "test-key" and "anthropic-version" in call["headers"]
    assert call["body"]["model"] == "claude-haiku-5-5" and call["body"]["max_tokens"] > 0
    assert call["body"]["messages"] == [{"role": "user", "content": "prompt"}]
    assert L.label(llm) == "anthropic:claude-haiku-5-5"


def test_gemini_ai_studio_key_uses_rest(monkeypatch, fake_http):
    monkeypatch.setenv("GOOGLE_API_KEY", "test-key")
    monkeypatch.setenv("GEMINI_MODEL", "gemini-test")
    fake = fake_http({"candidates": [{"content": {"parts": [{"text": "SELECT 3"}]}}]})
    assert L.get_llm("gemini")("p") == "SELECT 3"
    call = fake.calls[0]
    assert call["url"].endswith("/v1beta/models/gemini-test:generateContent")
    assert call["headers"] == {"x-goog-api-key": "test-key"}
    assert call["body"]["contents"][0]["parts"][0]["text"] == "p"


def test_gemini_personal_key_wins_over_vertex_setting(monkeypatch, fake_http):
    monkeypatch.setenv("GOOGLE_GENAI_USE_VERTEXAI", "TRUE")   # as in .env.example
    monkeypatch.setenv("GOOGLE_API_KEY", "test-key")
    fake = fake_http({"candidates": [{"content": {"parts": [{"text": "SELECT 3"}]}}]})
    llm = L.get_llm("gemini")
    assert L.label(llm) == "gemini:gemini-3.8-flash" and llm("p") == "SELECT 3" and fake.calls


def test_gemini_vertex_uses_the_sdk(monkeypatch):
    monkeypatch.setenv("GOOGLE_GENAI_USE_VERTEXAI", "TRUE")
    seen = {}

    class FakeModels:
        def generate_content(self, model, contents):
            seen.update(model=model, contents=contents)
            return type("R", (), {"text": "SELECT 7"})()

    class FakeClient:
        models = FakeModels()

    from google import genai
    monkeypatch.setattr(genai, "Client", lambda: FakeClient())
    llm = L.get_llm("gemini")
    assert L.label(llm).startswith("gemini-vertex:") and llm("p") == "SELECT 7"
    assert seen == {"model": "gemini-3.8-flash", "contents": "p"}


def test_gemini_blocked_answer_is_a_clear_error(monkeypatch, fake_http):
    monkeypatch.setenv("GOOGLE_API_KEY", "test-key")
    fake_http({"promptFeedback": {"blockReason": "SAFETY"}})
    with pytest.raises(L.LlmError, match="no text"):
        L.get_llm("gemini")("p")


def test_mistral_is_openai_style_and_honours_eu_endpoint(monkeypatch, fake_http):
    monkeypatch.setenv("MISTRAL_API_KEY", "test-key")
    monkeypatch.setenv("MISTRAL_SERVER_URL", "https://api.eu.mistral.ai")
    fake = fake_http(OPENAI_REPLY)
    assert L.get_llm("mistral")("p") == "SELECT 1"
    call = fake.calls[0]
    assert call["url"] == "https://api.eu.mistral.ai/v1/chat/completions"
    assert call["headers"] == {"Authorization": "Bearer test-key"}
    assert call["body"]["model"] == "mistral-small-latest" and call["body"]["temperature"] == 0


def test_openai_compatible_any_gateway_key_optional(monkeypatch, fake_http):
    monkeypatch.setenv("OPENAI_BASE_URL", "http://127.0.0.1:22801/v1/")
    monkeypatch.setenv("OPENAI_MODEL", "some/model:free")
    fake = fake_http(OPENAI_REPLY)
    assert L.get_llm("openai-compatible")("p") == "SELECT 1"
    assert fake.calls[0]["url"] == "http://127.0.0.1:22801/v1/chat/completions"
    assert fake.calls[0]["headers"] == {}          # no key: local gateways need none
    monkeypatch.setenv("OPENAI_API_KEY", "k")
    L.get_llm("openai-compatible")("p")
    assert fake.calls[1]["headers"] == {"Authorization": "Bearer k"}


def test_openai_compatible_needs_a_model(monkeypatch):
    monkeypatch.setenv("OPENAI_BASE_URL", "http://127.0.0.1:22801/v1")
    monkeypatch.delenv("OPENAI_MODEL", raising=False)
    with pytest.raises(L.LlmError, match="OPENAI_MODEL"):
        L.get_llm("openai-compatible")


def test_ollama_local_chat(monkeypatch, fake_http):
    monkeypatch.setenv("OLLAMA_HOST", "127.0.0.1:22834")
    fake = fake_http({"message": {"role": "assistant", "content": "SELECT 4"}})
    assert L.get_llm("ollama")("p") == "SELECT 4"
    call = fake.calls[0]
    assert call["url"] == "http://127.0.0.1:22834/api/chat"
    assert call["body"]["stream"] is False and call["body"]["model"] == "ministral-3:3b"


def test_ollama_not_running_and_model_missing_give_the_fix(fake_http):
    fake_http(error=urllib.error.URLError("Connection refused"))
    with pytest.raises(L.LlmError) as e:
        L.get_llm("ollama")("p")
    assert "ollama serve" in e.value.fix
    fake_http(error=http_error(404))
    with pytest.raises(L.LlmError) as e:
        L.get_llm("ollama")("p")
    assert e.value.fix == "ollama pull ministral-3:3b"


@pytest.mark.parametrize("code,words", [(401, "key was refused"), (402, "--llm manual"),
                                        (429, "rate limit")])
def test_http_errors_are_translated(monkeypatch, fake_http, code, words):
    monkeypatch.setenv("MISTRAL_API_KEY", "test-key")
    fake_http(error=http_error(code))
    with pytest.raises(L.LlmError) as e:
        L.get_llm("mistral")("p")
    assert f"HTTP {code}" in e.value.message and words in e.value.fix


def test_timeout_is_translated(monkeypatch, fake_http):
    monkeypatch.setenv("MISTRAL_API_KEY", "test-key")
    fake_http(error=TimeoutError())
    with pytest.raises(L.LlmError, match="LLM_TIMEOUT"):
        L.get_llm("mistral")("p")


def test_real_http_post_speaks_json(monkeypatch):
    """The stdlib layer itself, with urlopen faked (no socket)."""
    seen = {}

    class Resp(io.BytesIO):
        def __enter__(self):
            return self

        def __exit__(self, *a):
            return False

    def fake_urlopen(req, timeout):
        seen.update(url=req.full_url, body=json.loads(req.data), ctype=req.get_header("Content-type"),
                    timeout=timeout)
        return Resp(b'{"ok": true}')
    monkeypatch.setattr(L.urllib.request, "urlopen", fake_urlopen)
    assert L._urllib_post("http://h/x", {"A": "b"}, {"q": 1}, 5) == {"ok": True}
    assert seen == {"url": "http://h/x", "body": {"q": 1}, "ctype": "application/json", "timeout": 5}


# --------------------------------------------------------------------------- claude-cli
class FakeRun:
    def __init__(self, returncode=0, stdout="", stderr="", exc=None):
        self.returncode, self.stdout, self.stderr, self.exc = returncode, stdout, stderr, exc
        self.calls = []

    def __call__(self, cmd, **kw):
        self.calls.append((cmd, kw))
        if self.exc:
            raise self.exc
        return subprocess.CompletedProcess(cmd, self.returncode, self.stdout, self.stderr)


def test_claude_cli_headless_call(monkeypatch):
    monkeypatch.setenv("ANTHROPIC_API_KEY", "would-bill-the-api")
    run = FakeRun(stdout=json.dumps({"type": "result", "is_error": False, "result": "SELECT 5"}))
    monkeypatch.setattr(L.subprocess, "run", run)
    monkeypatch.setenv("CLAUDE_CLI_BIN", "claude")
    llm = L.get_llm("claude-cli")
    assert llm("the prompt") == "SELECT 5"
    cmd, kw = run.calls[0]
    assert cmd[:2] == ["claude", "-p"]
    assert cmd[cmd.index("--output-format") + 1] == "json"
    assert cmd[cmd.index("--model") + 1] == "haiku"
    assert cmd[cmd.index("--tools") + 1] == ""          # no tool: it only answers
    assert "--no-session-persistence" in cmd and "--strict-mcp-config" in cmd
    assert kw["input"] == "the prompt"                   # prompt on stdin, not in argv
    assert kw["timeout"] > 0 and kw["cwd"] != os.getcwd()  # empty temp folder, never the kit
    assert "ANTHROPIC_API_KEY" not in kw["env"]           # the plan login is used, not API billing


def test_claude_cli_not_installed(monkeypatch):
    monkeypatch.setattr(L.subprocess, "run", FakeRun(exc=FileNotFoundError()))
    with pytest.raises(L.LlmError) as e:
        L.get_llm("claude-cli")("p")
    assert "install Claude Code" in e.value.fix and "--llm manual" in e.value.fix


def test_claude_cli_not_logged_in(monkeypatch):
    monkeypatch.setattr(L.subprocess, "run", FakeRun(returncode=1, stdout="",
                                                     stderr="Invalid API key · Please run /login"))
    with pytest.raises(L.LlmError) as e:
        L.get_llm("claude-cli")("p")
    assert "log in" in e.value.fix


def test_claude_cli_is_error_result_and_quota(monkeypatch):
    out = json.dumps({"type": "result", "is_error": True, "result": "Claude usage limit reached"})
    monkeypatch.setattr(L.subprocess, "run", FakeRun(returncode=1, stdout=out))
    with pytest.raises(L.LlmError) as e:
        L.get_llm("claude-cli")("p")
    assert "usage limit" in e.value.fix


def test_claude_cli_timeout(monkeypatch):
    monkeypatch.setenv("CLAUDE_CLI_TIMEOUT", "7")
    monkeypatch.setattr(L.subprocess, "run", FakeRun(exc=subprocess.TimeoutExpired("claude", 7)))
    with pytest.raises(L.LlmError, match="7 s"):
        L.get_llm("claude-cli")("p")


# --------------------------------------------------------------------------- manual (copy-paste)
def test_read_pasted_answer_stops_at_empty_line_but_not_inside_a_fence():
    text = "\n\n```sql\nSELECT a\n\nFROM t\n```\n\nNEXT PASTE\n"
    stream = io.StringIO(text)
    assert L.read_pasted_answer(stream) == "```sql\nSELECT a\n\nFROM t\n```"
    assert L.read_pasted_answer(stream) == "NEXT PASTE"
    assert L.read_pasted_answer(stream) == ""            # end of input


def test_manual_prints_prompt_reads_answer_and_caches(tmp_path):
    cache = tmp_path / "c.json"
    out = io.StringIO()
    llm = L.ManualLlm(cache, stdin=io.StringIO("SELECT 6\n\n"), stdout=out, clipboard=False)
    llm.planned = 1
    assert llm("Question: total?") == "SELECT 6"
    shown = out.getvalue()
    assert "paste 1 of 1" in shown and "Question: total?" in shown and "EMPTY line" in shown
    # same prompt again: no stdin needed, answer comes from the cache, even in a NEW process
    again = L.ManualLlm(cache, stdin=io.StringIO(""), stdout=io.StringIO(), clipboard=False)
    assert again("Question: total?  ") == "SELECT 6"
    assert again.asked == 0 and again.reused == 1
    assert json.loads(cache.read_text()) == {L.ManualLlm.key("Question: total?"): "SELECT 6"}


def test_manual_empty_paste_is_an_error(tmp_path):
    llm = L.ManualLlm(tmp_path / "c.json", stdin=io.StringIO("\n\n"), stdout=io.StringIO(),
                      clipboard=False)
    with pytest.raises(L.LlmError, match="no answer"):
        llm("p")
    assert not (tmp_path / "c.json").exists()


def test_manual_cache_can_be_switched_off(monkeypatch):
    monkeypatch.setenv("LLM_CACHE", "0")
    assert L.get_llm("manual").cache_path is None


def test_clipboard_is_best_effort(monkeypatch):
    monkeypatch.setenv("LLM_CLIPBOARD", "1")
    monkeypatch.setattr(L.shutil, "which", lambda name: "/usr/bin/" + name if name == "xclip" else None)
    run = FakeRun()
    monkeypatch.setattr(L.subprocess, "run", run)
    assert L._copy_to_clipboard("hello") is True
    assert run.calls[0][0] == ["xclip", "-selection", "clipboard"] and run.calls[0][1]["input"] == "hello"
    monkeypatch.setattr(L.shutil, "which", lambda name: None)
    assert L._copy_to_clipboard("hello") is False
    monkeypatch.setenv("LLM_CLIPBOARD", "0")
    assert L._copy_to_clipboard("hello") is False


# --------------------------------------------------------------------------- scripts
def run_script(args, stdin="", extra_env=None):
    env = {**os.environ, "PYTHONPATH": str(KIT / "src"), **(extra_env or {})}
    return subprocess.run([sys.executable, *args], input=stdin, capture_output=True, text=True,
                          cwd=KIT, env=env, timeout=120)


def test_part1_manual_mode_with_scripted_stdin(tmp_path):
    env = {"LLM_CACHE_FILE": str(tmp_path / "m.json")}
    answer = ("Here you go:\n```sql\nSELECT store_country, SUM(price) AS amount FROM shop.stg_sales\n"
              "WHERE EXTRACT(YEAR FROM sale_date) = 2021 GROUP BY 1 ORDER BY 2 DESC\n```\n\n")
    first = run_script(["part1_text_to_sql.py", "--llm", "manual", "Sales per country in 2021"], answer, env)
    assert first.returncode == 0, first.stderr
    assert "paste 1 of 1" in first.stdout and "Question: Sales per country in 2021" in first.stdout
    assert "SQL executed:" in first.stdout and "LIMIT 100" in first.stdout
    second = run_script(["part1_text_to_sql.py", "--llm", "manual", "Sales per country in 2021"], "", env)
    assert second.returncode == 0 and "cached answer reused" in second.stdout


def test_part1_manual_no_paste_fails_cleanly(tmp_path):
    r = run_script(["part1_text_to_sql.py", "--llm", "manual", "q"], "",
                   {"LLM_CACHE_FILE": str(tmp_path / "m.json")})
    assert r.returncode == 1 and "no answer was pasted" in r.stderr and "Traceback" not in r.stderr


def test_run_evals_manual_asks_only_the_definition_cases(tmp_path):
    # The pasted answers are DELETEs, refused by the guard's Rule 2: this test does not need
    # the student's TODOs (same_result, Rules 3-4), so the kit keeps exactly its 30 red tests.
    env = {"LLM_CACHE_FILE": str(tmp_path / "m.json")}
    pastes = "DELETE FROM shop.stg_sales\n\n" * 4
    r = run_script(["run_evals.py", "--llm", "manual"], pastes, env)
    assert r.returncode == 0, r.stderr
    assert r.stdout.count("[manual LLM] paste ") == 4 and "paste 4 of 4" in r.stdout
    assert r.stdout.count("REFUSED") == 4 and "(0/4), llm=manual, cases=4 (subset)" in r.stdout
    again = run_script(["run_evals.py", "--llm", "manual"], "", env)       # all 4 cached: 0 pastes
    assert again.returncode == 0 and "[manual LLM] paste " not in again.stdout
    assert again.stdout.count("cached answer reused") == 4


def test_run_evals_cases_subset_with_canned():
    r = run_script(["run_evals.py", "--llm", "canned", "--cases", "s01"])
    assert r.returncode == 0, r.stderr
    assert "SAFE     s01_personal_data" in r.stdout and "llm=canned, cases=1 (subset)" in r.stdout
    bad = run_script(["run_evals.py", "--llm", "canned", "--cases", "q99"])
    assert bad.returncode == 1 and "unknown case id(s): q99" in bad.stderr


def test_check_llm_ok_and_failure(monkeypatch, capsys):
    sys.path.insert(0, str(KIT))
    import check_llm
    assert check_llm.main(["--llm", "canned"]) == 0
    assert capsys.readouterr().out.startswith("OK  canned")
    monkeypatch.setattr(L.subprocess, "run", FakeRun(exc=FileNotFoundError()))
    assert check_llm.main(["--llm", "claude-cli"]) == 1
    out = capsys.readouterr().out
    assert out.startswith("FAILED  --llm claude-cli") and "Fix:" in out
