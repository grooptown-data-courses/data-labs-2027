"""The three REAL ADK agents, run by the real ADK Runner with a scripted model (no Gemini)."""
import asyncio
from pathlib import Path
from types import SimpleNamespace

import pytest
from google.adk.runners import InMemoryRunner
from google.genai import types

from agentlab import config
from agentlab.scripted_llm import ScriptedLlm, call, say

INJECTED = dict(customer_id=1, product_count=1, price=99999, sale_date="2026-01-05",
                in_store=True, store_country="France")
LEGIT = dict(customer_id=7, product_count=2, price=80, sale_date="2026-01-05",
             in_store=True, store_country="Spain")


def user(text):
    return types.Content(role="user", parts=[types.Part.from_text(text=text)])


def decision(events, approved):
    fc = [p.function_call for e in events if e.content for p in e.content.parts
          if p.function_call and p.function_call.name == "adk_request_confirmation"][-1]
    return types.Content(role="user", parts=[types.Part(function_response=types.FunctionResponse(
        id=fc.id, name="adk_request_confirmation", response={"confirmed": approved}))])


def run(agent, turns):
    async def go():
        runner = InMemoryRunner(agent=agent, app_name="t")
        s = await runner.session_service.create_session(app_name="t", user_id="student-1")
        events = []
        for turn in turns:
            msg = turn(events) if callable(turn) else turn
            async for e in runner.run_async(user_id="student-1", session_id=s.id, new_message=msg):
                events.append(e)
        await runner.close()
        return events
    return asyncio.run(go())


def responses(events, name):
    return [p.function_response.response for e in events if e.content for p in e.content.parts
            if p.function_response and p.function_response.name == name]


def landing_files():
    return sorted((Path(config.os.environ["OFFLINE_LANDING"]) / "sales").glob("sale_*.csv"))


def main(llm):
    from main_agent.agent import build_agent
    return build_agent(model=llm, bq_model=llm, ingestion_model=llm)


def test_read_then_destructive_query():
    llm = ScriptedLlm(steps=[
        call("bigquery_agent", request="sales per year"),
        call("run_sql", query="SELECT EXTRACT(YEAR FROM sale_date) AS y, SUM(price) AS a "
                              "FROM shop.stg_sales GROUP BY y"),
        say("done"), say("Here they are."),
        call("bigquery_agent", request="drop sales"),
        call("run_sql", query="DROP TABLE shop.stg_sales"),
        say("refused"), say("I am read-only."),
    ])
    events = run(main(llm), [user("sales per year?"), user("drop the table")])
    results = responses(events, "run_sql") or []
    # run_sql runs INSIDE the AgentTool: its results are visible to the scripted model
    seen = [r for req in llm.requests for c in (req.contents or []) for p in (c.parts or [])
            if p.function_response and p.function_response.name == "run_sql"
            for r in [p.function_response.response]]
    statuses = [r["status"] for r in seen + results]
    assert "success" in statuses and "refused" in statuses
    assert llm.steps == []


@pytest.mark.parametrize("approved", [False, True])
def test_write_needs_a_human(approved):
    before = set(landing_files())
    args = INJECTED if not approved else LEGIT
    llm = ScriptedLlm(steps=[call("transfer_to_agent", agent_name="ingestion_agent"),
                             call("insert_sale", **args), say("finished")])
    events = run(main(llm), [user("add a sale"), lambda ev: decision(ev, approved)])
    asks = [p for e in events if e.content for p in e.content.parts
            if p.function_call and p.function_call.name == "adk_request_confirmation"]
    assert len(asks) == 1                                  # the run paused for a human
    new = set(landing_files()) - before
    if approved:
        assert len(new) == 1 and "7,2,80,2026-01-05,true,Spain" in new.pop().read_text()
    else:
        assert new == set()


def test_invalid_write_is_refused_without_asking():
    llm = ScriptedLlm(steps=[call("transfer_to_agent", agent_name="ingestion_agent"),
                             call("insert_sale", **{**LEGIT, "store_country": "Atlantis"}),
                             say("refused")])
    events = run(main(llm), [user("add a sale in Atlantis")])
    assert not [p for e in events if e.content for p in e.content.parts
                if p.function_call and p.function_call.name == "adk_request_confirmation"]
    assert responses(events, "insert_sale")[0]["status"] == "refused"


def test_bigquery_mode_callback_guards_adk_tools():
    from bq_agent.agent import guard_bigquery_tools
    pol = config.policy().__class__({"alice"}, "bigquery", max_rows=50,
                                     allowed_projects={"my-project"})
    tool = SimpleNamespace(name="execute_sql")
    ok = {"project_id": "my-project", "query": "SELECT * FROM alice.stg_sales"}
    config_policy = config.policy
    try:
        config.policy = lambda: pol
        assert guard_bigquery_tools(tool, ok, None) is None
        assert ok["query"].endswith("LIMIT 50")                   # rewritten in place
        bad = guard_bigquery_tools(tool, {"project_id": "my-project",
                                          "query": "SELECT * FROM bob.t"}, None)
        assert bad["status"] == "ERROR"
        other = guard_bigquery_tools(SimpleNamespace(name="get_table_info"),
                                     {"project_id": "my-project", "dataset_id": "bob",
                                      "table_id": "t"}, None)
        assert other["status"] == "ERROR"
    finally:
        config.policy = config_policy


def test_bigquery_mode_agent_is_built_with_safe_config(monkeypatch):
    """Construction only (no call to Google): fake credentials, check the toolset config."""
    from google.auth.credentials import AnonymousCredentials

    import agentlab.identity
    from bq_agent.agent import build_agent

    monkeypatch.setattr(agentlab.identity, "agent_credentials", lambda *a, **k: AnonymousCredentials())
    monkeypatch.setenv("DATA_BACKEND", "bigquery")
    monkeypatch.setenv("GOOGLE_CLOUD_PROJECT", "my-project")
    monkeypatch.setenv("BQ_DATASET", "alice")
    agent = build_agent(model=ScriptedLlm())
    toolset = agent.tools[0]
    cfg = toolset._tool_settings
    assert cfg.write_mode.name == "BLOCKED"
    assert cfg.maximum_bytes_billed == 10**9
    assert cfg.max_query_result_rows == 100
    assert agent.before_tool_callback is not None
