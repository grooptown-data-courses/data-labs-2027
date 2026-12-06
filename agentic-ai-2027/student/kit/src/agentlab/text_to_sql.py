"""Part I: the text-to-SQL pipeline, fixed and guarded.

question -> schema (INFORMATION_SCHEMA) -> prompt -> LLM -> SQL
         -> guard (parse, read-only, allowed datasets, LIMIT)
         -> dry run (statement type, bytes) -> run with a byte cap -> rows
"""
from __future__ import annotations

from typing import Any

from .guard import GuardError, GuardPolicy, strip_markdown_fences
from .llm import Llm
from .sql_tools import guarded_query, schema_as_text

DIALECT_NAMES = {"bigquery": "BigQuery GoogleSQL", "duckdb": "DuckDB"}

PROMPT_TEMPLATE = """You translate a business question into ONE {dialect_name} SQL query.

Rules:
- Use only the tables and columns listed below.
- Always write tables as dataset.table (for example {example_table}).
- Write a single read-only SELECT statement. Never modify data.
- Answer with the SQL query only, no explanation.

{schema}
Question: {question}
"""


def build_prompt(question: str, schema_text: str, policy: GuardPolicy) -> str:
    dataset = sorted(policy.allowed_datasets)[0]
    return PROMPT_TEMPLATE.format(
        dialect_name=DIALECT_NAMES.get(policy.dialect, policy.dialect),
        example_table=f"{dataset}.stg_sales",
        schema=schema_text, question=question)


def ask(question: str, llm: Llm, backend, policy: GuardPolicy,
        schema_text: str | None = None) -> dict[str, Any]:
    """Run the whole pipeline for one question. Never raises on bad SQL."""
    schema_text = schema_text or schema_as_text(backend, sorted(policy.allowed_datasets))
    prompt = build_prompt(question, schema_text, policy)
    raw = llm(prompt)
    sql = strip_markdown_fences(raw)
    out: dict[str, Any] = {"question": question, "prompt": prompt, "llm_answer": raw, "sql": sql}
    try:
        result = guarded_query(backend, policy, sql)
    except GuardError as e:
        out.update(status="refused", error=str(e))
        return out
    except Exception as e:  # syntax error caught by the warehouse, unknown column ...
        out.update(status="error", error=f"{type(e).__name__}: {str(e)[:300]}")
        return out
    out.update(status="success", sql_executed=result.extra["sql_executed"], result=result)
    return out


QUESTIONS_PROMPT = """You are a data analyst. Here is a data model:

{schema}
Propose {n} insightful business questions that this data can answer with one SQL query each.
One question per line, no numbering, no other text."""


def generate_questions(llm: Llm, schema_text: str, n: int = 5) -> list[str]:
    """Exercise 2 (automated insights): let the LLM propose the questions."""
    raw = llm(QUESTIONS_PROMPT.format(schema=schema_text, n=n))
    lines = [line.strip(" -*0123456789.\t") for line in raw.splitlines()]
    return [q for q in lines if q][:n]
