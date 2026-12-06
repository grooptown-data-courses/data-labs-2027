"""A scripted stand-in for Gemini, to run real ADK agents with NO model and NO key.

It is NOT an LLM: it replays a fixed list of steps ("call this tool with these
arguments", "say this text"). The ADK runtime around it is the real one, so
the tools, the callbacks, the routing and the human-confirmation pause are
really executed. Used by the tests and by demo_offline_agents.py.
"""
from __future__ import annotations

from typing import Any, AsyncGenerator

from google.adk.models import BaseLlm, LlmCapabilities, LlmRequest, LlmResponse
from google.genai import types
from pydantic import Field


def call(name: str, **args: Any) -> tuple:
    return ("call", name, args)


def say(text: str) -> tuple:
    return ("text", text)


class ScriptedLlm(BaseLlm):
    model: str = "scripted-no-llm"
    steps: list[tuple] = Field(default_factory=list)
    requests: list[Any] = Field(default_factory=list)

    @property
    def capabilities(self) -> LlmCapabilities:
        return LlmCapabilities(output_schema_and_tools=False)

    async def generate_content_async(self, llm_request: LlmRequest, stream: bool = False
                                     ) -> AsyncGenerator[LlmResponse, None]:
        self.requests.append(llm_request)
        if not self.steps:
            raise RuntimeError("ScriptedLlm: the script is exhausted (unexpected extra model call).")
        kind, *rest = self.steps.pop(0)
        if kind == "text":
            part = types.Part.from_text(text=rest[0])
        else:
            name, args = rest
            part = types.Part(function_call=types.FunctionCall(name=name, args=args))
        yield LlmResponse(content=types.Content(role="model", parts=[part]), turn_complete=True)

    def last_tool_results(self) -> list[dict]:
        """Function responses the model saw in its last request (what tools returned)."""
        out = []
        if self.requests:
            for content in self.requests[-1].contents or []:
                for p in content.parts or []:
                    if p.function_response is not None:
                        out.append({"name": p.function_response.name,
                                    "response": p.function_response.response})
        return out
