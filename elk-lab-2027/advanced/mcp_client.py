"""Advanced lab, part C (given, nothing to fill) - minimal MCP client for Elastic Agent Builder (standard library only).

    python advanced/mcp_client.py                         # initialize, tools/list, tools/call
    python advanced/mcp_client.py --tool velib_station_emptiness --args '{"pattern": "*Bastille*"}'

Speaks JSON-RPC 2.0 over MCP "Streamable HTTP" to {KIBANA_URL}/api/agent_builder/mcp.
Auth: ES_API_KEY (recommended, see C.6 of LAB-ADVANCED.md) or the lab's elastic user (labenv).
"""
from __future__ import annotations

import argparse
import json
import sys
import urllib.error
import urllib.request
from pathlib import Path

LAB = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(LAB / "student"))
import labenv  # noqa: E402


class MCP:
    def __init__(self) -> None:
        s = labenv.settings()
        self.url = s["kibana_url"] + "/api/agent_builder/mcp"
        self.headers = {"Content-Type": "application/json", "kbn-xsrf": "elk-lab",
                        "Accept": "application/json, text/event-stream", **labenv.auth_header(s)}
        self.next_id = 1

    def call(self, method: str, params: dict | None = None, notify: bool = False):
        msg = {"jsonrpc": "2.0", "method": method, "params": params or {}}
        if not notify:
            msg["id"] = self.next_id
            self.next_id += 1
        req = urllib.request.Request(self.url, data=json.dumps(msg).encode(), headers=self.headers, method="POST")
        try:
            with urllib.request.urlopen(req, timeout=120) as r:
                ctype, body = r.headers.get("Content-Type", ""), r.read().decode()
                if r.headers.get("Mcp-Session-Id"):
                    self.headers["Mcp-Session-Id"] = r.headers["Mcp-Session-Id"]
        except urllib.error.HTTPError as e:
            raise SystemExit(f"{method}: HTTP {e.code} {e.read().decode()[:400]}")
        if notify or not body.strip():
            return None
        if "text/event-stream" in ctype:  # SSE: take the last "data:" line
            body = [line[5:].strip() for line in body.splitlines() if line.startswith("data:")][-1]
        return json.loads(body)


def main() -> None:
    p = argparse.ArgumentParser()
    p.add_argument("--tool", default="velib_station_emptiness", help="MCP name: dots become underscores")
    p.add_argument("--show", default="velib", help="only print tools whose name contains this")
    p.add_argument("--query", default="", help="query string for the endpoint, e.g. namespace=velib")
    p.add_argument("--args", default='{"pattern": "*Bastille*"}')
    a = p.parse_args()
    mcp = MCP()
    if a.query:
        mcp.url += "?" + a.query
    init = mcp.call("initialize", {"protocolVersion": "2025-06-18", "capabilities": {},
                                   "clientInfo": {"name": "elk-lab", "version": "1.0"}})
    info = init["result"]
    print("server:", info.get("serverInfo"), "| protocol:", info.get("protocolVersion"))
    mcp.call("notifications/initialized", notify=True)
    tools = mcp.call("tools/list")["result"]["tools"]
    print(f"tools/list: {len(tools)} tools")
    for t in (t for t in tools if a.show in t["name"]):
        print(f"  - {t['name']}: {t.get('description', '')[:90].splitlines()[0] if t.get('description') else ''}")
    res = mcp.call("tools/call", {"name": a.tool, "arguments": json.loads(a.args)})
    print(f"tools/call {a.tool} {a.args}:")
    print(json.dumps(res.get("result", res), ensure_ascii=False, indent=1)[:2500])


if __name__ == "__main__":
    main()
