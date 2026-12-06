"""Run a Kibana Dev Tools file (.es) from the command line, without Kibana.

    python tools/devtools.py solutions/01_analysis_mapping.es [--max-chars 3000] [--fail-on-error]

File format = what you type in Kibana > Dev Tools > Console:
  * a request line `METHOD path` (GET, PUT, POST, DELETE, HEAD), then an optional JSON body;
  * `kbn:/api/...` paths go to Kibana (as in the Console), the others to Elasticsearch;
  * Kibana's triple-quoted strings \"\"\"...\"\"\" are converted to JSON strings (Console behaviour);
  * lines starting with # or // are comments; a request line ending with `# expect 409` (or any
    status list such as `# expect 200,404`) documents an expected non-2xx status.
  * `_bulk` bodies are sent as NDJSON.
Credentials: student/labenv.py (compose/.env or ES_URL/ES_API_KEY...). Standard library only.
"""
from __future__ import annotations

import argparse
import json
import re
import sys
import urllib.error
import urllib.parse
import urllib.request
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "student"))
import labenv  # noqa: E402

REQ = re.compile(r"^(GET|PUT|POST|DELETE|HEAD)\s+(\S+)(.*)$")


def parse(text: str):
    text = re.sub(r'"""(.*?)"""', lambda m: json.dumps(m.group(1).strip()), text, flags=re.S)
    reqs, cur = [], None
    for line in text.splitlines():
        s = line.strip()
        m = REQ.match(s)
        if m:
            expect = None
            e = re.search(r"#\s*expect\s+([\d,\s]+)", m.group(3))
            if e:
                expect = {int(x) for x in re.findall(r"\d+", e.group(1))}
            cur = {"method": m.group(1), "path": m.group(2), "body": [], "expect": expect}
            reqs.append(cur)
        elif s.startswith("#") or s.startswith("//"):
            continue
        elif cur is not None:
            cur["body"].append(line)
    return reqs


def send(s: dict, req: dict, timeout: int = 600):
    path = req["path"]
    if path.startswith("kbn:"):
        base, path = s["kibana_url"], path[4:]
    else:
        base = s["es_url"]
    p = urllib.parse.urlsplit(path)
    url = base + "/" + p.path.lstrip("/") + ("?" + p.query if p.query else "")
    body = "\n".join(req["body"]).strip()
    is_bulk = p.path.rstrip("/").endswith("_bulk")
    if body and is_bulk:
        data = "\n".join(json.dumps(json.loads(l)) for l in body.splitlines() if l.strip()) + "\n"
    elif body:
        data = json.dumps(json.loads(body))
    else:
        data = None
    headers = {"Content-Type": "application/x-ndjson" if is_bulk else "application/json"}
    headers.update(labenv.auth_header(s))
    if req["path"].startswith("kbn:"):
        headers["kbn-xsrf"] = "true"
        headers["x-elastic-internal-origin"] = "kibana"
    r = urllib.request.Request(url, data=data.encode() if data else None, method=req["method"], headers=headers)
    try:
        with urllib.request.urlopen(r, timeout=timeout) as resp:
            return resp.status, resp.read().decode()
    except urllib.error.HTTPError as e:
        return e.code, e.read().decode()


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("file")
    ap.add_argument("--max-chars", type=int, default=4000, help="truncate each printed response (0 = no limit)")
    ap.add_argument("--fail-on-error", action="store_true", help="exit 1 if a status is unexpected")
    a = ap.parse_args()
    s = labenv.settings()
    bad = 0
    for req in parse(Path(a.file).read_text(encoding="utf-8")):
        status, out = send(s, req)
        ok = (status in req["expect"]) if req["expect"] else (200 <= status < 300)
        bad += not ok
        flag = "" if ok else "   <-- UNEXPECTED"
        print(f"\n### {req['method']} {req['path']} -> HTTP {status}{flag}")
        try:
            out = json.dumps(json.loads(out), indent=1, ensure_ascii=False)
        except Exception:
            pass
        if a.max_chars and len(out) > a.max_chars:
            out = out[: a.max_chars] + f"\n... [{len(out) - a.max_chars} more characters]"
        print(out)
    print(f"\n# {bad} unexpected status(es)")
    return 1 if (bad and a.fail_on_error) else 0


if __name__ == "__main__":
    sys.exit(main())
