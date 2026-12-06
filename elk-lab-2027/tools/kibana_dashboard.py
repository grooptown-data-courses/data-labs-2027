"""Teacher tool: build, export and (re)import the Vélib' Kibana dashboard through the Kibana HTTP API.

    python tools/kibana_dashboard.py build    # create data view + 4 Lens charts + dashboard in Kibana,
                                              # then export them to kibana/velib-dashboard.ndjson
    python tools/kibana_dashboard.py import   # import kibana/velib-dashboard.ndjson (what students do)
    python tools/kibana_dashboard.py check    # import, then verify every object resolves (no missing refs)

Students do NOT need this script: they import the ndjson file (Stack Management > Saved objects >
Import) or build the dashboard by hand (LAB.md, episode 5). Uses only the standard library.
"""
from __future__ import annotations

import json
import sys
import urllib.error
import urllib.request
import uuid
from pathlib import Path

HERE = Path(__file__).resolve().parent
LAB = HERE.parent
sys.path.insert(0, str(LAB / "student"))
import labenv  # noqa: E402

NDJSON = LAB / "kibana" / "velib-dashboard.ndjson"
DV_ID = "velib-status-dv"
DASH_ID = "velib-network-dashboard"
TIME_FROM, TIME_TO = "2026-11-15T23:00:00.000Z", "2026-11-17T23:00:00.000Z"  # 16-17/11 Paris time


def kbn(method: str, path: str, body=None, raw: bytes | None = None, ctype="application/json"):
    s = labenv.settings()
    headers = {"kbn-xsrf": "elk-lab", **labenv.auth_header(s)}
    data = raw if raw is not None else (json.dumps(body).encode() if body is not None else None)
    if data is not None:
        headers["Content-Type"] = ctype
    req = urllib.request.Request(s["kibana_url"] + path, data=data, method=method, headers=headers)
    try:
        with urllib.request.urlopen(req, timeout=60) as r:
            txt = r.read().decode()
            return r.status, txt
    except urllib.error.HTTPError as e:
        return e.code, e.read().decode()


def lens(obj_id: str, title: str, vis_type: str, columns: dict, visualization: dict, query: str = ""):
    layer = "layer1"
    return obj_id, {
        "attributes": {
            "title": title,
            "visualizationType": vis_type,
            "state": {
                "datasourceStates": {"formBased": {"layers": {layer: {
                    "columns": columns, "columnOrder": list(columns), "incompleteColumns": {}}}}},
                "visualization": visualization,
                "query": {"query": query, "language": "kuery"},
                "filters": [],
            },
        },
        "references": [{"type": "index-pattern", "id": DV_ID, "name": f"indexpattern-datasource-layer-{layer}"}],
    }


COUNT = {"label": "Records", "customLabel": True, "dataType": "number", "operationType": "count",
         "sourceField": "___records___", "isBucketed": False, "scale": "ratio", "params": {"emptyAsNull": True}}


def charts():
    return [
        lens("velib-kpi-records", "Valid records", "lnsMetric", {"cnt": COUNT},
             {"layerId": "layer1", "layerType": "data", "metricAccessor": "cnt"}, "is_valid : true"),
        lens("velib-fill-rate-over-time", "Network fill rate over time (open stations)", "lnsXY", {
            "ts": {"label": "@timestamp", "dataType": "date", "operationType": "date_histogram",
                   "sourceField": "@timestamp", "isBucketed": True, "scale": "interval",
                   "params": {"interval": "1h", "includeEmptyRows": True, "dropPartials": False}},
            "avg": {"label": "Average fill rate", "customLabel": True, "dataType": "number",
                    "operationType": "average", "sourceField": "fill_rate", "isBucketed": False,
                    "scale": "ratio", "params": {"emptyAsNull": True}}},
             {"legend": {"isVisible": True, "position": "right"}, "valueLabels": "hide",
              "preferredSeriesType": "line", "layers": [{"layerId": "layer1", "layerType": "data",
              "seriesType": "line", "xAccessor": "ts", "accessors": ["avg"]}]},
             "is_valid : true and is_renting : true"),
        lens("velib-top-empty-stations", "Stations most often empty (polls with 0 bike)", "lnsXY", {
            "station": {"label": "Station", "customLabel": True, "dataType": "string", "operationType": "terms",
                        "sourceField": "station.name.keyword", "isBucketed": True, "scale": "ordinal",
                        "params": {"size": 10, "orderBy": {"type": "column", "columnId": "cnt"},
                                   "orderDirection": "desc", "otherBucket": False, "missingBucket": False}},
            "cnt": {**COUNT, "label": "Empty polls"}},
             {"legend": {"isVisible": False, "position": "right"}, "valueLabels": "show",
              "preferredSeriesType": "bar_horizontal", "layers": [{"layerId": "layer1", "layerType": "data",
              "seriesType": "bar_horizontal", "xAccessor": "station", "accessors": ["cnt"]}]},
             "is_valid : true and is_renting : true and num_bikes_available : 0"),
        lens("velib-quality-flags", "Data quality flags (rejected records)", "lnsPie", {
            "flag": {"label": "Flag", "customLabel": True, "dataType": "string", "operationType": "terms",
                     "sourceField": "quality_flags", "isBucketed": True, "scale": "ordinal",
                     "params": {"size": 5, "orderBy": {"type": "column", "columnId": "cnt"},
                                "orderDirection": "desc", "otherBucket": False, "missingBucket": False}},
            "cnt": COUNT},
             {"shape": "donut", "layers": [{"layerId": "layer1", "layerType": "data", "primaryGroups": ["flag"],
              "metrics": ["cnt"], "numberDisplay": "value", "categoryDisplay": "default",
              "legendDisplay": "default"}]}),
    ]


def build() -> None:
    st, txt = kbn("POST", "/api/data_views/data_view", {"override": True, "data_view": {
        "id": DV_ID, "name": "Vélib' status", "title": "velib-status", "timeFieldName": "@timestamp"}})
    print("data view", st)
    assert st == 200, txt[:500]
    grid = [(0, 0, 12, 8), (12, 0, 36, 15), (0, 15, 24, 15), (24, 15, 24, 15)]
    panels, refs = [], []
    for i, ((oid, so), (x, y, w, h)) in enumerate(zip(charts(), grid)):
        st, txt = kbn("POST", f"/api/saved_objects/lens/{oid}?overwrite=true", so)
        print("lens", oid, st)
        assert st == 200, txt[:800]
        pid = str(uuid.uuid5(uuid.NAMESPACE_URL, oid))
        panels.append({"type": "lens", "panelIndex": pid, "panelRefName": f"panel_{i}",
                       "gridData": {"x": x, "y": y, "w": w, "h": h, "i": pid}, "embeddableConfig": {}})
        refs.append({"name": f"panel_{i}", "type": "lens", "id": oid})
    dash = {"attributes": {
        "title": "Vélib' network - ELK lab 2027",
        "description": "Replay dataset 16-17 Nov 2026 (velib-status data stream). Built by tools/kibana_dashboard.py.",
        "panelsJSON": json.dumps(panels),
        "optionsJSON": json.dumps({"useMargins": True, "syncColors": False, "syncCursor": True,
                                   "syncTooltips": False, "hidePanelTitles": False}),
        "timeRestore": True, "timeFrom": TIME_FROM, "timeTo": TIME_TO,
        "refreshInterval": {"pause": True, "value": 0},
        "kibanaSavedObjectMeta": {"searchSourceJSON": json.dumps(
            {"query": {"query": "", "language": "kuery"}, "filter": []})}},
        "references": refs}
    st, txt = kbn("POST", f"/api/saved_objects/dashboard/{DASH_ID}?overwrite=true", dash)
    print("dashboard", st)
    assert st == 200, txt[:800]
    st, txt = kbn("POST", "/api/saved_objects/_export", {
        "objects": [{"type": "dashboard", "id": DASH_ID}], "includeReferencesDeep": True,
        "excludeExportDetails": False})
    assert st == 200, txt[:500]
    NDJSON.parent.mkdir(exist_ok=True)
    NDJSON.write_text(txt if txt.endswith("\n") else txt + "\n", encoding="utf-8")
    lines = [json.loads(line) for line in txt.splitlines() if line.strip()]
    print(f"exported {NDJSON.relative_to(LAB)}:", [(o.get("type"), o.get("id")) for o in lines])


def do_import() -> dict:
    boundary = "----elklab" + uuid.uuid4().hex
    body = (f"--{boundary}\r\nContent-Disposition: form-data; name=\"file\"; filename=\"{NDJSON.name}\"\r\n"
            f"Content-Type: application/ndjson\r\n\r\n").encode() + NDJSON.read_bytes() + f"\r\n--{boundary}--\r\n".encode()
    st, txt = kbn("POST", "/api/saved_objects/_import?overwrite=true", raw=body,
                  ctype=f"multipart/form-data; boundary={boundary}")
    res = json.loads(txt)
    print("import", st, json.dumps({k: res.get(k) for k in ("success", "successCount", "errors")}))
    return res


def check() -> None:
    res = do_import()
    ok = res.get("success") is True and not res.get("errors")
    st, txt = kbn("GET", f"/api/saved_objects/dashboard/{DASH_ID}")
    dash = json.loads(txt)
    print("dashboard get", st, "| title:", dash["attributes"]["title"], "| panels:",
          len(json.loads(dash["attributes"]["panelsJSON"])))
    for ref in dash["references"]:
        st2, txt2 = kbn("GET", f"/api/saved_objects/{ref['type']}/{ref['id']}")
        o = json.loads(txt2)
        missing = [r for r in o.get("references", [])
                   if kbn("GET", f"/api/saved_objects/{r['type']}/{r['id']}")[0] != 200]
        print(f"  {ref['type']}/{ref['id']} -> {st2} '{o['attributes']['title']}' missing refs: {missing}")
        ok = ok and st2 == 200 and not missing
    print("CHECK OK" if ok else "CHECK FAILED")
    sys.exit(0 if ok else 1)


COMMANDS = {
    "build": (build, "create data view + 4 Lens charts + dashboard, then export the ndjson"),
    "import": (do_import, "import kibana/velib-dashboard.ndjson (what students do)"),
    "check": (check, "import, then verify every object resolves (default)"),
}


def main(argv: list[str] | None = None) -> None:
    # argparse first: --help and a wrong command work without any .env / credentials (#318c)
    import argparse
    p = argparse.ArgumentParser(
        description="Build, export, import or check the Vélib' Kibana dashboard through the Kibana HTTP API.",
        epilog="Credentials: compose/.env (make_env.py) or ES_URL/KIBANA_URL + ES_API_KEY/ES_PASSWORD. See SETUP.md.",
        formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("command", nargs="?", default="check", choices=list(COMMANDS),
                   help="; ".join(f"{k}: {v[1]}" for k, v in COMMANDS.items()))
    a = p.parse_args(argv)
    COMMANDS[a.command][0]()


if __name__ == "__main__":
    main()
