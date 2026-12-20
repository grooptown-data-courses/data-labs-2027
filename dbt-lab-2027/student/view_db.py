"""See what dbt built: open YOUR warehouse velib.duckdb in the DuckDB UI (a local web page), without locking dbt out.

    python ../view_db.py                      from velib_dbt/: opens http://localhost:4213 in your browser
    python ../view_db.py --port 4300          start the search for a free port at 4300
                                              (a taken port is skipped: the next free one is used and printed)
    python ../view_db.py --sql "SUMMARIZE stg_station_status"     no browser: print a query result here
    python ../view_db.py --tables             no browser: list the tables and views
    python view_db.py --first-start           at home, before the first `dbt build` (from student/): downloads what the
                                              UI needs, then opens it on a one-row demo table. No velib.duckdb needed.

How it works: it copies velib.duckdb to a temporary SNAPSHOT and opens the copy. So dbt can keep building while you
look (no "Could not set lock on file"), and nothing you type in the UI changes your real warehouse.
After a new `dbt build`, stop it (Ctrl+C) and start it again to see the new tables.
The UI page needs internet the first time (DuckDB downloads its `ui` extension and the page comes from
ui.duckdb.org; your data stays on your laptop). No internet? Use --sql / --tables, or the DuckDB CLI (DUCKDB-VIEW.md).
"""
import argparse
import os
import shutil
import socket
import sys
import tempfile
import time
import urllib.request
import webbrowser
from pathlib import Path

HERE = Path(__file__).resolve().parent
UI_EXTENSIONS = ("ui", "json", "icu", "httpfs", "autocomplete")   # everything the UI page loads (kept in ~/.duckdb)


def port_is_free(port: int) -> bool:
    """True when nothing answers on localhost:port AND we can bind it (another DuckDB UI, Jupyter... = taken)."""
    for host in ("127.0.0.1", "::1"):                # the UI is reached as 'localhost': check IPv4 and IPv6
        fam = socket.AF_INET6 if ":" in host else socket.AF_INET
        try:
            with socket.socket(fam, socket.SOCK_STREAM) as s:
                s.settimeout(0.3)
                if s.connect_ex((host, port)) == 0:  # somebody listens there already
                    return False
        except OSError:                              # no IPv6 on this machine: nothing to check
            pass
    try:
        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
            s.bind(("127.0.0.1", port))
    except OSError:
        return False
    return True


def first_free_port(start: int, tries: int = 20) -> int | None:
    for port in range(start, start + tries):
        if 0 < port < 65536 and port_is_free(port):
            return port
    return None


def demo_db(duckdb, snap: Path) -> bool:
    """First start at home: download the UI's extensions and make a one-row database to open. False = download failed."""
    con = duckdb.connect(str(snap))
    try:
        print("Downloading what the DuckDB UI needs (about 100 MB the first time, kept on your laptop)...", flush=True)
        for ext in UI_EXTENSIONS:
            con.execute(f"INSTALL {ext}")
        con.execute("CREATE TABLE it_works AS SELECT 'The DuckDB UI is ready for the lab' AS message")
        return True
    except duckdb.Error as e:
        print(f"Download failed: {str(e).splitlines()[0]}\nCheck your internet connection, then run the same command again.")
        return False
    finally:
        con.close()


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--db", default=str(HERE / "velib_dbt" / "velib.duckdb"), help="path to velib.duckdb")
    ap.add_argument("--port", type=int, default=4213, help="local port of the UI (default 4213)")
    ap.add_argument("--sql", help="run this query on the snapshot and print the result (no browser)")
    ap.add_argument("--tables", action="store_true", help="list the tables and views (no browser)")
    ap.add_argument("--no-browser", action="store_true", help="start the UI but do not open a browser")
    ap.add_argument("--first-start", action="store_true",
                    help="before the first dbt build: download the UI (about 100 MB) and open it on a demo table")
    args = ap.parse_args()

    try:
        import duckdb
    except ImportError:
        print("duckdb is not installed in this Python: activate the lab venv first (source .venv/bin/activate)")
        return 1
    db = Path(args.db).resolve()
    if not db.exists() and not args.first_start:
        print(f"No warehouse yet at {db}: run `dbt build` in velib_dbt/ first (LAB.md step 1.3).\n"
              "Only preparing your laptop at home? Run it with --first-start.")
        return 1

    snap_dir = Path(tempfile.mkdtemp(prefix="velib-view-"))
    snap = snap_dir / ("demo.duckdb" if args.first_start else db.name)   # same file name = same catalog name as in dbt
    if args.first_start:
        if not demo_db(duckdb, snap):
            shutil.rmtree(snap_dir, ignore_errors=True)
            return 1
    else:
        shutil.copy2(db, snap)
    if not args.first_start and db.with_name(db.name + ".wal").exists():  # dbt is writing right now: take its journal too
        shutil.copy2(db.with_name(db.name + ".wal"), snap.with_name(snap.name + ".wal"))
    # the staging views read 'data/landing/*.parquet', a path RELATIVE to the dbt project folder
    os.chdir(db.parent)
    con = duckdb.connect(str(snap))
    try:
        if args.tables or args.sql:
            sql = args.sql or ("select table_name, table_type from information_schema.tables "
                               "where table_schema = 'main' order by table_type, table_name")
            con.sql(sql).show(max_rows=60, max_width=200)
            return 0
        port = first_free_port(args.port)
        if port is None:
            print(f"Ports {args.port}-{args.port + 19} are all taken: stop an old view_db.py (Ctrl+C in its "
                  "terminal) or try python ../view_db.py --port 4300.")
            return 1
        if port != args.port:
            print(f"Port {args.port} is already used (another DuckDB UI still running?): using port {port}.")
        args.port = port
        con.execute(f"SET ui_local_port = {int(args.port)}")
        try:
            con.execute("CALL start_ui_server()")
        except duckdb.Error as e:
            print(f"Could not start the DuckDB UI: {str(e).splitlines()[0]}")
            print("It needs internet the first time (to download the `ui` extension). Offline: "
                  "python ../view_db.py --tables, --sql \"...\", or the DuckDB CLI (DUCKDB-VIEW.md).")
            return 1
        url = f"http://localhost:{args.port}/"
        try:
            urllib.request.urlopen(url, timeout=20).read(64)
        except Exception:                        # noqa: BLE001 - the page is proxied from ui.duckdb.org
            print(f"The UI server runs, but its page could not be loaded from ui.duckdb.org (offline?).\n"
                  "Offline: python ../view_db.py --tables, --sql \"SUMMARIZE stg_station_status\", or the DuckDB CLI "
                  "(DUCKDB-VIEW.md).")
            return 1
        if args.first_start:
            print(f"READY: DuckDB UI on {url}")
            print("Your browser opens this page (if not, open the address yourself): on the left, demo > main > it_works.")
            print("You see the table? Your laptop is ready for the lab. Ctrl+C here to stop.")
        else:
            print(f"DuckDB UI on {url}  (snapshot of {db.name} taken {time.strftime('%H:%M:%S')})")
            print("Left panel: velib > main > click a table (column explorer at the bottom). '+' = a notebook cell for "
                  "SQL.")
            print("Ctrl+C to stop. After a new dbt build: stop and start again to see the new tables.")
        if not args.no_browser:
            webbrowser.open(url)
        while True:
            time.sleep(3600)
    except KeyboardInterrupt:
        print("\nStopped.")
        return 0
    finally:
        con.close()
        shutil.rmtree(snap_dir, ignore_errors=True)


if __name__ == "__main__":
    sys.exit(main())
