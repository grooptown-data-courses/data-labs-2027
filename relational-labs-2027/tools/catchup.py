#!/usr/bin/env python3
"""Catch-up for Lab 1 (Aurora General Hospital): go on with the lab when an earlier part is broken or not done.

Usage (from the labs-2027 folder, database started):
    python3 tools/catchup.py 2     # before Part 2: the reference tables of Part 1 replace yours
    python3 tools/catchup.py 3     # before Parts 3-5: the tables (if missing) + the data of Part 2 (load or reload)
    python3 tools/catchup.py 2 --yes            # do not ask (teacher scripts)
    python3 tools/catchup.py 3 --native         # native PostgreSQL: the psql on your PATH (127.0.0.1:5432, user isep)

What it does, and what it never does:
  - it ASKS before touching anything ([y/N], default No);
  - it never deletes your tables: they are MOVED into the schema `mine` (ALTER TABLE ... SET SCHEMA mine), with
    their data, constraints and indexes; look at them with  \\dt mine.*  ; bring one back with
    ALTER TABLE mine.stays SET SCHEMA public;  (after dropping the catch-up one);
  - the tables it creates carry the comment 'catch-up': tools/check.py then shows the Part 1 steps as ↺ (given,
    not right). Your hand-in (my_queries/lab1.sql, "Hand-in only") must hold YOUR CREATE TABLE statements.
  - `3` reloads the data of Part 2 only after asking: the rows you added or changed in 2.2-2.5 are then gone
    (redo those steps if you want their checks; the queries of Parts 3-5 are right on the fresh data too).
Python 3.8+ standard library only. Teacher option: --compose "docker compose -p name" (or LABS_COMPOSE).
"""
import argparse
import os
import shlex
import subprocess
import sys

LABS_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
TABLES = ["prescriptions", "stays", "on_call", "beds", "residents", "doctors", "patients", "departments"]


class DB:
    def __init__(self, a):
        if a.native:
            self.base = ["psql", "-h", a.host, "-p", str(a.port), "-U", "isep", "-d", "isep"]
            self.env = dict(os.environ, PGPASSWORD=os.environ.get("PGPASSWORD", "isep"))
            self.labs = LABS_DIR.replace("\\", "/")
        else:
            self.base = shlex.split(a.compose) + ["exec", "-T", "db", "psql", "-U", "isep", "-d", "isep"]
            self.env = None
            self.labs = "/labs"

    def run(self, sql, quiet=True):
        p = subprocess.run(self.base + ["-X", "-At", "-v", "ON_ERROR_STOP=1"] + (["-q"] if quiet else []),
                           input=sql, cwd=LABS_DIR, env=self.env, capture_output=True, text=True)
        if p.returncode:
            sys.exit("!! " + (p.stderr.strip().splitlines() or ["psql failed"])[-1])
        return p.stdout.strip()

    def file(self, name):
        return self.run(f"\\i {self.labs}/scripts/{name}\n", quiet=False)


def ask(question, yes):
    if yes:
        return True
    try:
        return input(question + " [y/N] ").strip().lower() in ("y", "yes")
    except EOFError:
        return False


def existing(db):
    out = db.run("SELECT string_agg(relname, ' ') FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace "
                 "WHERE n.nspname = 'public' AND relkind IN ('r', 'p') AND relname = ANY('{%s}')" % ",".join(TABLES))
    return out.split() if out else []


def views(db):
    out = db.run("SELECT string_agg(relname, ' ') FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace "
                 "WHERE n.nspname = 'public' AND relkind = 'v'")
    return out.split() if out else []


def part2(db, yes):
    mine = existing(db)
    if mine:
        print(f"Your tables in public: {', '.join(sorted(mine))}.")
        if views(db):
            print(f"Your views ({', '.join(views(db))}) depend on them: they move with them (they keep reading "
                  "the moved tables).")
        if not ask(f"Move these {len(mine)} table(s) into the schema `mine` (kept, not deleted) and create the "
                   "reference tables of Part 1?", yes):
            print("Nothing changed.")
            return False
        taken = db.run("SELECT string_agg(relname, ' ') FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace "
                       "WHERE n.nspname = 'mine'")
        if taken:
            sys.exit(f"!! the schema `mine` already holds {taken}: an earlier catch-up. Look at them (\\dt mine.*), "
                     "then DROP SCHEMA mine CASCADE; if you do not need them any more, and run the catch-up again.")
        db.run("CREATE SCHEMA IF NOT EXISTS mine;\n" + "".join(f"ALTER TABLE public.{t} SET SCHEMA mine;\n"
                                                               for t in mine)
               + "".join(f"ALTER VIEW public.{v} SET SCHEMA mine;\n" for v in views(db)))
        print(f"Moved into `mine`: {', '.join(sorted(mine))} (see them with \\dt mine.*).")
    db.file("hospital-schema.sql")
    db.run("".join(f"COMMENT ON TABLE {t} IS 'catch-up (tools/catchup.py 2)';\n" for t in TABLES))
    print("Reference tables of Part 1 created (marked ↺ catch-up). Next: Part 2, step 2.1 (load the data).")
    return True


def reload(db):
    db.run("TRUNCATE " + ", ".join(TABLES) + " RESTART IDENTITY CASCADE;\n")
    return db.file("hospital-data.sql")


def part3(db, yes):
    if len(existing(db)) < len(TABLES):
        print("Some tables of Part 1 are missing: the catch-up of Part 2 comes first.")
        if not part2(db, yes):
            return False
    loaded = db.run("SELECT to_regclass('public.drug_limits') IS NOT NULL AND EXISTS (SELECT 1 FROM departments)") == "t"
    if loaded:
        if not ask("The data is already loaded. Empty the eight tables and load it again (your changes of "
                   "2.2-2.5 are lost)?", yes):
            print("Nothing changed.")
            return False
        print(reload(db))
    else:
        if db.run("SELECT EXISTS (SELECT 1 FROM departments) OR EXISTS (SELECT 1 FROM patients)") == "t":
            if not ask("Some tables already hold rows (the INSERTs of 1.7?). Empty them and load the data?", yes):
                print("Nothing changed.")
                return False
            print(reload(db))
        else:
            print(db.file("hospital-data.sql"))
    print("Data of Part 2 loaded: expected 8 | 320 | 36 | 9 | 153 | 22 | 420 | 789. Next: Part 3.")
    return True


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("part", type=int, choices=(2, 3), help="the part you want to start")
    ap.add_argument("--yes", action="store_true", help="do not ask")
    ap.add_argument("--native", action="store_true")
    ap.add_argument("--host", default="127.0.0.1")
    ap.add_argument("--port", default=os.environ.get("PG_PORT", "5432"))
    ap.add_argument("--compose", default=os.environ.get("LABS_COMPOSE", "docker compose"))
    a = ap.parse_args()
    db = DB(a)
    done = part2(db, a.yes) if a.part == 2 else part3(db, a.yes)
    return 0 if done else 1


if __name__ == "__main__":
    sys.exit(main())
