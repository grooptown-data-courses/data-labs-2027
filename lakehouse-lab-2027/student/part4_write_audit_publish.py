"""Part 4 (completion, 20 min): write-audit-publish (WAP) with an Iceberg BRANCH, a data-quality gate,
a quarantine table and a TAG. Engine: Spark SQL.

Run:  docker compose exec lab python part4_write_audit_publish.py
Not re-runnable as is: to start Part 4 again, run `python catchup.py 4` first.

The idea: the new batch is written to a branch that readers of `main` do not see. We audit the branch;
only if the gate passes, `main` is moved (fast-forwarded) to the audited snapshot: an atomic publish.
"""
# %%
from common import check, spark, sql, stage, start_part, title, todo

start_part(4)   # checks the lake is at the start of Part 4 (else offers `python catchup.py 4`); progress line at the end

BRANCH = "audit_20261117"
count = lambda ref="fmt.station_status": spark().sql(f"SELECT count(*) FROM {ref}").first()[0]
on_branch = f"fmt.station_status.branch_{BRANCH}"          # how Spark names a branch as a table

title("4.1 WRITE: the batch of Tuesday 12:00-24:00 arrives RAW (not validated) -> into a branch")
n = stage("batch_tue_pm_raw", "2026-11-17 12:00", "2026-11-18 00:00", validated=False)
print("staged rows (not validated):", n)
sql("ALTER TABLE fmt.station_status SET TBLPROPERTIES ('write.wap.enabled' = 'true')")
sql(f"ALTER TABLE fmt.station_status CREATE BRANCH {BRANCH}")
spark().conf.set("spark.wap.branch", BRANCH)                # from now on, writes of this session go to the branch
sql("INSERT INTO fmt.station_status SELECT * FROM staging.batch_tue_pm_raw")
spark().conf.unset("spark.wap.branch")
rows_main = count()
check("rows_main_during_audit", rows_main)
check("rows_branch_before_gate", count(on_branch))
sql("SELECT name, type, snapshot_id FROM fmt.station_status.refs")
print("A dashboard reading fmt.station_status still sees", rows_main, "rows: the new batch is invisible.")

# %%
title("4.2 AUDIT: the data-quality gate (3 rules) runs on the branch, joined with fmt.station_info")
# Each rule = a SQL condition on a row `s` of the batch and its station `i` (LEFT JOIN: i.* is NULL
# when the station is unknown). A row that matches ANY rule must not reach `main`.
RULES = {
    "unknown_station": "i.station_id IS NULL",
    "negative_value": "s.bikes < 0 OR s.docks_available < 0",
    # TODO 4.2: write the third rule: more bikes at the station than its capacity
    "over_capacity": None,  # TODO 4.2
}
todo(RULES["over_capacity"], "4.2")
reason = "CASE " + " ".join(f"WHEN {cond} THEN '{name}'" for name, cond in RULES.items()) + " END"
batch_rows = f"""SELECT s.*, {reason} AS reason
                 FROM {on_branch} s LEFT JOIN fmt.station_info i ON s.station_id = i.station_id
                 WHERE s.polled_at >= TIMESTAMP '2026-11-17 12:00:00'"""


def gate():
    """Number of rows of the batch that break a rule (0 = the gate passes)."""
    sql(f"SELECT reason, count(*) AS rows FROM ({batch_rows}) WHERE reason IS NOT NULL GROUP BY reason ORDER BY reason")
    return spark().sql(f"SELECT count(*) FROM ({batch_rows}) WHERE reason IS NOT NULL").first()[0]


bad = gate()
check("gate_bad_rows", bad)
print("GATE:", "PASS" if bad == 0 else "FAIL -> do NOT publish")

# %%
title("4.3 FIX ON THE BRANCH: move the bad rows to a quarantine table, delete them from the branch")
sql("DROP TABLE IF EXISTS fmt.station_status_rejected")
sql(f"CREATE TABLE fmt.station_status_rejected AS SELECT * FROM ({batch_rows}) WHERE reason IS NOT NULL")
# TODO 4.3: delete from the BRANCH (not from main!) the rows that are now in the quarantine table.
# Hint: DELETE FROM <branch table> t WHERE EXISTS (SELECT 1 FROM fmt.station_status_rejected r WHERE ...)
delete_sql = None  # TODO 4.3
sql(todo(delete_sql, "4.3"))
check("rows_quarantined", count("fmt.station_status_rejected"))
bad = gate()
check("gate_bad_rows_after_fix", bad)
check("rows_main_still", count())

# %%
title("4.4 PUBLISH: fast-forward main to the audited branch (atomic, metadata only), then TAG it")
if bad != 0:
    raise SystemExit("The gate still fails: fix the branch before publishing.")
sql(f"CALL lake.system.fast_forward('fmt.station_status', 'main', '{BRANCH}')")
check("rows_after_publish", count())
sql("ALTER TABLE fmt.station_status CREATE TAG `published-2026-11-17`")
sql(f"ALTER TABLE fmt.station_status DROP BRANCH {BRANCH}")
sql("SELECT name, type, snapshot_id FROM fmt.station_status.refs ORDER BY name")
check("rows_tag", count("fmt.station_status VERSION AS OF 'published-2026-11-17'"))
print("Question 4.4: a tag is a named snapshot. Why does `expire_snapshots` (Part 3) not delete it?")
print("Question 4.5: name two things a gate on a BRANCH gives you that a gate on a staging table does not.")
