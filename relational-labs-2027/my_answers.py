"""YOUR SHORT ANSWERS to the 🔮 / explain questions of Labs 1 and 2, for the self-check.

How: replace each `None` with your answer, save, run   python3 tools/check.py --lab 1   (or --lab 2).
Each question ends with a line "→ ..." that says EXACTLY what to write, with an example (never the answer):
  - ONE LETTER, in quotes (multiple choice)  -> "c"          (upper or lower case both fine)
  - A WHOLE NUMBER, digits only, no quotes   -> 57           (1,234 and 1 234 also accepted)
  - A NAME, in quotes                        -> "SMITH"      (case does not matter)
check.py says right / wrong per id (it never prints the expected answer), with a hint and a %.
Your REPORT still explains every answer in your own words: these ids only check the key fact.
"""
ANSWERS = {
    # ================================================================ LAB 1
    # L1-1.2  What kind of entity is DEPENDENTS (its primary key contains the key of EMP)?
    #         a) an associative entity   b) a weak entity   c) a strong entity   d) a view
    #         → ONE letter in quotes, e.g. "c"
    "L1-1.2": None,
    # L1-1.6a The ename of the row that fails in insert.sql
    #         → the ename in quotes, as stored in the table, e.g. "SMITH"
    "L1-1.6a": None,
    # L1-1.6b Is the data wrong or the schema?   a) the data   b) the schema   c) both
    #         → ONE letter in quotes, e.g. "c"
    "L1-1.6b": None,
    # L1-1.6e Rows in emp after insert.sql run with -1 (one transaction) on a fresh creation.sql
    #         → a whole number of rows (0 if none), no quotes, e.g. 57
    "L1-1.6e": None,
    # L1-1.6f Does uq_emp_identity stop the second OSTER (no first name, no phone)?
    #         a) yes   b) no: NULLs are distinct in a UNIQUE constraint by default   c) only in a transaction
    #         → ONE letter in quotes, e.g. "c"
    "L1-1.6f": None,
    # L1-1.9  Which key generation should a new table use? a) serial   b) a SEQUENCE + nextval
    #         c) an identity column (GENERATED ALWAYS AS IDENTITY)   d) max(id) + 1
    #         → ONE letter in quotes, e.g. "a"
    "L1-1.9": None,
    # L1-1.10 Rows of emp that insert.sql would have loaded with fk_emp_mgr in creation.sql
    #         → a whole number of rows (0 if none), no quotes, e.g. 57
    "L1-1.10": None,
    # L1-2.8  Rows returned by  WHERE comm = NULL
    #         → a whole number of rows (0 if none), no quotes, e.g. 57
    "L1-2.8": None,
    # L1-2.12 Rows returned by 2.12 with a plain JOIN instead of the outer join
    #         → a whole number of rows, no quotes, e.g. 57
    "L1-2.12": None,
    # L1-3.5  INSERT INTO sales_staff VALUES (7591, 'WILLIAMS', 10) is refused because...
    #         a) 7591 already exists   b) the row would not be visible in the view (deptno 10 <> 30): WITH CHECK OPTION
    #         c) views are read-only   d) MGR is NOT NULL
    #         → ONE letter in quotes, e.g. "c"
    "L1-3.5": None,
    # L1-3.8  SCOTT and FORD tie at 3000. RANK vs ROW_NUMBER?
    #         a) same result   b) RANK gives both rank 1 (and may return more than 3 rows); ROW_NUMBER gives exactly 3
    #         rows and breaks the tie arbitrarily unless the ORDER BY has a tie-breaker   c) ROW_NUMBER fails on ties
    #         → ONE letter in quotes, e.g. "c"
    "L1-3.8": None,
    # L1-3.10 Why is no password asked with  psql -U student  (no -h)?
    #         a) student has no password   b) the Unix socket connection matches a `trust` rule of pg_hba.conf
    #         c) psql remembers it   d) student is a superuser
    #         → ONE letter in quotes, e.g. "c"
    "L1-3.10": None,

    # ================================================================ LAB 2
    # L2-1.2  Why a sub-query around ROW_NUMBER (why not WHERE rn <= 2 directly)?
    #         a) for speed   b) window functions are computed after WHERE, so rn does not exist in WHERE yet
    #         c) PostgreSQL forbids window functions   d) to remove duplicates
    #         → ONE letter in quotes, e.g. "c"
    "L2-1.2": None,
    # L2-1.5  Why does JAMES differ between the two columns?
    #         a) a bug   b) RANGE (the default frame) includes the PEERS (same hiredate: JAMES and FORD); ROWS counts
    #         physical rows   c) ROWS ignores NULLs   d) empno is not unique
    #         → ONE letter in quotes, e.g. "c"
    "L2-1.5": None,
    # L2-2.2  `blocks` of pg_stat_statements after the 10 runs, before any index
    #         → a whole number, digits only, no quotes, e.g. 1234
    "L2-2.2": None,
    # L2-2.3  Heap Blocks: exact=?  with the index on (manager_id)
    #         → a whole number, digits only, no quotes, e.g. 1234
    "L2-2.3": None,
    # L2-2.6  Index Searches with the index (gender, manager_id)
    #         → a whole number, digits only, no quotes, e.g. 1234
    "L2-2.6": None,
    # L2-2.7  Why a Seq Scan for  gender = 'F' ?
    #         a) no statistics   b) low selectivity: about half the table is returned, a sequential read is cheaper
    #         c) the index is broken   d) text columns cannot be indexed
    #         → ONE letter in quotes, e.g. "c"
    "L2-2.7": None,
    # L2-2.8  Heap Fetches just after the UPDATE (before VACUUM)
    #         → a whole number, digits only, no quotes, e.g. 1234
    "L2-2.8": None,
    # L2-4.2a READ COMMITTED: A's second SELECT returns
    #         → the salary as a whole number, no quotes, no currency, e.g. 2975
    "L2-4.2a": None,
    # L2-4.2b REPEATABLE READ: A's second SELECT returns
    #         → the salary as a whole number, no quotes, no currency, e.g. 2975
    "L2-4.2b": None,
    # L2-4.3a READ COMMITTED: WARD's final salary
    #         → the salary as a whole number, no quotes, no currency, e.g. 2975
    "L2-4.3a": None,
    # L2-4.3b REPEATABLE READ: the SQLSTATE of B's failed UPDATE
    #         → the 5-digit SQLSTATE code, no quotes, e.g. 23505
    "L2-4.3b": None,
    # L2-4.4a deadlock_timeout, in seconds
    #         → a whole number of seconds, no unit, no quotes, e.g. 5
    "L2-4.4a": None,
    # L2-4.4b How do you avoid this deadlock in an application?
    #         a) a longer deadlock_timeout   b) lock / update rows always in the SAME order (e.g. ascending empno)
    #         c) REPEATABLE READ   d) autocommit
    #         → ONE letter in quotes, e.g. "c"
    "L2-4.4b": None,
}
