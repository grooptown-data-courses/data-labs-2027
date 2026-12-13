"""YOUR SHORT ANSWERS to the questions of Lab 3 (LAB-3-2027.md), for the self-check.

How: replace each `None` with your answer, save, run   python3 tools/check.py   (from jdbc-lab/, database started).
Each question ends with a line "→ ..." that says EXACTLY what to write, with an example (never the answer):
  - ONE LETTER, in quotes (multiple choice)  -> "c"          (upper or lower case both fine)
  - A WHOLE NUMBER, digits only, no quotes   -> 57
tools/check.py says right / wrong per id (it never prints the expected answer), with a hint and a %.
Your PDF still explains every answer in your own words (Exercises 4, 6, 8, III.3, III.4, IV.1, IV.2):
these ids only check the key fact.
"""
ANSWERS = {
    # ---------------------------------------------------------------- Part I: JDBC
    # E4a  displayTableUnsafe("dept WHERE 1=1 UNION SELECT empno, ename, job FROM emp") prints...
    #      a) an SQL error   b) the 4 departments AND the 14 employees: the input became part of the query
    #      c) only the 4 departments   d) nothing, the driver refuses spaces in a table name
    #      → ONE letter in quotes, e.g. "c"
    "E4a": None,
    # E4b  Rows changed by moveDepartmentUnsafe(7369, "10 WHERE 1=1 --") (run it inside a transaction you roll back,
    #      or reset the database afterwards)
    #      → the number of rows changed, a whole number, no quotes, e.g. 57
    "E4b": None,
    # E6   Why can the table name not be a `?` parameter?
    #      a) the driver has a bug   b) a bind parameter is a VALUE; a table name is an IDENTIFIER, part of the query
    #      text and of its plan   c) table names are case-sensitive   d) PreparedStatement only works for SELECT
    #      → ONE letter in quotes, e.g. "c"
    "E6": None,
    # E7   In swapDepartments, the second UPDATE fails (department 99). What happens to the first UPDATE?
    #      a) it stays (auto-commit)   b) rollback() undoes it: both or none   c) PostgreSQL retries it
    #      → ONE letter in quotes, e.g. "c"
    "E7": None,

    # ---------------------------------------------------------------- Part II: DAO
    # E8   The main drawback of the code of Part I that the DAO pattern removes:
    #      a) it is slow   b) SQL and connection handling are scattered through the business code: no persistence
    #      layer   c) it does not compile on Java 21   d) JDBC is deprecated
    #      → ONE letter in quotes, e.g. "c"
    "E8": None,
    # E11a What does rs.getInt("mgr") return for KING (mgr is NULL)?
    #      → the int value printed, a whole number, no quotes, e.g. 57
    "E11a": None,

    # ---------------------------------------------------------------- Part III: Spring Boot + JPA
    # III2 Without the getters (only getEmpno() left), the JSON contains only empno because...
    #      a) JPA reads only the id   b) Jackson serialises an object through its getters   c) the table is locked
    #      → ONE letter in quotes, e.g. "c"
    "III2": None,
    # III3 HTTP status of the SAME POST sent a second time
    #      → the 3-digit HTTP status code, no quotes, e.g. 201
    "III3": None,
    # III4a After a PUT without the `tel` field, `tel` in the database is...
    #      a) unchanged   b) NULL: PUT is a full replacement, the missing field is null in the entity that is saved
    #      c) an empty string   d) the PUT is refused
    #      → ONE letter in quotes, e.g. "c"
    "III4a": None,
    # III4b POST an employee with deptno 99: who refuses it?
    #      a) the controller   b) Jackson   c) the database (foreign key fk_emp_dept); the client gets a 500 unless
    #      you translate the error into a 4xx   d) nobody: the row is inserted
    #      → ONE letter in quotes, e.g. "a"
    "III4b": None,

    # ---------------------------------------------------------------- Part IV: connection pool
    # IV1  Why are 1 000 finds faster on HikariCP than on a new PGSimpleDataSource connection each time?
    #      a) Hikari caches the query results   b) the pool keeps a few physical connections open and lends them:
    #      no TCP + authentication + session setup per borrow   c) Hikari uses UDP   d) it skips the transactions
    #      → ONE letter in quotes, e.g. "c"
    "IV1": None,
    # IV2  Pool size 2, buggy find (connection held while recursing): find(7369) times out because...
    #      a) PostgreSQL limits clients to 2   b) each level of SMITH -> FORD -> JONES -> KING holds a connection while
    #      it asks for the next one: the pool is empty and every level waits for the others   c) KING has no manager
    #      → ONE letter in quotes, e.g. "c"
    "IV2": None,
}
