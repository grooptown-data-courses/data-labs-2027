"""YOUR SHORT ANSWERS to the 🔮 / explain questions of Labs 1 and 2, for the self-check.

How: replace each `None` with your answer, save, run   python3 tools/check.py --lab 1   (or --lab 2).
Each question ends with a line "→ ..." that says EXACTLY what to write, with an example (never the answer):
  - ONE LETTER, in quotes (multiple choice)  -> "c"          (upper or lower case both fine)
  - A WHOLE NUMBER, digits only, no quotes   -> 57           (1,234 and 1 234 also accepted)
  - A NEGATIVE NUMBER, minus sign first      -> -15
  - A CODE (SQLSTATE), in quotes             -> "23505"      (five characters, digits or letters)
check.py says right / wrong per id (it never prints the expected answer), with a hint and a %.
Your REPORT still explains every answer in your own words: these ids only check the key fact.
"""
ANSWERS = {
    # ================================================================ LAB 1 (Aurora General Hospital)
    # L1-1.3  Why is `beds` a weak entity?
    #         a) a bed has fewer attributes than a department, so it is a minor entity
    #         b) bed numbers restart in each department: the key needs its department
    #         c) a bed is deleted with its department, and every table with a cascade is weak
    #         d) a bed belongs to one department only, and every child of a 1-N link is weak
    #         → ONE letter in quotes, e.g. "c"
    "L1-1.3": None,
    # L1-1.7  How many of the five INSERTs of 1.7 are accepted?
    #         → a whole number of statements (0 if none), no quotes, e.g. 57
    "L1-1.7": None,
    # L1-1.8  Which key generation should a new table of the hospital use?
    #         a) serial, the SQL-standard way to number the rows of a table
    #         b) a SEQUENCE + nextval written in every INSERT of the application
    #         c) an identity column: GENERATED ALWAYS AS IDENTITY
    #         d) max(id) + 1, read just before each INSERT, safe in a transaction
    #         → ONE letter in quotes, e.g. "a"
    "L1-1.8": None,
    # L1-1.9  ★ Why a PARTIAL unique index (WHERE discharged_at IS NULL) and not UNIQUE (patient_id)?
    #         a) UNIQUE (patient_id) would also forbid a second stay that is already finished
    #         b) a UNIQUE constraint cannot be added to a table that has a foreign key
    #         c) a partial index is faster to read, the rule itself would be the same
    #         d) UNIQUE ignores the NULLs of discharged_at, so it would accept two open stays
    #         → ONE letter in quotes, e.g. "c"
    "L1-1.9": None,
    # L1-2.2a How many statements of hospital-late-entries.sql are refused?
    #         → a whole number of statements (0 if none), no quotes, e.g. 57
    "L1-2.2a": None,
    # L1-2.2b For the refused rows, what was wrong?   a) the data   b) the schema   c) both
    #         → ONE letter in quotes, e.g. "c"
    "L1-2.2b": None,
    # L1-2.6  Why is  DELETE FROM doctors WHERE rpps = '90000000022'  refused?
    #         a) stays still point to him, and that foreign key has no ON DELETE action
    #         b) a doctor who is on the on-call rota can never be deleted from doctors
    #         c) his dept_id is NULL, and a row with a NULL cannot be found by a WHERE
    #         d) rpps is UNIQUE, and a row with a UNIQUE column is protected from DELETE
    #         → ONE letter in quotes, e.g. "c"
    "L1-2.6": None,
    # L1-2.7  ★ Inside the transaction, how many beds of Oncology disappeared with the DELETE of the department?
    #         → a whole number of beds (0 if none), no quotes, e.g. 57
    "L1-2.7": None,
    # L1-4.6  SELECT count(*), count(allergies) FROM patients: why are the two numbers different?
    #         a) count(allergies) skips the rows where allergies is NULL (never asked)
    #         b) count(allergies) counts distinct values, count(*) counts every row
    #         c) count(allergies) skips the patients whose answer is the text 'none'
    #         d) count(*) also counts the stays of each patient, through the foreign key
    #         → ONE letter in quotes, e.g. "c"
    "L1-4.6": None,
    # L1-5.2  Why does  WHERE allergies <> 'penicillin'  leave out the patients never asked?
    #         a) NULL <> 'penicillin' is unknown, and WHERE keeps only true rows
    #         b) <> compares case-sensitively, and NULL is stored in capital letters
    #         c) NULL is stored as an empty text, and '' sorts before every other text
    #         d) the join with stays drops every patient whose allergies are NULL
    #         → ONE letter in quotes, e.g. "c"
    "L1-5.2": None,
    # L1-5.6  Why is the INSERT of Dr Max Girard (dept_id 1) through icu_doctors refused?
    #         a) he would not be visible in the view (not ICU), so WITH CHECK OPTION refuses
    #         b) a view built with a sub-query is read-only, so every INSERT through it fails
    #         c) his RPPS 90000009902 is already used by another doctor of the hospital
    #         d) doctors.dept_id is a foreign key, and department 1 has no free bed left now
    #         → ONE letter in quotes, e.g. "c"
    "L1-5.6": None,
    # L1-5.7  ★ Why is no password asked with  psql -U student  (no -h)?
    #         a) student has no password, so PostgreSQL never asks for one
    #         b) the Unix socket matches a `trust` line of pg_hba.conf
    #         c) psql saved the password in ~/.pgpass at the first login
    #         d) student owns the database isep, so no password is needed
    #         → ONE letter in quotes, e.g. "c"
    "L1-5.7": None,

    # ================================================================ LAB 2 (Pebble Bank)
    # L2-1.2  Why does the top 3 need a sub-query around ROW_NUMBER, and not WHERE rn <= 3 in the same SELECT?
    #         a) WHERE is run before the window functions, so rn does not exist there yet
    #         b) ROW_NUMBER may only be read in ORDER BY, so a WHERE on it is refused
    #         c) in the same SELECT, rn would number only the rows that WHERE has kept so far
    #         d) the sub-query is faster: the planner sorts each category once, not once per row
    #         → ONE letter in quotes, e.g. "c"
    "L2-1.2": None,
    # L2-1.4  Why is channel = 'online' tested OUTSIDE the sub-query, and not in the WHERE inside it?
    #         a) the outer filter is faster: PostgreSQL then reads each online payment only once
    #         b) inside, LAG would see only online payments and skip the shop payments between them
    #         c) a window function cannot be used in a sub-query that also has a WHERE clause
    #         d) channel is not in the PARTITION BY, so it cannot be filtered inside the sub-query
    #         → ONE letter in quotes, e.g. "c"
    "L2-1.4": None,
    # L2-1.5  Why do range_default and rows_frame differ on the two lines of 31 January?
    #         a) RANGE skips the payments, whose amount is negative; ROWS keeps every movement
    #         b) ROWS sorts the two lines by amount, because they have the same booked_at
    #         c) RANGE is computed over the whole account history, ROWS only over the current month
    #         d) RANGE takes the peers (same booked_at) together; ROWS stops at the current row
    #         → ONE letter in quotes, e.g. "a"
    "L2-1.5": None,
    # L2-2.2  How many pages does ONE full read of card_history touch (hit + read of the Seq Scan line, 2.1)?
    #         → a whole number of pages, digits only, no quotes, e.g. 1234
    "L2-2.2": None,
    # L2-2.3  With the index on (account_id): the number after Heap Blocks: exact=
    #         → a whole number of pages, digits only, no quotes, e.g. 1234
    "L2-2.3": None,
    # L2-2.6  With the index on (channel, account_id): the number after Index Searches:
    #         → a whole number, digits only, no quotes, e.g. 12
    "L2-2.6": None,
    # L2-2.7  Why is category = 'groceries' a Seq Scan, and why would an index on category not help much?
    #         a) the statistics are missing until a VACUUM, so the planner falls back to a full read
    #         b) a B-tree cannot index a text column, so a Seq Scan is the only possible plan
    #         c) a quarter of the rows match, on almost every page: each page is read anyway
    #         d) sum() needs every row of the table, whatever the WHERE clause keeps
    #         → ONE letter in quotes, e.g. "a"
    "L2-2.7": None,
    # L2-2.8  ★ Why does the Index Only Scan show Heap Fetches above 0 just after the UPDATE, and 0 after VACUUM?
    #         a) the changed pages are no longer all-visible in the visibility map until VACUUM
    #         b) the UPDATE made the covering index invalid, and VACUUM builds it again in the background
    #         c) the new row versions reach the index only at the next CHECKPOINT, a few minutes later
    #         d) the UPDATE changed payee, and the index must now read that column in the table
    #         → ONE letter in quotes, e.g. "c"
    "L2-2.8": None,
    # L2-4.2a READ COMMITTED: what does T1's second SELECT show as Nadia's balance?
    #         → the balance in euros, digits only, no quotes, no € sign, e.g. 35
    "L2-4.2a": None,
    # L2-4.2b REPEATABLE READ: what does T1's second SELECT show as Nadia's balance?
    #         → the balance in euros, digits only, no quotes, no € sign, e.g. 35
    "L2-4.2b": None,
    # L2-4.3a READ COMMITTED, two read-then-write payments: Nadia's final balance
    #         → the balance in euros, digits only, no quotes, no € sign, e.g. 35
    "L2-4.3a": None,
    # L2-4.3b REPEATABLE READ: the SQLSTATE of T2's failed UPDATE
    #         → the 5-character SQLSTATE code, in quotes, e.g. "23505"
    "L2-4.3b": None,
    # L2-4.4a deadlock_timeout: how many seconds does PostgreSQL wait before it looks for a deadlock?
    #         → a whole number of seconds, no unit, no quotes, e.g. 5
    "L2-4.4a": None,
    # L2-4.4b How does the bank's application avoid this deadlock?
    #         a) raise deadlock_timeout, so that PostgreSQL waits long enough for the other one
    #         b) run both transfers at REPEATABLE READ, so each one works on its own snapshot
    #         c) lock both accounts in one fixed order, lowest account_id first, then update
    #         d) turn autocommit on, so that each UPDATE is committed before the next one starts
    #         → ONE letter in quotes, e.g. "a"
    "L2-4.4b": None,
    # L2-4.5  NOWAIT: the SQLSTATE of the error T2 gets at once
    #         → the 5-character SQLSTATE code, in quotes, e.g. "23505"
    "L2-4.5": None,
    # L2-4.6  ★ REPEATABLE READ: the total of Inès's two accounts after both COMMIT
    #         → the total in euros, a whole number (negative if below 0), no quotes, e.g. -15
    "L2-4.6": None,
}
