# Lab 3: optional self-test of your DAO (JUnit)

`StudentDaoTest.java` runs **your** `Dept`, `DeptDAO`, `EmpDAO`, `DAOFactory` (Exercises 9–12) and your pool fix (IV.2)
against the lab database. Optional, never graded: it tells you whether your DAO works, the PDF and the oral check grade you.

## 1. Add JUnit to the `pom.xml` of your `jdbc-dao` project
```xml
<!-- inside <dependencies> -->
<dependency>
  <groupId>org.junit.jupiter</groupId><artifactId>junit-jupiter</artifactId><version>5.13.4</version>
  <scope>test</scope>
</dependency>

<!-- inside <build><plugins> (create <build><plugins> if your pom has none) -->
<plugin>
  <groupId>org.apache.maven.plugins</groupId><artifactId>maven-surefire-plugin</artifactId><version>3.5.4</version>
</plugin>
```

## 2. Copy the test, unchanged
`student-test/StudentDaoTest.java` → `jdbc-dao/src/test/java/StudentDaoTest.java` of your project (no package line needed).

## 3. Run it
Database running (in `jdbc-lab/`), then in your `jdbc-dao/` project:
```bash
docker compose up -d --wait    # in jdbc-lab/
mvn test                       # or the green arrow next to the class in IntelliJ
```
The end of the output lists the 8 tests (✓ passed, ✗ failed, · not written yet) and a line
`DAO self-test: x / 8 passed · f failed · t not written yet`, then on a new line `DAO self-test: z% right · ✓ done` (all 8 pass) or `✗ not done yet: …` (z counts passed tests only). A failed test says what was expected and which trap of Exercise 11 it is.

- It finds your classes **by name in any package**, so you can copy it on day one: what you have not written yet is
  *skipped* ("not written yet"), not a compile error. Classes not found although written? Give your package:
  ```bash
  mvn test -Dlab.package=com.example.lab3
  ```
- It expects the shapes of the lab text: records `Dept(deptno, dname, loc)` / `Emp(…, mgr, …, department)`,
  (getters such as `getDname()` / `getMgr()` are accepted too, but only a record passes the `equals()` check of `ex09`),
  `find(int)` returning an `Optional`, `create/update/delete(T)` returning `boolean`, DAOs built from a `DataSource`
  (or from `DAOFactory`).
- It writes only department 99 and deletes it again; every test leaves the 4 departments and 14 employees as they were.
- Another port or database: `DB_URL=jdbc:postgresql://localhost:5433/isep mvn test` (also `DB_USER`, `DB_PASSWORD`).
- `iv2_…` needs HikariCP in your pom (Exercise IV.1): it runs 50 `find(7369)` on a pool of **2** connections. If your
  `find` keeps its connection while it recurses on the manager, it fails after ≈ 3 s with trap (c) of Exercise 11.

Database down: every test fails with "Lab 3 database not reachable", start it first.
