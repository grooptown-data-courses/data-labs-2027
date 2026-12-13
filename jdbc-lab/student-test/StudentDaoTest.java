import org.junit.jupiter.api.*;
import org.junit.jupiter.api.extension.AfterAllCallback;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.api.extension.ExtensionContext;
import org.junit.jupiter.api.extension.TestWatcher;
import org.postgresql.ds.PGSimpleDataSource;

import javax.sql.DataSource;
import java.io.IOException;
import java.lang.reflect.Constructor;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.time.LocalDate;
import java.util.*;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Lab 3, OPTIONAL self-test of YOUR DAO code (Exercises 9-12 and IV.2). Never graded.
 *
 * <p>How to use it (details: LAB-3-2027.md, Part II, "Test your DAO"):
 * <ol>
 *   <li>add JUnit to the pom.xml of your jdbc-dao project (snippet in student-test/README.md);</li>
 *   <li>copy this file, unchanged, to {@code src/test/java/StudentDaoTest.java} of that project;</li>
 *   <li>database running ({@code docker compose up -d --wait} in jdbc-lab/), then {@code mvn test} (or the green
 *       arrow of IntelliJ).</li>
 * </ol>
 *
 * <p>It finds your classes {@code Dept}, {@code Emp}, {@code DeptDAO}, {@code EmpDAO}, {@code DAOFactory} by name, in
 * any package, so it compiles before you have written them: a class you have not written yet is reported as
 * "skipped: not written yet", not as an error. The last line says {@code DAO self-test: x / 8 passed}.
 * It expects the names and shapes of the lab text: records with accessors ({@code dname()}, {@code mgr()},
 * {@code department()}; JavaBean getters such as {@code getDname()} are accepted too), {@code find(int)} returning an
 * {@code Optional}, {@code create/update/delete(T)}.
 * Every test puts the data back as it found it (Lab 1 data: 4 departments, 14 employees).
 * Settings: DB_URL / DB_USER / DB_PASSWORD (same defaults as the lab), {@code -Dlab.package=my.pkg} if your classes
 * are not found.
 */
@ExtendWith(StudentDaoTest.Summary.class)
@TestMethodOrder(MethodOrderer.MethodName.class)
class StudentDaoTest {

    static final String URL = env("DB_URL", "jdbc:postgresql://localhost:5432/isep");
    static final String USER = env("DB_USER", "isep");
    static final String PASSWORD = env("DB_PASSWORD", "isep");

    static DataSource ds;

    @BeforeAll
    static void connect() {
        PGSimpleDataSource d = new PGSimpleDataSource();
        d.setUrl(URL);
        d.setUser(USER);
        d.setPassword(PASSWORD);
        ds = d;
        try {
            assertEquals(4, count("SELECT count(*) FROM dept"), "DEPT should hold the 4 departments of Lab 1");
            assertEquals(14, count("SELECT count(*) FROM emp"), "EMP should hold the 14 employees of Lab 1");
        } catch (SQLException e) {
            fail("Lab 3 database not reachable at " + URL + " (start it with `docker compose up -d --wait` in "
                    + "jdbc-lab/, or set DB_URL): " + e.getMessage());
        }
    }

    // ================================================================== the tests (one per exercise or trap)

    @Test
    void ex09_deptIsARecordWithThreeFields() throws Exception {
        Object d = newDept(99, "TEST", "PARIS");
        assertEquals(99, ((Number) call(d, "deptno")).intValue(), "deptno()");
        assertEquals("TEST", call(d, "dname"), "dname()");
        assertEquals("PARIS", call(d, "loc"), "loc()");
        assertEquals(d, newDept(99, "TEST", "PARIS"),
                "two Dept with the same values should be equal: write Dept as a record (Exercise 9), it gives you equals() for free");
    }

    @Test
    void ex10_deptDaoFindsResearch() throws Exception {
        Object dao = deptDao(ds);
        Object research = find(dao, 20);
        assertNotNull(research, "find(20) should return the RESEARCH department");
        assertEquals("RESEARCH", call(research, "dname"));
        assertEquals("DALLAS", call(research, "loc"));
        assertNull(find(dao, 99), "find(99) should be empty: there is no department 99");
    }

    @Test
    void ex10_deptDaoCreateUpdateDelete() throws Exception {
        Object dao = deptDao(ds);
        try {
            assertTrue((Boolean) crud(dao, "create", newDept(99, "TEST", "PARIS")), "create(Dept 99) should return true");
            assertEquals("PARIS", call(find(dao, 99), "loc"), "after create, find(99) should see it");
            assertTrue((Boolean) crud(dao, "update", newDept(99, "TEST2", "LYON")), "update(Dept 99) should return true");
            assertEquals("LYON", call(find(dao, 99), "loc"), "after update, loc should be LYON");
            assertTrue((Boolean) crud(dao, "delete", newDept(99, "TEST2", "LYON")), "delete(Dept 99) should return true");
            assertNull(find(dao, 99), "after delete, find(99) should be empty");
        } finally {
            sql("DELETE FROM dept WHERE deptno = 99");
        }
        assertEquals(4, count("SELECT count(*) FROM dept"));
    }

    @Test
    void ex11a_empDaoFindsSmithWithHisDepartment() throws Exception {
        Object smith = find(empDao(ds), 7369);
        assertNotNull(smith, "find(7369) should return SMITH");
        assertEquals("SMITH", call(smith, "ename"));
        Object dept = call(smith, "department", "dept", "getDepartment", "getDept");
        assertNotNull(dept, "SMITH's department should be a Dept object built with DeptDAO, not null");
        assertEquals("RESEARCH", call(dept, "dname"));
        if (has(smith, "hiredate")) {
            assertEquals(LocalDate.of(1980, 12, 17), call(smith, "hiredate"), "hiredate (a LocalDate)");
        }
    }

    @Test
    void ex11b_kingHasNoManager() throws Exception {
        Object king = find(empDao(ds), 7839);
        assertNotNull(king, "find(7839) should return KING");
        assertNull(call(king, "mgr"),
                "KING's mgr is NULL in the table, so mgr() must be null. Trap (a) of Exercise 11: rs.getInt returns 0 "
                        + "for NULL; use rs.getObject or rs.wasNull()");
    }

    @Test
    void ex11c_managerChainUpToKing() throws Exception {
        Object e = find(empDao(ds), 7369);
        assertNotNull(e, "find(7369) should return SMITH");
        List<String> chain = new ArrayList<>();
        for (int i = 0; i < 6 && e != null; i++) {
            chain.add((String) call(e, "ename"));
            e = call(e, "mgr");
        }
        assertEquals(List.of("SMITH", "FORD", "JONES", "KING"), chain,
                "the managers should be built recursively with find(mgr): SMITH -> FORD -> JONES -> KING -> none");
    }

    @Test
    void ex12_factoryBuildsBothDaos() throws Exception {
        Class<?> f = cls("DAOFactory", "Exercise 12");
        Object factory = construct(f, ds);
        assertNotNull(factoryMethod(f, "DeptDAO"), "DAOFactory should have a method that returns a DeptDAO");
        assertNotNull(factoryMethod(f, "EmpDAO"), "DAOFactory should have a method that returns an EmpDAO");
        Object dao = factoryMethod(f, "EmpDAO").invoke(factory);
        assertEquals("SMITH", call(find(dao, 7369), "ename"), "the EmpDAO of the factory should work");
    }

    @Test
    void iv2_recursiveFindDoesNotDeadlockAPoolOfTwo() {
        Class<?> cfgClass = optional("com.zaxxer.hikari.HikariConfig");
        if (cfgClass == null) {
            Assumptions.abort("not written yet: HikariCP is not in your pom.xml (Exercise IV.1)");
        }
        assertTimeoutPreemptively(Duration.ofSeconds(60), () -> {
            Object cfg = cfgClass.getConstructor().newInstance();
            cfgClass.getMethod("setJdbcUrl", String.class).invoke(cfg, URL);
            cfgClass.getMethod("setUsername", String.class).invoke(cfg, USER);
            cfgClass.getMethod("setPassword", String.class).invoke(cfg, PASSWORD);
            cfgClass.getMethod("setMaximumPoolSize", int.class).invoke(cfg, 2);
            cfgClass.getMethod("setConnectionTimeout", long.class).invoke(cfg, 3000L);
            Class<?> poolClass = Class.forName("com.zaxxer.hikari.HikariDataSource");
            try (AutoCloseable pool = (AutoCloseable) poolClass.getConstructor(cfgClass).newInstance(cfg)) {
                Object dao = empDao((DataSource) pool);
                for (int i = 0; i < 50; i++) {
                    Object smith;
                    try {
                        smith = find(dao, 7369);
                    } catch (Exception ex) {
                        fail("find(7369) could not get a connection from a pool of 2 (" + ex + "). "
                                + "Trap (c) of Exercise 11: read the row and close the connection BEFORE recursing "
                                + "on the manager, otherwise each level of SMITH -> FORD -> JONES -> KING holds one.");
                        return;
                    }
                    Object king = call(call(call(smith, "mgr"), "mgr"), "mgr");
                    assertEquals("KING", call(king, "ename"));
                }
            }
        });
    }

    // ================================================================== finding YOUR classes by name

    static final Map<String, Class<?>> FOUND = new HashMap<>();

    /** Your class {@code simpleName}, in whatever package; aborts the test ("not written yet") when absent. */
    static Class<?> cls(String simpleName, String exercise) {
        Class<?> c = FOUND.computeIfAbsent(simpleName, StudentDaoTest::locate);
        if (c == null) {
            Assumptions.abort("not written yet: class " + simpleName + " (" + exercise + "). Written already? "
                    + "Run with -Dlab.package=<your package>");
        }
        return c;
    }

    static Class<?> locate(String simpleName) {
        String pkg = System.getProperty("lab.package");
        if (pkg != null && !pkg.isBlank()) {
            return optional(pkg + "." + simpleName);
        }
        // 1. the compiled classes of your project (Maven: target/classes, IntelliJ: out/, Gradle: build/)
        for (String root : List.of("target/classes", "out", "build/classes")) {
            Path base = Path.of(root);
            if (!Files.isDirectory(base)) continue;
            try (Stream<Path> files = Files.walk(base)) {
                Optional<Path> hit = files.filter(p -> p.getFileName().toString().equals(simpleName + ".class")).findFirst();
                if (hit.isPresent()) {
                    // out/production/<module>/com/isep/jdbc/X.class: try com.isep.jdbc.X after the build folders
                    List<String> parts = new ArrayList<>();
                    for (Path p : base.relativize(hit.get().getParent() == null ? base : hit.get().getParent())) {
                        if (!p.toString().isEmpty()) parts.add(p.toString());
                    }
                    for (int i = 0; i <= parts.size(); i++) {
                        String prefix = String.join(".", parts.subList(i, parts.size()));
                        Class<?> c = optional(prefix.isEmpty() ? simpleName : prefix + "." + simpleName);
                        if (c != null) return c;
                    }
                }
            } catch (IOException ignored) {
                // fall through to the usual packages
            }
        }
        // 2. the usual packages
        for (String p : List.of("com.isep.jdbc", "com.isep", "com.isep.jdbcdao", "com.isep.jdbc_dao", "com.isep.dao")) {
            Class<?> c = optional(p + "." + simpleName);
            if (c != null) return c;
        }
        return optional(simpleName);
    }

    static Class<?> optional(String name) {
        try {
            return Class.forName(name);
        } catch (ClassNotFoundException | NoClassDefFoundError e) {
            return null;
        }
    }

    // ================================================================== building and calling YOUR objects

    static Object newDept(int deptno, String dname, String loc) throws Exception {
        Class<?> d = cls("Dept", "Exercise 9");
        for (Constructor<?> k : d.getDeclaredConstructors()) {
            Class<?>[] t = k.getParameterTypes();
            if (t.length == 3 && (t[0] == int.class || t[0] == Integer.class) && t[1] == String.class && t[2] == String.class) {
                k.setAccessible(true);
                return k.newInstance(deptno, dname, loc);
            }
        }
        fail("Dept should have a constructor Dept(int deptno, String dname, String loc), as a record gives you");
        return null;
    }

    /** The DeptDAO: from your DAOFactory when it exists, else {@code new DeptDAO(dataSource)}. */
    static Object deptDao(DataSource source) throws Exception {
        Class<?> dao = cls("DeptDAO", "Exercise 10");
        Object fromFactory = fromFactory(source, "DeptDAO");
        return fromFactory != null ? fromFactory : construct(dao, source);
    }

    /** The EmpDAO: from your DAOFactory, else {@code new EmpDAO(dataSource)} or {@code new EmpDAO(dataSource, deptDao)}. */
    static Object empDao(DataSource source) throws Exception {
        Class<?> dao = cls("EmpDAO", "Exercise 11");
        Object fromFactory = fromFactory(source, "EmpDAO");
        if (fromFactory != null) return fromFactory;
        for (Constructor<?> k : dao.getDeclaredConstructors()) {
            Class<?>[] t = k.getParameterTypes();
            if (t.length == 2 && t[0].isAssignableFrom(DataSource.class) && t[1].getSimpleName().equals("DeptDAO")) {
                k.setAccessible(true);
                return k.newInstance(source, deptDao(source));
            }
        }
        return construct(dao, source);
    }

    static Object fromFactory(DataSource source, String daoName) throws Exception {
        Class<?> f = FOUND.computeIfAbsent("DAOFactory", StudentDaoTest::locate);
        if (f == null) return null;
        Method m = factoryMethod(f, daoName);
        return m == null ? null : m.invoke(construct(f, source));
    }

    static Method factoryMethod(Class<?> factory, String daoName) {
        for (Method m : factory.getMethods()) {
            if (m.getParameterCount() == 0 && m.getReturnType().getSimpleName().equals(daoName)) return m;
        }
        return null;
    }

    static Object construct(Class<?> c, DataSource source) throws Exception {
        for (Constructor<?> k : c.getDeclaredConstructors()) {
            if (k.getParameterCount() == 1 && k.getParameterTypes()[0].isAssignableFrom(DataSource.class)) {
                k.setAccessible(true);
                return unwrap(() -> k.newInstance(source));
            }
        }
        fail(c.getSimpleName() + " should have a constructor taking the DataSource (the DAO borrows a connection "
                + "from it for each operation)");
        return null;
    }

    /** {@code dao.find(id)}: an Optional (unwrapped here) or the object / null. */
    static Object find(Object dao, int id) throws Exception {
        Method m = method(dao.getClass(), "find", 1);
        if (m == null) fail(dao.getClass().getSimpleName() + " should have a method find(int id)");
        Object r = unwrap(() -> m.invoke(dao, id));
        return r instanceof Optional<?> o ? o.orElse(null) : r;
    }

    static Object crud(Object dao, String name, Object arg) throws Exception {
        for (Method m : dao.getClass().getMethods()) {
            if (m.getName().equals(name) && m.getParameterCount() == 1
                    && m.getParameterTypes()[0].isInstance(arg) && !m.isBridge()) {
                return unwrap(() -> m.invoke(dao, arg));
            }
        }
        fail(dao.getClass().getSimpleName() + " should have a method " + name + "(" + arg.getClass().getSimpleName() + ")");
        return null;
    }

    static Method method(Class<?> c, String name, int params) {
        for (Method m : c.getMethods()) {
            if (m.getName().equals(name) && m.getParameterCount() == params && !m.isBridge()) return m;
        }
        return null;
    }

    static boolean has(Object o, String accessor) {
        for (String n : withGetters(accessor)) if (method(o.getClass(), n, 0) != null) return true;
        return false;
    }

    /** {@code dname} → {@code dname, getDname, isDname}: record accessors first, then JavaBean getters. */
    static List<String> withGetters(String... names) {
        List<String> all = new ArrayList<>();
        for (String n : names) if (!all.contains(n)) all.add(n);
        for (String n : names) {
            if (n.startsWith("get") || n.startsWith("is") || n.isEmpty()) continue;
            String cap = Character.toUpperCase(n.charAt(0)) + n.substring(1);
            for (String g : new String[] {"get" + cap, "is" + cap}) if (!all.contains(g)) all.add(g);
        }
        return all;
    }

    /** The first accessor of {@code names} that exists on {@code o} (record style first, then getters). */
    static Object call(Object o, String... names) throws Exception {
        assertNotNull(o, "unexpected null while reading " + names[0] + "()");
        for (String n : withGetters(names)) {
            Method m = method(o.getClass(), n, 0);
            if (m == null) {
                try {
                    m = o.getClass().getDeclaredMethod(n);
                    m.setAccessible(true);
                } catch (NoSuchMethodException e) {
                    continue;
                }
            }
            Method found = m;
            return unwrap(() -> found.invoke(o));
        }
        fail(o.getClass().getSimpleName() + " should have an accessor " + names[0] + "()");
        return null;
    }

    @FunctionalInterface
    interface Call { Object run() throws Exception; }

    /** Show YOUR exception (e.g. an SQLException) instead of a reflection wrapper. */
    static Object unwrap(Call c) throws Exception {
        try {
            return c.run();
        } catch (InvocationTargetException e) {
            Throwable t = e.getCause();
            if (t instanceof Exception ex) throw ex;
            if (t instanceof Error err) throw err;
            throw e;
        }
    }

    // ================================================================== database helpers (data put back by each test)

    static int count(String query) throws SQLException {
        try (Connection c = ds.getConnection(); Statement st = c.createStatement(); ResultSet rs = st.executeQuery(query)) {
            rs.next();
            return rs.getInt(1);
        }
    }

    static void sql(String statement) throws SQLException {
        try (Connection c = ds.getConnection(); Statement st = c.createStatement()) {
            st.executeUpdate(statement);
        }
    }

    static String env(String key, String fallback) {
        String v = System.getenv(key);
        return v == null || v.isBlank() ? fallback : v;
    }

    // ================================================================== the progress line at the end

    /** Prints "DAO self-test: x / 8 passed …" then "DAO self-test: z% right · ✓ done | ✗ not done yet: …" at the end. */
    static class Summary implements TestWatcher, AfterAllCallback {
        final Map<String, String> result = new TreeMap<>();

        @Override public void testSuccessful(ExtensionContext ctx) { result.put(ctx.getDisplayName(), "✓"); }
        final Map<String, String> why = new HashMap<>();

        @Override public void testFailed(ExtensionContext ctx, Throwable t) { mark(ctx, "✗", t); }
        @Override public void testAborted(ExtensionContext ctx, Throwable t) { mark(ctx, "·", t); }

        void mark(ExtensionContext ctx, String sign, Throwable t) {
            result.put(ctx.getDisplayName(), sign);
            String msg = String.valueOf(t.getMessage()).lines().findFirst().orElse("");
            why.put(ctx.getDisplayName(), msg.length() > 160 ? msg.substring(0, 157) + "..." : msg);
        }

        @Override
        public void afterAll(ExtensionContext ctx) {
            long ok = result.values().stream().filter("✓"::equals).count();
            long ko = result.values().stream().filter("✗"::equals).count();
            long todo = result.values().stream().filter("·"::equals).count();
            StringBuilder out = new StringBuilder("\nLab 3, your DAO (optional self-test, never graded)\n");
            result.forEach((name, mark) -> {
                out.append("  ").append(mark).append(' ').append(name);
                if (why.containsKey(name)) out.append("  ").append(why.get(name));
                out.append('\n');
            });
            if (result.isEmpty()) out.append("  no test ran: read the error above (database not started?)\n");
            int total = Math.max(1, result.size());
            int filled = (int) (20 * ok / total);          // the bar fills with passed tests only
            out.append(String.format("DAO self-test: %d / %d passed [%s%s] · %d failed · %d not written yet%n",
                    ok, result.size(), "#".repeat(filled), "-".repeat(20 - filled), ko, todo));
            long pct = 100 * ok / total;                    // passed tests only; floor: 100% only when all pass
            if (!result.isEmpty() && ok == result.size()) {
                out.append(String.format("DAO self-test: %d%% right · ✓ done, your DAO passes every test%n", pct));
            } else {
                List<String> left = new ArrayList<>();
                if (ko > 0) left.add("fix the " + ko + " failed test" + (ko > 1 ? "s" : "") + " above (message next to "
                        + (ko > 1 ? "each" : "it") + ")");
                if (todo > 0) left.add("write the " + todo + " DAO class" + (todo > 1 ? "es" : "") + " or method"
                        + (todo > 1 ? "s" : "") + " not written yet (·)");
                if (left.isEmpty()) left.add("no test ran: read the error above");
                out.append(String.format("DAO self-test: %d%% right · ✗ not done yet: %s%n", pct, String.join("; ", left)));
            }
            System.out.println(out);
        }
    }
}
