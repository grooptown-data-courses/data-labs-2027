# Session 13: Apache Spark in Python (PySpark), then Spark in your project

**ISEP, Big Data / Data management, session 13 (3 h).** Spark 4.3.0 through PySpark 4.3.0, Python 3.11+ and Java 17, in a Python virtual environment on your laptop (the same setup as the rest of the course's Python labs). A Docker route exists if your laptop refuses (Part 0).

By the end of the session you can:
1. explain what Spark does when you call an action (jobs, stages, tasks), using the Spark UI as evidence;
2. read a physical plan, find the shuffles in it, say when caching helps, and say what a Python UDF costs;
3. change a join strategy and show the before/after in the plan;
4. replace one step of your project with a Spark job run by `spark-submit`: `formatted` layer in, `usage` layer (Parquet) out, then query it with Spark SQL.

| Part | What | Time |
|---|---|---|
| 0 | Start Spark, check the data | 10 min |
| 1 | PySpark on the Vélib' data: RDD, DataFrame, Python UDF vs Column, SQL, UI, shuffle, cache, one optimisation | 80 min |
| | break | 10 min |
| 2 | Your project's Spark step: `formatted` → `usage`, run with `spark-submit`, checked, queried | 70 min |
| | Wrap-up: what goes in your project report | 10 min |

The data is the Vélib' feed of your project (Episodes V and VII of the Airflow lab): every 5 minutes, the status of 200 Paris stations (bikes, free docks, open or not), for two days, **already converted to the `formatted` layer by the pandas code of Episode VII**. It looks exactly like what your own DAG writes in `~/datalake/formatted/velib/`. (`formatted` = the `fmt` layer of the data lake deck.)

**How every step reads.** Each step below gives, in this order:
- **Goal:** what we want to know or build, and why, in one sentence;
- **New words:** the terms the step uses for the first time, one line each (skip the line if you already know them);
- **Do:** what to type, paste or fill in;
- **You should see:** the output that tells you it worked. If you do not get it, ask before moving on.

The questions marked **Q** come after the commands they need; their answers are not given in "You should see" (that is your work).

---

## Part 0. Start (10 min)

**Goal.** Have Spark running on your laptop with the two days of Vélib' data unzipped, so that the session starts with Spark, not with installs.

**New words.**
- **venv:** a private Python folder (`.venv/`) for this lab, so that its packages do not mix with your other projects.
- **PySpark:** the Python package of Spark; it contains Spark itself, so `pip install` is the whole install.
- **JDK (Java Development Kit):** Spark runs on the Java virtual machine (JVM); Spark 4 needs Java 17 or 21.
- **Spark UI:** the web page of your running Spark session (http://localhost:4040), where every job, stage and task is shown.

**Do.** **One week before the session** (at home, on a good network: about 500 MB to download, which fails on the school Wi-Fi when 60 students do it at once), from this `student/` folder. `check_env.py` must say `READY` before you come; if it does not, send its output to your teacher the same week:

**Python first** (3.11 to 3.14; 3.12 is best): check the version and create the venv *before* any `pip install`:
```bash
python3 --version                                   # must print 3.11 or newer (macOS stock /usr/bin/python3 is 3.9: brew install python@3.12)
python3 -m venv .venv && source .venv/bin/activate  # older python3? python3.12 -m venv .venv · Windows: py -3.12 -m venv .venv; .venv\Scripts\Activate.ps1
python -c "import sys; v = sys.version_info; print('Python', sys.version.split()[0], 'OK' if v >= (3, 11) else 'TOO OLD: delete .venv, recreate it with python3.12'); sys.exit(v < (3, 11))"
pip install -r requirements.txt             # PySpark 4.3.0 (it contains Spark itself), pandas, pyarrow: ~500 MB download, ~700 MB on disk
unzip ../dataset/velib-formatted-lake.zip -d data   # -> data/datalake/formatted/velib/{StationStatus,StationInformation}/<day>/
python tools/check_env.py                   # must end with READY
```

Spark runs on the **Java** virtual machine: you also need a **JDK 17** (Temurin from adoptium.net, or `brew install --cask temurin@17`, or `sudo apt install openjdk-17-jdk`). Every command of this sheet runs in a terminal where the venv is **activated** (`(.venv)` in the prompt).

If `check_env.py` says `FAIL`, it prints the fix under the line. The usual ones:
- **Java**: `java -version` says 11 or 16, or "not found". Spark 4 needs 17 (21 also works). Install JDK 17 and point `JAVA_HOME` at it (macOS: `export JAVA_HOME=$(/usr/libexec/java_home -v 17)`; Linux: `export JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64`), then open a new terminal. If `JAVA_HOME` is set, Spark uses it and ignores the `java` of your PATH.
- **`PYSPARK_PYTHON`**: Spark starts separate Python processes (the "Python workers") to run your Python functions. If they use another Python than your venv (another version, no pyspark), you get `PYTHON_VERSION_MISMATCH` or `ModuleNotFoundError` inside a task. The lab scripts set `PYSPARK_PYTHON` to the venv's Python; if you exported it yourself, unset it.
- **Versions**: the `pyspark` package **is** Spark: the version you install is the version you run. A `SPARK_HOME` left by an older Spark install makes PySpark start that other Spark instead: unset it. Use the versions of `requirements.txt` (other versions give other plans and numbers than this sheet).
- **Windows**: the simplest route is **WSL 2** (Ubuntu): do everything above inside the WSL terminal, with this folder in your WSL home (`~/`), not under `/mnt/c/`. Native Windows needs `winutils.exe` and `HADOOP_HOME` to write files (Part 2); this was not tested for this lab, so prefer WSL 2.
- **Still stuck**: the Docker route (one container with Python 3.12, Java 17 and the same `requirements.txt`; the first command builds the image from the `Dockerfile` of this folder, about 1 GB to download, do it at home): `docker compose run --rm --service-ports spark python3 tools/check_env.py` must end with `READY`. Then replace `python` by `docker compose run --rm --service-ports spark python3` in the commands below (and use `docker compose run --rm --service-ports shell` for the shell). On Linux, `export LAB_USER="$(id -u):$(id -g)"` first, so that Spark can write into `data/`. Or open the lab in **GitHub Codespaces** from the student repository: same commands, in the browser.

In class, start the shell of Part 1:

```bash
python -i tools/shell.py
```

After a few seconds you get the Python prompt `>>>`, with `spark`, `sc`, `F` (= `pyspark.sql.functions`), `lake` and a small `timed()` helper ready. Open **http://localhost:4040** in your browser: this is the **Spark UI** of your session. Keep it open next to the terminal for the whole of Part 1.

> **Pasting into the Python prompt.** Paste one block at a time. A block that defines a function (`def …:` or `@F.udf`) must be followed by an **empty line** before the next statement: press Enter once more after pasting it. The long chains of this sheet are wrapped in parentheses so that they paste as one statement. To quit, type `exit()`; your variables are lost when you quit.

**You should see.** At home: `check_env.py` ends with `READY` (one `OK` line per check, among them `dataset unzipped in data/datalake (570 StationStatus + 2 StationInformation Parquet files, expected 570 + 2)`). In class: the shell prints `Spark 4.3.0 ready (master local[4]). Spark UI: http://localhost:4040`, then the `>>>` prompt, and the Spark UI page opens with an empty **Jobs** tab.

---

## Part 1. Spark in Python (80 min)

For every step: **predict first** (write your guess in your notes), then run, then check in the UI. The questions marked **Q** go in your report.

**Check yourself as you go.** Write the key fact of each **Q** (a number, a letter or a name) in `my_answers.py`. Each question in `my_answers.py` ends with a **`→` line that says the exact answer format** (one letter in quotes, a whole number without quotes, a name or a time in quotes…) with an example that is never the answer; the same `→` line sits under each **Q** below. Then run `python tools/check.py 1` (instant, no Spark): ✓ / ✗ with a hint per question, `Part 1: x / y checks right · …` and, on a new line, `Part 1: z% right · ✓ done` or `✗ not done yet: …` (z counts right answers only). In Part 2, `python tools/check.py` also runs `tools/check_part2.py` on your job's output and gives the overall progress. The full explanations still go in your report, in your own words.

### 1.1 RDDs: lazy transformations, actions, tasks (15 min)

**Goal.** See in the Spark UI what Spark really runs when you ask for a result, so that you can read jobs, stages and tasks in the rest of the course.

**New words.**
- **RDD (resilient distributed dataset):** Spark's low-level collection, cut into **partitions**; you will rarely write them, but every DataFrame runs as RDDs underneath. That is what you see in the UI.
- **Transformation** (`map`, `filter`, `reduceByKey`…): describes a new RDD from another one; Spark only records it in the **lineage** (the recipe of the RDD).
- **Action** (`collect`, `count`, `take`…): asks for a result; it starts a **job**.
- **Job / stage / task:** one action = one job; a job is cut into **stages**; a stage runs one **task** per partition.
- **Shuffle:** moving rows between partitions so that rows with the same key meet in the same place (here: `reduceByKey`).

**Do.** Paste the first block, look at the **Jobs** tab, then go on:

```python
numbers = sc.parallelize(range(1, 11))
doubled = numbers.map(lambda x: x * 2)
big_ones = doubled.filter(lambda x: x > 4)
```

**Q1.** Look at the **Jobs** tab. How many jobs ran? Why?
→ `Q1` in `my_answers.py`: *a whole number, digits only, no quotes, e.g. 1234*

```python
big_ones.collect()
big_ones.getNumPartitions()
print(big_ones.toDebugString().decode())
```

**Q2.** Now how many jobs, stages and **tasks**? (Click the job, then the stage.) Where does the number of tasks come from? Hint: the shell runs with `local[4]`. Why is there only one stage for a `map` followed by a `filter`? (In the lineage, PySpark shows the two Python lambdas as one `PythonRDD`: it runs them together, in the same Python worker.)

- `Q2` → *a whole number, digits only, no quotes, e.g. 1234*
- `Q2b` → *ONE letter in quotes, e.g. "c"*

Now a word count on the station names. A `reduceByKey` has to bring every occurrence of the same word to the same place: a **shuffle**.

```python
import re
names = spark.read.parquet(f"{lake}/formatted/velib/StationInformation/20261116").select("name").rdd.map(lambda row: row.name)
word_counts = (names
  .flatMap(lambda name: re.split(r"[\W_]+", name.lower()))
  .filter(lambda word: word != "")
  .map(lambda word: (word, 1))
  .reduceByKey(lambda a, b: a + b))
word_counts.takeOrdered(10, key=lambda wn: (-wn[1], wn[0]))
print(word_counts.toDebugString().decode())
```

**Q3.** How many stages does the `takeOrdered` job have? Find the line of `toDebugString` where the indentation changes (`+-`): what is there, and why is that where a stage ends? What is the most frequent word in Paris station names?

- `Q3` → *a whole number, digits only, no quotes, e.g. 1234*
- `Q3b` → *one word in quotes, as it appears in the word-count result, e.g. "gare"*

**You should see.** `big_ones.collect()` returns `[6, 8, 10, 12, 14, 16, 18, 20]` and the lineage starts with `PythonRDD` over `ParallelCollectionRDD`. `takeOrdered` returns 10 `(word, count)` pairs, the first one with count 45, and its lineage shows one `+-` line. (Python may print `UserWarning: Please install psutil…`: harmless.)

### 1.2 DataFrames, and what a Python function costs (15 min)

**Goal.** Read a whole entity of your lake as a DataFrame, check that its numbers make sense, and measure what it costs to filter it with a Python function instead of a Spark expression.

**New words.**
- **DataFrame:** a table of named, typed columns spread over partitions; Spark's optimiser (**Catalyst**) can read and rewrite every Column expression in it.
- **Schema:** the list of columns and types; a Parquet file stores its own schema, so Spark declares nothing.
- **UDF (user-defined function):** your own Python function used as a column; Spark cannot look inside it.
- **Python worker:** a separate Python process that Spark starts to run your Python code, next to the JVM.
- **Pushed filter (predicate pushdown):** a filter that Spark hands to the Parquet reader, so that rows are skipped while reading.
- **Arrow / pandas UDF:** a UDF that receives whole column batches (Apache Arrow format) instead of one pickled row at a time.

**Do.** Your project lake is organised as `<layer>/<group>/<entity>/<day>/`. Read the whole `StationStatus` entity, all days:

```python
status = spark.read.option("recursiveFileLookup", "true").parquet(f"{lake}/formatted/velib/StationStatus")
status.printSchema()
status.count()
len(status.inputFiles())
status.rdd.getNumPartitions()
```

**Q4.** The schema comes from the Parquet files that pandas wrote: you declared nothing. Which type did `fetched_at` get? There are 570 files (one per call of the API). Predict the number of tasks of the scan, then check `getNumPartitions()` and the Stages tab. Why is it much less than 570? (Spark packs small files together: see `spark.sql.files.maxPartitionBytes` and `spark.sql.files.openCostInBytes` in the [Spark SQL performance tuning guide](https://spark.apache.org/docs/latest/sql-performance-tuning.html).)

- `Q4` → *the type name in quotes, as printSchema() writes it, e.g. "string"*
- `Q4b` → *a whole number, digits only, no quotes, e.g. 1234*

```python
(status.groupBy(F.to_date("fetched_at").alias("day"))
  .agg(F.count(F.lit(1)).alias("rows"), F.countDistinct("fetched_at").alias("polls"), F.countDistinct("station_id").alias("stations"))
  .orderBy("day").show())
```

**Q5.** 200 stations × 288 polls (one every 5 minutes) = 57,600 rows per day. Do you get that? Explain both numbers.

- `Q5` → *a whole number, digits only, no quotes, e.g. 1234*
- `Q5b` → *a whole number, digits only, no quotes, e.g. 1234*

Now the same filter written twice: once as a **Python function** (a UDF, user-defined function), once as a **Column expression**.

```python
@F.udf(returnType="boolean", useArrow=False)
def is_empty(bikes, renting):
    return bikes == 0 and renting == 1

empty_udf = status.filter(is_empty("num_bikes_available", "is_renting"))
empty_col = status.filter((F.col("num_bikes_available") == 0) & (F.col("is_renting") == 1))
empty_udf.count()
empty_col.count()
empty_udf.explain()
empty_col.explain()
```

Then the cost, on 10 million generated rows (the Vélib' data is too small to see it):

```python
big = spark.range(10_000_000)
div7_python = F.udf(lambda x: x % 7 == 0, "boolean", useArrow=False)
div7_arrow = F.udf(lambda x: x % 7 == 0, "boolean")
div7_pandas = F.pandas_udf(lambda s: s % 7 == 0, "boolean")
for name, cond in [("Python UDF", div7_python("id")), ("Arrow UDF", div7_arrow("id")),
                   ("pandas UDF", div7_pandas("id")), ("Column", F.col("id") % 7 == 0)]:
    _ = big.filter(cond).count()                    # warm-up: starts the Python workers
    print(name); _ = timed(big.filter(cond).count)

```

**Q6.** Same count, different plans. (a) Compare `PushedFilters:` in the two plans of the Vélib' filter, and find the `BatchEvalPython` operator. Why can Spark push the Column filter into the Parquet reader and not the UDF? (b) Rank the four timings. A UDF moves every row out of the JVM to a Python worker and back: what do the Arrow and pandas versions change in that trip, and what do they not change? (c) When is a Python UDF still worth it? What should you look for first in `pyspark.sql.functions`? (Since PySpark 4, a plain `@F.udf` is Arrow-optimised by default: `spark.conf.get("spark.sql.execution.pythonUDF.arrow.enabled")`.)

- `Q6a` → *ONE letter in quotes, e.g. "c"*
- `Q6b` → *one of the four names above, in quotes, e.g. "Arrow UDF"*
- `Q6c` → *ONE letter in quotes, e.g. "a"*

**You should see.** A schema of 11 columns, starting with `station_id: long`; `status.count()` = **114000**; `len(status.inputFiles())` = **570**. The per-day table has 2 rows (2026-11-16 and 2026-11-17), 200 stations each. Both Vélib' filters count **5812** rows, and the two `explain()` plans differ. The loop prints the four names, each followed by `Time taken: … ms`; the exact times depend on your laptop.

### 1.3 Spark SQL (15 min)

**Goal.** Query the same data in plain SQL, find the duplicates your DAG stores, and write the first query of your `usage` layer.

**New words.**
- **Temporary view:** a SQL name given to a DataFrame for this session only (`createOrReplaceTempView`); nothing is written to disk.
- **Business key:** the columns that identify one fact in the real world, here one station at one poll: (`station_id`, `fetched_at`).

**Do.** Give the DataFrame a SQL name, then use plain SQL:

```python
status.createOrReplaceTempView("station_status")
spark.sql("""
  SELECT COUNT(*) AS all_rows, COUNT(DISTINCT station_id, fetched_at) AS distinct_station_polls
  FROM station_status""").show()
```

**Q7.** The two numbers differ. Look at the file names in `data/datalake/formatted/velib/StationStatus/20261116/` (`_retry`) to explain why. Your project has the same problem.
→ `Q7` in `my_answers.py`: *a whole number, digits only, no quotes, e.g. 1234*

Clean view: one row per station and per poll, and no impossible counts:

```python
spark.sql("""
  CREATE OR REPLACE TEMP VIEW station_poll AS
  SELECT DISTINCT station_id, fetched_at, num_bikes_available, num_docks_available, is_renting
  FROM station_status
  WHERE num_bikes_available >= 0 AND num_docks_available >= 0""")
```

**Q8.** Write the query **"the 5 stations most often empty"** on `station_poll`. Count open stations only (`is_renting = 1`). Columns: `station_id`, `polls`, `empty_polls`, `empty_pct` (rounded to 1 decimal). Order by `empty_pct` descending, then `station_id`. **Keep this query: it is blank 2 of Part 2.** (Expected first row: `20636368032 | 558 | 128 | 22.9`.)
→ `Q8` in `my_answers.py`: *the station_id, digits only, no quotes, e.g. 12345678*

**You should see.** The first query prints one row whose `all_rows` is **114000** and whose second number is smaller. `CREATE OR REPLACE TEMP VIEW` prints nothing (a view is only a name). Your Q8 query returns **5 rows**, the first one `20636368032 | 558 | 128 | 22.9`.

### 1.4 Shuffles and caching (20 min)

**Goal.** Find the shuffles in a physical plan, see how Spark 4 shrinks them at run time, and measure when keeping a result in memory pays off.

**New words.**
- **Physical plan:** what Spark will really run, printed by `explain()`; read it from the bottom (the file scan) up.
- **`Exchange`:** a shuffle in the plan; `200` is the default number of partitions after a shuffle (`spark.sql.shuffle.partitions`).
- **AQE (Adaptive Query Execution):** Spark 4 runs a query stage by stage and re-plans after each shuffle, using the real sizes.
- **Cache:** `cache()` asks Spark to keep a result in memory the next time it is computed; it is lazy, like a transformation.

**Do.** Ask for the plan first, then run the query and ask again:

```python
by_hour = spark.sql("""
  SELECT HOUR(fetched_at) AS hour, COUNT(*) AS rows
  FROM station_poll WHERE is_renting = 1 GROUP BY HOUR(fetched_at) ORDER BY hour""")
by_hour.explain()
```

**Q9.** Read the plan from the **bottom up**. Each `Exchange` is a shuffle. How many are there, and which part of the query causes each one (`DISTINCT`, `GROUP BY`, `ORDER BY`)? They say `200`: that is `spark.sql.shuffle.partitions`.
→ `Q9` in `my_answers.py`: *a whole number, digits only, no quotes, e.g. 1234*

```python
by_hour.collect()
by_hour.explain()
```

**Q10.** Open the **SQL / DataFrame** tab, then the last query. Spark 4 runs with **Adaptive Query Execution** (AQE): one query is split into *query stages*, and you see **several small jobs** in the Jobs tab for one `collect()`. How many tasks did the stages after a shuffle really run: 200? Find `AQEShuffleRead coalesced` in the final plan (`isFinalPlan=true`, in the SQL tab or in the second `explain()`) and explain it.
→ `Q10` in `my_answers.py`: *ONE letter in quotes, e.g. "c"*

*Rule for the rest of the course: for DataFrames and SQL, read the **SQL / DataFrame** tab. The Jobs tab is for RDDs.*

Caching: `station_poll` is recomputed from the files every time you use it.

```python
polls_df = spark.table("station_poll")
timed(polls_df.count)
timed(polls_df.count)
polls_df.cache()
timed(polls_df.count)
timed(polls_df.count)
spark.sql("SELECT HOUR(fetched_at) AS hour, COUNT(*) AS rows FROM station_poll GROUP BY 1").explain()
```

**Q11.** Explain the four times. Why is the third run the slowest? Open the **Storage** tab: what is cached, how many partitions, how much memory? In the last plan, what replaced `FileScan parquet`? (A new query is needed: `by_hour` keeps the plan it was given before the cache existed.) Give one case in your project where you would cache, and one where caching is useless.
→ `Q11` in `my_answers.py`: *ONE letter in quotes, e.g. "c"*

Then clean up before 1.5, so that the cache does not change the plans you are about to compare:

```python
spark.catalog.clearCache()
```

**You should see.** The first `explain()` starts with `AdaptiveSparkPlan isFinalPlan=false`; `by_hour.collect()` returns **24 rows** (hours 0 to 23); the second `explain()` says `isFinalPlan=true`. The four `timed` runs all count **111582** rows (one `Time taken: … ms` line each; your times differ from your neighbour's). The **Storage** tab lists one cached entry after run 3, and the last plan no longer starts from the same scan as before (that is Q11).

### 1.5 One optimisation, with the before/after plan (15 min)

**Goal.** Change the way Spark joins two tables and prove the gain with the plan before and after, as you will in your project report.

**New words.**
- **Sort-merge join:** both tables are shuffled on the join key and sorted, then merged; it works for any size.
- **Broadcast hash join:** the small table is copied whole to every executor, so the big table is joined where it is, without a shuffle.
- **`F.broadcast(df)`:** a hint that asks Spark to broadcast `df`.
- **Anti join (`left_anti`):** keeps the rows of the left table that have **no** match on the right.

**Do.** Join the polls with the station reference table to get the station names. The station table is small (about 200 rows), so Spark broadcasts it automatically. To see what happens with a big table, switch automatic broadcasting **off**:

```python
spark.conf.set("spark.sql.autoBroadcastJoinThreshold", "-1")
stations = spark.read.parquet(f"{lake}/formatted/velib/StationInformation/20261116").select("station_id", "name", "capacity")
def emptiest(st):
    return (spark.table("station_poll").filter(F.col("is_renting") == 1).join(st, "station_id")
            .groupBy("station_id", "name", "capacity")
            .agg(F.round(F.avg(F.when(F.col("num_bikes_available") == 0, 1).otherwise(0)) * 100, 1).alias("empty_pct"))
            .orderBy(F.col("empty_pct").desc(), "station_id").limit(3))

before = emptiest(stations)
timed(lambda: before.show(truncate=False))
before.explain()
```

**BEFORE.** Find the join operator in the plan. Count the `Exchange hashpartitioning(station_id...)` and the `Sort` under it. Both sides of the join are shuffled and sorted: that is a **sort-merge join**.

```python
after = emptiest(F.broadcast(stations))
timed(lambda: after.show(truncate=False))
after.explain()
spark.conf.unset("spark.sql.autoBroadcastJoinThreshold")
spark.conf.get("spark.sql.autoBroadcastJoinThreshold")
```

**AFTER.** **Q12.** Which join now? What happened to the shuffle of the big side? Put the two relevant plan fragments side by side in your report and explain the gain in one sentence. What is the default threshold, and why does Spark not broadcast everything?

- `Q12` → *the operator name in quotes, as explain() prints it, e.g. "HashAggregate"*
- `Q12b` → *a whole number of MB, no unit, no quotes, e.g. 64*

**Q13.** Station `102343591` was 3rd in Q8, but it is not in this top 3. Where did it go? (`spark.table("station_poll").join(stations, ["station_id"], "left_anti").select("station_id").distinct().show()`.) Which kind of join keeps it? You need the answer in Part 2.
→ `Q13` in `my_answers.py`: *one word in quotes, lower case, e.g. "inner"*

**You should see.** `before.show()` and `after.show()` print the **same 3 rows**, the first one `20636368032 | Victor Cousin - Cujas | 19 | 22.9`. The BEFORE plan contains `SortMergeJoin`; the AFTER plan has another join operator (that is Q12). The last line prints a size in bytes. The `left_anti` query prints a short list of station ids.

Type `exit()`.

---

## Part 2. Spark in your project: `formatted` → `usage` (70 min)

Until now, your DAG goes `raw` → `formatted` with pandas. Your **combine** step (Episode VIII of the Airflow lab) builds the `usage` layer that Elasticsearch indexes. Now you turn it into a **Spark application run with `spark-submit`**. This is the real deployment mode: the same `combine_velib.py` runs on a laptop with `--master local[4]` and on a cluster with a cluster URL, and nothing in the code changes. (Episode VIII §3 of the Airflow lab ran Spark *inside* the Airflow task, with two tables; this job is the standalone version, with the third table the project grid asks for.)

The job reads **one day** of `formatted/velib/StationStatus` and `StationInformation` and writes three entities:

| `usage/velibAnalysis/…/<day>/` | Content | From |
|---|---|---|
| `StationsMostOftenEmpty` | the 10 stations most often without bikes (Q8) | Episode VIII |
| `OccupancyByHour` | per hour: polls, % of docks used by bikes, % of empty stations | Episode VIII |
| `StationDailyReport` | one row per station: name, capacity, % empty, % full, average bikes, `known_station` | **new: the JOIN the project grid asks for** |

### 2.1 Fill the blanks (35 min)

**Goal.** Turn the queries of Part 1 into one Spark application that writes the three `usage` entities of a day, so that your DAG can run it.

**New words.**
- **`spark-submit`:** the command that runs a Spark application from a file, on a laptop (`--master local[4]`) or on a cluster.
- **Blank:** a `raise NotImplementedError("BLANK n …")` line of the starter that you replace with your code.
- **Idempotent:** running the task twice for the same day gives the same result as running it once (no error, no duplicate).
- **`coalesce(n)`:** reduces the number of partitions without a shuffle, here to write one Parquet file per folder.

**Do.** Open `combine_velib.py` in your editor. Every blank is a `raise NotImplementedError("BLANK n …")`: the job runs up to the first blank you have not filled, and the error names it. Replace the whole `raise` line with your code, then run the job again.

```bash
python tools/run_job.py 20261116
```

`run_job.py` prints the `spark-submit` command it runs; you could type it yourself:
`spark-submit --master local[4] --driver-memory 2g combine_velib.py data/datalake 20261116`.
Python has no compile step: a typo in blank 4 shows up only when the job reaches blank 4, after the work of blanks 1–3. `python -m py_compile combine_velib.py` catches syntax errors in one second, before you start Spark.

| Blank | What | Where you saw it |
|---|---|---|
| 1 | read the two Parquet folders, register the views `station_status` and `station_information` | 1.2, 1.3 |
| 2 | the "most often empty" query, `LIMIT 10` | Q8 |
| 3 | the hour-by-hour query (follow the comment; `NULLIF` avoids a division by zero) | 1.4 |
| 4 | the join that **keeps** unknown stations, broadcasting the small side, plus `known_station` and `day` | 1.5, Q13 |
| 5 | `write`: one Parquet file per folder, and a second run for the same day must **replace** the folder | `coalesce`, `mode(...)` |

Why blank 5 matters: Airflow retries a failed task. A job that fails because "the path already exists" can never be retried. Rerunning a task must give the same result: the task must be **idempotent**.

**You should see.** Before you fill anything, the job stops with `NotImplementedError: BLANK 1: read the formatted layer and register the two temp views`. After each blank, the error names the next one. When all five are filled, `run_job.py 20261116` ends without a traceback and `data/datalake/usage/velibAnalysis/` holds the three folders of the table above.

### 2.2 Run both days and check (10 min)

**Goal.** Prove that your job gives the reference numbers on both days and that a second run of the same day still works.

**Do.**

```bash
python tools/run_job.py 20261116
python tools/run_job.py 20261117
python tools/check_part2.py
ls -R data/datalake/usage
```

`check_part2.py` compares what you wrote with the reference numbers. Each `FAIL` line says which blank to look at. Go on when it prints `Part 2 (job output): 100% right · ✓ done` (the percentage counts right checks only: one `FAIL` and it says `✗ not done yet`). Then rerun one day: it must still pass (blank 5). It ends with a progress line (`Part 2 (job output): x / y checks passed`); `python tools/check.py 2` gives the same plus Q14–Q16.

**You should see.** For each day, one `OK` line per check: three folders with one Parquet file each, `10 rows` in `StationsMostOftenEmpty`, `24 rows (hours 0 to 23)` in `OccupancyByHour`, `199 stations (open ones)` on 2026-11-16 and `196` on 2026-11-17, `2 stations unknown to the reference file (name null)` on each day; then `Part 2 (job output): 100% right · ✓ done`. `ls -R` shows one `<day>/` folder per entity and per day.

### 2.3 Query the usage layer with Spark SQL (15 min)

**Goal.** Answer three questions of a dashboard user straight from the `usage` Parquet files, in SQL only.

**New words.**
- **Self-join:** joining a table with itself under two names (`d1`, `d2`), here to put two days of one station side by side.
- **`input_file_name()`:** a Spark SQL function that gives the path of the file each row was read from.
- **Window function (`RANK() OVER (PARTITION BY … ORDER BY …)`):** ranks rows inside each group without collapsing them, unlike `GROUP BY`.

**Do.** The `usage` layer is what your dashboards read. Spark SQL can query Parquet folders directly, without loading them into a database. Start the shell again: `python -i tools/shell.py`.

```python
usage = f"{lake}/usage/velibAnalysis"
spark.sql(f"""CREATE OR REPLACE TEMP VIEW station_daily_report USING parquet
              OPTIONS (path '{usage}/StationDailyReport', recursiveFileLookup 'true')""")
spark.sql("SELECT day, COUNT(*) AS stations, SUM(polls) AS polls FROM station_daily_report GROUP BY day ORDER BY day").show()
```

Then write, in SQL only:
- **Q14.** The stations that were empty more than 15% of the time on **both** days, with their name and both percentages (5 rows). Hint: join the table with itself on `station_id`, with `d2.day = d1.day + 1`.
  → `Q14` in `my_answers.py`: *a whole number, digits only, no quotes, e.g. 1234*
- **Q15.** The emptiest hour of each day, from `OccupancyByHour`. This folder has no `day` column, so you need a trick to know which day folder a row comes from: look up `input_file_name()`. Use a window function (`RANK() OVER (PARTITION BY … ORDER BY …)`).
  → `Q15` in `my_answers.py`: *the hour as a whole number from 0 to 23, no quotes, e.g. 14 for 14:00-14:59*
- **Q16.** The stations unknown to the reference file, per day. Who should you tell about them in a real company, and why is a LEFT join right in the job?
  → `Q16` in `my_answers.py`: *a whole number, digits only, no quotes, e.g. 1234*

**You should see.** The first query prints 2 rows: `2026-11-16 | 199 | 57101` and `2026-11-17 | 196 | 53111`. Q14 returns **5 rows**; Q15 returns one row per day, or more when two hours tie; Q16 returns a few rows per day.

### 2.4 Plug it into your DAG (10 min, finish at home)

**Goal.** Make your Airflow DAG run the Spark job for the day of each run, so that retries and backfills work.

**New words.**
- **`BashOperator`:** an Airflow task that runs one shell command.
- **Logical date / `run_after`:** the day a DAG run stands for; a run started with the *Trigger* button has no logical date in Airflow 3, only `run_after`.
- **Backfill:** running the DAG again for past days.

**Do.** In your DAG, the combine task becomes a call to `spark-submit`. If Airflow runs on your laptop (`airflow standalone`) and your lake is `~/datalake`:

```python
from airflow.providers.standard.operators.bash import BashOperator   # Airflow 3 path

combine_velib = BashOperator(
    task_id="combine_velib_spark",
    # the day of the run, e.g. 20261116: the job processes exactly that day.
    # A manual run (Trigger button) has no logical date in Airflow 3, so fall back to run_after
    bash_command=(
        "cd /path/to/student && "
        ".venv/bin/spark-submit --master 'local[4]' --driver-memory 2g "
        "combine_velib.py $HOME/datalake "
        "{{ (dag_run.logical_date or dag_run.run_after).strftime('%Y%m%d') }}"
    ),
    # Spark needs Java 17, and its Python workers must be the lab venv (not Airflow's Python)
    env={"JAVA_HOME": "/path/to/jdk-17", "PYSPARK_PYTHON": "/path/to/student/.venv/bin/python"},
    append_env=True,
)
```

Check the job on your own lake first, outside Airflow:
`LAKE=$HOME/datalake python tools/run_job.py <a day you have>`.

**You should see.** `run_job.py` on your lake ends without a traceback and writes `~/datalake/usage/velibAnalysis/<entity>/<day>/`. In the Airflow UI, the task `combine_velib_spark` turns green, and its log shows the `spark-submit` command with the day of the run.

Points to discuss with your teammate (and to write in the report):
- Your `formatted` files come from your own pandas code. If you renamed or dropped a column, the job fails at blank 1 or 2 with a clear `AnalysisException`. Read it.
- The template makes the task process **its** day, so a backfill of last week works. Using "today" would not.
- Why not the shorter `{{ ds_nodash }}`? In Airflow 3 a run started with the *Trigger* button has no logical date: `ds_nodash` is missing and the task fails with `UndefinedError: 'ds_nodash' is undefined`. Scheduled and backfill runs have it; the template above works for both.
- Why `env=`: the task runs in Airflow's environment, not in your terminal. Without `JAVA_HOME`, Spark may find an old Java and stop with `UnsupportedClassVersionError` (Spark 4 needs Java 17 or 21). Without `PYSPARK_PYTHON`, `spark-submit` may pick a Python without pyspark and stop with `Could not find valid SPARK_HOME`, or its Python workers may run another Python version. `append_env=True` keeps the rest of Airflow's environment.
- `run_after` is in UTC. A manual run triggered between midnight and 1 a.m. in Paris (2 a.m. in summer) processes the day before.
- If Airflow itself runs in Docker, the Airflow image has no Java (see Episode VIII §3 of the Airflow lab): install it in your Airflow image, or use the `SparkSubmitOperator` of the Spark provider against a Spark container. Ask before doing it.

### 2.5 The other way: the same step in dbt

**Goal.** Know the alternative to Spark for this step, so that you can choose one for your project and justify it.

**New words.**
- **dbt:** a tool that turns SQL `SELECT` files (models) into tables or files, with tests, documentation and lineage.
- **`external` materialisation (dbt-duckdb):** a model written as Parquet files instead of a database table.

**Do.** Read this section; nothing to run in class. The project grid accepts **Spark or dbt** for the engine step. The three Spark SQL queries of this job are plain SQL, so they move almost unchanged into dbt models. With dbt-duckdb, a source reads `formatted/velib/StationStatus/<day>/*.parquet` with `read_parquet(...)`, `station_poll` becomes a staging model, and the three `usage` entities become three models materialised as `external` Parquet files. The same queries were run on DuckDB over the same files and gave exactly the same rows as this Spark job. For a complete dbt project on this Vélib' dataset (staging, facts, marts, tests, docs), see the dbt lab of the course (`dbt-lab-2027`).

Spark or dbt? Spark is the better fit if your data no longer fits on one machine, or if your step needs code (Python functions, streaming). dbt is the better fit if the step is SQL on a warehouse and you want tests, documentation and lineage for free. Choose one for your project and justify the choice in your report in three lines.

**You should see.** Three lines in your report: your choice (Spark or dbt) and why, for **your** data size and **your** step.

---

## What goes in your report (project deliverable)

- Answers to Q1–Q16. Keep them short; screenshots of the UI are welcome for Q2, Q10, Q11 and Q12.
- The before/after plan fragments of 1.5, with one sentence explaining the gain.
- Your `combine_velib.py`, and the output of `check_part2.py` on the reference data.
- The DAG with the Spark (or dbt) task, run on **your** lake for at least one day.
