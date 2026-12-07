"""Part 0 - First look at the raw data (no code to write: run it, read the output, answer Q0.1-Q0.5).
Run:  python part0_first_look.py
Write your answers in my_answers.py (Q0.1 ... Q0.5), then run  python check_results.py 0"""
from pyspark.sql import functions as F

from common import RAW_STATUS, get_spark, wait_for_enter

spark = get_spark("part0-first-look")
print("Spark", spark.version, "- Spark UI:", spark.sparkContext.uiWebUrl)

# %% One raw file = one poll of the bike-station feed. Let Spark guess the structure.
one_file = RAW_STATUS + "/20261116/station_status_20261116T080000.json"
poll = spark.read.json(one_file)
poll.printSchema()
# Q0.2 What type is `data.stations`? (answer in my_answers.py)

# %% One row, one big array. Nothing has run yet except reading the schema: this is the first ACTION.
poll.select("lastUpdatedOther", F.size("data.stations").alias("n_stations")).show()
# Q0.1 How many stations does this poll contain?

# %% explode(): one row per station
stations = poll.select(F.explode("data.stations").alias("s")).select("s.*")
stations.show(5, truncate=False)
# Q0.3 Why does `num_bikes_available_types` look like [{NULL, 17}, {8, NULL}]?
# Q0.4 Two spellings of the same counter (num_bikes_available / numBikesAvailable): which one do you keep?

# %% Transformations are lazy, actions run jobs. Open the Spark UI (link printed above) and watch the "Jobs" tab.
busy = stations.filter(F.col("num_bikes_available") == 0)      # transformation: no job yet
print("empty stations in this poll:", busy.count())              # action: a job appears in the UI
# Q0.5 How many jobs do you see for this whole script? Which line created each one? (LAB.md Part 0, 'You will need')
wait_for_enter("Look at http://localhost:4040 (Jobs, then SQL/DataFrame tab), then press Enter to stop Spark...")
