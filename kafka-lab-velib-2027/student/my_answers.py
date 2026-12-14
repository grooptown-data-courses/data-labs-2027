"""YOUR ANSWERS to the questions of the lab (README.md, ids Q0.1 ... Q8.2).

How: replace each `None` below with your answer, save, run  python check.py N  (or python check.py for the whole lab).
Each question ends with a line "→ ..." that says EXACTLY what to write, with an example (never the answer):
  - ONE LETTER, in quotes (multiple choice)  -> "c"          (upper or lower case both fine)
  - A WHOLE NUMBER, digits only, no quotes   -> 57
check.py says right / wrong for each id (it does not give the answer away), with a hint.
The explained answers are in ANSWERS.md: open one only after you tried.
"""
ANSWERS = {
    # ---------------------------------------------------------------- Exercise 0 (topics from the command line)
    # Q0.1 With replication factor 1, what happens to the messages of a partition if the disk of its broker is lost?
    #      a) another broker becomes leader and keeps serving them
    #      b) they are lost: the leader holds the only copy
    #      c) the ISR keeps them until the broker comes back
    #      d) Kafka rebuilds them from the committed offsets
    #      → ONE letter in quotes, e.g. "a"
    "Q0.1": None,
    # Q0.2 You read `hello` twice and got the same messages twice. Why?
    #      a) the first read was not acknowledged, so Kafka delivered it again
    #      b) the console producer sent every line twice
    #      c) reading deletes nothing: each reader keeps its own offset
    #      d) Kafka keeps a message until two different readers have read it
    #      → ONE letter in quotes, e.g. "a"
    "Q0.2": None,
    # Q0.3 Why is it a good thing that this broker refuses to create a topic that does not exist?
    #      a) a typo would silently create a new, empty topic
    #      b) a KRaft broker cannot create topics on its own
    #      c) a topic created automatically can never be deleted
    #      d) automatic creation would give the topic replication factor 3
    #      → ONE letter in quotes, e.g. "c"
    "Q0.3": None,

    # ---------------------------------------------------------------- Exercise 1 (ex1_ingest.py)
    # Q1.1 Without a key, on a topic with 3 partitions, what goes wrong for exercise 2?
    #      a) the producer refuses every message that has no key
    #      b) every message without a key goes to partition 0, so it overflows
    #      c) nothing: Kafka keeps the order over the whole topic
    #      d) one station's polls spread over partitions, out of order
    #      → ONE letter in quotes, e.g. "a"
    "Q1.1": None,
    # Q1.2 The replay sends a few polls twice on purpose (the *_retry.json files). With enable.idempotence=True,
    #      which of these duplicates does the broker drop?
    #      a) all of them: the broker spots the same key and the same value
    #      b) none: your code called produce() twice, two real sends
    #      c) only the ones sent within the same second
    #      d) all of them, but only on a topic with one partition
    #      → ONE letter in quotes, e.g. "a"
    "Q1.2": None,
    # Q1.3 produce() returned without an error. Is the message stored by the broker?
    #      a) yes: produce() waits for the broker's acknowledgement
    #      b) yes, unless you call flush() with a short timeout
    #      c) not yet: it waits in a local buffer for the broker
    #      d) not yet: it is stored once a consumer has read it
    #      → ONE letter in quotes, e.g. "a"
    "Q1.3": None,

    # ---------------------------------------------------------------- Exercise 2 (ex2_station_activity.py)
    # Q2.1 The group station-activity runs for the first time, after exercise 1, with auto.offset.reset = latest
    #      and no new poll arriving. How many messages of velib-stations does it read?
    #      → a whole number, digits only, no quotes, e.g. 57
    "Q2.1": None,
    # Q2.2 You stop ex2_station_activity.py and start it again later. What happens to the dict `last`?
    #      a) it starts empty: the first poll of each station gives no event
    #      b) it is saved with the committed offsets and restored
    #      c) Kafka replays the whole topic, so the dict is rebuilt exactly as before
    #      d) the group refuses to restart until you reset it
    #      → ONE letter in quotes, e.g. "c"
    "Q2.2": None,
    # Q2.3 114,000 polls in, 24,485 events out. Why so few?
    #      a) the consumer skips messages when it falls behind
    #      b) Kafka compacts the topic down to one message per station
    #      c) the delivery callback drops the duplicated polls
    #      d) most polls repeat the station's previous free docks
    #      → ONE letter in quotes, e.g. "a"
    "Q2.3": None,

    # ---------------------------------------------------------------- Exercise 3 (ex3_empty_stations.py)
    # Q3.1 Why read velib-stations and not the station-activity events of exercise 2?
    #      a) a consumer cannot read a topic with 3 partitions
    #      b) a second consumer group on station-activity would steal its events
    #      c) a station can stop being empty while its free docks stay the same
    #      d) the events of station-activity have no polled_at field
    #      → ONE letter in quotes, e.g. "a"
    "Q3.1": None,
    # Q3.2 How many extra BECAME_EMPTY / NO_LONGER_EMPTY events do the exactly duplicated polls of the replay create?
    #      → a whole number, digits only, no quotes, e.g. 57
    "Q3.2": None,
    # Q3.3 Why 784 BECAME_EMPTY and 770 NO_LONGER_EMPTY, and not twice the same number?
    #      a) the consumer lost 14 NO_LONGER_EMPTY events on the way
    #      b) events alternate; some stations start or end empty
    #      c) the duplicated polls add 14 extra BECAME_EMPTY events
    #      d) a station counts as no longer empty only with 5 bikes back
    #      → ONE letter in quotes, e.g. "a"
    "Q3.3": None,

    # ---------------------------------------------------------------- Exercise 4 (ex4_alerts.py)
    # Q4.1 A real alert service is deployed for the first time. Which auto.offset.reset, and why?
    #      a) earliest, so that no alert is missed, even two days old
    #      b) latest, and it applies at every restart, so alerts of the downtime are skipped
    #      c) earliest, because latest loses messages after each commit
    #      d) latest: no old alerts; once committed, the setting no longer matters
    #      → ONE letter in quotes, e.g. "c"
    "Q4.1": None,
    # Q4.2 Station names change while the stream runs. What do you do?
    #      a) a compacted topic of names, joined with the events as a table
    #      b) read the names file again for every event that arrives
    #      c) join with velib-stations, which carries the station names
    #      d) restart the alert service every night so that it reloads the file
    #      → ONE letter in quotes, e.g. "c"
    "Q4.2": None,

    # ---------------------------------------------------------------- Exercise 5 (ex5_validate.py)
    # Q5.1 14 bad messages were planted in velib-mixed. How many messages reach your DLQ?
    #      → a whole number, digits only, no quotes, e.g. 57
    "Q5.1": None,
    # Q5.2 Stop, skip or dead-letter: what does a dead-letter queue need to be useful?
    #      a) as many partitions as the input topic
    #      b) the same consumer group as the validator
    #      c) someone who watches it: an alert when it grows, then a replay
    #      d) messages repaired on the way in, so that every consumer can read them
    #      → ONE letter in quotes, e.g. "a"
    "Q5.2": None,
    # Q5.3 Why copy the bad bytes unchanged to the DLQ instead of "fixing" them?
    #      a) Kafka refuses to change the bytes of a message it has read
    #      b) a fix would guess; the original lets someone find the cause
    #      c) headers can only be added to a message that is unchanged
    #      d) decoding them again would make the validator far too slow to keep up
    #      → ONE letter in quotes, e.g. "a"
    "Q5.3": None,

    # ---------------------------------------------------------------- Exercise 6 (ex6_archive.py)
    # Q6.1 With the default commit settings, what can a crash of the archive do?
    #      a) lose a line: the offset can be committed before the line is written
    #      b) nothing: the auto commit always waits until your code has written the line
    #      c) write each line exactly once, thanks to the auto commit
    #      d) duplicate lines only, never lose one
    #      → ONE letter in quotes, e.g. "c"
    "Q6.1": None,
    # Q6.2 After your crash test (--crash-after 30500, then a full run), how many offsets are in the file twice?
    #      → a whole number, digits only, no quotes, e.g. 57
    "Q6.2": None,
    # Q6.3 Why did the restart after the crash wait before reading, and why does Ctrl+C not cause that wait?
    #      a) the restart first replays the broker's log, and Ctrl+C skips that replay
    #      b) the client waits for nine auto commits of 5 s each
    #      c) Kafka pauses a group after a crash to protect its data
    #      d) the dead member keeps its partition until its session times out
    #      → ONE letter in quotes, e.g. "a"
    "Q6.3": None,

    # ---------------------------------------------------------------- Exercise 7 (ex7_scale_out.py)
    # Q7.1 What does group.protocol = consumer (KIP-848) change compared with the classic rebalance?
    #      a) every member stops and gives back all its partitions first
    #      b) two members of a group may now read the same partition
    #      c) the broker moves only the partitions that must move
    #      d) it turns on exactly-once processing for the group
    #      → ONE letter in quotes, e.g. "a"
    "Q7.1": None,
    # Q7.2 How many partitions does the 4th member (D) own while A, B and C run on the 3 partitions?
    #      → a whole number, digits only, no quotes, e.g. 57
    "Q7.2": None,
    # Q7.3 Which change would send the events of one station to two different partitions?
    #      a) a 4th member joins the group activity-board while A, B, C run
    #      b) station-activity grows from 3 to 6 partitions
    #      c) a member is restarted with Ctrl+C
    #      d) the group goes back to the classic protocol
    #      → ONE letter in quotes, e.g. "a"
    "Q7.3": None,

    # ---------------------------------------------------------------- Exercise 8 (ex8_lag.py)
    # Q8.1 The lag of a group stays at 0. What does it tell you?
    #      a) it keeps up for now; the next poll of the feed adds messages
    #      b) the job is finished: every message has been processed, it can be stopped
    #      c) the group has lost messages on the way
    #      d) the topic is empty and nobody writes to it
    #      → ONE letter in quotes, e.g. "c"
    "Q8.1": None,
    # Q8.2 Why must a lag monitor never join the groups it watches, nor commit?
    #      a) the AdminClient cannot read the offsets of a group it is a member of
    #      b) a member of the group would make the monitor slower
    #      c) Kafka limits each consumer group to three members
    #      d) joining moves partitions; committing moves their position
    #      → ONE letter in quotes, e.g. "a"
    "Q8.2": None,
}
