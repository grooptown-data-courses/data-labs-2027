"""Exercise 5, step 1 (given): create the topics of exercise 5 and fill velib-mixed.

    python feed_mixed.py

velib-mixed = the first 10 polls of the replay (2,000 station messages) with bad messages slipped in, like the ones a
real pipeline meets one day: a word typed by hand, an empty message, a JSON list, a missing field, a number sent as
text, a negative count, bytes that are not UTF-8... Your validator (ex5_validate.py) must route every message to
velib-clean or velib-dlq, and never crash. Running this script again does not add the messages twice.
"""
import catchup
import lab
from lab import OK, bold

lab.connect()
a = lab.admin()
print(bold("Exercise 5 input"))
for t, parts in lab.EX5_TOPICS.items():
    created = catchup.ensure(a, t, parts)
    print(f"  {OK} topic {t} {'created' if created else 'exists'}")
want = lab.checkpoints()["velib-mixed"]["messages"]
if lab.count("velib-mixed") == want and catchup.is_reference("velib-mixed"):
    print(f"  {OK} velib-mixed already holds the {want:,} messages")
else:
    catchup.recreate(a, "velib-mixed", 1)
    n = catchup.load("velib-mixed")
    print(f"  {OK} velib-mixed: {n:,} messages written (look at a few: see README, exercise 5)")
