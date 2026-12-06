"""Empty the lake: drop every table of the lab and delete every object of the bucket.
Usage: python reset.py      (the same as `python catchup.py 0`)
"""
from catchup import reset

if __name__ == "__main__":
    reset()
