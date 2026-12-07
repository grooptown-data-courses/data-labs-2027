"""Episode 1: a first DAG with the TaskFlow API (@dag, @task, @task.bash). LAB.md, Episode 1.

Save the file: the DAG 'hello_velib' appears in the UI within 10 s. Check: python3 check.py 1
"""
import pendulum
from airflow.sdk import dag, task


@dag(
    schedule=None,                                       # no schedule: runs only when you press Trigger
    start_date=pendulum.datetime(2026, 1, 1, tz="Europe/Paris"),
    catchup=False,
    tags=["velib-lab"],
    doc_md=__doc__,
)
def hello_velib():                                       # the function name is the DAG id

    # TODO 1.a  a task say_hello() that returns the string "hello vélib'"
    #           (a function decorated with @task; give it the return type -> str)

    # TODO 1.b  a task shout(message: str) that prints the message and returns message.upper()

    # TODO 1.c  a @task.bash task write_to_lake(message: str) that RETURNS this shell command (a string):
    #           echo "<message>" > ~/datalake/hello.txt && wc -c < ~/datalake/hello.txt

    # TODO 1.d  wire the three tasks by calling them, one inside the other
    pass


hello_velib()                                            # calling the @dag function registers the DAG
