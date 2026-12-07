"""Episode 2: params and the date of a run. LAB.md, Episode 2. Check: python3 check.py 2"""
import pendulum
from airflow.sdk import Param, dag, task


@dag(
    schedule=None,
    start_date=pendulum.datetime(2026, 1, 1, tz="Europe/Paris"),
    catchup=False,
    # TODO 2.a  a param "city": Param("Paris", type="string", description="...")  -> params={...}
    tags=["velib-lab"],
    doc_md=__doc__,
)
def velib_run_info():

    @task
    def describe_run(params=None, dag_run=None, data_interval_end=None) -> dict:
        # params, dag_run, data_interval_end: Airflow injects these context values by name
        # TODO 2.b  when = the end of the data interval, or dag_run.run_after when there is none
        # TODO 2.c  paris = pendulum.instance(when).in_tz("Europe/Paris")
        # TODO 2.d  return {"city": ..., "run_type": dag_run.run_type.value,
        #                   "data_interval_end": str(data_interval_end), "day": paris.format("YYYYMMDD")}
        return {}

    describe_run()


velib_run_info()
