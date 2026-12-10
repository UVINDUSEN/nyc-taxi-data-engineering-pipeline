"""Optional Prefect 3 deployment: keep process running to serve a weekly scheduled run.

Start prefect server first (`prefect server start`) in another terminal, then run this.
For changing months, edit the deployment parameters or use Prefect UI.
"""
from taxi_pipeline.flow import taxi_batch_flow

if __name__ == "__main__":
    taxi_batch_flow.serve(
        name="taxi-weekly-reconciliation",
        cron="0 6 * * MON",
        parameters={"months": ["2023-01", "2023-02"], "sample_rows": None},
    )
