from databricks.sdk import WorkspaceClient
import os
from dotenv import load_dotenv
import time

load_dotenv()


class GoldLayer:

    def __init__(self):
        pass

    def trigger_databricks_job(self, job_id: int):
        databricks_pat = os.getenv("DATABRICKS_PAT_TOKEN")
        databricks_host = os.getenv("DATABRICKS_HOST")

        if not databricks_pat or not databricks_host:
            raise ValueError("DATABRICKS_PAT_TOKEN and DATABRICKS_HOST must be configured")

        client = WorkspaceClient(
            host=databricks_host,
            token=databricks_pat
        )

        run = client.jobs.run_now(job_id=job_id)
        run_id = run.response.run_id
        end_time = time.monotonic() + 7200

        while time.monotonic() < end_time:
            run_status = client.jobs.get_run(run_id=run_id)
            state = run_status.state
            life_cycle_state = state.life_cycle_state if state else None
            result_state = state.result_state if state else None

            print(f"Current status: {life_cycle_state}")

            if life_cycle_state in ['TERMINATED', 'SKIPPED', 'INTERNAL_ERROR']:
                if life_cycle_state == 'TERMINATED' and result_state == 'SUCCESS':
                    return f"Databricks job run {run_id} completed successfully"
                raise Exception(f"Databricks job failed. Run ID: {run_id}, status: {life_cycle_state}, result: {result_state}")

            time.sleep(30)

        raise TimeoutError(f"Databricks job timed out. Run ID: {run_id}")


if __name__ == "__main__":
    gold_layer = GoldLayer()
    response = gold_layer.trigger_databricks_job(job_id=int(os.getenv("DATABRICKS_JOB_ID")))
    print(response)
