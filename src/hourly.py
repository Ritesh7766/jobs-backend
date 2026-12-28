"""The sole orchestrator. Runs on GitHub, never inside Databricks."""
import asyncio
import json
import os
from datetime import timedelta
from pathlib import Path

from .collect import collect,save_batch
from .common import validate_snapshot,volume

JOB_NAME="job-intelligence-v2-warehouse"

def find_job(client,catalog,schema,job_id=None):
    if not job_id:
        ids=[j.job_id for j in client.jobs.list(name=JOB_NAME)]
        if len(ids)!=1:
            raise RuntimeError("Deploy the bundle or set DATABRICKS_JOB_ID to the new job ID")
        job_id=ids[0]
    settings=client.jobs.get(job_id=job_id).settings.as_dict()
    tasks={x["task_key"]:x for x in settings.get("tasks",[])}
    if settings.get("name")!=JOB_NAME or not {"process_landing","export_dashboard"}<=tasks.keys():
        raise RuntimeError("Wrong job or old bundle. Deploy v2 first.")
    for task in tasks.values():
        params=task.get("notebook_task",{}).get("base_parameters",{})
        if params.get("catalog")!=catalog or params.get("schema")!=schema:
            raise RuntimeError("Bundle catalog/schema do not match runner settings")
    if settings.get("schedule") or settings.get("trigger"):
        raise RuntimeError("Disable native schedule/trigger: GitHub is the only scheduler")
    return job_id

def execute(client,job_id,catalog,schema,batch,local_dir):
    bid=batch["batch_id"]
    out=Path(local_dir)
    out.mkdir(parents=True,exist_ok=True)
    batch_path=save_batch(batch,out)
    root=volume(catalog,schema)
    client.files.upload_from(f"{root}/batches/{batch_path.name}",str(batch_path),overwrite=False)
    print("Uploaded",batch_path.name,flush=True)
    waiter=client.jobs.run_now(job_id=job_id,job_parameters={"batch_id":bid},idempotency_token=bid)
    run=waiter.result(timeout=timedelta(minutes=40))
    state=getattr(run,"state",None)
    result=getattr(state,"result_state",None)
    if getattr(result,"value",result)!="SUCCESS":
        raise RuntimeError(f"Databricks run did not succeed: {getattr(run,'run_id',None)}")
    print("Databricks run succeeded:",run.run_id,flush=True)
    temp=out/"download.json"
    client.files.download_to(f"{root}/dashboard/{bid}.json",str(temp),overwrite=True)
    data=json.loads(temp.read_text(encoding="utf-8"))
    validate_snapshot(data,bid)
    # Publish step only reads this file after the exact requested batch was validated.
    temp.replace(out/"jobs.json")
    print("Validated public export:",len(data["jobs"]),"jobs",flush=True)
    return out/"jobs.json"

def main():
    from databricks.sdk import WorkspaceClient
    from databricks.sdk.errors import NotFound
    catalog=os.getenv("JOBS_CATALOG","workspace")
    schema=os.getenv("JOBS_SCHEMA","job_intelligence_v2")
    client=WorkspaceClient()
    job_id=find_job(client,catalog,schema,int(os.environ["DATABRICKS_JOB_ID"]) if os.getenv("DATABRICKS_JOB_ID") else None)
    # Fresh installations bootstrap automatically; existing volume is preserved.
    try:
        client.volumes.read(name=f"{catalog}.{schema}.landing")
    except NotFound:
        print("Creating dedicated schema and volume via the bootstrap job",flush=True)
        boot=client.jobs.run_now(job_id=job_id,job_parameters={"batch_id":""}).result(timeout=timedelta(minutes=20))
        if getattr(boot.state.result_state,"value",boot.state.result_state)!="SUCCESS":
            raise RuntimeError("Bootstrap failed")
    client.files.create_directory(volume(catalog,schema)+"/batches")
    config=json.loads((Path(__file__).resolve().parents[1]/"config/sources.json").read_text(encoding="utf-8"))
    batch=asyncio.run(collect(config))
    execute(client,job_id,catalog,schema,batch,Path("output"))

if __name__=="__main__":
    main()
