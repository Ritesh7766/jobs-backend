"""Export only public, explicitly allowed data from the committed batch."""
import json
from pathlib import Path

from .common import BATCH_ID, JOB_LIMIT, PUBLIC_FIELDS, iso, namespace, validate_snapshot, volume

def build_snapshot(spark,catalog,schema,batch_id):
    if not BATCH_ID.fullmatch(batch_id):
        raise ValueError("Invalid batch ID")
    ns=namespace(catalog,schema)
    spark.conf.set("spark.sql.session.timeZone","UTC")
    if not spark.sql(f"SELECT 1 FROM {ns}.etl_batches WHERE batch_id='{batch_id}'").collect():
        raise RuntimeError("Requested batch not committed; refusing to publish")
    viable=spark.sql(f"""SELECT COUNT(*) AS n FROM {ns}.bronze_scopes
           WHERE batch_id='{batch_id}' AND (status='success' OR (status='partial' AND raw_count>0))""").collect()[0]["n"]
    if not viable:
        raise RuntimeError("Every source failed; previous dashboard data remains intact")
    total=int(spark.sql(f"SELECT COUNT(*) AS n FROM {ns}.gold_active_jobs").collect()[0]["n"])
    select=", ".join(PUBLIC_FIELDS)
    rows=spark.sql(f"""SELECT {select} FROM {ns}.gold_active_jobs
      ORDER BY CASE WHEN eligibility='Review' THEN 1 ELSE 0 END,
      CASE WHEN published_at IS NOT NULL AND published_at>=current_timestamp()-INTERVAL 24 HOURS THEN 0
           WHEN updated_at IS NOT NULL AND updated_at>=current_timestamp()-INTERVAL 24 HOURS THEN 1
           WHEN NOT baseline AND first_seen_at>=current_timestamp()-INTERVAL 24 HOURS THEN 2 ELSE 3 END,
      score DESC,last_seen_at DESC,job_id LIMIT {JOB_LIMIT}""").collect()
    jobs=[]
    for r in rows:
        row=r.asDict(recursive=True)
        for k in ("published_at","updated_at","first_seen_at","last_seen_at"):
            if row[k] is not None:
                row[k]=iso(row[k])
        row["score"]=int(row["score"])
        jobs.append(row)
    health=[r.asDict() for r in spark.sql(f"SELECT source,successful,failed,partial,observed FROM {ns}.gold_source_health ORDER BY source").collect()]
    return validate_snapshot(dict(version=1,batch_id=batch_id,generated_at=iso(),total=total,jobs=jobs,sources=health),batch_id)

def export(spark,catalog,schema,batch_id):
    if not batch_id:
        print("Bootstrap run: skipping export")
        return
    payload=build_snapshot(spark,catalog,schema,batch_id)
    path=Path(volume(catalog,schema),"dashboard",batch_id+".json")
    path.parent.mkdir(parents=True,exist_ok=True)
    # The external runner reads only after this task succeeds; no network calls here.
    path.write_text(json.dumps(payload,ensure_ascii=False,allow_nan=False,separators=(",",":")),encoding="utf-8")
    print("Exported",len(payload["jobs"]),"jobs to",path)
