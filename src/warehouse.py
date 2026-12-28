"""Offline Databricks processing. No HTTP clients or external API access."""
import gzip
import json
from pathlib import Path
from datetime import datetime, timezone

from .common import BATCH_ID, SOURCES, DIRECT_SOURCES, batch_name, namespace, sha, volume
from .normalize import normalize

TABLES = {
    "etl_batches": "batch_id STRING, completed_at TIMESTAMP, processed_at TIMESTAMP, scope_count INT, raw_count BIGINT, rejected_count BIGINT",
    "bronze_scopes": "batch_id STRING, scope STRING, source STRING, company STRING, fetched_at TIMESTAMP, status STRING, complete BOOLEAN, raw_count BIGINT, rejected_count BIGINT, error STRING, payload_json STRING",
    "silver_rejects": "reject_id STRING, batch_id STRING, scope STRING, raw_json STRING, reason STRING",
    "silver_listings": """listing_id STRING, job_id STRING, scope STRING, source STRING, title STRING, company STRING, location STRING, url STRING, role STRING, eligibility STRING, published_at TIMESTAMP, updated_at TIMESTAMP, skills ARRAY<STRING>, score INT, first_seen_at TIMESTAMP, last_seen_at TIMESTAMP, last_checked_at TIMESTAMP, baseline BOOLEAN, miss_count INT, active BOOLEAN"""
}

def dt(value):
    return datetime.fromisoformat(value.replace("Z","+00:00")) if value else None

def bootstrap(spark, catalog, schema):
    ns = namespace(catalog, schema)
    spark.conf.set("spark.sql.session.timeZone","UTC")
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {ns}")
    spark.sql(f"CREATE VOLUME IF NOT EXISTS {ns}.landing")
    Path(volume(catalog,schema),"batches").mkdir(parents=True,exist_ok=True)
    Path(volume(catalog,schema),"dashboard").mkdir(parents=True,exist_ok=True)
    for name, ddl in TABLES.items():
        spark.sql(f"CREATE TABLE IF NOT EXISTS {ns}.{name} ({ddl}) USING DELTA")
    spark.sql(f"""CREATE OR REPLACE VIEW {ns}.gold_active_jobs AS
        WITH closed_direct AS (
          SELECT job_id FROM {ns}.silver_listings WHERE source IN ('greenhouse','lever','ashby') GROUP BY job_id
          HAVING MAX(CASE WHEN active THEN 1 ELSE 0 END)=0
        ), live AS (
          SELECT sl.*, MIN(first_seen_at) OVER(PARTITION BY sl.job_id) AS discovered_at,
              MAX(last_seen_at) OVER(PARTITION BY sl.job_id) AS observed_at,
              MAX(CASE WHEN baseline THEN 1 ELSE 0 END) OVER(PARTITION BY sl.job_id) AS baseline_flag,
              ROW_NUMBER() OVER(PARTITION BY sl.job_id ORDER BY
                 CASE WHEN source IN ('greenhouse','lever','ashby') THEN 0 ELSE 1 END, last_seen_at DESC, score DESC, listing_id) AS rn
          FROM {ns}.silver_listings sl LEFT JOIN closed_direct cd ON sl.job_id=cd.job_id
          WHERE active AND role <> 'Other' AND eligibility <> 'Outside India'
            AND (source IN ('greenhouse','lever','ashby') OR last_seen_at >= current_timestamp() - INTERVAL 10 DAYS)
            AND (source IN ('greenhouse','lever','ashby') OR cd.job_id IS NULL)
            AND (source <> 'hn_yc' OR published_at >= current_timestamp() - INTERVAL 14 DAYS)
        )
        SELECT job_id,company,title,location,role,eligibility,published_at,updated_at,
          discovered_at AS first_seen_at, observed_at AS last_seen_at,source,url,skills,score,
          baseline_flag=1 AS baseline
        FROM live WHERE rn=1
    """)
    spark.sql(f"""CREATE OR REPLACE VIEW {ns}.gold_source_health AS
      WITH latest AS (SELECT *, ROW_NUMBER() OVER(PARTITION BY scope ORDER BY fetched_at DESC,batch_id DESC) AS rn
                      FROM {ns}.bronze_scopes)
      SELECT source, SUM(CASE WHEN status='success' THEN 1 ELSE 0 END) AS successful,
             SUM(CASE WHEN status='error' THEN 1 ELSE 0 END) AS failed,
             SUM(CASE WHEN status='partial' THEN 1 ELSE 0 END) AS partial,
             COALESCE(SUM(raw_count),0) AS observed
      FROM latest WHERE rn=1 GROUP BY source
    """)
    return ns

def names(ddl):
    return [part.split()[0] for part in ddl.split(",")]

def frame(spark, table, rows, view):
    cols = names(TABLES[table])
    spark.createDataFrame([tuple(r.get(c) for c in cols) for r in rows],TABLES[table]).createOrReplaceTempView(view)

def validate_batch(batch, filename):
    if batch.get("version") != 1 or not BATCH_ID.fullmatch(str(batch.get("batch_id",""))) or filename != batch_name(batch["batch_id"]):
        raise ValueError("Invalid landing file identity")
    dt(batch["completed_at"])
    scopes = batch.get("scopes")
    if not isinstance(scopes,list) or not scopes:
        raise ValueError("Missing source scopes")
    seen = set()
    for s in scopes:
        if (s.get("source") not in SOURCES or not isinstance(s.get("scope"),str)
            or not s["scope"].startswith(s["source"]+":") or s["scope"] in seen
            or s.get("status") not in {"success","partial","error"}
            or not isinstance(s.get("records"),list) or type(s.get("complete")) is not bool):
            raise ValueError("Invalid/duplicate scope")
        seen.add(s["scope"])
        dt(s["fetched_at"])
    return batch

def prepare(batch, previous):
    bronze,rejects,listings,checks = [],[],[],[]
    for scope in batch["scopes"]:
        s = scope["scope"]
        fetched = dt(scope["fetched_at"])
        unique = {}
        bad = 0
        duplicate = False
        for i,raw in enumerate(scope["records"]):
            try:
                r = normalize(raw,scope)
                if r is None:
                    continue
            except (ValueError, TypeError, AttributeError) as exc:
                bad+=1
                rejects.append(dict(reject_id=sha(batch["batch_id"],s,i),batch_id=batch["batch_id"],scope=s,
                    raw_json=json.dumps(raw,ensure_ascii=False),reason=str(exc)[:200]))
                continue
            if r["listing_id"] in unique:
                duplicate=True
            r.pop("seen_at")
            for k in ("published_at","updated_at"):
                r[k]=dt(r[k])
            r.update(first_seen_at=fetched,last_seen_at=fetched,last_checked_at=fetched,
                     baseline=s not in previous,miss_count=0,active=True)
            unique[r["listing_id"]]=r
        listings.extend(unique.values())
        complete = scope["complete"] and scope["status"]=="success" and not bad and not duplicate and scope["source"] in DIRECT_SOURCES
        status = "partial" if scope["status"]=="success" and (bad or duplicate) else scope["status"]
        bronze.append(dict(batch_id=batch["batch_id"],scope=s,source=scope["source"],company=scope.get("company",""),
                           fetched_at=fetched,status=status,complete=bool(complete),raw_count=len(scope["records"]),
                           rejected_count=bad,error=(scope.get("error","") or ("Rejected or duplicate rows" if bad or duplicate else "")),
                           payload_json=json.dumps(scope["records"],ensure_ascii=False,separators=(",",":"))))
        if complete:
            checks.append((s,fetched))
    return bronze,rejects,listings,checks

def insert_only(spark,ns,table,rows,key):
    if not rows:
        return
    frame(spark,table,rows,"_new_rows")
    spark.sql(f"MERGE INTO {ns}.{table} t USING _new_rows s ON {key} WHEN NOT MATCHED THEN INSERT *")

def process_one(spark,ns,batch):
    bid=batch["batch_id"]
    done=spark.sql(f"SELECT batch_id FROM {ns}.etl_batches WHERE batch_id='{bid}'").collect()
    if done:
        return
    previous={r["scope"] for r in spark.sql(f"SELECT DISTINCT scope FROM {ns}.bronze_scopes WHERE batch_id<>'{bid}' AND status='success'").collect()}
    bronze,rejects,listings,checks=prepare(batch,previous)
    insert_only(spark,ns,"bronze_scopes",bronze,"t.batch_id=s.batch_id AND t.scope=s.scope")
    insert_only(spark,ns,"silver_rejects",rejects,"t.reject_id=s.reject_id")
    frame(spark,"silver_listings",listings,"_seen")
    # Only overwrite state if the observation is not older than known state.
    cols=names(TABLES["silver_listings"])
    update=", ".join(f"t.{c}=s.{c}" for c in cols if c not in {"listing_id","first_seen_at","baseline"})
    spark.sql(f"""MERGE INTO {ns}.silver_listings t USING _seen s ON t.listing_id=s.listing_id
      WHEN MATCHED AND s.last_checked_at >= t.last_checked_at THEN UPDATE SET {update}
      WHEN NOT MATCHED THEN INSERT *""")
    if checks:
        spark.createDataFrame(checks,"scope STRING, checked_at TIMESTAMP").createOrReplaceTempView("_checks")
        spark.sql(f"""MERGE INTO {ns}.silver_listings t USING (
         SELECT old.listing_id, c.checked_at FROM {ns}.silver_listings old JOIN _checks c ON old.scope=c.scope
         LEFT ANTI JOIN _seen s ON old.listing_id=s.listing_id
         WHERE old.active AND old.last_checked_at<c.checked_at
        ) s ON t.listing_id=s.listing_id
        WHEN MATCHED AND t.last_checked_at<s.checked_at THEN UPDATE SET
          t.last_checked_at=s.checked_at,t.miss_count=t.miss_count+1,t.active=(t.miss_count+1<2)
        """)
    insert_only(spark,ns,"etl_batches",[dict(batch_id=bid,completed_at=dt(batch["completed_at"]),
      processed_at=datetime.now(timezone.utc),scope_count=len(bronze),raw_count=sum(x["raw_count"] for x in bronze),
      rejected_count=len(rejects))],"t.batch_id=s.batch_id")
    print("Committed",bid,"observations",sum(x["raw_count"] for x in bronze),"valid listings",len(listings),"rejected",len(rejects))

def run(spark,catalog,schema,batch_id=""):
    ns=bootstrap(spark,catalog,schema)
    if not batch_id:
        print("Bootstrap complete; no batch requested.")
        return
    if not BATCH_ID.fullmatch(batch_id):
        raise ValueError("Invalid requested batch ID")
    root=Path(volume(catalog,schema),"batches")
    committed={r["batch_id"] for r in spark.sql(f"SELECT batch_id FROM {ns}.etl_batches").collect()}
    # Process all older pending batches in order, followed by the exact requested batch.
    for path in sorted(root.glob("*.json.gz")):
        bid=path.name.removesuffix(".json.gz")
        if not BATCH_ID.fullmatch(bid) or bid in committed or bid>batch_id:
            continue
        with gzip.open(path,"rt",encoding="utf-8") as f:
            batch=validate_batch(json.load(f),path.name)
        process_one(spark,ns,batch)
    if not spark.sql(f"SELECT batch_id FROM {ns}.etl_batches WHERE batch_id='{batch_id}'").collect():
        raise RuntimeError("Requested batch was not committed")
