"""Shared identifiers, timestamps, and public snapshot contract."""
import hashlib
import json
import re
from datetime import datetime, timezone
from urllib.parse import urlsplit, urlunsplit, parse_qsl, urlencode

BATCH_ID = re.compile(r"^[0-9]{8}T[0-9]{12}Z-[0-9a-f]{12}$")
JOB_LIMIT = 5000
PUBLIC_FIELDS = (
    "job_id", "company", "title", "location", "role", "eligibility",
    "published_at", "updated_at", "first_seen_at", "last_seen_at", "source",
    "url", "skills", "score", "baseline"
)
DIRECT_SOURCES = {"greenhouse", "lever", "ashby"}
SEARCH_SOURCES = {"himalayas", "jooble", "hn_yc"}
SOURCES = DIRECT_SOURCES | SEARCH_SOURCES
ROLES = ("Data engineering", "Backend engineering", "Software engineering",
         "Analytics engineering", "Data analysis", "Other")

def utcnow():
    return datetime.now(timezone.utc)

def iso(value=None):
    value = value or utcnow()
    if isinstance(value, str):
        value = datetime.fromisoformat(value.replace("Z", "+00:00"))
    if value.tzinfo is None:
        value = value.replace(tzinfo=timezone.utc)
    return value.astimezone(timezone.utc).isoformat()

def parse_date(value):
    if not value:
        return None
    try:
        if isinstance(value, (int, float)) and not isinstance(value, bool):
            return iso(datetime.fromtimestamp(value / 1000 if value > 10**11 else value, timezone.utc))
        return iso(value)
    except (ValueError, TypeError, OverflowError, OSError, AttributeError):
        return None

def ident(s):
    if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", s):
        raise ValueError("Invalid catalog or schema identifier")
    return s

def namespace(catalog, schema):
    return f"`{ident(catalog)}`.`{ident(schema)}`"

def volume(catalog, schema):
    return f"/Volumes/{ident(catalog)}/{ident(schema)}/landing"

def sha(*values):
    return hashlib.sha256(json.dumps(values, sort_keys=True, ensure_ascii=False, default=str).encode()).hexdigest()

def public_url(value):
    try:
        p = urlsplit(str(value or ""))
        if p.scheme not in {"http", "https"} or not p.hostname or p.username or p.password:
            return None
        # Public career URLs only; remove tracking and credential-like parameters.
        params = [(k, v) for k, v in parse_qsl(p.query, keep_blank_values=True)
                  if not k.lower().startswith("utm_") and k.lower() not in
                  {"token", "access_token", "api_key", "key", "secret", "password",
                   "signature", "gh_src", "ref", "source"}]
        return urlunsplit((p.scheme, p.netloc, p.path.rstrip("/") or "/", urlencode(params), ""))
    except (ValueError, TypeError):
        return None

def batch_name(batch_id):
    if not BATCH_ID.fullmatch(batch_id):
        raise ValueError("Invalid batch ID")
    return batch_id + ".json.gz"

def validate_snapshot(snapshot, expected_batch):
    if not isinstance(snapshot, dict) or set(snapshot) != {"version","batch_id","generated_at","total","jobs","sources"}:
        raise ValueError("Unexpected snapshot schema")
    if snapshot["version"] != 1 or snapshot["batch_id"] != expected_batch or not BATCH_ID.fullmatch(expected_batch):
        raise ValueError("Snapshot batch mismatch")
    if not parse_date(snapshot["generated_at"]):
        raise ValueError("Invalid generated_at")
    jobs = snapshot["jobs"]
    if not isinstance(jobs, list) or len(jobs) > JOB_LIMIT or type(snapshot["total"]) is not int or snapshot["total"] < len(jobs):
        raise ValueError("Invalid job total")
    ids = set()
    for job in jobs:
        if not isinstance(job, dict) or set(job) != set(PUBLIC_FIELDS):
            raise ValueError("Private or unexpected field in public job data")
        if not re.fullmatch(r"[0-9a-f]{64}", str(job["job_id"])) or job["job_id"] in ids:
            raise ValueError("Missing or duplicate job ID")
        ids.add(job["job_id"])
        if not public_url(job["url"]) or public_url(job["url"]) != job["url"]:
            raise ValueError("Unsafe or noncanonical URL")
        if job["source"] not in SOURCES or job["role"] not in ROLES:
            raise ValueError("Invalid source or role")
        if job["eligibility"] not in {"India", "Remote India", "Review"}:
            raise ValueError("Invalid eligibility")
        if type(job["score"]) is not int or not 0 <= job["score"] <= 100 or type(job["baseline"]) is not bool:
            raise ValueError("Invalid score or baseline")
        if not isinstance(job["skills"], list) or not all(isinstance(s, str) for s in job["skills"]):
            raise ValueError("Invalid skills")
        if not all(isinstance(job[k], str) and job[k] for k in ("title","company","location")):
            raise ValueError("Missing job details")
        for k in ("published_at","updated_at","first_seen_at","last_seen_at"):
            if job[k] is not None and not parse_date(job[k]):
                raise ValueError("Invalid job date")
        if not job["first_seen_at"] or not job["last_seen_at"]:
            raise ValueError("Missing observation dates")
    if not isinstance(snapshot["sources"], list):
        raise ValueError("Invalid source health")
    for source in snapshot["sources"]:
        if set(source) != {"source","successful","failed","partial","observed"} or source["source"] not in SOURCES:
            raise ValueError("Unexpected source health fields")
        if not all(type(source[k]) is int and source[k] >= 0 for k in ("successful","failed","partial","observed")):
            raise ValueError("Invalid source counts")
    return snapshot
