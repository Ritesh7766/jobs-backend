"""External runner only. Fetch public job-board endpoints with bounded retries."""
import asyncio
import gzip
import json
import os
from datetime import timedelta
import uuid
from pathlib import Path
from urllib.parse import quote

import httpx

from .common import DIRECT_SOURCES, batch_name, iso, utcnow

class FetchError(Exception):
    pass

class Collector:
    def __init__(self, client, concurrency=4, attempts=3):
        self.client = client
        self.sem = asyncio.Semaphore(concurrency)
        self.attempts = attempts

    async def get(self, url, params=None):
        for i in range(self.attempts):
            try:
                async with self.sem:
                    r = await self.client.get(url, params=params)
                if r.status_code == 429 or r.status_code >= 500:
                    delay = r.headers.get("Retry-After", "")
                    if delay.isdigit() and int(delay) > 30:
                        raise FetchError(f"HTTP {r.status_code}; retry later")
                    if i + 1 < self.attempts:
                        await asyncio.sleep(max(2**i, int(delay) if delay.isdigit() else 0))
                        continue
                if r.status_code != 200:
                    raise FetchError(f"HTTP {r.status_code}")
                return r.json()
            except httpx.RequestError as exc:
                if i + 1 == self.attempts:
                    raise FetchError(type(exc).__name__) from None
                await asyncio.sleep(2**i)
            except ValueError:
                raise FetchError("Invalid JSON") from None
        raise FetchError("Retries exhausted")

    async def scope(self, s):
        source = s["source"]
        board = quote(s.get("board", ""), safe="")
        rows = []
        complete = False
        status = "success"
        error = ""
        try:
            if source == "greenhouse":
                data = await self.get(f"https://boards-api.greenhouse.io/v1/boards/{board}/jobs", {"content":"true"})
                if not isinstance(data, dict) or not isinstance(data.get("jobs"), list):
                    raise FetchError("Invalid Greenhouse response")
                rows = data["jobs"]
                total = (data.get("meta") or {}).get("total")
                complete = total is None or total == len(rows)
                if not complete:
                    status, error = "partial", "Board total mismatch"
            elif source == "ashby":
                data = await self.get(f"https://api.ashbyhq.com/posting-api/job-board/{board}")
                if not isinstance(data, dict) or not isinstance(data.get("jobs"), list):
                    raise FetchError("Invalid Ashby response")
                rows = data["jobs"]
                complete = True
            elif source == "lever":
                seen = set()
                for page in range(30):
                    data = await self.get(f"https://api.lever.co/v0/postings/{board}",
                                          {"mode":"json","skip":page*100,"limit":100})
                    if not isinstance(data, list):
                        raise FetchError("Invalid Lever response")
                    ids = tuple(str(x.get("id")) for x in data if isinstance(x, dict))
                    if data and ids in seen:
                        raise FetchError("Repeated page")
                    seen.add(ids)
                    rows.extend(data)
                    if len(data) < 100:
                        complete = True
                        break
                if not complete:
                    status, error = "partial", "Page cap reached"
            elif source == "himalayas":
                for page in range(1, s["pages"]+1):
                    data = await self.get("https://himalayas.app/jobs/api/search",
                        {"q":s["query"],"country":"IN","sort":"recent","page":page,"ai_training":"hide"})
                    if not isinstance(data, dict) or not isinstance(data.get("jobs"), list):
                        raise FetchError("Invalid Himalayas response")
                    rows.extend(data["jobs"])
                    if not data["jobs"] or (isinstance(data.get("totalCount"),int) and len(rows)>=data["totalCount"]):
                        break
                # Search results are never authoritative board snapshots.
            elif source == "hn_yc":
                base = "https://hacker-news.firebaseio.com/v0"
                ids = await self.get(base + "/jobstories.json")
                if not isinstance(ids, list):
                    raise FetchError("Invalid HN job stories")
                ids = list(dict.fromkeys(i for i in ids if type(i) is int and i > 0))[:s["max_items"]]
                cutoff = (utcnow() - timedelta(days=s["max_age_days"])).timestamp()
                async def item(i):
                    try:
                        return await self.get(f"{base}/item/{i}.json")
                    except FetchError:
                        return False
                posts = await asyncio.gather(*(item(i) for i in ids))
                for post in posts:
                    if post is False:
                        status, error = "partial", "One or more HN items failed"
                    elif isinstance(post, dict) and post.get("type") == "job" and not post.get("dead") and not post.get("deleted"):
                        if isinstance(post.get("time"), (int,float)) and post["time"] >= cutoff:
                            rows.append(post)
                # A rolling feed, never a complete employer snapshot.
            elif source == "jooble":
                # No automatic retry: a free India key has a daily quota.
                # Never emit exceptions containing the secret URL.
                key = os.environ.get("JOOBLE_API_KEY", "").strip()
                if not key:
                    raise FetchError("Jooble key not configured")
                try:
                    async with self.sem:
                        r = await self.client.post(
                            "https://in.jooble.org/api/" + quote(key, safe=""),
                            json={"keywords":s["query"], "location":s["location"], "page":1,
                                  "ResultOnPage":s["results_per_query"]})
                    if r.status_code != 200:
                        raise FetchError(f"Jooble HTTP {r.status_code}")
                    data = r.json()
                except httpx.RequestError:
                    raise FetchError("Jooble network error") from None
                except ValueError:
                    raise FetchError("Invalid Jooble JSON") from None
                if not isinstance(data, dict) or not isinstance(data.get("jobs"), list):
                    raise FetchError("Invalid Jooble response")
                rows = data["jobs"]
                # Search results aren't authoritative for closing a job.
            else:
                raise FetchError("Unknown source")
        except (FetchError, TypeError, KeyError, AttributeError) as exc:
            status, error = ("partial" if rows else "error"), str(exc)[:150]
            complete = False
        scope_id = source + ":" + (s.get("board") or s["query"])
        result = {"scope":scope_id,"source":source,"company":s.get("company",""),
                  "fetched_at":iso(),"status":status,"complete":complete,"error":error,"records":rows}
        print(scope_id, status, len(rows), error, sep=" | ", flush=True)
        return result

async def collect(config, client=None):
    boards = [s for s in config["boards"] if s.get("enabled", True) and s["source"] in DIRECT_SOURCES]
    search = [{"source":"himalayas","query":q,"pages":min(2,int(config["himalayas"]["max_pages"]))}
              for q in config.get("himalayas",{}).get("queries",[]) if config["himalayas"].get("enabled")]
    hn = config.get("hn_yc", {})
    if hn.get("enabled"):
        search.append({"source":"hn_yc","query":"jobs",
                       "max_items":max(1,min(200,int(hn.get("max_items",80)))),
                       "max_age_days":max(1,min(30,int(hn.get("max_age_days",14))))})
    jooble = config.get("jooble", {})
    if jooble.get("enabled"):
        if os.getenv("JOOBLE_API_KEY", "").strip():
            queries = list(dict.fromkeys(jooble.get("queries", [])))
            count = min(3,len(queries),max(1,int(jooble.get("queries_per_run",3))))
            if count:
                # Rotate by UTC hour, not by job count. At most 72 scheduled calls/day.
                offset = (int(utcnow().timestamp()) // 3600 * count) % len(queries)
                search.extend({"source":"jooble","query":queries[(offset+i)%len(queries)],
                               "location":jooble.get("location","India"),
                               "results_per_query":max(1,min(50,int(jooble.get("results_per_query",50))))}
                              for i in range(count))
        else:
            print("Jooble: skipped (configure JOOBLE_API_KEY to enable general search)",flush=True)
    if not boards and not search:
        raise ValueError("No sources configured")
    async def fetch(c):
        collector = Collector(c)
        async def sequential():
            return [await collector.scope(s) for s in search]
        a,b = await asyncio.gather(asyncio.gather(*(collector.scope(s) for s in boards)),sequential())
        return list(a)+b
    if client is not None:
        scopes = await fetch(client)
    else:
        async with httpx.AsyncClient(timeout=httpx.Timeout(30,connect=10),
            headers={"User-Agent":"PersonalJobIntelligence/2.0","Accept":"application/json"}) as c:
            scopes = await fetch(c)
    batch_id = utcnow().strftime("%Y%m%dT%H%M%S%fZ-") + uuid.uuid4().hex[:12]
    return {"version":1,"batch_id":batch_id,"completed_at":iso(),"scopes":scopes}

def save_batch(batch, directory):
    directory = Path(directory)
    directory.mkdir(parents=True,exist_ok=True)
    path = directory / batch_name(batch["batch_id"])
    with gzip.open(path.with_suffix(".tmp"), "wt", encoding="utf-8") as f:
        json.dump(batch,f,ensure_ascii=False,allow_nan=False,separators=(",",":"))
    path.with_suffix(".tmp").replace(path)
    return path
