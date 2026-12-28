import asyncio,gzip,json,tempfile
from pathlib import Path
from types import SimpleNamespace
from unittest import TestCase
from unittest.mock import Mock

import httpx
from src.collect import Collector,save_batch
from src.common import PUBLIC_FIELDS, public_url,validate_snapshot, volume
from src.hourly import execute,find_job
from src.normalize import normalize
from src.warehouse import prepare,validate_batch

BID="20261228T120000000000Z-123456789abc"
TS="2026-12-28T12:00:00+00:00"
RAW={"id":1,"title":"Data Engineer","location":{"name":"Bengaluru, India"},
     "absolute_url":"https://boards.greenhouse.io/example/jobs/1?utm_source=x","updated_at":TS,"content":"Python and Spark"}
SCOPE={"scope":"greenhouse:example","source":"greenhouse","company":"Example",
       "fetched_at":TS,"status":"success","complete":True,"error":"","records":[RAW]}
BATCH={"version":1,"batch_id":BID,"completed_at":TS,"scopes":[SCOPE]}
JOB={"job_id":"a"*64,"company":"Example","title":"Data Engineer","location":"Bengaluru",
      "role":"Data engineering","eligibility":"India","published_at":None,"updated_at":TS,
      "first_seen_at":TS,"last_seen_at":TS,"source":"greenhouse","url":"https://example.com/job/1",
      "skills":["Python"],"score":45,"baseline":True}
SNAP={"version":1,"batch_id":BID,"generated_at":TS,"total":1,"jobs":[JOB],
      "sources":[{"source":"greenhouse","successful":1,"failed":0,"partial":0,"observed":1}]}

class NormalizeTests(TestCase):
    def test_greenhouse_updates_not_published(self):
        j=normalize(RAW,SCOPE)
        self.assertEqual(j["role"],"Data engineering")
        self.assertEqual(j["eligibility"],"India")
        self.assertIsNone(j["published_at"])
        self.assertEqual(j["updated_at"],TS)
        self.assertIn("Spark",j["skills"])
        self.assertNotIn("utm_",j["url"])
    def test_remote_not_automatically_india(self):
        self.assertEqual(normalize(dict(RAW,location={"name":"Remote, US"}),SCOPE)["eligibility"],"Review")
        self.assertEqual(normalize(dict(RAW,location={"name":"New York"}),SCOPE)["eligibility"],"Outside India")
    def test_ashby_last_published(self):
        j=normalize({"id":"x","title":"Backend Engineer","location":"India","jobUrl":"https://jobs.ashbyhq.com/example/1",
            "publishedAt":TS,"isListed":True},dict(SCOPE,source="ashby",scope="ashby:x"))
        self.assertEqual(j["published_at"],TS)
    def test_unlisted(self):
        self.assertIsNone(normalize({"isListed":False},dict(SCOPE,source="ashby",scope="ashby:x")))
    def test_url_security(self):
        for u in ("javascript:alert(1)","https://user:pass@example.com/x","file:///tmp/a"):
            self.assertIsNone(public_url(u))
        self.assertEqual(public_url("https://example.com/job?id=2&token=abc&utm_source=x"),"https://example.com/job?id=2")
    def test_duplicate_or_invalid_rows_disable_closure(self):
        b=dict(BATCH,scopes=[dict(SCOPE,records=[RAW,RAW,{}])])
        bronze,rejects,listings,checks=prepare(b,set())
        self.assertEqual(len(listings),1)
        self.assertEqual(len(rejects),1)
        self.assertEqual(bronze[0]["status"],"partial")
        self.assertEqual(checks,[])
    def test_baseline_and_complete_scope(self):
        self.assertTrue(prepare(BATCH,set())[2][0]["baseline"])
        self.assertFalse(prepare(BATCH,{SCOPE["scope"]})[2][0]["baseline"])
        self.assertTrue(prepare(BATCH,set())[3])
        self.assertFalse(prepare(dict(BATCH,scopes=[dict(SCOPE,status="error",complete=False,records=[])]),set())[3])

class CollectorTests(TestCase):
    def test_greenhouse_mocked(self):
        async def main():
            def respond(req):
                self.assertIn("boards-api.greenhouse.io",str(req.url))
                return httpx.Response(200,json={"jobs":[RAW],"meta":{"total":1}})
            async with httpx.AsyncClient(transport=httpx.MockTransport(respond)) as c:
                return await Collector(c).scope({"source":"greenhouse","board":"example","company":"Example"})
        r=asyncio.run(main())
        self.assertTrue(r["complete"])
        self.assertEqual(r["records"],[RAW])
    def test_blocked_api_not_success(self):
        async def main():
            async with httpx.AsyncClient(transport=httpx.MockTransport(lambda req:httpx.Response(403))) as c:
                return await Collector(c).scope({"source":"greenhouse","board":"example","company":"Example"})
        r=asyncio.run(main())
        self.assertEqual(r["status"],"error")
        self.assertFalse(r["complete"])
    def test_batch_roundtrip(self):
        with tempfile.TemporaryDirectory() as d:
            path=save_batch(BATCH,Path(d))
            with gzip.open(path,"rt") as f:
                self.assertEqual(validate_batch(json.load(f),path.name),BATCH)

class PublishTests(TestCase):
    def test_public_contract(self):
        self.assertEqual(validate_snapshot(SNAP,BID),SNAP)
        self.assertEqual(set(JOB),set(PUBLIC_FIELDS))
        with self.assertRaises(ValueError):
            validate_snapshot(dict(SNAP,jobs=[dict(JOB,application_notes="private")]),BID)
        with self.assertRaises(ValueError):
            validate_snapshot(dict(SNAP,jobs=[JOB,JOB]),BID)
    def test_wrong_batch_never_publishes(self):
        with self.assertRaises(ValueError):
            validate_snapshot(SNAP,"20261228T130000000000Z-123456789abc")
    def test_full_mock_upload_run_download(self):
        w=Mock()
        w.jobs.run_now.return_value.result.return_value=SimpleNamespace(run_id=42,state=SimpleNamespace(result_state="SUCCESS"))
        def download(remote,local,overwrite):
            self.assertTrue(remote.endswith(BID+".json"))
            Path(local).write_text(json.dumps(SNAP))
        w.files.download_to.side_effect=download
        with tempfile.TemporaryDirectory() as d:
            p=execute(w,77,"workspace","job_intelligence_v2",BATCH,d)
            self.assertEqual(json.loads(p.read_text()),SNAP)
        w.jobs.run_now.assert_called_once_with(job_id=77,job_parameters={"batch_id":BID},idempotency_token=BID)
        self.assertTrue(w.files.upload_from.call_args.args[0].startswith(volume("workspace","job_intelligence_v2")))
    def test_failed_run_no_publication(self):
        w=Mock()
        w.jobs.run_now.return_value.result.return_value=SimpleNamespace(run_id=42,state=SimpleNamespace(result_state="FAILED"))
        with tempfile.TemporaryDirectory() as d:
            with self.assertRaises(RuntimeError):
                execute(w,77,"workspace","job_intelligence_v2",BATCH,d)
            self.assertFalse((Path(d)/"jobs.json").exists())
        w.files.download_to.assert_not_called()
    def test_job_preflight(self):
        w=Mock()
        params={"catalog":"workspace","schema":"job_intelligence_v2"}
        settings={"name":"job-intelligence-v2-warehouse","tasks":[{"task_key":key,"notebook_task":{"base_parameters":params}}
            for key in ("process_landing","export_dashboard")]}
        w.jobs.get.return_value.settings.as_dict.return_value=settings
        self.assertEqual(find_job(w,"workspace","job_intelligence_v2",123),123)
        settings["schedule"]={"pause_status":"UNPAUSED"}
        with self.assertRaises(RuntimeError):
            find_job(w,"workspace","job_intelligence_v2",123)
