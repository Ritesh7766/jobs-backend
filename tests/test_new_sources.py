import asyncio, os
from datetime import datetime, timezone
from unittest import TestCase
from unittest.mock import patch
import httpx
from src.collect import Collector, collect
from src.normalize import normalize
from src.warehouse import prepare
from src.common import SOURCES
from test_pipeline import BATCH, SCOPE, TS

class ExpandedSourceTests(TestCase):
    def test_jooble_response_and_date(self):
        raw={"id":42,"title":"Data Engineer","company":"Example","location":"India",
             "link":"https://in.jooble.org/jdp/42","updated":TS,"snippet":"Python and Spark"}
        async def run():
            def handler(request):
                self.assertEqual(request.method,"POST")
                self.assertEqual(request.url.host,"in.jooble.org")
                return httpx.Response(200,json={"jobs":[raw],"totalCount":1})
            async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
                return await Collector(client).scope({"source":"jooble","query":"data engineer",
                    "location":"India","results_per_query":50})
        with patch.dict(os.environ,{"JOOBLE_API_KEY":"test-token"}):
            result=asyncio.run(run())
        self.assertFalse(result["complete"])
        self.assertEqual(result["status"],"success")
        job=normalize(raw,result)
        self.assertEqual(job["eligibility"],"India")
        self.assertIsNone(job["published_at"])
        self.assertEqual(job["updated_at"],TS)
        bronze,_,_,checks=prepare(dict(BATCH,scopes=[dict(result,complete=True)]),set())
        self.assertFalse(bronze[0]["complete"])
        self.assertEqual(checks,[])
    def test_jooble_denied_without_secret_in_error(self):
        async def run():
            async with httpx.AsyncClient(transport=httpx.MockTransport(lambda r:httpx.Response(403))) as client:
                return await Collector(client).scope({"source":"jooble","query":"data engineer",
                    "location":"India","results_per_query":50})
        with patch.dict(os.environ,{"JOOBLE_API_KEY":"test-secret"}):
            result=asyncio.run(run())
        self.assertEqual(result["status"],"error")
        self.assertNotIn("test-secret",result["error"])
    def test_yc_hn_feed(self):
        now=int(datetime.now(timezone.utc).timestamp())
        post={"id":123,"type":"job","title":"StartCo (YC W24) is hiring data engineers in India",
              "url":"https://example.com/jobs/1","time":now,"text":"Python and SQL"}
        async def run():
            def handler(request):
                return httpx.Response(200,json=[123] if request.url.path.endswith("jobstories.json") else post)
            async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
                return await Collector(client).scope({"source":"hn_yc","query":"jobs","max_items":80,"max_age_days":14})
        result=asyncio.run(run())
        self.assertEqual(result["records"],[post])
        self.assertFalse(result["complete"])
        job=normalize(post,result)
        self.assertEqual(job["company"],"StartCo")
        self.assertEqual(job["role"],"Data engineering")
        self.assertEqual(job["eligibility"],"India")
        self.assertIsNotNone(job["published_at"])
    def test_yc_unspecified_remote_is_review(self):
        job=normalize({"type":"job","id":42,"title":"StartCo (YC S25) is hiring a backend engineer (Remote)",
                       "time":1760000000},dict(SCOPE,source="hn_yc",scope="hn_yc:jobs"))
        self.assertEqual(job["eligibility"],"Review")
    def test_jooble_rotating_cap(self):
        calls=[]
        async def run():
            def handler(request):
                calls.append(request)
                return httpx.Response(200,json={"jobs":[],"totalCount":0})
            async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
                return await collect({"boards":[],"jooble":{"enabled":True,
                    "queries":["a","b","c","d","e","f"],"queries_per_run":9}},client)
        with patch.dict(os.environ,{"JOOBLE_API_KEY":"test-token"}):
            result=asyncio.run(run())
        self.assertEqual(len(calls),3)
        self.assertEqual(len(result["scopes"]),3)
        self.assertTrue({"jooble","hn_yc"}<=SOURCES)
