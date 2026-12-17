import csv
import tempfile
import unittest
from contextlib import closing
from pathlib import Path

import httpx
from api import create_app, demo_feed
from sync import Busy, Page, checkpoint, commit_page, connect, fetch


def client(handler):
    return httpx.Client(
        base_url="https://test.invalid", transport=httpx.MockTransport(handler)
    )


class TestSync(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.path = Path(tmp.name) / "test.db"
        self.handler = demo_feed
        app = create_app(self.path, lambda: client(self.handler))
        self.api = httpx.AsyncClient(
            base_url="http://local", transport=httpx.ASGITransport(app=app)
        )
        self.addAsyncCleanup(self.api.aclose)

    async def test_complete_replay_and_export(self):
        result = await self.api.post("/sync")
        self.assertEqual(
            result.json(),
            {
                "cursor": 150,
                "pages": 3,
                "inserted": 120,
                "updated": 26,
                "ignored": 4,
                "has_more": False,
            },
        )
        self.assertEqual((await self.api.post("/sync")).json()["pages"], 0)
        rows = list(
            csv.DictReader((await self.api.get("/orders.csv")).text.splitlines())
        )
        self.assertEqual(len({r["order_id"] for r in rows}), 120)
        self.assertEqual(
            rows[0],
            {
                "order_id": "SO-1001",
                "revision": "2",
                "status": "shipped",
                "amount_usd": "13.37",
            },
        )
        self.assertEqual(
            len((await self.api.get("/orders.csv?status=refunded")).text.splitlines()),
            5,
        )
        self.assertEqual(
            (await self.api.get("/orders.csv?status=unknown")).status_code, 422
        )

    async def test_bounded_sync(self):
        first = (await self.api.post("/sync?max_pages=1")).json()
        self.assertTrue(first["has_more"])
        self.assertEqual(first["cursor"], 50)
        self.assertEqual((await self.api.post("/sync")).json()["inserted"], 70)

    async def test_restart_after_failed_second_page(self):
        def broken(req):
            return (
                demo_feed(req)
                if req.url.params["after"] == "0"
                else httpx.Response(403)
            )

        self.handler = broken
        self.assertEqual((await self.api.post("/sync")).status_code, 502)
        self.assertEqual((await self.api.get("/summary")).json()["cursor"], 50)
        self.handler = demo_feed
        self.assertEqual((await self.api.post("/sync")).json()["pages"], 2)

    async def test_revision_collision_rolls_back_whole_batch(self):
        def conflict(req):
            page = demo_feed(req).json()
            page["items"].append(dict(page["items"][0], amount_cents=0))
            return httpx.Response(200, json=page)

        self.handler = conflict
        self.assertEqual((await self.api.post("/sync")).status_code, 502)
        self.assertEqual(
            (await self.api.get("/summary")).json(),
            {"cursor": 0, "by_status": [], "recent_batches": []},
        )

    async def test_invalid_page(self):
        base = {"order_id": "A", "status": "paid", "amount_cents": 10, "revision": 1}
        for record in [
            dict(base, order_id="=A1"),
            dict(base, amount_cents=-1),
            dict(base, revision=True),
            dict(base, status="bad"),
        ]:
            self.handler = lambda req, record=record: httpx.Response(
                200, json={"items": [base, record], "cursor": 1, "has_more": False}
            )
            self.assertEqual((await self.api.post("/sync")).status_code, 502)
            self.assertEqual((await self.api.get("/summary")).json()["cursor"], 0)

    async def test_stalled_cursor(self):
        self.handler = lambda req: httpx.Response(
            200, json={"items": [], "cursor": 0, "has_more": True}
        )
        self.assertEqual((await self.api.post("/sync")).status_code, 502)

    def test_writer_race(self):
        page = Page(
            cursor=1,
            items=[
                {"order_id": "A", "status": "paid", "amount_cents": 10, "revision": 1}
            ],
            has_more=False,
        )
        with closing(connect(self.path)) as a, closing(connect(self.path)) as b:
            start = checkpoint(a)
            commit_page(b, start, page)
            with self.assertRaises(Busy):
                commit_page(a, start, page)
            self.assertEqual(checkpoint(a), 1)

    def test_retry_budget(self):
        sleeps = []
        with (
            client(lambda req: httpx.Response(503)) as c,
            self.assertRaises(httpx.HTTPStatusError),
        ):
            fetch(c, 0, sleeps.append)
        self.assertEqual(sleeps, [0.25, 0.5])

    def test_rate_limit_then_success(self):
        sleeps = []

        def limited(req):
            return (
                demo_feed(req)
                if sleeps
                else httpx.Response(429, headers={"Retry-After": "2"})
            )

        with client(limited) as c:
            self.assertEqual(fetch(c, 0, sleeps.append).cursor, 50)
        self.assertEqual(sleeps, [2])
