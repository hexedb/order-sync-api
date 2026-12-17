"""Local order sync service. Run with uvicorn api:app."""

import csv
import io
import os
from contextlib import closing
from pathlib import Path
from typing import Literal

import httpx
from fastapi import FastAPI, HTTPException, Query
from fastapi.responses import StreamingResponse
from pydantic import ValidationError
from sync import Busy, FeedError, checkpoint, connect, synchronize


def demo_feed(request):
    """Three pages of deterministic synthetic changes, including replayed events."""
    cursor = int(request.url.params["after"])
    events = [
        {
            "order_id": f"SO-{1000 + i}",
            "revision": 1,
            "amount_cents": 1200 + 137 * i,
            "status": "paid",
        }
        for i in range(1, 121)
    ]
    events.extend([dict(o, revision=2, status="shipped") for o in events[:22]])
    events.extend([dict(o, revision=2, status="refunded") for o in events[22:26]])
    events.extend(events[:4])
    stop = min(cursor + 50, len(events))
    return httpx.Response(
        200,
        json={
            "items": events[cursor:stop],
            "cursor": stop,
            "has_more": stop < len(events),
        },
    )


def create_app(path, client_factory):
    app = FastAPI(
        title="Order Sync",
        version="1.0",
        description="Pull changes, inspect checkpoints and export a current order snapshot.",
    )

    @app.post("/sync")
    def pull(max_pages: int = Query(100, ge=1, le=100)):
        try:
            with client_factory() as client:
                return synchronize(path, client, max_pages)
        except Busy:
            raise HTTPException(
                409, "Checkpoint changed. Retry from current position."
            ) from None
        except (FeedError, ValidationError, httpx.HTTPError):
            raise HTTPException(
                502, "Feed unavailable or invalid. Check /summary before retrying."
            ) from None

    @app.get("/summary")
    def summary():
        with closing(connect(path)) as db:
            db.execute("BEGIN")
            groups = db.execute("""SELECT status, count(*) as orders, sum(amount_cents) as amount_cents
                                 FROM orders GROUP BY status ORDER BY status""").fetchall()
            batches = db.execute(
                "SELECT * FROM batches ORDER BY cursor DESC LIMIT 10"
            ).fetchall()
            return {
                "cursor": checkpoint(db),
                "by_status": [dict(r) for r in groups],
                "recent_batches": [dict(r) for r in batches],
            }

    @app.get("/orders.csv")
    def export(status: Literal["paid", "shipped", "refunded"] | None = None):
        def generate():
            buf = io.StringIO()
            writer = csv.writer(buf)
            writer.writerow(["order_id", "revision", "status", "amount_usd"])
            with closing(connect(path)) as db:
                rows = db.execute(
                    """SELECT * FROM orders WHERE ? IS NULL OR status=?
                                   ORDER BY order_id""",
                    (status, status),
                )
                for row in rows:
                    dollars, cents = divmod(row["amount_cents"], 100)
                    writer.writerow(
                        [
                            row["order_id"],
                            row["revision"],
                            row["status"],
                            f"{dollars}.{cents:02d}",
                        ]
                    )
                    if buf.tell() >= 32768:
                        yield buf.getvalue()
                        buf.seek(0)
                        buf.truncate()
                yield buf.getvalue()

        return StreamingResponse(
            generate(),
            media_type="text/csv",
            headers={"Content-Disposition": "attachment; filename=orders.csv"},
        )

    return app


def configured_client():
    url = os.getenv("FEED_URL")
    if not url:
        return httpx.Client(
            base_url="https://demo.invalid", transport=httpx.MockTransport(demo_feed)
        )
    token = os.getenv("FEED_TOKEN")
    if token and httpx.URL(url).scheme != "https":
        raise RuntimeError("Bearer tokens require HTTPS")
    return httpx.Client(
        base_url=url,
        headers={"Authorization": f"Bearer {token}"} if token else {},
        timeout=10,
    )


app = create_app(
    Path(os.getenv("ORDER_DB", "source.db" if os.getenv("FEED_URL") else "demo.db")),
    configured_client,
)
