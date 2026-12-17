"""Pull an append-only order change feed into a local SQLite projection."""

import sqlite3
import time
from contextlib import closing
from pathlib import Path
from typing import Literal

import httpx
from pydantic import BaseModel, ConfigDict, Field


class Order(BaseModel):
    model_config = ConfigDict(strict=True, extra="forbid")
    order_id: str = Field(pattern=r"^[A-Za-z0-9][A-Za-z0-9_-]{0,47}$")
    revision: int = Field(gt=0, le=2**53 - 1)
    amount_cents: int = Field(ge=0, le=10**10)
    status: Literal["paid", "shipped", "refunded"]


class Page(BaseModel):
    model_config = ConfigDict(strict=True, extra="forbid")
    cursor: int = Field(ge=0, le=2**53 - 1)
    has_more: bool
    items: list[Order] = Field(max_length=1000)


class FeedError(Exception):
    """The upstream source violated the change-feed contract."""


class Busy(Exception):
    """Another importer already advanced this checkpoint."""


def connect(path: Path):
    db = sqlite3.connect(path, timeout=5)
    db.row_factory = sqlite3.Row
    db.executescript("""
        CREATE TABLE IF NOT EXISTS checkpoint(
          id INTEGER PRIMARY KEY CHECK(id=1), cursor INTEGER NOT NULL
        );
        INSERT OR IGNORE INTO checkpoint VALUES(1,0);
        CREATE TABLE IF NOT EXISTS orders(
          order_id TEXT PRIMARY KEY, revision INTEGER NOT NULL,
          amount_cents INTEGER NOT NULL, status TEXT NOT NULL
        );
        CREATE TABLE IF NOT EXISTS batches(
          cursor INTEGER PRIMARY KEY, inserted INTEGER NOT NULL,
          updated INTEGER NOT NULL, ignored INTEGER NOT NULL,
          committed_at TEXT DEFAULT CURRENT_TIMESTAMP
        );
    """)
    return db


def checkpoint(db):
    return db.execute("SELECT cursor FROM checkpoint").fetchone()[0]


def commit_page(db, start, page):
    if page.cursor <= start:
        raise FeedError("Cursor must advance on each nonempty page")
    counts = {"inserted": 0, "updated": 0, "ignored": 0}
    # Reserve the write lock only after the network request has completed.
    with db:
        changed = db.execute(
            "UPDATE checkpoint SET cursor=? WHERE cursor=?", (page.cursor, start)
        )
        if not changed.rowcount:
            raise Busy()
        for order in page.items:
            old = db.execute(
                "SELECT * FROM orders WHERE order_id=?", (order.order_id,)
            ).fetchone()
            if old and old["revision"] >= order.revision:
                if (
                    old["revision"] == order.revision
                    and dict(old) != order.model_dump()
                ):
                    raise FeedError("Different payloads share the same order revision")
                counts["ignored"] += 1
                continue
            db.execute(
                """
                INSERT INTO orders VALUES(:order_id,:revision,:amount_cents,:status)
                ON CONFLICT(order_id) DO UPDATE SET revision=excluded.revision,
                    amount_cents=excluded.amount_cents, status=excluded.status
            """,
                order.model_dump(),
            )
            counts["updated" if old else "inserted"] += 1
        db.execute(
            """INSERT INTO batches(cursor, inserted, updated, ignored)
                      VALUES(:cursor, :inserted, :updated, :ignored)""",
            dict(cursor=page.cursor, **counts),
        )
    return counts


def fetch(client, cursor, sleep=time.sleep):
    for attempt in range(3):
        try:
            response = client.get("/changes", params={"after": cursor})
        except httpx.TransportError:
            if attempt == 2:
                raise
            delay = 0.25 * 2**attempt
        else:
            if response.status_code not in (429, 500, 502, 503, 504) or attempt == 2:
                response.raise_for_status()
                return Page.model_validate_json(response.content)
            retry = response.headers.get("retry-after")
            if retry is not None and (
                not retry.isdecimal() or len(retry) > 2 or int(retry) > 10
            ):
                response.raise_for_status()
            delay = int(retry) if retry else 0.25 * 2**attempt
        sleep(delay)


def synchronize(path, client, max_pages=100):
    totals = {"inserted": 0, "updated": 0, "ignored": 0}
    pages = 0
    with closing(connect(path)) as db:
        cursor = checkpoint(db)
        for _ in range(max_pages):
            page = fetch(client, cursor)
            if not page.items:
                if page.has_more or page.cursor != cursor:
                    raise FeedError("Unexpected empty page")
                break
            counts = commit_page(db, cursor, page)
            pages += 1
            cursor = page.cursor
            for key in totals:
                totals[key] += counts[key]
            if not page.has_more:
                break
        return dict(cursor=cursor, pages=pages, has_more=page.has_more, **totals)
