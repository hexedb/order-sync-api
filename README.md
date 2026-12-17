# Order Sync · FastAPI and SQLite

A shop export can arrive in pages, repeat old orders and stop halfway through. This small service keeps the latest version of each order, records a checkpoint per successful page and exports the resulting snapshot as CSV.

![Order sync sample run, three committed pages and a replay](preview.png)

[Sample CSV](orders.csv) · [API routes](api.py) · [Checkpoint logic](sync.py) · [Failure tests](test_sync.py)

## Try a restart in two minutes

Use Python 3.11 in a virtual environment. From this directory run

```sh
python -m pip install -r requirements.txt
python -m unittest -v
python -m uvicorn api:app --host 127.0.0.1 --port 8000
```

Open [the interactive API](http://127.0.0.1:8000/docs) and use **Try it out**. The built-in synthetic feed runs in memory and needs no credentials. Start with a fresh demo database.

1. Call `POST /sync?max_pages=1`. The response shows 50 inserts and more pages available.
2. Restart the server in the same folder. Call `POST /sync` with the default limit. The remaining two pages insert 70 orders, update 26 and ignore 4 old events.
3. Call it once more. This time there are zero writes to the order table.
4. Inspect [the summary](http://127.0.0.1:8000/summary), [all orders](http://127.0.0.1:8000/orders.csv) or [only refunds](http://127.0.0.1:8000/orders.csv?status=refunded). Status totals represent face amounts in cents, without netting refunds.

## Connect a compatible feed

Set `FEED_URL` to a trusted base URL and optionally `FEED_TOKEN` to a bearer token over HTTPS. Set `ORDER_DB` to a distinct file for each feed. Defaults are `demo.db` locally and `source.db` for a configured source. Keep credentials and real exports outside version control.

The upstream must implement `GET /changes?after=0` with an append-only, increasing integer cursor and at most 1,000 items per page.

```json
{
  "cursor": 1,
  "has_more": false,
  "items": [
    {"order_id":"SO-1001","revision":1,"amount_cents":1337,"status":"paid"}
  ]
}
```

Use positive per-order revisions, nonnegative USD cents and one of `paid`, `shipped` or `refunded`. An empty terminal page echoes the requested cursor. Other provider schemas require an adapter.

## What happens on failure?

| Condition | Behavior |
| --- | --- |
| Transient transport error, 429 or selected 5xx | Up to three attempts per page. Numeric Retry-After up to 10 seconds is honored. Longer or unsupported hints stop the run. |
| Invalid page or conflicting payload at the current revision | HTTP 502. The failing page leaves no partial writes. Earlier pages remain committed. |
| Another worker advances the cursor | HTTP 409. Retry from the saved checkpoint. |
| Replayed or older event | The existing row stays intact. The batch records an ignored event. |

The service is a local integration example. It has no inbound authentication. Keep it on loopback. Before deployment add access controls, request limits, database backups and monitoring. The summary includes the last ten committed batches. Individual historical payloads are not retained.

Independent portfolio demo built with AI assistance. No live store or customer records are used.
