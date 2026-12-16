# Leasebox

Leasebox coordinates background workers on one machine through a shared SQLite file. A worker claims a job for a fixed interval. If the worker crashes, the next claim after expiry can pick up the work with a fresh token. The old worker can no longer acknowledge it.

## Try it

Use Python 3.10+ with SQLite. Run the following in a fresh directory containing the source.

    python leasebox.py put thumbnail-42 '{"file":"sample.jpg"}' --priority 5 --attempts 3
    python leasebox.py claim --seconds 60
    python leasebox.py counts

Copy the returned token into the next command within 60 seconds.

    python leasebox.py ack thumbnail-42 TOKEN
    python leasebox.py counts

Use retry in place of ack to release a failed job. Run the full suite with python -m unittest -v. The tests use temporary databases, separate CLI processes and eight concurrent worker threads.

## Behavior

All commands accept --db PATH before the subcommand. The default is jobs.sqlite. Claim returns JSON null when nothing is due. Larger priorities run first, then earliest availability and insertion order. Repeating put with the same ID and parameters is safe. Conflicting input returns exit code 2.

A claim reserves the SQLite writer before choosing a row. Each worker needs its own Queue connection. Process the payload outside the transaction. Retry delays start at one second and double up to five minutes. The final failed attempt moves to dead. Expired leases are recovered by claim, so counts reflects stored state until the next claim.

Use a local disk and a common system clock. Delivery is at least once within the retry budget. Make external effects idempotent using the job ID, since a worker can crash between writing output and acknowledging it. Choose a lease long enough for the task. Finished and dead rows stay in the database for inspection and deduplication.
