"""Single-host SQLite queue with expiring claims and bounded retries."""
import argparse
import json
import sqlite3
import time
import uuid
from contextlib import closing


class Queue:
    def __init__(self, path, clock=time.time):
        self.clock = clock
        self.db = sqlite3.connect(path, timeout=10)
        self.db.row_factory = sqlite3.Row
        self.db.execute("""CREATE TABLE IF NOT EXISTS jobs(
            id TEXT PRIMARY KEY, payload TEXT NOT NULL, priority INTEGER NOT NULL,
            max_attempts INTEGER NOT NULL, attempts INTEGER DEFAULT 0,
            state TEXT DEFAULT 'ready', token TEXT, available REAL NOT NULL)""")

    def close(self):
        self.db.close()

    def put(self, key, payload, priority=0, attempts=3):
        if not key.strip() or type(attempts) is not int or attempts < 1:
            raise ValueError("provide a job ID and positive attempt limit")
        encoded = json.dumps(payload, sort_keys=True, allow_nan=False)
        with self.db:
            result = self.db.execute("""INSERT INTO jobs(id,payload,priority,max_attempts,available)
                VALUES(?,?,?,?,?) ON CONFLICT(id) DO NOTHING""",
                (key, encoded, priority, attempts, self.clock()))
            existing = self.db.execute(
                "SELECT payload, priority, max_attempts FROM jobs WHERE id=?", (key,)).fetchone()
            if tuple(existing) != (encoded, priority, attempts):
                raise ValueError("job ID already used with different parameters")
            return bool(result.rowcount)

    def claim(self, seconds=60):
        if type(seconds) is not int or seconds < 1:
            raise ValueError("lease must be a positive integer")
        with self.db:
            self.db.execute("BEGIN IMMEDIATE")
            now = self.clock()
            self.db.execute("""UPDATE jobs SET state='dead', token=NULL
                WHERE state='leased' AND available<=? AND attempts>=max_attempts""", (now,))
            job = self.db.execute("""SELECT * FROM jobs
                WHERE state IN ('ready','leased') AND available<=?
                ORDER BY priority DESC, available, rowid LIMIT 1""", (now,)).fetchone()
            if job is None:
                return None
            token = uuid.uuid4().hex
            self.db.execute("""UPDATE jobs SET state='leased', token=?, available=?,
                attempts=attempts+1 WHERE id=?""", (token, now+seconds, job["id"]))
            return dict(id=job["id"], token=token, expires=now+seconds,
                        attempt=job["attempts"]+1, payload=json.loads(job["payload"]))

    def finish(self, key, token, retry=False):
        with self.db:
            self.db.execute("BEGIN IMMEDIATE")
            now = self.clock()
            job = self.db.execute("""SELECT attempts,max_attempts FROM jobs
                WHERE id=? AND token=? AND state='leased' AND available>?""",
                (key, token, now)).fetchone()
            if job is None:
                raise ValueError("expired or invalid claim")
            state = "done"
            delay = 0
            if retry:
                state = "dead" if job["attempts"] >= job["max_attempts"] else "ready"
                delay = min(300, 2 ** min(9, job["attempts"]-1))
            self.db.execute("UPDATE jobs SET state=?, token=NULL, available=? WHERE id=?",
                            (state, now+delay, key))
            return state

    def counts(self):
        return dict(self.db.execute("SELECT state,count(*) FROM jobs GROUP BY state"))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--db", default="jobs.sqlite")
    commands = parser.add_subparsers(dest="action", required=True)
    put = commands.add_parser("put")
    put.add_argument("key")
    put.add_argument("payload", type=json.loads)
    put.add_argument("--priority", type=int, default=0)
    put.add_argument("--attempts", type=int, default=3)
    commands.add_parser("claim").add_argument("--seconds", type=int, default=60)
    for action in ("ack", "retry"):
        sub = commands.add_parser(action)
        sub.add_argument("key")
        sub.add_argument("token")
    commands.add_parser("counts")
    args = parser.parse_args()
    try:
        with closing(Queue(args.db)) as queue:
            if args.action == "put":
                result = {"created": queue.put(args.key, args.payload, args.priority, args.attempts)}
            elif args.action == "claim":
                result = queue.claim(args.seconds)
            elif args.action == "counts":
                result = queue.counts()
            else:
                result = queue.finish(args.key, args.token, args.action == "retry")
            print(json.dumps(result))
    except (sqlite3.Error, ValueError, OverflowError) as exc:
        parser.error(str(exc))


if __name__ == "__main__":
    main()
