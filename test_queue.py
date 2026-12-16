import json
import subprocess
import sys
import tempfile
import unittest
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from pathlib import Path
from leasebox import Queue


class Tests(unittest.TestCase):
    def setUp(self):
        root = tempfile.TemporaryDirectory()
        self.addCleanup(root.cleanup)
        self.path = Path(root.name) / "queue.db"
        self.now = 100
        self.q = Queue(self.path, lambda: self.now)
        self.addCleanup(self.q.close)

    def test_dedupe(self):
        self.assertTrue(self.q.put("x", {"a": 1, "b": 2}))
        self.assertFalse(self.q.put("x", {"b": 2, "a": 1}))
        with self.assertRaises(ValueError):
            self.q.put("x", {})

    def test_priority(self):
        self.q.put("a", 1)
        self.q.put("b", 2, priority=8)
        self.assertEqual(self.q.claim()["id"], "b")

    def test_stale_worker(self):
        self.q.put("x", 0)
        first = self.q.claim(2)
        self.now += 2
        second = self.q.claim()
        with self.assertRaises(ValueError):
            self.q.finish("x", first["token"])
        self.assertEqual(self.q.finish("x", second["token"]), "done")
        self.assertIsNone(self.q.claim())

    def test_retry(self):
        self.q.put("x", 0, attempts=2)
        self.q.finish("x", self.q.claim()["token"], True)
        self.assertIsNone(self.q.claim())
        self.now += 1
        self.assertEqual(self.q.finish("x", self.q.claim()["token"], True), "dead")

    def test_crash_on_last_attempt(self):
        self.q.put("x", 0, attempts=1)
        self.q.claim(1)
        self.now += 1
        self.assertIsNone(self.q.claim())
        self.assertEqual(self.q.counts(), {"dead": 1})

    def test_concurrent_claims(self):
        for i in range(40):
            self.q.put(str(i), i)
        def take(_):
            with closing(Queue(self.path)) as worker:
                return worker.claim()
        with ThreadPoolExecutor(8) as pool:
            ids = [job["id"] for job in pool.map(take, range(64)) if job]
        self.assertEqual(sorted(ids), sorted(map(str, range(40))))

    def test_cli_persistence(self):
        def run(*args):
            cmd = [sys.executable, Path(__file__).with_name("leasebox.py"), "--db", self.path]
            return json.loads(subprocess.check_output(cmd + list(args)))
        run("put", "thumb", '{"size": 80}')
        job = run("claim")
        self.assertEqual(job["payload"], {"size": 80})
        self.assertEqual(run("ack", "thumb", job["token"]), "done")
        self.assertEqual(run("counts"), {"done": 1})
