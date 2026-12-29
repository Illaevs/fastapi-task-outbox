from concurrent.futures import ThreadPoolExecutor
import json
import unittest
from unittest.mock import Mock
from uuid import uuid4

from fastapi.testclient import TestClient

from service import app, connect
from relay import broker, send_one


class TaskTests(unittest.TestCase):
    def setUp(self):
        self.key = str(uuid4())
        self.client = self.enterContext(TestClient(app))

    def create(self, title="Prepare report"):
        return self.client.post("/tasks", headers={"Idempotency-Key": self.key}, json={"title": title})

    def test_unroutable_publish_fails(self):
        conn, channel, publisher = broker()
        self.addCleanup(conn.close)
        with self.assertRaises(OSError):
            publisher.publish(exchange="", routing_key=str(uuid4()), mandatory=True, body=b"{}")

    def test_parallel_retries(self):
        with ThreadPoolExecutor(6) as pool:
            results = list(pool.map(lambda _: self.create(), range(6)))
        self.assertEqual(sorted(r.status_code for r in results), [200]*5+[201])
        self.assertEqual(len({r.json()["id"] for r in results}), 1)
        with connect() as db:
            count = db.execute("""SELECT count(*) FROM outbox JOIN task ON task.id=outbox.task_id
                                 WHERE client_key=%s""", (self.key,)).fetchone()[0]
        self.assertEqual(count, 1)

    def test_conflict_and_input(self):
        self.assertEqual(self.create(" ").status_code, 422)
        self.assertEqual(self.create().status_code, 201)
        self.assertEqual(self.create("Changed").status_code, 409)

    def test_broker_failure_and_redelivery(self):
        task_id = self.create().json()["id"]
        failed = Mock()
        failed.publish.side_effect = OSError("simulated outage")
        with self.assertRaises(OSError):
            send_one(failed)
        with connect() as db:
            event, sent = db.execute("SELECT event_id, sent_at FROM outbox WHERE task_id=%s",
                                     (task_id,)).fetchone()
        self.assertIsNone(sent)
        conn, channel, publisher = broker()
        self.addCleanup(conn.close)
        while send_one(publisher):
            pass
        received = []
        while True:
            envelope, props, data = channel.basic_get("task.created", auto_ack=False)
            if not envelope:
                break
            if json.loads(data)["task_id"] == task_id:
                received.append(props.message_id)
            channel.basic_ack(envelope.delivery_tag)
        self.assertEqual(received, [str(event)])
        self.assertFalse(send_one(publisher))
