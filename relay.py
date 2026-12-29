"""At-least-once relay. An event_id stays stable across retries."""
import json
import logging
from queue import Empty, Queue
import os
import time

import pika
import psycopg

from service import connect, initialize


def broker():
    connection = pika.Connection(pika.ConnectionParameters(
        host=os.environ["BROKER_HOST"], heartbeat=30, blocked_connection_timeout=5,
        credentials=pika.PlainCredentials("sandbox", "sandbox"),
    ))
    channel = connection.channel()
    channel.queue_declare(queue="task.created", durable=True)
    try:
        return connection, channel, ConfirmedPublisher(channel)
    except Exception:
        connection.close()
        raise


class ConfirmedPublisher:
    """One outstanding message per channel. Always drop this channel on failure."""

    def __init__(self, channel):
        self.channel = channel
        self.result = Queue()
        # An unroutable mandatory message is returned before its broker ack.
        channel.add_on_return_callback(lambda *_: self.result.put(False))
        channel.confirm_delivery(
            lambda frame: self.result.put(isinstance(frame.method, pika.spec.Basic.Ack))
        )

    def publish(self, **kwargs):
        self.channel.basic_publish(**kwargs)
        try:
            if not self.result.get(timeout=6):
                raise OSError("Message returned or negatively acknowledged")
        except Empty as exc:
            raise TimeoutError("Confirmation timed out") from exc


def send_one(publisher):
    with connect() as db:
        row = db.execute(
            """SELECT event_id, task_id FROM outbox WHERE sent_at IS NULL
               ORDER BY created_at, event_id LIMIT 1 FOR UPDATE SKIP LOCKED"""
        ).fetchone()
        if not row:
            return False
        event_id, task_id = map(str, row)
        publisher.publish(
            exchange="", routing_key="task.created", mandatory=True,
            body=json.dumps({"event_id": event_id, "task_id": task_id}).encode(),
            properties=pika.BasicProperties(message_id=event_id, delivery_mode=2,
                                            content_type="application/json"),
        )
        db.execute("UPDATE outbox SET sent_at=now() WHERE event_id=%s", (event_id,))
    return True


if __name__ == "__main__":
    initialize()
    while True:
        conn = None
        try:
            conn, _, publisher = broker()
            while True:
                if not send_one(publisher):
                    time.sleep(1)
        except (pika.exceptions.AMQPError, psycopg.Error, OSError):
            logging.exception("Relay unavailable, retrying in 3 seconds")
            time.sleep(3)
        finally:
            if conn and conn.is_open:
                conn.close()
