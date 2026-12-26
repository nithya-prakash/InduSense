"""produce_and_wait waits for its own delivery report, and a full worker
queue applies backpressure instead of dropping the message unacked."""

import queue
import threading
import time

import pytest

from kafka_producer import KafkaPublishError, produce_and_wait
from mqtt_client import InboundMessage, enqueue


class FakeProducer:
    """Delivers a message on the first poll() after `delay` seconds, and fails
    the test if flush() is used (it waits for every worker's messages)."""

    def __init__(self, delay: float = 0.0, error=None):
        self.delay, self.error, self.pending = delay, error, []
        self.lock = threading.Lock()

    def produce(self, topic, key, value, headers, on_delivery):
        with self.lock:
            self.pending.append((time.monotonic() + self.delay, on_delivery))

    def poll(self, timeout):
        time.sleep(min(timeout, 0.005))
        now = time.monotonic()
        with self.lock:
            due = [p for p in self.pending if p[0] <= now]
            self.pending = [p for p in self.pending if p[0] > now]
        for _, callback in due:
            callback(self.error, None)

    def flush(self, timeout):  # pragma: no cover - must not be called
        raise AssertionError("produce_and_wait must not flush the shared producer")


def test_returns_once_its_own_message_is_delivered():
    produce_and_wait(FakeProducer(delay=0.01), "t", "k", b"v", headers=[])


def test_delivery_error_raises():
    with pytest.raises(KafkaPublishError, match="failed"):
        produce_and_wait(FakeProducer(error="broker down"), "t", "k", b"v", headers=[])


def test_no_delivery_report_times_out():
    with pytest.raises(KafkaPublishError, match="timed out"):
        produce_and_wait(FakeProducer(delay=60), "t", "k", b"v", headers=[], timeout=0.1)


def test_workers_sharing_a_producer_do_not_wait_for_each_other():
    producer = FakeProducer(delay=0.05)
    started = time.monotonic()
    threads = [
        threading.Thread(target=produce_and_wait, args=(producer, "t", str(i), b"v", []))
        for i in range(20)
    ]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    assert time.monotonic() - started < 0.5  # 20 x 0.05 s if they ran one after another


def job() -> InboundMessage:
    return InboundMessage(topic="t", payload=b"{}", ack=lambda: None)


def test_enqueue_waits_for_room_instead_of_giving_up():
    jobs: queue.Queue = queue.Queue(maxsize=1)
    jobs.put(job())
    threading.Timer(0.2, jobs.get).start()  # a worker frees a slot
    assert enqueue(jobs, job(), threading.Event(), wait_seconds=2)
    assert jobs.qsize() == 1


def test_enqueue_gives_up_after_the_bounded_wait():
    jobs: queue.Queue = queue.Queue(maxsize=1)
    jobs.put(job())
    started = time.monotonic()
    assert not enqueue(jobs, job(), threading.Event(), wait_seconds=0.3)
    assert 0.25 < time.monotonic() - started < 1.5


def test_enqueue_stops_waiting_on_shutdown():
    jobs: queue.Queue = queue.Queue(maxsize=1)
    jobs.put(job())
    stop = threading.Event()
    threading.Timer(0.1, stop.set).start()
    started = time.monotonic()
    assert not enqueue(jobs, job(), stop, wait_seconds=10)
    assert time.monotonic() - started < 1.5
