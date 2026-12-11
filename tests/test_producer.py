import contextlib
import io
import json
import re
import signal
import unittest
from datetime import datetime, timezone
from unittest import mock

from ingestion import producer as p
from shared.contract import PATTERN

START = datetime(2026, 12, 10, 10, 0, tzinfo=timezone.utc)


class FakeMsg:
    def __init__(self, key, partition, offset):
        self._k, self._p, self._o = key, partition, offset

    def key(self):
        return self._k.encode("utf-8")

    def partition(self):
        return self._p

    def offset(self):
        return self._o


class FakeError:
    def name(self):
        return "_MSG_TIMED_OUT"


class FakeProducer:
    """Simule confluent_kafka.Producer : les callbacks partent au poll() / flush()."""

    def __init__(self, fail_all=False, buffer_errors=0, stuck=0):
        self.calls, self.pending, self.polls = [], [], 0
        self.fail_all, self.buffer_errors, self.stuck = fail_all, buffer_errors, stuck
        self.offset = 0

    def produce(self, topic, key=None, value=None, callback=None):
        if self.buffer_errors > 0:
            self.buffer_errors -= 1
            raise BufferError("queue full")
        self.calls.append({"topic": topic, "key": key, "value": value})
        self.pending.append((key, callback))

    def _deliver(self):
        keep = []
        for key, cb in self.pending:
            if self.stuck:
                keep.append((key, cb))
                continue
            if self.fail_all:
                cb(FakeError(), None)
            else:
                cb(None, FakeMsg(key, hash(key) % 3, self.offset))
                self.offset += 1
        self.pending = keep

    def poll(self, timeout=0):
        self.polls += 1
        self._deliver()
        return 0

    def flush(self, timeout=None):
        self._deliver()
        return len(self.pending)


def event(i):
    return {"event_id": "e%03d" % i, "raw_line": "2026-12-10T10:00:%02dZ INFO auth Login succeeded" % i}


class ConfigTests(unittest.TestCase):
    def test_reliable_settings(self):
        cfg = p.producer_config("kafka:29092")
        self.assertEqual(cfg["bootstrap.servers"], "kafka:29092")
        self.assertEqual(cfg["acks"], "all")
        self.assertIs(cfg["enable.idempotence"], True)
        self.assertEqual(cfg["delivery.timeout.ms"], 30000)

    def test_flush_timeout_is_longer_than_delivery_timeout(self):
        self.assertGreater(p.FLUSH_TIMEOUT_S * 1000, p.producer_config("x")["delivery.timeout.ms"])


class PublisherTests(unittest.TestCase):
    def test_key_is_event_id_and_value_is_the_envelope(self):
        fake = FakeProducer()
        pub = p.Publisher(fake)
        pub.publish(event(1))
        call = fake.calls[0]
        self.assertEqual(call["topic"], "logs")
        self.assertEqual(call["key"], "e001")
        self.assertEqual(json.loads(call["value"]), event(1))
        self.assertEqual(set(json.loads(call["value"])), {"event_id", "raw_line"})

    def test_counts_real_acknowledgements_not_enqueues(self):
        fake = FakeProducer(stuck=1)  # le broker n'acquitte rien
        pub = p.Publisher(fake)
        for i in range(10):
            pub.publish(event(i))
        pub.flush()
        self.assertEqual((pub.sent, pub.acked, pub.remaining), (10, 0, 10))
        self.assertFalse(pub.ok())

    def test_all_acknowledged(self):
        fake = FakeProducer()
        pub = p.Publisher(fake, log_acks=True, log=lambda t: None)
        for i in range(10):
            pub.publish(event(i))
        pub.flush()
        self.assertEqual((pub.sent, pub.acked, pub.failed, pub.remaining), (10, 10, 0, 0))
        self.assertTrue(pub.ok())

    def test_failed_callbacks_are_counted(self):
        fake = FakeProducer(fail_all=True)
        pub = p.Publisher(fake, log=lambda t: None)
        for i in range(3):
            pub.publish(event(i))
        pub.flush()
        self.assertEqual((pub.acked, pub.failed), (0, 3))
        self.assertEqual(pub.errors, ["_MSG_TIMED_OUT"] * 3)
        self.assertFalse(pub.ok())

    def test_buffer_error_retries_same_event_then_succeeds(self):
        fake = FakeProducer(buffer_errors=2)
        pub = p.Publisher(fake)
        pub.publish(event(1))
        pub.flush()
        self.assertEqual(len(fake.calls), 1)          # envoye une seule fois
        self.assertGreaterEqual(fake.polls, 2)        # poll appele a chaque BufferError
        self.assertEqual((pub.sent, pub.acked), (1, 1))

    def test_buffer_error_is_bounded(self):
        fake = FakeProducer(buffer_errors=10 ** 6)
        pub = p.Publisher(fake)
        with self.assertRaises(RuntimeError):
            pub.publish(event(1))
        self.assertEqual(pub.sent, 0)
        self.assertLessEqual(fake.polls, p.MAX_BUFFER_RETRIES)


class SendCountTests(unittest.TestCase):
    def test_sends_exactly_n_valid_unique_events(self):
        fake = FakeProducer()
        pub = p.Publisher(fake)
        n = p.send_count(pub, 10, seed=1, run_id="runT", start=START)
        pub.flush()
        self.assertEqual((n, pub.sent, pub.acked), (10, 10, 10))
        values = [json.loads(c["value"]) for c in fake.calls]
        self.assertEqual(len({v["event_id"] for v in values}), 10)
        for c, v in zip(fake.calls, values):
            self.assertEqual(c["key"], v["event_id"])
            self.assertIsNotNone(re.fullmatch(PATTERN, v["raw_line"]))

    def test_count_larger_than_one_minute_spans_several_minutes(self):
        fake = FakeProducer()
        pub = p.Publisher(fake)
        p.send_count(pub, 400, seed=1, run_id="runT", start=START)
        pub.flush()
        ids = [json.loads(c["value"])["event_id"] for c in fake.calls]
        self.assertEqual(len(ids), 400)
        self.assertEqual(len(set(ids)), 400)


class PastStartTests(unittest.TestCase):
    def test_no_timestamp_in_the_future(self):
        now = datetime(2026, 12, 10, 10, 30, 5, tzinfo=timezone.utc)
        for count in (1, 10, 45, 46, 100, 400, 1000):
            with self.subTest(count=count):
                fake = FakeProducer()
                pub = p.Publisher(fake)
                p.send_count(pub, count, seed=3, run_id="r", start=p.past_start(count, now))
                for c in fake.calls:
                    line = json.loads(c["value"])["raw_line"]
                    self.assertLess(line[:19], "2026-12-10T10:30:00", line)


class MainTests(unittest.TestCase):
    def setUp(self):
        self._sigint = signal.getsignal(signal.SIGINT)
        self._sigterm = signal.getsignal(signal.SIGTERM) if hasattr(signal, "SIGTERM") else None

    def tearDown(self):
        signal.signal(signal.SIGINT, self._sigint)
        if self._sigterm is not None:
            signal.signal(signal.SIGTERM, self._sigterm)

    def run_main(self, fake, count=10):
        out, err = io.StringIO(), io.StringIO()
        with mock.patch.object(p, "build_producer", return_value=fake), \
                mock.patch.object(p, "check_topic", return_value=3), \
                contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
            code = p.main(["--count", str(count)])
        return code, out.getvalue(), err.getvalue()

    def test_rejects_non_positive_count(self):
        with contextlib.redirect_stderr(io.StringIO()), self.assertRaises(SystemExit):
            p.main(["--count", "0"])

    def test_requires_count(self):
        with contextlib.redirect_stderr(io.StringIO()), self.assertRaises(SystemExit):
            p.main([])

    def test_exit_0_when_everything_is_acknowledged(self):
        fake = FakeProducer()
        code, out, _ = self.run_main(fake, 10)
        self.assertEqual(code, 0)
        self.assertIn("envoyes=10 acquittes=10 echecs=0 restants=0", out)
        self.assertEqual(out.count("ACK event_id="), 10)

    def test_exit_1_when_delivery_fails(self):
        code, out, _ = self.run_main(FakeProducer(fail_all=True), 10)
        self.assertEqual(code, 1)
        self.assertIn("echecs=10", out)

    def test_exit_1_when_messages_stay_unacknowledged(self):
        code, out, _ = self.run_main(FakeProducer(stuck=1), 10)
        self.assertEqual(code, 1)
        self.assertIn("restants=10", out)

    def test_exit_1_when_queue_stays_full_before_count_is_reached(self):
        fake = FakeProducer(buffer_errors=10 ** 6)
        code, _, err = self.run_main(fake, 10)
        self.assertEqual(code, 1)
        self.assertIn("file d'attente pleine", err)

    def test_exit_2_when_broker_is_unreachable(self):
        out, err = io.StringIO(), io.StringIO()
        with mock.patch.object(p, "build_producer", return_value=FakeProducer()), \
                mock.patch.object(p, "check_topic", side_effect=RuntimeError("Broker transport failure")), \
                contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
            code = p.main(["--count", "10"])
        self.assertEqual(code, 2)
        self.assertIn("ERREUR", err.getvalue())

    def test_interruption_flushes_and_exits_130(self):
        class Interrupting(FakeProducer):
            def produce(self, *args, **kwargs):
                if len(self.calls) == 3:
                    raise KeyboardInterrupt
                return super().produce(*args, **kwargs)

        fake = Interrupting()
        code, out, _ = self.run_main(fake, 10)
        self.assertEqual(code, 130)
        self.assertEqual(fake.pending, [])              # flush appele : plus rien en attente
        self.assertIn("envoyes=3 acquittes=3", out)


if __name__ == "__main__":
    unittest.main()
