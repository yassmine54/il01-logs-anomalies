import contextlib
import io
import json
import os
import re
import signal
import tempfile
import unittest
from datetime import datetime, timedelta, timezone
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

    def test_count_and_duration_are_exclusive(self):
        with contextlib.redirect_stderr(io.StringIO()), self.assertRaises(SystemExit):
            p.main(["--count", "5", "--duration", "10"])

    def test_replay_rejects_count(self):
        with contextlib.redirect_stderr(io.StringIO()), self.assertRaises(SystemExit):
            p.main(["--mode", "replay", "--count", "5"])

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


class FakeClock:
    """Horloge simulee : sleep() fait avancer le temps, aucun vrai delai."""

    def __init__(self, start):
        self.now = start
        self.sleeps = 0

    def __call__(self):
        return self.now

    def sleep(self, seconds):
        self.sleeps += 1
        self.now += timedelta(seconds=seconds)


def run_clock(mode, duration, start=START, seed=42, report_every=0):
    fake, clock, logs = FakeProducer(), FakeClock(start), []
    pub = p.Publisher(fake, log=logs.append)
    p.run_continuous(pub, mode, seed, "run", duration, now_fn=clock, sleep_fn=clock.sleep,
                     report_every=report_every)
    return fake, pub, clock, logs


def lines_of(fake):
    return [json.loads(c["value"])["raw_line"] for c in fake.calls]


class ContinuousTests(unittest.TestCase):
    def test_never_sends_an_event_from_the_future(self):
        fake, _, clock, _ = run_clock("normal", 150, start=START + timedelta(seconds=20))
        for line in lines_of(fake):
            ts = datetime.strptime(line[:20], p.TS_FORMAT).replace(tzinfo=timezone.utc)
            self.assertLessEqual(ts, clock.now)

    def test_sends_the_elapsed_part_of_the_current_minute_immediately(self):
        fake, _, _, _ = run_clock("normal", 0.5, start=START + timedelta(seconds=59))
        expected = [e for e in p.generator.generate_minute(START, 42, "normal", "run")
                    if e["raw_line"][:19] <= "2026-12-10T10:00:59"]
        self.assertEqual(len(fake.calls), len(expected))

    def test_runs_exactly_for_the_requested_duration(self):
        _, _, clock, _ = run_clock("normal", 120)
        self.assertGreaterEqual((clock.now - START).total_seconds(), 120)
        self.assertLess((clock.now - START).total_seconds(), 121)

    def test_two_full_minutes_have_normal_volumes(self):
        fake, _, _, _ = run_clock("normal", 125)   # minutes 10:00 et 10:01 completes
        by_minute = {}
        for line in lines_of(fake):
            m = re.match(PATTERN, line)
            self.assertIsNotNone(m, line)
            by_minute.setdefault(line[:16], 0)
            by_minute[line[:16]] += 1
        self.assertEqual(sorted(by_minute)[:2], ["2026-12-10T10:00", "2026-12-10T10:01"])
        for minute in ("2026-12-10T10:00", "2026-12-10T10:01"):
            self.assertTrue(45 <= by_minute[minute] <= 105, by_minute)

    def test_spike_mode_makes_payment_fail_in_every_minute(self):
        fake, pub, _, _ = run_clock("spike", 125)
        payment = [l for l in lines_of(fake) if l[:16] == "2026-12-10T10:00" and " payment " in l]
        self.assertEqual(len(payment), 30)
        self.assertEqual(sum(" ERROR " in l for l in payment), 25)
        others = [l for l in lines_of(fake) if l[:16] == "2026-12-10T10:00" and " payment " not in l]
        self.assertLess(sum(" ERROR " in l for l in others), 10)   # auth + catalog restent normaux

    def test_same_seed_gives_the_same_stream_and_event_ids_are_unique(self):
        a, _, _, _ = run_clock("normal", 130)
        b, _, _, _ = run_clock("normal", 130)
        self.assertEqual([c["value"] for c in a.calls], [c["value"] for c in b.calls])
        keys = [c["key"] for c in a.calls]
        self.assertEqual(len(keys), len(set(keys)))

    def test_periodic_counters_are_logged(self):
        _, _, _, logs = run_clock("normal", 35, report_every=10)
        stats = [l for l in logs if l.startswith("[stats]")]
        self.assertGreaterEqual(len(stats), 3)
        self.assertIn("payment=", stats[-1])
        self.assertIn("acquittes=", stats[-1])

    def test_no_report_when_disabled(self):
        _, _, _, logs = run_clock("normal", 35, report_every=0)
        self.assertEqual([l for l in logs if l.startswith("[stats]")], [])


class PublisherStatsTests(unittest.TestCase):
    def test_counts_volume_and_errors_per_service(self):
        pub = p.Publisher(FakeProducer(), log=lambda t: None)
        pub.publish({"event_id": "a", "raw_line": "2026-12-10T10:00:01Z ERROR payment Timeout"})
        pub.publish({"event_id": "b", "raw_line": "2026-12-10T10:00:02Z INFO payment Ok"})
        pub.publish({"event_id": "c", "raw_line": "invalid log line"})
        self.assertEqual(pub.by_service["payment"], 2)
        self.assertEqual(pub.errors_by_service["payment"], 1)
        self.assertEqual(pub.by_service["(invalide)"], 1)
        self.assertIn("payment=2(err 1)", pub.stats_line())


class ReplayTests(unittest.TestCase):
    FIXTURE = p.DEFAULT_REPLAY_FILE

    def write(self, text):
        handle = tempfile.NamedTemporaryFile("w", suffix=".jsonl", delete=False, encoding="utf-8")
        handle.write(text)
        handle.close()
        self.addCleanup(os.unlink, handle.name)
        return handle.name

    def test_replays_the_fixture_as_is_including_duplicate_and_invalid_line(self):
        fake = FakeProducer()
        pub = p.Publisher(fake, log=lambda t: None)
        self.assertEqual(p.send_replay(pub, self.FIXTURE), 10)
        keys = [c["key"] for c in fake.calls]
        self.assertEqual(len(keys), 10)
        self.assertEqual(keys.count("e002"), 2)           # le doublon est conserve
        self.assertIn("bad001", keys)                      # la ligne invalide est conservee
        bad = [json.loads(c["value"]) for c in fake.calls if c["key"] == "bad001"][0]
        self.assertEqual(bad["raw_line"], "invalid log line")
        self.assertEqual(keys[:3], ["e001", "e002", "e003"])  # ordre du fichier

    def test_blank_lines_are_ignored(self):
        path = self.write('{"event_id":"x","raw_line":"y"}\n\n{"event_id":"z","raw_line":"w"}\n')
        self.assertEqual(len(p.read_replay(path)), 2)

    def test_broken_json_is_refused_with_the_line_number(self):
        path = self.write('{"event_id":"x","raw_line":"y"}\n{oops\n')
        with self.assertRaisesRegex(ValueError, "ligne 2"):
            p.read_replay(path)

    def test_envelope_without_event_id_is_refused(self):
        with self.assertRaises(ValueError):
            p.read_replay(self.write('{"raw_line":"y"}\n'))

    def test_empty_file_is_refused(self):
        with self.assertRaises(ValueError):
            p.read_replay(self.write(""))


class ModesMainTests(unittest.TestCase):
    def run_main(self, fake, argv):
        out, err = io.StringIO(), io.StringIO()
        with mock.patch.object(p, "build_producer", return_value=fake), \
                mock.patch.object(p, "check_topic", return_value=3), \
                contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
            code = p.main(argv)
        return code, out.getvalue(), err.getvalue()

    def test_replay_exit_0_and_ten_acks(self):
        fake = FakeProducer()
        code, out, _ = self.run_main(fake, ["--mode", "replay"])
        self.assertEqual(code, 0)
        self.assertIn("envoyes=10 acquittes=10 echecs=0 restants=0", out)
        self.assertIn("(invalide)=1", out)

    def test_replay_exit_1_when_delivery_fails(self):
        code, _, _ = self.run_main(FakeProducer(fail_all=True), ["--mode", "replay"])
        self.assertEqual(code, 1)

    def test_replay_missing_file_exits_1_without_touching_kafka(self):
        with mock.patch.object(p, "build_producer", side_effect=AssertionError("kafka touche")), \
                contextlib.redirect_stderr(io.StringIO()):
            self.assertEqual(p.main(["--mode", "replay", "--file", "/nope/missing.jsonl"]), 1)

    def test_finite_spike_sends_the_requested_count(self):
        fake = FakeProducer()
        code, out, _ = self.run_main(fake, ["--mode", "spike", "--count", "20"])
        self.assertEqual(code, 0)
        self.assertEqual(len(fake.calls), 20)

    def test_continuous_stops_after_duration_with_exit_0(self):
        fake, clock = FakeProducer(), FakeClock(START)
        with mock.patch.object(p, "utc_now", clock), mock.patch.object(p.time, "sleep", clock.sleep):
            code, out, _ = self.run_main(fake, ["--mode", "normal", "--duration", "70", "--report-every", "0"])
        self.assertEqual(code, 0)
        self.assertGreater(len(fake.calls), 45)
        self.assertIn("Mode continu (normal)", out)

    def test_continuous_interruption_exits_130_after_flush(self):
        class Interrupting(FakeProducer):
            def produce(self, *args, **kwargs):
                if len(self.calls) == 5:
                    raise KeyboardInterrupt
                return super().produce(*args, **kwargs)

        fake, clock = Interrupting(), FakeClock(START + timedelta(seconds=59))
        with mock.patch.object(p, "utc_now", clock), mock.patch.object(p.time, "sleep", clock.sleep):
            code, out, _ = self.run_main(fake, ["--mode", "normal"])
        self.assertEqual(code, 130)
        self.assertEqual(fake.pending, [])


if __name__ == "__main__":
    unittest.main()