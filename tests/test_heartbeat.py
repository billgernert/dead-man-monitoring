from datetime import datetime, timedelta, timezone
import unittest

from dead_man_monitoring.heartbeat import (
    CompletionState,
    HeartbeatPolicy,
    ReceiverState,
    Source,
    collect_and_publish,
    record_delivery_completion,
    receiver_state,
)


NOW = datetime(2026, 8, 27, 12, tzinfo=timezone.utc)
POLICY = HeartbeatPolicy(
    stale_after=timedelta(hours=30),
    sender_silent_after=timedelta(hours=2),
)


class Reader:
    def __init__(self, values):
        self.values = values

    def completed_at(self, source):
        value = self.values[source.name]
        if isinstance(value, Exception):
            raise value
        return value


class Publisher:
    def __init__(self, fail=()):
        self.fail = set(fail)
        self.samples = []

    def publish_age(self, source, age_seconds):
        if source.name in self.fail:
            raise ConnectionError("receiver unavailable")
        self.samples.append((source.name, age_seconds))


class Recorder:
    def __init__(self, fail=False):
        self.fail = fail
        self.calls = []

    def record_completion(self, source, completed_at):
        if self.fail:
            raise RuntimeError("storage unavailable")
        self.calls.append((source.name, completed_at))


class HeartbeatTests(unittest.TestCase):
    def run_sender(self, values, fail=()):
        publisher = Publisher(fail)
        sources = tuple(Source(name) for name in values)
        run = collect_and_publish(Reader(values), publisher, sources, NOW, POLICY)
        return run, publisher

    def test_fresh_completion_publishes_exact_age(self):
        run, publisher = self.run_sender({"backup": NOW - timedelta(minutes=15)})
        self.assertTrue(run.successful)
        self.assertEqual(run.observations[0].state, CompletionState.FRESH)
        self.assertEqual(publisher.samples, [("backup", 900)])

    def test_stale_completion_is_a_successfully_published_measurement(self):
        run, publisher = self.run_sender({"backup": NOW - timedelta(hours=31)})
        self.assertTrue(run.successful)
        self.assertEqual(run.observations[0].state, CompletionState.STALE)
        self.assertEqual(publisher.samples, [("backup", 111600)])

    def test_missing_completion_publishes_deliberately_stale_sentinel(self):
        run, publisher = self.run_sender({"backup": None})
        self.assertTrue(run.successful)
        self.assertEqual(run.observations[0].state, CompletionState.MISSING)
        self.assertEqual(publisher.samples, [("backup", 999999)])

    def test_one_read_failure_does_not_hide_a_healthy_source(self):
        run, publisher = self.run_sender({
            "backup": NOW - timedelta(minutes=10),
            "report": OSError("database unavailable"),
        })
        self.assertFalse(run.successful)
        self.assertEqual(publisher.samples, [("backup", 600)])
        self.assertEqual(run.observations[1].state, CompletionState.UNREADABLE)
        self.assertIsNone(run.observations[1].age_seconds)

    def test_unreadable_source_never_gets_a_fabricated_age(self):
        run, publisher = self.run_sender({"report": OSError("database unavailable")})
        self.assertFalse(run.successful)
        self.assertEqual(publisher.samples, [])

    def test_future_timestamp_is_rejected(self):
        run, publisher = self.run_sender({"backup": NOW + timedelta(minutes=6)})
        self.assertFalse(run.successful)
        self.assertEqual(run.observations[0].state, CompletionState.UNREADABLE)
        self.assertEqual(publisher.samples, [])

    def test_publish_failure_makes_sender_unhealthy(self):
        run, publisher = self.run_sender(
            {"backup": NOW - timedelta(minutes=15), "report": NOW - timedelta(minutes=5)},
            fail={"backup"},
        )
        self.assertFalse(run.successful)
        self.assertEqual(run.observations[0].state, CompletionState.PUBLISH_FAILED)
        self.assertEqual(publisher.samples, [("report", 300)])

    def test_completion_record_is_fail_soft_after_delivery(self):
        result = record_delivery_completion(Recorder(fail=True), Source("backup"), NOW)
        self.assertFalse(result.recorded)
        self.assertIn("RuntimeError", result.warning)

    def test_completion_record_preserves_aware_utc_time(self):
        recorder = Recorder()
        result = record_delivery_completion(recorder, Source("backup"), NOW)
        self.assertTrue(result.recorded)
        self.assertEqual(recorder.calls, [("backup", NOW)])

    def test_receiver_reports_stale_work_with_recent_sender_sample(self):
        state = receiver_state(NOW - timedelta(minutes=10), 31 * 3600, NOW, POLICY)
        self.assertEqual(state, ReceiverState.WORK_STALE)

    def test_sender_silence_takes_precedence_over_work_age(self):
        state = receiver_state(NOW - timedelta(hours=2), 60, NOW, POLICY)
        self.assertEqual(state, ReceiverState.SENDER_SILENT)

    def test_recent_sender_and_recent_work_are_healthy(self):
        state = receiver_state(NOW - timedelta(minutes=10), 60, NOW, POLICY)
        self.assertEqual(state, ReceiverState.HEALTHY)


if __name__ == "__main__":
    unittest.main()
