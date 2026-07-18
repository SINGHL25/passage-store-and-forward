"""Tests as claims about what the queue guarantees under failure."""

from datetime import UTC, datetime, timedelta

import pytest

from psf.queue import Mode, Record, StoreAndForwardQueue


@pytest.fixture
def q(tmp_path):
    queue = StoreAndForwardQueue(tmp_path / "q.db")
    yield queue
    queue.close()


def rec(n: int, at: datetime | None = None) -> Record:
    return Record.make(
        "ST-01", at or datetime(2026, 7, 18, 8, n % 60, tzinfo=UTC), {"passage": n}
    )


class TestRecordIdentity:
    def test_same_content_yields_the_same_id(self):
        # This is what makes crash-replay safe.
        assert rec(1).record_id == rec(1).record_id

    def test_different_content_yields_a_different_id(self):
        assert rec(1).record_id != rec(2).record_id

    def test_naive_timestamps_are_rejected(self):
        with pytest.raises(ValueError, match="timezone-aware"):
            Record.make("ST-01", datetime(2026, 7, 18, 8, 0), {})


class TestFifoOrdering:
    def test_records_come_out_in_the_order_they_went_in(self, q):
        for i in range(5):
            q.enqueue(rec(i))
        assert [r.payload["passage"] for r in q.peek(5)] == [0, 1, 2, 3, 4]

    def test_a_failed_delivery_blocks_the_head_rather_than_being_skipped(self, q):
        for i in range(3):
            q.enqueue(rec(i))
        head = q.peek(1)[0]
        q.nack(head.record_id)
        # Still at the head. Reordering around a failure would let a later
        # passage overtake an earlier one and change a time-window charge.
        assert q.peek(1)[0].record_id == head.record_id


class TestExactlyOnce:
    def test_enqueuing_the_same_record_twice_is_a_no_op(self, q):
        assert q.enqueue(rec(1)) is True
        assert q.enqueue(rec(1)) is False
        assert q.stats().pending == 1

    def test_nothing_leaves_the_queue_until_it_is_acked(self, q):
        q.enqueue(rec(1))
        q.peek(1)
        q.peek(1)
        assert q.stats().pending == 1, "peek must not consume"

    def test_ack_removes_it_from_pending(self, q):
        q.enqueue(rec(1))
        q.ack(q.peek(1)[0].record_id)
        assert q.stats().pending == 0
        assert q.stats().delivered_total == 1

    def test_a_duplicate_ack_does_not_double_count(self, q):
        q.enqueue(rec(1))
        rid = q.peek(1)[0].record_id
        q.ack(rid)
        q.ack(rid)
        assert q.stats().delivered_total == 1

    def test_a_lost_ack_results_in_redelivery_not_data_loss(self, q):
        # The far end got it but the ack never arrived. We re-send. The
        # receiver dedupes on record_id. At-least-once wire, exactly-once db.
        q.enqueue(rec(1))
        first = q.peek(1)[0]
        q.nack(first.record_id)
        second = q.peek(1)[0]
        assert second.record_id == first.record_id


class TestOutageAndRecovery:
    def test_records_accumulate_through_an_outage_and_all_flush_after(self, q):
        for i in range(50):
            q.enqueue(rec(i))
        assert q.stats().pending == 50
        for r in q.peek(50):
            q.ack(r.record_id)
        assert q.stats().pending == 0
        assert q.stats().delivered_total == 50

    def test_the_queue_survives_a_process_restart(self, tmp_path):
        path = tmp_path / "q.db"
        q1 = StoreAndForwardQueue(path)
        for i in range(3):
            q1.enqueue(rec(i))
        q1.close()  # simulates power loss after commit

        q2 = StoreAndForwardQueue(path)
        assert q2.stats().pending == 3
        assert [r.payload["passage"] for r in q2.peek(3)] == [0, 1, 2]
        q2.close()

    def test_replaying_captures_after_a_crash_creates_no_duplicates(self, tmp_path):
        path = tmp_path / "q.db"
        q1 = StoreAndForwardQueue(path)
        for i in range(3):
            q1.enqueue(rec(i))
        q1.close()

        q2 = StoreAndForwardQueue(path)
        for i in range(3):  # station replays its last captures on boot
            q2.enqueue(rec(i))
        assert q2.stats().pending == 3
        q2.close()


class TestRetention:
    def test_records_older_than_the_window_expire_and_are_counted(self, q):
        now = datetime(2026, 7, 18, 12, 0, tzinfo=UTC)
        q.enqueue(rec(1, now - timedelta(hours=80)))
        q.enqueue(rec(2, now - timedelta(hours=1)))
        assert q.expire(now) == 1
        assert q.stats().pending == 1
        assert q.stats().expired_total == 1, "loss must be counted, not silent"

    def test_expiry_never_touches_delivered_records(self, q):
        now = datetime(2026, 7, 18, 12, 0, tzinfo=UTC)
        r = rec(1, now - timedelta(hours=80))
        q.enqueue(r)
        q.ack(r.record_id)
        assert q.expire(now) == 0

    def test_a_short_outage_inside_the_window_loses_nothing(self, q):
        now = datetime(2026, 7, 18, 12, 0, tzinfo=UTC)
        for h in range(1, 71):
            q.enqueue(rec(h, now - timedelta(hours=h)))
        assert q.expire(now) == 0
        assert q.stats().expired_total == 0


class TestModes:
    def test_maintenance_captures_but_does_not_forward(self, tmp_path):
        qq = StoreAndForwardQueue(tmp_path / "q.db", mode=Mode.MAINTENANCE)
        qq.enqueue(rec(1))
        assert qq.stats().pending == 1
        assert qq.peek(1) == [], "maintenance must not forward upstream"
        qq.close()

    def test_suspend_refuses_capture_rather_than_pretending_to_accept(self, tmp_path):
        qq = StoreAndForwardQueue(tmp_path / "q.db", mode=Mode.SUSPEND)
        with pytest.raises(RuntimeError, match="suspended"):
            qq.enqueue(rec(1))
        qq.close()

    def test_records_captured_in_maintenance_flush_when_operational(self, tmp_path):
        path = tmp_path / "q.db"
        qq = StoreAndForwardQueue(path, mode=Mode.MAINTENANCE)
        for i in range(3):
            qq.enqueue(rec(i))
        qq.close()
        qq = StoreAndForwardQueue(path, mode=Mode.OPERATIONAL)
        assert len(qq.peek(3)) == 3
        qq.close()


class TestStats:
    def test_backlog_age_reports_the_oldest_pending_record(self, q):
        q.enqueue(rec(1, datetime(2026, 7, 18, 6, 0, tzinfo=UTC)))
        q.enqueue(rec(2, datetime(2026, 7, 18, 9, 0, tzinfo=UTC)))
        assert q.stats().oldest_pending == datetime(2026, 7, 18, 6, 0, tzinfo=UTC)

    def test_an_empty_queue_has_no_backlog_age(self, q):
        assert q.stats().backlog_age is None

    def test_purge_reclaims_only_delivered_records(self, q):
        q.enqueue(rec(1))
        q.enqueue(rec(2))
        q.ack(q.peek(1)[0].record_id)
        assert q.purge_delivered() == 1
        assert q.stats().pending == 1
