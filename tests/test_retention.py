from datetime import timedelta

from fakes import FakeChangeSource, lsn, orders_table

from rmow_cdc.retention import RetentionState, RetentionStatus, retention_headroom


def check(*, watermark: int, min_lsn: int, cleanup_in: timedelta) -> RetentionStatus:
    source = FakeChangeSource(
        [], max_lsn=lsn(99), min_lsn=lsn(min_lsn), time_until_cleanup=cleanup_in
    )
    return retention_headroom(source, orders_table(), lsn(watermark))


def test_ok_when_cleanup_is_far_away() -> None:
    status = check(watermark=10, min_lsn=5, cleanup_in=timedelta(days=5))

    assert status.state is RetentionState.OK
    assert status.headroom == timedelta(days=5)


def test_warns_under_48_hours() -> None:
    status = check(watermark=10, min_lsn=5, cleanup_in=timedelta(hours=47, minutes=59))

    assert status.state is RetentionState.WARN


def test_gap_when_the_next_lsn_is_already_cleaned_up() -> None:
    status = check(watermark=10, min_lsn=12, cleanup_in=timedelta(days=5))

    assert status.state is RetentionState.GAP
    assert status.headroom is None
    assert status.min_lsn == lsn(12)


def test_no_gap_when_the_read_starts_exactly_at_the_oldest_lsn() -> None:
    status = check(watermark=10, min_lsn=11, cleanup_in=timedelta(days=5))

    assert status.state is RetentionState.OK
