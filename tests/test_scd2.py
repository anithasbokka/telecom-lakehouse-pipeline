from datetime import date

import pytest

from lakehouse.gold import apply_scd2

COLUMNS = "subscriber_id string, plan_id string, state string, status string, activation_date date"


def snapshot(spark, rows):
    return spark.createDataFrame(rows, COLUMNS)


def versions(dim, subscriber_id):
    rows = dim.where(dim.subscriber_id == subscriber_id).orderBy("valid_from").collect()
    return [(r.plan_id, r.valid_from, r.valid_to, r.is_current) for r in rows]


@pytest.fixture()
def day_one(spark):
    return apply_scd2(
        None,
        snapshot(spark, [("A", "PLN-ESS", "NJ", "active", date(2026, 1, 5)), ("B", "PLN-MAX", "NY", "active", date(2026, 3, 1))]),
        "2026-11-01",
    ).localCheckpoint()


def test_initial_load_opens_one_version_from_activation(day_one):
    assert versions(day_one, "A") == [("PLN-ESS", date(2026, 1, 5), None, True)]
    assert day_one.count() == 2


def test_change_closes_the_old_version_and_opens_a_new_one(spark, day_one):
    day_two = apply_scd2(
        day_one,
        snapshot(spark, [("A", "PLN-PLUS", "NJ", "active", date(2026, 1, 5)), ("B", "PLN-MAX", "NY", "active", date(2026, 3, 1))]),
        "2026-11-02",
    )
    assert versions(day_two, "A") == [
        ("PLN-ESS", date(2026, 1, 5), date(2026, 11, 2), False),
        ("PLN-PLUS", date(2026, 11, 2), None, True),
    ]
    assert versions(day_two, "B") == [("PLN-MAX", date(2026, 3, 1), None, True)]


def test_new_subscriber_is_added_and_missing_one_is_left_alone(spark, day_one):
    day_two = apply_scd2(day_one, snapshot(spark, [("C", "PLN-BIZ", "TX", "active", date(2026, 11, 2))]), "2026-11-02")
    assert versions(day_two, "C") == [("PLN-BIZ", date(2026, 11, 2), None, True)]
    assert versions(day_two, "A") == [("PLN-ESS", date(2026, 1, 5), None, True)]


def test_reapplying_the_same_snapshot_changes_nothing(spark, day_one):
    rows = [("A", "PLN-PLUS", "NJ", "active", date(2026, 1, 5)), ("B", "PLN-MAX", "NY", "active", date(2026, 3, 1))]
    once = apply_scd2(day_one, snapshot(spark, rows), "2026-11-02").localCheckpoint()
    twice = apply_scd2(once, snapshot(spark, rows), "2026-11-02")
    assert sorted(map(tuple, twice.collect())) == sorted(map(tuple, once.collect()))


def test_surrogate_keys_are_unique_and_stable(spark, day_one):
    rows = [("A", "PLN-PLUS", "NJ", "active", date(2026, 1, 5))]
    day_two = apply_scd2(day_one, snapshot(spark, rows), "2026-11-02")
    keys = [r.subscriber_sk for r in day_two.collect()]
    assert len(keys) == len(set(keys)) == 3
    original = day_one.where("subscriber_id = 'A'").first().subscriber_sk
    assert original in keys


def test_out_of_order_batch_is_refused(spark, day_one):
    rows = [("A", "PLN-PLUS", "NJ", "active", date(2026, 1, 5))]
    day_two = apply_scd2(day_one, snapshot(spark, rows), "2026-11-02").localCheckpoint()
    with pytest.raises(ValueError, match="out-of-order"):
        apply_scd2(day_two, snapshot(spark, rows), "2026-11-01")
