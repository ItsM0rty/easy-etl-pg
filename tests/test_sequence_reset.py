import pytest

from easy_etl_pg import SequenceResetter


class FakeDB:
    """Answers the resetter's queries and records every write."""

    def __init__(self, owned=None, default_seqs=(), max_id=0, last_value=1, is_called=False, fail_on=None):
        self.owned = owned
        self.default_seqs = default_seqs
        self.max_id = max_id
        self.last_value = last_value
        self.is_called = is_called
        self.fail_on = fail_on
        self.queries = []
        self.writes = []

    def fetch(self, query, params=None):
        self.queries.append(query)
        if self.fail_on and self.fail_on in query:
            raise RuntimeError("permission denied")
        if "pg_get_serial_sequence" in query:
            return [{"sequence_name": self.owned}]
        if "pg_attrdef" in query:
            return [{"sequence_name": name} for name in self.default_seqs]
        if "MAX(" in query:
            return [{"max_id": self.max_id}]
        if "is_called" in query:
            return [{"last_value": self.last_value, "is_called": self.is_called}]
        if "a.attname = 'id'" in query:
            return [{"column_name": "id"}]
        raise AssertionError(f"unexpected query: {query}")

    def execute(self, query, params=None):
        self.writes.append(params)


def test_advances_sequence_past_max_id():
    db = FakeDB(owned="public.users_id_seq", max_id=41)
    assert SequenceResetter(db).reset_sequences(["users"])["success"] == [("users", 42)]
    assert db.writes == [{"seq_name": "public.users_id_seq", "new_value": 42}]


def test_uses_unowned_sequence_from_column_default():
    db = FakeDB(default_seqs=["custom_seq"], max_id=5)
    assert SequenceResetter(db).reset_sequences(["users"])["success"] == [("users", 6)]
    assert db.writes[0]["seq_name"] == "custom_seq"


@pytest.mark.parametrize("default_seqs", [[], ["seq_a", "seq_b"]])
def test_missing_or_ambiguous_sequence_fails_without_guessing(default_seqs):
    db = FakeDB(default_seqs=default_seqs, max_id=5)
    results = SequenceResetter(db).reset_sequences(["users"])
    assert [table for table, _ in results["failed"]] == ["users"]
    assert db.writes == []
    assert not any("ILIKE" in query for query in db.queries)


@pytest.mark.parametrize("fail_on", ["MAX(", "is_called"])
def test_lookup_failure_never_writes(fail_on):
    db = FakeDB(owned="users_id_seq", max_id=10, last_value=500, is_called=True, fail_on=fail_on)
    results = SequenceResetter(db).reset_sequences(["users"])
    assert results["failed"] == [("users", "permission denied")]
    assert db.writes == []


@pytest.mark.parametrize(("last_value", "is_called"), [(1000, False), (1000, True), (11, False), (10, True)])
def test_sequence_already_ahead_is_not_moved(last_value, is_called):
    db = FakeDB(owned="users_id_seq", max_id=10, last_value=last_value, is_called=is_called)
    assert SequenceResetter(db).reset_sequences(["users"])["skipped"] == ["users"]
    assert db.writes == []
