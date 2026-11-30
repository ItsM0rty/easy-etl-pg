"""Schema loading, check_schema, mapper, validator and transformer regressions."""

import datetime as dt
import logging
import math
from decimal import Decimal
from pathlib import Path

import pytest

from easy_etl_pg.engine.mapper import Mapper
from easy_etl_pg.engine.schema_loader import SchemaLoader
from easy_etl_pg.engine.validator import Validator
from easy_etl_pg.transformers import common as tf


@pytest.fixture(autouse=True)
def quiet_logging():
    """Silence expected warnings here, without affecting other test files."""
    previous = logging.root.manager.disable
    logging.disable(logging.CRITICAL)
    yield
    logging.disable(previous)


ROOT = Path(__file__).resolve().parents[1]


def base(**extra):
    schema = {
        "source_table": "users",
        "destination_table": "customers",
        "mappings": [{"source_field": "id", "destination_field": "id"}],
    }
    schema.update(extra)
    return schema


def load_text(tmp_path, text, name="a.yaml"):
    (tmp_path / name).write_text(text)
    return SchemaLoader(tmp_path).load_all()


HEAD = "source_table: users\ndestination_table: customers\nmappings:\n  - {source_field: id, destination_field: id}\n"


# ---------------------------------------------------------------- SchemaLoader

def test_loader_rejects_required_list_form(tmp_path):
    with pytest.raises(ValueError) as exc:
        load_text(tmp_path, HEAD + "validation:\n  required: [id, email]\n")
    msg = str(exc.value)
    assert "required" in msg and "{required: true}" in msg


@pytest.mark.parametrize("bad", ["  id: [required]\n", "  id: true\n", "  id: 5\n", "  id: required\n"])
def test_loader_rejects_non_mapping_rules(tmp_path, bad):
    with pytest.raises(ValueError, match="id"):
        load_text(tmp_path, HEAD + "validation:\n" + bad)


def test_loader_rejects_validation_that_is_not_a_mapping(tmp_path):
    with pytest.raises(ValueError, match="validation"):
        load_text(tmp_path, HEAD + "validation: [a, b]\n")


def test_loader_field_named_like_a_rule_still_works(tmp_path):
    schemas = load_text(tmp_path, HEAD + "validation:\n  type: {required: true}\n  format: {length: 3}\n  id:\n  other: {}\n")
    schema = schemas["users"]
    v = Validator()
    v.check_schema(schema)
    assert v.validate_row({"type": "x", "format": "abc"}, schema)["valid"]
    assert not v.validate_row({"type": None, "format": "abc"}, schema)["valid"]


@pytest.mark.parametrize("strategy", ["ignore", "update", "replace", "insert"])
def test_loader_accepts_conflict_strategies(tmp_path, strategy):
    schemas = load_text(tmp_path, HEAD + f"conflict_strategy: {strategy}\n")
    assert schemas["users"]["conflict_strategy"] == strategy


@pytest.mark.parametrize("value", ["upsert", "Update", "''", "5", "[ignore]", "null"])
def test_loader_rejects_bad_conflict_strategy(tmp_path, value):
    with pytest.raises(ValueError, match="conflict_strategy"):
        load_text(tmp_path, HEAD + f"conflict_strategy: {value}\n")


REL = "relations:\n  - {source_field: owner, source_table: accounts, destination_table: acct, %s}\n"


@pytest.mark.parametrize("mode", ["reject", "error", "null"])
def test_loader_accepts_on_missing(tmp_path, mode):
    schemas = load_text(tmp_path, HEAD + REL % f'on_missing: "{mode}"')
    assert schemas["users"]["relations"][0]["on_missing"] == mode


@pytest.mark.parametrize("text", [
    "on_missing: skip", "on_missing: true", "on_missing: ''", "on_missing: null", "on_missing:",
])
def test_loader_rejects_bad_on_missing(tmp_path, text):
    with pytest.raises(ValueError, match="on_missing"):
        load_text(tmp_path, HEAD + REL % text)


@pytest.mark.parametrize("rel", [
    "relations: {source_field: a}\n",
    "relations: [x]\n",
    "relations:\n  - {source_table: a, destination_table: b}\n",
    "relations:\n  - {source_field: a, destination_table: b}\n",
    "relations:\n  - {source_field: a, source_table: b}\n",
    "relations:\n  - {source_field: a, source_table: b, destination_table: c, on_mising: null}\n",
])
def test_loader_rejects_bad_relations(tmp_path, rel):
    with pytest.raises(ValueError, match="relation"):
        load_text(tmp_path, HEAD + rel)


def test_loader_depends_on_forms(tmp_path):
    assert load_text(tmp_path, HEAD + "depends_on: accounts\n")["users"]["depends_on"] == ["accounts"]
    assert SchemaLoader(tmp_path).get_dependencies() == {}
    loader = SchemaLoader(tmp_path)
    loader.load_all()
    assert loader.get_dependencies() == {"users": ["accounts"]}
    assert load_text(tmp_path, HEAD + "depends_on: [a, b]\n")["users"]["depends_on"] == ["a", "b"]
    assert load_text(tmp_path, HEAD + "depends_on:\n")["users"].get("depends_on") in (None, [])
    assert load_text(tmp_path, HEAD + "depends_on: []\n")["users"]["depends_on"] == []


@pytest.mark.parametrize("value", ["5", "{a: b}", "[1]", "[a, [b]]", "[a, '']", "''", "true"])
def test_loader_rejects_bad_depends_on(tmp_path, value):
    with pytest.raises(ValueError, match="depends_on"):
        load_text(tmp_path, HEAD + f"depends_on: {value}\n")


def test_loader_rejects_duplicate_source_table(tmp_path):
    (tmp_path / "one.yaml").write_text(HEAD)
    (tmp_path / "two.yaml").write_text(HEAD)
    with pytest.raises(ValueError) as exc:
        SchemaLoader(tmp_path).load_all()
    assert "one.yaml" in str(exc.value) and "two.yaml" in str(exc.value)


def test_loader_enum_boolean_keys(tmp_path):
    enum = "  - {source_field: s, destination_field: d, enum: %s}\n"
    for bad in ["{yes: Y, no: N, maybe: M}", "{yes: Y, other: N}", "{null: Z, a: b}"]:
        with pytest.raises(ValueError, match="quote"):
            load_text(tmp_path, HEAD + enum % bad)
    # all-boolean keys are allowed at load time (runtime checks the source value)
    assert load_text(tmp_path, HEAD + enum % "{true: Y, false: N}")["users"]


def test_loader_enum_must_be_mapping(tmp_path):
    with pytest.raises(ValueError, match="enum"):
        load_text(tmp_path, HEAD + "  - {source_field: s, destination_field: d, enum: [a, b]}\n")


# ---------------------------------------------------------------- Mapper

def map1(row, **mapping):
    mapping.setdefault("source_field", "s")
    mapping.setdefault("destination_field", "d")
    return Mapper().map_row(row, {"mappings": [mapping]})


def test_mapper_dotted_source_field():
    assert map1({"a": {"b": 5}}, source_field="a.b") == {"d": 5}
    assert map1({"a": {"b": {"c": "x"}}}, source_field="a.b.c") == {"d": "x"}
    # exact flat key wins
    assert map1({"a.b": 1, "a": {"b": 2}}, source_field="a.b") == {"d": 1}
    # missing parts and non-dict parents use the default
    assert map1({"a": {}}, source_field="a.b", default="X") == {"d": "X"}
    assert map1({"x": 1}, source_field="a.b", default="X") == {"d": "X"}
    assert map1({"a": 5}, source_field="a.b", default="X") == {"d": "X"}
    assert map1({"a": {"b": None}}, source_field="a.b", default="X") == {"d": "X"}
    assert map1({"a": {"b": "Q"}}, source_field="a.b", transform="lowercase") == {"d": "q"}


def test_mapper_number_formats():
    assert map1({"s": Decimal("12.5")}, format="currency") == {"d": "$12.50"}
    assert map1({"s": Decimal("0.256")}, format="percent") == {"d": "25.6%"}
    assert map1({"s": Decimal("1.005")}, format="decimal_4") == {"d": "1.0050"}
    assert map1({"s": 3}, format="decimal_2") == {"d": "3.00"}
    assert map1({"s": 12.5}, format="currency") == {"d": "$12.50"}
    assert map1({"s": True}, format="currency") == {"d": True}
    assert map1({"s": "text"}, format="currency") == {"d": "text"}
    nan = map1({"s": float("nan")}, format="currency")["d"]
    assert isinstance(nan, float) and math.isnan(nan)
    assert map1({"s": Decimal("Infinity")}, format="decimal_2") == {"d": Decimal("Infinity")}


def test_mapper_condition_incompatible_values_are_false():
    cond = lambda op, val, row: map1(
        row, condition={"field": "t", "op": op, "value": val, "then": "T", "else": "E"})["d"]
    row = {"s": 1, "t": None}
    for op in ("gt", "gte", "lt", "lte"):
        assert cond(op, 3, row) == "E"
        assert cond(op, 3, {"s": 1, "t": "abc"}) == "E"
    assert cond("in", [1], row) == "E"
    assert Mapper()._compare(1, "in", 5) is False
    assert cond("contains", "x", {"s": 1, "t": 5}) == "E"
    assert Mapper()._compare("abc", "startswith", 3) is False
    assert cond("gt", 3, {"s": 1, "t": Decimal("NaN")}) == "E"
    assert cond("gt", 3, {"s": 1, "t": Decimal(5)}) == "T"
    # ne keeps Python semantics: None differs from any value except None
    assert cond("ne", 3, row) == "T"
    assert cond("ne", None, row) == "E"
    assert cond("eq", None, row) == "T"
    assert cond("not_in", [1, 2], row) == "T"


def test_mapper_branch_conditions_with_none():
    cond = {"if": True, "branches": [
        {"when": {"and": [{"field": "t", "op": "gt", "value": 1}, {"field": "u", "op": "eq", "value": "x"}]},
         "then": "A"}], "else": "N"}
    assert map1({"s": 1, "t": None, "u": "x"}, condition=cond)["d"] == "N"
    assert map1({"s": 1, "t": 2, "u": "x"}, condition=cond)["d"] == "A"


def test_mapper_malformed_condition_fails_instead_of_matching():
    bad = {"if": True, "branches": [{"when": {"fiel": "s", "value": 2}, "then": "Y"}], "else": "N"}
    with pytest.raises(ValueError, match="condition"):
        map1({"s": 1}, condition=bad)


def test_mapper_enum_keys():
    # int keys also match the same number as text, never booleans
    assert map1({"s": "1"}, enum={1: "one", 2: "two"})["d"] == "one"
    assert map1({"s": 1}, enum={1: "one"})["d"] == "one"
    assert map1({"s": Decimal(2)}, enum={1: "one", 2: "two"})["d"] == "two"
    assert map1({"s": True}, enum={1: "one"}, enum_default="dflt")["d"] == "dflt"
    assert map1({"s": 1}, enum={True: "yes"}, enum_default="dflt")["d"] == "dflt"
    assert map1({"s": "01"}, enum={1: "one"}, enum_default="dflt")["d"] == "dflt"
    assert map1({"s": "a"}, enum={"a": "A"})["d"] == "A"
    assert map1({"s": ["x"]}, enum={"a": "A"}, enum_default="dflt")["d"] == "dflt"
    # boolean keys: booleans work, text is refused
    assert map1({"s": True}, enum={True: "Y", False: "N"})["d"] == "Y"
    assert map1({"s": False}, enum={True: "Y", False: "N"})["d"] == "N"
    with pytest.raises(ValueError, match="quote"):
        map1({"s": "yes"}, enum={True: "Y", False: "N"})


def test_mapper_check_schema_rejects_bad_enum_keys():
    m = Mapper()
    for enum in ({True: "Y", "x": "N"}, {None: "Z", "a": "b"}):
        with pytest.raises(ValueError, match="quote"):
            m.check_schema(base(mappings=[{"source_field": "s", "destination_field": "d", "enum": enum}]))


def mapper_schema(**mapping):
    mapping.setdefault("source_field", "s")
    mapping.setdefault("destination_field", "d")
    return base(mappings=[mapping])


@pytest.mark.parametrize("mapping", [
    {"transform": "nope"},
    {"format": "euro"},
    {"format": 5},
    {"transform": ["lowercase"]},
    {"condition": {"field": "s", "op": "zzz", "value": 1, "then": 1}},
    {"condition": {"fiel": "s", "value": 1, "then": 1}},
    {"condition": {"field": "s", "then": 1}},
    {"condition": {"field": "s", "value": 1}},
    {"condition": {"field": "s", "value": 1, "thn": 2}},
    {"condition": "s > 1"},
    {"condition": {"if": True, "branches": [{"when": {"fiel": "s", "value": 2}, "then": "Y"}]}},
    {"condition": {"if": True, "branches": [{"then": "Y"}]}},
    {"condition": {"if": True, "branches": "x"}},
    {"condition": {"if": True, "branches": [{"when": {"and": []}, "then": 1}]}},
    {"condition": {"if": True, "branches": [{"when": {"field": "s", "op": "in", "value": 3}, "then": 1}]}},
    {"condition": {"if": True, "branches": [{"when": {"field": "s", "value": 1, "and": []}, "then": 1}]}},
    {"condition": {"if": True, "branches": [{"when": {"or": [{"field": "s"}]}, "then": 1}]}},
    {"enum": ["a"]},
    {"include_null": "no"},
    {"destination_field": ""},
    {"source_field": 5},
    {"transform": "concat", "concat_fields": "a"},
])
def test_mapper_check_schema_rejects(mapping):
    with pytest.raises(ValueError) as exc:
        Mapper().check_schema(mapper_schema(**mapping))
    assert "users" in str(exc.value)


def test_mapper_check_schema_accepts_documented_forms():
    m = Mapper()
    m.check_schema(base(mappings=[
        {"source_field": "id", "destination_field": "id"},
        {"source_field": "c", "destination_field": "c", "transform": "uppercase", "default": "unknown"},
        {"destination_field": "t", "constant": "standard"},
        {"source_field": "st", "destination_field": "s", "enum": {"A": "active"}, "enum_default": "x"},
        {"source_field": "total", "destination_field": "size",
         "condition": {"field": "total", "op": "gte", "value": 1000, "then": "large", "else": "small"}},
        {"source_field": "o", "destination_field": "o", "format": "currency"},
        {"source_field": "o", "destination_field": "o2", "format": "percent", "include_null": False},
        {"source_field": "a.b", "destination_field": "o3", "default": None},
        {"source_field": "x", "destination_field": "x2", "condition": {
            "if": True, "branches": [
                {"when": {"and": [{"field": "a", "op": "in", "value": [1, 2]},
                                  {"not": {"field": "b", "op": "eq", "value": None}},
                                  {"or": [{"field": "c", "op": "contains", "value": "z"}]}]},
                 "then": "x"}], "else": "y"}},
        {"source_field": "j", "destination_field": "j", "transform": "concat",
         "concat_fields": ["a", "b"], "separator": "-"},
        {"source_field": "j", "destination_field": "jj", "transform": "truncate", "max_length": 10},
    ]))


def test_mapper_check_schema_counts_late_transformers():
    m = Mapper()
    schema = mapper_schema(transform="shout")
    with pytest.raises(ValueError, match="shout"):
        m.check_schema(schema)
    m.register_transformer("shout", lambda v: v.upper())
    m.check_schema(schema)


def test_mapper_check_schema_rejects_bad_structure():
    m = Mapper()
    with pytest.raises(ValueError, match="mappings"):
        m.check_schema(base(mappings="x"))
    with pytest.raises(ValueError, match="mappings"):
        m.check_schema(base(mappings=["x"]))


# ---------------------------------------------------------------- examples

def test_examples_pass_check_schema():
    examples = ROOT / "examples"
    if not (examples / "schemas").is_dir():
        pytest.skip("examples not available")
    schemas = SchemaLoader(examples / "schemas").load_all()
    assert schemas
    mapper = Mapper(["easy_etl_pg.transformers.common", str(examples / "custom_transformers.py")])
    validator = Validator()
    for schema in schemas.values():
        mapper.check_schema(schema)
        validator.check_schema(schema)


# ---------------------------------------------------------------- Validator

def ok(value, **rules):
    return Validator().validate_row({"f": value}, {"validation": {"f": rules}})["valid"]


def test_validator_decimal_numbers():
    assert ok(Decimal("1.5"), type="number")
    assert ok(Decimal("1.5"), type="float")
    assert not ok(Decimal("1.5"), type="int")
    assert ok(Decimal(5), min=0)
    assert not ok(Decimal(-5), min=0)
    assert not ok(Decimal(500), max=10)
    assert ok(Decimal(5), range=[0, 10])
    assert not ok(Decimal(50), range=[0, 10])
    assert not ok(Decimal(50), range={"max": 10})
    assert ok(Decimal(5), range={"min": 1})


def test_validator_bool_is_not_a_number():
    assert not ok(True, type="int")
    assert not ok(True, type="number")
    assert not ok(True, type="float")
    assert ok(True, type="bool")
    assert not ok(1, type="bool")
    assert not ok(True, min=0)
    assert not ok(True, range=[0, 10])
    assert not ok(1, enum=[True])
    assert ok(True, enum=[True])
    assert ok(1, enum=[1, 2])


def test_validator_nan_and_infinity():
    nan = float("nan")
    for v in (nan, Decimal("NaN")):
        assert not ok(v, type="number")
        assert not ok(v, min=0)
        assert not ok(v, max=0)
        assert not ok(v, range=[0, 10])
    inf = float("inf")
    assert not ok(inf, max=10)
    assert not ok(-inf, min=0)
    assert not ok(inf, range=[0, 10])
    assert not ok(-inf, range=[0, 10])
    assert not ok(Decimal("Infinity"), range={"max": 10})
    assert ok(inf, min=0)


def test_validator_range_bad_values_reject_the_row():
    assert not ok("5", range=[0, 10])
    assert not ok([1], range=[0, 10])
    assert not ok(dt.date(2020, 1, 1), range=[0, 10])
    assert not ok("abc", range={"min": 0})
    assert ok(5, range=[None, 10])
    assert ok("2020-05-01", range=["2020-01-01", "2020-12-31"])
    assert not ok("2021-05-01", range=["2020-01-01", "2020-12-31"])
    assert ok(dt.date(2020, 5, 1), range=[dt.date(2020, 1, 1), dt.date(2020, 12, 31)])
    assert not ok(dt.datetime(2020, 5, 1), range=[dt.date(2020, 1, 1), dt.date(2020, 12, 31)])


def test_validator_min_max_strings_and_lists_use_length():
    assert not ok("ab", min=3)
    assert ok("abc", min=3)
    assert not ok([1, 2, 3, 4], max=3)


def test_validator_unique_recorded_only_for_fully_valid_rows():
    v = Validator()
    schema = {
        "validation": {"email": {"unique": True}},
        "cross_validation": [{"type": "dependency", "dependent": "email", "dependency": "name"}],
    }
    ctx = {"unique_tracker": {}}
    res = v.validate_batch([{"email": "a"}, {"email": "a", "name": "n"}, {"email": "a", "name": "m"}],
                           schema, context=ctx)
    assert res["valid_count"] == 1
    assert [r["index"] for r in res["invalid_rows"]] == [0, 2]
    assert res["valid_rows"][0]["name"] == "n"


def test_validator_unique_failed_other_rule_does_not_block_later_row():
    v = Validator()
    schema = {"validation": {"code": {"unique": True}, "age": {"min": 18}}}
    ctx = {"unique_tracker": {}}
    res = v.validate_batch([{"code": "x", "age": 3}, {"code": "x", "age": 30}], schema, context=ctx)
    assert res["valid_count"] == 1 and res["invalid_rows"][0]["index"] == 0


def test_validator_unique_row_does_not_conflict_with_itself():
    v = Validator()
    schema = {
        "validation": {"code": {"unique": True}},
        "cross_validation": [{"type": "conditional", "condition_field": "kind", "condition_value": "a",
                              "field": "code", "validation": {"unique": True}}],
    }
    res = v.validate_batch([{"code": "x", "kind": "a"}], schema, context={"unique_tracker": {}})
    assert res["valid_count"] == 1
    # without a shared context it still works through validate_row
    ctx = {}
    assert v.validate_row({"code": "q"}, {"validation": {"code": {"unique": True}}}, ctx)["valid"]
    assert not v.validate_row({"code": "q"}, {"validation": {"code": {"unique": True}}}, ctx)["valid"]


def test_validator_unique_unhashable_and_distinct_types():
    v = Validator()
    schema = {"validation": {"j": {"unique": True}}}
    rows = [{"j": {"a": 1}}, {"j": {"a": 1}}, {"j": {"a": True}}, {"j": [1, 2]}, {"j": [1, 2]},
            {"j": [2, 1]}, {"j": "1"}, {"j": 1}, {"j": True}, {"j": {"a": [1, {"b": 2}]}},
            {"j": {"a": [1, {"b": 2}]}}]
    res = v.validate_batch(rows, schema, context={"unique_tracker": {}})
    assert [r["index"] for r in res["invalid_rows"]] == [1, 4, 10]


def test_validator_formats_match_whole_value():
    for fmt, good in [("email", "a@b.io"), ("phone", "+1 555-123-4567"), ("url", "http://x.io/a"),
                      ("date", "2020-01-02"), ("datetime", "2020-01-02 10:00:00"),
                      ("time", "10:00:00"), ("uuid", "123e4567-e89b-12d3-a456-426614174000"),
                      ("ip", "10.0.0.1"), ("ipv4", "10.0.0.1"), ("ipv6", "2001:db8::1"),
                      ("alphanumeric", "abc123"), ("numeric", "-12.5"), ("json", '{"a": 1}'),
                      ("xml", "<a/>")]:
        assert ok(good, format=fmt), fmt
        if fmt not in ("json", "xml"):
            assert not ok(good + "\n", format=fmt), fmt


def test_validator_formats_reject_non_ascii_digits_and_junk():
    arabic = "١٢٣"
    assert not ok(arabic, format="numeric")
    assert not ok(arabic + "-0", format="date")
    assert not ok("٢٠٢٠-01-02", format="date")
    assert not ok("٢٠٢٠-01-02 10:00:00", format="datetime")
    assert not ok("١٠:00:00", format="time")
    assert not ok("١.٢.٣.٤", format="ipv4")
    assert not ok(arabic, format="alphanumeric")
    assert not ok("1.2.3", format="numeric")
    assert not ok("--5", format="numeric")
    assert not ok("-", format="numeric")
    assert ok("5.", format="numeric") and ok(".5", format="numeric")
    assert not ok("2020-02-30", format="date")
    assert not ok("0000-01-01", format="date")


def test_validator_ip_formats():
    assert ok("::1", format="ipv6") and ok("2001:0db8:0:0:0:0:0:1", format="ipv6")
    assert not ok("fe80::1%eth0", format="ipv6")
    assert not ok("fe80::1%eth0", format="ip")
    assert not ok("1.2.3.256", format="ipv4")
    assert not ok("1.2.3", format="ip")
    assert not ok("::1", format="ipv4")
    assert not ok("1.2.3.4", format="ipv6")
    assert ok("::ffff:1.2.3.4", format="ip")


def test_validator_datetime_and_time_accept_fractions_and_offsets():
    for text in ["2020-01-02 10:00:00.123456", "2020-01-02 10:00:00+05", "2020-01-02 10:00:00-05:30",
                 "2020-01-02 10:00:00.5+0530", "2020-01-02T10:00:00Z", "2020-01-02 10:00:00"]:
        assert ok(text, format="datetime"), text
    for text in ["10:00:00.250", "10:00:00+05:45", "10:00:00Z", "23:59:59"]:
        assert ok(text, format="time"), text
    for text in ["2020-01-02 25:00:00", "2020-01-02 10:61:00", "2020-02-30 10:00:00", "2020-01-02",
                 "2020-01-02 10:00:00 junk", "2020-01-02 10:00:00.", "2020-01-02 10:00:00+25"]:
        assert not ok(text, format="datetime"), text
    assert not ok("24:00:00", format="time")
    assert not ok("10:00:00 x", format="time")


def test_validator_custom_regex_keeps_match_semantics():
    assert ok("abc-123", format="abc")  # prefix match, as before
    assert ok("abc-123", pattern="abc")
    assert not ok("xabc", pattern="abc")
    assert ok("abc", pattern=r"^[a-z]+$")


def test_validator_email_not_stricter():
    for good in ["a@b.io", "a.b+c@sub.example.org", "x_y%z@a-b.co", "A@B.IO"]:
        assert ok(good, format="email"), good
    for bad in ["a@b", "@b.io", "a b@c.io", "a@b.c"]:
        assert not ok(bad, format="email"), bad


def test_validator_runtime_config_errors_raise():
    with pytest.raises(ValueError, match="Unknown validation rule"):
        ok("x", requird=True)
    with pytest.raises(ValueError, match="regex"):
        ok("x", pattern="(")
    with pytest.raises(ValueError, match="regex|format"):
        ok("x", format="(")
    with pytest.raises(ValueError, match="type"):
        ok("x", type="strng")


def vs(**kw):
    return base(**kw)


@pytest.mark.parametrize("extra", [
    {"validation": {"f": {"requird": True}}},
    {"validation": {"f": {"pattern": "("}}},
    {"validation": {"f": {"pattern": 5}}},
    {"validation": {"f": {"format": "("}}},
    {"validation": {"f": {"format": "emial"}}},
    {"validation": {"f": {"format": 5}}},
    {"validation": {"f": {"type": "strng"}}},
    {"validation": {"f": {"type": ["int", "nope"]}}},
    {"validation": {"f": {"type": []}}},
    {"validation": {"f": {"required": "yes"}}},
    {"validation": {"f": {"unique": "yes"}}},
    {"validation": {"f": {"length": "3"}}},
    {"validation": {"f": {"length": {"mn": 1}}}},
    {"validation": {"f": {"length": {"min": 5, "max": 2}}}},
    {"validation": {"f": {"length": [1, 2, 3]}}},
    {"validation": {"f": {"length": -1}}},
    {"validation": {"f": {"min": "a"}}},
    {"validation": {"f": {"max": True}}},
    {"validation": {"f": {"range": 5}}},
    {"validation": {"f": {"range": [1, 2, 3]}}},
    {"validation": {"f": {"range": [5, 1]}}},
    {"validation": {"f": {"range": {"mn": 1}}}},
    {"validation": {"f": {"range": {}}}},
    {"validation": {"f": {"range": [1, "a"]}}},
    {"validation": {"f": {"enum": "abc"}}},
    {"validation": {"f": {"enum": ["a", True]}}},
    {"validation": {"f": {"custom": {"name": "missing_one"}}}},
    {"validation": {"f": {"custom": "x"}}},
    {"validation": {"f": {"custom": {}}}},
    {"validation": ["f"]},
    {"validation": {"f": ["required"]}},
    {"validation": {"required": ["id"]}},
    {"validation": {"f": True}},
    {"cross_validation": {"type": "one_of"}},
    {"cross_validation": ["one_of"]},
    {"cross_validation": [{"type": "oneof", "fields": ["a"]}]},
    {"cross_validation": [{"fields": ["a"]}]},
    {"cross_validation": [{"type": "one_of"}]},
    {"cross_validation": [{"type": "one_of", "fields": []}]},
    {"cross_validation": [{"type": "one_of", "fields": "a"}]},
    {"cross_validation": [{"type": "one_of", "fields": ["a"], "feilds": ["b"]}]},
    {"cross_validation": [{"type": "all_or_none", "fields": [1]}]},
    {"cross_validation": [{"type": "dependency", "dependent": "a"}]},
    {"cross_validation": [{"type": "dependency", "dependent": "", "dependency": "b"}]},
    {"cross_validation": [{"type": "conditional", "condition_field": "a", "field": "b",
                           "validation": {"required": True}}]},
    {"cross_validation": [{"type": "conditional", "condition_field": "a", "condition_value": 1,
                           "field": "b", "validation": {"requird": True}}]},
    {"cross_validation": [{"type": "conditional", "condition_field": "a", "condition_value": 1,
                           "field": "b"}]},
    {"cross_validation": [{"type": "custom", "validator": "missing_one"}]},
    {"cross_validation": [{"type": "custom"}]},
])
def test_validator_check_schema_rejects(extra):
    with pytest.raises(ValueError) as exc:
        Validator().check_schema(vs(**extra))
    assert "users" in str(exc.value)


def test_validator_check_schema_accepts_documented_forms():
    v = Validator(custom_validators={"no_x": lambda f, val, p, row, ctx: True,
                                     "pair": lambda row, p, ctx: None})
    v.check_schema(vs(
        validation={
            "email": {"required": True, "format": "email", "unique": True},
            "name": {"length": {"max": 100}, "pattern": r"^[A-Z]"},
            "code": {"length": 3, "enum": [0, 1, "x"]},
            "tag": {"length": [1, 5], "format": r"^[a-z]+$"},
            "status": {"enum": [True, False]},
            "amount": {"type": "number", "range": [0, 100000], "min": 0, "max": 5.5},
            "age": {"type": ["int", "null"], "range": {"min": 0, "max": 150}},
            "d": {"type": "datetime", "format": "datetime"},
            "x": {"custom": {"name": "no_x", "params": {"a": 1}}},
            "y": None,
            "z": {},
            "t": {"type": "string", "required": False},
        },
        cross_validation=[
            {"type": "one_of", "fields": ["a", "b"]},
            {"type": "all_or_none", "fields": ["a", "b"]},
            {"type": "dependency", "dependent": "city", "dependency": "country"},
            {"type": "conditional", "condition_field": "k", "condition_value": "a", "field": "f",
             "validation": {"required": True, "format": "email"}},
            {"type": "custom", "validator": "pair", "params": {"a": 1}},
        ]))
    for t in ("string", "int", "float", "number", "bool", "boolean", "dict", "list", "array", "date",
              "datetime", "null", "any"):
        v.check_schema(vs(validation={"f": {"type": t}}))
    for f in ["email", "phone", "url", "date", "datetime", "time", "uuid", "ip", "ipv4", "ipv6", "alphanumeric", "numeric", "json", "xml"]:
        v.check_schema(vs(validation={"f": {"format": f}}))
    v.check_schema(base())
    v.check_schema(base(validation=None, cross_validation=None))


def test_validator_check_schema_counts_late_validators():
    v = Validator()
    schema = vs(validation={"f": {"my_rule": 1}})
    with pytest.raises(ValueError, match="my_rule"):
        v.check_schema(schema)
    v.custom_validators["my_rule"] = lambda *a: None
    v.check_schema(schema)
    v2 = Validator()
    v2.register_validator("other_rule", lambda *a: None)
    v2.check_schema(vs(validation={"f": {"other_rule": 1}}))


# ---------------------------------------------------------------- dates

D = tf.to_date_or_null
T = tf.to_timestamp_or_null
S = tf.sanitize_date


@pytest.mark.parametrize("text,expected", [
    ("2020-01-02", "2020-01-02"),
    ("2020-01-02 10:00:00", "2020-01-02"),
    ("2020-01-02T10:00:00Z", "2020-01-02"),
    ("2020-01-02 23:30:00-05", "2020-01-02"),
    ("2020-01-02 00:30:00+05:45", "2020-01-02"),
    ("2020/01/02", "2020-01-02"),
    ("2020.01.02", "2020-01-02"),
    ("02/01/2020", "2020-01-02"),
    ("02-01-2020", "2020-01-02"),
    ("2.1.2020", "2020-01-02"),
    ("13/01/2020", "2020-01-13"),
    ("29/02/2020", "2020-02-29"),
    ("5 Jan 2020", "2020-01-05"),
    ("5 January 2020", "2020-01-05"),
    ("January 5, 2020", "2020-01-05"),
    ("Jan 5 2020", "2020-01-05"),
    ("2020 Jan 5", "2020-01-05"),
    ("  2020-01-02  ", "2020-01-02"),
    ("0999-01-01", "0999-01-01"),
    ("20200102", "2020-01-02"),
    ("Thu, 02 Jan 2020 10:00:00 GMT", "2020-01-02"),
])
def test_date_parsing_valid(text, expected):
    assert D(text) == expected
    assert S(text) == expected
    assert tf.to_date(text) == expected


@pytest.mark.parametrize("text", [
    "01/13/2020", "12/25/2020", "13-25-2020", "2020-02-30", "2021-02-29", "2020-13-01", "2020-00-10",
    "0000-00-00", "0000-00-00 00:00:00", "0000-01-01", "10000-01-01", "-2020-01-01", "2020-01-02 junk",
    "2020-01-02x", "x2020-01-02", "2020-01-02 25:00:00", "2020-01-02 10:61:00", "2020-01-02T",
    "01/02/20", "1/2/20", "2020-1-2-3", "", "   ", "garbage", "tomorrow", "2020", "Jan 32 2020",
    "Foo 5 2020", "2020-01-02 10:00:00+25", "2020-01-02\n junk", "٢٠٢٠-01-02",
    "5 Jan 20",
])
def test_date_parsing_invalid(text):
    assert D(text) is None
    assert S(text) is None
    assert T(text) is None


def test_date_numeric_is_always_day_first_never_guessed():
    assert D("01/02/2020") == "2020-02-01"
    assert D("01/13/2020") is None
    assert D("12/31/2020") is None
    assert T("01/13/2020 10:00") is None
    assert T("02/01/2020 10:00") == "2020-01-02 10:00:00"


@pytest.mark.parametrize("text,expected", [
    ("2020-01-02 10:00:00", "2020-01-02 10:00:00"),
    ("2020-01-02", "2020-01-02 00:00:00"),
    ("2020-01-02 10:00", "2020-01-02 10:00:00"),
    ("2020-01-02T10:00:00", "2020-01-02 10:00:00"),
    ("2020-01-02 10:00:00.123456", "2020-01-02 10:00:00.123456"),
    ("2020-01-02 10:00:00.5", "2020-01-02 10:00:00.5"),
    ("2020-01-02 10:00:00.500", "2020-01-02 10:00:00.5"),
    ("2020-01-02 23:30:00+05", "2020-01-02 23:30:00+05:00"),
    ("2020-01-02 23:30:00-05", "2020-01-02 23:30:00-05:00"),
    ("2020-01-02 23:30:00+05:45", "2020-01-02 23:30:00+05:45"),
    ("2020-01-02 23:30:00+0545", "2020-01-02 23:30:00+05:45"),
    ("2020-01-02T10:00:00Z", "2020-01-02 10:00:00+00:00"),
    ("2020-01-02T10:00:00.5Z", "2020-01-02 10:00:00.5+00:00"),
    ("2020-01-02 10:00:00 +05:00", "2020-01-02 10:00:00+05:00"),
    ("02/01/2020 10:00:00", "2020-01-02 10:00:00"),
    ("5 Jan 2020 10:30", "2020-01-05 10:30:00"),
    ("2020-01-02 10:00 PM", "2020-01-02 22:00:00"),
    ("2020-01-02 12:00 AM", "2020-01-02 00:00:00"),
    ("0999-01-02 10:00:00", "0999-01-02 10:00:00"),
])
def test_timestamp_parsing(text, expected):
    assert T(text) == expected
    assert tf.to_timestamp(text) == expected


def test_timestamp_objects_keep_awareness_and_fraction():
    tz5 = dt.timezone(dt.timedelta(hours=5, minutes=45))
    aware = dt.datetime(2020, 1, 2, 23, 0, tzinfo=tz5)
    assert T(aware) == "2020-01-02 23:00:00+05:45"
    assert tf.to_timestamp(aware) == "2020-01-02 23:00:00+05:45"
    assert D(aware) == "2020-01-02" and S(aware) == "2020-01-02" and tf.to_date(aware) == "2020-01-02"
    assert T(dt.datetime(2020, 1, 2, 10, 0, 0, 120000)) == "2020-01-02 10:00:00.12"
    assert T(dt.datetime(2020, 1, 2, 10)) == "2020-01-02 10:00:00"
    assert T(dt.date(2020, 1, 2)) == "2020-01-02 00:00:00"
    assert D(dt.date(2020, 1, 2)) == "2020-01-02"
    assert tf.to_date(dt.date(2020, 1, 2)) == "2020-01-02"
    assert T(dt.datetime(1, 1, 1)) == "0001-01-01 00:00:00"
    # date only: the date as written, no zone conversion
    late = dt.datetime(2020, 1, 2, 23, 30, tzinfo=dt.timezone(dt.timedelta(hours=-5)))
    assert D(late) == "2020-01-02"


def test_epoch_numbers_still_work_for_timestamps_and_sanitize():
    # Read in the machine's local time zone, as in 0.1.0.
    local = dt.datetime.fromtimestamp(1577934000)
    assert T(1577934000) == local.strftime("%Y-%m-%d %H:%M:%S")
    assert T(1577934000.5) == local.strftime("%Y-%m-%d %H:%M:%S") + ".5"
    assert S(1577934000) == local.strftime("%Y-%m-%d")
    assert T(10**30) is None and T(float("nan")) is None and T(float("inf")) is None
    assert D(86400) is None  # unchanged: epoch numbers are not dates for to_date*


@pytest.mark.parametrize("value", [True, False, Decimal(1), b"2020-01-02", [1], {"a": 1}])
def test_date_functions_reject_non_dates(value):
    assert D(value) is None
    assert T(value) is None
    assert S(value) is None


def test_to_date_and_to_timestamp_none_and_error_behaviour():
    assert tf.to_date(None, None, {"default": "d"}) == "d"
    assert tf.to_date(None) is None
    assert tf.to_date("") is None and tf.to_date("garbage") is None and tf.to_date("   ") is None
    with pytest.raises(ValueError) as exc:
        tf.to_date("garbage text here")
    assert "garbage" not in str(exc.value)
    for bad in ["2020-02-30", "01/13/2020", "0000-00-00", 12345, True, Decimal(5), b"2020-01-02"]:
        with pytest.raises(ValueError):
            tf.to_date(bad)
    assert tf.to_date(0) is None and tf.to_date(b"") is None
    assert tf.to_timestamp("garbage", None, {"default": "d"}, None) == "d"
    assert tf.to_timestamp(None, None, {"default": "d"}) == "d"
    assert tf.to_timestamp("2020-02-30") is None
    assert tf.to_timestamp("0000-00-00 00:00:00") is None
    assert tf.to_timestamp("10000-01-01 00:00:00", None, {"default": "d"}) == "d"
    assert tf.to_timestamp(Decimal(1)) is None
    # a value the old code guessed (month first) must not silently become a wrong date
    for guessed in ["01/13/2020", "1/2/20"]:
        with pytest.raises(ValueError) as exc:
            tf.to_timestamp(guessed)
        assert guessed not in str(exc.value)
    with pytest.raises(ValueError):
        tf.to_timestamp(True)


# ---------------------------------------------------------------- other transformers

def test_to_boolean_and_invert_boolean():
    assert tf.to_boolean(Decimal(1)) is True and tf.to_boolean(Decimal(0)) is False
    assert tf.to_boolean(Decimal("2.5")) is True and tf.to_boolean(Decimal("NaN")) is False
    assert tf.to_boolean("Yes") is True and tf.to_boolean(" true ") is True
    assert tf.to_boolean("no") is False and tf.to_boolean("maybe") is False
    assert tf.to_boolean(None) is False and tf.to_boolean(b"1") is False
    inv = tf.invert_boolean
    assert inv(True) is False and inv(False) is True
    assert inv(0) is True and inv(1) is False and inv(Decimal(0)) is True and inv(Decimal(1)) is False
    assert inv("false") is True and inv("0") is True and inv("no") is True and inv(" N ") is True
    assert inv("true") is False and inv("YES") is False and inv("1") is False
    assert inv(None) is False  # unchanged
    for unknown in ["", "  ", "maybe", "2", b"1", dt.date(2020, 1, 1), Decimal("NaN"), float("nan")]:
        assert inv(unknown) is None


def test_concat_prefix_suffix():
    c = tf.concat
    row = {"a": "x", "b": None, "c": 0, "d": "y"}
    assert c(None, row, {"concat_fields": ["a", "b", "d"]}) == "x y"
    assert c(None, row, {"concat_fields": ["a", "b", "c", "d", "zz"], "separator": "-"}) == "x-0-y"
    assert c(None, row, {"concat_fields": ["b"]}) == ""
    assert c(None, {"a": b"hi"}, {"concat_fields": ["a"]}) == "hi"
    assert tf.prefix(0, {}, {"prefix": "ID-"}) == "ID-0"
    assert tf.suffix(0, {}, {"suffix": "!"}) == "0!"
    assert tf.prefix(5, {}, {"prefix": "ID-"}) == "ID-5"
    assert tf.prefix("", {}, {"prefix": "ID-"}) == "" and tf.prefix(None, {}, {"prefix": "ID-"}) is None
    assert tf.suffix(Decimal("1.5"), {}, {"suffix": "u"}) == "1.5u"


def test_to_int_or_null():
    f = tf.to_int_or_null
    assert f(5) == 5 and f("5") == 5 and f(" 7 ") == 7 and f("-3") == -3 and f("+4") == 4
    assert f("1.0") == 1 and f("2.00") == 2 and f(Decimal(2)) == 2 and f(Decimal("2.0")) == 2
    assert f(3.0) == 3
    assert f(1.9) is None and f("1.5") is None and f(Decimal("2.5")) is None and f("0.1") is None
    big = 123456789012345678901234567890
    assert f(big) == big and f(str(big)) == big and f(f"{big}.0") == big
    assert f(Decimal(big)) == big and f(2**70) == 2**70
    assert f(float(2**60)) == 2**60
    assert f(None) is None and f("") is None and f("   ") is None
    for bad in [True, False, "True", "1_000", "1e3", "abc", "1,5", "NaN", "inf", "-inf", "١٢",
                float("nan"), float("inf"), float("-inf"), Decimal("NaN"), Decimal("Infinity"),
                dt.date(2020, 1, 1), dt.datetime(2020, 1, 1), [1], "1.", ".5", "--1", "0x10"]:
        assert f(bad) is None, bad
    assert f(b"12") == 12 and f(b"\xff") is None


def test_to_float_or_null():
    f = tf.to_float_or_null
    assert f(1) == 1.0 and f("1.5") == 1.5 and f(" 2 ") == 2.0 and f(Decimal("1.5")) == 1.5
    assert f("1e3") == 1000.0 and f(".5") == 0.5 and f("-1.5E-2") == -0.015
    assert f(None) is None and f("") is None and f("  ") is None
    for bad in [True, False, "1_0", "nan", "NaN", "inf", "-inf", "Infinity", float("nan"), float("inf"),
                Decimal("NaN"), Decimal("Infinity"), "abc", "1,5", "1e999", 10**400, "١",
                dt.date(2020, 1, 1), dt.datetime(2020, 1, 1), [1]]:
        assert f(bad) is None, bad
    assert f(b"1.5") == 1.5


SAMPLES = [None, "", "   ", 0, Decimal("1.5"), dt.date(2020, 1, 2), dt.datetime(2020, 1, 2, 3, 4, 5),
           True, b"abc", b"\xff"]
ROW = {"a": "x", "b": None, "c": 0}
MAPPING = {"concat_fields": ["a", "b", "c"], "separator": "-", "prefix": "p", "suffix": "s",
           "max_length": 2, "default": "dflt"}


def test_every_builtin_transformer_survives_odd_values():
    names = [n for n in Mapper().transformer_registry]
    assert len(names) >= 24
    for name in names:
        func = Mapper().transformer_registry[name]
        for sample in SAMPLES:
            try:
                func(sample, ROW, MAPPING, {})
            except ValueError:
                # only the strict date parsers and bytes decoding may refuse a value
                assert name in ("to_date", "to_timestamp") or isinstance(sample, bytes), (name, sample)
            except Exception as exc:  # noqa: BLE001
                pytest.fail(f"{name}({sample!r}) raised {exc!r}")


def test_text_transformers_leave_non_text_alone():
    for name in ("lowercase", "uppercase", "trim", "normalize_email"):
        func = getattr(tf, name)
        assert func(5) == 5 and func(Decimal("1.5")) == Decimal("1.5") and func(True) is True
        assert func(None) is None and func("") == ""
        assert func(b"AbC") == b"AbC"
    assert tf.trim("  a ") == "a" and tf.lowercase("AB") == "ab"
    assert tf.to_string(b"abc") == "abc" and tf.to_string(None) == "" and tf.to_string(0) == "0"
    assert tf.truncate(12345, {}, {"max_length": 2}) == "12"
    assert tf.strip_html(b"<b>x</b>") == "x"
    assert tf.split_first_name(b"Ann Lee") == "Ann" and tf.split_last_name(7) == ""
