"""JSON value handling for json/jsonb columns.

Values are serialised eagerly with a strict encoder so that a value that
cannot be represented exactly fails with a clear error (never including the
value itself) instead of being stored in a changed form.
"""

import json
import uuid
from datetime import date, datetime, time
from decimal import Decimal
from typing import Any

from psycopg.types.json import (
    Json,
    Jsonb,
    JsonbBinaryLoader,
    JsonBinaryLoader,
    JsonbLoader,
    JsonLoader,
)


def _default(obj: Any) -> Any:
    if isinstance(obj, (datetime, date, time)):
        return obj.isoformat()
    if isinstance(obj, uuid.UUID):
        return str(obj)
    if isinstance(obj, Decimal):
        number = float(obj)
        try:
            exact = Decimal(repr(number)) == obj
        except ArithmeticError:
            exact = False
        if not exact:
            raise ValueError(
                "a Decimal inside a JSON value cannot be represented exactly as a JSON "
                "number; convert it to a string first"
            )
        return number
    raise TypeError(f"Object of type {type(obj).__name__} is not JSON serializable")


class JsonNumber(Decimal):
    """A JSON number read from a json/jsonb column that a float cannot hold exactly.

    Only numbers with more digits than a float keeps become JsonNumber (others
    are float or int as usual); writing it back restores the exact digits.
    """

    __slots__ = ()


def _parse_float(text: str) -> Any:
    number = float(text)
    try:
        if Decimal(repr(number)) == Decimal(text):
            return number
    except ArithmeticError:
        pass
    return JsonNumber(text)


def _loads_exact(data: Any) -> Any:
    return json.loads(data, parse_float=_parse_float)


def dumps_json(value: Any) -> str:
    """Serialise ``value`` to JSON text. Dates and UUIDs become strings, a
    Decimal becomes a number only when that is exact, a JsonNumber keeps all
    its digits, anything else that JSON cannot hold (bytes, sets, NaN) raises
    TypeError or ValueError."""
    exact: dict[str, str] = {}
    nonce = uuid.uuid4().hex

    def default(obj: Any) -> Any:
        if isinstance(obj, JsonNumber):
            if not obj.is_finite():
                raise ValueError("a JSON number must be finite")
            token = f"\x00{nonce}{len(exact)}\x00"
            exact[token] = str(obj)
            return token
        return _default(obj)

    text = json.dumps(value, default=default, allow_nan=False)
    for token, number in exact.items():
        text = text.replace(json.dumps(token), number)
    return text


class _Serialised:
    """Holds JSON text that has already been produced by ``dumps_json``."""

    __slots__ = ("text",)

    def __init__(self, text: str):
        self.text = text


def _emit(obj: _Serialised) -> str:
    return obj.text


def wrap_json(value: Any, jsonb: bool):
    """Return a psycopg Json/Jsonb wrapper for ``value`` (serialised now)."""
    holder = _Serialised(dumps_json(value))
    return (Jsonb if jsonb else Json)(holder, dumps=_emit)


class JsonString(str):
    """A top-level JSON string that was read from a json or jsonb column.

    It is an ordinary ``str`` everywhere (comparison, hashing, transforms,
    validation, ``json.dumps``). The type only records that the value was a
    JSON string, so that writing it to a json or jsonb column stores a JSON
    string again (a plain ``str`` is taken to be serialised JSON), and writing
    it to a text column stores plain text.
    """

    __slots__ = ()


def plain_str(value: str) -> str:
    """``value`` as an exact ``str`` (a JsonString loses its marker)."""
    return str.__str__(value) if type(value) is str else str.__add__(value, "")


def _mark(value: Any) -> Any:
    return JsonString(value) if type(value) is str else value


def _marking(base: type) -> type:
    class _Marking(base):  # type: ignore[valid-type, misc]
        _loads = staticmethod(_loads_exact)

        def load(self, data):
            return _mark(super().load(data))

    _Marking.__name__ = "JsonString" + base.__name__
    return _Marking


_STRING_LOADERS = {
    ("json", False): _marking(JsonLoader),
    ("jsonb", False): _marking(JsonbLoader),
    ("json", True): _marking(JsonBinaryLoader),
    ("jsonb", True): _marking(JsonbBinaryLoader),
}


def register_json_loaders(connection: Any) -> None:
    """Make json and jsonb values that are top-level strings load as JsonString.

    Registered on ONE connection's adapters (never globally), for both the text
    and the binary protocol. Arrays of json/jsonb pick the loader up through the
    same adapters map.
    """
    adapters = getattr(connection, "adapters", None)
    if adapters is None:
        driver = getattr(connection, "driver_connection", None)
        adapters = getattr(driver, "adapters", None)
    if adapters is None:
        return
    for (name, _binary), loader in _STRING_LOADERS.items():
        adapters.register_loader(name, loader)
