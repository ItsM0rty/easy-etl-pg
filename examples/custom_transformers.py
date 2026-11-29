"""Example custom transformers for easy-etl-pg.

Load with:  --transformer-modules examples/custom_transformers.py

Every public function in the module (name not starting with "_") becomes a
transformer, addressed from a schema as ``transform: <function name>``.

Calling convention (decided by the number of parameters):
  * exactly one parameter:  func(value)
  * two or more parameters: func(value, source_row, mapping, context)
    -> declare all four; a function with two or three parameters would be
       called with four arguments and fail.

Transformers are only called when the source value is not NULL.
Modules are executed by the tool, so only load files you trust.
"""

import re

_COUNTRY_ALIASES = {"UK": "GB", "USA": "US"}


def normalize_country(value):
    """Upper-case a country code and map a few common aliases."""
    code = str(value).strip().upper()
    return _COUNTRY_ALIASES.get(code, code)


def slugify(value, source_row, mapping, context):
    """Lower-case text with runs of non-alphanumerics turned into one separator.

    The separator can be set per mapping, e.g. ``separator: "_"`` in the schema.
    """
    separator = mapping.get("separator", "-")
    return re.sub(r"[^a-z0-9]+", separator, str(value).lower()).strip(separator)
