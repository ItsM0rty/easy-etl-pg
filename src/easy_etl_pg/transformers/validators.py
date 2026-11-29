"""Example custom validators.

Custom validators registered with ``MigrationRunner(custom_validators=...)``
are called as ``func(field, value, rule_config, row, context)`` and return a
message string (error) or ``None``/``True`` (valid). Cross-field validators of
``type: custom`` are called as ``func(row, params, context)``.
"""



def validate_email_username_mismatch(row: dict, params: dict, context: dict) -> str | None:
    """Cross-field validator: flag rows whose username looks like a different email."""
    email = (row.get("email") or "").lower()
    username = (row.get("username") or "").lower()

    if email and email == username:
        return "WARNING: Email and username are identical"

    if "@" in username and username != email:
        return "Username contains '@' but doesn't match email address"

    return None
