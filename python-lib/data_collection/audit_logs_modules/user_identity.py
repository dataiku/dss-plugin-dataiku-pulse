from __future__ import annotations

import pandas as pd


def resolve_audit_login(df: pd.DataFrame) -> pd.Series:
    """Resolve each row's first populated identity, preserving values and event rows."""
    resolved = pd.Series(pd.NA, index=df.index, dtype="string")
    for column in (
        "message_login",
        "message_user",
        "message_authUser",
        "mdc_user",
        "login",
    ):
        if column in df.columns:
            values = df[column].astype("string")
            resolved = resolved.fillna(values.mask(values.str.strip().str.lower().isin(("", "null"))))
    return resolved
