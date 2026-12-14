from __future__ import annotations

import pandas as pd
import pytest
from data_collection.audit_logs_modules import users, users_formal_mau
from data_collection.audit_logs_modules.user_identity import resolve_audit_login


@pytest.mark.parametrize(
    ("row", "expected"),
    [
        ({"message_login": "mazzei.s", "message_user": "pan.h"}, "mazzei.s"),
        ({"message_login": "mazzei.s", "message_user": "mazzei.s"}, "mazzei.s"),
        ({"message_login": None, "message_user": "pan.h", "message_authUser": "other"}, "pan.h"),
        ({"message_login": "", "message_user": " \t", "message_authUser": "Arjun.S"}, "Arjun.S"),
        ({"message_authUser": "  Arjun.S  "}, "  Arjun.S  "),
        ({"message_authUser": float("nan"), "mdc_user": "mdc-user"}, "mdc-user"),
        ({"mdc_user": pd.NA, "login": "fallback"}, "fallback"),
        ({"message_user": "null", "message_authUser": "real-user"}, "real-user"),
        ({"message_login": " NuLl \t", "message_user": "real-user"}, "real-user"),
        ({"message_login": "null", "message_user": "NULL", "message_authUser": " null "}, None),
        ({"message_login": "null-user", "message_authUser": "other"}, "null-user"),
        ({"message_login": None, "message_user": "", "message_authUser": " \t"}, None),
        ({}, None),
    ],
)
def test_resolve_login_priority_and_missing_values(row, expected):
    frame = pd.DataFrame([row], index=[42])
    original = frame.copy(deep=True)
    result = resolve_audit_login(frame)
    assert result.index.tolist() == [42]
    if expected is None:
        assert pd.isna(result.iloc[0])
    else:
        assert result.iloc[0] == expected
    pd.testing.assert_frame_equal(frame, original)


@pytest.mark.parametrize(
    ("processor", "count_column"),
    [(users, "viewing_actions_count"), (users_formal_mau, "application_open_count")],
)
def test_processors_resolve_mixed_rows_and_preserve_event_counts(processor, count_column):
    common = {
        "instance_name": "cloud",
        "timestamp": "2026-12-11T20:46:05+00:00",
        "topic": "generic",
        "message_authSource": "USER_FROM_UI",
        "message_msgType": "application-open",
    }
    rows = [
        {"message_login": "mazzei.s", "message_user": "pan.h"},
        {"message_user": "pan.h"},
        {"message_login": "", "message_user": " \t", "message_authUser": "arjun.srivatsa@dataiku.com"},
        {"message_authUser": "arjun.srivatsa@dataiku.com"},
        {"message_login": "\t", "message_authUser": None},
        {"mdc_user": "mdc-user"},
        {"login": "fallback"},
        {"message_authUser": "excluded-auth", "message_authSource": "API_KEY"},
        {"message_authUser": "excluded-job", "message_jobId": "job"},
        {"message_authUser": "excluded-scenario", "message_scenarioId": "scenario"},
        {"message_authUser": "excluded-topic", "topic": "apicall"},
    ]
    frame = pd.DataFrame([{**common, **row} for row in rows], index=range(10, 21))
    original = frame.copy(deep=True)
    result = processor.main(frame)
    assert result.set_index("login")[count_column].to_dict() == {
        "mazzei.s": 1,
        "pan.h": 1,
        "arjun.srivatsa@dataiku.com": 2,
        "mdc-user": 1,
        "fallback": 1,
    }
    assert result["instance_name"].eq("cloud").all()
    assert result["timestamp"].eq(pd.Timestamp("2026-12-11T20:00:00Z")).all()
    pd.testing.assert_frame_equal(frame, original)
