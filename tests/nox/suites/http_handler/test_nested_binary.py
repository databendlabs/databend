import pytest
import requests


def query(sql, mode, fmt):
    response = requests.post(
        "http://localhost:8000/v1/query",
        auth=("root", ""),
        json={
            "sql": sql,
            "session": {
                "settings": {"http_json_result_mode": mode, "binary_output_format": fmt}
            },
            "pagination": {"wait_time_secs": 10},
        },
        timeout=20,
    )
    response.raise_for_status()
    result = response.json()
    assert not result.get("error"), result
    return result["data"][0]


@pytest.mark.parametrize(
    "mode,fmt,token",
    [
        ("driver", "BASE64", "AB"),
        ("display", "HEX", "AB"),
        ("display", "BASE64", "qw=="),
    ],
)
def test_nested_binary(mode, fmt, token):
    row = query(
        """SELECT unhex(''), []::Array(Binary), [unhex('')],
                  [unhex(''), unhex('AB'), NULL, unhex(''), unhex('')],
                  [[unhex('')]], (unhex(''), unhex('AB')), map([1], [unhex('')])""",
        mode,
        fmt,
    )
    assert row == [
        "",
        "[]",
        '[""]',
        f'["",{token},NULL,"",""]',
        '[[""]]',
        f'("",{token})',
        '{1:""}',
    ]


def test_base64_null_token():
    assert query("SELECT [unhex('3542CB'), NULL]", "display", "BASE64") == [
        '["NULL",NULL]'
    ]


@pytest.mark.parametrize("fmt", ["UTF-8", "UTF-8-LOSSY"])
def test_nested_binary_escaping(fmt):
    assert query("SELECT [unhex('612C5D225C6E'), unhex('')]", "display", fmt) == [
        r'["a,]""\\n",""]'
    ]
