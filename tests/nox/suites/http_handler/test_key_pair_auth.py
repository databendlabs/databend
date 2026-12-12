#!/usr/bin/env python3

import base64
import time

import jwt
import requests
from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.asymmetric import ec

query_url = "http://localhost:8000/v1/query"
login_url = "http://localhost:8000/v1/session/login"
root_auth = ("root", "")


def sql(statement, auth=root_auth, headers=None):
    """Execute SQL via HTTP query endpoint with basic auth."""
    hdrs = {"Content-Type": "application/json"}
    if headers:
        hdrs.update(headers)
    resp = requests.post(
        query_url,
        auth=auth,
        headers=hdrs,
        json={"sql": statement, "pagination": {"wait_time_secs": 11}},
    )
    resp.raise_for_status()
    result = resp.json()
    assert result.get("error") is None, f"SQL error: {result['error']}"
    return result


def generate_ec_key_pair():
    """Generate an EC P-256 key pair, return (private_key, public_key_base64)."""
    private_key = ec.generate_private_key(ec.SECP256R1())
    pub_der = private_key.public_key().public_bytes(
        serialization.Encoding.DER,
        serialization.PublicFormat.SubjectPublicKeyInfo,
    )
    pub_b64 = base64.b64encode(pub_der).decode("ascii")
    return private_key, pub_b64


def sign_jwt(private_key, username):
    """Sign a JWT for key-pair auth."""
    now = int(time.time())
    payload = {
        "sub": username,
        "iat": now,
        "exp": now + 60,
    }
    return jwt.encode(payload, private_key, algorithm="ES256")


def test_key_pair_auth():
    private_key, pub_b64 = generate_ec_key_pair()
    username = "kp_test_login"

    # Setup: create key-pair user
    sql(f"DROP USER IF EXISTS '{username}'")
    sql(f"CREATE USER '{username}' IDENTIFIED WITH key_pair BY '{pub_b64}'")

    try:
        token = sign_jwt(private_key, username)

        headers = {
            "Authorization": f"Bearer {token}",
            "X-DATABEND-AUTH-METHOD": "keypair",
            "X-DATABEND-CLIENT-CAPS": "session_header",
        }
        resp = requests.post(login_url, headers=headers, json={})
        assert resp.status_code == 200, f"login failed: {resp.status_code} {resp.text}"
        login_resp = resp.json()
        assert "tokens" not in login_resp, login_resp
        assert login_resp["session_id"] == resp.headers["X-DATABEND-SESSION-ID"]
        headers["X-DATABEND-SESSION"] = resp.headers["X-DATABEND-SESSION"]

        # Continue the session using the key-pair JWT on the query itself.
        resp = requests.post(
            query_url,
            headers=headers,
            json={"sql": "SELECT current_user()", "pagination": {"wait_time_secs": 11}},
        )
        assert resp.status_code == 200, f"query failed: {resp.status_code} {resp.text}"
        result = resp.json()
        assert result.get("error") is None, f"query error: {result['error']}"
        assert result["data"][0][0] == f"'{username}'@'%'"
        assert result["session_id"] == login_resp["session_id"]

        # Query directly with key-pair JWT (no login)
        token2 = sign_jwt(private_key, username)
        resp = requests.post(
            query_url,
            headers={
                "Content-Type": "application/json",
                "Authorization": f"Bearer {token2}",
                "X-DATABEND-AUTH-METHOD": "keypair",
            },
            json={"sql": "SELECT 42", "pagination": {"wait_time_secs": 11}},
        )
        assert resp.status_code == 200, (
            f"direct query failed: {resp.status_code} {resp.text}"
        )
        result = resp.json()
        assert result.get("error") is None, f"direct query error: {result['error']}"
        assert result["data"][0][0] == "42"

    finally:
        sql(f"DROP USER IF EXISTS '{username}'")


def test_key_pair_auth_other_name_of_user():
    """A token for a name that only shares the user's meta key does not log in as the user."""
    private_key, pub_b64 = generate_ec_key_pair()
    username = "kp_test@other_name"

    sql(f"DROP USER IF EXISTS '{username}'")
    sql(f"CREATE USER '{username}' IDENTIFIED WITH key_pair BY '{pub_b64}'")

    try:
        for name in [username, username.replace("@", "%40")]:
            resp = requests.post(
                query_url,
                headers={
                    "Content-Type": "application/json",
                    "Authorization": f"Bearer {sign_jwt(private_key, name)}",
                    "X-DATABEND-AUTH-METHOD": "keypair",
                },
                json={
                    "sql": "SELECT current_user()",
                    "pagination": {"wait_time_secs": 11},
                },
            )
            if name == username:
                assert resp.status_code == 200, f"{resp.status_code} {resp.text}"
                assert resp.json()["data"][0][0] == "'kp_test%40other_name'@'%'"
            else:
                assert resp.status_code == 401, f"{resp.status_code} {resp.text}"
    finally:
        sql(f"DROP USER IF EXISTS '{username}'")
