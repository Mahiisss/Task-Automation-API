"""Single task execution: every task type, plus the error cases."""
import json

import httpx
import pytest

from conftest import task


def test_root_is_running(client):
    r = client.get("/")
    assert r.status_code == 200
    assert r.json()["version"] == "2.0.0"


# ─── data_transform ───────────────────────────────────────────────────────────

@pytest.mark.parametrize(
    "operation, expected",
    [("uppercase", "HELLO WORLD"), ("lowercase", "hello world"), ("reverse", "dlroW olleH")],
)
def test_data_transform_operations(client, operation, expected):
    r = client.post("/tasks/execute", json=task("data_transform", data="Hello World", operation=operation))
    assert r.status_code == 200
    assert r.json()["result"]["output"] == expected


def test_data_transform_unknown_operation_returns_input_unchanged(client):
    r = client.post("/tasks/execute", json=task("data_transform", data="Hello", operation="shuffle"))
    assert r.json()["result"]["output"] == "Hello"


def test_task_type_is_case_insensitive(client):
    r = client.post("/tasks/execute", json=task("DATA_TRANSFORM", data="abc"))
    assert r.status_code == 200
    assert r.json()["result"]["output"] == "ABC"


# ─── math ─────────────────────────────────────────────────────────────────────

@pytest.mark.parametrize(
    "operation, a, b, expected",
    [("add", 2, 3, 5), ("subtract", 10, 4, 6), ("multiply", 6, 7, 42), ("divide", 9, 2, 4.5)],
)
def test_math_operations(client, operation, a, b, expected):
    r = client.post("/tasks/execute", json=task("math", operation=operation, a=a, b=b))
    assert r.status_code == 200
    assert r.json()["result"]["result"] == expected


def test_math_unknown_operation_falls_back_to_add(client):
    r = client.post("/tasks/execute", json=task("math", operation="power", a=2, b=3))
    assert r.json()["result"]["result"] == 5


def test_divide_by_zero_fails_after_all_retries(client):
    r = client.post("/tasks/execute", json=task("math", operation="divide", a=1, b=0))
    assert r.status_code == 500
    assert "All 3 attempts failed" in r.json()["detail"]
    assert "Division by zero" in r.json()["detail"]


def test_math_with_text_instead_of_number_fails(client):
    r = client.post("/tasks/execute", json=task("math", retry_count=1, a="ten", b=2))
    assert r.status_code == 500


# ─── email ────────────────────────────────────────────────────────────────────

def test_email_uses_given_fields(client):
    r = client.post("/tasks/execute", json=task("email", to="mahi@test.com", subject="Hi", body="Test body"))
    result = r.json()["result"]
    assert result["status"] == "sent"
    assert result["to"] == "mahi@test.com"
    assert result["subject"] == "Hi"
    assert result["body"] == "Test body"


def test_email_defaults_when_fields_missing(client):
    result = client.post("/tasks/execute", json=task("email")).json()["result"]
    assert result["to"] == "user@example.com"
    assert result["subject"] == "No Subject"


# ─── api_call (no real internet: uses a fake server) ──────────────────────────

def test_api_call_get(client, fake_http):
    r = client.post("/tasks/execute", json=task("api_call", url="https://example.test/posts/1"))
    assert r.status_code == 200
    assert r.json()["result"]["output"] == {"id": 1, "title": "hello"}
    assert fake_http.requests[0].method == "GET"
    assert str(fake_http.requests[0].url) == "https://example.test/posts/1"


def test_api_call_post_sends_payload_as_json(client, fake_http):
    client.post("/tasks/execute", json=task("api_call", url="https://example.test/posts", method="post", title="x"))
    sent = fake_http.requests[0]
    assert sent.method == "POST"
    assert json.loads(sent.content)["title"] == "x"


def test_api_call_network_error_fails_after_retries(client, fake_http):
    def broken(request):
        raise httpx.ConnectError("no network")

    fake_http.handler = broken
    r = client.post("/tasks/execute", json=task("api_call", url="https://example.test/"))
    assert r.status_code == 500
    assert "API call failed" in r.json()["detail"]
    assert len(fake_http.requests) == 3  # tried 3 times


def test_api_call_non_json_reply_fails(client, fake_http):
    fake_http.handler = lambda request: httpx.Response(200, text="<html>not json</html>")
    r = client.post("/tasks/execute", json=task("api_call", retry_count=1, url="https://example.test/"))
    assert r.status_code == 500


# ─── unknown types and bad input ──────────────────────────────────────────────

def test_unknown_task_type_fails(client):
    r = client.post("/tasks/execute", json=task("fly_to_moon", retry_count=1))
    assert r.status_code == 500
    assert "Unknown task type" in r.json()["detail"]


@pytest.mark.parametrize(
    "body",
    [{}, {"task_type": "email"}, {"payload": {}}, {"task_type": "email", "payload": "not a dict"}],
)
def test_missing_or_wrong_fields_rejected(client, body):
    assert client.post("/tasks/execute", json=body).status_code == 422


# ─── logging of single tasks ──────────────────────────────────────────────────

def test_success_is_logged_with_id_and_timestamps(client):
    body = client.post("/tasks/execute", json=task("email")).json()
    log = client.get(f"/tasks/logs/{body['task_id']}").json()
    assert log["status"] == "success"
    assert log["started_at"] <= log["completed_at"]


def test_failure_is_logged_too(client):
    client.post("/tasks/execute", json=task("unknown", retry_count=1))
    logs = client.get("/tasks/logs").json()["logs"]
    assert len(logs) == 1
    assert logs[0]["status"] == "failed"
    assert "Unknown task type" in logs[0]["error"]
