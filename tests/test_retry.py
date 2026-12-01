"""Retry logic: how many attempts, the wait between them, and recovery."""
import httpx
import pytest

from conftest import task


def test_success_on_first_try_has_no_wait(client, sleeps):
    r = client.post("/tasks/execute", json=task("email"))
    assert r.json()["result"]["attempt"] == 1
    assert sleeps == []


def test_waits_1_second_between_attempts(client, sleeps):
    client.post("/tasks/execute", json=task("unknown", retry_count=3))
    # 3 attempts -> 2 waits of 1 second (no wait after the last one)
    assert sleeps == [1, 1]


@pytest.mark.parametrize("retries", [1, 2, 5])
def test_retry_count_is_respected(client, fake_http, retries):
    fake_http.handler = lambda request: (_ for _ in ()).throw(httpx.ConnectError("down"))
    r = client.post("/tasks/execute", json=task("api_call", retry_count=retries, url="https://example.test/"))
    assert r.status_code == 500
    assert f"All {retries} attempts failed" in r.json()["detail"]
    assert len(fake_http.requests) == retries


def test_recovers_when_a_later_attempt_works(client, fake_http):
    """Server fails twice, then works: the task should succeed on attempt 3."""
    def flaky(request):
        if len(fake_http.requests) < 3:
            raise httpx.ConnectError("temporary failure")
        return httpx.Response(200, json={"ok": True})

    fake_http.handler = flaky
    r = client.post("/tasks/execute", json=task("api_call", retry_count=3, url="https://example.test/"))
    assert r.status_code == 200
    assert r.json()["result"]["attempt"] == 3
    assert r.json()["result"]["output"] == {"ok": True}


def test_retry_count_zero_is_rejected(client):
    r = client.post("/tasks/execute", json=task("email", retry_count=0))
    assert r.status_code == 422


@pytest.mark.parametrize("bad", [-1, 11])
def test_retry_count_out_of_range_is_rejected(client, bad):
    assert client.post("/tasks/execute", json=task("email", retry_count=bad)).status_code == 422


def test_negative_delay_is_rejected(client):
    r = client.post("/tasks/schedule", json={"task": task("email"), "delay_seconds": -5})
    assert r.status_code == 422
