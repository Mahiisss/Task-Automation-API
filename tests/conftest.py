import asyncio
import types

import httpx
import pytest
from fastapi.testclient import TestClient

import main

_real_sleep = asyncio.sleep

WEBHOOK_SECRET = "test-webhook-secret"


def auth_headers(username):
    """Authorization header for one of the demo users, made without logging in."""
    token = main.create_token(username, main.users[username]["role"])
    return {"Authorization": f"Bearer {token}"}


@pytest.fixture(autouse=True)
def clean_state(monkeypatch):
    """Every test starts with empty logs, no failed logins and a known webhook secret."""
    main.task_logs.clear()
    main.failed_logins.clear()
    monkeypatch.setattr(main.settings, "webhook_secret", WEBHOOK_SECRET)
    yield
    main.task_logs.clear()
    main.failed_logins.clear()


@pytest.fixture
def sleeps(monkeypatch):
    """
    Replace asyncio.sleep inside main.py so retries and scheduled delays
    don't make the tests slow. Records every delay that was asked for.
    """
    calls = []

    async def fast_sleep(seconds):
        calls.append(seconds)
        await _real_sleep(0)

    fake_asyncio = types.SimpleNamespace(sleep=fast_sleep, gather=asyncio.gather)
    monkeypatch.setattr(main, "asyncio", fake_asyncio)
    return calls


@pytest.fixture
def client(sleeps):
    """A fully allowed caller: logged in as admin and holding the webhook secret."""
    return TestClient(main.app, headers={**auth_headers("admin"), "X-Webhook-Secret": WEBHOOK_SECRET})


@pytest.fixture
def anon(sleeps):
    """A caller with no token and no webhook secret."""
    return TestClient(main.app)


@pytest.fixture
def as_user(sleeps):
    """as_user("alice") gives a client logged in as that demo user."""
    def make(username):
        return TestClient(main.app, headers=auth_headers(username))
    return make


@pytest.fixture
def fake_http(monkeypatch):
    """
    Stop api_call tasks from using the real internet.
    Set fake_http.handler to decide what the "server" replies.
    Every request the app makes is saved in fake_http.requests.
    """
    state = types.SimpleNamespace(requests=[], handler=None)

    def default_handler(request):
        return httpx.Response(200, json={"id": 1, "title": "hello"})

    def transport_handler(request):
        state.requests.append(request)
        return (state.handler or default_handler)(request)

    real_client = httpx.AsyncClient

    def make_client(*args, **kwargs):
        kwargs["transport"] = httpx.MockTransport(transport_handler)
        return real_client(*args, **kwargs)

    monkeypatch.setattr(main, "httpx", types.SimpleNamespace(AsyncClient=make_client))
    return state


def task(task_type, retry_count=3, **payload):
    """Small helper to build a task body."""
    return {"task_type": task_type, "payload": payload, "retry_count": retry_count}
