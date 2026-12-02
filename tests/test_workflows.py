"""Chaining, batch, scheduling and webhook triggers."""
import asyncio
import time

import pytest

import main
from conftest import auth_headers, task


# ─── chaining ─────────────────────────────────────────────────────────────────

def test_chain_passes_output_to_next_task(client):
    """README example: uppercase -> reverse -> email."""
    r = client.post("/tasks/chain", json={"tasks": [
        task("data_transform", data="hello", operation="uppercase"),
        task("data_transform", operation="reverse"),
        task("email", to="team@test.com", subject="Result"),
    ]})
    body = r.json()
    assert body["total_tasks"] == 3
    assert body["completed_tasks"] == 3
    assert [s["step"] for s in body["chain_log"]] == [1, 2, 3]
    assert body["chain_log"][1]["output"]["output"] == "OLLEH"
    assert body["final_output"]["body"] == "OLLEH"


def test_chain_stops_at_first_failure(client):
    body = client.post("/tasks/chain", json={"tasks": [
        task("data_transform", data="ok"),
        task("unknown", retry_count=1),
        task("email"),
    ]}).json()
    assert body["completed_tasks"] == 1
    assert len(body["chain_log"]) == 2  # third task never ran
    assert body["chain_log"][1]["status"] == "failed"
    assert body["final_output"]["output"] == "OK"  # last successful output is kept


def test_empty_chain(client):
    body = client.post("/tasks/chain", json={"tasks": []}).json()
    assert body["total_tasks"] == 0
    assert body["final_output"] == {}


def test_chain_is_logged(client):
    body = client.post("/tasks/chain", json={"tasks": [task("email")]}).json()
    assert client.get(f"/tasks/logs/{body['chain_id']}").status_code == 200


def test_chain_math_keeps_each_steps_own_settings(client):
    body = client.post("/tasks/chain", json={"tasks": [
        task("math", operation="add", a=2, b=3),
        task("math", operation="multiply", b=10),
    ]}).json()
    assert body["final_output"]["result"] == 50


# ─── batch ────────────────────────────────────────────────────────────────────

def test_batch_runs_all_tasks_and_counts_results(client):
    body = client.post("/tasks/batch", json={"tasks": [
        task("math", operation="add", a=1, b=1),
        task("unknown", retry_count=1),
        task("email"),
    ]}).json()
    assert body["total_tasks"] == 3
    assert body["successful"] == 2
    assert body["failed"] == 1
    assert [r["index"] for r in body["results"]] == [0, 1, 2]  # order kept


def test_one_failure_does_not_stop_the_batch(client):
    body = client.post("/tasks/batch", json={"tasks": [
        task("unknown", retry_count=1), task("email"),
    ]}).json()
    assert body["results"][1]["status"] == "success"


def test_batch_runs_in_parallel(monkeypatch):
    """5 tasks that each take 0.2s should finish in well under 1s if they run together."""
    from fastapi.testclient import TestClient

    async def slow_task(t, input_data={}):
        await asyncio.sleep(0.2)
        return {"status": "done"}

    monkeypatch.setattr(main, "execute_task", slow_task)
    start = time.perf_counter()
    body = TestClient(main.app, headers=auth_headers("admin")).post(
        "/tasks/batch", json={"tasks": [task("email")] * 5}
    ).json()
    elapsed = time.perf_counter() - start
    assert body["successful"] == 5
    assert elapsed < 0.8, f"took {elapsed:.2f}s, looks like tasks ran one by one"


# ─── scheduling ───────────────────────────────────────────────────────────────

def test_schedule_returns_immediately_then_runs(client, sleeps):
    r = client.post("/tasks/schedule", json={"task": task("email", to="a@test.com"), "delay_seconds": 7})
    body = r.json()
    assert body["status"] == "scheduled"
    assert "7 seconds" in body["message"]
    assert 7 in sleeps  # it waited the requested delay
    log = client.get(f"/tasks/logs/{body['task_id']}").json()
    assert log["status"] == "success"
    assert log["delay_seconds"] == 7


def test_schedule_default_delay_is_5_seconds(client, sleeps):
    client.post("/tasks/schedule", json={"task": task("email")})
    assert sleeps[0] == 5


def test_scheduled_failure_is_logged(client):
    body = client.post("/tasks/schedule", json={"task": task("unknown", retry_count=1), "delay_seconds": 1}).json()
    log = client.get(f"/tasks/logs/{body['task_id']}").json()
    assert log["status"] == "failed"


# ─── webhook ──────────────────────────────────────────────────────────────────

def test_webhook_queues_and_runs_task(client):
    r = client.post("/webhook/trigger", json={
        "webhook_url": "https://example.test/hook",
        "task": task("data_transform", data="hi"),
    })
    body = r.json()
    assert body["status"] == "queued"
    log = client.get(f"/tasks/logs/{body['task_id']}").json()
    assert log["status"] == "success"
    assert log["result"]["output"] == "HI"
    assert log["error"] is None


def test_webhook_failure_is_logged(client):
    body = client.post("/webhook/trigger", json={
        "webhook_url": "https://example.test/hook",
        "task": task("unknown", retry_count=1),
    }).json()
    log = client.get(f"/tasks/logs/{body['task_id']}").json()
    assert log["status"] == "failed"
    assert log["result"] is None


def test_webhook_needs_url(client):
    assert client.post("/webhook/trigger", json={"task": task("email")}).status_code == 422


def test_chain_math_uses_previous_result_when_a_is_missing(client):
    body = client.post("/tasks/chain", json={"tasks": [
        task("math", operation="add", a=2, b=3),
        task("math", operation="subtract", b=1),
        task("math", operation="divide", b=2),
    ]}).json()
    assert body["final_output"]["result"] == 2


def test_chain_and_batch_have_overall_status(client):
    ok_chain = client.post("/tasks/chain", json={"tasks": [task("email")]}).json()
    bad_chain = client.post("/tasks/chain", json={"tasks": [task("unknown", retry_count=1)]}).json()
    ok_batch = client.post("/tasks/batch", json={"tasks": [task("email")]}).json()
    bad_batch = client.post("/tasks/batch", json={"tasks": [task("email"), task("unknown", retry_count=1)]}).json()
    assert ok_chain["status"] == "success" and bad_chain["status"] == "failed"
    assert ok_batch["status"] == "success" and bad_batch["status"] == "failed"
