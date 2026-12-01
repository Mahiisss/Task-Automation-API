"""Logs, monitoring stats and clearing logs."""
import pytest

from conftest import task


def test_unknown_log_id_returns_404(client):
    assert client.get("/tasks/logs/does-not-exist").status_code == 404


def test_logs_list_counts_everything(client):
    client.post("/tasks/execute", json=task("email"))
    client.post("/tasks/execute", json=task("math", a=1, b=2))
    assert client.get("/tasks/logs").json()["total_tasks"] == 2


def test_clear_logs(client):
    client.post("/tasks/execute", json=task("email"))
    assert client.delete("/tasks/logs").status_code == 200
    assert client.get("/tasks/logs").json()["total_tasks"] == 0


def test_stats_when_empty(client):
    stats = client.get("/tasks/stats").json()
    assert stats == {
        "total_tasks": 0, "successful": 0, "failed": 0,
        "success_rate": "0%", "task_type_breakdown": {},
    }


def test_stats_for_single_tasks(client):
    client.post("/tasks/execute", json=task("email"))
    client.post("/tasks/execute", json=task("email"))
    client.post("/tasks/execute", json=task("math", a=1, b=1))
    client.post("/tasks/execute", json=task("unknown", retry_count=1))
    stats = client.get("/tasks/stats").json()
    assert stats["total_tasks"] == 4
    assert stats["successful"] == 3
    assert stats["failed"] == 1
    assert stats["success_rate"] == "75.0%"
    assert stats["task_type_breakdown"]["email"] == {"total": 2, "successful": 2, "failed": 0}
    assert stats["task_type_breakdown"]["unknown"]["failed"] == 1


def test_stats_count_successful_chain_and_batch(client):
    client.post("/tasks/chain", json={"tasks": [task("email")]})
    client.post("/tasks/batch", json={"tasks": [task("email")]})
    stats = client.get("/tasks/stats").json()
    assert stats["successful"] + stats["failed"] == stats["total_tasks"]
    assert stats["task_type_breakdown"]["chain"]["failed"] == 0
    assert stats["task_type_breakdown"]["batch"]["failed"] == 0


def test_stats_mixed_everything(client):
    client.post("/tasks/execute", json=task("email"))
    client.post("/tasks/chain", json={"tasks": [task("unknown", retry_count=1)]})
    client.post("/tasks/batch", json={"tasks": [task("email"), task("math", a=1)]})
    stats = client.get("/tasks/stats").json()
    assert stats["total_tasks"] == 3
    assert stats["successful"] == 2
    assert stats["failed"] == 1
    assert stats["success_rate"] == "66.67%"
    assert stats["task_type_breakdown"]["chain"] == {"total": 1, "successful": 0, "failed": 1}
