"""Authentication, role-based access, per-user data and webhook security."""
import base64
import json

import jwt
import pytest

import main
from conftest import WEBHOOK_SECRET, auth_headers, task

DEMO_PASSWORDS = {"admin": "admin123", "alice": "alice123", "bob": "bob123", "auditor": "auditor123"}

# Every route that needs a logged-in user, with a valid body where one is needed,
# so a 401 can only come from the missing or bad token.
PROTECTED_ROUTES = [
    ("GET", "/auth/me", None),
    ("GET", "/tasks/logs", None),
    ("GET", "/tasks/logs/some-id", None),
    ("GET", "/tasks/stats", None),
    ("DELETE", "/tasks/logs", None),
    ("POST", "/tasks/execute", task("email")),
    ("POST", "/tasks/chain", {"tasks": [task("email")]}),
    ("POST", "/tasks/batch", {"tasks": [task("email")]}),
    ("POST", "/tasks/schedule", {"task": task("email"), "delay_seconds": 0}),
]


def login(client, username, password):
    return client.post("/auth/login", json={"username": username, "password": password})


def bearer(token):
    return {"Authorization": f"Bearer {token}"}


# ─── login ────────────────────────────────────────────────────────────────────

@pytest.mark.parametrize("username, role", [
    ("admin", "admin"), ("alice", "operator"), ("bob", "operator"), ("auditor", "auditor"),
])
def test_each_demo_user_can_log_in_and_use_the_token(anon, username, role):
    r = login(anon, username, DEMO_PASSWORDS[username])
    assert r.status_code == 200
    body = r.json()
    assert body["token_type"] == "bearer"
    assert body["role"] == role
    assert body["expires_in"] == main.settings.token_minutes * 60

    me = anon.get("/auth/me", headers=bearer(body["access_token"]))
    assert me.status_code == 200
    assert me.json() == {"username": username, "role": role}


def test_username_ignores_case_and_spaces(anon):
    assert login(anon, "  Alice ", "alice123").status_code == 200


def test_wrong_password_is_refused(anon):
    r = login(anon, "alice", "wrong-password")
    assert r.status_code == 401
    assert "access_token" not in r.json()


def test_wrong_username_and_wrong_password_look_the_same(anon):
    """Same status and message, so the API can't be used to find valid usernames."""
    unknown = login(anon, "mallory", "whatever")
    wrong_pw = login(anon, "alice", "whatever")
    assert unknown.status_code == wrong_pw.status_code == 401
    assert unknown.json() == wrong_pw.json() == {"detail": "Invalid username or password"}


@pytest.mark.parametrize("body", [
    {},
    {"username": "alice"},
    {"password": "alice123"},
    {"username": "", "password": "alice123"},
    {"username": "alice", "password": ""},
    {"username": "a" * 51, "password": "alice123"},
    {"username": "alice", "password": "p" * 129},
])
def test_login_rejects_missing_or_oversized_fields(anon, body):
    assert anon.post("/auth/login", json=body).status_code == 422


def test_passwords_are_stored_only_as_salted_hashes():
    alice = main.users["alice"]
    assert "password" not in alice
    assert b"alice123" not in alice["password_hash"]
    # same password, different salt -> different hash
    assert main.make_user("alice123", "operator")["password_hash"] != alice["password_hash"]


# ─── failed-login lockout ─────────────────────────────────────────────────────

@pytest.fixture
def clock(monkeypatch):
    """A clock the test moves by hand, for lockout timing."""
    state = {"now": 1000.0}
    monkeypatch.setattr(main, "_now", lambda: state["now"])
    return state


def fail_logins(client, username, times):
    for _ in range(times):
        assert login(client, username, "wrong").status_code == 401


def test_account_locks_after_5_failed_logins(anon, clock):
    fail_logins(anon, "alice", 5)
    r = login(anon, "alice", "alice123")  # even the right password is refused now
    assert r.status_code == 429
    assert int(r.headers["Retry-After"]) == main.settings.lockout_seconds + 1


def test_4_failed_logins_do_not_lock(anon, clock):
    fail_logins(anon, "alice", 4)
    assert login(anon, "alice", "alice123").status_code == 200


def test_lock_ends_after_15_minutes(anon, clock):
    fail_logins(anon, "alice", 5)
    clock["now"] += main.settings.lockout_seconds - 1
    assert login(anon, "alice", "alice123").status_code == 429
    clock["now"] += 2
    assert login(anon, "alice", "alice123").status_code == 200


def test_successful_login_resets_the_failure_count(anon, clock):
    fail_logins(anon, "alice", 4)
    assert login(anon, "alice", "alice123").status_code == 200
    fail_logins(anon, "alice", 4)
    assert login(anon, "alice", "alice123").status_code == 200


def test_locking_one_user_does_not_lock_others(anon, clock):
    fail_logins(anon, "alice", 5)
    assert login(anon, "bob", "bob123").status_code == 200


def test_unknown_usernames_are_locked_too(anon, clock):
    """Otherwise guessing usernames would be unlimited."""
    fail_logins(anon, "mallory", 5)
    assert login(anon, "mallory", "anything").status_code == 429


# ─── tokens ───────────────────────────────────────────────────────────────────

@pytest.mark.parametrize("method, path, body", PROTECTED_ROUTES)
def test_every_protected_route_needs_a_token(anon, method, path, body):
    r = anon.request(method, path, json=body)
    assert r.status_code == 401
    assert r.headers["WWW-Authenticate"] == "Bearer"


def test_health_check_is_public(anon):
    assert anon.get("/").status_code == 200


@pytest.mark.parametrize("header", [
    "Bearer not-a-jwt",
    "Bearer ",
    "Basic YWxpY2U6YWxpY2UxMjM=",
    "alice123",
])
def test_malformed_authorization_header_is_refused(anon, header):
    assert anon.get("/auth/me", headers={"Authorization": header}).status_code == 401


def test_expired_token_is_refused(anon):
    token = main.create_token("alice", "operator", minutes=-1)
    r = anon.get("/auth/me", headers=bearer(token))
    assert r.status_code == 401
    assert r.json()["detail"] == "Token expired"


def test_token_signed_with_another_secret_is_refused(anon):
    claims = jwt.decode(main.create_token("alice", "operator"), options={"verify_signature": False})
    forged = jwt.encode({**claims, "role": "admin", "sub": "admin"}, "attacker-secret-that-is-long-enough-32b", algorithm="HS256")
    assert anon.get("/auth/me", headers=bearer(forged)).status_code == 401


def test_unsigned_alg_none_token_is_refused(anon):
    claims = jwt.decode(main.create_token("admin", "admin"), options={"verify_signature": False})
    unsigned = jwt.encode(claims, None, algorithm="none")
    assert anon.get("/auth/me", headers=bearer(unsigned)).status_code == 401


def test_editing_the_role_inside_a_real_token_is_detected(anon):
    """Change alice's role to admin but keep the original signature."""
    header, payload, signature = main.create_token("alice", "operator").split(".")
    claims = json.loads(base64.urlsafe_b64decode(payload + "=" * (-len(payload) % 4)))
    claims["role"] = "admin"
    new_payload = base64.urlsafe_b64encode(json.dumps(claims).encode()).rstrip(b"=").decode()
    tampered = f"{header}.{new_payload}.{signature}"

    assert anon.get("/auth/me", headers=bearer(tampered)).status_code == 401
    assert anon.delete("/tasks/logs", headers=bearer(tampered)).status_code == 401


def test_token_without_required_claims_is_refused(anon):
    no_role = jwt.encode({"sub": "alice", "exp": 9999999999}, main.settings.jwt_secret, algorithm="HS256")
    assert anon.get("/auth/me", headers=bearer(no_role)).status_code == 401


def test_token_for_a_user_that_does_not_exist_is_refused(anon):
    token = main.create_token("mallory", "admin")  # correctly signed, but no such user
    assert anon.get("/auth/me", headers=bearer(token)).status_code == 401


def test_token_with_a_role_the_user_no_longer_has_is_refused(anon):
    """e.g. alice was an admin when the token was made, but is an operator now."""
    token = main.create_token("alice", "admin")
    assert anon.get("/auth/me", headers=bearer(token)).status_code == 401


# ─── roles ────────────────────────────────────────────────────────────────────

@pytest.mark.parametrize("role_user, method, path, body, expected", [
    # operators run tasks, but can't wipe the logs
    ("alice", "POST", "/tasks/execute", task("email"), 200),
    ("alice", "POST", "/tasks/chain", {"tasks": [task("email")]}, 200),
    ("alice", "POST", "/tasks/batch", {"tasks": [task("email")]}, 200),
    ("alice", "POST", "/tasks/schedule", {"task": task("email"), "delay_seconds": 0}, 200),
    ("alice", "DELETE", "/tasks/logs", None, 403),
    # auditors only read
    ("auditor", "GET", "/tasks/logs", None, 200),
    ("auditor", "GET", "/tasks/stats", None, 200),
    ("auditor", "POST", "/tasks/execute", task("email"), 403),
    ("auditor", "POST", "/tasks/chain", {"tasks": [task("email")]}, 403),
    ("auditor", "POST", "/tasks/batch", {"tasks": [task("email")]}, 403),
    ("auditor", "POST", "/tasks/schedule", {"task": task("email"), "delay_seconds": 0}, 403),
    ("auditor", "DELETE", "/tasks/logs", None, 403),
    # admins can do everything
    ("admin", "POST", "/tasks/execute", task("email"), 200),
    ("admin", "DELETE", "/tasks/logs", None, 200),
])
def test_permission_matrix(as_user, role_user, method, path, body, expected):
    assert as_user(role_user).request(method, path, json=body).status_code == expected


def test_refused_action_changes_nothing(as_user):
    as_user("alice").post("/tasks/execute", json=task("email"))
    assert as_user("auditor").post("/tasks/execute", json=task("email")).status_code == 403
    assert as_user("alice").delete("/tasks/logs").status_code == 403
    assert len(main.task_logs) == 1  # the auditor's task never ran, the log wasn't wiped


# ─── each operator sees only their own data ───────────────────────────────────

def test_operator_cannot_read_another_operators_log(as_user):
    bob_task = as_user("bob").post("/tasks/execute", json=task("email")).json()["task_id"]
    r = as_user("alice").get(f"/tasks/logs/{bob_task}")
    assert r.status_code == 404  # 404, not 403: alice can't even tell the id exists
    assert r.json() == as_user("alice").get("/tasks/logs/made-up-id").json()


def test_log_list_is_filtered_per_operator(as_user):
    as_user("alice").post("/tasks/execute", json=task("email"))
    as_user("bob").post("/tasks/execute", json=task("email"))
    as_user("bob").post("/tasks/chain", json={"tasks": [task("email")]})

    alice_logs = as_user("alice").get("/tasks/logs").json()
    assert alice_logs["total_tasks"] == 1
    assert {log["owner"] for log in alice_logs["logs"]} == {"alice"}

    assert as_user("bob").get("/tasks/logs").json()["total_tasks"] == 2
    assert as_user("admin").get("/tasks/logs").json()["total_tasks"] == 3
    assert as_user("auditor").get("/tasks/logs").json()["total_tasks"] == 3


def test_stats_are_per_operator(as_user):
    as_user("alice").post("/tasks/execute", json=task("email"))
    as_user("bob").post("/tasks/execute", json=task("unknown", retry_count=1))

    alice = as_user("alice").get("/tasks/stats").json()
    assert (alice["total_tasks"], alice["successful"], alice["failed"]) == (1, 1, 0)
    everyone = as_user("auditor").get("/tasks/stats").json()
    assert (everyone["total_tasks"], everyone["successful"], everyone["failed"]) == (2, 1, 1)


def test_every_kind_of_log_records_who_ran_it(as_user):
    alice = as_user("alice")
    ids = [
        alice.post("/tasks/execute", json=task("email")).json()["task_id"],
        alice.post("/tasks/chain", json={"tasks": [task("email")]}).json()["chain_id"],
        alice.post("/tasks/batch", json={"tasks": [task("email")]}).json()["batch_id"],
        alice.post("/tasks/schedule", json={"task": task("email"), "delay_seconds": 0}).json()["task_id"],
        alice.post("/tasks/schedule", json={"task": task("unknown", retry_count=1), "delay_seconds": 0}).json()["task_id"],
    ]
    alice.post("/tasks/execute", json=task("unknown", retry_count=1))  # failed run is logged too
    assert len(main.task_logs) == 6
    assert all(main.task_logs[i]["owner"] == "alice" for i in ids)
    assert all(log["owner"] == "alice" for log in main.task_logs.values())


# ─── webhook secret ───────────────────────────────────────────────────────────

WEBHOOK_BODY = {"webhook_url": "https://example.test/hook", "task": task("email")}


@pytest.mark.parametrize("headers", [
    {},
    {"X-Webhook-Secret": ""},
    {"X-Webhook-Secret": "wrong-secret"},
    {"X-Webhook-Secret": WEBHOOK_SECRET + "x"},
])
def test_webhook_needs_the_right_secret(anon, headers):
    r = anon.post("/webhook/trigger", json=WEBHOOK_BODY, headers=headers)
    assert r.status_code == 401
    assert main.task_logs == {}


def test_a_user_login_is_not_enough_for_the_webhook(anon):
    r = anon.post("/webhook/trigger", json=WEBHOOK_BODY, headers=auth_headers("admin"))
    assert r.status_code == 401


def test_webhook_is_off_when_no_secret_is_configured(anon, monkeypatch):
    monkeypatch.setattr(main.settings, "webhook_secret", None)
    r = anon.post("/webhook/trigger", json=WEBHOOK_BODY, headers={"X-Webhook-Secret": "anything"})
    assert r.status_code == 503


def test_webhook_tasks_belong_to_webhook_not_to_an_operator(anon, as_user):
    r = anon.post("/webhook/trigger", json=WEBHOOK_BODY, headers={"X-Webhook-Secret": WEBHOOK_SECRET})
    assert r.status_code == 200
    task_id = r.json()["task_id"]
    assert as_user("admin").get(f"/tasks/logs/{task_id}").json()["owner"] == "webhook"
    assert as_user("alice").get(f"/tasks/logs/{task_id}").status_code == 404
