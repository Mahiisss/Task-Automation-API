# Task Automation API

![Tests](https://github.com/Mahiisss/Task-Automation-API/actions/workflows/tests.yml/badge.svg)

A FastAPI service that runs small automated tasks. You can run one task, chain several so each step gets the previous step's output, run a batch in parallel, schedule a task for later, or trigger one from a webhook. Failed tasks are retried, every run is logged, and `/tasks/stats` shows how many runs passed or failed.

Users log in with a JWT and have one of three roles. Operators can only see their own tasks.

## Task types

| Type | What it does |
|------|--------------|
| `data_transform` | Text to uppercase, lowercase or reversed |
| `math` | Add, subtract, multiply or divide two numbers |
| `api_call` | GET or POST to a URL and return the JSON reply |
| `email` | Pretends to send an email (nothing is really sent) |

## How a request is handled

```
Request (or webhook)
   |
Auth check: JWT and role (webhook: shared secret)
   |
Pick the executor for the task type
   |
Run it, retrying on failure (3 attempts by default, 1 s apart)
   |
Save a log entry: task_id, owner, timestamps, status, result or error
   |
Return the result
```

- **Chain** (`/tasks/chain`): steps run in order. A step's `output` is passed to the next step, but the next step's own payload wins if both set the same field. The chain stops at the first failed step.
- **Batch** (`/tasks/batch`): all tasks run at the same time with `asyncio.gather`. One failure doesn't stop the others.
- **Schedule** (`/tasks/schedule`): the request returns straight away and the task runs after `delay_seconds` (default 5).
- **Webhook** (`/webhook/trigger`): another system starts a task, which runs in the background. The caller has to send the shared secret in `X-Webhook-Secret`.
- **Retries:** `retry_count` is the total number of attempts (1 to 10, default 3), with a 1 second wait between them. The log records which attempt worked.
- **Errors:** a failed task is logged with its error message. In a chain or batch, it doesn't crash the rest of the request.

## Login and roles

Every route except `GET /` and `POST /auth/login` needs a token. Get one from `POST /auth/login`, then send it as `Authorization: Bearer <token>`. Tokens are signed with HS256 and last 60 minutes.

| Role | Run tasks | Read logs and stats | Clear logs |
|------|:---:|:---:|:---:|
| `admin` | Yes | All users | Yes |
| `operator` | Yes | Own tasks only | No |
| `auditor` | No | All users | No |

Demo users (for trying it out locally):

| Username | Password | Role |
|----------|----------|------|
| `admin` | `admin123` | admin |
| `alice` | `alice123` | operator |
| `bob` | `bob123` | operator |
| `auditor` | `auditor123` | auditor |

Security details:

- Passwords are stored only as salted PBKDF2-SHA256 hashes and are never returned by the API.
- After 5 wrong passwords, that username is locked for 15 minutes (`429` with a `Retry-After` header).
- A wrong username and a wrong password get the same `401` message and take about the same time, so the API can't be used to find out which usernames exist.
- Only HS256 tokens are accepted, so unsigned `alg: none` tokens are refused. A token is also refused if its user no longer exists or no longer has the role written in the token.
- If an operator asks for another user's log, the answer is `404`, not `403`, so they can't even tell the id exists.
- The webhook secret is compared in constant time. If `WEBHOOK_SECRET` isn't set, the webhook endpoint is switched off (`503`).

## Endpoints

| Method | Endpoint | What it does | Who can use it |
|--------|----------|--------------|----------------|
| GET | `/` | Health check | Anyone |
| POST | `/auth/login` | Log in, get a token | Anyone (locked after 5 failures) |
| GET | `/auth/me` | Show who the token belongs to | Any logged-in user |
| POST | `/tasks/execute` | Run one task now | admin, operator |
| POST | `/tasks/chain` | Run tasks in order, passing output along | admin, operator |
| POST | `/tasks/batch` | Run tasks in parallel | admin, operator |
| POST | `/tasks/schedule` | Run a task after a delay | admin, operator |
| POST | `/webhook/trigger` | Start a task from another system | Callers with `X-Webhook-Secret` |
| GET | `/tasks/logs` | List logs | All roles (operators: own only) |
| GET | `/tasks/logs/{task_id}` | One log | All roles (operators: own only) |
| GET | `/tasks/stats` | Passed/failed counts and success rate | All roles (operators: own only) |
| DELETE | `/tasks/logs` | Delete all logs | admin |

## Running it

```bash
git clone https://github.com/Mahiisss/Task-Automation-API
cd Task-Automation-API

python -m venv venv
venv\Scripts\activate        # Windows
source venv/bin/activate     # Mac/Linux

pip install -r requirements.txt
uvicorn main:app --reload --port 8001
```

Open `http://localhost:8001/docs`. Log in with `POST /auth/login`, click **Authorize** and paste the `access_token`.

Optional environment variables:

| Variable | What it does |
|----------|--------------|
| `JWT_SECRET` | Key used to sign tokens. If it's not set, a random key is made at startup, so tokens stop working after a restart. |
| `WEBHOOK_SECRET` | Turns on `/webhook/trigger`. Callers send it in `X-Webhook-Secret`. |
| `TOKEN_MINUTES` | How long a token lasts (default 60). |

## Tests

127 pytest tests, 100% line coverage. GitHub Actions runs them on every push with Python 3.10 and 3.12.

```bash
pip install -r requirements-dev.txt
pytest
pytest --cov=main --cov-report=term-missing
```

| Area | What is tested |
|------|----------------|
| Task types | Every operation of each task type, divide by zero, bad input, unknown types |
| API calls | GET and POST, network errors, non-JSON replies. A mocked server is used, so no real internet calls |
| Retries | Number of attempts, the 1 second wait, recovering on a later attempt, `retry_count` limits |
| Workflows | Chaining, stopping a chain on failure, parallel batches, scheduling, webhooks |
| Logs and stats | Every task, chain and batch is logged; success rate and per-type counts |
| Login | Each demo user, wrong password vs unknown user, missing and too-long fields, hashed passwords |
| Lockout | Locks on the 5th failure (not the 4th), unlocks after 15 minutes, resets after a good login, one user's lock doesn't affect another |
| Tokens | No token, malformed headers, expired tokens, wrong signing key, `alg: none`, a role edited inside a real token, missing claims, deleted users, changed roles |
| Roles | What each role can and can't do; a refused request changes nothing |
| Data isolation | Operators can't read each other's logs, log lists and stats are filtered per user, every log records who ran it |
| Webhook | Missing, empty and wrong secrets; a user token alone isn't enough; endpoint is off without a secret |

To check that the security tests really catch problems, I broke the code on purpose in seven ways: removing the role check, the lockout, the ownership filter, the webhook secret check and the token's role re-check, allowing `alg: none`, and treating a missing token as admin. Every change made at least one test fail.

Bugs the tests found (all fixed):

- In a chain, a step's output overwrote the next task's own settings: add 2 + 3, then multiply by 10, returned 5 instead of 50.
- `/tasks/stats` counted successful chains and batches as neither passed nor failed.
- `retry_count: 0` was accepted, so the task never ran.

## Example requests

All requests except login need `Authorization: Bearer <access_token>`. The ids below are shortened.

Log in:

```
POST /auth/login
{"username": "alice", "password": "alice123"}
```
```json
{"access_token": "eyJhbGciOiJIUzI1NiIs...", "token_type": "bearer", "expires_in": 3600, "role": "operator"}
```

Run one task:

```
POST /tasks/execute
{"task_type": "data_transform", "payload": {"data": "hello world", "operation": "uppercase"}, "retry_count": 3}
```
```json
{
  "task_id": "3ae0e682-...",
  "task_type": "data_transform",
  "owner": "alice",
  "status": "success",
  "started_at": "2026-04-03T12:56:55.028521",
  "completed_at": "2026-04-03T12:56:55.029522",
  "result": {"status": "transformed", "input": "hello world", "output": "HELLO WORLD", "attempt": 1}
}
```

Chain (uppercase, then reverse, then email the result):

```
POST /tasks/chain
{"tasks": [
  {"task_type": "data_transform", "payload": {"data": "hello world", "operation": "uppercase"}},
  {"task_type": "data_transform", "payload": {"operation": "reverse"}},
  {"task_type": "email", "payload": {"to": "admin@example.com", "subject": "Task Complete"}}
]}
```
The response lists each step. Step 1 outputs `HELLO WORLD`, step 2 outputs `DLROW OLLEH`, and step 3 emails `DLROW OLLEH`.

Batch:

```
POST /tasks/batch
{"tasks": [
  {"task_type": "math", "payload": {"operation": "multiply", "a": 10, "b": 5}},
  {"task_type": "data_transform", "payload": {"data": "test", "operation": "uppercase"}}
]}
```
The response has `"successful": 2, "failed": 0`, plus each task's result (`50.0` and `TEST`).

Schedule:

```
POST /tasks/schedule
{"task": {"task_type": "email", "payload": {"to": "a@example.com"}}, "delay_seconds": 5}
```
```json
{"task_id": "def456-...", "message": "Task scheduled to run after 5 seconds!", "status": "scheduled"}
```

Webhook (from another system, with the secret instead of a login):

```
POST /webhook/trigger
X-Webhook-Secret: <your WEBHOOK_SECRET>
{"webhook_url": "https://example.com/hook", "task": {"task_type": "email", "payload": {}}}
```
```json
{"task_id": "9b1c...", "message": "Task triggered! Running in background.", "status": "queued"}
```

Stats:

```
GET /tasks/stats
```
```json
{
  "total_tasks": 10,
  "successful": 8,
  "failed": 2,
  "success_rate": "80.0%",
  "task_type_breakdown": {
    "data_transform": {"total": 4, "successful": 4, "failed": 0},
    "math": {"total": 3, "successful": 3, "failed": 0},
    "api_call": {"total": 3, "successful": 1, "failed": 2}
  }
}
```

## Limitations

- Logs, users and scheduled tasks are kept in memory, so a restart clears them and loses any scheduled task that hasn't run yet.
- The demo users are hard-coded.
- `webhook_url` is required in webhook requests, but the result isn't sent back to it yet.

## Next steps

- Store logs and users in PostgreSQL
- Send the result to `webhook_url` when a webhook task finishes
- Cron-style schedules and a priority queue

## Tech stack

Python, FastAPI, Pydantic, httpx, asyncio, Uvicorn, PyJWT. Tested with pytest, pytest-cov and GitHub Actions.
