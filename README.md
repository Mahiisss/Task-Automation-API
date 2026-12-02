# Task Automation API Service 🤖

![Tests](https://github.com/Mahiisss/Task-Automation-API/actions/workflows/tests.yml/badge.svg)

A Python-based REST API service for automated task execution with webhook triggers, task chaining, batch execution, scheduling, retry mechanisms, monitoring, and structured error handling — secured with JWT login, role-based access and per-user data isolation.

Built with **FastAPI**, this service demonstrates real-world automation concepts — event-driven workflows, parallel execution, and reliability monitoring.

---

## 🧠 Overview

This service accepts tasks via REST API or webhook triggers, executes them automatically, and returns structured execution logs. It supports multiple task types with modular, reusable logic and advanced features like task chaining, parallel batch execution, and pipeline health monitoring.

---

## 🔁 Workflow Lifecycle

```
Client / Webhook
      ↓
FastAPI Backend
      ↓
Task Router (identifies task type)
      ↓
Task Executor (modular per type)
      ↓
Retry Logic (configurable attempts)
      ↓
Execution Logger (logs result)
      ↓
Response returned
```

---

## ⚙️ Core Features

### 🔹 Modular Task Execution
Each task type has its own execution logic:

| Task Type | What it does |
|-----------|-------------|
| `data_transform` | Transforms text (uppercase, lowercase, reverse) |
| `math` | Performs arithmetic (add, subtract, multiply, divide) |
| `api_call` | Calls external REST APIs |
| `email` | Simulates sending emails |

---

### 🔹 Task Chaining 🔗
Output of one task automatically becomes input of the next task.

```
Task 1 (data_transform: uppercase)
      ↓ output flows automatically
Task 2 (data_transform: reverse)
      ↓ output flows automatically
Task 3 (email: sends final result)
```

---

### 🔹 Batch Execution ⚡
Run multiple independent tasks in parallel using `asyncio.gather`.

```
Task A ─┐
Task B ─┼─→ All run in parallel → Results returned together
Task C ─┘
```

---

### 🔹 Task Scheduling ⏰
Schedule a task to run after a configurable delay (in seconds). Executes in background.

```
Request received → "Task scheduled for 5 seconds"
      ↓ (5 seconds later, runs in background)
Task executes automatically
      ↓
Result logged
```

---

### 🔹 Webhook Trigger ⚡
Tasks can be triggered via webhook — enabling fully **event-driven automation**.
The caller must send the shared secret in the `X-Webhook-Secret` header (see [Authentication](#-authentication--roles)).

```
External system sends HTTP request to webhook URL
        ↓
API receives trigger
        ↓
Task executes in background
        ↓
Result logged automatically
```

---

### 🔹 Retry Mechanism 🔄
Every task supports configurable retry logic — handles temporary failures gracefully.

- Failed tasks are retried automatically
- Default: 3 retry attempts
- 1 second delay between retries
- Attempt number tracked in logs

---

### 🔹 Structured Error Handling
- Try-catch on every task execution
- Failed tasks return detailed error messages
- System never crashes on single task failure
- All errors captured in execution logs with timestamps

---

### 🔹 Monitoring & Stats 📊
Real-time pipeline health monitoring via `/tasks/stats`:

- Total tasks executed
- Successful vs failed count
- Success rate percentage
- Breakdown by task type

---

### 🔹 Execution Logging
- Every task gets a unique `task_id` (UUID)
- Timestamps for `started_at` and `completed_at`
- Success/failure status per task
- Full output stored per task
- Logs accessible via API at any time

---

## 🔐 Authentication & Roles

Every route except the health check needs a login token.

1. `POST /auth/login` with a username and password returns a signed **JWT** (HS256, 60-minute expiry).
2. Send it on every request: `Authorization: Bearer <token>`.

| Role | Run tasks (execute, chain, batch, schedule) | Read logs and stats | Clear logs |
|------|:---:|:---:|:---:|
| `admin` | ✅ | All users | ✅ |
| `operator` | ✅ | **Own tasks only** | ❌ |
| `auditor` | ❌ | All users (read-only) | ❌ |

**Demo users** (for local testing only):

| Username | Password | Role |
|----------|----------|------|
| `admin` | `admin123` | admin |
| `alice` | `alice123` | operator |
| `bob` | `bob123` | operator |
| `auditor` | `auditor123` | auditor |

**How it is protected**

| Risk | Protection |
|------|-----------|
| Password theft from memory | Passwords are kept only as salted PBKDF2-SHA256 hashes, never returned by the API |
| Password guessing | 5 failed logins lock that username for 15 minutes (`429` with `Retry-After`) |
| Finding valid usernames | Wrong username and wrong password give the same `401` message and take the same time |
| Forged or edited tokens | Signature checked on every request; only HS256 is accepted (`alg: none` is refused) |
| Old tokens | Tokens expire; a token is refused if its user no longer exists or no longer has that role |
| Reading other people's data | Operators only see their own logs and stats; another user's log answers `404`, so its id isn't even confirmed |
| Fake webhook calls | `/webhook/trigger` needs the shared `X-Webhook-Secret` (compared in constant time); without `WEBHOOK_SECRET` set it is switched off |

---

## 🔗 API Endpoints

| Method | Endpoint | Description | Who can use it |
|--------|----------|-------------|----------------|
| GET | `/` | Health check | Public |
| POST | `/auth/login` | Log in, get a Bearer token | Public (lockout after 5 failures) |
| GET | `/auth/me` | Who the token belongs to | Any logged-in user |
| POST | `/tasks/execute` | Execute a single task immediately | admin, operator |
| POST | `/tasks/chain` | Chain tasks — output flows to next task | admin, operator |
| POST | `/tasks/batch` | Run multiple tasks in parallel | admin, operator |
| POST | `/tasks/schedule` | Schedule a task after X seconds | admin, operator |
| POST | `/webhook/trigger` | Trigger task via webhook (background) | Callers with `X-Webhook-Secret` |
| GET | `/tasks/logs` | Get execution logs | All roles (operators: own only) |
| GET | `/tasks/logs/{task_id}` | Get specific task log | All roles (operators: own only) |
| GET | `/tasks/stats` | Get pipeline health stats | All roles (operators: own only) |
| DELETE | `/tasks/logs` | Clear all logs (for QA/testing) | admin |

---

## 🚀 Running the Project

```bash
# Clone the repo
git clone https://github.com/Mahiisss/Task-Automation-API
cd Task-Automation-API

# Create virtual environment
python -m venv venv
venv\Scripts\activate        # Windows
source venv/bin/activate     # Mac/Linux

# Install dependencies
pip install -r requirements.txt

# Optional settings (PowerShell: $env:JWT_SECRET="..."; Mac/Linux: export JWT_SECRET=...)
#   JWT_SECRET      signs login tokens; if not set, a random one is made at startup
#   WEBHOOK_SECRET  turns on /webhook/trigger; callers send it as X-Webhook-Secret
#   TOKEN_MINUTES   token lifetime (default 60)

# Run the server
uvicorn main:app --reload --port 8001
```

In the API docs, log in with `POST /auth/login`, then click **Authorize** and paste the `access_token`.

Server runs at: `http://localhost:8001`
API docs at: `http://localhost:8001/docs`

---

## ✅ Testing

The project has **127 automated tests** with **100% code coverage**, written with pytest.
GitHub Actions runs them on every push (Python 3.10 and 3.12).

```bash
pip install -r requirements-dev.txt
pytest                                        # run all tests
pytest --cov=main --cov-report=term-missing   # with coverage report
```

| Area | What the tests check |
|------|----------------------|
| Task types | Every operation of `data_transform`, `math`, `email` and `api_call`, plus divide by zero, bad input and unknown types |
| API calls | GET and POST, network errors and non-JSON replies, using a mocked HTTP server (no real internet calls) |
| Retry logic | Number of attempts, 1-second wait between attempts, recovery when a later attempt succeeds, input validation |
| Workflows | Chaining (output passed between steps, stops on failure), parallel batch execution, scheduling, webhook triggers |
| Logs and stats | Logging of every task, chain and batch; success rate and per-type breakdown |
| Login | Each demo user logs in; wrong password and unknown user give the same answer; missing and oversized fields; passwords stored only as salted hashes |
| Lockout | Locks after 5 failures (not 4), unlocks after 15 minutes, resets after a good login, one user's lock doesn't affect others |
| Tokens | Every protected route refuses no token; malformed headers, expired tokens, wrong signing secret, `alg: none`, a role edited inside a real token, missing claims, deleted users and changed roles are all refused |
| Roles | Full permission matrix for admin, operator and auditor; a refused action changes nothing |
| Data isolation | Operators can't read each other's logs (404), log lists and stats are filtered per user, every log records who ran it |
| Webhook security | Missing, empty and wrong secrets refused; a user token is not enough; webhook switched off when no secret is set |

The security tests were checked by breaking the code on purpose (removing the role check, the lockout, the ownership filter, the webhook secret check, allowing `alg: none`): each change made tests fail.

**Bugs found by the tests and fixed:**
- Chaining: a step's output overwrote the next task's own settings (add 2+3, then multiply by 10, returned 5 instead of 50)
- `/tasks/stats` counted successful chains and batches as neither success nor failure
- `retry_count: 0` was accepted, so the task never ran

---

## 🧪 Example Requests

### Log In
```json
POST /auth/login
{"username": "alice", "password": "alice123"}
```
**Response:**
```json
{
  "access_token": "eyJhbGciOiJIUzI1NiIs...",
  "token_type": "bearer",
  "expires_in": 3600,
  "role": "operator"
}
```
All the requests below need the header `Authorization: Bearer <access_token>`.

---

### Single Task
```json
POST /tasks/execute
{
  "task_type": "data_transform",
  "payload": {
    "data": "hello world",
    "operation": "uppercase"
  },
  "retry_count": 3
}
```
**Response:**
```json
{
  "task_id": "3ae0e682-acf0-45f2-b95b-78724b7d01f5",
  "task_type": "data_transform",
  "owner": "alice",
  "status": "success",
  "started_at": "2026-04-03T12:56:55.028521",
  "completed_at": "2026-04-03T12:56:55.029522",
  "result": {
    "status": "transformed",
    "input": "hello world",
    "output": "HELLO WORLD",
    "attempt": 1
  }
}
```

---

### Task Chaining
```json
POST /tasks/chain
{
  "tasks": [
    {
      "task_type": "data_transform",
      "payload": {"data": "hello world", "operation": "uppercase"},
      "retry_count": 3
    },
    {
      "task_type": "data_transform",
      "payload": {"operation": "reverse"},
      "retry_count": 3
    },
    {
      "task_type": "email",
      "payload": {"to": "admin@example.com", "subject": "Task Complete"},
      "retry_count": 3
    }
  ]
}
```
**Response:**
```json
{
  "chain_id": "abc123",
  "total_tasks": 3,
  "completed_tasks": 3,
  "chain_log": [
    {"step": 1, "status": "success", "output": {"output": "HELLO WORLD"}},
    {"step": 2, "status": "success", "output": {"output": "DLROW OLLEH"}},
    {"step": 3, "status": "success", "output": {"status": "sent"}}
  ],
  "final_output": {"status": "sent", "body": "DLROW OLLEH"}
}
```

---

### Batch Execution
```json
POST /tasks/batch
{
  "tasks": [
    {"task_type": "math", "payload": {"operation": "multiply", "a": 10, "b": 5}, "retry_count": 3},
    {"task_type": "data_transform", "payload": {"data": "test", "operation": "uppercase"}, "retry_count": 3},
    {"task_type": "math", "payload": {"operation": "add", "a": 100, "b": 50}, "retry_count": 3}
  ]
}
```
**Response:**
```json
{
  "batch_id": "xyz789",
  "total_tasks": 3,
  "successful": 3,
  "failed": 0,
  "results": [
    {"index": 0, "status": "success", "result": {"result": 50}},
    {"index": 1, "status": "success", "result": {"output": "TEST"}},
    {"index": 2, "status": "success", "result": {"result": 150}}
  ]
}
```

---

### Scheduled Task
```json
POST /tasks/schedule
{
  "task": {
    "task_type": "data_transform",
    "payload": {"data": "scheduled task", "operation": "uppercase"},
    "retry_count": 3
  },
  "delay_seconds": 5
}
```
**Response:**
```json
{
  "task_id": "def456",
  "message": "Task scheduled to run after 5 seconds!",
  "status": "scheduled"
}
```

---

### Pipeline Stats
```
GET /tasks/stats
```
**Response:**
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

---

## 🏗️ System Architecture

```
Client / Webhook
      ↓
FastAPI REST API
      ↓
┌─────────────────────────────────────┐
│  Auth: JWT + role check             │
│  (webhook: shared secret)           │
└─────────────────────────────────────┘
      ↓
┌─────────────────────────────────────┐
│         Task Router                 │
│  (identifies task type from request)│
└─────────────────────────────────────┘
      ↓
┌─────────────────────────────────────┐
│      Modular Task Executors         │
│  email | transform | math | api     │
└─────────────────────────────────────┘
      ↓
┌─────────────────────────────────────┐
│         Retry Logic                 │
│  (3 attempts, 1s delay between)     │
└─────────────────────────────────────┘
      ↓
┌─────────────────────────────────────┐
│       Execution Logger              │
│ (task_id, owner, timestamps, status)│
└─────────────────────────────────────┘
      ↓
Response / Webhook callback
```

---

## 🧠 What This Project Demonstrates

- Python-based REST API development (FastAPI)
- JWT authentication, role-based access control and per-user data isolation
- Security testing: forged/expired/tampered tokens, permission matrix, brute-force lockout
- Event-driven automation with webhook triggers
- Task chaining — data flows between tasks automatically
- Parallel batch execution using asyncio
- Task scheduling with configurable delays
- Structured error handling and retry mechanisms
- Modular, reusable automation logic
- Execution logging and monitoring
- Background task processing
- Pipeline health stats and QA tooling
- Automated testing with pytest (100% coverage) and CI on every push

---

## 🔮 Future Improvements

- Persistent storage (MongoDB/PostgreSQL) for logs
- Task priority queue
- Users stored in a database instead of demo users in code
- Real-time monitoring dashboard
- Cron-based scheduling
- Integration with visual workflow builders

---

## 🏗️ Tech Stack

| Layer | Technology |
|-------|-----------|
| Backend Framework | Python, FastAPI |
| Data Validation | Pydantic |
| Auth | PyJWT (HS256), PBKDF2-SHA256 password hashing |
| HTTP Client | httpx |
| Async Engine | asyncio |
| Server | Uvicorn |
| Testing | pytest, pytest-cov, GitHub Actions |