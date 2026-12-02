from fastapi import FastAPI, HTTPException, BackgroundTasks, Depends, Header
from fastapi.middleware.cors import CORSMiddleware
from fastapi.security import HTTPBearer, HTTPAuthorizationCredentials
from pydantic import BaseModel, Field
from typing import Any, Dict, List, Optional
import httpx
import asyncio
import hashlib
import hmac
import os
import secrets
import time
import uuid
from datetime import datetime, timedelta, timezone

import jwt

app = FastAPI(title="Task Automation API", version="2.1.0")

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["*"],
    allow_headers=["*"],
)

# ─── In-memory storage ────────────────────────────────────────────────────────
task_logs: Dict[str, Any] = {}


# ─── Security settings ────────────────────────────────────────────────────────

class Settings:
    # Without JWT_SECRET a random secret is made at startup, so tokens stop
    # working after a restart. Set it in any real deployment.
    jwt_secret: str = os.getenv("JWT_SECRET") or secrets.token_urlsafe(32)
    token_minutes: int = int(os.getenv("TOKEN_MINUTES", "60"))
    # Without WEBHOOK_SECRET the webhook endpoint is switched off.
    webhook_secret: Optional[str] = os.getenv("WEBHOOK_SECRET")
    max_failed_logins: int = 5
    lockout_seconds: int = 15 * 60


settings = Settings()

ROLES = ("admin", "operator", "auditor")
CAN_RUN_TASKS = ("admin", "operator")
CAN_SEE_ALL_LOGS = ("admin", "auditor")
PASSWORD_ITERATIONS = 100_000


def hash_password(password: str, salt: bytes) -> bytes:
    return hashlib.pbkdf2_hmac("sha256", password.encode(), salt, PASSWORD_ITERATIONS)


def make_user(password: str, role: str) -> Dict[str, Any]:
    salt = secrets.token_bytes(16)
    return {"role": role, "salt": salt, "password_hash": hash_password(password, salt)}


# Demo users (see README). Only the salted hash of each password is kept.
users: Dict[str, Dict[str, Any]] = {
    "admin": make_user("admin123", "admin"),
    "alice": make_user("alice123", "operator"),
    "bob": make_user("bob123", "operator"),
    "auditor": make_user("auditor123", "auditor"),
}

# Failed logins per username: {"count": n, "locked_until": monotonic time}
failed_logins: Dict[str, Dict[str, float]] = {}

# Used when the username doesn't exist, so a wrong username takes as long
# to reject as a wrong password (no way to find valid usernames by timing).
_DUMMY_SALT = secrets.token_bytes(16)
_DUMMY_HASH = hash_password("not-a-real-password", _DUMMY_SALT)


def _now() -> float:
    return time.monotonic()


def create_token(username: str, role: str, minutes: Optional[int] = None) -> str:
    issued = datetime.now(timezone.utc)
    lifetime = settings.token_minutes if minutes is None else minutes
    claims = {"sub": username, "role": role, "iat": issued, "exp": issued + timedelta(minutes=lifetime)}
    return jwt.encode(claims, settings.jwt_secret, algorithm="HS256")


def _unauthorized(detail: str) -> HTTPException:
    return HTTPException(status_code=401, detail=detail, headers={"WWW-Authenticate": "Bearer"})


bearer_scheme = HTTPBearer(auto_error=False)


def current_user(credentials: Optional[HTTPAuthorizationCredentials] = Depends(bearer_scheme)) -> Dict[str, str]:
    """Checks the Bearer token on every protected route."""
    if credentials is None:
        raise _unauthorized("Not authenticated")
    try:
        claims = jwt.decode(
            credentials.credentials,
            settings.jwt_secret,
            algorithms=["HS256"],  # fixed list: "none" and other algorithms are refused
            options={"require": ["exp", "sub", "role"]},
        )
    except jwt.ExpiredSignatureError:
        raise _unauthorized("Token expired")
    except jwt.InvalidTokenError:
        raise _unauthorized("Invalid token")

    user = users.get(claims["sub"])
    # the user must still exist and still have the role written in the token
    if user is None or user["role"] != claims["role"]:
        raise _unauthorized("Invalid token")
    return {"username": claims["sub"], "role": claims["role"]}


def require_role(*roles: str):
    def check(user: Dict[str, str] = Depends(current_user)) -> Dict[str, str]:
        if user["role"] not in roles:
            raise HTTPException(status_code=403, detail=f"Role '{user['role']}' is not allowed to do this")
        return user
    return check


def verify_webhook_secret(x_webhook_secret: Optional[str] = Header(None)) -> None:
    """Webhooks come from other systems, so they use a shared secret instead of a user login."""
    if not settings.webhook_secret:
        raise HTTPException(status_code=503, detail="Webhook trigger is disabled (WEBHOOK_SECRET is not set)")
    if not x_webhook_secret or not hmac.compare_digest(
        x_webhook_secret.encode(), settings.webhook_secret.encode()
    ):
        raise HTTPException(status_code=401, detail="Invalid webhook secret")


def can_see_log(user: Dict[str, str], log: Dict[str, Any]) -> bool:
    """Admins and auditors see every log; operators see only their own."""
    return user["role"] in CAN_SEE_ALL_LOGS or log.get("owner") == user["username"]


def visible_logs(user: Dict[str, str]) -> List[Dict[str, Any]]:
    return [log for log in task_logs.values() if can_see_log(user, log)]


# ─── Models ───────────────────────────────────────────────────────────────────

class Task(BaseModel):
    task_type: str
    payload: Dict[str, Any]
    retry_count: int = Field(3, ge=1, le=10)


class WebhookTrigger(BaseModel):
    webhook_url: str
    task: Task


class ChainedTask(BaseModel):
    """Task chaining — output of one task becomes input of the next."""
    tasks: List[Task]


class BatchRequest(BaseModel):
    """Batch execution — run multiple tasks at once."""
    tasks: List[Task]


class ScheduledTask(BaseModel):
    """Scheduled task — run after a delay."""
    task: Task
    delay_seconds: int = Field(5, ge=0)


class LoginRequest(BaseModel):
    username: str = Field(..., min_length=1, max_length=50)
    password: str = Field(..., min_length=1, max_length=128)


# ─── Task Executors ───────────────────────────────────────────────────────────

async def execute_task(task: Task, input_data: Dict[str, Any] = {}) -> Dict[str, Any]:
    """Execute a task based on its type. Accepts input_data for chaining."""
    task_type = task.task_type.lower()

    # the task's own payload wins over the previous step's output
    payload = {**input_data, **task.payload}

    # EMAIL TASK
    if task_type == "email":
        to = payload.get("to", "user@example.com")
        subject = payload.get("subject", "No Subject")
        body = payload.get("body", payload.get("output", ""))
        return {
            "status": "sent",
            "to": to,
            "subject": subject,
            "body": body,
            "message": f"Email sent to {to} with subject '{subject}'"
        }

    # DATA TRANSFORM TASK
    elif task_type == "data_transform":
        data = payload.get("data", payload.get("output", ""))
        operation = payload.get("operation", "uppercase")
        if operation == "uppercase":
            result = str(data).upper()
        elif operation == "lowercase":
            result = str(data).lower()
        elif operation == "reverse":
            result = str(data)[::-1]
        else:
            result = str(data)
        return {"status": "transformed", "input": data, "output": result}

    # API CALL TASK
    elif task_type == "api_call":
        url = payload.get("url", "https://jsonplaceholder.typicode.com/posts/1")
        method = payload.get("method", "GET").upper()
        try:
            async with httpx.AsyncClient(timeout=10.0) as client:
                if method == "GET":
                    response = await client.get(url)
                else:
                    response = await client.post(url, json=payload)
            return {
                "status": "success",
                "status_code": response.status_code,
                "output": response.json()
            }
        except Exception as e:
            raise Exception(f"API call failed: {str(e)}")

    # MATH TASK
    elif task_type == "math":
        operation = payload.get("operation", "add")
        a = float(payload.get("a", payload.get("output", 0)))
        b = float(payload.get("b", 0))
        if operation == "add":
            result = a + b
        elif operation == "subtract":
            result = a - b
        elif operation == "multiply":
            result = a * b
        elif operation == "divide":
            if b == 0:
                raise Exception("Division by zero!")
            result = a / b
        else:
            result = a + b
        return {"status": "calculated", "operation": operation, "a": a, "b": b, "result": result, "output": result}

    else:
        raise Exception(f"Unknown task type: {task_type}")


# ─── Retry Logic ──────────────────────────────────────────────────────────────

async def execute_with_retry(task: Task, input_data: Dict[str, Any] = {}) -> Dict[str, Any]:
    """Execute task with retry logic on failure."""
    last_error = None

    for attempt in range(1, task.retry_count + 1):
        try:
            result = await execute_task(task, input_data)
            result["attempt"] = attempt
            return result
        except Exception as e:
            last_error = str(e)
            print(f"Attempt {attempt} failed: {last_error}")
            if attempt < task.retry_count:
                await asyncio.sleep(1)

    raise Exception(f"All {task.retry_count} attempts failed. Last error: {last_error}")


# ─── Routes ───────────────────────────────────────────────────────────────────

@app.get("/")
def read_root():
    return {"message": "Task Automation API is running!", "version": "2.1.0"}


# ─── Auth routes ──────────────────────────────────────────────────────────────

@app.post("/auth/login")
def login(body: LoginRequest):
    """Log in with username and password; returns a Bearer token."""
    username = body.username.strip().lower()
    now = _now()

    record = failed_logins.get(username)
    if record and record["locked_until"] > now:
        retry_after = int(record["locked_until"] - now) + 1
        raise HTTPException(
            status_code=429,
            detail="Too many failed logins. Try again later.",
            headers={"Retry-After": str(retry_after)},
        )

    user = users.get(username)
    if user is None:
        hmac.compare_digest(hash_password(body.password, _DUMMY_SALT), _DUMMY_HASH)
        password_ok = False
    else:
        password_ok = hmac.compare_digest(hash_password(body.password, user["salt"]), user["password_hash"])

    if not password_ok:
        record = failed_logins.setdefault(username, {"count": 0, "locked_until": 0.0})
        record["count"] += 1
        if record["count"] >= settings.max_failed_logins:
            record["count"] = 0
            record["locked_until"] = now + settings.lockout_seconds
        # same message for a wrong username and a wrong password
        raise _unauthorized("Invalid username or password")

    failed_logins.pop(username, None)
    return {
        "access_token": create_token(username, user["role"]),
        "token_type": "bearer",
        "expires_in": settings.token_minutes * 60,
        "role": user["role"],
    }


@app.get("/auth/me")
def who_am_i(user: Dict[str, str] = Depends(current_user)):
    return user


# ─── Task routes ──────────────────────────────────────────────────────────────

@app.post("/tasks/execute")
async def execute_task_endpoint(task: Task, user: Dict[str, str] = Depends(require_role(*CAN_RUN_TASKS))):
    """Execute a single task immediately."""
    task_id = str(uuid.uuid4())
    started_at = datetime.now().isoformat()

    try:
        result = await execute_with_retry(task)
        log = {
            "task_id": task_id,
            "task_type": task.task_type,
            "owner": user["username"],
            "status": "success",
            "started_at": started_at,
            "completed_at": datetime.now().isoformat(),
            "result": result
        }
        task_logs[task_id] = log
        return log

    except Exception as e:
        log = {
            "task_id": task_id,
            "task_type": task.task_type,
            "owner": user["username"],
            "status": "failed",
            "started_at": started_at,
            "completed_at": datetime.now().isoformat(),
            "error": str(e)
        }
        task_logs[task_id] = log
        raise HTTPException(status_code=500, detail=str(e))


@app.post("/tasks/chain")
async def chain_tasks(chained: ChainedTask, user: Dict[str, str] = Depends(require_role(*CAN_RUN_TASKS))):
    """
    Task Chaining — output of one task becomes input of the next.
    """
    chain_id = str(uuid.uuid4())
    started_at = datetime.now().isoformat()
    chain_log = []
    current_input = {}
    last_result = {}

    for i, task in enumerate(chained.tasks):
        task_id = str(uuid.uuid4())
        try:
            result = await execute_with_retry(task, current_input)
            chain_log.append({
                "step": i + 1,
                "task_id": task_id,
                "task_type": task.task_type,
                "status": "success",
                "output": result
            })
            # pass only the output value, so the next task keeps its own settings
            last_result = result
            current_input = {"output": result["output"]} if "output" in result else {}

        except Exception as e:
            chain_log.append({
                "step": i + 1,
                "task_id": task_id,
                "task_type": task.task_type,
                "status": "failed",
                "error": str(e)
            })
            # Stop chain on failure
            break

    completed = len([t for t in chain_log if t["status"] == "success"])
    log = {
        "chain_id": chain_id,
        "task_type": "chain",
        "owner": user["username"],
        "status": "success" if completed == len(chained.tasks) else "failed",
        "total_tasks": len(chained.tasks),
        "completed_tasks": completed,
        "started_at": started_at,
        "completed_at": datetime.now().isoformat(),
        "chain_log": chain_log,
        "final_output": last_result
    }
    task_logs[chain_id] = log
    return log


@app.post("/tasks/batch")
async def batch_execute(batch: BatchRequest, user: Dict[str, str] = Depends(require_role(*CAN_RUN_TASKS))):
    """
    Batch Execution — run multiple tasks in parallel at once.
    """
    batch_id = str(uuid.uuid4())
    started_at = datetime.now().isoformat()

    # Run all tasks in parallel using asyncio.gather
    async def run_single(task: Task, index: int):
        task_id = str(uuid.uuid4())
        try:
            result = await execute_with_retry(task)
            return {
                "index": index,
                "task_id": task_id,
                "task_type": task.task_type,
                "status": "success",
                "result": result
            }
        except Exception as e:
            return {
                "index": index,
                "task_id": task_id,
                "task_type": task.task_type,
                "status": "failed",
                "error": str(e)
            }

    results = await asyncio.gather(*[run_single(task, i) for i, task in enumerate(batch.tasks)])

    failed_count = len([r for r in results if r["status"] == "failed"])
    log = {
        "batch_id": batch_id,
        "task_type": "batch",
        "owner": user["username"],
        "status": "success" if failed_count == 0 else "failed",
        "total_tasks": len(batch.tasks),
        "successful": len(results) - failed_count,
        "failed": failed_count,
        "started_at": started_at,
        "completed_at": datetime.now().isoformat(),
        "results": list(results)
    }
    task_logs[batch_id] = log
    return log


@app.post("/tasks/schedule")
async def schedule_task(
    scheduled: ScheduledTask,
    background_tasks: BackgroundTasks,
    user: Dict[str, str] = Depends(require_role(*CAN_RUN_TASKS)),
):
    """
    Scheduled Task — run a task after a delay (in seconds).
    """
    task_id = str(uuid.uuid4())

    async def delayed_run():
        await asyncio.sleep(scheduled.delay_seconds)
        try:
            result = await execute_with_retry(scheduled.task)
            task_logs[task_id] = {
                "task_id": task_id,
                "task_type": scheduled.task.task_type,
                "owner": user["username"],
                "status": "success",
                "delay_seconds": scheduled.delay_seconds,
                "completed_at": datetime.now().isoformat(),
                "result": result
            }
        except Exception as e:
            task_logs[task_id] = {
                "task_id": task_id,
                "task_type": scheduled.task.task_type,
                "owner": user["username"],
                "status": "failed",
                "delay_seconds": scheduled.delay_seconds,
                "completed_at": datetime.now().isoformat(),
                "error": str(e)
            }

    background_tasks.add_task(delayed_run)
    return {
        "task_id": task_id,
        "message": f"Task scheduled to run after {scheduled.delay_seconds} seconds!",
        "status": "scheduled"
    }


@app.post("/webhook/trigger", dependencies=[Depends(verify_webhook_secret)])
async def webhook_trigger(trigger: WebhookTrigger, background_tasks: BackgroundTasks):
    """Trigger a task via webhook — executes in background. Needs the X-Webhook-Secret header."""
    task_id = str(uuid.uuid4())

    async def run_and_callback():
        try:
            result = await execute_with_retry(trigger.task)
            status = "success"
            error = None
        except Exception as e:
            result = None
            status = "failed"
            error = str(e)

        task_logs[task_id] = {
            "task_id": task_id,
            "task_type": trigger.task.task_type,
            "owner": "webhook",
            "status": status,
            "result": result,
            "error": error
        }

    background_tasks.add_task(run_and_callback)
    return {
        "task_id": task_id,
        "message": "Task triggered! Running in background.",
        "status": "queued"
    }


@app.get("/tasks/logs")
def get_all_logs(user: Dict[str, str] = Depends(current_user)):
    """Get execution logs (operators get only their own)."""
    logs = visible_logs(user)
    return {
        "total_tasks": len(logs),
        "logs": logs
    }


@app.get("/tasks/logs/{task_id}")
def get_task_log(task_id: str, user: Dict[str, str] = Depends(current_user)):
    """Get execution log for a specific task."""
    log = task_logs.get(task_id)
    # someone else's log answers 404, not 403, so its id isn't confirmed to exist
    if log is None or not can_see_log(user, log):
        raise HTTPException(status_code=404, detail="Task not found")
    return log


@app.get("/tasks/stats")
def get_stats(user: Dict[str, str] = Depends(current_user)):
    """
    Monitor automation pipeline health.
    Shows success/failure counts and success rate.
    Useful for QA and reliability monitoring.
    Operators get stats for their own tasks only.
    """
    logs = visible_logs(user)
    total = len(logs)

    if total == 0:
        return {
            "total_tasks": 0,
            "successful": 0,
            "failed": 0,
            "success_rate": "0%",
            "task_type_breakdown": {}
        }

    successful = len([l for l in logs if l.get("status") == "success"])
    failed = len([l for l in logs if l.get("status") == "failed"])
    success_rate = round((successful / total) * 100, 2)

    # Break down by task type
    breakdown = {}
    for log in logs:
        task_type = log.get("task_type", "unknown")
        if task_type not in breakdown:
            breakdown[task_type] = {"total": 0, "successful": 0, "failed": 0}
        breakdown[task_type]["total"] += 1
        if log.get("status") == "success":
            breakdown[task_type]["successful"] += 1
        else:
            breakdown[task_type]["failed"] += 1

    return {
        "total_tasks": total,
        "successful": successful,
        "failed": failed,
        "success_rate": f"{success_rate}%",
        "task_type_breakdown": breakdown
    }


@app.delete("/tasks/logs", dependencies=[Depends(require_role("admin"))])
def clear_logs():
    """Clear all execution logs — useful for testing and QA."""
    task_logs.clear()
    return {"message": "All logs cleared successfully!"}