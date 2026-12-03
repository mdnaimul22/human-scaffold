# Jobs Pipeline & Cancellation — Canonical Schemas & Payload Contracts

> **Status:** Draft for Review & Approval  
> **Companion Catalog:** [`jobs-cancel-catalog.md`](./jobs-cancel-catalog.md)  
> **Lifecycle Diagram:** [`jobs-pipeline.mdx.md`](./jobs-pipeline.mdx.md)  
> **Schema Standard:** Pydantic v2 (`ConfigDict(extra="forbid")`, strict types, fail-fast)

---

## ১. ক্যাননিকাল Redis কী ও চ্যানেল স্কিমা (Plane 1)

| Redis কী / চ্যানেল | টাইপ | TTL | দায়িত্ব |
| :--- | :--- | :--- | :--- |
| `job:dedup:<sha256>` | String (`job_id`) | `600s` | অ্যাটমিক ডিডুপ লক (`RedisManager.acquire_dedup` / `release_dedup`) |
| `job:state:<job_id>` | JSON (`JobProgress`) | `3600s` | যেকোনো ওয়ার্কার থেকে পড়ার মতো ক্যাননিকাল জব স্টেট |
| `job:cancel:<job_id>` | JSON (`JobCancelSignal`) | `3600s` | প্রি-স্টার্ট ও ক্রস-ওয়ার্কার ক্যান্সেল ফ্ল্যাগ |
| `jobs:cancel` | Pub/Sub Channel | — | ইনস্ট্যান্ট ক্রস-ওয়ার্কার ক্যান্সেল ব্রডকাস্ট |

*(প্রতিটি কী ও চ্যানেল `RedisManager`-এর `REDIS_KEY_PREFIX` দিয়ে অটো প্রজেক্ট-আইসোলেটেড থাকবে।)*

---

## ২. Pydantic v2 স্কিমা কন্ট্র্যাক্ট (`src/schema/jobs.py`)

### 2.1 Updated `JobStatus`

```python
class JobStatus(str, enum.Enum):
    RECEIVED = "received"
    VALIDATED = "validated"
    QUEUED = "queued"
    LEASING = "leasing"
    PROCESSING = "processing"
    DRAINING = "draining"
    COMMITTING = "committing"
    COMPLETE = "complete"
    CANCELED = "canceled"
    FAILED = "failed"
    TIMEOUT = "timeout"
    TOMBSTONE = "tombstone"
    PURGED = "purged"
```

### 2.2 `JobCancelSignal` (Internal Redis Pub/Sub Payload)

```python
class JobCancelSignal(BaseModel):
    job_id: str = Field(..., min_length=1, max_length=128)
    reason: str = Field(default="user_requested", min_length=1, max_length=256)
    requester_id: str | None = Field(default=None)
    requested_at: str = Field(..., min_length=1)

    model_config = ConfigDict(extra="forbid")
```

### 2.3 `JobCancelResult` (API / Manager Return Contract)

```python
class JobCancelResult(BaseModel):
    job_id: str
    status: JobStatus
    canceled: bool
    already_terminal: bool = False
    reason: str = ""

    model_config = ConfigDict(extra="forbid")
```

---

## ৩. Payload Simulation & Responses

### Case A — রানিং বা কিউড জব সফলভাবে ক্যান্সেল

**Call:**

```python
result = await get_job_manager().cancel_job(
    job_id="job_9a7c21",
    reason="user_requested",
    requester_id="usr_42",
)
```

**Output (`JobCancelResult` JSON):**

```json
{
  "job_id": "job_9a7c21",
  "status": "canceled",
  "canceled": true,
  "already_terminal": false,
  "reason": "user_requested"
}
```

**Emitted SSE Event (via `SseManager`, Plane 2):**

```json
{
  "id": "1796304200999-e5f6a7b8",
  "channel": "jobs",
  "source": "lifecycle",
  "event_type": "canceled",
  "entity_id": "job_9a7c21",
  "scope": "job_9a7c21",
  "ts": "2026-12-03T14:40:05+00:00",
  "meta": {
    "status": "canceled",
    "reason": "user_requested"
  }
}
```

### Case B — ইতিমধ্যে কমপ্লিটেড জবে ক্যান্সেল কল (Idempotent)

```json
{
  "job_id": "job_9a7c21",
  "status": "complete",
  "canceled": false,
  "already_terminal": true,
  "reason": "Job is already in terminal state 'complete'"
}
```

---

## ৪. Fail-Fast Error Matrix

| শর্ত | এক্সেপশন / HTTP স্ট্যাটাস |
| :--- | :--- |
| `job_id` খালি বা ইনভ্যালিড | `ValidationError` (`422`) |
| `job_id` লোকাল রেজিস্ট্রি বা Redis `job:state:<job_id>` কোথাও না থাকলে | `NotFoundError("Job", job_id)` (`404`) |
| `requester_id` দেওয়া আছে এবং `job.user_id` আছে কিন্তু মিলছে না | `AuthorizationError` (`403`) |
| Redis আনরিচেবল | `ExternalServiceError("Redis", ...)` (`503`) — কোনো সাইলেন্ট বাইপাস নেই |
