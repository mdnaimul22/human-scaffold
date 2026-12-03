# jobs.Unified Pipeline, Resource Allocation & Cancellation Lifecycle

> **Status:** Draft for Review & Approval  
> **Companion Catalog:** [`jobs-cancel-catalog.md`](./jobs-cancel-catalog.md)  
> **Companion Payload Contracts:** [`jobs-cancel-payload.mdx.md`](./jobs-cancel-payload.mdx.md)  
> **Backbone:** [`../redis/redis.mdx.md`](../redis/redis.mdx.md) | **Live UI Plane:** [`../sse/sse.mdx.md`](../sse/sse.mdx.md)

## ১. Single Pipeline Flow (`Pub/Sub & Queue -> Redis -> JobManager <-> SystemManager`)

```text
USER / DOMAIN / PUBSUB REQUEST
            |
            v
    JobManager.submit(...)
            |
            v
    [1] REDIS ATOMIC DEDUP (Single Source of Truth — NO local bypass)
        RedisManager.acquire_dedup("job:dedup:<hash>", job_id, ex=600)
            |
       +----+----+
       |         |
    DUPLICATE   NEW JOB
       |         |
       v         v
    Return    [2] ADMISSION & CAPACITY CHECK (JobControl: IP / User / Tier limits)
    owner        |
    record       v
              [3] ENQUEUE / REGISTER IN REDIS + TRACKED TASK REGISTRY
                  - Persist canonical state: RedisManager.set_val("job:state:<job_id>", ...)
                  - Register JobRecord in _jobs[job_id]
                  - Enqueue/track priority lane (premium > registered > guest)
                  - Track running asyncio.Task in _active_tasks[job_id]
                  - Emit SSE: SseManager.publish("jobs", "lifecycle", "queued", ...)
                 |
                 v
              [4] RESOURCE LEASING (JobWorker <-> SystemManager)
                  - Check pre-execution cancel flag (job:cancel:<job_id>)
                  - SystemManager.acquire_resource_permit(workload_type, job_id, user_tier)
                    (CPU / RAM / GPU / VRAM telemetry + slot & thread budget)
                  - Status = LEASING -> PROCESSING
                 |
                 v
              [5] EXECUTION (JobRunner — Cancellation-Aware)
                  - Pass `on_progress` + `cancel_event` (asyncio.Event) + `register_pid(pid, cmd)`
                  - Periodic progress updates:
                      * RedisManager.set_val("job:state:<job_id>", payload, ex=3600)
                      * SseManager.publish("jobs", "progress", "updated", scope=job_id, ...)
                 |
       +---------+-------------------+-------------------+
       |                             |                   |
   COMPLETED                     CANCELED             FAILED / TIMEOUT
       |                             |                   |
       v                             v                   v
   COMMITTING -> COMPLETE       ABORT & CLEANUP       FAIL & CLEANUP
   record_file + enricher       (see Cancel Flow)     clean partial dir
       |                             |                   |
       +--------------+--------------+-------------------+
                      |
                      v (GUARANTEED FINALLY)
              [6] ATOMIC RESOURCE & LOCK RELEASE
                  - SystemManager.release_permit(lease)    (IMMEDIATE slot return!)
                  - RedisManager.release_dedup("job:dedup:<hash>", job_id)
                  - Release IP / User active counters
                  - Remove from _active_tasks[job_id] & _active_pids[job_id]
                  - Persist final state to Redis + Journal
                  - Emit terminal event to SseManager ("jobs", "lifecycle", <status>)
```

---

## ২. User-Initiated Job Cancellation Flow (Single-Worker & Multi-Worker Safe)

```text
USER PRESSES CANCEL BUTTON IN UI
            |
            v
POST /api/v1/jobs/{job_id}/cancel   (or domain router -> JobManager.cancel_job)
            |
            v
JobManager.cancel_job(job_id, reason="user_requested", requester_id=...)
            |
            v
[A] GUARD CHECKS
    - Check job exists (local _jobs OR Redis "job:state:<job_id>")
      -> missing: raise NotFoundError("Job", job_id)
    - Check ownership (if requester_id given and job.user_id != requester_id)
      -> mismatch: raise ForbiddenError / AuthorizationError
    - Check terminal state (COMPLETE / FAILED / TIMEOUT / CANCELED / PURGED)
      -> already terminal: idempotent return (canceled=false, already_terminal=true)
            |
            v
[B] WRITE CANCEL FLAG & BROADCAST VIA REDIS (Cross-Worker Safe)
    - RedisManager.set_val("job:cancel:<job_id>", json_payload, ex=3600)
    - RedisManager.publish("jobs:cancel", json_payload)
            |
            v
[C] WORKER OWNING <job_id> RECEIVES CANCEL SIGNAL
    (either directly in-process OR via _cancel_listener subscribed to "jobs:cancel")
            |
            +----> 1. Set job.cancel_event.set()        (cooperative abort for async executors)
            +----> 2. Kill tracked child process tree   (kill_stale_tree_async(pid, cmd))
            +----> 3. Cancel asyncio.Task               (_active_tasks[job_id].cancel())
            |
            v
[D] JobRunner / JobWorker CATCHES asyncio.CancelledError
    - Mark job.status = JobStatus.CANCELED, job.message = "Canceled by user"
    - Delete partial artifacts dir: Settings.JOB_ARTIFACTS_DIR/<job_id>
    - Run FINALLY block:
        * SystemManager.release_permit(lease)           (CPU/GPU/RAM slot freed immediately!)
        * RedisManager.release_dedup("job:dedup:<hash>", job_id)
        * Release IP / User active counters
        * Save terminal state in Redis ("job:state:<job_id>") & Journal
        * Emit SSE: SseManager.publish("jobs", "lifecycle", "canceled", scope=job_id, ...)
            |
            v
FRONTEND RECEIVES SSE FRAME `event: lifecycle.canceled` -> UI UPDATES IMMEDIATELY
```
