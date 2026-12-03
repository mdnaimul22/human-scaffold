# Jobs Unified Pipeline & Cancellation Catalog (`src/apps/jobs/` SSOT)

> **Status:** Draft for Review & Approval (Implementation starts after catalog & payload contract approval)  
> **Scope:** Unified `Redis → JobManager ↔ SystemManager` Pipeline + User-Triggered `cancel_job`  
> **Lifecycle Diagram:** [`jobs-pipeline.mdx.md`](./jobs-pipeline.mdx.md)  
> **Companion Payload Spec:** [`jobs-cancel-payload.mdx.md`](./jobs-cancel-payload.mdx.md)

---

## ১. বর্তমান `src/apps/jobs/`-এ ধরা পড়া বাইপাস ও গ্যাপগুলো

| # | বর্তমান সমস্যা (অডিট ফলাফল) | প্রস্তাবিত সমাধান (Single Source of System Design) |
| :---: | :--- | :--- |
| ১ | **Redis Bypass & Split-Brain Dedup:** `submission.py`-এ আগে ইন-মেমোরি `dedup_index`, তারপর `if redis.is_available:` দিয়ে দুই রাস্তা ছিল। | Redis সর্বদা সক্রিয় — `RedisManager.acquire_dedup()` / `release_dedup()` একক সিঙ্গেল সোর্স অফ ট্রুথ। |
| ২ | **Dead Stream Lane Code:** `resolve_stream_lane(tier)` কেবল লগ প্রিন্ট করত, আসল কিউয়িং না করেই আনট্র্যাকড `asyncio.create_task(...)` ফায়ার করত। | প্রতিটি সাবমিটেড টাস্ক `_active_tasks[job_id]`-এ ট্র্যাকড হবে এবং স্টেট সর্বদা Redis (`job:state:{job_id}`) + জার্নালে সিঙ্ক থাকবে। (পরবর্তী ধাপে Redis Stream/Queue কনজিউমার সহজে প্লাগ করা যাবে।) |
| ৩ | **কোনো `cancel_job` নেই:** `JobStatus`-এ `CANCELED` নেই, রানিং `asyncio.Task` ট্র্যাক করা নেই, সাবপ্রসেস PID ট্র্যাক করা নেই, আর `JobRunner`-এ `asyncio.CancelledError` হ্যান্ডলার নেই। | `JobStatus.CANCELED`, `JobManager.cancel_job()`, Redis `jobs:cancel` ব্রডকাস্ট লিসেনার, `cancel_event`, সাবপ্রসেস PGID কিল (`kill_stale_tree_async`), এবং ইনস্ট্যান্ট `SystemManager` পারমিট রিলিজ। |
| ৪ | **Duplicate Hand-Rolled SSE in `LiveMonitor`:** `monitor.py`-এ `yield f"data: ...\n\n"` আর `job._event` বনাম `redis.subscribe` — দুটো আলাদা বাইপাস চ্যানেল। | জব লাইফসাইকেল ও প্রোগ্রেস ইভেন্টগুলো `SseManager`-এর `"jobs"` চ্যানেলে পাবলিশ হবে (`source="lifecycle"` ও `source="progress"`, `scope=job_id`) — ফ্রন্টএন্ডের সব লাইভ স্ট্রিম একক `SseManager` দিয়েই চলবে। |
| ৫ | **`runner.py`-এ পুরনো লিক:** লাইন ১১৮-এ `/api/v1/tools/...` এবং লাইন ১৫৩/১৬৩-এ `tmp/downloads/{job.job_id}` হার্ডকোড ছিল। | `endpoint=f"job:{job.service_type}"` এবং `f"{Settings.JOB_ARTIFACTS_DIR}/{job.job_id}"` ব্যবহার হবে। |

---

## ২. দুই প্লেনের পরিষ্কার সীমানা (Zero Overlap)

| প্লেন | অংশগ্রহণকারী মডিউল | দায়িত্ব |
| :--- | :--- | :--- |
| **Plane 1 — Execution & Resource Pipeline** | `src/apps/redis/` → `src/apps/jobs/` ↔ `src/apps/system/` | টাস্ক ডিডুপ, স্টেট ম্যানেজমেন্ট, কিউয়িং, CPU/RAM/GPU পারমিট বরাদ্দ, এক্সিকিউশন, এবং ক্রস-ওয়ার্কার ক্যান্সেলেশন + রিসোর্স রিলিজ। |
| **Plane 2 — Frontend Live Event Streaming** | `src/apps/sse/` (স্বতন্ত্র সাবজেক্ট, `RedisManager` Pub/Sub ব্যাকড) | যেকোনো `channel="..."` (`jobs`, `governance`, `system`, `<domain>`)-এর ইভেন্ট ফ্রন্টএন্ডে লাইভ `EventSourceResponse` হিসেবে স্ট্রিম করা। |

---

## ৩. `JobManager` ও সাব-মডিউলে নতুন/আপডেটেড API ক্যাটালগ

| # | মডিউল | মেথড / ফিল্ড | কাজ ও ইনভ্যারিয়েন্ট |
| :---: | :--- | :--- | :--- |
| ১ | `src/schema/jobs.py` | `JobStatus.CANCELED = "canceled"` | টার্মিনাল স্ট্যাটাস (`JobRecord.is_terminal`-এ অন্তর্ভুক্ত)। |
| ২ | `src/schema/jobs.py` | `JobCancelResult` (Pydantic v2) | ক্যান্সেল অপারেশনের টাইপড রেসপন্স (`job_id`, `status`, `canceled`, `already_terminal`, `reason`)। |
| ৩ | `src/apps/jobs/helpers/journal.py` | `JobRecord.cancel(reason)` + `JobRecord.cancel_event` | `asyncio.Event` ক্যান্সেল সিগন্যাল সেট করে, `status = JobStatus.CANCELED`, `completed_at = now` মার্ক করে, Redis স্টেট ও SSE ইভেন্ট ফায়ার করে। |
| ৪ | `src/apps/jobs/helpers/control.py` | `register_task` / `unregister_task` / `register_pid` / `unregister_pid` / `abort_local_job(job_id, reason)` | রানিং `asyncio.Task` ও চাইল্ড সাবপ্রসেস `(pid, cmd)` ট্র্যাক করে; `abort_local_job` একসাথে `cancel_event.set()` + `kill_stale_tree_async` + `task.cancel()` চালায়। |
| ৫ | `src/apps/jobs/helpers/runner.py` | `except asyncio.CancelledError:` + `cancel_event` / `register_pid` ইনজেকশন | এক্সিকিউটর `cancel_event` বা `register_pid` প্যারামিটার নিলে অটো ইনজেক্ট করে। `CancelledError` ধরলে `job.cancel(reason)`, পার্শিয়াল আর্টিফ্যাক্ট (`Settings.JOB_ARTIFACTS_DIR/{job_id}`) ডিলিট করে এবং `SystemManager` পারমিট রিলিজ নিশ্চিত করে। |
| ৬ | `src/apps/jobs/helpers/monitor.py` | `_cancel_listener()` ব্যাকগ্রাউন্ড টাস্ক | `JobManager.start()`-এ Redis `jobs:cancel` চ্যানেলে সাবস্ক্রাইব করে; অন্য কোনো ওয়ার্কার বা API রিকোয়েস্ট থেকে ক্যান্সেল এলে সাথে সাথেই লোকাল `abort_local_job()` ট্রিগার করে। |
| ৭ | `src/apps/jobs/manager.py` | `async def cancel_job(job_id, reason="user_requested", requester_id=None) -> JobCancelResult` | ওনারশিপ ও স্ট্যাটাস যাচাই করে Redis `job:cancel:{job_id}` সেট + `jobs:cancel` পাবলিশ করে এবং লোকালি থাকলে তাৎক্ষণিক অ্যাবর্ট করে। |
| ৮ | `src/apps/jobs/manager.py` | `_register_sse_sources()` | `JobManager.start()`-এ `get_sse_manager()`-এ `"jobs"` চ্যানেলে `lifecycle` ও `progress` সোর্স রেজিস্টার করে (ফ্রন্টএন্ড ডিসকভারির জন্য)। |

---

## ৪. ক্যান্সেলেশন ইনভ্যারিয়েন্ট (Zero Resource Leak Guarantee)

1. **Immediate Resource Release:** ক্যান্সেল হওয়ার সাথে সাথেই `JobWorker`-এর `finally` ব্লকে `control.release_resource_token(job.job_id)` চলে `SystemManager`-এর CPU/GPU/VRAM স্লট মুক্ত করবে।
2. **No Zombie Subprocess:** এক্সিকিউটর কোনো চাইল্ড প্রসেস (যেমন FFmpeg, whisper, git, scraper) চালু করলে `register_pid(pid, cmd)` দিয়ে রেজিস্টার করবে; ক্যান্সেলে `kill_stale_tree_async` দিয়ে পুরো প্রসেস গ্রুপ (`SIGTERM` → `SIGKILL`) বন্ধ হবে।
3. **No Orphan Dedup Lock:** ক্যান্সেলড জবের `job:dedup:{hash}` লক সাথে সাথে রিলিজ হবে যাতে ইউজার সাথে সাথেই একই জব পুনরায় সাবমিট করতে পারে।
4. **Idempotent Cancel:** ইতিমধ্যে `COMPLETE`, `FAILED`, `TIMEOUT`, বা `CANCELED` জবে আবার ক্যান্সেল কল করলে ক্র্যাশ বা স্টেট করাপশন হবে না — ক্লিন `JobCancelResult(canceled=False, already_terminal=True)` রিটার্ন করবে।
5. **Pre-Start Race Guard:** জব কিউতে থাকা অবস্থায় ক্যান্সেল হলে `JobWorker` `acquire_resource_permit`-এর আগেই `job:cancel:{job_id}` চেক করে কোনো রিসোর্স না নিয়েই `CANCELED` মার্ক করে বেরিয়ে যাবে।
