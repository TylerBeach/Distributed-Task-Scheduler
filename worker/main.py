import asyncio
import math
import uuid
import httpx

SCHEDULER_URL = "http://localhost:8000"


def execute_task(task_type: str, payload: dict) -> dict:
    if task_type == "prime_check":
        n = int(payload.get("n", 2))
        if n < 2:
            is_prime = False
        else:
            is_prime = all(n % i != 0 for i in range(2, math.isqrt(n) + 1))
        return {"n": n, "is_prime": is_prime}

    if task_type == "sleep":
        # Simulated I/O delay handled in async wrapper
        return {"slept": payload.get("seconds", 0.1)}

    return {"echo": payload}


async def worker_loop(worker_id: str, client: httpx.AsyncClient, stats: dict):
    while True:
        try:
            resp = await client.post(
                f"{SCHEDULER_URL}/tasks/claim",
                json={"worker_id": worker_id, "lease_seconds": 15},
            )
            resp.raise_for_status()
            task = resp.json().get("task")

            if not task:
                await asyncio.sleep(0.2)
                continue

            task_id = task["id"]
            token = task["fencing_token"]

            if task["task_type"] == "sleep":
                await asyncio.sleep(float(task["payload"].get("seconds", 0.1)))

            result = execute_task(task["task_type"], task["payload"])

            done = await client.post(
                f"{SCHEDULER_URL}/tasks/{task_id}/complete",
                json={
                    "worker_id": worker_id,
                    "fencing_token": token,
                    "result": result,
                },
            )
            done.raise_for_status()

            stats[worker_id] += 1
            stats["executed_ids"].append(task_id)
            print(f"[{worker_id}] Completed {task_id} (token={token}) -> {result}")

        except asyncio.CancelledError:
            break
        except Exception as exc:
            print(f"[{worker_id}] Error: {exc}")
            await asyncio.sleep(0.5)


async def run_milestone1_verification():
    stats = {"worker-1": 0, "worker-2": 0, "worker-3": 0, "executed_ids": []}

    async with httpx.AsyncClient(timeout=10.0) as client:
        # 1. Submit 200 unique tasks concurrently
        print("Submitting 200 tasks...")
        submit_tasks = [
            client.post(
                f"{SCHEDULER_URL}/tasks",
                json={
                    "idempotency_key": f"m1-batch-{uuid.uuid4()}",
                    "task_type": "prime_check",
                    "payload": {"n": 999983 + i},
                    "priority": i % 3,
                },
            )
            for i in range(200)
        ]
        await asyncio.gather(*submit_tasks)
        print("200 tasks submitted. Starting 3 concurrent workers...")

        # 2. Run 3 workers concurrently until all 200 finish
        workers = [
            asyncio.create_task(worker_loop(f"worker-{w}", client, stats))
            for w in range(1, 4)
        ]

        while len(stats["executed_ids"]) < 200:
            await asyncio.sleep(0.2)

        for w in workers:
            w.cancel()
        await asyncio.gather(*workers, return_exceptions=True)

    unique_count = len(set(stats["executed_ids"]))
    total_count = len(stats["executed_ids"])
    print("\n--- Milestone 1 Verification Summary ---")
    print(f"Total executions:  {total_count}")
    print(f"Unique task IDs:   {unique_count}")
    print(
        f"Per-worker split:  w1={stats['worker-1']}, w2={stats['worker-2']}, w3={stats['worker-3']}"
    )
    assert total_count == 200 and unique_count == 200, (
        "Duplicate or missing execution detected!"
    )
    print("PASS: Zero duplicate executions across 3 concurrent workers.")


if __name__ == "__main__":
    asyncio.run(run_milestone1_verification())
