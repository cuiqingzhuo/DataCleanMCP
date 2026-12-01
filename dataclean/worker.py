import argparse
import asyncio
import contextlib
import logging
import os
import signal
import threading
from datetime import timedelta

from temporalio import activity, workflow
from temporalio.client import Client, WorkflowExecutionStatus
from temporalio.common import RetryPolicy, WorkflowIDReusePolicy
from temporalio.exceptions import ApplicationError, WorkflowAlreadyStartedError
from temporalio.service import RPCError, RPCStatusCode
from temporalio.worker import Worker

from . import db, jobs, telemetry
from .common import Problem, encode, now

log = logging.getLogger("dataclean.worker")
WORKFLOW_SECONDS = int(os.getenv("JOB_WORKFLOW_SECONDS", "7200"))
QUEUES = ("light", "heavy")


def queue_name(name):
    return f"dataclean-{name}"


async def connect():
    api_key = os.getenv("TEMPORAL_API_KEY")
    return await Client.connect(os.getenv("TEMPORAL_ADDRESS", "localhost:7233"),
                                namespace=os.getenv("TEMPORAL_NAMESPACE", "default"),
                                api_key=api_key, tls=os.getenv("TEMPORAL_TLS", "") == "true" or bool(api_key))


@activity.defn(name="dataclean.execute")
async def execute(tenant, job_id):
    interrupted = threading.Event()
    while True:
        task = asyncio.create_task(asyncio.to_thread(jobs.run, tenant, job_id, interrupted))
        try:
            while not task.done():
                activity.heartbeat(job_id)
                await asyncio.wait((task,), timeout=2)
            task.result()
            return
        except db.TenantBusy:
            activity.heartbeat(job_id)
            await asyncio.sleep(2)
        except jobs.RetryWork as exc:
            raise ApplicationError("Retryable activity failure", type="RetryWork") from exc
        except asyncio.CancelledError:
            interrupted.set()
            try:
                await asyncio.shield(task)
            except (asyncio.CancelledError, db.TenantBusy, jobs.RetryWork):
                pass
            raise


def mark_if_unfinished(tenant, job_id):
    with db.transaction(tenant, write=True) as tx:
        timestamp = now()
        tx.run("""
            UPDATE jobs SET status = 'cancelled', stage = 'finished', updated = ?
            WHERE id = ? AND tenant = ? AND status = 'cancel_requested'
        """, (timestamp, job_id, tenant))
        error = Problem("WORKFLOW_ENDED", "工作流已结束，作业未能完成。请使用任务 ID 查询日志。", 503, True)
        tx.run("""
            UPDATE jobs SET status = 'failed', stage = 'finished', updated = ?, error = ?
            WHERE id = ? AND tenant = ? AND status IN ('queued','running')
        """, (timestamp, encode(error.payload), job_id, tenant))


@activity.defn(name="dataclean.reconcile")
async def reconcile_activity(tenant, job_id):
    await asyncio.to_thread(mark_if_unfinished, tenant, job_id)


@workflow.defn(name="dataclean.job", sandboxed=False)
class JobWorkflow:
    @workflow.run
    async def run(self, tenant: str, job_id: str) -> None:
        try:
            await workflow.execute_activity("dataclean.execute", args=[tenant, job_id],
                                            heartbeat_timeout=timedelta(seconds=20),
                                            start_to_close_timeout=timedelta(seconds=WORKFLOW_SECONDS - 60),
                                            retry_policy=RetryPolicy(initial_interval=timedelta(seconds=5),
                                                                     maximum_attempts=jobs.MAX_ATTEMPTS + 2))
        finally:
            await workflow.execute_activity("dataclean.reconcile", args=[tenant, job_id],
                                            start_to_close_timeout=timedelta(seconds=30),
                                            retry_policy=RetryPolicy(maximum_attempts=3))


def candidates(mode, queue=None):
    with db.transaction(scheduler=True) as tx:
        if mode == "dispatch":
            query = """
                SELECT o.job_id, o.tenant, o.queue, j.status, j.trace_parent, j.trace_id FROM outbox o JOIN jobs j ON j.id = o.job_id
                WHERE o.delivered IS NULL ORDER BY o.created LIMIT 100
            """
            args = ()
        elif mode == "reconcile":
            query = """
                SELECT j.id job_id, j.tenant, j.status FROM jobs j JOIN outbox o ON j.id = o.job_id
                WHERE o.delivered IS NOT NULL AND j.status IN ('queued','running','cancel_requested')
                AND j.updated < ? ORDER BY j.updated LIMIT 100
            """
            args = (now() - 90,)
        else:
            query = """
                SELECT id job_id, tenant FROM jobs WHERE queue = ? AND (status = 'queued'
                OR (status IN ('running','cancel_requested') AND lease <= ?)) ORDER BY created LIMIT 50
            """
            args = (queue, now())
        return list(tx.run(query, args).fetchall())


def mark_dispatched(row):
    with db.transaction(scheduler=True, write=True) as tx:
        tx.run("UPDATE outbox SET delivered = ? WHERE job_id = ? AND delivered IS NULL", (now(), row["job_id"]))


async def dispatch(client, stop):
    cycles = 0
    while not stop.is_set():
        try:
            for row in await asyncio.to_thread(candidates, "dispatch"):
                if stop.is_set():
                    break
                if row["status"] != "cancelled":
                    try:
                        with telemetry.span("dispatch.workflow", {"traceparent": row["trace_parent"] or ""}, {"job.id": row["job_id"]}):
                            await client.start_workflow(JobWorkflow.run, args=[row["tenant"], row["job_id"]],
                                                        id=f"job-{row['job_id']}", task_queue=queue_name(row["queue"]),
                                                        id_reuse_policy=WorkflowIDReusePolicy.REJECT_DUPLICATE,
                                                        execution_timeout=timedelta(seconds=WORKFLOW_SECONDS),
                                                        rpc_timeout=timedelta(seconds=5))
                    except WorkflowAlreadyStartedError:
                        pass
                    except RPCError as exc:
                        log.warning("dispatch.retry type=%s", exc.status.name)
                        continue
                await asyncio.to_thread(mark_dispatched, row)
                log.info("dispatch.delivered %s", encode({"job_id": row["job_id"], "trace_id": row["trace_id"]}))
            if cycles % 15 == 0:
                for row in await asyncio.to_thread(candidates, "reconcile"):
                    handle = client.get_workflow_handle(f"job-{row['job_id']}")
                    try:
                        description = await handle.describe(rpc_timeout=timedelta(seconds=5))
                    except RPCError as exc:
                        if exc.status != RPCStatusCode.NOT_FOUND:
                            continue
                    else:
                        if description.status in (None, WorkflowExecutionStatus.RUNNING):
                            continue
                    await asyncio.to_thread(mark_if_unfinished, row["tenant"], row["job_id"])
        except Exception as exc:
            log.warning("dispatch.failure type=%s", type(exc).__name__)
        cycles += 1
        with contextlib.suppress(TimeoutError):
            await asyncio.wait_for(stop.wait(), 2)


async def local(queue, stop):
    while not stop.is_set():
        try:
            for row in await asyncio.to_thread(candidates, "local", queue):
                if stop.is_set():
                    break
                try:
                    await asyncio.to_thread(jobs.run, row["tenant"], row["job_id"])
                except (jobs.RetryWork, db.TenantBusy):
                    continue
        except Exception as exc:
            log.warning("local.failure type=%s", type(exc).__name__)
        with contextlib.suppress(TimeoutError):
            await asyncio.wait_for(stop.wait(), 0.4)


async def run(mode, queue):
    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    for name in (signal.SIGINT, signal.SIGTERM):
        signal.signal(name, lambda *_: loop.call_soon_threadsafe(stop.set))
    db.init()
    telemetry.configure("dataclean-worker")
    if mode == "local":
        await asyncio.gather(*(local(name, stop) for name in QUEUES))
        return
    client = await connect()
    if mode == "dispatch":
        await dispatch(client, stop)
        return
    worker = Worker(client, task_queue=queue_name(queue), workflows=[JobWorkflow],
                    activities=[execute, reconcile_activity], max_concurrent_activities=1 if queue == "heavy" else 4,
                    graceful_shutdown_timeout=timedelta(seconds=60))
    async with worker:
        await stop.wait()


def main():
    logging.basicConfig(level=os.getenv("LOG_LEVEL", "INFO"), format="%(asctime)s %(levelname)s %(message)s")
    parser = argparse.ArgumentParser()
    parser.add_argument("mode", choices=["local", "dispatch", "temporal"])
    parser.add_argument("--queue", choices=QUEUES, default="light")
    args = parser.parse_args()
    asyncio.run(run(args.mode, args.queue))


if __name__ == "__main__":
    main()
