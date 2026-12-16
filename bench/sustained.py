"""Drive real scheduler and worker binaries against a dedicated local PostgreSQL database."""

import argparse
import asyncio
from contextlib import ExitStack
import json
import os
from pathlib import Path
import re
import socket
import subprocess
from tempfile import TemporaryDirectory
import threading
import time
from urllib.parse import parse_qsl, quote, urlencode, urlsplit, urlunsplit
from urllib.request import urlopen
from uuid import uuid4


ROOT = Path(__file__).resolve().parents[1]


class Target:
    def __init__(self, delay):
        self.delay = delay
        self.active = self.peak = self.requests = 0
        self.loop = asyncio.new_event_loop()

    async def handle(self, reader, writer):
        try:
            while await reader.readuntil(b"\r\n\r\n"):
                self.active += 1
                self.peak = max(self.peak, self.active)
                try:
                    await asyncio.sleep(self.delay)
                    writer.write(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nok")
                    await writer.drain()
                    self.requests += 1
                finally:
                    self.active -= 1
        except (asyncio.IncompleteReadError, ConnectionError):
            pass
        finally:
            writer.close()

    def start(self):
        self.server = self.loop.run_until_complete(
            asyncio.start_server(self.handle, "127.0.0.1", 0, backlog=256)
        )
        self.port = self.server.sockets[0].getsockname()[1]
        self.thread = threading.Thread(target=self.loop.run_forever, daemon=True)
        self.thread.start()

    def close(self):
        async def shutdown():
            self.server.close()
            await self.server.wait_closed()
            tasks = asyncio.all_tasks() - {asyncio.current_task()}
            for task in tasks:
                task.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)

        future = asyncio.run_coroutine_threadsafe(shutdown(), self.loop)
        future.result(timeout=5)
        self.loop.call_soon_threadsafe(self.loop.stop)
        self.thread.join()
        self.loop.close()


def stop_processes(processes):
    for process in reversed(processes):
        if process.poll() is None:
            process.terminate()
    for process in reversed(processes):
        try:
            process.wait(timeout=5)
        except subprocess.TimeoutExpired:
            process.kill()
            process.wait()


def bench(args):
    schema = "bench_" + uuid4().hex
    dsn = urlsplit(args.dsn)
    if dsn.scheme not in ("postgres", "postgresql") or dsn.hostname not in ("127.0.0.1", "localhost", "::1"):
        raise ValueError("use a dedicated local PostgreSQL database URL")
    options = dict(parse_qsl(dsn.query))
    options["options"] = "-c search_path=" + schema + ",public"
    options["pool_max_conns"] = "16"
    worker_dsn = urlunsplit(dsn._replace(query=urlencode(options, quote_via=quote)))
    del options["pool_max_conns"]
    sql_dsn = urlunsplit(dsn._replace(query=urlencode(options, quote_via=quote)))

    def sql(statement):
        return subprocess.run(
            [args.psql, "-XqAt", "-v", "ON_ERROR_STOP=1", "--dbname", sql_dsn],
            input=statement, text=True, stdout=subprocess.PIPE, check=True, timeout=30,
        ).stdout.strip()

    def stats():
        statement = """
            SELECT coalesce(json_agg(row_to_json(s)), '[]') FROM (
              SELECT queryid, calls, total_exec_time AS ms, shared_blks_hit AS hits,
                     shared_blks_read AS reads, query
              FROM pg_stat_statements
              WHERE dbid=(SELECT oid FROM pg_database WHERE datname=current_database())
                AND (query ILIKE 'WITH candidate%' OR query ILIKE 'WITH pending%'
                    OR query ILIKE 'UPDATE executions%' OR query ILIKE 'SELECT e.task_id,%'
                    OR query IN ('begin', 'commit'))
            ) s;
        """
        return {row["queryid"]: row for row in json.loads(sql(statement))}

    with ExitStack() as stack:
        logs = Path(stack.enter_context(TemporaryDirectory(prefix="scheduler-bench-")))
        sql(f"CREATE SCHEMA {schema};")
        stack.callback(sql, f"DROP SCHEMA {schema} CASCADE;")
        for migration in sorted(args.migrations.glob("*.sql")):
            sql(migration.read_text(encoding="utf-8").replace("CREATE EXTENSION IF NOT EXISTS pgcrypto;", ""))
        target = Target(args.job_ms / 1000)
        target.start()
        stack.callback(target.close)
        task = sql(f"""
            INSERT INTO tasks(name,cron_expression,payload,enabled,next_run_at,timeout_seconds,max_retries)
            VALUES('sustained','@hourly','{{"url":"http://127.0.0.1:{target.port}/job"}}',false,now(),30,0)
            RETURNING id;
        """)
        sql(f"""
            INSERT INTO executions(task_id, scheduled_at)
            SELECT '{task}', now()-interval '1 second' FROM generate_series(1,{args.queue});
            ANALYZE executions;
            ANALYZE tasks;
        """)
        with socket.socket() as sock:
            sock.bind(("127.0.0.1", 0))
            address = f"127.0.0.1:{sock.getsockname()[1]}"
        base_url = "http://" + address
        key = uuid4().hex
        processes = []
        stack.callback(stop_processes, processes)

        def launch(binary, name, **env):
            with (logs / (name + ".log")).open("wb") as log:
                processes.append(subprocess.Popen(
                    [str(binary.resolve())], env={**os.environ, "API_KEY": key, **env},
                    stdout=log, stderr=subprocess.STDOUT,
                ))

        def metrics():
            with urlopen(base_url + "/metrics", timeout=4) as response:
                body = response.read().decode()
            values = {}
            for name, key in [
                ("claimed", "scheduler_executions_claimed_total"),
                ("succeeded", 'scheduler_executions_completed_total{result="succeeded"}'),
                ("failed", 'scheduler_executions_completed_total{result="failed"}'),
            ]:
                match = re.search(r"^" + re.escape(key) + r" (\S+)$", body, re.MULTILINE)
                values[name] = int(float(match.group(1))) if match else 0
            return values

        launch(args.server, "server", ADDRESS=address, DATABASE_URL=worker_dsn)
        deadline = time.monotonic() + 10
        while True:
            try:
                metrics()
                break
            except OSError:
                if processes[0].poll() is not None or time.monotonic() >= deadline:
                    raise RuntimeError((logs / "server.log").read_text())
                time.sleep(0.05)
        for i in range(args.workers):
            name = f"worker-{i}"
            launch(args.worker, name, WORKER_ID=name, SCHEDULER_URL=base_url,
                   WORKER_CONCURRENCY=str(args.slots), WORKER_POLL_INTERVAL="50ms")
        time.sleep(args.warmup)
        before_stats = stats()
        first = metrics()
        target.peak = target.active
        start = time.monotonic()
        previous = first
        samples = []
        for seconds in range(args.sample, args.seconds + 1, args.sample):
            time.sleep(max(0, start + seconds - time.monotonic()))
            latest = metrics()
            samples.append(latest["succeeded"] - previous["succeeded"])
            previous = latest
        elapsed = time.monotonic() - start
        after = stats()
        states = json.loads(sql("""
            SELECT row_to_json(s) FROM (
                SELECT count(*) FILTER (WHERE status='PENDING') AS pending,
                       count(*) FILTER (WHERE status='FAILED') AS failed,
                       count(*) FILTER (WHERE attempt>1) AS retried
                FROM executions
            ) s;
        """))
        succeeded = latest["succeeded"] - first["succeeded"]
        failed = latest["failed"] - first["failed"]
        if states["pending"] == 0 or any(p.poll() is not None for p in processes):
            raise RuntimeError(f"invalid run: queue exhausted or process exited: {states}")
        cost = []
        for queryid, row in after.items():
            delta = {k: row[k] - before_stats.get(queryid, {}).get(k, 0)
                     for k in ("calls", "ms", "hits", "reads")}
            if delta["calls"] > 0:
                cost.append({"sql": " ".join(row["query"].split()), **delta})
        return {
            "elapsed_s": round(elapsed, 3), "workers": args.workers, "slots_per_worker": args.slots,
            "job_ms": args.job_ms, "initial_queue": args.queue, "sample_seconds": args.sample,
            "finished_per_sample": samples, "succeeded": succeeded, "failed": failed,
            "throughput_per_second": round(succeeded / elapsed, 1), "peak_downstream": target.peak,
            "state_sample": states, "postgres": sorted(cost, key=lambda row: -row["ms"]),
        }


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--dsn", required=True)
    parser.add_argument("--server", required=True, type=Path)
    parser.add_argument("--worker", required=True, type=Path)
    parser.add_argument("--psql", default="psql")
    parser.add_argument("--migrations", type=Path, default=ROOT / "migrations")
    parser.add_argument("--workers", type=int, default=4)
    parser.add_argument("--slots", type=int, default=32)
    parser.add_argument("--job-ms", type=float, default=20)
    parser.add_argument("--queue", type=int, default=100000)
    parser.add_argument("--seconds", type=int, default=30)
    parser.add_argument("--warmup", type=int, default=5)
    parser.add_argument("--sample", type=int, default=5)
    args = parser.parse_args()
    if min(args.seconds, args.sample, args.workers, args.slots, args.queue) < 1 or args.seconds % args.sample:
        parser.error("positive sizes required; --seconds must be a multiple of --sample")
    print(json.dumps(bench(args), indent=2))
