"""Postings per second against a real PostgreSQL. ``python bench/throughput.py --seconds 5``

"hot": every posting touches the same bank account, so rows are locked one after another.
"spread": each worker has its own pair of accounts.
"""

import argparse
import os
import threading
import time

import psycopg

from oqim_ledger import Ledger

DSN = os.environ.get("LEDGER_TEST_DSN", "postgresql://oqim:oqim@localhost:5432/oqim_test")
OPTS = "-c search_path=ledger_bench"


def run(name: str, workers: int, seconds: float) -> None:
    with psycopg.connect(DSN, autocommit=True, options=OPTS) as conn:
        conn.execute("DROP SCHEMA IF EXISTS ledger_bench CASCADE; CREATE SCHEMA ledger_bench")
        led = Ledger(conn)
        led.migrate()
        for w in range(workers):
            led.open_account(f"src-{w}", allow_negative=True)
            led.open_account(f"dst-{w}")
        led.open_account("bank", allow_negative=True)
    times: list[float] = []
    stop = time.perf_counter() + seconds

    def work(w: int) -> None:
        with psycopg.connect(DSN, autocommit=True, options=OPTS) as conn:
            led, n, mine = Ledger(conn), 0, []
            source = "bank" if name == "hot" else f"src-{w}"
            while (t := time.perf_counter()) < stop:
                led.post(f"{w}-{n}", {source: -1, f"dst-{w}": 1})
                mine.append(time.perf_counter() - t)
                n += 1
        times.extend(mine)

    threads = [threading.Thread(target=work, args=(w,)) for w in range(workers)]
    [t.start() for t in threads]
    [t.join() for t in threads]
    times.sort()
    with psycopg.connect(DSN, autocommit=True, options=OPTS) as conn:
        ok = Ledger(conn).audit() == [] or "BROKEN"
        conn.execute("DROP SCHEMA ledger_bench CASCADE")
    p50, p99 = (times[int(len(times) * q)] * 1000 for q in (0.5, 0.99))
    rate = len(times) / seconds
    print(f"{name:7} {rate:6.0f} postings/s  p50={p50:.1f} ms  p99={p99:.1f} ms  books_ok={ok}")


if __name__ == "__main__":
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--seconds", type=float, default=5)
    ap.add_argument("--workers", type=int, default=8)
    a = ap.parse_args()
    for scenario in ("spread", "hot"):
        run(scenario, a.workers, a.seconds)
