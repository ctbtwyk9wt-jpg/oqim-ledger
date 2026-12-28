"""Every test runs on a real PostgreSQL: the guarantees live in the database."""

from __future__ import annotations

import os
from concurrent.futures import ThreadPoolExecutor
from contextlib import suppress

import psycopg
import pytest
from hypothesis import HealthCheck, given, settings
from hypothesis import strategies as st

from oqim_ledger import (
    IdempotencyConflict,
    InsufficientFunds,
    Ledger,
    Unbalanced,
    UnknownAccount,
    allocate,
)

DSN = os.environ.get("LEDGER_TEST_DSN", "postgresql://oqim:oqim@localhost:5432/oqim_test")
SCHEMA = "ledger_test"
SIDE = st.sampled_from("wbsp")


def connect() -> psycopg.Connection:
    return psycopg.connect(DSN, autocommit=True, options=f"-c search_path={SCHEMA}")


@pytest.fixture
def ledger():
    with connect() as conn:
        conn.execute(f"DROP SCHEMA IF EXISTS {SCHEMA} CASCADE")
        conn.execute(f"CREATE SCHEMA {SCHEMA}")
        led = Ledger(conn)
        led.migrate()
        led.open_account("world", allow_negative=True)
        for code in ("bank", "supplier", "platform"):
            led.open_account(code)
        yield led
        assert led.audit() == [], "every test must leave the books consistent"


def test_posting_moves_money(ledger):
    ledger.post("fund", {"world": -1_000, "bank": 1_000})
    ledger.post("advance", {"bank": -700, "supplier": 690, "platform": 10})
    assert [ledger.balance(a) for a in ("bank", "supplier", "platform")] == [300, 690, 10]


def test_retry_does_not_pay_twice(ledger):
    first = ledger.post("fund", {"world": -5, "bank": 5})
    again = ledger.post("fund", {"bank": 5, "world": -5})
    assert (first.replayed, again.replayed, again.id) == (False, True, first.id)
    assert ledger.balance("bank") == 5


def test_same_key_with_another_amount_is_a_conflict(ledger):
    ledger.post("fund", {"world": -5, "bank": 5})
    with pytest.raises(IdempotencyConflict):
        ledger.post("fund", {"world": -6, "bank": 6})
    assert ledger.balance("bank") == 5


@pytest.mark.parametrize(
    "lines",
    [{"world": -5, "bank": 4}, {"world": 5}, {"world": 0, "bank": 0}, {"world": -1.5, "bank": 1.5}, {}],
)
def test_bad_postings_are_rejected(ledger, lines):
    with pytest.raises(Unbalanced):
        ledger.post("bad", lines)
    ledger.post("bad", {"world": -1, "bank": 1})  # the failed attempt did not burn the key


def test_currencies_do_not_mix(ledger):
    ledger.open_account("usd", "USD", allow_negative=True)
    with pytest.raises(Unbalanced):
        ledger.post("fx", {"usd": -5, "bank": 5})


def test_overdraft_and_unknown_account(ledger):
    with pytest.raises(InsufficientFunds):
        ledger.post("steal", {"bank": -1, "supplier": 1})
    with pytest.raises(UnknownAccount):
        ledger.post("typo", {"bnak": -1, "supplier": 1})


def test_direct_sql_cannot_break_the_books(ledger):
    ledger.post("fund", {"world": -5, "bank": 5})
    conn = ledger.conn
    with pytest.raises(psycopg.errors.RestrictViolation):
        conn.execute("UPDATE ledger_entries SET amount = 500")
    with pytest.raises(psycopg.errors.RestrictViolation):
        conn.execute("DELETE FROM ledger_postings")
    with pytest.raises(psycopg.errors.CheckViolation):  # one-sided entry, caught at COMMIT
        conn.execute("INSERT INTO ledger_entries (posting_id, account_id, amount) VALUES (1, 2, 7)")


def test_posting_rolls_back_with_the_callers_transaction(ledger):
    with pytest.raises(RuntimeError), ledger.conn.transaction():
        ledger.post("fund", {"world": -5, "bank": 5})
        raise RuntimeError("the caller failed after posting")
    assert ledger.balance("bank") == 0


def _in_parallel(n, fn, workers=16):
    def run(i):
        with connect() as conn:
            try:
                return fn(Ledger(conn), i)
            except InsufficientFunds:
                return None

    with ThreadPoolExecutor(workers) as pool:
        return list(pool.map(run, range(n)))


def test_concurrent_retries_post_once(ledger):
    done = _in_parallel(64, lambda led, i: led.post("same", {"world": -9, "bank": 9}))
    assert sum(not p.replayed for p in done) == 1
    assert ledger.balance("bank") == 9


def test_concurrent_spending_cannot_overdraw(ledger):
    ledger.post("fund", {"world": -10, "bank": 10})
    done = _in_parallel(64, lambda led, i: led.post(f"spend-{i}", {"bank": -1, "supplier": 1}))
    assert sum(p is not None for p in done) == 10
    assert (ledger.balance("bank"), ledger.balance("supplier")) == (0, 10)


def test_opposite_transfers_do_not_deadlock(ledger):
    ledger.post("fund", {"world": -200, "bank": 100, "supplier": 100})

    def swing(led, i):
        a, b = ("bank", "supplier") if i % 2 else ("supplier", "bank")
        return led.post(f"swing-{i}", {a: -1, b: 1})

    assert all(_in_parallel(100, swing))
    assert ledger.balance("bank") + ledger.balance("supplier") == 200


@settings(max_examples=60, deadline=None, suppress_health_check=[HealthCheck.function_scoped_fixture])
@given(st.lists(st.tuples(SIDE, SIDE, st.integers(1, 10**15)), max_size=8))
def test_any_history_keeps_the_books_consistent(ledger, moves):
    names = {"w": "world", "b": "bank", "s": "supplier", "p": "platform"}
    before = ledger.conn.execute("SELECT count(*) FROM ledger_postings").fetchone()[0]
    for i, (src, dst, amount) in enumerate(moves):
        if src == dst:
            continue
        with suppress(InsufficientFunds):
            ledger.post(f"h-{before}-{i}", {names[src]: -amount, names[dst]: amount})
    assert ledger.audit() == []
    assert min(ledger.balance(a) for a in ("bank", "supplier", "platform")) >= 0


@given(st.integers(0, 10**18), st.lists(st.integers(0, 10**6), min_size=1, max_size=6).filter(any))
def test_allocate_is_exact_and_fair(amount, weights):
    parts = allocate(amount, weights)
    assert sum(parts) == amount
    assert all(abs(p * sum(weights) - amount * w) < sum(weights) for p, w in zip(parts, weights, strict=True))
