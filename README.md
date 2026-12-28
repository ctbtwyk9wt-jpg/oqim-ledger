# oqim-ledger

[![CI](https://github.com/ctbtwyk9wt-jpg/oqim-ledger/actions/workflows/ci.yml/badge.svg)](https://github.com/ctbtwyk9wt-jpg/oqim-ledger/actions/workflows/ci.yml)

A small double-entry ledger on PostgreSQL. About 160 lines of Python and 70 of SQL, meant to be read in one sitting.
It is the money core of [Oqim](https://github.com/ctbtwyk9wt-jpg/oqim), a prototype that finances state contracts.

```python
import psycopg
from oqim_ledger import Ledger, allocate

with psycopg.connect("postgresql://...", autocommit=True) as conn:
    ledger = Ledger(conn)
    ledger.migrate()
    ledger.open_account("world", allow_negative=True)
    ledger.open_account("bank")
    ledger.open_account("supplier")

    ledger.post("fund-1", {"world": -1_000_00, "bank": 1_000_00})
    ledger.post("advance-1", {"bank": -700_00, "supplier": 700_00})
    ledger.post("advance-1", {"bank": -700_00, "supplier": 700_00})  # a retry: nothing moves

    assert ledger.balance("supplier") == 700_00
    assert ledger.audit() == []
```

## What it guarantees, and where

| Guarantee | Enforced by | Test |
| --- | --- | --- |
| Every posting sums to zero in each currency | deferred constraint trigger | `test_bad_postings_are_rejected`, `test_currencies_do_not_mix` |
| A retry never pays twice | unique idempotency key + request hash | `test_concurrent_retries_post_once` |
| The same key cannot mean two different payments | request hash comparison | `test_same_key_with_another_amount_is_a_conflict` |
| A customer account never goes below zero | `CHECK` on the account row | `test_concurrent_spending_cannot_overdraw` |
| Two opposite transfers do not deadlock | accounts are locked in one global order | `test_opposite_transfers_do_not_deadlock` |
| History cannot be edited | triggers on `UPDATE` and `DELETE` | `test_direct_sql_cannot_break_the_books` |
| Splits do not lose a tiyin | largest-remainder `allocate` | `test_allocate_is_exact_and_fair` (property-based) |

The rules live in the database on purpose: a second service, a migration script or a person with `psql`
is held to the same rules as this library.

`post` joins the caller's transaction, so "mark the contract as paid" and "move the money" commit together or not at all.

## Trade-offs

- **The balance is stored on the account row.** Reads are instant and overdraft checks are trivial, but postings that
  touch the same account queue up. When one account gets too hot, split it into sub-accounts.
- **Amounts are signed integers in minor units.** No floats, and no separate debit and credit columns. That is easy for
  engineers; an accountant will want a report on top.
- **Not included:** currency conversion, holds, account hierarchies, period closing.

## Measured

`python bench/throughput.py --seconds 5`: PostgreSQL 16 with default settings (`fsync` on) and the clients on the same
4-core cloud VM, 8 threads, one posting per transaction. A download was running on the machine at the time, so treat
these as rough.

| Scenario | Postings/s | p50 | p99 | Books consistent after |
| --- | ---: | ---: | ---: | --- |
| spread | 436 | 18.0 ms | 27.0 ms | yes |
| hot | 585 | 5.8 ms | 165.2 ms | yes |

"Hot" means that every posting debits the same account: the long tail is the queue for that one row.

## Run the tests

```bash
docker run -d --name ledger-pg -e POSTGRES_USER=oqim -e POSTGRES_PASSWORD=oqim -e POSTGRES_DB=oqim_test -p 5432:5432 postgres:16
pip install -e ".[dev]"
pytest
```

MIT license.
