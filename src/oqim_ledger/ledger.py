"""Double-entry postings on PostgreSQL that are safe to retry and safe to run concurrently."""

from __future__ import annotations

import hashlib
import json
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from importlib.resources import files

import psycopg
from psycopg import errors


class LedgerError(Exception):
    """Base class: the posting was rejected and nothing was written."""


class Unbalanced(LedgerError):
    pass


class UnknownAccount(LedgerError):
    pass


class InsufficientFunds(LedgerError):
    pass


class IdempotencyConflict(LedgerError):
    """The key was already used for a different request."""


@dataclass(frozen=True)
class Posting:
    id: int
    replayed: bool  # True when the key had already been posted and nothing new was written


def allocate(amount: int, weights: Sequence[int]) -> list[int]:
    """Split ``amount`` by integer weights without losing or inventing a single minor unit.

    >>> allocate(100, [1, 1, 1])
    [34, 33, 33]
    """
    total = sum(weights)
    if amount < 0 or total <= 0 or min(weights) < 0:
        raise ValueError("amount must be >= 0; weights must be >= 0 with a positive sum")
    parts = [amount * w // total for w in weights]
    by_remainder = sorted(range(len(weights)), key=lambda i: (-(amount * weights[i] % total), i))
    for i in by_remainder[: amount - sum(parts)]:
        parts[i] += 1
    return parts


def _digest(lines: Mapping[str, int]) -> str:
    return hashlib.sha256(json.dumps(sorted(lines.items())).encode()).hexdigest()


class Ledger:
    """All methods join the caller's transaction if one is open, so a posting can be committed
    atomically with the caller's own rows."""

    def __init__(self, conn: psycopg.Connection):
        self.conn = conn

    def migrate(self) -> None:
        with self.conn.transaction():
            self.conn.execute(files(__package__).joinpath("schema.sql").read_text("utf-8"))

    def open_account(self, code: str, currency: str = "UZS", *, allow_negative: bool = False) -> None:
        """Idempotent. ``allow_negative`` is for the outside world and equity, not for customers."""
        with self.conn.transaction():
            self.conn.execute(
                "INSERT INTO ledger_accounts (code, currency, allow_negative) VALUES (%s, %s, %s) "
                "ON CONFLICT (code) DO NOTHING",
                (code, currency, allow_negative),
            )

    def post(self, key: str, lines: Mapping[str, int], description: str = "") -> Posting:
        """Write one balanced posting. ``lines`` maps an account code to a signed amount.

        Calling again with the same key and lines returns the first posting. The same key with
        different lines raises ``IdempotencyConflict``.
        """
        if len(lines) < 2 or any(not isinstance(a, int) or a == 0 for a in lines.values()):
            raise Unbalanced("a posting needs at least two accounts with non-zero integer amounts")
        digest = _digest(lines)
        try:
            with self.conn.transaction():
                return self._post(key, lines, description, digest)
        except errors.CheckViolation as exc:
            if exc.diag.constraint_name == "ledger_no_overdraft":
                raise InsufficientFunds(str(exc.diag.message_primary)) from exc
            raise Unbalanced(str(exc.diag.message_primary)) from exc

    def _post(self, key: str, lines: Mapping[str, int], description: str, digest: str) -> Posting:
        # A concurrent insert of the same key makes this wait until the other transaction ends.
        row = self.conn.execute(
            "INSERT INTO ledger_postings (idempotency_key, request_hash, description) "
            "VALUES (%s, %s, %s) ON CONFLICT (idempotency_key) DO NOTHING RETURNING id",
            (key, digest, description),
        ).fetchone()
        if row is None:
            seen = self.conn.execute(
                "SELECT id, request_hash FROM ledger_postings WHERE idempotency_key = %s", (key,)
            ).fetchone()
            assert seen is not None
            if seen[1] != digest:
                raise IdempotencyConflict(f"key {key!r} was used for a different posting")
            return Posting(seen[0], replayed=True)

        # Lock accounts in one global order, otherwise A->B and B->A can deadlock.
        ids: dict[str, int] = dict(
            self.conn.execute(
                "SELECT code, id FROM ledger_accounts WHERE code = ANY(%s) ORDER BY id FOR UPDATE",
                (list(lines),),
            ).fetchall()
        )
        if missing := set(lines) - set(ids):
            raise UnknownAccount(", ".join(sorted(missing)))
        with self.conn.cursor() as cur:
            cur.executemany(
                "INSERT INTO ledger_entries (posting_id, account_id, amount) VALUES (%s, %s, %s)",
                [(row[0], ids[code], amount) for code, amount in lines.items()],
            )
        # Run the deferred balance check now, so the caller gets the error here, not at COMMIT.
        self.conn.execute("SET CONSTRAINTS ledger_balanced IMMEDIATE")
        self.conn.execute("SET CONSTRAINTS ledger_balanced DEFERRED")
        return Posting(row[0], replayed=False)

    def balance(self, code: str) -> int:
        row = self.conn.execute("SELECT balance FROM ledger_accounts WHERE code = %s", (code,)).fetchone()
        if row is None:
            raise UnknownAccount(code)
        return int(row[0])

    def audit(self) -> list[str]:
        """Recompute everything from the entries. An empty list means the books are consistent."""
        problems = [
            f"account {code}: cached {cached}, entries say {actual}"
            for code, cached, actual in self.conn.execute(
                "SELECT a.code, a.balance, coalesce(sum(e.amount), 0)::bigint FROM ledger_accounts a "
                "LEFT JOIN ledger_entries e ON e.account_id = a.id GROUP BY a.id "
                "HAVING a.balance <> coalesce(sum(e.amount), 0)"
            )
        ]
        problems += [
            f"currency {cur} sums to {total}, expected 0"
            for cur, total in self.conn.execute(
                "SELECT currency, sum(balance)::bigint FROM ledger_accounts "
                "GROUP BY currency HAVING sum(balance) <> 0"
            )
        ]
        return problems
