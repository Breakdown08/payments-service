"""Checks the invariants of a load run: python -m payments.tools.reconcile --help."""

import argparse
import asyncio
import json
import os
import time
from collections import Counter
from dataclasses import dataclass
from pathlib import Path
from typing import Any
from uuid import UUID

import aio_pika
import httpx
from aio_pika.abc import AbstractChannel, AbstractConnection, AbstractIncomingMessage, AbstractQueue
from sqlalchemy import Result, text
from sqlalchemy.ext.asyncio import AsyncConnection, AsyncEngine, create_async_engine

from payments.config import DEFAULT_DATABASE_URL
from payments.consumer.topology import DLQ

DEFAULT_RABBITMQ_URL: str = "amqp://guest:guest@localhost:5672/"


@dataclass(frozen=True)
class Check:
    name: str
    ok: bool
    detail: str


@dataclass(frozen=True)
class PaymentRow:
    id: UUID
    status: str
    delivered: bool


def read_keys(path: Path) -> list[dict[str, Any]]:
    return [json.loads(line) for line in path.read_text().splitlines() if line.strip()]


def count_charges(path: Path) -> Counter[str]:
    charges: Counter[str] = Counter()
    line: str
    for line in path.read_text().splitlines():
        try:
            entry: Any = json.loads(line)
        except ValueError:
            continue
        if isinstance(entry, dict) and entry.get("event") == "gateway_charge":
            charges[str(entry["payment_id"])] += 1
    return charges


async def load_payments(engine: AsyncEngine, run_id: str) -> list[PaymentRow]:
    conn: AsyncConnection
    async with engine.connect() as conn:
        result: Result[Any] = await conn.execute(
            text(
                "SELECT id, status, webhook_delivered_at IS NOT NULL FROM payments "
                "WHERE metadata->>'run_id' = :run_id"
            ),
            {"run_id": run_id},
        )
        return [PaymentRow(r[0], r[1], r[2]) for r in result.all()]


async def wait_settled(engine: AsyncEngine, run_id: str, timeout_s: float) -> list[PaymentRow]:
    deadline: float = time.monotonic() + timeout_s
    rows: list[PaymentRow] = await load_payments(engine, run_id)
    while any(r.status == "pending" for r in rows) and time.monotonic() < deadline:
        await asyncio.sleep(1)
        rows = await load_payments(engine, run_id)
    return rows


async def unpublished_outbox(engine: AsyncEngine, payment_ids: list[UUID]) -> int:
    conn: AsyncConnection
    async with engine.connect() as conn:
        result: Result[Any] = await conn.execute(
            text("SELECT count(*) FROM outbox WHERE published_at IS NULL AND aggregate_id = ANY(:ids)"),
            {"ids": payment_ids},
        )
        return int(result.scalar_one())


async def read_dlq(url: str) -> list[tuple[UUID, int]]:
    """(payment_id, x-attempt) of every dead letter; basic_get without ack, closing the channel requeues."""
    found: list[tuple[UUID, int]] = []
    connection: AbstractConnection = await aio_pika.connect(url)
    async with connection:
        channel: AbstractChannel = await connection.channel()
        queue: AbstractQueue = await channel.declare_queue(DLQ, passive=True)
        while True:
            message: AbstractIncomingMessage | None = await queue.get(fail=False, no_ack=False)
            if message is None:
                break
            attempt: object = message.headers.get("x-attempt")
            found.append(
                (UUID(json.loads(message.body)["payment_id"]), attempt if isinstance(attempt, int) else -1)
            )
        await channel.close()
    return found


def evaluate(
    *,
    keys: list[dict[str, Any]],
    rows: list[PaymentRow],
    unpublished: int,
    deliveries: list[dict[str, Any]],
    charges: Counter[str],
    dead: list[tuple[UUID, int]],
    max_attempts: int,
) -> list[Check]:
    accepted: dict[str, set[str]] = {}
    entry: dict[str, Any]
    for entry in keys:
        if entry["status_code"] == 202:
            accepted.setdefault(entry["key"], set()).add(str(entry["payment_id"]))
    expected_ids: set[str] = {next(iter(ids)) for ids in accepted.values()}
    row_ids: set[str] = {str(r.id) for r in rows}
    server_errors: int = sum(1 for e in keys if e["status_code"] >= 500)
    split_keys: int = sum(1 for ids in accepted.values() if len(ids) > 1)
    pending: int = sum(1 for r in rows if r.status == "pending")
    ok_deliveries: set[str] = {str(d["payment_id"]) for d in deliveries if 200 <= d["response_status"] < 300}
    dead_ids: set[str] = {str(p) for p, _ in dead}
    undelivered: set[str] = {str(r.id) for r in rows if not r.delivered}
    bad_5: list[str] = [
        str(r.id)
        for r in rows
        if not (r.delivered and str(r.id) in ok_deliveries) and str(r.id) not in dead_ids
    ]
    wrong_charges: int = sum(1 for r in rows if charges[str(r.id)] != 1)
    wrong_attempts: int = sum(1 for _, attempt in dead if attempt != max_attempts)
    return [
        Check(
            "1 payments match accepted keys",
            len(rows) == len(accepted) and row_ids == expected_ids,
            f"payments={len(rows)} accepted_keys={len(accepted)}",
        ),
        Check(
            "2 one payment_id per key, no 5xx",
            split_keys == 0 and server_errors == 0,
            f"keys_with_several_ids={split_keys} responses_5xx={server_errors}",
        ),
        Check("3 no pending", pending == 0, f"pending={pending}"),
        Check("4 outbox fully published", unpublished == 0, f"unpublished={unpublished}"),
        Check(
            "5 delivered or in DLQ",
            not bad_5,
            f"neither={len(bad_5)} delivered={len(ok_deliveries)} dlq={len(dead_ids)}",
        ),
        Check(
            "6 one gateway_charge per payment",
            wrong_charges == 0,
            f"payments_with_other_count={wrong_charges}",
        ),
        Check(
            "7 DLQ messages are exhausted and undelivered",
            wrong_attempts == 0 and dead_ids == undelivered and len(dead) == len(dead_ids),
            f"dlq={len(dead)} undelivered={len(undelivered)} wrong_attempts={wrong_attempts}",
        ),
    ]


async def run(args: argparse.Namespace) -> int:
    database_url: str = os.environ.get("DATABASE_URL", DEFAULT_DATABASE_URL)
    rabbitmq_url: str = os.environ.get("RABBITMQ_URL", DEFAULT_RABBITMQ_URL)
    engine: AsyncEngine = create_async_engine(database_url)
    try:
        rows: list[PaymentRow] = await wait_settled(engine, args.run_id, args.timeout_s)
        unpublished: int = await unpublished_outbox(engine, [r.id for r in rows])
    finally:
        await engine.dispose()
    client: httpx.AsyncClient
    async with httpx.AsyncClient() as client:
        deliveries: list[dict[str, Any]] = (await client.get(f"{args.sink_url}/deliveries")).json()
    checks: list[Check] = evaluate(
        keys=read_keys(Path(args.keys_file)),
        rows=rows,
        unpublished=unpublished,
        deliveries=deliveries,
        charges=count_charges(Path(args.consumer_log)),
        dead=await read_dlq(rabbitmq_url),
        max_attempts=int(os.environ.get("MAX_ATTEMPTS", "3")),
    )
    check: Check
    for check in checks:
        print(f"{'OK  ' if check.ok else 'FAIL'} {check.name}: {check.detail}")
    return 0 if all(c.ok for c in checks) else 1


def main() -> None:
    parser: argparse.ArgumentParser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--run-id", required=True)
    parser.add_argument("--keys-file", required=True)
    parser.add_argument("--consumer-log", required=True)
    parser.add_argument("--sink-url", required=True)
    parser.add_argument("--timeout-s", type=float, default=120)
    raise SystemExit(asyncio.run(run(parser.parse_args())))


if __name__ == "__main__":
    main()
