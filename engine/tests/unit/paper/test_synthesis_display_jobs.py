"""Historical display reads use persisted associations and retain all joined rows."""

from copy import deepcopy
from unittest.mock import AsyncMock
from uuid import uuid4

import pytest
from nexus.paper.synthesis_usage_acceptance import (
    SynthesisUsageDiagnosticError,
    _display_job_rows,
)
from nexus.persistence.models.runtime import Job, JobAttempt, JobLease
from sqlalchemy.dialects.postgresql import dialect
from sqlalchemy.ext.asyncio import AsyncSession


def _joined(run):
    job = Job(id=uuid4(), payload={"run_id": str(run)}, status="succeeded")
    attempt = JobAttempt(id=uuid4(), job_id=job.id)
    lease = JobLease(id=uuid4(), job_id=job.id)
    rows = (job, attempt, lease)
    return [
        *rows,
        str(run),
        *(deepcopy(getattr(row, col.key)) for row in rows for col in row.__table__.columns),
    ]


@pytest.mark.asyncio
async def test_partition_uses_sql_run_id_without_order_assumptions():
    ids = [uuid4() for _ in range(4)]
    records = [_joined(key) for key in ids]
    db = AsyncMock(spec=AsyncSession)
    db.execute.return_value = reversed(records)
    assert await _display_job_rows(db, set(ids)) == {
        key: tuple(row[:3]) for key, row in zip(ids, records, strict=True)
    }
    db.execute.assert_awaited_once()
    query = db.execute.await_args.args[0]
    sql = str(query.compile(dialect=dialect()))
    assert "LEFT OUTER JOIN job_attempts" in sql and "LEFT OUTER JOIN job_leases" in sql
    assert "DISTINCT" not in sql and query._limit == len(ids) + 1


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "fault",
    [
        "extra_job",
        "extra_attempt",
        "missing",
        "duplicate_instead_of_missing",
        "attempt_null",
        "lease_null",
        "job_id",
        "attempt_id",
        "lease_id",
        "attempt_fk",
        "lease_fk",
        "orm_payload",
        "orm_status",
        "other_key",
    ],
)
async def test_malformed_display_job_set_rejected(fault):
    first, second = uuid4(), uuid4()
    row = _joined(first)
    rows = [row, _joined(second)]
    job, attempt, lease = row[:3]
    if fault == "extra_job":
        rows.append(_joined(first))
    elif fault == "extra_attempt":
        rows.append([job, JobAttempt(id=uuid4(), job_id=job.id), *row[2:]])
    elif fault == "missing":
        rows.pop()
    elif fault == "duplicate_instead_of_missing":
        rows[1] = _joined(first)
    elif fault == "attempt_null":
        row[1] = None
    elif fault == "lease_null":
        row[2] = None
    elif fault == "job_id":
        job.id = attempt.job_id = lease.job_id = uuid4()
    elif fault == "attempt_id":
        attempt.id = uuid4()
    elif fault == "lease_id":
        lease.id = uuid4()
    elif fault == "attempt_fk":
        attempt.job_id = uuid4()
    elif fault == "lease_fk":
        lease.job_id = uuid4()
    elif fault == "orm_payload":
        job.payload["run_id"] = str(second)
    elif fault == "orm_status":
        job.status = "queued"
    elif fault == "other_key":
        row[3] = str(uuid4())
    db = AsyncMock(spec=AsyncSession)
    db.execute.return_value = rows
    with pytest.raises(SynthesisUsageDiagnosticError) as error:
        await _display_job_rows(db, {first, second})
    assert error.value.code == "BINDING_INVALID"
