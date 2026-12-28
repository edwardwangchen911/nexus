"""Historical grouping must never decide the result of a forced refresh."""

from types import SimpleNamespace
from uuid import uuid4

import pytest
from nexus.persistence.models.agents import AgentModelConfigRecord as Model
from nexus.persistence.models.agents import AgentResearchOutputRecord as Output
from nexus.persistence.models.runtime import JobAttempt
from nexus.workbench import history_selectors as selectors
from sqlalchemy import bindparam, or_, select


@pytest.mark.parametrize("kind", ["latest", "route_and_attempt", "output"])
def test_only_unrelated_positive_partitions_survive_known_refresh(monkeypatch, kind):
    owner = object()
    current, other = uuid4(), uuid4()
    model = Output if kind == "output" else JobAttempt
    known = {("first", "a"): current, ("second", "b"): other}
    batch = SimpleNamespace(owner=owner, positive={model: known})
    monkeypatch.setattr(selectors, "inputs_supported", lambda _: True)
    monkeypatch.setattr(selectors, "current_daily_sec_parses", lambda _: owner)
    db = object()

    def retained(query, **overrides):
        state = dict(
            statement=query,
            parameters=None,
            execution_options={"populate_existing": True},
            is_column_load=False,
            is_relationship_load=False,
        )
        state.update(overrides)
        return selectors.unrelated_groups(db, SimpleNamespace(**state), model)

    if kind == "output":
        query = select(Output).where(Output.run_id == current, Output.role.is_(None)).limit(2)
    elif kind == "route_and_attempt":
        query = select(Model, JobAttempt).join(JobAttempt, JobAttempt.job_id == current)
    else:
        query = (
            select(JobAttempt)
            .where(JobAttempt.job_id == current)
            .order_by(JobAttempt.attempt_no.desc())
            .limit(1)
        )
    assert not retained(query)
    token = selectors._current.set(batch)
    try:
        assert retained(query) == {("second", "b")}
        assert not retained(query, parameters={"override": other})
        assert not retained(query, is_column_load=True)
        assert not retained(query, execution_options={"populate_existing": True, "yield_per": 1})
        assert not retained(query.with_for_update())
        field = Output.run_id if kind == "output" else JobAttempt.job_id
        assert not retained(select(model).where(or_(field == current, field == other)))
        assert not retained(select(model).where(field == bindparam("key", callable_=uuid4)))
        assert not retained(select(model).where(field == bindparam("key", value=current)))
        assert not retained(select(model).where(model.id == current))
        monkeypatch.setattr(selectors, "inputs_supported", lambda _: False)
        assert not retained(query)
        monkeypatch.setattr(selectors, "inputs_supported", lambda _: True)
        batch.owner = object()
        assert not retained(query)
    finally:
        selectors._current.reset(token)


def test_listing_depends_on_expected_and_actual_instruments_and_all_identity_sources():
    from nexus.market.current_identity import SOURCE as IDENTITY_SOURCE
    from nexus.market.current_listing_revision import SOURCE as LISTING_SOURCE
    from nexus.persistence.models.data import DataSnapshot
    from nexus.persistence.models.market import Instrument
    from nexus.workbench.snapshot_rows import _listing_issuer, _non_identity_snapshot
    from sqlalchemy.orm import make_transient_to_detached

    expected, actual = uuid4(), uuid4()

    def identity(key):
        instrument = Instrument(id=key)
        make_transient_to_detached(instrument)
        return (None, instrument)

    params = {"expected_instrument_id": expected}
    rows = SimpleNamespace(data=[identity(actual)])
    assert _listing_issuer(params, rows) == (expected, actual)
    assert _listing_issuer({}, rows) is None
    for conflict in ((None, None), identity(uuid4())):
        assert _listing_issuer(params, SimpleNamespace(data=[*rows.data, conflict])) is None
    assert _listing_issuer(params, SimpleNamespace(data=[])) is None
    key = uuid4()
    for source in (None, IDENTITY_SOURCE, LISTING_SOURCE, "other"):
        row = DataSnapshot(id=key, source=source)
        make_transient_to_detached(row)
        assert _non_identity_snapshot(row, key) is (source == "other")
        assert not _non_identity_snapshot(row, uuid4())
