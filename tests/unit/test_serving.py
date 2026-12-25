"""Synced table task: state handling and the create/refresh decision, with a fake client."""

from __future__ import annotations

from types import SimpleNamespace as NS  # noqa: N814

import pytest

from credit_lakehouse.serving import main as M  # noqa: N812


@pytest.mark.parametrize(
    ("state", "expected"),
    [
        ("SYNCED_TABLE_ONLINE_NO_PENDING_UPDATE", "pronta"),
        ("SYNCED_TABLE_ONLINE", "pronta"),
        ("SYNCED_TABLE_PROVISIONING_INITIAL_SNAPSHOT", "aguardando"),
        ("SYNCED_TABLE_ONLINE_TRIGGERED_UPDATE", "aguardando"),
        ("SYNCED_TABLE_OFFLINE_FAILED", "falhou"),
        ("SYNCED_TABLE_ONLINE_PIPELINE_FAILED", "falhou"),
        (None, "aguardando"),
    ],
)
def test_classify(state, expected):
    assert M.classify(state) == expected


def test_branch_of():
    assert M.branch_of("projects/p/branches/b/endpoints/e") == "projects/p/branches/b"
    with pytest.raises(ValueError):
        M.branch_of("projects/p/branches/b")


def test_wait_until_raises_on_failure_and_on_timeout():
    with pytest.raises(M.SyncError, match="boom"):
        M.wait_until(lambda: ("falhou", "boom"), "t", sleep=lambda _: None)
    with pytest.raises(M.SyncError, match="still running"):
        M.wait_until(lambda: ("aguardando", "x"), "t", timeout_s=30, sleep=lambda _: None)


class FakeWorkspace:
    def __init__(self, exists: bool, final: str = "COMPLETED"):
        self.exists, self.final, self.calls = exists, final, []
        self.postgres = NS(get_synced_table=self.get, create_synced_table=self.create)
        self.pipelines = NS(start_update=self.start, get_update=self.update)

    def get(self, _name):
        from databricks.sdk.errors import NotFound

        if not self.exists:
            raise NotFound("no table")
        state = NS(value="SYNCED_TABLE_ONLINE_NO_PENDING_UPDATE")
        return NS(status=NS(detailed_state=state, message="", pipeline_id="p1"))

    def create(self, synced_table, synced_table_id):
        self.calls.append(("create", synced_table_id, synced_table.spec))
        self.exists = True
        return NS(wait=lambda: None)

    def start(self, pipeline_id):
        self.calls.append(("start", pipeline_id))
        return NS(update_id="u1")

    def update(self, _pipeline_id, _update_id):
        return NS(update=NS(state=NS(value=self.final)))


ARGS = ("lb.gold.cliente_resumo", "c.gold.cliente_resumo", "projects/p/branches/b", "db")


def test_first_run_creates_and_the_next_ones_only_refresh():
    w = FakeWorkspace(exists=False)
    assert M.sync(w, *ARGS, ("c", "gold")) == "criada"
    ((_, synced_id, spec),) = w.calls
    assert synced_id == ARGS[0]
    assert spec.primary_key_columns == ["cliente_id"]
    assert spec.scheduling_policy.value == "SNAPSHOT"
    assert spec.new_pipeline_spec.storage_schema == "gold"
    assert M.sync(w, *ARGS, ("c", "gold")) == "atualizada"
    assert w.calls[1:] == [("start", "p1")]


def test_a_failed_refresh_fails_the_task():
    with pytest.raises(M.SyncError, match="FAILED"):
        M.sync(FakeWorkspace(exists=True, final="FAILED"), *ARGS, ("c", "gold"))
