"""Unit cache lookup requires identical admitted science and settled winners."""

from __future__ import annotations

from pathlib import Path
from uuid import uuid4

import pytest
from fixtures.retained_acceptance import (
    boundary_projection,
    commit_receipt,
    open_committer,
)
from fixtures.retained_readers import Backend, admit_read_case, lookup_unit_hits
from fixtures.retained_results import RetainedCase, _derive

from artisan.execution.lineage.graph import OccurrenceGraph
from artisan.schemas.artifact.csv import CSVArtifact
from artisan.schemas.specs.output_spec import OutputSpec
from artisan.storage.cache.retained_lookup import lookup_units
from artisan.storage.core.retained_reader import RetainedReader
from artisan.storage.io.retained_commit import FailedUnitCommit


def _case(value: int = 1, *, owner: str = "boundary") -> RetainedCase:
    artifact = CSVArtifact.draft(f"x\n{value}\n".encode(), "input.csv", 1).finalize()
    graph = OccurrenceGraph(boundary_invocation=owner)
    source = graph.add_input("data", artifact)
    first = _derive(graph, "first", artifact, [source])
    second = _derive(graph, "second", artifact, [first])
    return RetainedCase(
        graph.project({"data": [second, first, second]}, {"data": OutputSpec()}),
        {source: artifact},
        {first: artifact, second: artifact},
    )


def test_unit_cache_lookup_preserves_current_order_and_skips_misses(
    raw_backend_fs: Backend, tmp_path: Path
) -> None:
    fs, storage, root = raw_backend_fs
    committer = open_committer(f"{root}/candidate", fs, storage, initialize=True)
    reader = RetainedReader(committer)
    _, first = admit_read_case(committer, _case(1), step_run_id="a" * 32)
    admit_read_case(committer, _case(9), step_run_id="a" * 32, unit_index=1)
    _, second = admit_read_case(committer, _case(2), step_run_id="b" * 32)
    commit_receipt(committer, first)
    commit_receipt(committer, second)
    current = [
        admit_read_case(
            committer,
            _case(value, owner="fresh"),
            step_run_id="c" * 32,
            unit_index=index,
        )[0]
        for index, value in enumerate((2, 1))
    ]
    hits = lookup_unit_hits(current, reader=reader)
    assert tuple(hit.source_unit_id for hit in hits) == (
        second.delivery.delivery_id,
        first.delivery.delivery_id,
    )
    assert lookup_unit_hits(current[:1], reader=reader) == hits[:1]
    for source in (second, first):
        expected = next(
            group.occurrences
            for group in reader.read_unit(source.delivery.delivery_id).outputs
            if group.role == "data"
        )
        assert expected[0].reference == expected[2].reference
        assert expected[0].reference != expected[1].reference

    missing = admit_read_case(committer, _case(3), step_run_id="c" * 32, unit_index=2)[
        0
    ]
    assert lookup_unit_hits([*current, missing], reader=reader) == hits


@pytest.mark.parametrize(
    "change", ["parameters", "software", "noncacheable", "diagnostic"]
)
def test_unit_cache_lookup_rejects_changed_or_ineligible_current_work(
    raw_backend_fs: Backend, change: str
) -> None:
    fs, storage, root = raw_backend_fs
    committer = open_committer(f"{root}/candidate", fs, storage, initialize=True)
    reader = RetainedReader(committer)
    case = _case()
    _, source = admit_read_case(committer, case, step_run_id="a" * 32)
    commit_receipt(committer, source)
    recipe = case.recipe
    if change == "parameters":
        recipe = recipe.model_copy(update={"params_json": '{"scale":2}'})
    if change == "noncacheable":
        recipe = recipe.model_copy(update={"cacheable": False})
    current, _ = admit_read_case(
        committer,
        case,
        step_run_id="b" * 32,
        recipe=recipe,
        software_digest=("d" if change == "software" else "c") * 64,
        replay_of="e" * 32 if change == "diagnostic" else None,
    )
    assert lookup_unit_hits([current], reader=reader) == ()


@pytest.mark.parametrize(
    "source_kind", ["uncommitted", "failed", "cancelled", "diagnostic", "noncacheable"]
)
def test_unit_cache_lookup_excludes_non_success_sources(
    raw_backend_fs: Backend, source_kind: str
) -> None:
    fs, storage, root = raw_backend_fs
    committer = open_committer(f"{root}/candidate", fs, storage, initialize=True)
    reader = RetainedReader(committer)
    case = _case()
    ref, source = admit_read_case(
        committer,
        case,
        step_run_id="a" * 32,
        recipe=case.recipe.model_copy(update={"cacheable": False})
        if source_kind == "noncacheable"
        else None,
        replay_of="e" * 32 if source_kind == "diagnostic" else None,
    )
    if source_kind in {"failed", "cancelled"}:
        attempt = ref.attempt
        committer.commit_failed_or_cancelled_units(
            [
                FailedUnitCommit(
                    unit_id=uuid4().hex,
                    pipeline_run_id="synthetic-pipeline",
                    step_run_id="a" * 32,
                    step_number=7,
                    unit_index=0,
                    status=source_kind,
                    match_key=attempt.match_key,
                    recipe_digest=attempt.recipe_digest,
                    software_digest=attempt.software_digest,
                    software_cacheable=True,
                    read_beyond_inputs=False,
                    input_roles=("data",),
                    output_roles=(),
                    error="synthetic failure",
                    boundary=boundary_projection(case)
                    if source_kind == "failed"
                    else None,
                    assignment_id=attempt.assignment.assignment_id
                    if source_kind == "failed"
                    else None,
                    artifacts=case.boundary if source_kind == "failed" else None,
                )
            ]
        )
    elif source_kind != "uncommitted":
        commit_receipt(committer, source)
    current, _ = admit_read_case(committer, case, step_run_id="b" * 32)
    assert lookup_unit_hits([current], reader=reader) == ()


def test_a_result_that_depends_on_the_rest_of_the_store_is_not_reused(
    raw_backend_fs: Backend,
) -> None:
    fs, storage, root = raw_backend_fs
    committer = open_committer(f"{root}/candidate", fs, storage, initialize=True)
    reader = RetainedReader(committer)
    case = _case()
    _, source = admit_read_case(
        committer, case, step_run_id="a" * 32, read_beyond_inputs=True
    )
    commit_receipt(committer, source)
    current, _ = admit_read_case(committer, case, step_run_id="b" * 32)
    lookup = lookup_units(
        [current.attempt],
        [current.attempt.match_key],
        committer=committer,
        check_cancelled=lambda: None,
    )
    assert lookup.hits == ()
    assert lookup.searched_store == 1
    _, narrow = admit_read_case(committer, case, step_run_id="c" * 32)
    commit_receipt(committer, narrow)
    (hit,) = lookup_unit_hits([current], reader=reader)
    assert hit.source_unit_id == narrow.delivery.delivery_id
