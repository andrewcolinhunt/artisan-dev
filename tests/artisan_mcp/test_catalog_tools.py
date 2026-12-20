"""Catalog tool tests: capabilities, list_operations, describe_operation."""

from __future__ import annotations

import pytest


class TestCapabilities:
    def test_reports_versions_and_read_only(self, make_app, invoke) -> None:
        payload = invoke(make_app(), "artisan_capabilities")
        assert payload["artisan_version"]
        assert "server_version" not in payload
        assert payload["read_only"] is True
        assert payload["delta_root"] is None
        assert payload["operations_count"] >= 1

    def test_delta_root_is_withheld(self, make_app, invoke, tmp_path) -> None:
        payload = invoke(make_app(delta_root=tmp_path), "artisan_capabilities")
        assert payload["delta_root"] is None
        assert str(tmp_path) not in str(payload)


class TestListOperations:
    @pytest.mark.parametrize("name", ["data_transformer", "filter"])
    def test_lists_examples_when_loaded(self, make_app, invoke, name) -> None:
        page = invoke(make_app(), "artisan_list_operations", {"query": name})
        assert name in [item["name"] for item in page["items"]]

    def test_load_modules_attributed_in_discovery(self, make_app, invoke) -> None:
        loaded = invoke(make_app(), "artisan_capabilities", {"view": "sources"})
        modules = {s["module"] for s in loaded["items"]}
        assert "artisan.operations.examples" in modules

        bare = invoke(
            make_app(load_modules=None), "artisan_capabilities", {"view": "sources"}
        )
        assert "artisan.operations.examples" not in {s["module"] for s in bare["items"]}

    def test_kind_and_query_filter_and_together(self, make_app, invoke) -> None:
        page = invoke(
            make_app(),
            "artisan_list_operations",
            {"kind": "creator", "query": "transformer"},
        )
        names = [item["name"] for item in page["items"]]
        assert "data_transformer" in names
        assert all("transformer" in n for n in names)
        assert all(item["kind"] == "creator" for item in page["items"])

    def test_pagination_has_more_and_cursor(self, make_app, invoke) -> None:
        app = make_app()
        first = invoke(app, "artisan_list_operations", {"limit": 1})
        assert len(first["items"]) == 1
        assert first["has_more"] is True
        assert first["next_cursor"] is not None

        second = invoke(
            app, "artisan_list_operations", {"limit": 1, "cursor": first["next_cursor"]}
        )
        assert len(second["items"]) == 1
        assert second["items"][0]["name"] != first["items"][0]["name"]

    def test_last_page_has_no_cursor(self, make_app, invoke) -> None:
        app = make_app()
        cursor = None
        seen_cursors: set[str] = set()

        for _ in range(100):
            args: dict[str, int | str] = {"limit": 100}
            if cursor is not None:
                args["cursor"] = cursor
            page = invoke(app, "artisan_list_operations", args)
            if not page["has_more"]:
                break

            cursor = page["next_cursor"]
            assert cursor is not None
            assert cursor not in seen_cursors
            seen_cursors.add(cursor)
        else:
            pytest.fail("operation pagination did not terminate within 100 pages")

        assert page["has_more"] is False
        assert page["next_cursor"] is None

    @pytest.mark.parametrize("limit", [0, -1, 101])
    def test_rejects_out_of_range_limit(self, make_app, invoke_result, limit) -> None:
        result = invoke_result(make_app(), "artisan_list_operations", {"limit": limit})
        assert result.is_error is True
        assert result.structured_content is None

    @pytest.mark.parametrize("cursor", ["", "0", "-1", "01", "²", "999999"])
    def test_rejects_invalid_or_stale_cursor(
        self, make_app, invoke_error, cursor
    ) -> None:
        result = invoke_error(
            make_app(),
            "artisan_list_operations",
            {"limit": 1, "cursor": cursor},
        )
        assert result["code"] == "invalid_evidence_cursor"
        assert result["field"] == "cursor"

    def test_rejects_unknown_kind(self, make_app, invoke_result) -> None:
        result = invoke_result(
            make_app(), "artisan_list_operations", {"kind": "transformer"}
        )
        assert result.is_error is True


class TestDescribeOperation:
    def test_describes_known_op(self, make_app, invoke) -> None:
        meta = invoke(
            make_app(), "artisan_describe_operation", {"name": "data_transformer"}
        )
        assert meta["name"] == "data_transformer"
        assert "params_schema" in meta
        assert "examples" in meta

    def test_unknown_op_returns_envelope(self, make_app, invoke_error) -> None:
        env = invoke_error(
            make_app(), "artisan_describe_operation", {"name": "data_transformr"}
        )
        assert env["code"] == "unknown_operation"
        assert "data_transformer" in env["suggestions"]

    def test_lists_and_describes_composite_with_retention_and_params(
        self, make_app, invoke, invoke_error
    ) -> None:
        app = make_app(
            load_modules="artisan.operations.examples,artisan.composites.examples"
        )
        listed = invoke(
            app,
            "artisan_list_operations",
            {"kind": "composite", "query": "and_score"},
        )
        names = {item["name"] for item in listed["items"]}
        assert {"generate_and_score", "transform_and_score"} <= names
        assert all(item["kind"] == "composite" for item in listed["items"])

        retention = invoke(
            app,
            "artisan_describe_operation",
            {
                "name": "generate_and_score",
                "section": "retention",
                "params": {"count": 2},
            },
        )
        assert retention["section"] == "retention"
        assert retention["kind"] == "composite"
        assert [o["role"] for o in retention["persisted_outputs"]] == [
            "dataset",
            "metrics",
        ]
        assert [
            (e["call_path"], e["role"])
            for e in retention["ephemeral_composite_outputs"]
        ] == [(["generate"], "datasets")]

        bad = invoke_error(
            app,
            "artisan_describe_operation",
            {
                "name": "generate_and_score",
                "section": "all",
                "params": {"count": 2},
            },
        )
        assert bad["code"] == "param_type_mismatch"
        assert bad["field"] == "params"


class TestOperationResource:
    def test_reads_operation_metadata(self, make_app, read_resource) -> None:
        import json

        content = read_resource(make_app(), "artisan://operations/data_transformer")
        meta = json.loads(content.text)
        assert meta["name"] == "data_transformer"

    def test_unknown_operation_returns_envelope(self, make_app, read_resource) -> None:
        import json

        content = read_resource(make_app(), "artisan://operations/not-an-operation")
        error = json.loads(content.text)
        assert error["code"] == "unknown_operation"
        assert "cause" not in error

    def test_oversized_metadata_returns_bounded_reference(
        self, make_app, read_resource, monkeypatch
    ) -> None:
        import json

        import artisan.registry

        metadata = artisan.registry.describe("data_transformer").model_copy(
            update={"description": "x" * 100_000}
        )
        monkeypatch.setattr(artisan.registry, "describe", lambda _name: metadata)

        content = read_resource(make_app(), "artisan://operations/large")
        result = json.loads(content.text)

        assert result["code"] == "evidence_response_too_large"
        assert "section" in result["hint"]
        assert len(content.text) < 1_000
