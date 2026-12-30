"""Tests for ``_extract_arg_descriptions``.

Covers both ``Attributes:`` and ``Args:`` sections, collision precedence,
empty docstrings, and multi-line continuations.
"""

from __future__ import annotations

from pydantic import BaseModel

from artisan.operations.base._param_docs import _extract_arg_descriptions


class TestAttributesSection:
    """``Attributes:`` is the recommended style for Pydantic Params classes."""

    def test_attributes_section_extracted(self) -> None:
        class M(BaseModel):
            """Header.

            Attributes:
                alpha: First field.
                beta: Second field.
            """

            alpha: int = 0
            beta: str = "x"

        assert _extract_arg_descriptions(M) == {
            "alpha": "First field.",
            "beta": "Second field.",
        }

    def test_handles_multiline_descriptions(self) -> None:
        class M(BaseModel):
            """Header.

            Attributes:
                gamma: A field whose description
                    continues onto a second indented line.
            """

            gamma: int = 0

        descriptions = _extract_arg_descriptions(M)
        assert "gamma" in descriptions
        assert "continues onto a second indented line" in descriptions["gamma"]


class TestArgsSection:
    """``Args:`` is accepted for cross-ecosystem compatibility."""

    def test_args_section_extracted(self) -> None:
        class M(BaseModel):
            """Header.

            Args:
                alpha (int): First field.
                beta (str): Second field.
            """

            alpha: int = 0
            beta: str = "x"

        assert _extract_arg_descriptions(M) == {
            "alpha": "First field.",
            "beta": "Second field.",
        }


class TestCollisionPrecedence:
    """``Attributes:`` wins on collision (matches class-field semantics)."""

    def test_both_sections_attributes_wins_collision(self) -> None:
        class M(BaseModel):
            """Header.

            Args:
                alpha (int): From Args section.

            Attributes:
                alpha: From Attributes section.
            """

            alpha: int = 0

        assert _extract_arg_descriptions(M) == {"alpha": "From Attributes section."}

    def test_args_only_field_kept_when_attributes_lacks_it(self) -> None:
        class M(BaseModel):
            """Header.

            Args:
                alpha (int): Only in Args.

            Attributes:
                beta: Only in Attributes.
            """

            alpha: int = 0
            beta: int = 0

        assert _extract_arg_descriptions(M) == {
            "alpha": "Only in Args.",
            "beta": "Only in Attributes.",
        }


class TestEmpty:
    """Graceful behavior when no descriptions are available."""

    def test_empty_docstring_returns_empty_dict(self) -> None:
        class M(BaseModel):
            alpha: int = 0

        assert _extract_arg_descriptions(M) == {}

    def test_summary_only_docstring_returns_empty_dict(self) -> None:
        class M(BaseModel):
            """A one-liner without any sections."""

            alpha: int = 0

        assert _extract_arg_descriptions(M) == {}


class TestStdlibParserEdgeCases:
    """Balanced type parens, embedded colons, stop sections, and precedence."""

    def test_nested_parens_in_type_annotations(self) -> None:
        class M(BaseModel):
            """Header.

            Attributes:
                bounds (dict[str, tuple[int, int]]): Range bounds per channel.
                callback (Callable[(int, int), tuple[(str, int)]]): Pair handler.
                nested (tuple[int, (str, (float, bool))], optional): Deeply nested.
            """

            bounds: dict[str, tuple[int, int]] = {}

        assert _extract_arg_descriptions(M) == {
            "bounds": "Range bounds per channel.",
            "callback": "Pair handler.",
            "nested": "Deeply nested.",
        }

    def test_colons_inside_descriptions_and_types(self) -> None:
        class M(BaseModel):
            """Header.

            Attributes:
                endpoint (str): Target address: host:port (e.g. localhost:8080).
                tagged (Annotated[str, "a:b"]): Value with colon: preserved.
                mode: Selection mode:
                    - fast: skip extra work
                    - full: run all checks
            """

            endpoint: str = ""

        assert _extract_arg_descriptions(M) == {
            "endpoint": "Target address: host:port (e.g. localhost:8080).",
            "tagged": "Value with colon: preserved.",
            "mode": "Selection mode:\n- fast: skip extra work\n- full: run all checks",
        }

    def test_attributes_wins_even_when_declared_before_args(self) -> None:
        class M(BaseModel):
            """Header.

            Attributes:
                alpha: From Attributes.

            Args:
                alpha (int): From Args.
                beta (str): Only in Args.
            """

            alpha: int = 0
            beta: str = "x"

        assert _extract_arg_descriptions(M) == {
            "alpha": "From Attributes.",
            "beta": "Only in Args.",
        }

    def test_multiline_next_line_and_paragraph_descriptions(self) -> None:
        class M(BaseModel):
            """Header.

            Attributes:
                alpha (int):
                    Starts on the next indented line.
                beta: First paragraph.

                    Second indented paragraph.
                gamma: Final field.
            """

            alpha: int = 0
            beta: str = ""
            gamma: bool = False

        assert _extract_arg_descriptions(M) == {
            "alpha": "Starts on the next indented line.",
            "beta": "First paragraph.\n\nSecond indented paragraph.",
            "gamma": "Final field.",
        }

    def test_stops_at_all_non_param_sections(self) -> None:
        for header in (
            "Returns:",
            "Raises:",
            "Note:",
            "Notes:",
            "Example:",
            "Examples:",
            "Yields:",
            "References:",
        ):

            class M(BaseModel):
                alpha: int = 0

            M.__doc__ = f"""Header.

            Attributes:
                alpha: Kept field.

            {header}
                ignored: Should not be parsed as a parameter.
            """
            assert _extract_arg_descriptions(M) == {"alpha": "Kept field."}

    def test_undocumented_params_imports_cleanly_without_description(self) -> None:
        from typing import Any, ClassVar

        from artisan.operations.base.operation_definition import OperationDefinition
        from artisan.registry.schemas import params_schema_for
        from artisan.schemas.specs.input_models import ExecuteInput

        class _UndocOp(OperationDefinition):
            name: ClassVar[str] = "_test_undocumented_param_docs_op"

            class Params(BaseModel):
                raw_value: int = 1

            params: Params = Params()

            def execute_function(self, _inputs: ExecuteInput) -> Any:
                return None

        schema = params_schema_for(_UndocOp)
        assert "raw_value" in schema["properties"]
        assert "description" not in schema["properties"]["raw_value"]

    def test_curator_params_use_field_descriptions(self) -> None:
        from artisan.operations.curator.declare_lineage import DeclareLineage
        from artisan.operations.curator.filter import Filter

        lineage_schema = DeclareLineage.Params.model_json_schema()
        assert "pairing" in lineage_schema["properties"]
        assert "description" in lineage_schema["properties"]["pairing"]

        filter_schema = Filter.Params.model_json_schema()
        for field_name in ("criteria", "passthrough_failures", "chunk_size"):
            assert "description" in filter_schema["properties"][field_name]
        assert filter_schema["properties"]["criteria"]["default"] == []
