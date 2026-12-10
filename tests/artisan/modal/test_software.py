"""A provider digest must remain bound to actual worker-side measurements."""

from __future__ import annotations

from dataclasses import replace
from pathlib import Path
from unittest.mock import Mock

import pytest

from artisan.execution import CalledOperation
from artisan.modal import software
from artisan.modal.bindings import PIXI, ModalFunctionRuntime, PreparedModalImage
from artisan.modal.software import ModalSoftware
from artisan.operations.examples.csv_head import CsvHead
from artisan.operations.examples.data_generator import DataGenerator
from artisan.operations.examples.data_transformer import DataTransformer
from artisan.operations.examples.streaming_echo import StreamingEcho
from artisan.orchestration.runner_api import (
    Environment,
    PreparedCalledOperation,
    PreparedLocalBindings,
    PreparedNativeEnvironment,
    PreparedToolBinding,
    compile_definition,
)


def binding(image: PreparedModalImage) -> ModalSoftware:
    local = PreparedLocalBindings(
        image.startup.worker,
        (),
        PIXI,
        Path("/usr/bin/env"),
        image.startup.launcher,
    )
    function = ModalFunctionRuntime(
        image_id=image.image_id,
        milli_cpu=1000,
        memory_mb=1024,
        gpu_count=0,
        gpu_type="",
        max_inputs=1,
        timeout_seconds=60,
    )
    return ModalSoftware(image, local, function)


def test_verification_measures_provider_before_trusted_local_science(
    prepared: tuple[PreparedModalImage, Environment, Environment],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    image, _, _ = prepared
    selected = binding(image)
    plan = compile_definition(DataTransformer)
    seen = []
    monkeypatch.setattr(
        software, "verify_modal_runtime", lambda value: seen.append(value)
    )
    monkeypatch.setattr(
        software, "verify_modal_function", lambda value: seen.append(value)
    )
    monkeypatch.setattr(
        PreparedLocalBindings, "verify", lambda self, _plan: seen.append(self)
    )
    assert not hasattr(selected, "verify_worker")
    selected.verify(plan)
    assert seen == [
        image.startup.runtime,
        selected.function,
        selected.local,
    ]
    assert selected.software_cacheable
    assert selected.application_modules == ()
    assert selected.compatibility == image.startup.worker.compatibility
    altered = selected.function.model_copy(update={"timeout_seconds": 61})
    assert (
        replace(selected, function=altered).software_digest != selected.software_digest
    )


def test_actual_provider_mismatch_cannot_be_hidden_by_controller_digest(
    prepared: tuple[PreparedModalImage, Environment, Environment],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    image, _, _ = prepared
    selected = binding(image)
    plan = compile_definition(DataTransformer)
    expected = selected.software_digest
    monkeypatch.setattr(software, "verify_modal_runtime", Mock())
    monkeypatch.setattr(
        software,
        "verify_modal_function",
        Mock(side_effect=ValueError("actual image differs")),
    )
    entered = Mock()
    monkeypatch.setattr(PreparedLocalBindings, "verify", entered)
    assert selected.software_digest == expected
    with pytest.raises(ValueError, match="actual image differs"):
        selected.verify(plan)
    entered.assert_not_called()


def test_software_rejects_foreign_image_launcher_or_unqualified_gpu(
    prepared: tuple[PreparedModalImage, Environment, Environment],
) -> None:
    image, _, _ = prepared
    selected = binding(image)
    with pytest.raises(ValueError, match="identities differ"):
        replace(
            selected,
            function=selected.function.model_copy(update={"image_id": "im-other"}),
        )
    with pytest.raises(ValueError, match="native image layout"):
        replace(selected, local=replace(selected.local, pixi=Path("/unqualified/pixi")))
    with pytest.raises(ValueError, match="native image layout"):
        replace(
            selected,
            local=replace(
                selected.local,
                worker=selected.local.worker.model_copy(
                    update={"workspace": Path("/unqualified/workspace")}
                ),
            ),
        )
    with pytest.raises(ValueError, match="qualified allocation profile"):
        replace(
            selected,
            function=selected.function.model_copy(
                update={"gpu_count": 1, "gpu_type": "A10G"}
            ),
        )


def test_software_accepts_prepared_command_callbacks_and_rejects_invalid_bindings(
    prepared: tuple[PreparedModalImage, Environment, Environment],
) -> None:
    image, _, _ = prepared
    tool_target = next(
        target for target in image.startup.targets if target.source.name == "tool"
    )
    witness = image.startup.layout.witness
    assert witness is not None
    function = ModalFunctionRuntime(
        image_id=image.image_id,
        milli_cpu=1000,
        memory_mb=1024,
        gpu_count=0,
        gpu_type="",
        max_inputs=1,
        timeout_seconds=60,
    )
    command_contract = compile_definition(
        DataTransformer, called_operations={"tool": CalledOperation(StreamingEcho)}
    ).recipe.called_operations[0]
    native_contract = compile_definition(
        DataTransformer, called_operations={"gen": CalledOperation(DataGenerator)}
    ).recipe.called_operations[0]
    adapter_contract = compile_definition(
        DataTransformer, called_operations={"head": CalledOperation(CsvHead)}
    ).recipe.called_operations[0]

    valid_custom = ModalSoftware(
        image,
        PreparedLocalBindings(
            image.startup.worker,
            (),
            PIXI,
            Path("/usr/bin/env"),
            image.startup.launcher,
            command_witness=witness,
            called_operations=(
                PreparedCalledOperation(
                    contract=command_contract,
                    environment_key=("tool", "pixi.toml"),
                    target=tool_target,
                ),
            ),
        ),
        function,
    )
    assert valid_custom.local.called_operations[0].target == tool_target

    valid_inherited = ModalSoftware(
        image,
        PreparedLocalBindings(
            image.startup.worker,
            (),
            PIXI,
            Path("/usr/bin/env"),
            image.startup.launcher,
            command_witness=witness,
            called_operations=(
                PreparedCalledOperation(
                    contract=command_contract,
                    environment_key=None,
                    target=None,
                ),
            ),
        ),
        function,
    )
    assert valid_inherited.local.called_operations[0].target is None

    outside_target = PreparedNativeEnvironment(
        source=tool_target.source,
        platform="linux-64",
        workspace=Path("/outside/workspace"),
        prefix=Path("/outside/workspace/.pixi/envs/tool"),
    )
    with pytest.raises(ValueError, match="outside the prepared image"):
        ModalSoftware(
            image,
            replace(
                valid_custom.local,
                called_operations=(
                    PreparedCalledOperation(
                        contract=command_contract,
                        environment_key=("tool", "pixi.toml"),
                        target=outside_target,
                    ),
                ),
            ),
            function,
        )

    with pytest.raises(ValueError, match="witness differs"):
        ModalSoftware(
            image,
            replace(valid_custom.local, command_witness=None),
            function,
        )

    witnessless_image = image.model_copy(
        update={
            "startup": image.startup.model_copy(
                update={
                    "layout": image.startup.layout.model_copy(update={"witness": None})
                }
            )
        }
    )
    with pytest.raises(ValueError, match="measured command witness"):
        ModalSoftware(
            witnessless_image,
            replace(valid_custom.local, command_witness=None),
            function,
        )

    with pytest.raises(ValueError, match="declared environment"):
        ModalSoftware(
            image,
            replace(
                valid_custom.local,
                called_operations=(
                    PreparedCalledOperation(
                        contract=command_contract,
                        environment_key=("tool", "pixi.toml"),
                        target=None,
                    ),
                ),
            ),
            function,
        )

    with pytest.raises(ValueError, match="prepared worker environment"):
        ModalSoftware(
            image,
            PreparedLocalBindings(
                image.startup.worker,
                (),
                PIXI,
                Path("/usr/bin/env"),
                image.startup.launcher,
                called_operations=(
                    PreparedCalledOperation(
                        contract=native_contract,
                        environment_key=None,
                        target=tool_target,
                    ),
                ),
            ),
            function,
        )

    with pytest.raises(ValueError, match="prepared worker environment"):
        ModalSoftware(
            image,
            replace(
                valid_custom.local,
                called_operations=(
                    PreparedCalledOperation(
                        contract=adapter_contract,
                        environment_key=("tool", "pixi.toml"),
                        target=tool_target,
                    ),
                ),
            ),
            function,
        )

    with pytest.raises(ValueError, match="prepared worker environment"):
        ModalSoftware(
            image,
            replace(
                valid_custom.local,
                tools=(PreparedToolBinding((), tool_target),),
            ),
            function,
        )
