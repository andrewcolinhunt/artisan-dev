"""A provider digest must remain bound to actual worker-side measurements."""

from __future__ import annotations

from dataclasses import replace
from pathlib import Path
from unittest.mock import Mock

import pytest

from artisan.execution import CalledOperation
from artisan.modal import software
from artisan.modal.bindings import (
    PIXI,
    ModalFunctionRuntime,
    PreparedModalImage,
    RemoteModalCalledOperation,
)
from artisan.modal.software import ModalSoftware
from artisan.operations.examples.data_generator import DataGenerator
from artisan.operations.examples.data_transformer import DataTransformer
from artisan.operations.examples.streaming_echo import StreamingEcho
from artisan.orchestration.runner_api import (
    Environment,
    ExternalCalledOperation,
    InProcessCalledOperation,
    IsolatedLocalCalledOperation,
    PreparedCalleePayload,
    PreparedLocalBindings,
    WorkerTransportHeader,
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
    # Operational placement knobs do not alter ModalSoftware.software_digest.
    for change in (
        {"timeout_seconds": 3600},
        {"memory_mb": 65536},
        {"milli_cpu": 8000},
    ):
        altered = selected.function.model_copy(update=change)
        assert (
            replace(selected, function=altered).software_digest
            == selected.software_digest
        )
    # Opaque image_id and build-plumbing fields do not alter ModalSoftware.software_digest.
    rebuilt_image = image.model_copy(
        update={
            "image_id": "im-rebuilt999",
            "recipe_sha256": "b" * 64,
            "startup": image.startup.model_copy(
                update={
                    "layout": image.startup.layout.model_copy(
                        update={
                            "pixi_sha256": "9" * 64,
                            "worker_entrypoint_sha256": "8" * 64,
                        }
                    ),
                    "launcher": replace(
                        image.startup.launcher,
                        pixi_sha256="9" * 64,
                        system_env_sha256="7" * 64,
                    ),
                }
            ),
        }
    )
    rebuilt = ModalSoftware(
        rebuilt_image,
        replace(selected.local, launcher=rebuilt_image.startup.launcher),
        selected.function.model_copy(update={"image_id": "im-rebuilt999"}),
    )
    assert rebuilt.software_digest == selected.software_digest
    # Scientific GPU type/count changes DO alter ModalSoftware.software_digest.
    gpu_fn = selected.function.model_copy(update={"gpu_count": 1, "gpu_type": "A10G"})
    assert (
        replace(selected, function=gpu_fn).software_digest != selected.software_digest
    )
    gpu_h100 = selected.function.model_copy(update={"gpu_count": 1, "gpu_type": "H100"})
    assert (
        replace(selected, function=gpu_h100).software_digest
        != replace(selected, function=gpu_fn).software_digest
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


def test_software_accepts_in_process_and_remote_callbacks_and_rejects_mismatches(
    prepared: tuple[PreparedModalImage, Environment, Environment],
) -> None:
    import hashlib

    image, _, _ = prepared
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

    # In-process command callback requires command witness.
    valid_in_process = ModalSoftware(
        image,
        PreparedLocalBindings(
            image.startup.worker,
            (),
            PIXI,
            Path("/usr/bin/env"),
            image.startup.launcher,
            command_witness=witness,
            called_operations=(InProcessCalledOperation(contract=command_contract),),
        ),
        function,
    )
    assert valid_in_process.local.called_operations[0].route == "in_process"

    with pytest.raises(ValueError, match="witness differs"):
        ModalSoftware(
            image,
            replace(valid_in_process.local, command_witness=None),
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
            replace(valid_in_process.local, command_witness=None),
            function,
        )

    # Native in-process callback requires no command witness.
    valid_native = ModalSoftware(
        image,
        PreparedLocalBindings(
            image.startup.worker,
            (),
            PIXI,
            Path("/usr/bin/env"),
            image.startup.launcher,
            called_operations=(InProcessCalledOperation(contract=native_contract),),
        ),
        function,
    )
    assert valid_native.local.command_witness is None

    # External marker requires exact 1:1 RemoteModalCalledOperation match.
    payload_bytes = b"sealed-callee-bytes"
    compatibility = image.startup.worker.compatibility
    assert compatibility is not None
    sealed = PreparedCalleePayload(
        header=WorkerTransportHeader(
            compatibility=compatibility,
            payload_sha256=hashlib.sha256(payload_bytes).hexdigest(),
        ),
        payload=payload_bytes,
    )
    callee_digest = "a" * 64
    remote_callee = RemoteModalCalledOperation(
        contract=command_contract,
        app_name="sample-cb-" + "0" * 20,
        image_digest=image.digest,
        base_image=image.base_image,
        builder_version=image.builder_version,
        function=function,
        runtime=image.startup.runtime,
        callee_software_digest=callee_digest,
        callee_payload=sealed,
    )
    external_local = PreparedLocalBindings(
        image.startup.worker,
        (),
        PIXI,
        Path("/usr/bin/env"),
        image.startup.launcher,
        called_operations=(
            ExternalCalledOperation(
                contract=command_contract,
                callee_software_digest=callee_digest,
            ),
        ),
    )
    valid_remote = ModalSoftware(
        image,
        external_local,
        function,
        remote_callees=(remote_callee,),
    )
    # Operational timeout and max_containers changes on remote callee do NOT bust software_digest.
    changed_timeout_remote = remote_callee.model_copy(
        update={"function": function.model_copy(update={"timeout_seconds": 120})}
    )
    assert (
        replace(valid_remote, remote_callees=(changed_timeout_remote,)).software_digest
        == valid_remote.software_digest
    )
    changed_cap_remote = remote_callee.model_copy(update={"max_containers": 12})
    assert (
        replace(valid_remote, remote_callees=(changed_cap_remote,)).software_digest
        == valid_remote.software_digest
    )
    # Scientific GPU change on remote callee DOES bust software_digest.
    changed_gpu_remote = remote_callee.model_copy(
        update={
            "function": function.model_copy(
                update={"gpu_count": 1, "gpu_type": "A100-80GB"}
            )
        }
    )
    assert (
        replace(valid_remote, remote_callees=(changed_gpu_remote,)).software_digest
        != valid_remote.software_digest
    )

    with pytest.raises(ValueError, match="match external called_operations markers"):
        ModalSoftware(image, external_local, function, remote_callees=())

    with pytest.raises(ValueError, match="differs from its local external marker"):
        ModalSoftware(
            image,
            external_local,
            function,
            remote_callees=(
                remote_callee.model_copy(update={"callee_software_digest": "b" * 64}),
            ),
        )

    with pytest.raises(ValueError, match="in-process or external remote callees"):
        ModalSoftware(
            image,
            PreparedLocalBindings(
                image.startup.worker,
                (),
                PIXI,
                Path("/usr/bin/env"),
                image.startup.launcher,
                called_operations=(
                    IsolatedLocalCalledOperation(
                        contract=command_contract,
                        callee_software_digest=callee_digest,
                        callee_payload=sealed,
                    ),
                ),
            ),
            function,
        )
