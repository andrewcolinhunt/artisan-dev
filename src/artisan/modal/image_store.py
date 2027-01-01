"""Reuse completed images and resolve each declared source once per submission."""

from __future__ import annotations

import hashlib
import json
import uuid
from collections.abc import Sequence
from dataclasses import dataclass
from pathlib import Path

from pydantic import ValidationError

from artisan.modal.bindings import PreparedModalImage
from artisan.modal.preparation import BASE_IMAGE
from artisan.orchestration.runner_api import (
    Environment,
    EnvironmentSource,
    PreparedNativeEnvironment,
    verify_container_source,
)


class MissingPreparedImage(ValueError):
    """No complete image covers the requested software definition."""


@dataclass(frozen=True)
class ImageSelection:
    """One resolved image and its distinct authored environment selections."""

    image: PreparedModalImage
    targets: dict[Environment, PreparedNativeEnvironment]


def publish_image(binding: PreparedModalImage, *, cache_root: Path) -> Path:
    """Publish completed image preparation independently of endpoint deployment."""
    layout = binding.startup.layout
    request = {
        "worker": layout.worker_source,
        "targets": [target.digest for target in binding.startup.targets],
        "base": binding.base_image,
    }
    digest = hashlib.sha256(
        json.dumps(request, sort_keys=True, separators=(",", ":")).encode()
    ).hexdigest()
    destination = cache_root / "modal" / "images" / digest / "binding.json"
    destination.parent.mkdir(parents=True, exist_ok=True)
    temporary = destination.with_name(uuid.uuid4().hex + ".tmp")
    try:
        temporary.write_text(binding.model_dump_json())
        temporary.replace(destination)
    finally:
        temporary.unlink(missing_ok=True)
    return destination


def _source_matches(
    declaration: Environment,
    target: PreparedNativeEnvironment,
    observed: dict[tuple[Environment, EnvironmentSource, str], bool],
    *,
    cache_root: Path,
) -> bool:
    key = declaration, target.source, target.platform
    if key not in observed:
        try:
            verify_container_source(
                declaration,
                target.source,
                target.platform,
                cache_root=cache_root,
            )
        except (FileNotFoundError, ValueError):
            observed[key] = False
        else:
            observed[key] = True
    return observed[key]


def _select_target(
    binding: PreparedModalImage,
    declaration: Environment,
    observed: dict[tuple[Environment, EnvironmentSource, str], bool],
    *,
    cache_root: Path,
) -> PreparedNativeEnvironment:
    matches = [
        target
        for target in binding.startup.targets
        if target.source.name == declaration.name
        and _source_matches(declaration, target, observed, cache_root=cache_root)
    ]
    if not matches:
        message = "No unchanged image environment; prepare explicitly"
        raise MissingPreparedImage(message)
    if len(matches) != 1:
        message = "Prepared image has conflicting environment selections"
        raise ValueError(message)
    return matches[0]


def _select_image(
    binding: PreparedModalImage,
    worker: Environment,
    tools: Sequence[Environment],
    package_names: tuple[str, ...],
    observed: dict[tuple[Environment, EnvironmentSource, str], bool],
    *,
    cache_root: Path,
) -> ImageSelection:
    targets = {
        declaration: _select_target(
            binding, declaration, observed, cache_root=cache_root
        )
        for declaration in dict.fromkeys((worker, *tools))
    }
    expected_digests = {target.source.digest for target in targets.values()}
    actual_digests = {target.source.digest for target in binding.startup.targets}
    if actual_digests != expected_digests:
        message = "Prepared image targets differ from exact selection"
        raise MissingPreparedImage(message)
    selected = targets[worker]
    compatibility = selected.compatibility
    if (
        selected != binding.startup.worker
        or compatibility is None
        or set(package_names) - {package.name for package in compatibility.packages}
    ):
        message = "Prepared image lacks worker package coverage; prepare explicitly"
        raise MissingPreparedImage(message)
    return ImageSelection(binding, targets)


def lookup_image(
    worker: Environment,
    tools: Sequence[Environment],
    *,
    package_names: tuple[str, ...],
    cache_root: Path,
    base_image: str = BASE_IMAGE,
) -> ImageSelection:
    """Resolve complete image coverage without SDK calls or provisioning.

    Distinct call paths reuse their declaration's selected target. The local
    source observations last for this lookup only; subsequent submissions read
    current authored inputs again. Invalid or ambiguous bindings remain errors.
    """
    observed: dict[tuple[Environment, EnvironmentSource, str], bool] = {}
    matches = []
    for path in sorted(cache_root.glob("modal/images/*/binding.json")):
        raw = path.read_bytes()
        try:
            parsed = json.loads(raw)
        except (UnicodeDecodeError, json.JSONDecodeError) as exc:
            msg = f"Invalid JSON in Modal image binding {path}: {exc}"
            raise ValueError(msg) from exc
        if not isinstance(parsed, dict):
            msg = f"Invalid JSON object in Modal image binding {path}"
            raise ValueError(msg)
        try:
            binding = PreparedModalImage.model_validate(parsed)
        except ValidationError:
            continue
        if binding.base_image != base_image:
            continue
        try:
            selected = _select_image(
                binding,
                worker,
                tools,
                package_names,
                observed,
                cache_root=cache_root,
            )
        except MissingPreparedImage:
            continue
        matches.append(selected)
    if not matches:
        message = "No compatible prepared Modal image; prepare explicitly"
        raise MissingPreparedImage(message)
    if len(matches) != 1:
        message = "Ambiguous prepared Modal images; use an unambiguous cache"
        raise ValueError(message)
    return matches[0]
