"""Verify the exact proposed reuse source independently of its journal decision."""

from __future__ import annotations

from functools import partial

from artisan.errors import StoreIntegrityError
from artisan.schemas.execution.admission import AdmissionReference
from artisan.schemas.execution.assignment import SealedDelivery
from artisan.storage.cache.retained_identity import match_inputs
from artisan.storage.core.retained_reader import RetainedReader
from artisan.storage.io.admission import capture_admission


def verify_cache_source(
    admission: AdmissionReference,
    receipt: SealedDelivery,
    *,
    reader: RetainedReader,
) -> None:
    """Prove this source's complete result and exact admitted scientific identity.

    This never substitutes another matching source. Cancellation ordering belongs
    to the journal, which rechecks the current attempt and admission under its
    lock after this content verification. Already durable reuse can consequently
    be revalidated after cancellation without permitting a new selection.
    """
    admission = AdmissionReference.model_validate(admission)
    receipt = SealedDelivery.model_validate(receipt)
    committer = reader.committer
    state = committer.journal.state(admission.attempt.assignment)
    if state is None or (state.attempt, state.admission_digest) != (
        admission.attempt,
        admission.record_digest,
    ):
        msg = "Cache reuse requires the exact current journal-bound admission"
        raise StoreIntegrityError(msg)
    key = admission.attempt.match_key
    if key is None:
        msg = "Current assignment is ineligible for ordinary cache reuse"
        raise StoreIntegrityError(msg)
    if receipt.delivery.attempt.match_key != key:
        msg = "Proposed cache source does not match admitted scientific identity"
        raise StoreIntegrityError(msg)
    with committer._read_snapshot() as read:
        if read.verified_plan(receipt).read_beyond_inputs:
            msg = "A result that depends on the rest of the store cannot be reused"
            raise StoreIntegrityError(msg)
        with (
            capture_admission(
                admission,
                delta_root=committer.delta_root,
                files_root=committer.files_root,
                fs=committer.fs,
                verify_producer=partial(committer._verify_producer, _read=read),
                verify_stored=read.require_stored,
            ) as current,
            reader._capture_inputs(receipt, read) as source,
        ):
            match_inputs(source.record.boundary, current.record.boundary)
        if current.artifacts is None:
            read.require_stored_content(current.record.boundary)
