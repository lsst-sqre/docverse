"""Tests for queue client models, notably the typed progress payload."""

from __future__ import annotations

from datetime import UTC, datetime

from docverse.models import (
    BuildProcessingProgress,
    BuildStatus,
    EditionUpdateRef,
    ExcludedPathScrubBuild,
    ExcludedPathScrubEntry,
    ExcludedPathScrubProgress,
    PublishJobRef,
    QueueJob,
    RetiredBuildStatus,
)
from docverse.models.queue_enums import JobKind, JobStatus


def _build_processing_progress() -> dict[str, object]:
    return {
        "message": "Build processing complete",
        "object_count": 3,
        "total_size_bytes": 1024,
        "editions_updated": [{"slug": "main", "action": "created"}],
        "editions_skipped": [{"slug": "stale"}],
        "publish_jobs": [
            {
                "edition_slug": "main",
                "publish_queue_job_public_id": "0000-0000-0000-05",
            }
        ],
    }


def test_build_processing_progress_typed_fields() -> None:
    """A build payload parses into typed nested models, not raw dicts."""
    progress = BuildProcessingProgress.model_validate(
        _build_processing_progress()
    )

    assert progress.message == "Build processing complete"
    assert progress.object_count == 3
    assert progress.total_size_bytes == 1024

    assert progress.editions_updated is not None
    assert isinstance(progress.editions_updated[0], EditionUpdateRef)
    assert progress.editions_updated[0].slug == "main"
    assert progress.editions_updated[0].action == "created"

    assert progress.editions_skipped is not None
    assert progress.editions_skipped[0].slug == "stale"

    assert progress.publish_jobs is not None
    assert isinstance(progress.publish_jobs[0], PublishJobRef)
    assert progress.publish_jobs[0].edition_slug == "main"
    assert (
        progress.publish_jobs[0].publish_queue_job_public_id
        == "0000-0000-0000-05"
    )


def test_edition_update_ref_has_typed_edition_url() -> None:
    """``edition_url`` is a declared field, not merely an ``extra`` key."""
    url = "https://docverse.example/api/orgs/o/projects/p/editions/main"
    ref = EditionUpdateRef(slug="main", action="created", edition_url=url)

    assert ref.edition_url == url
    assert "edition_url" in EditionUpdateRef.model_fields
    assert ref.model_dump(exclude_none=True)["edition_url"] == url


def test_publish_job_ref_has_typed_job_url() -> None:
    """``job_url`` is a declared field, not merely an ``extra`` key."""
    url = "https://docverse.example/api/orgs/o/jobs/0000-0000-0000-05"
    ref = PublishJobRef(
        edition_slug="main",
        publish_queue_job_public_id="0000-0000-0000-05",
        job_url=url,
    )

    assert ref.job_url == url
    assert "job_url" in PublishJobRef.model_fields
    assert ref.model_dump(exclude_none=True)["job_url"] == url


_BUILD_KEYS = (
    "object_count",
    "total_size_bytes",
    "editions_updated",
    "editions_skipped",
    "publish_jobs",
    "edition_tracking_error",
    "deleted_skipped",
    "stale_skipped",
    "retired_status",
)


def test_non_build_progress_omits_null_build_fields() -> None:
    """A non-build progress serializes to only its real keys + extras.

    Validating a non-build job's progress into ``BuildProcessingProgress``
    leaves every build-specific typed field ``None``; serialization must
    drop them rather than leak them as ``null``.
    """
    progress = BuildProcessingProgress.model_validate(
        {
            "message": "Discovery complete",
            "in_scope_count": 5,
            "enqueued_count": 4,
        }
    )

    dumped = progress.model_dump(mode="json")

    # The shared ``message`` field and the ``extra='allow'`` extras survive.
    assert dumped["message"] == "Discovery complete"
    assert dumped["in_scope_count"] == 5
    assert dumped["enqueued_count"] == 4
    # None of the build-specific typed fields leak as ``null``.
    for key in _BUILD_KEYS:
        assert key not in dumped


def test_build_progress_keeps_set_fields_drops_unset() -> None:
    """A build payload keeps every field it set; only ``None`` fields drop."""
    progress = BuildProcessingProgress.model_validate(
        _build_processing_progress()
    )

    dumped = progress.model_dump(mode="json")

    # Set fields — including nested entries with embedded data — survive.
    assert dumped["object_count"] == 3
    assert dumped["editions_updated"][0]["slug"] == "main"
    assert dumped["publish_jobs"][0]["edition_slug"] == "main"
    # ``edition_tracking_error`` was never set → omitted, not serialized null.
    assert "edition_tracking_error" not in dumped


def test_deleted_skip_progress_is_typed() -> None:
    """The deleted-self skip's progress round-trips as a typed field.

    ``build_processing`` writes ``deleted_skipped`` when it retires a
    build that was deleted before its job ran. Extras would round-trip
    it anyway; declaring it keeps the flag in the generated OpenAPI so
    a client can discover why a job completed without uploading.
    """
    progress = BuildProcessingProgress.model_validate(
        {
            "message": "Build was deleted before processing",
            "deleted_skipped": True,
        }
    )

    assert progress.deleted_skipped is True
    assert "deleted_skipped" in BuildProcessingProgress.model_fields
    dumped = progress.model_dump(mode="json")
    assert dumped["deleted_skipped"] is True


def test_stale_skip_progress_is_typed() -> None:
    """The stale-build skip's progress round-trips as a typed field.

    ``build_processing`` writes ``stale_skipped`` when a newer build in
    the same project, Git ref and alternate name supersedes this one
    before it is published. Declaring the flag lets ``docverse upload``
    read it without digging through extras, and puts it in the generated
    OpenAPI so a caller can tell a superseded build from a real publish.
    """
    progress = BuildProcessingProgress.model_validate(
        {
            "message": "Stale build skipped; superseded by build id 42",
            "stale_skipped": True,
            "latest_build_id": 42,
        }
    )

    assert progress.stale_skipped is True
    assert "stale_skipped" in BuildProcessingProgress.model_fields
    schema = BuildProcessingProgress.model_json_schema(mode="serialization")
    assert "stale_skipped" in schema["properties"]
    assert progress.model_dump(mode="json")["stale_skipped"] is True


def test_retired_status_progress_is_typed() -> None:
    """A mid-upload close-out's ``retired_status`` parses into the enum.

    ``build_processing`` names the status it found on a build retired
    underneath it. Extras would round-trip the key anyway; declaring it
    puts the value in the generated OpenAPI schema as an enum a caller
    can switch on.
    """
    progress = BuildProcessingProgress.model_validate(
        {
            "message": "Build was superseded while it was processing",
            "retired_status": "superseded",
        }
    )

    assert progress.retired_status is RetiredBuildStatus.superseded
    assert "retired_status" in BuildProcessingProgress.model_fields
    assert progress.model_dump(mode="json")["retired_status"] == "superseded"


def test_retired_status_missing_is_representable() -> None:
    """A vanished build row is named ``missing``, not dropped as ``None``.

    ``missing`` is not a persisted build status — the row is gone — so
    it lives only here. Writing ``None`` instead made that outcome
    unrepresentable, because the drop-``None`` serializer stripped it.
    """
    progress = BuildProcessingProgress.model_validate(
        {
            "message": "Build row disappeared while it was processing",
            "retired_status": "missing",
        }
    )

    assert progress.retired_status is RetiredBuildStatus.missing
    assert progress.model_dump(mode="json")["retired_status"] == "missing"


def test_retired_build_status_is_build_status_plus_missing() -> None:
    """Every ``BuildStatus`` is a member, and ``missing`` is the only extra.

    The worker names whatever status its re-read found, so a narrower
    enum would reject a payload it really writes — the API validates
    stored ``progress`` through this model, and a rejection there turns
    a job listing into a 500. Totality also keeps the server's
    ``BuildStatus -> RetiredBuildStatus`` lookup from raising inside the
    close-out that exists to stop exceptions escaping.
    """
    build_values = {status.value for status in BuildStatus}
    retired_values = {status.value for status in RetiredBuildStatus}

    assert build_values < retired_values
    assert retired_values - build_values == {RetiredBuildStatus.missing.value}


def test_build_processing_progress_allows_extra_keys() -> None:
    """Unknown keys (e.g. latest_build_id) survive via ``extra='allow'``."""
    progress = BuildProcessingProgress.model_validate(
        {
            "message": "Stale build skipped",
            "stale_skipped": True,
            "latest_build_id": 42,
        }
    )

    assert "latest_build_id" not in BuildProcessingProgress.model_fields
    dumped = progress.model_dump(exclude_none=True)
    assert dumped["latest_build_id"] == 42


def _queue_job(**overrides: object) -> dict[str, object]:
    base: dict[str, object] = {
        "self_url": "https://example.com/queue/jobs/0000-0000-0000-05",
        "id": "0000-0000-0000-05",
        "kind": JobKind.build_processing,
        "status": JobStatus.completed,
        "date_created": datetime(2026, 1, 1, tzinfo=UTC),
    }
    base.update(overrides)
    return base


def test_queue_job_progress_is_build_processing_model() -> None:
    """``QueueJob.progress`` validates a build payload into the typed model."""
    job = QueueJob.model_validate(
        _queue_job(progress=_build_processing_progress())
    )

    assert isinstance(job.progress, BuildProcessingProgress)
    assert job.progress.editions_updated is not None
    assert job.progress.editions_updated[0].slug == "main"


def test_queue_job_progress_preserves_non_build_payload() -> None:
    """A non-build kind's progress round-trips unchanged via ``extra``."""
    job = QueueJob.model_validate(
        _queue_job(
            kind=JobKind.keeper_sync_run_discovery,
            progress={
                "message": "Discovery complete",
                "in_scope_count": 5,
                "enqueued_count": 4,
            },
        )
    )

    assert job.progress is not None
    dumped = job.progress.model_dump(exclude_none=True)
    assert dumped["in_scope_count"] == 5
    assert dumped["enqueued_count"] == 4


def test_queue_job_progress_none() -> None:
    """A job with no progress yields ``None``."""
    job = QueueJob.model_validate(_queue_job())
    assert job.progress is None


def test_queue_job_subject_back_reference_fields_default_none() -> None:
    """The subject back-reference URL fields are declared and optional."""
    job = QueueJob.model_validate(_queue_job())

    assert job.build_url is None
    assert job.edition_url is None
    assert job.subject_url is None
    for name in ("build_url", "edition_url", "subject_url"):
        assert name in QueueJob.model_fields


def test_queue_job_keeper_sync_run_id_is_base32_string() -> None:
    """``keeper_sync_run_id`` carries the run's Base32 public id as a string.

    Locks the API contract change from an integer FK to the run's Base32
    public identifier; the value round-trips through validate/dump and
    defaults to ``None`` for jobs not attributed to a run.
    """
    job = QueueJob.model_validate(
        _queue_job(keeper_sync_run_id="AAAA-BBBB-CCCC-05")
    )
    assert job.keeper_sync_run_id == "AAAA-BBBB-CCCC-05"
    dumped = job.model_dump(mode="json")
    assert dumped["keeper_sync_run_id"] == "AAAA-BBBB-CCCC-05"

    unattributed = QueueJob.model_validate(_queue_job())
    assert unattributed.keeper_sync_run_id is None


def test_queue_job_subject_back_reference_fields_round_trip() -> None:
    """The back-reference URLs survive a validate round-trip."""
    build = "https://example.com/orgs/o/projects/p/builds/0000-0000-0000-05"
    edition = "https://example.com/orgs/o/projects/p/editions/main"
    job = QueueJob.model_validate(
        _queue_job(build_url=build, edition_url=edition, subject_url=edition)
    )

    assert job.build_url == build
    assert job.edition_url == edition
    assert job.subject_url == edition


def _scrub_progress() -> dict[str, object]:
    return {
        "dry_run": True,
        "builds_examined": 3,
        "builds_affected": 1,
        "objects_removed": 3,
        "bytes_removed": 4200,
        "builds_failed": 1,
        "builds": [
            {
                "build_id": "0000-0000-0000-05",
                "build_url": (
                    "https://example.com/orgs/o/projects/p/builds/"
                    "0000-0000-0000-05"
                ),
                "edition_slugs": ["__main"],
                "entries": [
                    {
                        "path": ".doctrees/",
                        "object_count": 2,
                        "total_size_bytes": 4096,
                    },
                    {
                        "path": ".buildinfo",
                        "object_count": 1,
                        "total_size_bytes": 104,
                    },
                ],
            },
            {
                "build_id": "0000-0000-0000-06",
                "edition_slugs": [],
                "entries": [],
                "error": "ObjectStoreError: listing refused",
            },
        ],
    }


def test_excluded_path_scrub_progress_typed_fields() -> None:
    """A scrub report parses into typed counters, rows and entries."""
    progress = ExcludedPathScrubProgress.model_validate(_scrub_progress())

    assert progress.dry_run is True
    assert progress.builds_examined == 3
    assert progress.builds_affected == 1
    assert progress.objects_removed == 3
    assert progress.bytes_removed == 4200
    assert progress.builds_failed == 1

    affected, failed = progress.builds
    assert isinstance(affected, ExcludedPathScrubBuild)
    assert affected.build_id == "0000-0000-0000-05"
    assert affected.build_url is not None
    assert affected.edition_slugs == ["__main"]
    assert affected.error is None
    assert [entry.path for entry in affected.entries] == [
        ".doctrees/",
        ".buildinfo",
    ]
    assert isinstance(affected.entries[0], ExcludedPathScrubEntry)
    assert affected.entries[0].object_count == 2
    assert affected.entries[0].total_size_bytes == 4096

    assert failed.build_url is None
    assert failed.error == "ObjectStoreError: listing refused"


def test_queue_job_progress_is_scrub_model_for_scrub_kind() -> None:
    """``QueueJob.progress`` types a scrub job's payload as the scrub model.

    The model is chosen by the job's ``kind``, so the build-processing
    model's ``extra='allow'`` cannot swallow a scrub report as untyped
    extras.
    """
    job = QueueJob.model_validate(
        _queue_job(
            kind=JobKind.excluded_path_scrub, progress=_scrub_progress()
        )
    )

    assert isinstance(job.progress, ExcludedPathScrubProgress)
    assert job.progress.builds[0].entries[0].path == ".doctrees/"


def test_queue_job_scrub_progress_round_trips_through_json() -> None:
    """A dumped scrub job validates back into the scrub model."""
    job = QueueJob.model_validate(
        _queue_job(
            kind=JobKind.excluded_path_scrub, progress=_scrub_progress()
        )
    )

    again = QueueJob.model_validate_json(job.model_dump_json())

    assert isinstance(again.progress, ExcludedPathScrubProgress)
    assert again.progress == job.progress


def test_queue_job_scrub_shaped_progress_of_other_kind_stays_build() -> None:
    """Only the scrub kind selects the scrub model, whatever the keys."""
    job = QueueJob.model_validate(
        _queue_job(kind=JobKind.purgatory_cleanup, progress={"dry_run": True})
    )

    assert isinstance(job.progress, BuildProcessingProgress)
    assert job.progress.model_dump(mode="json") == {"dry_run": True}


def test_excluded_path_scrub_progress_types_skipped_builds() -> None:
    """A build a real scrub left alone carries its reason, and is counted.

    Reports written before skips existed still parse, with no skips.
    """
    progress = ExcludedPathScrubProgress.model_validate(
        {
            **_scrub_progress(),
            "dry_run": False,
            "builds_skipped": 1,
            "builds": [
                {
                    "build_id": "0000-0000-0000-07",
                    "entries": [
                        {
                            "path": ".buildinfo",
                            "object_count": 1,
                            "total_size_bytes": 104,
                        }
                    ],
                    "skip_reason": "the build was deleted during the scrub",
                }
            ],
        }
    )
    legacy = ExcludedPathScrubProgress.model_validate(_scrub_progress())

    assert progress.builds_skipped == 1
    assert progress.builds[0].skip_reason == (
        "the build was deleted during the scrub"
    )
    assert progress.builds[0].error is None
    assert legacy.builds_skipped == 0
    assert all(row.skip_reason is None for row in legacy.builds)
