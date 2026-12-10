"""Pydantic models for build resources."""

from __future__ import annotations

from datetime import datetime
from enum import StrEnum
from typing import Annotated

from pydantic import BaseModel, ConfigDict, Field

from ._examples import (
    EXAMPLE_BUILD_ID,
    EXAMPLE_BUILD_URL,
    EXAMPLE_JOB_ID,
    EXAMPLE_JOB_URL,
    EXAMPLE_PROJECT_URL,
)

__all__ = [
    "Build",
    "BuildAnnotations",
    "BuildCreate",
    "BuildStatus",
    "BuildUpdate",
    "ExcludedPathScrubAccepted",
    "ExcludedPathScrubRequest",
]


class BuildAnnotations(BaseModel):
    """Well-known provenance fields for build annotations.

    All fields are optional. The model uses ``extra="allow"`` so callers
    can attach arbitrary additional metadata.
    """

    model_config = ConfigDict(extra="allow")

    commit_sha: str | None = Field(
        default=None,
        description="Git commit SHA for the build.",
        examples=["6c8b2f01a5d34e1c9f0b2ad37e8c5d914f6a7b3c"],
    )

    github_repository: str | None = Field(
        default=None,
        description="GitHub repository (owner/repo) that produced the build.",
        examples=["lsst/pipelines_lsst_io"],
    )

    github_run_id: str | None = Field(
        default=None,
        description="GitHub Actions run ID.",
        examples=["16768139904"],
    )

    github_run_url: str | None = Field(
        default=None,
        description="Full URL to the GitHub Actions run.",
        examples=[
            (
                "https://github.com/lsst/pipelines_lsst_io/actions/runs/"
                "16768139904"
            )
        ],
    )

    github_run_attempt: str | None = Field(
        default=None, description="GitHub Actions run attempt number."
    )

    github_workflow: str | None = Field(
        default=None, description="GitHub Actions workflow name."
    )

    github_actor: str | None = Field(
        default=None, description="GitHub user or app that triggered the run."
    )

    github_event_name: str | None = Field(
        default=None,
        description="GitHub event that triggered the workflow (e.g. push).",
    )

    ci_platform: str | None = Field(
        default=None,
        description=(
            "CI platform that produced the build (e.g. github-actions)."
        ),
    )


class BuildStatus(StrEnum):
    """Status of a documentation build.

    - ``pending`` — the build row exists and Docverse is waiting for the
      tarball upload.
    - ``uploaded`` — signal value used in PATCH requests to indicate
      upload completion. Never persisted or returned: the server
      transitions the build directly from ``pending`` to ``processing``
      when it receives this signal.
    - ``processing`` — a background job is unpacking the upload and
      updating tracking editions.
    - ``completed`` — processing finished successfully.
    - ``failed`` — processing failed; see the build's job for errors.
    - ``superseded`` — a newer build for the same project, Git ref and
      alternate name (``(project, git_ref, alternate_name)``, where a
      build with no alternate name is its own scope) took over before
      this one was processed. Nothing was wrong with the build; it will
      never be published.
    - ``cancelled`` — the build was deleted before processing finished.
      It will never be published.

    The members split into two halves plus one signal value, and
    :attr:`is_unfinished` / :attr:`is_terminal` are the single
    definition of that split. Server-side it decides which statuses a
    transition may start from, which ones stamp ``date_completed``, and
    which ones make a retirement helper stand down rather than write;
    client-side it is what "has this build stopped moving?" means to
    anything polling a build.
    """

    pending = "pending"
    uploaded = "uploaded"
    processing = "processing"
    completed = "completed"
    failed = "failed"
    superseded = "superseded"
    cancelled = "cancelled"

    @property
    def is_unfinished(self) -> bool:
        """Whether the build can still leave this status on its own.

        True for exactly the statuses that mean somebody is still going
        to act on the build: it is waiting for a worker, or a worker has
        it. False for :attr:`uploaded`, which is a request signal rather
        than a state a row is ever found in.
        """
        return self in _UNFINISHED_BUILD_STATUSES

    @property
    def is_terminal(self) -> bool:
        """Whether this status is the build's final answer.

        A terminal build keeps the status it earned: nothing in the
        server transitions out of one, and every entry into one stamps
        ``date_completed``. :attr:`uploaded` is not terminal either — a
        build is never persisted in it.
        """
        return self in _TERMINAL_BUILD_STATUSES


_UNFINISHED_BUILD_STATUSES: frozenset[BuildStatus] = frozenset(
    {BuildStatus.pending, BuildStatus.processing}
)
"""The only statuses a build can still leave under its own power.

The one hand-maintained half of the partition; everything else is
derived from it, so a status added to :class:`BuildStatus` lands in
:data:`_TERMINAL_BUILD_STATUSES` unless it is listed here.
"""

_TERMINAL_BUILD_STATUSES: frozenset[BuildStatus] = (
    frozenset(BuildStatus)
    - _UNFINISHED_BUILD_STATUSES
    - {BuildStatus.uploaded}
)
"""Statuses a build never leaves once it has them.

Derived rather than listed so it cannot drift from
:data:`_UNFINISHED_BUILD_STATUSES`. ``uploaded`` is subtracted because
it is a PATCH signal the server turns into ``processing`` — it is never
written to a row, so calling it terminal would be a lie the retirement
helpers would act on.
"""


class BuildCreate(BaseModel):
    """Request model for creating a build."""

    model_config = ConfigDict(extra="forbid")

    git_ref: Annotated[
        str,
        Field(
            min_length=1,
            max_length=256,
            description="Git ref (branch, tag, or SHA) for this build.",
            examples=["main", "v1.0.0"],
        ),
    ]

    alternate_name: str | None = Field(
        default=None,
        max_length=128,
        description=(
            "Deployment variant scope for the build (e.g., 'usdf-dev'). "
            "When set, the build is matched only by alternate-aware editions."
        ),
    )

    content_hash: str | None = Field(
        default=None,
        pattern=r"^sha256:[a-f0-9]{64}$",
        description=(
            "Deprecated transport-integrity digest of the uploaded "
            "tarball. Optional, and makes no claim about the build's "
            "content identity: the server computes that itself while "
            "processing the upload and overwrites this value when the "
            "build completes. Supply it only as provenance for what the "
            "client believed it sent; omitting it is preferred, and it "
            "will be removed in a future release. When present it must "
            "still be a 'sha256:'-prefixed hex digest."
        ),
        examples=[
            (
                "sha256:abcdef0123456789abcdef0123456789abcdef0123456789"
                "abcdef0123456789"
            )
        ],
        # Set through ``json_schema_extra`` rather than ``Field(
        # deprecated=...)``: the latter also emits a runtime
        # ``DeprecationWarning`` on every access, which this deprecation
        # deliberately avoids. The flag is what client codegen reads to
        # keep the field out of newly generated SDKs.
        json_schema_extra={"deprecated": True},
    )

    annotations: BuildAnnotations | None = Field(
        default=None,
        description="Arbitrary metadata annotations for the build.",
    )


class Build(BaseModel):
    """Response model for a build."""

    model_config = ConfigDict(from_attributes=True)

    self_url: str = Field(
        description="URL to this build resource.",
        examples=[EXAMPLE_BUILD_URL],
    )

    project_url: str = Field(
        description="URL to the parent project.",
        examples=[EXAMPLE_PROJECT_URL],
    )

    id: str = Field(
        description="Public Crockford Base32 identifier for the build.",
        examples=[EXAMPLE_BUILD_ID],
    )

    git_ref: str = Field(
        description="Git ref (branch, tag, or SHA) for this build.",
        examples=["main"],
    )

    alternate_name: str | None = Field(
        default=None,
        description=(
            "Deployment variant scope for the build (e.g., 'usdf-dev')."
        ),
    )

    content_hash: str = Field(
        description=(
            "Content identity of the build. On a 'completed' build this "
            "is the server-computed digest of the build's file manifest, "
            "which is what lets the same content converge on one identity "
            "however it arrived. Before completion — while the build is "
            "'pending' or 'processing' — it holds the deprecated "
            "client-supplied tarball digest, or a placeholder of 64 zeros "
            "when the client supplied none, and describes nothing about "
            "the content."
        ),
        examples=[
            (
                "sha256:abcdef0123456789abcdef0123456789abcdef0123456789"
                "abcdef0123456789"
            )
        ],
    )

    status: BuildStatus = Field(description="Current status of the build.")

    upload_url: str | None = Field(
        default=None,
        description="Pre-signed URL for uploading the build tarball.",
        examples=[
            (
                "https://staging-bucket.s3.amazonaws.com/uploads/"
                "1txq-55pj-1x5m-16.tar.gz?X-Amz-Signature=0ad34c"
            )
        ],
    )

    job_url: str | None = Field(
        default=None,
        description="URL to the job processing this build.",
        examples=[EXAMPLE_JOB_URL],
    )

    object_count: int | None = Field(
        default=None,
        description="Number of objects in the build.",
    )

    total_size_bytes: int | None = Field(
        default=None,
        description="Total size of all objects in bytes.",
    )

    uploader: str = Field(
        description="Username of the person who uploaded the build.",
        examples=["jdoe"],
    )

    annotations: BuildAnnotations | None = Field(
        default=None,
        description="Arbitrary metadata annotations for the build.",
    )

    date_created: datetime = Field(
        description="Timestamp when the build was created."
    )

    date_uploaded: datetime | None = Field(
        default=None,
        description="Timestamp when upload completed and processing began.",
    )

    date_completed: datetime | None = Field(
        default=None,
        description="Timestamp when processing completed or failed.",
    )

    date_purged: datetime | None = Field(
        default=None,
        description=(
            "Timestamp when the build's object-store content was "
            "permanently reclaimed by the purgatory sweep. Null while the "
            "content is still there, including for every build that has "
            "never been deleted, which is also what makes a soft-deleted "
            "build restorable. Once set, the row is a tombstone: the "
            "build's files are gone and cannot be brought back."
        ),
    )


class BuildUpdate(BaseModel):
    """Request model for updating a build (PATCH).

    Currently supports only the ``status`` field, used to signal
    that an upload is complete (set ``status`` to ``"uploaded"``).
    """

    model_config = ConfigDict(extra="forbid")

    status: BuildStatus | None = Field(
        default=None,
        description=(
            "Signal value. Set to 'uploaded' to indicate upload is "
            "complete and trigger processing."
        ),
    )


class ExcludedPathScrubRequest(BaseModel):
    """Request body for scrubbing excluded paths from a project's builds.

    Sent to
    ``POST /orgs/{org}/projects/{project}/builds/scrub-excluded-paths``.
    The scrub looks for the cache paths named by
    `docverse.excluded_paths.EXCLUDED_PATH_NAMES` (such as ``.doctrees/``
    and ``.buildinfo``) in every completed, non-deleted build of the
    project, and reports what it finds in its queue job's ``progress``.
    """

    model_config = ConfigDict(extra="forbid")

    dry_run: bool = Field(
        default=False,
        description=(
            "Report what the scrub would remove without deleting"
            " anything. Defaults to ``false``, a real scrub."
        ),
    )


class ExcludedPathScrubAccepted(BaseModel):
    """Response body for an accepted excluded-path scrub request.

    Returned with ``202 Accepted`` by
    ``POST /orgs/{org}/projects/{project}/builds/scrub-excluded-paths``.
    A project runs at most one scrub at a time: when one is already
    queued or in progress, the response names that job rather than a
    new one.
    """

    model_config = ConfigDict(from_attributes=True)

    job_id: str = Field(
        description=(
            "Public Base32 identifier of the ``excluded_path_scrub``"
            " queue job."
        ),
        examples=[EXAMPLE_JOB_ID],
    )

    job_url: str = Field(
        description=(
            "URL of the queue job resource, whose ``progress`` carries"
            " the scrub report."
        ),
        examples=[EXAMPLE_JOB_URL],
    )
