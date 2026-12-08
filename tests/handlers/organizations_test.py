"""Tests for the /orgs/:org endpoint."""

from __future__ import annotations

import pytest
from httpx2 import AsyncClient
from safir.metrics import MockEventPublisher

from docverse.models import OrgRole
from docverse_server.dependencies.context import context_dependency
from docverse_server.domain.base32id import (
    serialize_base32_id,
    validate_base32_id,
)
from docverse_server.domain.slug import parse_slug_rewrite_rules
from docverse_server.metrics import (
    ConditionalGetEndpoint,
    ConditionalGetOutcome,
    ConditionalGetPrecondition,
)
from tests.conftest import seed_member, seed_org_with_admin


@pytest.mark.asyncio
async def test_get_organization(client: AsyncClient) -> None:
    await seed_org_with_admin(client, "test-org", "testuser")
    response = await client.get(
        "/docverse/orgs/test-org",
        headers={"X-Auth-Request-User": "testuser"},
    )
    assert response.status_code == 200
    data = response.json()
    assert data["slug"] == "test-org"
    assert data["title"] == "Test Org test-org"
    assert data["self_url"].endswith("/orgs/test-org")
    assert data["projects_url"].endswith("/orgs/test-org/projects")
    assert data["members_url"].endswith("/orgs/test-org/members")
    assert data["dashboard_template_url"].endswith(
        "/orgs/test-org/dashboard-template"
    )
    assert data["dashboard_template_url"].startswith("http")
    assert data["keeper_sync_url"].endswith("/orgs/test-org/keeper-sync")
    assert data["keeper_sync_url"].startswith("http")
    assert "date_created" in data
    assert "date_updated" in data


@pytest.mark.asyncio
async def test_get_organization_as_reader(client: AsyncClient) -> None:
    await seed_org_with_admin(client, "reader-org", "admin")
    await seed_member("reader-org", "readeruser", OrgRole.reader)
    response = await client.get(
        "/docverse/orgs/reader-org",
        headers={"X-Auth-Request-User": "readeruser"},
    )
    assert response.status_code == 200
    assert response.json()["slug"] == "reader-org"


@pytest.mark.asyncio
async def test_get_organization_not_found(client: AsyncClient) -> None:
    await seed_org_with_admin(client, "exists-org", "testuser")
    response = await client.get(
        "/docverse/orgs/nonexistent",
        headers={"X-Auth-Request-User": "testuser"},
    )
    assert response.status_code == 404


@pytest.mark.asyncio
async def test_get_organization_unauthorized(client: AsyncClient) -> None:
    await seed_org_with_admin(client, "auth-org", "admin")
    response = await client.get(
        "/docverse/orgs/auth-org",
        headers={"X-Auth-Request-User": "stranger"},
    )
    assert response.status_code == 403


@pytest.mark.asyncio
async def test_get_organization_no_auth(client: AsyncClient) -> None:
    await seed_org_with_admin(client, "noauth-org", "admin")
    response = await client.get(
        "/docverse/orgs/noauth-org",
    )
    assert response.status_code == 403


# --- PATCH /orgs/{org} tests ---


@pytest.mark.asyncio
async def test_patch_organization(client: AsyncClient) -> None:
    await seed_org_with_admin(client, "patch-org", "admin")
    response = await client.patch(
        "/docverse/orgs/patch-org",
        json={
            "title": "Updated Title",
            "purgatory_retention": 5184000,
        },
        headers={"X-Auth-Request-User": "admin"},
    )
    assert response.status_code == 200
    data = response.json()
    assert data["title"] == "Updated Title"
    assert data["purgatory_retention"] == 5184000
    # Unchanged fields preserved
    assert data["slug"] == "patch-org"
    assert data["base_domain"] == "patch-org.example.com"
    assert data["self_url"].endswith("/orgs/patch-org")


@pytest.mark.asyncio
async def test_patch_organization_not_admin(client: AsyncClient) -> None:
    await seed_org_with_admin(client, "patch-reader-org", "admin")
    await seed_member("patch-reader-org", "reader", OrgRole.reader)
    response = await client.patch(
        "/docverse/orgs/patch-reader-org",
        json={"title": "Nope"},
        headers={"X-Auth-Request-User": "reader"},
    )
    assert response.status_code == 403


@pytest.mark.asyncio
async def test_patch_organization_unauthorized(client: AsyncClient) -> None:
    await seed_org_with_admin(client, "patch-unauth-org", "admin")
    response = await client.patch(
        "/docverse/orgs/patch-unauth-org",
        json={"title": "Nope"},
        headers={"X-Auth-Request-User": "stranger"},
    )
    assert response.status_code == 403


@pytest.mark.asyncio
async def test_patch_organization_slot_labels(client: AsyncClient) -> None:
    await seed_org_with_admin(client, "patch-svc-org", "admin")
    headers = {"X-Auth-Request-User": "admin"}
    # Create a credential and service
    await client.post(
        "/docverse/orgs/patch-svc-org/credentials",
        json={
            "label": "aws-cred",
            "credentials": {
                "provider": "aws",
                "access_key_id": "AKIAEXAMPLE",
                "secret_access_key": "secret",
            },
        },
        headers=headers,
    )
    await client.post(
        "/docverse/orgs/patch-svc-org/services",
        json={
            "label": "my-s3",
            "credential_label": "aws-cred",
            "config": {
                "provider": "aws_s3",
                "bucket": "my-bucket",
                "region": "us-east-1",
            },
        },
        headers=headers,
    )
    # PATCH the slot labels
    response = await client.patch(
        "/docverse/orgs/patch-svc-org",
        json={
            "publishing_store_label": "my-s3",
            "staging_store_label": "my-s3",
        },
        headers=headers,
    )
    assert response.status_code == 200
    data = response.json()
    assert data["publishing_store"]["label"] == "my-s3"
    assert data["publishing_store"]["category"] == "object_storage"
    assert "self_url" in data["publishing_store"]
    assert data["staging_store"]["label"] == "my-s3"


@pytest.mark.asyncio
async def test_patch_organization_not_found(client: AsyncClient) -> None:
    await seed_org_with_admin(client, "patch-exists-org", "admin")
    response = await client.patch(
        "/docverse/orgs/nonexistent",
        json={"title": "Nope"},
        headers={"X-Auth-Request-User": "admin"},
    )
    assert response.status_code == 404


@pytest.mark.asyncio
async def test_patch_organization_lifecycle_rules_valid(
    client: AsyncClient,
) -> None:
    """Valid lifecycle_rules PATCH persists the typed JSONB payload."""
    await seed_org_with_admin(client, "patch-lifecycle-org", "admin")
    rules = [
        {"type": "draft_inactivity", "max_days_inactive": 30},
        {
            "type": "build_history_orphan",
            "min_position": 5,
            "min_age_days": 30,
        },
        {"type": "ref_deleted"},
    ]
    response = await client.patch(
        "/docverse/orgs/patch-lifecycle-org",
        json={"lifecycle_rules": rules},
        headers={"X-Auth-Request-User": "admin"},
    )
    assert response.status_code == 200
    assert response.json()["lifecycle_rules"] == rules

    # Round-trips through GET as well.
    get_response = await client.get(
        "/docverse/orgs/patch-lifecycle-org",
        headers={"X-Auth-Request-User": "admin"},
    )
    assert get_response.status_code == 200
    assert get_response.json()["lifecycle_rules"] == rules


@pytest.mark.asyncio
async def test_patch_organization_lifecycle_rules_unknown_type(
    client: AsyncClient,
) -> None:
    """A 422 is returned when a rule names an unknown discriminator tag."""
    await seed_org_with_admin(client, "patch-bad-lifecycle-org", "admin")
    response = await client.patch(
        "/docverse/orgs/patch-bad-lifecycle-org",
        json={
            "lifecycle_rules": [
                {"type": "purgatory_eviction", "enabled": True},
            ],
        },
        headers={"X-Auth-Request-User": "admin"},
    )
    assert response.status_code == 422
    detail = response.json()["detail"]
    # The discriminator-aware error names both the field and the bad tag.
    assert any("lifecycle_rules" in str(err.get("loc", [])) for err in detail)


@pytest.mark.asyncio
async def test_patch_organization_lifecycle_rules_missing_field(
    client: AsyncClient,
) -> None:
    """A 422 is returned when a known rule omits a required field."""
    await seed_org_with_admin(
        client, "patch-missing-field-lifecycle-org", "admin"
    )
    response = await client.patch(
        "/docverse/orgs/patch-missing-field-lifecycle-org",
        json={
            "lifecycle_rules": [
                {"type": "draft_inactivity"},
            ],
        },
        headers={"X-Auth-Request-User": "admin"},
    )
    assert response.status_code == 422


@pytest.mark.asyncio
async def test_patch_organization_lifecycle_rules_duplicate_types(
    client: AsyncClient,
) -> None:
    """A 422 is returned when the same rule type appears twice."""
    await seed_org_with_admin(client, "patch-dup-lifecycle-org", "admin")
    response = await client.patch(
        "/docverse/orgs/patch-dup-lifecycle-org",
        json={
            "lifecycle_rules": [
                {"type": "draft_inactivity", "max_days_inactive": 30},
                {"type": "draft_inactivity", "max_days_inactive": 60},
            ],
        },
        headers={"X-Auth-Request-User": "admin"},
    )
    assert response.status_code == 422


@pytest.mark.asyncio
async def test_patch_organization_lifecycle_rules_missing_discriminator(
    client: AsyncClient,
) -> None:
    """A 422 is returned when a rule omits the ``type`` discriminator."""
    await seed_org_with_admin(
        client, "patch-no-discriminator-lifecycle-org", "admin"
    )
    response = await client.patch(
        "/docverse/orgs/patch-no-discriminator-lifecycle-org",
        json={
            "lifecycle_rules": [
                {"max_days_inactive": 30},
            ],
        },
        headers={"X-Auth-Request-User": "admin"},
    )
    assert response.status_code == 422


@pytest.mark.asyncio
async def test_patch_organization_version_slug_rules(
    client: AsyncClient,
) -> None:
    """Version rule types round-trip through org PATCH and GET."""
    await seed_org_with_admin(client, "patch-slugrules-org", "admin")
    rules = [
        {"type": "ignore", "glob": "dependabot/**"},
        {"type": "semver", "edition_kind": "release"},
        {"type": "lsst_doc", "edition_kind": "release"},
        {"type": "eups_major", "edition_kind": "release"},
        {"type": "eups_weekly", "edition_kind": "draft"},
    ]
    response = await client.patch(
        "/docverse/orgs/patch-slugrules-org",
        json={"slug_rewrite_rules": rules},
        headers={"X-Auth-Request-User": "admin"},
    )
    assert response.status_code == 200
    assert response.json()["slug_rewrite_rules"] == rules

    get_response = await client.get(
        "/docverse/orgs/patch-slugrules-org",
        headers={"X-Auth-Request-User": "admin"},
    )
    assert get_response.status_code == 200
    stored = get_response.json()["slug_rewrite_rules"]
    assert stored == rules
    # The persisted payload parses back into typed rule objects.
    parsed = parse_slug_rewrite_rules(stored)
    assert [rule.type for rule in parsed] == [
        "ignore",
        "semver",
        "lsst_doc",
        "eups_major",
        "eups_weekly",
    ]


@pytest.mark.asyncio
async def test_patch_organization_edition_autocreation(
    client: AsyncClient,
) -> None:
    """``edition_autocreation`` round-trips through org PATCH and GET."""
    await seed_org_with_admin(client, "patch-autocreate-org", "admin")

    response = await client.patch(
        "/docverse/orgs/patch-autocreate-org",
        json={"edition_autocreation": {"semver_aggregates": False}},
        headers={"X-Auth-Request-User": "admin"},
    )
    assert response.status_code == 200
    assert response.json()["edition_autocreation"] == {
        "semver_aggregates": False
    }

    get_response = await client.get(
        "/docverse/orgs/patch-autocreate-org",
        headers={"X-Auth-Request-User": "admin"},
    )
    assert get_response.status_code == 200
    assert get_response.json()["edition_autocreation"] == {
        "semver_aggregates": False
    }


@pytest.mark.asyncio
async def test_patch_organization_edition_autocreation_invalid_shape(
    client: AsyncClient,
) -> None:
    """An unknown autocreation knob is rejected with a 422."""
    await seed_org_with_admin(client, "bad-autocreate-org", "admin")

    response = await client.patch(
        "/docverse/orgs/bad-autocreate-org",
        json={"edition_autocreation": {"semver_aggregate": False}},
        headers={"X-Auth-Request-User": "admin"},
    )
    assert response.status_code == 422


@pytest.mark.asyncio
async def test_get_organization_carries_base32_public_id(
    client: AsyncClient,
) -> None:
    """``GET /orgs/{org}`` exposes ``id`` as the org's Base32 public ID.

    The value is the organization's ``public_id``, never its integer row
    id, per the "no database IDs on the wire" convention.
    """
    await seed_org_with_admin(client, "org-pid", "testuser")
    response = await client.get(
        "/docverse/orgs/org-pid",
        headers={"X-Auth-Request-User": "testuser"},
    )
    assert response.status_code == 200
    org_id = response.json()["id"]
    assert isinstance(org_id, str)
    assert len(org_id) == 17
    assert org_id.count("-") == 3
    assert validate_base32_id(org_id) > 0
    assert serialize_base32_id(validate_base32_id(org_id)) == org_id


# ---------------------------------------------------------------------------
# Conditional GET on the organization
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_get_organization_sends_validators(client: AsyncClient) -> None:
    """The organization carries a weak ``ETag`` and nothing else."""
    await seed_org_with_admin(client, "cg-org", "testuser")

    response = await client.get(
        "/docverse/orgs/cg-org",
        headers={"X-Auth-Request-User": "testuser"},
    )

    assert response.status_code == 200
    assert response.headers["ETag"].startswith('W/"')
    assert "Last-Modified" not in response.headers


@pytest.mark.asyncio
async def test_get_organization_if_none_match_is_empty_304(
    client: AsyncClient,
) -> None:
    """Echoing the tag back earns a bodyless 304 repeating the tag."""
    await seed_org_with_admin(client, "cg-repeat-org", "testuser")
    headers = {"X-Auth-Request-User": "testuser"}

    first = await client.get("/docverse/orgs/cg-repeat-org", headers=headers)
    assert first.status_code == 200

    second = await client.get(
        "/docverse/orgs/cg-repeat-org",
        headers={**headers, "If-None-Match": first.headers["ETag"]},
    )

    assert second.status_code == 304
    assert second.content == b""
    assert second.headers["ETag"] == first.headers["ETag"]
    assert "Last-Modified" not in second.headers


@pytest.mark.asyncio
async def test_get_organization_etag_changes_after_patch(
    client: AsyncClient,
) -> None:
    """An org edit retires the tag the caller was holding."""
    await seed_org_with_admin(client, "cg-patch-org", "testuser")
    headers = {"X-Auth-Request-User": "testuser"}

    first = await client.get("/docverse/orgs/cg-patch-org", headers=headers)
    assert first.status_code == 200

    patched = await client.patch(
        "/docverse/orgs/cg-patch-org",
        json={"title": "Retitled Org"},
        headers=headers,
    )
    assert patched.status_code == 200

    second = await client.get(
        "/docverse/orgs/cg-patch-org",
        headers={**headers, "If-None-Match": first.headers["ETag"]},
    )

    assert second.status_code == 200
    assert second.headers["ETag"] != first.headers["ETag"]


@pytest.mark.asyncio
async def test_get_organization_publishes_conditional_get_event(
    client: AsyncClient,
) -> None:
    """The event names the organization endpoint and carries no project."""
    await seed_org_with_admin(client, "cg-event-org", "testuser")
    headers = {"X-Auth-Request-User": "testuser"}

    events = context_dependency._events
    assert events is not None
    publisher = events.conditional_get
    assert isinstance(publisher, MockEventPublisher)

    first = await client.get("/docverse/orgs/cg-event-org", headers=headers)
    assert first.status_code == 200
    assert publisher.published == []

    second = await client.get(
        "/docverse/orgs/cg-event-org",
        headers={**headers, "If-None-Match": first.headers["ETag"]},
    )
    assert second.status_code == 304

    assert len(publisher.published) == 1
    event = publisher.published[0]
    assert event.organization == "cg-event-org"
    assert event.project is None
    assert event.endpoint == ConditionalGetEndpoint.organization
    assert event.outcome == ConditionalGetOutcome.not_modified
    assert event.precondition == ConditionalGetPrecondition.etag


@pytest.mark.asyncio
async def test_get_organization_ignores_if_modified_since(
    client: AsyncClient,
) -> None:
    """The organization has no date validator either (task #650)."""
    await seed_org_with_admin(client, "cg-ims-org", "testuser")

    response = await client.get(
        "/docverse/orgs/cg-ims-org",
        headers={
            "X-Auth-Request-User": "testuser",
            "If-Modified-Since": "Wed, 01 Jan 2031 00:00:00 GMT",
        },
    )

    assert response.status_code == 200
    assert response.json()["slug"] == "cg-ims-org"
    assert "Last-Modified" not in response.headers
