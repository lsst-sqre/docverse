"""Spec-lint tests for the generated OpenAPI schema."""

from __future__ import annotations

from typing import Any

import pytest
from fastapi import FastAPI
from fastapi.routing import APIRoute, iter_route_contexts
from httpx2 import AsyncClient

from docverse_server.handlers.params import (
    LTD_SLUG_MAX_LENGTH,
    LTD_SLUG_PATTERN,
)

__all__ = []

_HTTP_METHODS = frozenset({"get", "post", "put", "patch", "delete"})

# Tags identifying the orgs sub-routers and admin router — the operations
# whose 403/404/409 error contract this spec-lint covers. Internal and
# webhook routes are deliberately excluded. (Org-scoped jobs routes are
# tagged ``orgs``.)
_IN_SCOPE_TAGS = frozenset({"orgs", "projects", "admin"})

_ERROR_MODEL_REF = "#/components/schemas/ErrorModel"


def _in_scope_operations(
    spec: dict[str, Any],
) -> list[tuple[str, str, dict[str, Any]]]:
    """Return ``(path, method, operation)`` for in-scope operations."""
    operations: list[tuple[str, str, dict[str, Any]]] = []
    for path, methods in spec["paths"].items():
        for method, operation in methods.items():
            if method.lower() not in _HTTP_METHODS:
                continue
            tags = set(operation.get("tags", []))
            if tags & _IN_SCOPE_TAGS:
                operations.append((path, method, operation))
    return operations


def _documents_error_model(
    operation: dict[str, Any], status_code: str
) -> bool:
    """Whether an operation documents ``status_code`` with ``ErrorModel``."""
    response = operation.get("responses", {}).get(status_code)
    if response is None:
        return False
    schema = (
        response.get("content", {})
        .get("application/json", {})
        .get("schema", {})
    )
    return bool(schema.get("$ref") == _ERROR_MODEL_REF)


@pytest.mark.asyncio
async def test_no_module_mangled_schema_names(client: AsyncClient) -> None:
    """No component schema name is module-path mangled.

    When two handler/client models share a name, FastAPI disambiguates
    them by prefixing the full module path (e.g.
    ``docverse__handlers__orgs__models__Edition``). Those ``__``-laden
    names leak the server's internal package layout into the public
    contract and produce ugly client codegen. Convergent models must be
    collapsed onto a single schema so no such name survives.
    """
    spec = (await client.get("/docverse/openapi.json")).json()
    schemas = spec["components"]["schemas"]
    mangled = sorted(name for name in schemas if "__" in name)
    assert mangled == [], (
        f"module-mangled schema names must not appear in openapi.json: "
        f"{mangled}"
    )


@pytest.mark.asyncio
async def test_admin_organization_schema_named(client: AsyncClient) -> None:
    """Admin serves ``AdminOrganization``; orgs keep ``Organization``."""
    spec = (await client.get("/docverse/openapi.json")).json()
    schemas = spec["components"]["schemas"]
    assert "AdminOrganization" in schemas
    assert "Organization" in schemas


@pytest.mark.asyncio
async def test_operation_ids_match_route_names(
    app: FastAPI, client: AsyncClient
) -> None:
    """Every operationId equals its route's declared ``name``.

    FastAPI's default ``operationId`` is derived from the route name *and*
    its path plus HTTP method (e.g.
    ``get_build_docverse_orgs__org__projects__project__builds__build__get``),
    which leaks the URL structure into the public contract and produces
    unwieldy client codegen. Passing a ``generate_unique_id_function`` that
    returns ``route.name`` makes each operationId the clean route name.
    """
    expected: dict[tuple[str, str], str] = {}
    for ctx in iter_route_contexts(app.routes):
        if not isinstance(ctx.original_route, APIRoute):
            continue
        if not ctx.include_in_schema or ctx.path is None or ctx.name is None:
            continue
        for method in ctx.methods or ():
            if method.lower() in _HTTP_METHODS:
                expected[(ctx.path, method.lower())] = ctx.name

    spec = (await client.get("/docverse/openapi.json")).json()
    mismatches: list[str] = []
    for path, operations in spec["paths"].items():
        for method, operation in operations.items():
            if method.lower() not in _HTTP_METHODS:
                continue
            op_id = operation.get("operationId")
            want = expected.get((path, method.lower()))
            if op_id != want:
                mismatches.append(
                    f"{method.upper()} {path}: operationId={op_id!r} "
                    f"expected route name={want!r}"
                )
    assert mismatches == [], (
        "operationIds must equal their route names:\n" + "\n".join(mismatches)
    )


@pytest.mark.asyncio
async def test_no_path_derived_operation_ids(client: AsyncClient) -> None:
    """No operationId carries a path-derived suffix.

    Route names use single-underscore words (``post_build``); FastAPI's
    default path-mangled operationIds contain double underscores from the
    substituted path separators. Asserting no operationId contains ``__``
    guards against any default-generated id slipping back into the spec.
    """
    spec = (await client.get("/docverse/openapi.json")).json()
    op_ids = [
        operation["operationId"]
        for operations in spec["paths"].values()
        for method, operation in operations.items()
        if method.lower() in _HTTP_METHODS and "operationId" in operation
    ]
    assert op_ids, "spec exposed no operations"
    path_derived = sorted(op_id for op_id in op_ids if "__" in op_id)
    assert path_derived == [], (
        f"default path-derived operationIds must not appear in openapi.json: "
        f"{path_derived}"
    )


@pytest.mark.asyncio
async def test_org_dashboard_rebuild_tagged_orgs(client: AsyncClient) -> None:
    """The org-wide dashboard rebuild is an org-level op tagged ``orgs``.

    ``POST /orgs/{org}/dashboard/rebuild`` addresses the whole
    organization (not a single project), so it must carry the ``orgs``
    tag and must not be mis-filed under ``projects``.
    """
    spec = (await client.get("/docverse/openapi.json")).json()
    operation = spec["paths"]["/docverse/orgs/{org}/dashboard/rebuild"]["post"]
    tags = set(operation.get("tags", []))
    assert tags == {"orgs"}


@pytest.mark.asyncio
async def test_operations_document_forbidden_response(
    client: AsyncClient,
) -> None:
    """Every in-scope operation documents a 403 with the error body.

    Orgs and admin operations all sit behind a role dependency, so each
    can return 403 for an insufficiently-privileged caller. That contract
    must be documented from the shared error-responses helper with safir's
    ``ErrorModel`` body schema.
    """
    spec = (await client.get("/docverse/openapi.json")).json()
    missing = [
        f"{method.upper()} {path}"
        for path, method, operation in _in_scope_operations(spec)
        if not _documents_error_model(operation, "403")
    ]
    assert missing == [], (
        "operations must document a 403 ErrorModel response:\n"
        + "\n".join(missing)
    )


@pytest.mark.asyncio
async def test_resource_operations_document_not_found_response(
    client: AsyncClient,
) -> None:
    """Every in-scope operation with a path parameter documents 404.

    An operation addressing a resource by a path parameter (e.g.
    ``/orgs/{org}/...``) can always miss, so it must document a 404 with
    the shared ``ErrorModel`` body schema. Collection endpoints without a
    path parameter (e.g. ``POST /admin/orgs``) are exempt.
    """
    spec = (await client.get("/docverse/openapi.json")).json()
    missing = [
        f"{method.upper()} {path}"
        for path, method, operation in _in_scope_operations(spec)
        if "{" in path and not _documents_error_model(operation, "404")
    ]
    assert missing == [], (
        "resource operations must document a 404 ErrorModel response:\n"
        + "\n".join(missing)
    )


@pytest.mark.asyncio
async def test_conflict_operations_document_conflict_response(
    client: AsyncClient,
) -> None:
    """Operations that can conflict document a 409 with the error body.

    The create/enqueue operations that raise ``ConflictError`` must
    surface that in the contract via the shared helper. Keyed by
    operationId (which equals the route name).
    """
    spec = (await client.get("/docverse/openapi.json")).json()
    by_op_id = {
        operation["operationId"]: operation
        for _, _, operation in _in_scope_operations(spec)
    }
    conflict_op_ids = [
        "admin_post_organization",
        "post_member",
        "post_dashboard_rebuild",
        "delete_build",
        "post_build_restore",
    ]
    missing = [
        op_id
        for op_id in conflict_op_ids
        if not _documents_error_model(by_op_id[op_id], "409")
    ]
    assert missing == [], (
        "conflict operations must document a 409 ErrorModel response: "
        f"{missing}"
    )


@pytest.mark.asyncio
async def test_build_content_hash_documents_identity_semantics(
    client: AsyncClient,
) -> None:
    """The contract documents which producer owns ``content_hash``.

    The field means two different things on the two schemas: on
    ``BuildCreate`` it is a deprecated, optional transport digest of the
    uploaded tarball, and on ``Build`` it is the server-computed content
    identity once the build completes. The deprecation carries no runtime
    warning, so the OpenAPI descriptions are the whole announcement —
    a client author reading only the spec has to be able to tell that
    sending the field is optional and claims nothing about identity.
    """
    spec = (await client.get("/docverse/openapi.json")).json()
    schemas = spec["components"]["schemas"]

    create = schemas["BuildCreate"]
    assert "content_hash" not in create.get("required", [])
    create_property = create["properties"]["content_hash"]
    create_description = create_property["description"]
    assert "deprecated" in create_description.lower()
    assert "identity" in create_description.lower()
    # Prose announces the deprecation to a human; the ``deprecated``
    # flag announces it to client codegen, which is what keeps the field
    # out of newly generated SDKs. Assert it on the served spec, since
    # that is the artifact integrators actually consume.
    assert create_property["deprecated"] is True

    response_description = schemas["Build"]["properties"]["content_hash"][
        "description"
    ]
    assert "completed" in response_description.lower()
    assert "pending" in response_description.lower()


@pytest.mark.asyncio
async def test_build_progress_retirement_fields_are_declared(
    client: AsyncClient,
) -> None:
    """``BuildProcessingProgress`` publishes its retirement contract.

    Both keys the retired-build close-out writes are declared fields,
    not ``extra='allow'`` passengers: a caller reading the served spec
    can discover why a ``build_processing`` job completed without
    publishing anything, and ``retired_status`` arrives as an enum it
    can switch on rather than a free-form string.
    """
    spec = (await client.get("/docverse/openapi.json")).json()
    schemas = spec["components"]["schemas"]

    progress = schemas["BuildProcessingProgress"]["properties"]
    assert {"deleted_skipped", "retired_status"} <= set(progress)

    refs = {
        option["$ref"]
        for option in progress["retired_status"]["anyOf"]
        if "$ref" in option
    }
    assert "#/components/schemas/RetiredBuildStatus" in refs

    # ``missing`` is the whole point of declaring the field: the
    # vanished-row outcome has no ``BuildStatus`` to name, and writing
    # ``null`` left it unrepresentable in the payload.
    members = set(schemas["RetiredBuildStatus"]["enum"])
    assert "missing" in members
    assert {"cancelled", "failed", "superseded"} <= members


@pytest.mark.asyncio
async def test_ltd_slug_path_parameter_documents_its_constraints(
    client: AsyncClient,
) -> None:
    """The three per-project keeper-sync routes publish the slug's shape.

    ``{ltd_slug}`` is constrained to what LTD Keeper accepts for a
    product slug, and a caller sending anything else gets a 422 rather
    than a 404. That is a contract, so the length and character-class
    limits have to be discoverable from the served spec instead of only
    from a rejected request — and asserting against the shared alias's
    own constants keeps the spec and the routes from drifting apart.
    """
    spec = (await client.get("/docverse/openapi.json")).json()
    base = "/docverse/orgs/{org}/keeper-sync/projects/{ltd_slug}"
    operations = [
        spec["paths"][base]["get"],
        spec["paths"][f"{base}/editions"]["get"],
        spec["paths"][f"{base}/refresh"]["post"],
    ]
    schemas = []
    for operation in operations:
        parameters = {
            parameter["name"]: parameter
            for parameter in operation["parameters"]
        }
        assert "ltd_slug" in parameters
        schemas.append(parameters["ltd_slug"]["schema"])
    assert [schema.get("maxLength") for schema in schemas] == [
        LTD_SLUG_MAX_LENGTH
    ] * len(operations)
    assert [schema.get("pattern") for schema in schemas] == [
        LTD_SLUG_PATTERN
    ] * len(operations)


@pytest.mark.asyncio
async def test_keeper_sync_project_status_documents_push_fields(
    client: AsyncClient,
) -> None:
    """The explain response publishes the push hot path's fields (#809).

    ``pushed_refs`` lists ``KeeperSyncPushedRef`` entries, each with its
    ref, push time and window flag, and ``in_push_window`` is a boolean;
    every one carries a description, so an operator reading the served
    spec learns what a stamp is without the operations docs.
    """
    spec = (await client.get("/docverse/openapi.json")).json()
    schemas = spec["components"]["schemas"]

    status = schemas["KeeperSyncProjectStatus"]["properties"]
    assert status["in_push_window"]["type"] == "boolean"
    assert status["in_push_window"]["description"]
    assert status["pushed_refs"]["type"] == "array"
    assert status["pushed_refs"]["items"] == {
        "$ref": "#/components/schemas/KeeperSyncPushedRef"
    }
    assert status["pushed_refs"]["description"]

    pushed = schemas["KeeperSyncPushedRef"]
    assert set(pushed["required"]) == {"git_ref", "date_pushed", "in_window"}
    assert pushed["properties"]["date_pushed"]["format"] == "date-time"
    for name, field in pushed["properties"].items():
        assert field.get("description"), name


@pytest.mark.asyncio
async def test_keeper_sync_project_status_documents_stamp_retention(
    client: AsyncClient,
) -> None:
    """The served spec says a stamp lasts its whole push window (#897).

    A ref stays stamped, ``in_window``, until its window closes, however
    many syncs ``tier_main`` enqueued for it, so an operator reading the
    spec must not take a ref still listed after a successful sync for a
    stuck stamp. The state row's ``annotations`` description names both
    push annotations it carries.
    """
    spec = (await client.get("/docverse/openapi.json")).json()
    schemas = spec["components"]["schemas"]

    pushed = " ".join(schemas["KeeperSyncPushedRef"]["description"].split())
    assert "until its push window closes" in pushed
    assert "until LTD has rebuilt" not in pushed

    listed = " ".join(
        schemas["KeeperSyncProjectStatus"]["properties"]["pushed_refs"][
            "description"
        ].split()
    )
    assert "until its push window closes" in listed

    annotations = schemas["KeeperSyncProjectStateSummary"]["properties"][
        "annotations"
    ]["description"]
    assert "``github_pushed_refs``" in annotations
    assert "``github_pushed_refs_enqueued``" in annotations
