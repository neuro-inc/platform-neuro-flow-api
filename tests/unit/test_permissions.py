from __future__ import annotations

import json
from typing import cast
from unittest.mock import AsyncMock

import pytest
from aiohttp import ClientConnectionError, web
from aiohttp.test_utils import TestClient, TestServer
from jose import jwt
from neuro_admin_client import AdminClient, Permission
from neuro_auth_client import AuthClient, ClientAccessSubTreeView, ClientSubTreeViewRoot
from neuro_auth_client import Permission as AuthPermission
from neuro_auth_client.security import setup_security

from platform_neuro_flow_api.api import (
    AUTH_CLIENT,
    STORAGE,
    ProjectsApiHandler,
    handle_exceptions,
)
from platform_neuro_flow_api.config_factory import EnvironConfigFactory
from platform_neuro_flow_api.permissions import ADMIN_CLIENT, check_permissions
from platform_neuro_flow_api.storage.base import Project
from platform_neuro_flow_api.storage.in_memory import InMemoryStorage

PROJECT = Project(
    id="project-id",
    name="flow-name",
    owner="alice",
    cluster="cluster",
    org_name="org",
    project_name="project",
)
BY_ID = Permission("flow://cluster/org/project/project-id", "read")
BY_NAME = Permission("flow://cluster/org/project/flow-name", "read")
USER_TOKEN = jwt.encode({"identity": "alice"}, "test-signing-key", algorithm="HS256")
USER_HEADERS = {"Authorization": f"Bearer {USER_TOKEN}"}


async def make_client(
    storage: InMemoryStorage, auth: AsyncMock, admin: AsyncMock | None
) -> TestClient[web.Request, web.Application]:
    config = EnvironConfigFactory(
        {
            "NP_NEURO_FLOW_API_PLATFORM_AUTH_URL": "http://auth",
            "NP_NEURO_FLOW_API_PLATFORM_AUTH_TOKEN": "service-token",
            "NP_NEURO_FLOW_API_PLATFORM_API_URL": "http://api",
            "NP_NEURO_FLOW_API_K8S_API_URL": "http://kubernetes",
        }
    ).create()
    app = web.Application(middlewares=[handle_exceptions])
    auth.is_anonymous_access_allowed = False
    projects = web.Application()
    projects[AUTH_CLIENT] = cast(AuthClient, auth)
    projects[STORAGE] = storage
    if admin is not None:
        app[ADMIN_CLIENT] = cast(AdminClient, admin)
    await setup_security(app, cast(AuthClient, auth))
    ProjectsApiHandler(projects, config).register(projects)
    app.add_subapp("/projects", projects)
    return TestClient(TestServer(app))


@pytest.mark.parametrize(
    ("missing", "status"),
    [
        ([], 200),
        ([BY_ID, BY_NAME], 403),
        (ClientConnectionError("private upstream error"), 502),
    ],
)
async def test_project_check_with_admin(
    in_memory_storage: InMemoryStorage,
    missing: list[Permission] | ClientConnectionError,
    status: int,
) -> None:
    await in_memory_storage.projects.insert(PROJECT)
    auth = AsyncMock(spec=AuthClient)
    auth.get_user.return_value.name = "alice"
    admin = AsyncMock(spec=AdminClient)
    if isinstance(missing, ClientConnectionError):
        admin.get_missing_required_permissions.side_effect = missing
    else:
        admin.get_missing_required_permissions.return_value = missing

    async with await make_client(in_memory_storage, auth, admin) as client:
        response = await client.get(f"/projects/{PROJECT.id}")
        assert response.status == 401
        admin.get_missing_required_permissions.assert_not_awaited()

        response = await client.get(f"/projects/{PROJECT.id}", headers=USER_HEADERS)
        assert response.status == status
        if status == 403:
            assert await response.json() == {"error": "Forbidden"}
        if status == 502:
            assert "private upstream error" not in await response.text()
    auth.get_user.assert_awaited_once_with("alice", token=USER_TOKEN)
    auth.get_missing_permissions.assert_not_awaited()
    admin.get_missing_required_permissions.assert_awaited_once_with(
        "alice", [[BY_ID, BY_NAME]]
    )


async def test_empty_alternative_group_denies_without_calling_admin() -> None:
    auth = AsyncMock(spec=AuthClient)
    auth.is_anonymous_access_allowed = False
    auth.get_user.return_value.name = "alice"
    admin = AsyncMock(spec=AdminClient)

    async def handler(request: web.Request) -> web.Response:
        await check_permissions(request, [])
        return web.Response()

    app = web.Application()
    app[ADMIN_CLIENT] = cast(AdminClient, admin)
    await setup_security(app, cast(AuthClient, auth))
    app.router.add_get("/", handler)

    async with TestClient(TestServer(app)) as client:
        response = await client.get("/", headers=USER_HEADERS)
        assert response.status == 403
    admin.get_missing_required_permissions.assert_not_awaited()


@pytest.mark.parametrize("admin_enabled", [False, True])
async def test_project_listing_preserves_scope(
    in_memory_storage: InMemoryStorage, admin_enabled: bool
) -> None:
    await in_memory_storage.projects.insert(PROJECT)
    await in_memory_storage.projects.insert(
        Project(
            id="outside-id",
            name="outside-flow",
            owner="alice",
            cluster="cluster",
            org_name="org",
            project_name="project-other",
        )
    )
    auth = AsyncMock(spec=AuthClient)
    auth.get_user.return_value.name = "alice"
    auth.get_permissions_tree.return_value = ClientSubTreeViewRoot(
        "flow",
        "/cluster/org",
        ClientAccessSubTreeView(
            "list", {"project": ClientAccessSubTreeView("write", {})}
        ),
    )
    admin = AsyncMock(spec=AdminClient)
    admin.get_user_permissions.return_value = [
        Permission("flow://cluster/org/project", "write"),
        Permission("flow://cluster/org/project-other", "list"),
        Permission("storage://cluster/org/project-other", "manage"),
    ]

    async with await make_client(
        in_memory_storage, auth, admin if admin_enabled else None
    ) as client:
        response = await client.get(
            "/projects?cluster=cluster&org_name=org", headers=USER_HEADERS
        )
        assert response.status == 200
        projects = await response.json()
        assert [project["id"] for project in projects] == [PROJECT.id]

        response = await client.get(
            "/projects?cluster=cluster&org_name=org",
            headers={**USER_HEADERS, "Accept": "application/x-ndjson"},
        )
        assert response.status == 200
        assert response.headers["Content-Type"] == "application/x-ndjson"
        assert [
            json.loads(line)["id"] for line in (await response.text()).splitlines()
        ] == [PROJECT.id]

    if admin_enabled:
        auth.get_permissions_tree.assert_not_awaited()
        assert admin.get_user_permissions.await_count == 2
    else:
        auth.get_permissions_tree.assert_awaited_with("alice", "flow://cluster/org")
        admin.get_user_permissions.assert_not_awaited()


@pytest.mark.parametrize("admin_enabled", [False, True])
async def test_project_creation_checks_parent_write(
    in_memory_storage: InMemoryStorage, admin_enabled: bool
) -> None:
    auth = AsyncMock(spec=AuthClient)
    auth.get_user.return_value.name = "alice"
    admin = AsyncMock(spec=AdminClient)
    uri = "flow://cluster/org/project"
    required = [Permission(uri, "write")]
    auth_required = [AuthPermission(uri, "write")]
    admin.get_missing_required_permissions.side_effect = [required, []]
    auth.get_missing_permissions.side_effect = [auth_required, []]
    data = {
        "name": PROJECT.name,
        "project_name": PROJECT.project_name,
        "cluster": PROJECT.cluster,
        "org_name": PROJECT.org_name,
    }

    async with await make_client(
        in_memory_storage, auth, admin if admin_enabled else None
    ) as client:
        response = await client.post("/projects", json=data, headers=USER_HEADERS)
        assert response.status == 403
        response = await client.post("/projects", json=data, headers=USER_HEADERS)
        assert response.status == 201
        assert (await response.json())["owner"] == "alice"

    if admin_enabled:
        assert admin.get_missing_required_permissions.await_count == 2
        admin.get_missing_required_permissions.assert_awaited_with("alice", [required])
        auth.get_missing_permissions.assert_not_awaited()
    else:
        assert auth.get_missing_permissions.await_count == 2
        auth.get_missing_permissions.assert_awaited_with("alice", auth_required)
        admin.get_missing_required_permissions.assert_not_awaited()


async def test_listing_failure_returns_bad_gateway_before_streaming(
    in_memory_storage: InMemoryStorage,
) -> None:
    auth = AsyncMock(spec=AuthClient)
    auth.get_user.return_value.name = "alice"
    admin = AsyncMock(spec=AdminClient)
    admin.get_user_permissions.side_effect = ValueError("private upstream error")

    async with await make_client(in_memory_storage, auth, admin) as client:
        response = await client.get(
            "/projects", headers={**USER_HEADERS, "Accept": "application/x-ndjson"}
        )
        assert response.status == 502
        assert response.content_type == "application/json"
        assert "private upstream error" not in await response.text()
    auth.get_permissions_tree.assert_not_awaited()


@pytest.mark.parametrize("delimiter", ["?", "#"])
async def test_admin_listing_rejects_malformed_scope(
    in_memory_storage: InMemoryStorage, delimiter: str
) -> None:
    auth = AsyncMock(spec=AuthClient)
    auth.get_user.return_value.name = "alice"
    admin = AsyncMock(spec=AdminClient)

    async with await make_client(in_memory_storage, auth, admin) as client:
        response = await client.get(
            "/projects", params={"cluster": "cluster" + delimiter}, headers=USER_HEADERS
        )
        assert response.status == 400
    admin.get_user_permissions.assert_not_awaited()
