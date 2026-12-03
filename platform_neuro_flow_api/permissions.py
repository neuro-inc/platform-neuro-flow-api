from __future__ import annotations

import logging
from collections.abc import Sequence

from aiohttp import ClientError, ClientResponseError, web
from aiohttp_security import check_authorized
from neuro_admin_client import AdminClient, Permission as AdminPermission
from neuro_auth_client import ClientAccessSubTreeView, ClientSubTreeViewRoot, Permission
from neuro_auth_client import check_permissions as check_auth_permissions
from yarl import URL

logger = logging.getLogger(__name__)

ADMIN_CLIENT = web.AppKey("ADMIN_CLIENT", AdminClient)


async def check_permissions(
    request: web.Request, permission: Permission | Sequence[Permission]
) -> None:
    admin_client = request.config_dict.get(ADMIN_CLIENT)
    if admin_client is None:
        await check_auth_permissions(request, [permission])
        return

    username = await check_authorized(request)
    alternatives = [permission] if isinstance(permission, Permission) else permission
    try:
        if any("?" in perm.uri or "#" in perm.uri for perm in alternatives):
            raise ValueError("Permission URIs must not contain a query or fragment.")
        requested = [AdminPermission(perm.uri, perm.action) for perm in alternatives]
        missing = await admin_client.get_missing_user_permissions(username, requested)
    except (ClientError, TimeoutError, ValueError, KeyError, TypeError) as exc:
        status = exc.status if isinstance(exc, ClientResponseError) else None
        logger.warning(
            "Admin permission check failed (%s, HTTP status %s)",
            type(exc).__name__,
            status,
        )
        raise web.HTTPBadGateway() from exc

    if all(perm in missing for perm in requested):
        raise web.HTTPForbidden()


async def get_admin_permissions_tree(
    admin_client: AdminClient, username: str, resource: str
) -> ClientSubTreeViewRoot:
    if "?" in resource or "#" in resource:
        raise ValueError("Permission URIs must not contain a query or fragment.")
    prefix = URL(resource)
    prefix_parts = _tree_parts(prefix)
    root = ClientAccessSubTreeView("deny", {})
    try:
        grants = await admin_client.get_user_permissions(username)
        for grant in grants:
            if grant.uri.scheme != prefix.scheme or not grant.can_read():
                continue
            parts = _tree_parts(grant.uri)
            if prefix_parts[: len(parts)] == parts:
                root.action = "read"
                break
            if parts[: len(prefix_parts)] == prefix_parts:
                node = root
                for part in parts[len(prefix_parts) :]:
                    node = node.children.setdefault(
                        part, ClientAccessSubTreeView("deny", {})
                    )
                node.action = "read"
    except (ClientError, TimeoutError, ValueError, KeyError, TypeError) as exc:
        status = exc.status if isinstance(exc, ClientResponseError) else None
        logger.warning(
            "Admin permission listing failed (%s, HTTP status %s)",
            type(exc).__name__,
            status,
        )
        raise web.HTTPBadGateway() from exc
    return ClientSubTreeViewRoot(prefix.scheme, "/".join(prefix_parts), root)


def _tree_parts(uri: URL) -> tuple[str, ...]:
    if uri.host is None:
        if uri.path:
            raise ValueError("Permission URIs must not have a relative path.")
        return ()
    return (uri.host, *(part for part in uri.path.split("/") if part))
