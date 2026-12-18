#
# SPDX-FileCopyrightText: 2026 AOT Technologies
# SPDX-License-Identifier: Apache-2.0
#

from __future__ import annotations

from collections.abc import Iterator
from contextlib import contextmanager
from contextvars import ContextVar

from sqlalchemy import or_, select
from sqlalchemy.orm import Session

from m8flow_core.errors import AuthorizationError, NotFoundError
from m8flow_core.models.tenant import M8flowTenantModel
from m8flow_core.models.user import UserModel

_verified_members: ContextVar[frozenset[tuple[str, int]]] = ContextVar(
    "verified_tenant_members", default=frozenset()
)


@contextmanager
def verified_tenant_members_scope(
    tenant_id: str, user_ids: tuple[int, ...]
) -> Iterator[None]:
    """Treat exactly these users as members of ``tenant_id`` for this scope.

    Trusted callers only: the embedder must have verified each membership with
    its own identity provider. Only the listed ``(tenant_id, user_id)`` pairs
    skip the stored-identity check. Every other user, and every other tenant,
    is still checked, users must still exist, and no permission is granted.
    """
    token = _verified_members.set(
        frozenset((tenant_id, user_id) for user_id in user_ids)
    )
    try:
        yield
    finally:
        _verified_members.reset(token)


def ensure_user_belongs_to_tenant(
    session: Session,
    *,
    tenant_id: str,
    user_id: int,
) -> UserModel:
    user = session.get(UserModel, user_id)
    if user is None:
        raise NotFoundError(f"User {user_id} was not found")

    tenant_identifiers = tenant_identifiers_for(session, tenant_id)
    if (
        tenant_id,
        user_id,
    ) not in _verified_members.get() and not user_belongs_to_tenant(
        user, tenant_identifiers
    ):
        raise AuthorizationError(
            f"User {user_id} does not belong to tenant {tenant_id}"
        )
    return user


def tenant_identifiers_for(session: Session, tenant_id: str) -> set[str]:
    normalized_tenant_id = tenant_id.strip()
    identifiers = {normalized_tenant_id} if normalized_tenant_id else set()
    tenant = session.scalars(
        select(M8flowTenantModel).where(
            or_(
                M8flowTenantModel.id == tenant_id,
                M8flowTenantModel.slug == tenant_id,
            )
        )
    ).first()
    if tenant is None:
        return identifiers

    for value in (tenant.id, tenant.slug):
        if isinstance(value, str):
            normalized = value.strip()
            if normalized:
                identifiers.add(normalized)
    return identifiers


def user_belongs_to_tenant(
    user: UserModel,
    tenant_identifiers: set[str],
) -> bool:
    return bool(user_tenant_identifiers(user).intersection(tenant_identifiers))


def user_tenant_identifiers(user: UserModel) -> set[str]:
    identifiers: set[str] = set()

    service_realm_value = service_realm(getattr(user, "service", None))
    if service_realm_value:
        identifiers.add(service_realm_value)

    for attribute_name in (
        "realm_identifier",
        "external_org_id",
        "external_user_id",
    ):
        raw_value = getattr(user, attribute_name, None)
        if not isinstance(raw_value, str):
            continue
        normalized_value = raw_value.strip()
        if normalized_value:
            identifiers.add(normalized_value)

    return identifiers


def service_realm(service: str | None) -> str | None:
    if not isinstance(service, str):
        return None

    normalized = service.rstrip("/")
    if "/realms/" in normalized:
        return normalized.split("/realms/")[-1].split("/")[0]
    if "/" in normalized:
        return normalized.rsplit("/", 1)[-1]
    return normalized or None
