from __future__ import annotations

from typing import List

from models.document import Permission

# OneDrive roles that grant upload rights
_UPLOAD_ROLES = {"owner", "write"}


def can_upload(user_email: str, permissions: List[Permission]) -> bool:
    """
    Return True if the user's email has write or owner access
    in the given permission list.
    """
    normalized = user_email.strip().lower()
    for p in permissions:
        if p.email and p.email.strip().lower() == normalized:
            if p.role and p.role.lower() in _UPLOAD_ROLES:
                return True
    return False


def normalize_graph_permissions(graph_items: list) -> List[Permission]:
    """
    Convert raw Graph API permission objects into our Permission model.

    Graph API returns items like:
      {
        "roles": ["write"],
        "grantedTo": { "user": { "id": "...", "email": "...", "displayName": "..." } }
      }
    or link-based:
      {
        "roles": ["read"],
        "link": { "scope": "organization", "type": "view" }
      }
    """
    result: List[Permission] = []

    for item in graph_items:
        roles = item.get("roles", [])
        role = roles[0] if roles else None

        # Single-user grant — try both v1 and v2 field names
        for field in ("grantedTo", "grantedToV2"):
            granted_to = item.get(field)
            if not granted_to:
                continue

            # Work/school accounts use "user"; personal accounts use "siteUser"
            user = granted_to.get("user") or granted_to.get("siteUser") or {}
            if user:
                email = user.get("email") or user.get("loginName")
                result.append(
                    Permission(
                        user_id=user.get("id"),
                        email=email,
                        role=role,
                    )
                )

            # Group / siteGroup inside the same grant
            group = granted_to.get("siteGroup") or {}
            if group:
                result.append(
                    Permission(
                        group_id=str(group.get("id", "")),
                        group_name=group.get("displayName"),
                        role=role,
                    )
                )

        # Multi-user grants (shared links with specific people)
        # Graph returns "grantedToIdentities" or "grantedToIdentitiesV2"
        for field in ("grantedToIdentities", "grantedToIdentitiesV2"):
            identities = item.get(field) or []
            for identity in identities:
                user = identity.get("user") or identity.get("siteUser") or {}
                if user:
                    email = user.get("email") or user.get("loginName")
                    result.append(
                        Permission(
                            user_id=user.get("id"),
                            email=email,
                            role=role,
                        )
                    )

        # Link-based sharing (org-wide or anonymous)
        link = item.get("link") or {}
        if link.get("scope") == "organization":
            result.append(Permission(group_name="organization", role=role))
        elif link.get("scope") == "anonymous":
            result.append(Permission(group_name="anonymous", role=role))

    return result


def normalize_google_drive_permissions(drive_items: list) -> List[Permission]:
    """
    Convert raw Google Drive API permission objects into our Permission model.

    Drive API returns items like:
      {
        "id": "...",
        "type": "user",
        "emailAddress": "user@example.com",
        "role": "writer",
        "displayName": "John Doe"
      }
    or domain-wide:
      {
        "id": "...",
        "type": "domain",
        "domain": "example.com",
        "role": "reader"
      }
    or anyone:
      {
        "id": "anyoneWithLink",
        "type": "anyone",
        "role": "reader"
      }
    """
    result: List[Permission] = []

    for item in drive_items:
        perm_type = item.get("type", "")
        role = item.get("role", "")

        if perm_type == "user":
            email = item.get("emailAddress")
            result.append(
                Permission(
                    user_id=item.get("id"),
                    email=email,
                    role=role,
                )
            )
        elif perm_type == "group":
            email = item.get("emailAddress")
            result.append(
                Permission(
                    group_id=item.get("id"),
                    group_name=item.get("displayName") or email,
                    email=email,
                    role=role,
                )
            )
        elif perm_type == "domain":
            domain = item.get("domain")
            result.append(
                Permission(
                    group_name=f"domain:{domain}",
                    role=role,
                )
            )
        elif perm_type == "anyone":
            result.append(
                Permission(
                    group_name="anyone",
                    role=role,
                )
            )

    return result
