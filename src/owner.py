"""
Release ownership of the ResourceOverrides the tool writes.

Two releases can run in one cluster (say, a dry-run release for some namespaces
and a live release for others). Every CR the tool writes carries

    kube-resource-updater.io/owner: <releaseName>.<releaseNamespace>

so each release prunes, and warns about, only its own CRs. The chart injects
both names into the ConfigMap; outside the chart `RELEASE_NAME` and
`POD_NAMESPACE` do the same. With no release identity the value is empty, no
owner label is written and the 0.3.1 behaviour (every `managed-by` CR belongs
to this tool) applies.

`config.owner` replaces the derived value (a renamed or moved release keeps the identity
its CRs already carry); `config.adoptOwners` lists former identities whose CRs this
release takes over inside its selected namespaces.

A label value holds at most 63 characters of `[A-Za-z0-9_.-]`, starting and
ending alphanumeric. A release name (53) plus a namespace (63) can exceed that,
so a value that does not fit is cut and suffixed with a hash of the full
`(release, namespace)` pair: still deterministic, still distinct.
"""
from __future__ import annotations

import hashlib
import re

OWNER_LABEL = "kube-resource-updater.io/owner"

_MAX_LABEL_VALUE = 63
_HASH_LEN = 8
_VALID = re.compile(r"^[A-Za-z0-9]([-A-Za-z0-9_.]*[A-Za-z0-9])?$")
_INVALID_CHARS = re.compile(r"[^A-Za-z0-9_.-]")


def is_label_value(value: str) -> bool:
    """True when `value` is a valid Kubernetes label value (non-empty here)."""
    return len(value) <= _MAX_LABEL_VALUE and bool(_VALID.match(value))


def owner_value(release_name: str, release_namespace: str) -> str:
    """Label value identifying a release, or "" when either part is unknown."""
    name, namespace = (release_name or "").strip(), (release_namespace or "").strip()
    if not name or not namespace:
        return ""
    raw = f"{name}.{namespace}"
    if len(raw) <= _MAX_LABEL_VALUE and _VALID.match(raw):
        return raw
    # The digest covers the pair with a separator no release name or namespace
    # contains, so ("a.b", "c") and ("a", "b.c") hash apart.
    digest = hashlib.sha256(f"{name}/{namespace}".encode()).hexdigest()[:_HASH_LEN]
    keep = _MAX_LABEL_VALUE - _HASH_LEN - 1
    base = _INVALID_CHARS.sub("-", raw)[:keep].strip("-_.")
    return f"{base}-{digest}" if base else digest
