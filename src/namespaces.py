"""
Namespace selection policy — which namespaces the tool manages.

One policy decides for BOTH the sync (`src/discovery.py`) and the admission
webhook (`src/webhook_cache.py`), so the two can never disagree about scope.

A namespace is managed when ALL of these hold, checked in this order:

  1. it is not force-excluded: `kube-system` and the release namespace are
     never managed, whatever the annotation or the lists say (the webhook's own
     namespaceSelector excludes the release namespace, so managing it would write
     CRs nothing applies);
  2. it does not match `excludeNamespaces` (always wins, over everything);
  3. it does not carry the annotation `kube-resource-updater.enabled: "false"`;
  4. at least one of: the annotation is `"true"`, the name matches
     `includeNamespaces`, or `defaultEnabled` is true.

`includeNamespaces` / `excludeNamespaces` entries are exact namespace names or
globs (`*` = any run of characters, `?` = one character; no character
classes). An unparseable annotation value counts as "not set".

Per-namespace annotation overrides (percentile, margins, autoRollout, ...)
keep working for namespaces selected through the lists — they just resolve to
the cluster defaults when the Namespace carries no annotations.
"""
from __future__ import annotations

import fnmatch
from collections.abc import Iterable, Mapping
from dataclasses import dataclass

from .overrides import ANNOTATION_PREFIX, OPT_IN_KEY, _parse_bool

# Never managed, whatever the annotation or the lists say: system pods must
# admit even when the webhook is misconfigured.
FORCE_EXCLUDED: frozenset[str] = frozenset({"kube-system"})


def _annotation_state(annotations: Mapping[str, str] | None) -> bool | None:
    """True / False for an explicit `enabled` annotation, None when unset or
    unparseable (so a typo falls through to the lists instead of deciding)."""
    if not annotations:
        return None
    raw = annotations.get(ANNOTATION_PREFIX + OPT_IN_KEY)
    if raw is None or not str(raw).strip():
        return None  # absent or empty: not set (an empty value is not an opt-out)
    try:
        return _parse_bool(raw)
    except ValueError:
        return None


def _matches(name: str, patterns: Iterable[str]) -> bool:
    return any(fnmatch.fnmatchcase(name, p) for p in patterns)


@dataclass(frozen=True)
class NamespacePolicy:
    include: tuple[str, ...] = ()
    exclude: tuple[str, ...] = ()
    default_enabled: bool = False
    # Never managed, even when annotated; the sync logs one INFO line when it
    # finds the annotation on it.
    release_namespace: str = ""

    @classmethod
    def from_config(cls, cfg) -> "NamespacePolicy":
        return cls(
            include=tuple(cfg.include_namespaces),
            exclude=tuple(cfg.exclude_namespaces),
            default_enabled=bool(cfg.default_enabled),
            release_namespace=cfg.release_namespace or "",
        )

    def decide(self, name: str, annotations: Mapping[str, str] | None) -> tuple[bool, str]:
        """(enabled, reason) — the reason feeds the debug log."""
        if name in FORCE_EXCLUDED:
            return False, "force-excluded system namespace"
        if _matches(name, self.exclude):
            return False, "matches excludeNamespaces"
        if self.release_namespace and name == self.release_namespace:
            return False, "release namespace is never managed"
        annotated = _annotation_state(annotations)
        if annotated is False:
            return False, "annotated enabled=false"
        if annotated is True:
            return True, "annotated enabled=true"
        if _matches(name, self.include):
            return True, "matches includeNamespaces"
        if self.default_enabled:
            return True, "defaultEnabled"
        return False, "not annotated and not selected by config"

    def is_enabled(self, name: str, annotations: Mapping[str, str] | None) -> bool:
        return self.decide(name, annotations)[0]
