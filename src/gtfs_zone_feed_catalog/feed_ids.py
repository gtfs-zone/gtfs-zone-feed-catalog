"""Feed ids: `f-` and 10 hex of sha256 of the feed's anchor's identity.

A feed's anchor is the member first seen earliest (`source.first_seen`), ties
to the smaller row id. Absent rows still in `source` stay members of the feed
they were last in, so an anchor that goes absent keeps the id until retention
deletes it; then the next oldest member is the anchor.

A row's identity is its own id, unless it succeeds a row that is absent from
its source: then it carries that row's identity and takes its `first_seen`.
Successors:

- Transitland: a row whose `supersedes_ids` names the old onestop id;
- Mobility Database: the one row a row's `redirects` name;
- NTD: the only present row of an `ntd_id`, after the one row of it last seen
  before this row was first seen.

`source.predecessor` keeps the link: the predecessor while it is still listed,
then the identity it passed on, so the id outlives the predecessor's row.
"""

import hashlib
from collections import Counter, defaultdict
from dataclasses import dataclass, field
from datetime import UTC, datetime

from gtfs_zone_feed_catalog.catalog import Source

# Sorts a row missing from `source` after every dated row.
_UNSEEN = datetime.max.replace(tzinfo=UTC)


@dataclass(frozen=True, slots=True)
class IdHistory:
    """What the `source` and `feed_member` tables say about past runs."""

    # Every row in `source`, present or absent.
    first_seen: dict[str, datetime] = field(default_factory=dict)
    last_seen: dict[str, datetime] = field(default_factory=dict)
    predecessor: dict[str, str] = field(default_factory=dict)
    # Feed id -> its members, present or absent.
    members: dict[str, set[str]] = field(default_factory=dict)


@dataclass(frozen=True, slots=True)
class Carry:
    """Changes to `source` rows: new `predecessor` and `first_seen` values."""

    predecessor: dict[str, str] = field(default_factory=dict)
    first_seen: dict[str, datetime] = field(default_factory=dict)


def _aware(value: datetime) -> datetime:
    return value if value.tzinfo else value.replace(tzinfo=UTC)


def _ntd_id(source_id: str) -> str:
    """The NTD id in `ntd:<ntd id>-<url hash>:static`."""
    return source_id.split(":")[1].rsplit("-", 1)[0]


def successors(rows: list[Source], history: IdHistory) -> dict[str, str]:
    """{row id: its predecessor's row id} from today's catalogs, for present
    rows whose predecessor is in `source`."""
    present = {row.source_id for row in rows}
    found: dict[str, str] = {}

    for row in rows:
        if row.catalog != "transitland":
            continue
        olds = [
            f"tl:{old}:{row.kind}"
            for old in row.supersedes_ids
            if f"tl:{old}:{row.kind}" in history.first_seen
        ]
        if olds:
            found[row.source_id] = min(
                olds, key=lambda r: (_aware(history.first_seen[r]), r)
            )

    for row in rows:
        if row.catalog == "mobilitydatabase" and len(row.redirects) == 1:
            target = f"md:{row.redirects[0]}:{row.kind}"
            if target in present and target != row.source_id:
                found[target] = row.source_id

    by_ntd: dict[str, list[str]] = defaultdict(list)
    for source_id in present | set(history.first_seen):
        if source_id.startswith("ntd:"):
            by_ntd[_ntd_id(source_id)].append(source_id)
    for ntd_rows in by_ntd.values():
        live = [r for r in ntd_rows if r in present]
        if len(live) != 1 or live[0] not in history.first_seen:
            continue
        (successor,) = live
        start = _aware(history.first_seen[successor])
        before = [
            r
            for r in ntd_rows
            if r not in present
            and r in history.last_seen
            and _aware(history.last_seen[r]) < start
        ]
        if not before:
            continue
        latest = max(_aware(history.last_seen[r]) for r in before)
        last = [r for r in before if _aware(history.last_seen[r]) == latest]
        # Several rows gone in one run: no telling which one was replaced.
        if len(last) == 1:
            found[successor] = last[0]
    return found


def carry(rows: list[Source], history: IdHistory) -> Carry:
    """Each present row's predecessor, stored or found today, and the
    first_seen it takes from one that is absent. A predecessor that carries an
    identity itself passes that identity on."""
    present = {row.source_id for row in rows}
    found = successors(rows, history)
    predecessor: dict[str, str] = {}
    first_seen: dict[str, datetime] = {}
    for source_id in sorted(present):
        # A stored link wins: a later candidate never re-points an identity.
        before = history.predecessor.get(source_id) or found.get(source_id)
        if not before or before == source_id:
            continue
        if before in present:
            predecessor[source_id] = before
            continue
        root = history.predecessor.get(before)
        predecessor[source_id] = root if root and root not in present else before
        if before in history.first_seen and source_id in history.first_seen:
            first_seen[source_id] = min(
                _aware(history.first_seen[source_id]),
                _aware(history.first_seen[before]),
            )
    return Carry(
        predecessor={
            s: p for s, p in predecessor.items() if history.predecessor.get(s) != p
        },
        first_seen={
            s: f for s, f in first_seen.items() if _aware(history.first_seen[s]) != f
        },
    )


def apply(history: IdHistory, change: Carry) -> IdHistory:
    return IdHistory(
        first_seen={**history.first_seen, **change.first_seen},
        last_seen=history.last_seen,
        predecessor={**history.predecessor, **change.predecessor},
        members=history.members,
    )


def held(groups: list[list[str]], history: IdHistory) -> list[list[str]]:
    """Per group, the absent rows that stay its members: those whose last
    feed's present members are mostly in it (ties to the earlier group)."""
    present = {source_id for members in groups for source_id in members}
    index = {source_id: i for i, members in enumerate(groups) for source_id in members}
    result: list[list[str]] = [[] for _ in groups]
    for members in history.members.values():
        absent = sorted(
            m for m in members if m not in present and m in history.first_seen
        )
        counts = Counter(index[m] for m in members if m in index)
        if absent and counts:
            target = min(counts, key=lambda i: (-counts[i], i))
            result[target] += absent
    return [sorted(set(rows)) for rows in result]


def mint(identity: str, taken: set[str]) -> str:
    """`f-` and 10 hex of sha256 of `identity`; a suffixed hash on a clash."""
    for attempt in range(1000):
        seed = identity if attempt == 0 else f"{identity}\n{attempt}"
        feed_id = f"f-{hashlib.sha256(seed.encode()).hexdigest()[:10]}"
        if feed_id not in taken:
            return feed_id
    raise RuntimeError("could not mint an unused feed id")


def _order(source_id: str, history: IdHistory) -> tuple[datetime, str]:
    seen = history.first_seen.get(source_id)
    return (_aware(seen) if seen else _UNSEEN, source_id)


def identity(source_id: str, present: set[str], history: IdHistory) -> str:
    """The row whose identity `source_id` carries: its predecessor's once that
    is absent, else its own."""
    before = history.predecessor.get(source_id)
    return before if before and before not in present else source_id


def assign_ids(groups: list[list[str]], history: IdHistory | None = None) -> list[str]:
    """One id per group, from its anchor's identity. Two groups claiming one
    identity: the group holding that row keeps it, else the earlier anchor;
    the other falls back to its anchor's own row id."""
    history = history or IdHistory()
    kept = held(groups, history)
    present = {source_id for members in groups for source_id in members}
    everyone = [[*members, *more] for members, more in zip(groups, kept, strict=True)]
    anchors = [min(members, key=lambda m: _order(m, history)) for members in everyone]
    keys = [identity(anchor, present, history) for anchor in anchors]

    claims: dict[str, list[int]] = defaultdict(list)
    for index, key in enumerate(keys):
        claims[key].append(index)
    for key, owners in claims.items():
        if len(owners) > 1:
            keep = next(
                (i for i in owners if key in everyone[i]),
                min(owners, key=lambda i: _order(anchors[i], history)),
            )
            for i in owners:
                if i != keep:
                    keys[i] = anchors[i]

    ids: list[str] = [""] * len(groups)
    taken: set[str] = set()
    for index in sorted(range(len(groups)), key=lambda i: (keys[i], anchors[i])):
        ids[index] = mint(keys[index], taken)
        taken.add(ids[index])
    return ids
