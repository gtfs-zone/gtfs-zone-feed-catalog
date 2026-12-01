"""Check history, shaped so storage does not grow with feeds x days.

Forty thousand endpoints checked daily is fifteen million rows a year if every
check is a row, and nobody ever reads fourteen million of them. So a check
writes a row only when the answer *changes*: ``endpoint_state`` holds one row
per transition, and the current answer lives on ``endpoint`` itself. A URL that
has been up for a year is one row.

History is keyed by normalized URL, because the URL is what is checked. A
catalog row and a logical feed have no state of their own; both derive it from
their URLs through ``source_endpoint`` and ``feed_member``.

These tables are this repo's, with this repo's Alembic. They share the database
with Dagster's own run and event storage, which owns its schema and creates it
itself; the names here do not collide with any of Dagster's.
"""

from __future__ import annotations

from datetime import UTC, date, datetime
from typing import Any

from sqlalchemy import (
    JSON,
    BigInteger,
    Boolean,
    Date,
    DateTime,
    ForeignKey,
    Index,
    Integer,
    String,
    Text,
)
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column


def _utcnow() -> datetime:
    return datetime.now(UTC)


class Base(DeclarativeBase):
    pass


class SourceRecord(Base):
    """Current catalog state, one row per source id."""

    __tablename__ = "source"

    source_id: Mapped[str] = mapped_column(String(255), primary_key=True)
    catalog: Mapped[str] = mapped_column(String(32), nullable=False)
    kind: Mapped[str] = mapped_column(String(8), nullable=False)
    # Unbounded: some catalog names are joined operator lists thousands of
    # characters long.
    name: Mapped[str] = mapped_column(Text, nullable=False, default="")
    # The row's primary endpoint, for reading the table without a join to the
    # published artifact. Not unique: two catalogs may list the same URL.
    download_url: Mapped[str] = mapped_column(Text, nullable=False, default="")

    first_seen: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, default=_utcnow
    )
    last_seen_in_catalog: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, default=_utcnow
    )
    # False once a catalog stops listing it. Kept for the retention window so a
    # feed that vanishes for a week and returns does not lose its history.
    present: Mapped[bool] = mapped_column(Boolean, nullable=False, default=True)
    # The row this one succeeds, while that row is listed; then the row whose
    # identity it carries. See ``feed_ids``.
    predecessor: Mapped[str | None] = mapped_column(String(255), nullable=True)

    __table_args__ = (
        Index("ix_source_present_last_seen", "present", "last_seen_in_catalog"),
    )


class EndpointRecord(Base):
    """One checked URL, by normalized form, with the facts of its last check."""

    __tablename__ = "endpoint"

    url: Mapped[str] = mapped_column(Text, primary_key=True)
    first_seen: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, default=_utcnow
    )
    # Last run in which a present source listed it; retention reads this.
    last_seen: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, default=_utcnow
    )

    last_checked: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), nullable=True
    )
    # up / down / unknown. unknown means it was never checkable (an API key we
    # do not hold), which is not the same as down.
    state: Mapped[str] = mapped_column(String(16), nullable=False, default="unknown")
    consecutive_failures: Mapped[int] = mapped_column(
        Integer, nullable=False, default=0
    )
    # Whether any check has seen it up, so a down URL that never answered is
    # not shown as down since its first check.
    ever_up: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False)

    status_code: Mapped[int | None] = mapped_column(Integer, nullable=True)
    error_class: Mapped[str] = mapped_column(String(32), nullable=False, default="")
    content_type: Mapped[str] = mapped_column(Text, nullable=False, default="")
    # Static URLs only; a realtime body's size says nothing useful.
    content_length: Mapped[int | None] = mapped_column(BigInteger, nullable=True)
    last_modified: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), nullable=True
    )
    etag: Mapped[str] = mapped_column(Text, nullable=False, default="")
    final_url: Mapped[str] = mapped_column(Text, nullable=False, default="")
    latency_ms: Mapped[int | None] = mapped_column(Integer, nullable=True)
    # sha256 of the last body feed_fetch downloaded; "" until one was.
    sha256: Mapped[str] = mapped_column(String(64), nullable=False, default="")

    __table_args__ = (
        Index("ix_endpoint_last_seen", "last_seen"),
        Index("ix_endpoint_state", "state"),
    )


class SourceEndpoint(Base):
    """Which URL a source row names for each of its roles."""

    __tablename__ = "source_endpoint"

    source_id: Mapped[str] = mapped_column(
        String(255),
        ForeignKey("source.source_id", ondelete="CASCADE"),
        primary_key=True,
    )
    role: Mapped[str] = mapped_column(String(16), primary_key=True)
    url: Mapped[str] = mapped_column(
        Text, ForeignKey("endpoint.url", ondelete="CASCADE"), nullable=False, index=True
    )


class CheckRun(Base):
    """One row per pipeline run, so a run's numbers survive the event log."""

    __tablename__ = "check_run"

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    started_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, default=_utcnow
    )
    finished_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), nullable=True
    )
    sources_total: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    endpoints_checked: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    endpoints_ok: Mapped[int] = mapped_column(Integer, nullable=False, default=0)


class EndpointState(Base):
    """One row per *state change* of a URL, never one per check."""

    __tablename__ = "endpoint_state"

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    url: Mapped[str] = mapped_column(
        Text,
        ForeignKey("endpoint.url", ondelete="CASCADE"),
        nullable=False,
        index=True,
    )
    check_run_id: Mapped[int | None] = mapped_column(
        Integer, ForeignKey("check_run.id", ondelete="SET NULL"), nullable=True
    )
    state: Mapped[str] = mapped_column(String(16), nullable=False)
    changed_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, default=_utcnow, index=True
    )
    status_code: Mapped[int | None] = mapped_column(Integer, nullable=True)
    error_class: Mapped[str] = mapped_column(String(32), nullable=False, default="")


class EndpointVersion(Base):
    """One row per change of a URL's downloaded body, never one per download."""

    __tablename__ = "endpoint_version"

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    url: Mapped[str] = mapped_column(
        Text,
        ForeignKey("endpoint.url", ondelete="CASCADE"),
        nullable=False,
        index=True,
    )
    check_run_id: Mapped[int | None] = mapped_column(
        Integer, ForeignKey("check_run.id", ondelete="SET NULL"), nullable=True
    )
    sha256: Mapped[str] = mapped_column(String(64), nullable=False)
    size: Mapped[int | None] = mapped_column(BigInteger, nullable=True)
    changed_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, default=_utcnow, index=True
    )


class EndpointContent(Base):
    """What a URL's download last held, as timetable-sites's content report says.

    Only URLs timetable-sites builds a site from have one. ``facts`` is the report's
    feed_info, service range, agencies and counts, set when the outcome is ok.
    """

    __tablename__ = "endpoint_content"

    url: Mapped[str] = mapped_column(
        Text, ForeignKey("endpoint.url", ondelete="CASCADE"), primary_key=True
    )
    checked: Mapped[date] = mapped_column(Date, nullable=False)
    # ok, not_zip, missing_files, parse_error, http_error, timeout, memory, error.
    outcome: Mapped[str] = mapped_column(String(32), nullable=False)
    since: Mapped[date] = mapped_column(Date, nullable=False)
    detail: Mapped[str] = mapped_column(Text, nullable=False, default="")
    sha256: Mapped[str] = mapped_column(String(64), nullable=False, default="")
    size: Mapped[int | None] = mapped_column(BigInteger, nullable=True)
    facts: Mapped[dict[str, Any] | None] = mapped_column(JSON, nullable=True)


class EndpointContentState(Base):
    """One row per change of a URL's content outcome, never one per report."""

    __tablename__ = "endpoint_content_state"

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    url: Mapped[str] = mapped_column(
        Text,
        ForeignKey("endpoint.url", ondelete="CASCADE"),
        nullable=False,
        index=True,
    )
    outcome: Mapped[str] = mapped_column(String(32), nullable=False)
    detail: Mapped[str] = mapped_column(Text, nullable=False, default="")
    changed_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, default=_utcnow, index=True
    )


class FeedRecord(Base):
    """One logical feed: a transit system, across catalogs and roles.

    The id is persisted so it can go in a shareable URL; see ``assets.feeds``
    for how it survives regrouping.
    """

    __tablename__ = "feed"

    feed_id: Mapped[str] = mapped_column(String(64), primary_key=True)
    name: Mapped[str] = mapped_column(Text, nullable=False, default="")
    first_seen: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, default=_utcnow
    )
    last_seen: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, default=_utcnow
    )
    # False once no current group maps to it. Kept, with its members, for the
    # retention window so a group that returns gets its old id back.
    present: Mapped[bool] = mapped_column(Boolean, nullable=False, default=True)
    # The present feed that took most of its members when it went absent.
    moved_to: Mapped[str | None] = mapped_column(String(64), nullable=True)

    __table_args__ = (Index("ix_feed_present_last_seen", "present", "last_seen"),)


class FeedMember(Base):
    """A source row's role within a logical feed."""

    __tablename__ = "feed_member"

    feed_id: Mapped[str] = mapped_column(
        String(64), ForeignKey("feed.feed_id", ondelete="CASCADE"), primary_key=True
    )
    source_id: Mapped[str] = mapped_column(
        String(255),
        ForeignKey("source.source_id", ondelete="CASCADE"),
        primary_key=True,
        index=True,
    )
    role: Mapped[str] = mapped_column(String(16), primary_key=True)
