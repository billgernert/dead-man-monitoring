"""Completion-age heartbeat logic with separate work and observer failure states."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from enum import Enum
from typing import Protocol, Sequence


class CompletionState(str, Enum):
    FRESH = "fresh"
    STALE = "stale"
    MISSING = "missing"
    UNREADABLE = "unreadable"
    PUBLISH_FAILED = "publish-failed"


class ReceiverState(str, Enum):
    HEALTHY = "healthy"
    WORK_STALE = "work-stale"
    SENDER_SILENT = "sender-silent"


@dataclass(frozen=True)
class HeartbeatPolicy:
    stale_after: timedelta
    sender_silent_after: timedelta
    missing_age_seconds: int = 999_999
    future_tolerance: timedelta = timedelta(minutes=5)

    def __post_init__(self) -> None:
        if self.stale_after <= timedelta(0):
            raise ValueError("stale_after must be positive")
        if self.sender_silent_after <= timedelta(0):
            raise ValueError("sender_silent_after must be positive")
        if self.missing_age_seconds < int(self.stale_after.total_seconds()):
            raise ValueError("missing age must be stale")
        if self.future_tolerance < timedelta(0):
            raise ValueError("future_tolerance cannot be negative")


@dataclass(frozen=True)
class Source:
    name: str

    def __post_init__(self) -> None:
        if not self.name or any(character.isspace() for character in self.name):
            raise ValueError("source name must be a non-empty identifier")


class CompletionReader(Protocol):
    def completed_at(self, source: Source) -> datetime | None:
        """Return the latest successful completion, or None when one has never existed."""


class AgePublisher(Protocol):
    def publish_age(self, source: Source, age_seconds: int) -> None:
        """Publish one completion-age sample or raise when the receiver rejects it."""


class CompletionRecorder(Protocol):
    def record_completion(self, source: Source, completed_at: datetime) -> None:
        """Persist a completion timestamp after the primary delivery succeeds."""


@dataclass(frozen=True)
class RecordResult:
    recorded: bool
    warning: str | None = None


@dataclass(frozen=True)
class Observation:
    source: str
    state: CompletionState
    age_seconds: int | None
    published: bool
    detail: str | None = None


@dataclass(frozen=True)
class SenderRun:
    observations: tuple[Observation, ...]

    @property
    def successful(self) -> bool:
        failed = {CompletionState.UNREADABLE, CompletionState.PUBLISH_FAILED}
        return all(observation.state not in failed for observation in self.observations)


def _utc(value: datetime, label: str) -> datetime:
    if value.tzinfo is None or value.utcoffset() is None:
        raise ValueError("%s must be timezone-aware" % label)
    return value.astimezone(timezone.utc)


def record_delivery_completion(
    recorder: CompletionRecorder,
    source: Source,
    completed_at: datetime,
) -> RecordResult:
    """Record after delivery without changing an already successful delivery result."""
    completed_at = _utc(completed_at, "completed_at")
    try:
        recorder.record_completion(source, completed_at)
    except Exception as exc:  # The storage adapter is the intended failure boundary.
        return RecordResult(False, "completion record failed: %s" % type(exc).__name__)
    return RecordResult(True)


def _observation(
    reader: CompletionReader,
    publisher: AgePublisher,
    source: Source,
    now: datetime,
    policy: HeartbeatPolicy,
) -> Observation:
    try:
        completed_at = reader.completed_at(source)
    except Exception as exc:  # One unavailable source must not hide the other measurements.
        return Observation(source.name, CompletionState.UNREADABLE, None, False, type(exc).__name__)

    if completed_at is None:
        state = CompletionState.MISSING
        age_seconds = policy.missing_age_seconds
    else:
        try:
            completed_at = _utc(completed_at, "completed_at")
        except ValueError as exc:
            return Observation(source.name, CompletionState.UNREADABLE, None, False, str(exc))
        if completed_at - now > policy.future_tolerance:
            return Observation(
                source.name, CompletionState.UNREADABLE, None, False, "future completion timestamp"
            )
        age_seconds = max(0, int((now - completed_at).total_seconds()))
        state = (
            CompletionState.STALE
            if age_seconds >= int(policy.stale_after.total_seconds())
            else CompletionState.FRESH
        )

    try:
        publisher.publish_age(source, age_seconds)
    except Exception as exc:  # A rejected sample must make the sender run unhealthy.
        return Observation(
            source.name, CompletionState.PUBLISH_FAILED, age_seconds, False, type(exc).__name__
        )
    return Observation(source.name, state, age_seconds, True)


def collect_and_publish(
    reader: CompletionReader,
    publisher: AgePublisher,
    sources: Sequence[Source],
    now: datetime,
    policy: HeartbeatPolicy,
) -> SenderRun:
    """Read and publish every source, retaining failures as explicit observations."""
    now = _utc(now, "now")
    if not sources:
        raise ValueError("at least one source is required")
    names = [source.name for source in sources]
    if len(names) != len(set(names)):
        raise ValueError("source names must be unique")
    return SenderRun(tuple(
        _observation(reader, publisher, source, now, policy) for source in sources
    ))


def receiver_state(
    last_sample_at: datetime | None,
    completion_age_seconds: int | None,
    now: datetime,
    policy: HeartbeatPolicy,
) -> ReceiverState:
    """Distinguish stale work from a sender that no longer provides samples."""
    now = _utc(now, "now")
    if last_sample_at is None:
        return ReceiverState.SENDER_SILENT
    last_sample_at = _utc(last_sample_at, "last_sample_at")
    if now - last_sample_at >= policy.sender_silent_after:
        return ReceiverState.SENDER_SILENT
    if completion_age_seconds is None:
        return ReceiverState.SENDER_SILENT
    if completion_age_seconds >= int(policy.stale_after.total_seconds()):
        return ReceiverState.WORK_STALE
    return ReceiverState.HEALTHY
