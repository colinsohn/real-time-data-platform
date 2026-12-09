"""Synchronous in-process cooperative rebalance simulation, not a Kafka broker.

The coordinator serializes membership changes, polls and offset commits. Hooks
flush revoked partitions before new ownership is published; their durable side
effects cannot be rolled back and must be idempotent. Direct topic access bypasses
this API's fencing. No distributed membership or network-failure guarantee.
"""
from dataclasses import dataclass
from threading import RLock
from typing import Callable, Dict, Mapping, Tuple
import uuid

from .kafka_log import KafkaRecord, PartitionedTopicLog


class StaleAssignmentError(RuntimeError):
    """A consumer used a lease from an earlier generation/coordinator instance."""


@dataclass(frozen=True)
class AssignmentLease:
    member_id: str
    generation: int
    partitions: Tuple[int, ...]
    session_id: str


RevocationHook = Callable[[AssignmentLease, Tuple[int, ...]], None]


class ConsumerGroupSimulator:
    """Balanced sticky assignment and pre-revocation flush for one topic/group.

    All members must use this same live coordinator. Membership is ephemeral;
    offsets are persisted by the supplied topic. A new coordinator fences leases
    from previous instances, but does not coordinate with another live instance.
    """

    def __init__(self, topic: PartitionedTopicLog, consumer_group: str):
        if not isinstance(consumer_group, str) or not consumer_group.strip():
            raise ValueError("consumer_group must be nonempty")
        self.topic = topic
        self.consumer_group = consumer_group
        self._session = uuid.uuid4().hex
        self._generation = 0
        self._assignments: Dict[str, Tuple[int, ...]] = {}
        self._hooks: Dict[str, RevocationHook] = {}
        self._lock = RLock()
        self._rebalancing = False

    def snapshot(self) -> Dict[str, AssignmentLease]:
        with self._lock:
            return {member: self.assignment(member) for member in self._assignments}

    def assignment(self, member_id: str) -> AssignmentLease:
        with self._lock:
            if member_id not in self._assignments:
                raise StaleAssignmentError("member is not assigned")
            return AssignmentLease(member_id, self._generation,
                                   self._assignments[member_id], self._session)

    def join(self, member_id: str, on_revoke: RevocationHook) -> AssignmentLease:
        with self._lock:
            if self._rebalancing:
                raise RuntimeError("membership change during revocation hook")
            if not isinstance(member_id, str) or not member_id.strip() or member_id in self._hooks:
                raise ValueError("member_id must be nonempty and not already joined")
            if not callable(on_revoke):
                raise ValueError("on_revoke must be callable")
            hooks = dict(self._hooks)
            hooks[member_id] = on_revoke
            self._rebalance(hooks)
            return self.assignment(member_id)

    def leave(self, member_id: str) -> None:
        with self._lock:
            if self._rebalancing:
                raise RuntimeError("membership change during revocation hook")
            if member_id not in self._hooks:
                raise ValueError("member has not joined")
            hooks = dict(self._hooks)
            del hooks[member_id]
            self._rebalance(hooks)

    def _candidate(self, members) -> Dict[str, Tuple[int, ...]]:
        members = sorted(members)
        if not members:
            return {}
        base, extra = divmod(self.topic.num_partitions, len(members))
        # Give the extra slots to members already holding most partitions. Keep
        # up to each target, then move only the excess/departed partitions.
        ranked = sorted(members, key=lambda m: (-len(self._assignments.get(m, ())), m))
        extra_members = set(ranked[:extra])
        targets = {m: base + (m in extra_members) for m in members}
        kept = {m: list(self._assignments.get(m, ()))[:targets[m]] for m in members}
        owned = {p for parts in kept.values() for p in parts}
        free = iter(sorted(set(range(self.topic.num_partitions)) - owned))
        for member in members:
            while len(kept[member]) < targets[member]:
                kept[member].append(next(free))
        return {m: tuple(sorted(parts)) for m, parts in kept.items()}

    def _rebalance(self, hooks: Dict[str, RevocationHook]) -> None:
        candidate = self._candidate(hooks)
        self._rebalancing = True
        try:
            for member, old_parts in sorted(self._assignments.items()):
                revoked = tuple(sorted(set(old_parts) - set(candidate.get(member, ()))))
                if revoked:
                    self._hooks[member](self.assignment(member), revoked)
            # Membership/generation change is the publication point. Hook errors
            # leave old ownership intact, though already-flushed offsets persist.
            self._assignments = candidate
            self._hooks = hooks
            self._generation += 1
        finally:
            self._rebalancing = False

    def _validate(self, lease: AssignmentLease) -> None:
        if (not isinstance(lease, AssignmentLease) or lease.session_id != self._session
                or lease.generation != self._generation
                or lease.member_id not in self._assignments
                or lease.partitions != self._assignments[lease.member_id]):
            raise StaleAssignmentError("assignment lease is stale or not owned")

    def poll(self, lease: AssignmentLease, max_records: int = 500) -> list[KafkaRecord]:
        with self._lock:
            self._validate(lease)
            if self._rebalancing:
                raise RuntimeError("polling is paused during revocation hooks")
            return self.topic.poll_uncommitted(self.consumer_group, max_records, lease.partitions)

    def commit_offsets(self, lease: AssignmentLease, next_offsets: Mapping[int, int]) -> None:
        with self._lock:
            self._validate(lease)
            # Reject the full candidate before any topic mutation. During a hook,
            # old-generation commits are allowed to finish the pending flush.
            if any(type(p) is not int or p not in lease.partitions for p in next_offsets):
                raise ValueError("cannot commit an unowned partition")
            self.topic.commit_offsets(self.consumer_group, next_offsets)
