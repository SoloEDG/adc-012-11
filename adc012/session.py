"""Interleaved per-channel reassembly with versioned, compactable identities.

Two independent replay windows are maintained:

* Frames: only the most recent ``replay_window`` frame digests of a channel
  epoch are kept.  Older frames are rejected, never folded into "new" data.
* Messages: the delivery layer keeps an explicit acknowledgement frontier and
  only the most recent acknowledged identities.  Publishing an identity at or
  below the published frontier is always a duplicate.

Retired epochs are kept as tombstone records.  A conflicting resend from a
retired epoch raises; an exact duplicate is ignored; frames outside the
retained epoch window are rejected uniformly.  All of this survives
``export_state`` / ``restore`` so a restart cannot launder an old identity into
a fresh message.
"""
import json
from dataclasses import dataclass, field
from hashlib import sha256

from .delivery import DeliveredMessage, Delivery
from .protocol_v2 import CANCEL, END, OPEN, FrameV2, decode_one

DEFAULT_REPLAY_WINDOW = 64
DEFAULT_EPOCH_WINDOW = 2


def frame_digest(frame: FrameV2) -> str:
    """Identity digest of a frame; flags participate, so a CANCEL cannot
    masquerade as a data frame at the same sequence number."""
    return sha256(frame.payload + bytes((frame.flags,))).hexdigest()


@dataclass
class Channel:
    epoch: int
    next_sequence: int = 0
    next_message: int = 0
    closed: bool = False
    partial: bytearray = field(default_factory=bytearray)
    unfinished: bool = False
    seen: dict[int, str] = field(default_factory=dict)


@dataclass
class RetiredEpoch:
    """Bounded tombstone for an epoch replaced by a newer ``OPEN``."""
    epoch: int
    next_sequence: int
    seen: dict[int, str] = field(default_factory=dict)


class Session:
    def __init__(self, max_message: int = 1 << 20,
                 replay_window: int = DEFAULT_REPLAY_WINDOW,
                 epoch_window: int = DEFAULT_EPOCH_WINDOW,
                 compact: bool = True):
        if not isinstance(replay_window, int) or replay_window < 0:
            raise ValueError("replay_window must be a non-negative integer")
        if not isinstance(epoch_window, int) or epoch_window < 0:
            raise ValueError("epoch_window must be a non-negative integer")
        self.max_message = max_message
        self.replay_window = replay_window
        self.epoch_window = epoch_window
        self.auto_compact = compact
        self._buffer = bytearray()
        self._channels: dict[int, Channel] = {}
        self._retired: dict[int, list[RetiredEpoch]] = {}
        self.delivery = Delivery(replay_window, compact)

    # -- frame level -----------------------------------------------------

    def _retire(self, number: int, channel: Channel):
        history = self._retired.setdefault(number, [])
        history.append(RetiredEpoch(channel.epoch, channel.next_sequence,
                                    dict(channel.seen)))
        if self.auto_compact and len(history) > self.epoch_window:
            del history[:len(history) - self.epoch_window]

    def _prune_seen(self, channel: Channel):
        if not self.auto_compact:
            return
        cutoff = channel.next_sequence - self.replay_window
        for sequence in tuple(channel.seen):
            if sequence < cutoff:
                del channel.seen[sequence]

    def _accept_retired(self, frame: FrameV2):
        record = None
        for candidate in self._retired.get(frame.channel, ()):
            if candidate.epoch == frame.epoch:
                record = candidate
                break
        if record is None:
            # The tombstone itself has expired, so the frame cannot be
            # verified at all.  Refuse it instead of guessing.
            raise ValueError("retired epoch outside replay window")
        if self.auto_compact and frame.sequence < record.next_sequence - self.replay_window:
            raise ValueError("frame outside replay window")
        if frame.flags in (OPEN, CANCEL):
            # A control frame from a retired epoch can never act on the
            # current generation; a retained one is a harmless duplicate.
            return
        if frame.sequence >= record.next_sequence:
            # Never processed in that epoch: it cannot complete a message
            # and it has no identity to conflict with.  Ignore it.
            return
        if record.seen.get(frame.sequence) != frame_digest(frame):
            raise ValueError("conflicting replay")
        # Exact duplicate of an already processed retired frame: ignore.

    def _accept(self, frame: FrameV2):
        channel = self._channels.get(frame.channel)
        if frame.flags == OPEN:
            if frame.sequence != 0 or (channel is not None and frame.epoch <= channel.epoch):
                raise ValueError("reopen must advance epoch")
            if channel is not None:
                self._retire(frame.channel, channel)
            self._channels[frame.channel] = Channel(frame.epoch)
            return
        if channel is None or frame.epoch > channel.epoch:
            raise ValueError("channel epoch not open")
        if frame.epoch < channel.epoch:
            self._accept_retired(frame)
            return
        if channel.closed:
            raise ValueError("channel closed")
        if frame.flags == CANCEL:
            if frame.sequence != channel.next_sequence:
                raise ValueError("cancel sequence gap")
            channel.partial.clear()
            channel.unfinished = False
            channel.closed = True
            self.delivery.cancel_epoch(frame.channel, frame.epoch)
            return
        digest = frame_digest(frame)
        if frame.sequence < channel.next_sequence:
            if self.auto_compact and frame.sequence < channel.next_sequence - self.replay_window:
                # Outside the retained window the digest cannot be checked;
                # rejecting is the only way to keep stale identities stale.
                raise ValueError("frame outside replay window")
            if channel.seen.get(frame.sequence) != digest:
                raise ValueError("conflicting replay")
            return
        if frame.sequence != channel.next_sequence:
            raise ValueError("frame sequence gap")
        if len(channel.partial) + len(frame.payload) > self.max_message:
            raise ValueError("message too large")
        channel.partial.extend(frame.payload)
        channel.unfinished = True
        channel.seen[frame.sequence] = digest
        channel.next_sequence += 1
        self._prune_seen(channel)
        if frame.flags == END:
            self.delivery.publish(DeliveredMessage(frame.channel, frame.epoch,
                                                   channel.next_message, bytes(channel.partial)))
            channel.next_message += 1
            channel.partial.clear()
            channel.unfinished = False

    def feed(self, chunk: bytes):
        self._buffer.extend(chunk)
        while True:
            frame = decode_one(self._buffer)
            if frame is None:
                break
            self._accept(frame)
        return self.delivery.pending()

    def finish(self):
        if self._buffer or any(channel.unfinished for channel in self._channels.values()):
            raise ValueError("incomplete v2 stream")

    # -- compaction ------------------------------------------------------

    def compact(self):
        """Drop history that is outside the configured replay windows."""
        if not self.auto_compact:
            return
        self.delivery.compact(self.replay_window)
        for channel in self._channels.values():
            self._prune_seen(channel)
        for number, history in self._retired.items():
            if len(history) > self.epoch_window:
                del history[:len(history) - self.epoch_window]
        for number in tuple(self._retired):
            if not self._retired[number]:
                del self._retired[number]

    # -- persistence -----------------------------------------------------

    def export_state(self) -> str:
        self.compact()
        state = {"version": 2, "max_message": self.max_message,
                 "auto_compact": self.auto_compact,
                 "replay_window": self.replay_window,
                 "epoch_window": self.epoch_window,
                 "buffer_hex": self._buffer.hex(),
                 "channels": {str(number): {
                     "epoch": channel.epoch, "next_sequence": channel.next_sequence,
                     "next_message": channel.next_message, "closed": channel.closed,
                     "partial_hex": channel.partial.hex(), "unfinished": channel.unfinished,
                     "seen": channel.seen}
                     for number, channel in self._channels.items()},
                 "retired": {str(number): [
                     {"epoch": record.epoch, "next_sequence": record.next_sequence,
                      "seen": record.seen}
                     for record in history]
                     for number, history in self._retired.items()},
                 "delivery": self.delivery.export_state()}
        return json.dumps(state, sort_keys=True, separators=(",", ":"))

    @classmethod
    def restore(cls, body: str):
        state = json.loads(body)
        version = state.get("version")
        if version not in (1, 2) or not isinstance(state.get("max_message"), int) \
                or state["max_message"] < 1:
            raise ValueError("unsupported or invalid session state")
        replay_window = state.get("replay_window", DEFAULT_REPLAY_WINDOW)
        epoch_window = state.get("epoch_window", DEFAULT_EPOCH_WINDOW)
        compact = state.get("auto_compact", state.get("compact", True))
        session = cls(state["max_message"], replay_window, epoch_window, compact)
        session._buffer = bytearray.fromhex(state["buffer_hex"])
        for number, raw in state["channels"].items():
            partial = bytearray.fromhex(raw["partial_hex"])
            if len(partial) > session.max_message or (not raw["unfinished"] and partial):
                raise ValueError("invalid partial channel state")
            next_sequence = raw["next_sequence"]
            seen = {int(k): v for k, v in raw["seen"].items()}
            if not isinstance(next_sequence, int) or next_sequence < 0 or next_sequence > 65536:
                raise ValueError("invalid channel sequence watermark")
            if any(sequence < 0 or sequence >= next_sequence for sequence in seen):
                raise ValueError("invalid frame history")
            if len(seen) > next_sequence:
                raise ValueError("invalid frame history")
            session._channels[int(number)] = Channel(
                raw["epoch"], next_sequence, raw["next_message"], raw["closed"],
                partial, raw["unfinished"], seen)
        for number, history in state.get("retired", {}).items():
            parsed = []
            for record in history:
                epochs = {candidate.epoch for candidate in parsed}
                if record["epoch"] in epochs:
                    raise ValueError("duplicate retired epoch")
                if record["next_sequence"] < 0 or record["next_sequence"] > 65536:
                    raise ValueError("invalid retired epoch")
                parsed.append(RetiredEpoch(
                    record["epoch"], record["next_sequence"],
                    {int(k): v for k, v in record["seen"].items()}))
            if compact and len(parsed) > session.epoch_window:
                raise ValueError("retired epoch history exceeds window")
            session._retired[int(number)] = parsed
        session.delivery = Delivery.restore(state["delivery"])
        return session
