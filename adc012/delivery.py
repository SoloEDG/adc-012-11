"""Message ownership between parser completion and consumer acknowledgement.

Acknowledgement history is compressed into a per-channel frontier plus a
bounded window of the most recent acknowledged identities.  The frontier is
monotonic and survives export/restore, so an identity at or below it can
never be published again as a fresh message.
"""
from dataclasses import dataclass

DEFAULT_REPLAY_WINDOW = 64


@dataclass(frozen=True)
class DeliveredMessage:
    channel: int
    epoch: int
    index: int
    payload: bytes

    @property
    def identity(self):
        return self.channel, self.epoch, self.index


class Delivery:
    def __init__(self, replay_window: int = DEFAULT_REPLAY_WINDOW, compact: bool = True):
        self.replay_window = replay_window
        self.auto_compact = compact
        self._pending = {}
        self._acknowledged: set[tuple[int, int, int]] = set()
        # Highest (epoch, index) ever published per channel.
        self._high_water: dict[int, tuple[int, int]] = {}

    def _advance(self, message: DeliveredMessage):
        frontier = self._high_water.get(message.channel)
        if frontier is None or (message.epoch, message.index) > frontier:
            self._high_water[message.channel] = (message.epoch, message.index)

    def _is_replayed(self, message: DeliveredMessage) -> bool:
        frontier = self._high_water.get(message.channel)
        return frontier is not None and (message.epoch, message.index) <= frontier

    def publish(self, message: DeliveredMessage):
        if message.identity in self._pending or message.identity in self._acknowledged:
            raise ValueError("duplicate message identity")
        if self._is_replayed(message):
            raise ValueError("message identity was already delivered")
        self._pending[message.identity] = message
        self._advance(message)

    def pending(self):
        return tuple(self._pending.values())

    def acknowledge(self, identity):
        if identity in self._acknowledged:
            return False
        if identity not in self._pending:
            # Either an identity ahead of anything published, or one that
            # has fallen out of the retained acknowledgement window.  Only
            # the former is an error; the latter is a stale duplicate ack.
            frontier = self._high_water.get(identity[0])
            if frontier is not None and tuple(identity[1:]) <= frontier:
                return False
            raise ValueError("message not pending")
        del self._pending[identity]
        self._acknowledged.add(identity)
        self._advance_acknowledged(identity[0])
        return True

    def _advance_acknowledged(self, channel: int):
        if not self.auto_compact:
            return
        history = [item for item in self._acknowledged if item[0] == channel]
        if len(history) > self.replay_window:
            history.sort()
            for identity in history[:len(history) - self.replay_window]:
                self._acknowledged.discard(identity)

    def compact(self, replay_window: int | None = None):
        if not self.auto_compact:
            return
        window = self.replay_window if replay_window is None else replay_window
        for channel in {identity[0] for identity in self._acknowledged}:
            history = sorted(identity for identity in self._acknowledged
                             if identity[0] == channel)
            for identity in history[:len(history) - window]:
                self._acknowledged.discard(identity)

    def cancel_epoch(self, channel: int, epoch: int):
        for identity in tuple(self._pending):
            if identity[:2] == (channel, epoch):
                del self._pending[identity]

    def export_state(self):
        return {
            "version": 2,
            "replay_window": self.replay_window,
            "auto_compact": self.auto_compact,
            "high_water": {str(channel): list(frontier)
                           for channel, frontier in self._high_water.items()},
            "pending": [
                {"channel": message.channel, "epoch": message.epoch,
                 "index": message.index, "payload_hex": message.payload.hex()}
                for message in self._pending.values()],
            "acknowledged": [list(identity) for identity in sorted(self._acknowledged)],
        }

    @classmethod
    def restore(cls, state):
        version = state.get("version", 1)
        if version not in (1, 2):
            raise ValueError("unsupported delivery state")
        window = state.get("replay_window", DEFAULT_REPLAY_WINDOW)
        compact = state.get("auto_compact", state.get("compact", True))
        if not isinstance(window, int) or window < 0:
            raise ValueError("invalid delivery replay window")
        delivery = cls(window, compact)
        saved_frontiers = state.get("high_water", {})
        # Saved frontiers may already sit above everything in this state
        # (history was compacted away), so seed them before validation.
        for channel, frontier in saved_frontiers.items():
            if len(frontier) != 2 or not all(isinstance(part, int) for part in frontier):
                raise ValueError("invalid delivery frontier")
            delivery._high_water[int(channel)] = tuple(frontier)
        for raw in state["pending"]:
            message = DeliveredMessage(raw["channel"], raw["epoch"],
                                       raw["index"], bytes.fromhex(raw["payload_hex"]))
            if message.identity in delivery._pending or message.identity in delivery._acknowledged:
                raise ValueError("duplicate delivery identity in saved state")
            frontier = delivery._high_water.get(message.channel)
            if frontier is None:
                delivery._advance(message)
            elif (message.epoch, message.index) > frontier:
                if version == 2:
                    raise ValueError("pending message ahead of delivery frontier")
                delivery._advance(message)
            delivery._pending[message.identity] = message
        for raw in state["acknowledged"]:
            identity = tuple(raw)
            if len(identity) != 3 or not all(isinstance(part, int) for part in identity):
                raise ValueError("invalid acknowledged identity")
            if identity in delivery._pending or identity in delivery._acknowledged:
                raise ValueError("duplicate delivery identity in saved state")
            frontier = delivery._high_water.get(identity[0])
            if frontier is None:
                delivery._advance(_frontier_message(identity))
            elif tuple(identity[1:]) > frontier:
                if version == 1:
                    # Older state carried no separate frontier; derive it
                    # from the identities it did retain.
                    delivery._advance(_frontier_message(identity))
            delivery._acknowledged.add(identity)
        if version != 2 and compact:
            delivery.compact()
        # A frontier may legitimately exceed every retained pending or
        # acknowledged identity: the older ones were compacted away with
        # those guarantees.
        return delivery


def _frontier_message(identity):
    return DeliveredMessage(identity[0], identity[1], identity[2], b"")
