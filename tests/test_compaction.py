"""Replay windows, epoch tombstones and compaction guarantees."""
import json
import unittest

from adc012.consumer import ReceiptSink, drain
from adc012.delivery import DeliveredMessage, Delivery
from adc012.protocol_v2 import CANCEL, END, OPEN, FrameV2, encode
from adc012.session import Session


def frames(*items):
    return b"".join(encode(item) for item in items)


def _history_stream(epochs=3, messages=60, channels=4):
    items = []
    for epoch in range(1, epochs + 1):
        items.extend(FrameV2(channel, epoch, 0, OPEN) for channel in range(1, channels + 1))
        for index in range(messages):
            for channel in range(1, channels + 1):
                items.append(FrameV2(channel, epoch, index, END,
                                     b"payload-%d-%d" % (epoch, index)))
    return frames(*items)


def _feed_all(session, data):
    for offset in range(0, len(data), 29):
        session.feed(data[offset:offset + 29])


def _replay(data, session):
    _feed_all(session, data)
    sink = ReceiptSink()
    drain(session, sink)
    return tuple(sink.receipts)


class FrameWindowTests(unittest.TestCase):
    def test_frames_outside_window_are_rejected_not_absorbed(self):
        session = Session(replay_window=4)
        session.feed(encode(FrameV2(1, 1, 0, OPEN)))
        stream = frames(*(FrameV2(1, 1, index, 0, bytes((index,)))
                          for index in range(10)))
        session.feed(stream)
        self.assertEqual(session._channels[1].next_sequence, 10)
        # Inside the window an exact duplicate is still a duplicate.
        session.feed(encode(FrameV2(1, 1, 9, 0, bytes((9,))))
                     )
        # Inside the window a conflicting payload is refused.
        with self.assertRaises(ValueError):
            session.feed(encode(FrameV2(1, 1, 9, 0, b"changed")))
        # Outside the window even an exact duplicate is refused, because the
        # deadline makes its identity impossible to verify.
        with self.assertRaises(ValueError):
            session.feed(encode(FrameV2(1, 1, 0, 0, b"\x00")))
        self.assertEqual(bytes(session._channels[1].partial), bytes(range(10)))
        self.assertEqual(len(session._channels[1].seen), 4)

    def test_zero_window_refuses_all_frame_duplicates(self):
        session = Session(replay_window=0)
        session.feed(frames(FrameV2(1, 1, 0, OPEN), FrameV2(2, 1, 0, OPEN),
                            FrameV2(1, 1, 0, 0, b"x"), FrameV2(2, 1, 0, END, b"y")))
        with self.assertRaises(ValueError):
            session.feed(encode(FrameV2(1, 1, 0, 0, b"x")))
        self.assertEqual(tuple(item.payload for item in session.delivery.pending()), (b"y",))

    def test_sequence_boundary_does_not_wrap(self):
        session = Session(replay_window=8)
        session.feed(frames(FrameV2(1, 1, 0, OPEN),
                            FrameV2(2, 1, 0, OPEN),
                            FrameV2(2, 1, 0, END, b"other")))
        session.feed(frames(*(FrameV2(1, 1, index, 0, b"") for index in range(65536)))
                     )
        self.assertEqual(session._channels[1].next_sequence, 65536)
        with self.assertRaises(ValueError):
            session.feed(encode(FrameV2(1, 1, 0, 0, b"")))
        # The channel can only continue in a new generation, starting at 0.
        session.feed(frames(FrameV2(1, 2, 0, OPEN), FrameV2(1, 2, 0, END, b"tail")))
        self.assertEqual(tuple(item.payload for item in session.delivery.pending()),
                         (b"other", b"tail"))
        # An exhausted old-generation frame still cannot become a new message.
        with self.assertRaises(ValueError):
            session.feed(encode(FrameV2(1, 1, 65535, END, b"recycled")))
        session.finish()


class EpochWindowTests(unittest.TestCase):
    def test_conflicting_retired_epoch_frame_survives_restart(self):
        session = Session()
        session.feed(frames(FrameV2(1, 1, 0, OPEN), FrameV2(1, 1, 0, 0, b"old")))
        session.feed(frames(FrameV2(1, 2, 0, OPEN)))
        # Exact duplicate is benign; the identity was already seen.
        session.feed(encode(FrameV2(1, 1, 0, 0, b"old")))
        with self.assertRaises(ValueError):
            session.feed(encode(FrameV2(1, 1, 0, 0, b"changed")))
        restored = Session.restore(session.export_state())
        with self.assertRaises(ValueError):
            restored.feed(encode(FrameV2(1, 1, 0, 0, b"changed")))
        restored.feed(encode(FrameV2(1, 1, 0, 0, b"old")))
        self.assertEqual(restored._retired[1][0].epoch, 1)

    def test_retired_epoch_outside_window_is_rejected_uniformly(self):
        session = Session(epoch_window=1)
        for epoch in range(1, 5):
            session.feed(frames(FrameV2(1, epoch, 0, OPEN),
                                FrameV2(1, epoch, 0, END, b"m")))
            session.delivery.acknowledge((1, epoch, 0))
        self.assertEqual([record.epoch for record in session._retired[1]], [3])
        for epoch in (1, 2):
            with self.assertRaises(ValueError):
                session.feed(encode(FrameV2(1, epoch, 0, 0, b"m")))
        restored = Session.restore(session.export_state())
        with self.assertRaises(ValueError):
            restored.feed(encode(FrameV2(1, 2, 0, 0, b"m")))

    def test_multiple_cancel_reopen_cycles_never_reissue_old_messages(self):
        session = Session(replay_window=8, epoch_window=2)
        session.feed(frames(FrameV2(1, 1, 0, OPEN), FrameV2(2, 1, 0, OPEN),
                            FrameV2(2, 1, 0, 0, b"keep")))
        published = []
        epoch = 1
        for _ in range(10):
            session.feed(frames(FrameV2(1, epoch, 0, END, b"m")))
            identity = (1, epoch, 0)
            self.assertTrue(session.delivery.acknowledge(identity))
            published.append(identity)
            session.feed(frames(FrameV2(1, epoch, 1, CANCEL)))
            self.assertEqual(session._channels[1].partial, bytearray())
            with self.assertRaises(ValueError):
                session.feed(encode(FrameV2(1, epoch, 1, END, b"after-cancel")))
            session.feed(frames(FrameV2(1, epoch + 1, 0, OPEN)))
            # Old generation is dead even inside the retained window.
            with self.assertRaises(ValueError):
                session.feed(encode(FrameV2(1, epoch, 0, 0, b"recycled")))
            epoch += 1
        sample = Session.restore(session.export_state())
        for identity in published[-3:]:
            with self.assertRaises(ValueError):
                sample.delivery.publish(DeliveredMessage(*identity, b"again"))
        self.assertEqual(sample._channels[1].epoch, 11)
        self.assertEqual(bytes(sample._channels[2].partial), b"keep")
        self.assertTrue(sample._channels[2].unfinished)


class CompactionTests(unittest.TestCase):
    def test_acknowledgement_history_is_bounded_but_keeps_frontier(self):
        delivery = Delivery(replay_window=4)
        for index in range(50):
            delivery.publish(DeliveredMessage(1, 1, index, b"m"))
            delivery.acknowledge((1, 1, index))
        delivery.compact()
        self.assertLessEqual(len(delivery._acknowledged), 4)
        self.assertEqual(delivery._high_water[1], (1, 49))
        for index in range(50):
            with self.assertRaises(ValueError):
                delivery.publish(DeliveredMessage(1, 1, index, b"m"))
        self.assertFalse(delivery.acknowledge((1, 1, 0)))
        with self.assertRaises(ValueError):
            delivery.acknowledge((1, 1, 60))

    def test_replayed_ack_is_not_an_error_but_future_is(self):
        delivery = Delivery(replay_window=0)
        delivery.publish(DeliveredMessage(1, 1, 0, b"m"))
        self.assertTrue(delivery.acknowledge((1, 1, 0)))
        self.assertEqual(delivery._acknowledged, set())
        self.assertFalse(delivery.acknowledge((1, 1, 0)))
        with self.assertRaises(ValueError):
            delivery.acknowledge((1, 1, 5))
        with self.assertRaises(ValueError):
            delivery.acknowledge((1, 2, 0))

    def test_partial_and_pending_survive_repeated_compaction_and_restore(self):
        session = Session(replay_window=4, epoch_window=1)
        session.feed(frames(FrameV2(1, 1, 0, OPEN), FrameV2(2, 1, 0, OPEN),
                            FrameV2(1, 1, 0, 0, b"half-"),
                            FrameV2(2, 1, 0, END, b"ready")))
        for _ in range(6):
            session.compact()
            blob = session.export_state()
            restored = Session.restore(blob)
            self.assertEqual(bytes(restored._channels[1].partial), b"half-")
            self.assertEqual(tuple(item.payload for item in restored.delivery.pending()),
                             (b"ready",))
            session = restored
        session.feed(frames(FrameV2(1, 1, 1, END, b"done")))
        self.assertEqual(tuple(item.payload for item in session.delivery.pending()),
                         (b"ready", b"half-done"))
        session.finish()

    def test_snapshot_is_smaller_than_full_history_reference(self):
        stream = _history_stream()
        compact_receipts = _replay(stream, Session(replay_window=8, epoch_window=2))
        full_receipts = _replay(stream, Session(compact=False))
        self.assertEqual(compact_receipts, full_receipts)
        compact_session = Session(replay_window=8, epoch_window=2)
        _feed_all(compact_session, stream)
        full_session = Session(compact=False)
        _feed_all(full_session, stream)
        self.assertLess(len(compact_session.export_state()),
                        len(full_session.export_state()))

    def test_restore_rejects_inconsistent_saved_state(self):
        session = Session()
        session.feed(frames(FrameV2(1, 1, 0, OPEN), FrameV2(1, 1, 0, END, b"m")))
        for mutate in (
            lambda blob: blob["delivery"]["high_water"].update({"1": [1, -1]}),
            lambda blob: blob["retired"].update({"1": [
                {"epoch": 3, "next_sequence": 0, "seen": {}},
                {"epoch": 3, "next_sequence": 0, "seen": {}}]}),
            lambda blob: blob["channels"]["1"]["seen"].update({"99": "x"}),
        ):
            blob = json.loads(session.export_state())
            mutate(blob)
            with self.assertRaises(ValueError):
                Session.restore(json.dumps(blob))


if __name__ == "__main__":
    unittest.main()
