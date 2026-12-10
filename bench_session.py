import json
import statistics
import time
import tracemalloc

from adc012.protocol_v2 import END, OPEN, FrameV2, encode
from adc012.session import Session

REPLAY_WINDOW = 16
EPOCH_WINDOW = 1


def fixture():
    frames = []
    for epoch in range(1, 101):
        frames.append(FrameV2(1, epoch, 0, OPEN))
        frames.append(FrameV2(2, epoch, 0, OPEN))
        for index in range(4):
            frames.append(FrameV2(1, epoch, index, END, f"one-{epoch}-{index}".encode()))
            frames.append(FrameV2(2, epoch, index, END, f"two-{epoch}-{index}".encode()))
    return b"".join(encode(frame) for frame in frames)


def run(data, checkpoint, **options):
    session = Session(**options) if options else Session()
    snapshot_bytes = 0
    if checkpoint:
        midpoint = len(data) // 2
        for offset in range(0, midpoint, 31):
            session.feed(data[offset:min(offset + 31, midpoint)])
        saved = session.export_state()
        snapshot_bytes = len(saved.encode())
        started = time.perf_counter()
        session = Session.restore(saved)
        restore_ms = (time.perf_counter() - started) * 1000
        remainder = data[midpoint:]
    else:
        restore_ms = 0.0
        remainder = data
    for offset in range(0, len(remainder), 31):
        session.feed(remainder[offset:offset + 31])
    session.finish()
    return (tuple(item.payload for item in session.delivery.pending()),
            snapshot_bytes, restore_ms)


def measure(name, checkpoint, **options):
    data = fixture()
    expected, _, _ = run(data, False, **options)
    timings = []
    snapshot_bytes = 0
    restore_ms = []
    tracemalloc.start()
    for _ in range(7):
        start = time.perf_counter()
        output, snapshot_bytes, one_restore = run(data, checkpoint, **options)
        timings.append((time.perf_counter() - start) * 1000)
        restore_ms.append(one_restore)
        assert output == expected
    peak = tracemalloc.get_traced_memory()[1]
    tracemalloc.stop()
    return {"median_ms": statistics.median(timings[1:]),
            "restore_ms": statistics.median(restore_ms[1:]),
            "peak_traced_bytes": peak, "snapshot_bytes": snapshot_bytes,
            "runs_ms": timings, "restore_ms_runs": restore_ms}


def main():
    compact = dict(replay_window=REPLAY_WINDOW, epoch_window=EPOCH_WINDOW)
    reference = dict(compact=False)
    data = fixture()
    results = {
        "continuous": measure("continuous", False),
        "restored_compacted": measure("restored_compacted", True, **compact),
        "restored_full_history": measure("restored_full_history", True, **reference),
    }
    compact_done, compact_snapshot, compact_restore = run(data, True, **compact)
    full_done, full_snapshot, full_restore = run(data, True, **reference)
    assert compact_done == full_done
    comparison = {
        "snapshot_ratio": compact_snapshot / full_snapshot,
        "restore_ratio": compact_restore / full_restore if full_restore else 0.0,
        "compaction_is_smaller": compact_snapshot < full_snapshot,
        "restore_not_slower_than_full_import": compact_restore <= full_restore,
    }
    print(json.dumps({"input_bytes": len(data),
                      "messages": len(compact_done),
                      "replay_window": REPLAY_WINDOW, "epoch_window": EPOCH_WINDOW,
                      "results": results, "comparison": comparison}, indent=2))


if __name__ == "__main__":
    main()
