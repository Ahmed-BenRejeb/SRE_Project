"""D3: the ledger's reconcile on faults whose size we know, like the self-test in T00.5,
but in milliseconds and with a chunk size small enough to cross chunk boundaries."""
import numpy as np

from ledger import reconcile


def test_known_faults_give_exact_numbers():
    n = 1000
    copies = np.ones(n, dtype=np.uint8)
    copies[::100] = 0          # 10 never reached Kafka
    copies[1::200] = 2         # 5 stored twice
    seen = copies > 0
    seen[555] = False          # 1 in Kafka but not counted
    r = reconcile(copies, seen, start=0, chunk=64)   # 64: many chunks, so the chunking is tested too
    assert r["lost_before_kafka"] == 10
    assert r["duplicated_ids_in_kafka"] == 5 and r["extra_copies_in_kafka"] == 5
    assert r["in_kafka_not_counted"] == 1 and r["lost_end_to_end"] == 11
    assert r["sample_lost_before_kafka"][:3] == [0, 100, 200]


def test_sample_ids_are_absolute_event_ids():
    copies = np.ones(10, dtype=np.uint8); copies[3] = 0
    r = reconcile(copies, copies > 0, start=1_000_000, chunk=4)
    assert r["sample_lost_before_kafka"] == [1_000_003]
