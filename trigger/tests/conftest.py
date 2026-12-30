"""D3: shared test helpers. The modules live one level up (trigger/), so put that on the path."""
import json
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))


class FakeMsg:
    """Just enough of a confluent_kafka.Message for apply_batch(): no broker needed."""

    def __init__(self, partition, offset, value, err=None):
        self._p, self._o, self._v, self._e = partition, offset, value, err

    def error(self): return self._e
    def partition(self): return self._p
    def offset(self): return self._o
    def value(self): return self._v


def event(eid, muons=None, v=1):
    """A raw event as ingest stores it. Default: a Z-like pair (opposite charges, back to back)."""
    if muons is None:
        muons = [dict(pt=45.6, eta=0.0, phi=0.0, charge=1), dict(pt=45.6, eta=0.0, phi=3.14159, charge=-1)]
    return json.dumps(dict(v=v, dataset="Run2012BC", event_id=eid, sent_at_ns=1, muons=muons)).encode()
