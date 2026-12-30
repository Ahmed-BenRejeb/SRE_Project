"""D3: the API's input handling and cache keys."""
import pytest

from api import cut_key, parse_cut


def test_cuts_are_rounded_so_the_cache_does_not_explode():
    assert parse_cut({"min_pt": ["20.00001"]}) == (20.0, None)
    assert cut_key(*parse_cut({"min_pt": ["20.04"]})) == cut_key(*parse_cut({"min_pt": ["20"]})) == "pt20"


def test_eta_cut_is_part_of_the_key():
    assert cut_key(*parse_cut({"min_pt": ["20"], "max_eta": ["2.4"]})) == "pt20_eta2.4"
    assert cut_key(*parse_cut({})) == "pt0"


@pytest.mark.parametrize("q", [{"min_pt": ["abc"]}, {"min_pt": ["-1"]}, {"min_pt": ["999"]}, {"max_eta": ["0"]}])
def test_bad_cuts_are_rejected(q):
    with pytest.raises(ValueError):
        parse_cut(q)
