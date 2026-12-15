# SPDX-FileCopyrightText: Contributors to powerplantmatching <https://github.com/pypsa/powerplantmatching>
#
# SPDX-License-Identifier: MIT

import numpy as np
import pandas as pd

from powerplantmatching.matching import cross_matches


def links(a, b, pairs):
    return pd.DataFrame(pairs, columns=[a, b, "scores"])


def test_cross_matches_keeps_all_consistent_links():
    # A plant linked consistently across four sources must end up in one row,
    # even when no single pairwise link covers all of them.
    pairs = [
        links("BEYONDCOAL", "GEM", [(50, 278, 0.999)]),
        links("BEYONDCOAL", "MASTR", [(50, 3356, 0.99)]),
        links("GEM", "MASTR", [(278, 3356, 0.999)]),
        links("GEM", "OPSD", [(278, 183, 0.999)]),
        links("ENTSOE", "OPSD", [(14, 183, 0.98)]),
    ]
    res = cross_matches(pairs, labels=["BEYONDCOAL", "ENTSOE", "GEM", "MASTR", "OPSD"])
    assert res.to_dict("records") == [
        {"BEYONDCOAL": 50, "ENTSOE": 14, "GEM": 278, "MASTR": 3356, "OPSD": 183}
    ]


def test_cross_matches_resolves_conflicts_by_score():
    # GEM:2 is linked to the cluster of GEM:1 through MASTR, but with a lower
    # score; it must stay separate and keep its own direct link.
    pairs = [
        links("GEM", "MASTR", [(1, 10, 0.999), (2, 11, 0.99)]),
        links("MASTR", "OPSD", [(10, 20, 0.999), (11, 20, 0.97)]),
    ]
    res = cross_matches(pairs, labels=["GEM", "MASTR", "OPSD"])
    expected = pd.DataFrame({"GEM": [1, 2], "MASTR": [10, 11], "OPSD": [20, np.nan]})
    pd.testing.assert_frame_equal(res, expected, check_dtype=False)
