# SPDX-FileCopyrightText: Contributors to powerplantmatching <https://github.com/pypsa/powerplantmatching>
#
# SPDX-License-Identifier: MIT

import numpy as np
import pandas as pd

from powerplantmatching.core import get_config
from powerplantmatching.matching import reduce_matched_dataframe


def test_reduce_matched_dataframe_retired_active_mix():
    """Vintage fields come from the active entry, not the retired one.

    ENTSOE (reliability 5) reports the retired unit, BEYONDCOAL
    (reliability 4) the active one. Without the fix, DateIn/DateOut
    would be 1976/2021 and Efficiency 0.38.
    """
    config = get_config()
    cols = config["target_columns"]
    base = dict(
        Name="Musterstadt",
        Fueltype="Hard Coal",
        Technology="Steam Turbine",
        Set="PP",
        Country="Germany",
        lat=51.0,
        lon=10.0,
    )

    def source(**kwargs):
        row = {col: np.nan for col in cols}
        row.update(base, **kwargs)
        return pd.DataFrame([row])

    df = (
        pd.concat(
            [
                source(Capacity=855.0, Efficiency=0.38, DateIn=1976, DateOut=2021),
                source(Capacity=726.0, Efficiency=0.46, DateIn=2015),
            ],
            axis=1,
            keys=["ENTSOE", "BEYONDCOAL"],
        )
        .reorder_levels([1, 0], axis=1)
        .reindex(columns=cols, level=0)
    )
    res = reduce_matched_dataframe(df, config=config)
    assert len(res) == 1
    assert res.DateIn.iloc[0] == 2015
    assert pd.isna(res.DateOut.iloc[0])
    assert res.Efficiency.iloc[0] == 0.46
