# SPDX-FileCopyrightText: Contributors to powerplantmatching <https://github.com/pypsa/powerplantmatching>
#
# SPDX-License-Identifier: MIT

import numpy as np
import pandas as pd
import pytest

from powerplantmatching.cleaning import (
    aggregate_units,
    clean_name,
    gather_and_replace,
    gather_specifications,
)
from powerplantmatching.core import get_config

TEST_DATA = {
    "Name": [
        "Powerplant",
        "an hydro powerplant",
        " another    powerplant with whitespaces",
        " Power II coalition",
        " Kraftwerk Besonders besonders '2' CHP",
    ],
    "Fueltype": [
        "",
        "Run of-River",
        "OCGT",
        "Nuclear Power",
        "",
    ],
    "Technology": [
        "Natural Gas",
        "Run of-River",
        "",
        " Nuclear",
        "",
    ],
    "Set": [
        np.nan,
        "",
        "",
        "Powerplant",
        "",
    ],
}


@pytest.fixture
def data():
    data = pd.DataFrame(TEST_DATA)
    return data


def test_gather_and_replace(data):
    mapping = {
        "Nuclear": ["nuclear"],
        "Natural Gas": ["natural gas", "ocgt"],
        "Hydro": "",
    }
    res = gather_and_replace(data, mapping)
    assert res[0] == "Natural Gas"
    assert res[1] == "Hydro"
    assert res[2] == "Natural Gas"
    assert res[3] == "Nuclear"

    # test overwrite
    mapping = {"Nuclear": "", "Coal": "(?i)Coalition"}
    res = gather_and_replace(data, mapping)
    assert res[3] == "Coal"


def test_gather_specifications(data):
    res = gather_specifications(data)
    assert res.Fueltype[0] == "Natural Gas"
    assert res.Fueltype[1] == "Hydro"
    assert res.Fueltype[2] == "Natural Gas"
    assert res.Fueltype[3] == "Nuclear"
    assert res.Technology[0] == "CCGT"
    assert res.Technology[2] == "OCGT"
    assert np.isnan(res.Technology[4])
    assert res.Set[4] == "CHP"


def test_clean_name(data):
    res = clean_name(data)
    assert res.Name[0] == "Powerplant"
    assert res.Name[1] == "An Powerplant"
    assert res.Name[2] == "Another Powerplant With Whitespaces"
    assert res.Name[3] == "Coalition"
    assert res.Name[4] == "Besonders Chp"


@pytest.mark.parametrize(
    "fueltype, with_blocks, n_plants",
    [
        ("Hard Coal", ["Nuclear"], 1),
        ("Nuclear", ["Nuclear"], 2),
        ("Nuclear", [], 1),
    ],
)
def test_aggregate_units(fueltype, with_blocks, n_plants):
    config = get_config()
    config["clean_name"]["fueltypes_with_blocks"] = with_blocks
    df = pd.DataFrame(
        {
            "Name": "Kraftwerk Musterstadt",
            "Fueltype": [fueltype, fueltype],
            "Country": "Germany",
            "Capacity": 400.0,
            "lat": 51.0,
            "lon": 10.0,
        }
    ).reindex(columns=config["target_columns"])
    res = aggregate_units(df, dataset_name="GCPT", config=config)
    assert len(res) == n_plants


def _link_all_as_duplicates(df, threads=1):
    """Stand-in for duke(): declare all rows duplicates of each other."""
    idx = list(df.index)
    return pd.DataFrame({"one": idx[:-1] + idx[1:], "two": idx[1:] + idx[:-1]})


@pytest.mark.parametrize(
    "units, expected",
    [
        # Datteln-like: vintage/efficiency from the active unit only,
        # capacity sum unchanged
        (
            [
                dict(
                    Capacity=300.0,
                    Efficiency=0.34,
                    DateIn=1964,
                    DateRetrofit=1969,
                    DateOut=2014,
                ),
                dict(Capacity=1052.0, Efficiency=0.45, DateIn=2020),
            ],
            dict(
                Capacity=1352.0,
                Efficiency=0.45,
                DateIn=2020,
                DateRetrofit=np.nan,
                DateOut=np.nan,
            ),
        ),
        # Wilhelmshaven-like: past DateOut of the retired unit must not
        # make the active plant look retired
        (
            [
                dict(Capacity=855.0, Efficiency=0.38, DateIn=1976, DateOut=2021),
                dict(Capacity=726.0, Efficiency=0.46, DateIn=2015),
            ],
            dict(
                Capacity=1581.0,
                Efficiency=0.46,
                DateIn=2015,
                DateRetrofit=np.nan,
                DateOut=np.nan,
            ),
        ),
        # entirely retired cluster: unchanged aggregation
        (
            [
                dict(
                    Capacity=300.0,
                    Efficiency=0.34,
                    DateIn=1964,
                    DateRetrofit=1969,
                    DateOut=2014,
                ),
                dict(Capacity=200.0, Efficiency=0.36, DateIn=1970, DateOut=2020),
            ],
            dict(
                Capacity=500.0,
                Efficiency=0.348,
                DateIn=1964,
                DateRetrofit=1969,
                DateOut=2020,
            ),
        ),
        # entirely active cluster: unchanged aggregation
        (
            [
                dict(Capacity=300.0, Efficiency=0.40, DateIn=1990, DateOut=2040),
                dict(Capacity=200.0, Efficiency=0.50, DateIn=2010),
            ],
            dict(
                Capacity=500.0,
                Efficiency=0.44,
                DateIn=1990,
                DateRetrofit=np.nan,
                DateOut=2040,
            ),
        ),
    ],
)
def test_aggregate_units_retired_active_mix(monkeypatch, units, expected):
    monkeypatch.setattr("powerplantmatching.cleaning.duke", _link_all_as_duplicates)
    config = get_config()
    base = dict(
        Name="Kraftwerk Musterstadt",
        Fueltype="Hard Coal",
        Technology="Steam Turbine",
        Set="PP",
        Country="Germany",
        lat=51.0,
        lon=10.0,
    )
    df = pd.DataFrame([{**base, **unit} for unit in units]).reindex(
        columns=config["target_columns"]
    )
    res = aggregate_units(df, dataset_name="GCPT", config=config)
    assert len(res) == 1
    for col, value in expected.items():
        if pd.isna(value):
            assert pd.isna(res[col].iloc[0]), col
        else:
            assert res[col].iloc[0] == pytest.approx(value), col
