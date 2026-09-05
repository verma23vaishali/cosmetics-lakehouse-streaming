import pandas as pd

from src.ml.anomaly_detection import _iqr_flags


def test_iqr_flags_no_outliers_in_uniform_data():
    df = pd.DataFrame({"x": [10.0, 11.0, 12.0, 10.5, 11.5, 12.5, 10.2, 11.8]})
    flags = _iqr_flags(df, ["x"])
    assert not flags.any()


def test_iqr_flags_extreme_outlier():
    df = pd.DataFrame({"x": [10.0, 11.0, 12.0, 10.5, 11.5, 12.5, 10.2, 5000.0]})
    flags = _iqr_flags(df, ["x"])
    assert flags.iloc[-1] == True  # noqa: E712
    assert flags.iloc[:-1].sum() == 0


def test_iqr_flags_across_multiple_columns_is_union():
    df = pd.DataFrame(
        {
            "x": [10.0, 11.0, 12.0, 10.5, 9999.0],
            "y": [1.0, 1.1, 0.9, 1.0, 1.05],
        }
    )
    flags = _iqr_flags(df, ["x", "y"])
    assert flags.iloc[4] == True  # noqa: E712
