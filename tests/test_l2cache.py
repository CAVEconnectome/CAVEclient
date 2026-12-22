import numpy as np
import pytest

SPLIT_COLUMNS = {
    "rep_coord_nm": [f"rep_coord_nm_{x}" for x in "xyz"],
    "pca": [f"pca_{i}_{x}" for i in range(3) for x in "xyz"],
    "pca_val": [f"pca_val_{i}" for i in range(3)],
    "chunk_intersect_count": [
        f"chunk_intersect_count_{x}_{side}" for side in ("bottom", "top") for x in "xyz"
    ],
}
ALL_SPLIT_COLUMNS = [col for cols in SPLIT_COLUMNS.values() for col in cols]

COMPLETE = {
    "size_nm3": 2560,
    "rep_coord_nm": [1.0, 2.0, 3.0],
    "pca": [[1.0, 0.0, 0.0], [0.0, 1.0, 0.0], [0.0, 0.0, 1.0]],
    "pca_val": [3.0, 2.0, 1.0],
    "chunk_intersect_count": [[1, 2, 3], [4, 5, 6]],
}


@pytest.fixture()
def l2_table(myclient, mocker):
    """Build a table from a canned server response."""

    def build(data):
        mocker.patch.object(myclient.l2cache, "get_l2data", return_value=data)
        return myclient.l2cache.get_l2data_table([int(k) for k in data])

    return build


@pytest.mark.parametrize(
    "missing", [{}, dict.fromkeys(COMPLETE)], ids=["absent", "null"]
)
def test_uncomputed_l2_id_is_nan(l2_table, missing):
    df = l2_table({"1": COMPLETE, "2": missing})
    assert df.loc[2, ALL_SPLIT_COLUMNS].isna().all()
    assert df.loc[1, ALL_SPLIT_COLUMNS].notna().all()


@pytest.mark.parametrize("attribute", SPLIT_COLUMNS)
def test_single_missing_attribute_is_nan(l2_table, attribute):
    partial = {k: v for k, v in COMPLETE.items() if k != attribute}
    df = l2_table({"1": COMPLETE, "2": partial})
    row = df.loc[2, ALL_SPLIT_COLUMNS]
    assert set(row.index[row.isna()]) == set(SPLIT_COLUMNS[attribute])


def test_present_values_are_split_in_order(l2_table):
    row = l2_table({"1": COMPLETE}).loc[1]
    for attribute, columns in SPLIT_COLUMNS.items():
        expected = np.ravel(COMPLETE[attribute])
        np.testing.assert_array_equal(row[columns].astype(float), expected)
