from decimal import Decimal

import pytest

pd = pytest.importorskip("pandas")  # .venv-bq에서만 실행된다

from tools.bq_compare import compare  # noqa: E402


def frame(**columns):
    return pd.DataFrame({k: pd.Series(v, dtype=object) for k, v in columns.items()})


def test_equal_values_with_different_types_and_order():
    pg = frame(k=["a", "b"], ratio=[Decimal("1.5"), None], n=[1, 2])
    bq = frame(k=["b", "a"], ratio=[None, 1.5], n=[2, 1])
    result = compare("t", ["k"], pg, bq)
    assert result.ok and result.inexact == {}


def test_last_digit_is_reported_but_not_a_failure():
    result = compare("t", ["k"], frame(k=["a"], r=[0.1]), frame(k=["a"], r=[0.1 + 1e-16]))
    assert result.ok and result.inexact["r"][0] == 1


def test_value_null_and_missing_key_are_failures():
    pg = frame(k=["a", "b", "c"], r=[0.1, None, 0.3], s=["x", "y", "z"])
    bq = frame(k=["a", "b", "d"], r=[0.2, 0.2, 0.3], s=["x", "Y", "z"])
    result = compare("t", ["k"], pg, bq)
    assert result.only == (1, 1)
    assert result.different == {"r": 2, "s": 1}


def test_large_integers_next_to_null_are_compared_exactly():
    big = 2**60
    result = compare("t", ["k"], frame(k=["a", "b"], n=[big, None]), frame(k=["a", "b"], n=[big + 1, None]))
    assert result.different == {"n": 1}


def test_duplicate_key_is_an_error():
    with pytest.raises(ValueError):
        compare("t", ["k"], frame(k=["a", "a"], r=[1, 2]), frame(k=["a"], r=[1]))
