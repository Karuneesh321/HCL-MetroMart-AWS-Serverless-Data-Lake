
import pytest

from src.transformation.input_resolver import (
    resolve_input_path,
    resolve_all_inputs,
    INPUT_CANDIDATES
)


def create_file(path):

    path.parent.mkdir(
        parents=True,
        exist_ok=True
    )

    path.write_text(
        "sample_data\n",
        encoding="utf-8"
    )

    return path


def test_original_flat_path(tmp_path):

    expected = create_file(
        tmp_path / "orders_batch.csv"
    )

    result = resolve_input_path(
        tmp_path,
        "orders"
    )

    assert result == expected


def test_nested_orders_path(tmp_path):

    expected = create_file(
        tmp_path / "orders/orders_batch.csv"
    )

    result = resolve_input_path(
        tmp_path,
        "orders"
    )

    assert result == expected


def test_ingestion_orders_filename(tmp_path):

    expected = create_file(
        tmp_path / "orders/orders.csv"
    )

    result = resolve_input_path(
        tmp_path,
        "orders"
    )

    assert result == expected


def test_missing_input_file(tmp_path):

    with pytest.raises(FileNotFoundError):

        resolve_input_path(
            tmp_path,
            "orders"
        )


def test_unsupported_dataset(tmp_path):

    with pytest.raises(ValueError):

        resolve_input_path(
            tmp_path,
            "unknown_dataset"
        )


def test_ambiguous_input_paths(tmp_path):

    create_file(
        tmp_path / "orders_batch.csv"
    )

    create_file(
        tmp_path / "orders/orders.csv"
    )

    with pytest.raises(ValueError):

        resolve_input_path(
            tmp_path,
            "orders"
        )


def test_all_flat_dataset_paths(tmp_path):

    for source, candidates in INPUT_CANDIDATES.items():

        create_file(
            tmp_path / candidates[0]
        )

    resolved = resolve_all_inputs(tmp_path)

    assert len(resolved) == 5

    assert all(
        path.is_file()
        for path in resolved.values()
    )


def test_all_nested_dataset_paths(tmp_path):

    for source, candidates in INPUT_CANDIDATES.items():

        create_file(
            tmp_path / candidates[1]
        )

    resolved = resolve_all_inputs(tmp_path)

    assert len(resolved) == 5

    assert all(
        path.is_file()
        for path in resolved.values()
    )
