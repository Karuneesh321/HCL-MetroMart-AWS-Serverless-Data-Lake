
from pathlib import Path


INPUT_CANDIDATES = {

    "orders": [
        "orders_batch.csv",
        "orders/orders_batch.csv",
        "orders/orders.csv"
    ],

    "payments": [
        "payments_batch.csv",
        "payments/payments_batch.csv"
    ],

    "inventory_events": [
        "inventory_events.csv",
        "inventory_events/inventory_events.csv"
    ],

    "delivery_events": [
        "delivery_events.csv",
        "delivery_events/delivery_events.csv"
    ],

    "customers": [
        "customer_master.csv",
        "customers/customer_master.csv"
    ]
}


def resolve_input_path(input_dir, source):

    root = Path(input_dir)

    if source not in INPUT_CANDIDATES:
        raise ValueError(
            f"Unsupported dataset: {source}"
        )

    candidates = [
        root / filename
        for filename in INPUT_CANDIDATES[source]
    ]

    existing_files = [
        path for path in candidates
        if path.is_file()
    ]

    if not existing_files:

        searched_paths = "\n".join(
            str(path) for path in candidates
        )

        raise FileNotFoundError(
            f"No input file found for {source}.\n"
            f"Searched locations:\n{searched_paths}"
        )

    if len(existing_files) > 1:

        matched_paths = "\n".join(
            str(path) for path in existing_files
        )

        raise ValueError(
            f"Multiple input files found for {source}.\n"
            f"Please resolve the ambiguity:\n"
            f"{matched_paths}"
        )

    selected_path = existing_files[0]

    print(f"Resolved {source}: {selected_path}")

    return selected_path


def resolve_all_inputs(input_dir="data/raw"):

    resolved = {}

    for source in INPUT_CANDIDATES:

        resolved[source] = resolve_input_path(
            input_dir,
            source
        )

    return resolved
