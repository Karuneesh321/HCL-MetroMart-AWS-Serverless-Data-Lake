
import hashlib
import csv
from pathlib import Path

from src.ingestion.local_storage import LocalStorage
from src.ingestion.ingestion_ledger import IngestionLedger


class BatchIngestion:
    """Handles CSV batch ingestion into the local raw data zone."""

    REQUIRED_COLUMNS = {
        "order_id",
        "customer_id",
        "product_id",
        "quantity",
        "unit_price",
        "discount",
        "channel",
        "city",
        "order_timestamp",
    }

    def __init__(self, storage=None, ledger=None):
        self.storage = storage or LocalStorage()
        self.ledger = ledger or IngestionLedger()

    def ingest_file(self, file_path, dataset="orders"):
        source = Path(file_path)

        if not source.is_file():
            raise FileNotFoundError(f"Input file not found: {source}")

        if source.suffix.lower() != ".csv":
            raise ValueError("Only CSV files are supported")

        with source.open("r", encoding="utf-8-sig", newline="") as file:
            reader = csv.DictReader(file)

            if not reader.fieldnames:
                raise ValueError("CSV file must contain a header")

            columns = {column.strip() for column in reader.fieldnames}

            if dataset == "orders":
                missing = self.REQUIRED_COLUMNS - columns
                if missing:
                    raise ValueError(
                        f"Orders CSV missing required columns: {sorted(missing)}"
                    )

            if not all(column.strip() for column in reader.fieldnames):
                raise ValueError("CSV column names cannot be empty")

            if not any(reader):
                raise ValueError("CSV file must contain at least one data row")

        file_hash = hashlib.sha256(source.read_bytes()).hexdigest()

        if self.ledger.is_file_processed(file_hash):
            return {
                "status": "skipped",
                "reason": "File already processed",
                "file_id": file_hash,
            }

        destination = self.storage.store_batch_file(
            source,
            dataset=dataset,
        )

        self.ledger.mark_file_processed(file_hash)

        return {
            "status": "success",
            "source": str(source),
            "destination": str(destination),
            "dataset": dataset,
            "file_id": file_hash,
        }
