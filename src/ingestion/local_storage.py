
from pathlib import Path
import shutil


class LocalStorage:
    """Local folder-based simulation of Amazon S3 storage."""

    def __init__(self, base_path="data"):
        self.base_path = Path(base_path)
        self.raw_path = self.base_path / "raw"
        self.streaming_path = self.base_path / "streaming"
        self.events_path = self.streaming_path / "events"
        self.quarantine_path = self.base_path / "quarantine"
        self.state_path = self.base_path / "state"

        self.create_directories()

    def create_directories(self):
        """Create the required data lake folders."""
        folders = [
            self.raw_path / "orders",
            self.raw_path / "customers",
            self.raw_path / "products",
            self.events_path,
            self.quarantine_path,
            self.state_path,
        ]

        for folder in folders:
            folder.mkdir(parents=True, exist_ok=True)

    def store_batch_file(self, source_path, filename=None, dataset="orders"):
        """Copy a batch file into its dataset-specific raw folder."""
        source = Path(source_path)

        if not source.is_file():
            raise FileNotFoundError(f"Source file not found: {source}")

        allowed_datasets = {"orders", "customers", "products"}

        if dataset not in allowed_datasets:
            raise ValueError(f"Unsupported dataset: {dataset}")

        destination_name = filename or source.name
        destination = self.raw_path / dataset / destination_name

        if source.resolve() == destination.resolve():
            return destination

        shutil.copy2(source, destination)
        return destination

    def store_stream_event(self, filename, content):
        """Store a streaming event in the events folder."""
        destination = self.events_path / filename
        destination.parent.mkdir(parents=True, exist_ok=True)
        destination.write_text(content, encoding="utf-8")
        return destination

    def store_quarantine_file(self, source_path, filename=None):
        """Copy invalid input into the quarantine zone."""
        source = Path(source_path)

        if not source.is_file():
            raise FileNotFoundError(f"Source file not found: {source}")

        destination = self.quarantine_path / (filename or source.name)
        shutil.copy2(source, destination)
        return destination

