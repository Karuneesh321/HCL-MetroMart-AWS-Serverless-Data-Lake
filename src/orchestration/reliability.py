"""Coordinate incremental processing with publish-before-progress semantics.

Callbacks keep this module independent of local, Spark, and AWS implementations.
The publisher must be idempotent for a given ``run_id`` so a retry after an
ambiguous publish result cannot duplicate curated rows.
"""

from datetime import datetime, timezone
import json
import os
from pathlib import Path
import tempfile
import uuid

from src.orchestration.checkpoint_manager import CheckpointManager
from src.orchestration.watermark_manager import WatermarkManager


class ReliabilityOrchestrator:
    """Run select, transform, publish, reconcile, then commit source progress."""

    def __init__(self, checkpoint_manager=None, watermark_manager=None,
                 failure_file="data/state/failed_runs.json", max_retries=3,
                 is_transient=None):
        if max_retries < 1:
            raise ValueError("max_retries must be at least 1")
        self.checkpoints = checkpoint_manager or CheckpointManager()
        self.watermarks = watermark_manager or WatermarkManager()
        self.failure_file = Path(failure_file)
        self.max_retries = max_retries
        self.is_transient = is_transient or self._default_transient

    @staticmethod
    def _default_transient(error):
        return isinstance(error, (TimeoutError, ConnectionError, OSError))

    @staticmethod
    def _deduplicate_replay(input_data):
        """Remove repeated event/order IDs from ordinary Python row batches.

        Other input types pass through untouched; dataframe writers can supply
        their own dataset-aware deduplicator through ``process``.
        """
        if not isinstance(input_data, (list, tuple)):
            return input_data
        seen = set()
        result = []
        for row in input_data:
            key_name = next((name for name in ("event_id", "order_id")
                             if isinstance(row, dict) and row.get(name) is not None), None)
            if key_name is None:
                result.append(row)
                continue
            key = (key_name, str(row[key_name]))
            if key not in seen:
                seen.add(key)
                result.append(row)
        return result

    def _record_failure(self, source, run_id, attempt, error):
        self.failure_file.parent.mkdir(parents=True, exist_ok=True)
        entries = []
        if self.failure_file.exists():
            try:
                entries = json.loads(self.failure_file.read_text(encoding="utf-8"))
            except (OSError, json.JSONDecodeError) as read_error:
                raise ValueError("Failed-run state is unreadable; refusing to overwrite it") from read_error
            if not isinstance(entries, list):
                raise ValueError("Failed-run state must be a JSON array")
        entries.append({
            "source": source, "run_id": run_id, "attempt": attempt,
            "failed_at": datetime.now(timezone.utc).isoformat(),
            "error_type": type(error).__name__, "error": str(error),
        })
        temporary_path = None
        try:
            with tempfile.NamedTemporaryFile(mode="w", encoding="utf-8",
                    dir=self.failure_file.parent, prefix=f".{self.failure_file.name}.",
                    suffix=".tmp", delete=False) as file:
                temporary_path = Path(file.name)
                json.dump(entries, file, indent=2)
                file.flush()
                os.fsync(file.fileno())
            os.replace(temporary_path, self.failure_file)
        finally:
            if temporary_path is not None and temporary_path.exists():
                temporary_path.unlink()

    def process(self, source, select_incremental, transform, publish, reconcile,
                progress_timestamp, run_id=None, max_retries=None, deduplicate=None):
        """Process one source batch.

        ``select_incremental(checkpoint_timestamp, watermark_timestamp)`` returns
        input. ``deduplicate(input)`` optionally applies dataset-specific replay
        handling; the built-in handler de-duplicates event/order IDs in Python
        row batches. ``transform(input)`` returns curated output. ``publish(output,
        run_id)`` publishes idempotently. ``reconcile(output, publish_result)``
        must return truthy only when curated output is verified. The timestamp
        callback receives ``(input, output, publish_result)`` and returns the
        high-water event time to commit.
        """
        if not isinstance(source, str) or not source.strip():
            raise ValueError("source cannot be empty")
        run_id = run_id or str(uuid.uuid4())
        retries = self.max_retries if max_retries is None else max_retries
        if retries < 1:
            raise ValueError("max_retries must be at least 1")
        checkpoint = self.checkpoints.get_checkpoint(source)
        checkpoint_time = checkpoint["last_processed_timestamp"] if checkpoint else None
        watermark_time = self.watermarks.get_watermark(source)
        bounds = [t for t in (checkpoint_time, watermark_time) if t is not None]
        # The lower saved bound supports safe replay when either state write was
        # interrupted after publish. Idempotent publishing makes that replay safe.
        start_after = min(bounds, key=WatermarkManager._parse_timestamp) if bounds else None
        for attempt in range(1, retries + 1):
            try:
                input_data = select_incremental(start_after, watermark_time)
                input_data = (deduplicate or self._deduplicate_replay)(input_data)
                output = transform(input_data)
                publish_result = publish(output, run_id)
                if not reconcile(output, publish_result):
                    raise ValueError("Curated output reconciliation failed")
                timestamp = progress_timestamp(input_data, output, publish_result)
                if timestamp is None:
                    return {"status": "success", "run_id": run_id, "processed": False}
                self.checkpoints.save_checkpoint(source, timestamp, run_id)
                self.watermarks.update_watermark(source, timestamp)
                return {"status": "success", "run_id": run_id, "processed": True,
                        "last_processed_timestamp": WatermarkManager._parse_timestamp(timestamp).isoformat(),
                        "attempts": attempt}
            except Exception as error:
                self._record_failure(source, run_id, attempt, error)
                if attempt >= retries or not self.is_transient(error):
                    raise
        raise RuntimeError("unreachable retry state")

    @staticmethod
    def _has_curated_parquet(path):
        return path.is_dir() and any(path.rglob("*.parquet"))

    @staticmethod
    def _curated_high_watermark(path, column):
        """Read the published dataset's high-water value after a safe write."""
        if column is None or not ReliabilityOrchestrator._has_curated_parquet(path):
            return None
        import pyarrow.dataset as dataset

        table = dataset.dataset(str(path), format="parquet", partitioning="hive").to_table(
            columns=[column]
        )
        values = [value for value in table[column].to_pylist() if value is not None]
        return max(values) if values else None

    def _run_batch_dataset(self, source, input_path, output_root, spark, run_id):
        from pathlib import Path

        from src.transformation.pipeline import DATASETS, process_dataset

        if source not in DATASETS:
            raise ValueError(f"Unsupported dataset: {source}")
        input_path = Path(input_path)
        curated_path = Path(output_root) / "curated" / source
        published = {}

        def publish(selected_path, attempt_run_id):
            report = process_dataset(
                spark, source, str(selected_path), attempt_run_id, str(output_root)
            )
            published["report"] = report
            return report

        def reconcile(_output, report):
            return (
                report.get("reconciliation_status") == "PASSED"
                and self._has_curated_parquet(curated_path)
            )

        def progress(_selected, _output, report):
            timestamp_column = {
                "orders": "order_timestamp",
                "payments": "payment_timestamp",
                "inventory_events": "event_timestamp",
                "delivery_events": "event_timestamp",
                "customers": None,
            }[source]
            published_time = self._curated_high_watermark(
                curated_path, timestamp_column
            )
            return published_time or report["timestamp"]

        outcome = self.process(
            source=source,
            select_incremental=lambda _checkpoint, _watermark: input_path,
            transform=lambda selected_path: selected_path,
            publish=publish,
            reconcile=reconcile,
            progress_timestamp=progress,
            run_id=run_id,
        )
        return {**outcome, "report": published["report"]}

    def run_batch_dataset(self, source, input_path=None, output_root="data", run_id=None):
        """Run one existing five-dataset pipeline under reliability control.

        Transformation and safe Parquet publishing stay in
        ``transformation.pipeline.process_dataset``. The coordinator stores
        state only after that call returns and the published curated path is
        verified.
        """
        from src.transformation.input_resolver import resolve_input_path
        from src.transformation.pipeline import create_spark_session

        selected_path = input_path or resolve_input_path("data/raw", source)
        spark = create_spark_session()
        try:
            return self._run_batch_dataset(
                source, selected_path, output_root, spark, run_id or str(uuid.uuid4())
            )
        finally:
            spark.stop()

    def run_all_batch_datasets(self, input_dir="data/raw", output_root="data"):
        """Run and checkpoint each source in the existing five-dataset pipeline."""
        from src.transformation.input_resolver import resolve_all_inputs
        from src.transformation.pipeline import create_spark_session

        inputs = resolve_all_inputs(input_dir)
        spark = create_spark_session()
        try:
            return {
                source: self._run_batch_dataset(
                    source, path, output_root, spark, str(uuid.uuid4())
                )
                for source, path in inputs.items()
            }
        finally:
            spark.stop()

    def run_stream(self, input_path="data/streaming/events", output_root="data", run_id=None):
        """Run the existing streaming transform and safe incremental writer."""
        from pathlib import Path

        from src.transformation.stream_transformation import run_stream_pipeline

        curated_path = Path(output_root) / "curated" / "stream_events"
        published = {}
        source = "stream_events"

        def publish(_selected_path, _attempt_run_id):
            report = run_stream_pipeline(
                input_path=str(input_path), output_root=str(output_root)
            )
            published["report"] = report
            return report

        def reconcile(_output, report):
            return (
                report.get("reconciliation_status") == "PASSED"
                and self._has_curated_parquet(curated_path)
            )

        def progress(_selected, _output, _report):
            # The stream writer preserves the approved schema and event time;
            # read the committed snapshot to avoid advancing from rejected input.
            return self._curated_high_watermark(
                curated_path, "event_timestamp"
            )

        outcome = self.process(
            source=source,
            select_incremental=lambda _checkpoint, _watermark: Path(input_path),
            transform=lambda selected_path: selected_path,
            publish=publish,
            reconcile=reconcile,
            progress_timestamp=progress,
            run_id=run_id or str(uuid.uuid4()),
        )
        return {**outcome, "report": published["report"]}
