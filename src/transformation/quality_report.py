
import json
from pathlib import Path
from datetime import datetime, timezone

from pyspark.sql import functions as F


def generate_quality_report(
    input_df,
    accepted_df,
    rejected_df,
    duplicate_df,
    run_id,
    source="orders"
):

    input_count = input_df.count()
    accepted_count = accepted_df.count()
    rejected_count = rejected_df.count()
    duplicate_count = duplicate_df.count()

    total_quarantined = rejected_count + duplicate_count

    quality_score = (
        round(accepted_count / input_count * 100, 2)
        if input_count > 0 else 0.0
    )

    rejection_rate = (
        round(total_quarantined / input_count * 100, 2)
        if input_count > 0 else 0.0
    )

    reconciliation_difference = (
        input_count - accepted_count - total_quarantined
    )

    reason_counts = (
        rejected_df
        .select(
            F.explode(
                F.split(F.col("rejection_reason"), "; ")
            ).alias("reason")
        )
        .groupBy("reason")
        .count()
        .collect()
    )

    rejection_breakdown = {
        row["reason"]: row["count"]
        for row in reason_counts
    }

    report = {
        "run_id": run_id,
        "source": source,
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "input_count": input_count,
        "accepted_count": accepted_count,
        "rejected_count": rejected_count,
        "duplicate_count": duplicate_count,
        "total_quarantined": total_quarantined,
        "quality_score_percent": quality_score,
        "rejection_rate_percent": rejection_rate,
        "reconciliation_difference": reconciliation_difference,
        "reconciliation_status": (
            "PASSED"
            if reconciliation_difference == 0
            else "FAILED"
        ),
        "rejection_breakdown": rejection_breakdown
    }

    report_dir = Path("reports/data_quality")
    report_dir.mkdir(parents=True, exist_ok=True)

    report_path = report_dir / f"{source}_{run_id}.json"

    with open(report_path, "w", encoding="utf-8") as file:
        json.dump(report, file, indent=4)

    print(json.dumps(report, indent=4))

    return report
