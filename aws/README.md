# AWS Service Mapping and Deployment Scope

This directory contains placeholders for AWS-oriented design areas used by the MetroMart project. The main ingestion and reliability workflow also has local implementations; directory names alone do not indicate deployed AWS resources.

| Directory | Intended service or concern | Current interpretation |
| --- | --- | --- |
| `s3/` | Amazon S3 data lake storage | Local development uses folder-based storage. |
| `kinesis/` | Amazon Kinesis event ingestion | Local development uses `StreamSimulator`. |
| `glue/` | AWS Glue and Data Catalog | Transformation runs with local PySpark; catalog integration is documented separately. |
| `athena/` | Amazon Athena | Analytics integration and its verification status are described in `docs/athena_analytics.md`. |
| `step_functions/` | Workflow orchestration | Local orchestration is implemented in Python. |
| `iam/` | Identity and access management | Do not infer active policies from an empty placeholder directory. |
| `cloudwatch/` | Monitoring and alarms | Local logging and dashboard status do not imply deployed CloudWatch resources. |

Before deploying, define and review least-privilege policies, encryption, network access, state storage, retries, alarms, and rollback behavior for the target AWS account. Do not commit credentials or claim deployment from local test results. The repository's current AWS-specific setup and test notes are in the `docs/aws_analytics_*.md` files and should be read with their stated scope and limitations.
