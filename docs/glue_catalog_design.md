# MetroMart AWS Glue Catalog Design

Contributor: Deekshith R

## Configuration

- Region: ap-south-1
- Database: metromart_catalog
- Catalog: AwsDataCatalog
- Storage format: Parquet
- Table type: External table
- Storage zone: S3 curated

## Implemented Capabilities

- AWS Glue database validation.
- Paginated table discovery.
- Configuration-driven external table registration.
- Existing table metadata updates.
- Curated zone location restrictions.
- Partition key configuration.
- Partition creation and updates.

## Cost Optimization

Direct Glue API registration avoids the need for
scheduled Glue crawlers.

Partitioned Parquet datasets support partition pruning
and reduced Athena data scanning.

## Security

The dedicated analytics IAM user operates with
restricted permissions. Catalog registration is limited
by application validation to the curated S3 zone.

## Validation Status

- Database connectivity: PASS
- Table discovery: PASS
- Actual table registration: PENDING
- Actual partition registration: PENDING
- Business query validation: PENDING

Final registration requires confirmed curated dataset
schemas, S3 locations and partition definitions.

## Execution Evidence

- 17_Glue_Catalog_Manager.png
- 18_Glue_Catalog_Validation_Report.png
- reports/testing/glue_catalog_validation.json
