import boto3

REGION = "ap-south-1"
PROFILE = "metromart-analytics"
BUCKET = "metromart-day7-deekshith-data-lake"
DATABASE = "metromart_catalog"

session = boto3.Session(
    profile_name=PROFILE,
    region_name=REGION
)

print("=" * 60)
print("METROMART AWS CONNECTIVITY TEST")
print("=" * 60)

sts = session.client("sts")
identity = sts.get_caller_identity()

if not identity["Arn"].endswith(
    ":user/metromart-analytics-user"
):
    raise RuntimeError("Incorrect AWS identity")

print("[PASS] Restricted IAM authentication")

s3 = session.client("s3")
response = s3.list_objects_v2(
    Bucket=BUCKET,
    Prefix="curated/"
)
print("[PASS] S3 curated zone connectivity")
print("       Objects:", response["KeyCount"])

glue = session.client("glue")
response = glue.get_database(Name=DATABASE)
print("[PASS] AWS Glue Catalog connectivity")
print("       Database:", response["Database"]["Name"])

athena = session.client("athena")
response = athena.get_work_group(WorkGroup="primary")

if response["WorkGroup"]["State"] != "ENABLED":
    raise RuntimeError("Athena workgroup is disabled")

print("[PASS] AWS Athena connectivity")

print("=" * 60)
print("ALL 4 CONNECTIVITY TESTS PASSED")
print("=" * 60)
