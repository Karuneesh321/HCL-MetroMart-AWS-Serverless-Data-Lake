# MetroMart Security Notes

## Scope

MetroMart is developed primarily as a local simulation of an AWS serverless data lake. The local ingestion, transformation, orchestration, and dashboard workflows do not by themselves provide production-grade identity, network, or storage security. AWS architecture references describe intended or module-specific integrations; they are not proof that this reliability workflow is deployed to AWS.

## Credentials and configuration

- Do not commit access keys, session tokens, passwords, private keys, or credential exports.
- Keep AWS credentials in the local AWS credential store or another approved secret manager. Do not put them in source files, JSON configuration committed to Git, screenshots, test fixtures, or reports.
- `.gitignore` excludes common local credential files and `.env` files. Ignore rules reduce accidental commits but do not replace secret scanning or access controls.
- The analytics configuration may refer to the local `metromart-analytics` AWS profile. A profile reference is not a credential and its presence does not mean AWS access is available.

## Data handling

The five batch sources include orders, payments, inventory events, delivery events, and customers. Streaming records include event identifiers, event timestamps, ingestion timestamps, source metadata, and a JSON payload. Treat raw, quarantine, curated, state, and quality-report directories as potentially sensitive local data.

The customer transformation selects `customer_id`, `city`, and `customer_segment`; it omits `email` from curated customer output. Keep raw customer files and event payloads access-limited because they may contain fields that are not published to curated output. Avoid placing customer data or secrets in exception messages: failed-run records persist error text in local state.

## Current implementation status

`src/security/access_control.py` and `src/security/data_masking.py` are empty in this checkout. Do not treat them as active enforcement. The local reliability implementation does not implement IAM authorization, encryption at rest, key rotation, network isolation, or production secret management. Those controls must be designed and verified before production deployment.

The separate AWS analytics setup documentation describes its own access configuration and validation. Review those claims against the current AWS account and evidence before relying on them; they do not establish security properties for the local pipeline.

## Safe operational practice

1. Use least-privilege identities for any AWS-connected work and separate read, write, and administrative permissions.
2. Keep raw and quarantine data restricted; publish only schema-approved curated fields.
3. Store local state and test outputs outside source control unless a specific artifact is intentional project evidence.
4. Review Git status and staged diffs before sharing changes, especially screenshots, logs, reports, and configuration files.
5. Do not claim a control is active until its implementation and behavior have been tested in the target environment.
