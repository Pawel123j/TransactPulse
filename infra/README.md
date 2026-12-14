# Infrastructure — Kafka (KRaft) + MinIO

Base services for TransactPulse, defined in [`docker-compose.yml`](docker-compose.yml):

| Service         | Image                          | Purpose                                  | Host endpoint                |
| --------------- | ------------------------------ | ---------------------------------------- | ---------------------------- |
| `kafka`         | `apache/kafka:3.8.1`           | Event backbone (KRaft, no ZooKeeper)     | `localhost:9092` (bootstrap) |
| `kafka-init`    | `apache/kafka:3.8.1`           | One-shot: create `transactions.raw`      | —                            |
| `kafka-ui`      | `provectuslabs/kafka-ui:0.7.2` | Browse topics/messages                   | http://localhost:8080        |
| `minio`         | locally built official MinIO source | S3-compatible object store (lakehouse) | http://localhost:9000 (API) |
| `createbuckets` | `transactpulse/streaming`      | One-shot: create the `lakehouse` bucket  | —                            |

MinIO console: http://localhost:9001 (default login `MINIO_ROOT_USER` / `MINIO_ROOT_PASSWORD` z `infra/.env` (wymagane, brak wartości domyślnych)).

## Quickstart

```bash
# 1. Fill in private credentials before starting (see below).
cp infra/.env.example infra/.env

# 2. bring up the stack
docker compose -f infra/docker-compose.yml up -d --build

# 3. watch services become healthy
docker compose -f infra/docker-compose.yml ps
```

Generate separate values for `PIPELINE_S3_SECRET` and `DASHBOARD_S3_SECRET`
with two runs of `openssl rand -hex 32`. Existing deployments must also add these
variables to their private settings file. Reserve `tp-pipeline`, `tp-gold-reader`
and their `-access` policies for this stack on a dedicated local MinIO instance.
Before creating a bucket or rotating credentials, the bootstrap checks both
identity and policy pairs. Each pair must either be absent or consist of an
enabled user with only its dedicated policy and no group membership. Shared
policies, disabled accounts and incomplete pairs require manual review.

Run one bootstrap at a time with other administrative changes paused. MinIO
does not apply these operations as a single transaction. If a previous run
stopped halfway, inspect both bindings with the local administrator before
retrying. Preserve existing data and do not repurpose unrelated accounts.
Recreate application containers with the same settings after rotation.

The `kafka-init` and `createbuckets` containers run once, create the topic and
bucket, then exit `0` — that is expected. Topic creation is also available
on demand and is idempotent:

```bash
./infra/create-topics.sh           # transactions.raw, 3 partitions
```

The MinIO image builds official release `RELEASE.2025-10-15T17-29-55Z` with
Go 1.27.4, replacing the unavailable historical image tag. The first build needs
internet access and several GB of space. MinIO retains its upstream **AGPL-3.0**
license; source is at https://github.com/minio/minio. The local image retains the
previous image's root uid for existing data volumes. All published ports stay
bound to loopback; this Compose setup is a local synthetic-data lab.

`infra.init_bucket` uses Boto3 and the MinIO administration SDK from the jobs image, preserves existing buckets,
and propagates authentication/connection failures instead of reporting success.
Use the same credentials when reopening an existing MinIO volume.

## Verify

**Kafka UI** — open http://localhost:8080 → cluster `transactpulse` → you should
see the `transactions.raw` topic with 3 partitions.

**MinIO console** — open http://localhost:9001, log in, and confirm the
`lakehouse` bucket exists.

**End-to-end smoke test** (generator → topic → CLI consumer):

```bash
pip install -r ingestion/requirements.txt
./infra/smoke-test.sh 20
```

Expected: the generator produces 20 records to `transactions.raw`, then the
console consumer prints 20 JSON messages and the script reports `Smoke test OK`.

## Networking model

The broker exposes two PLAINTEXT listeners so the same topic is reachable from
both inside and outside the Docker network:

| From                        | Bootstrap server  | Listener   |
| --------------------------- | ----------------- | ---------- |
| Host (generator, scripts)   | `localhost:9092`  | `EXTERNAL` |
| Other containers (kafka-ui) | `kafka:9092`      | `PLAINTEXT`|

Internally the host listener lives on container port `29092` and is published as
`9092`, and is advertised back as `localhost:9092` so host clients reconnect
correctly. KRaft uses a third `CONTROLLER` listener on `9093`.

## Persistence & teardown

State is kept in named volumes (`tp-kafka-data`, `tp-minio-data`).

```bash
docker compose -f infra/docker-compose.yml down       # stop, keep data
docker compose -f infra/docker-compose.yml down -v     # stop, wipe data
```
