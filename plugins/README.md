# Official Othello External Plugins

Each official sink plugin lives in its own subdirectory with an isolated `go.mod` so the core `othello` binary stays lean with zero cloud SDK dependencies.

| Plugin | Binary | Purpose |
| :--- | :--- | :--- |
| **[s3](./s3)** | `othello-sink-s3` | Hive-partitioned `.jsonl.gz` uploads to Amazon S3, Cloudflare R2, and MinIO |
| **[sns](./sns)** | `othello-sink-sns` | AWS SNS publisher with native `ai.*` `MessageAttributes` & FIFO `session_id` grouping |
| **[kafka](./kafka)** | `othello-sink-kafka` | Pure-Go Kafka & Redpanda producer (SASL/SCRAM/TLS, keyed by `session_id`) |
| **[snowflake](./snowflake)** | `othello-sink-snowflake` | Zero-CGO Snowflake SQL REST API v2 loader (Key-Pair JWT RS256 or PAT/OAuth, typed columns + `VARIANT`) |

## Build Locally Into `./plugins/`

```bash
# Build all 4 official plugins
make plugins

# Or install a single plugin from source using Othello itself:
othello plugin install ./plugins/s3 --name s3 --local
othello plugin install ./plugins/sns --name sns --local
othello plugin install ./plugins/kafka --name kafka --local
othello plugin install ./plugins/snowflake --name snowflake --local
```
