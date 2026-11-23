#!/usr/bin/env bash
# Query the results in Trino: layer sizes, streaming micro-batches, top bot candidates.
set -uo pipefail
source "$(dirname "$0")/common.sh"

register() {  # table location; ignore "already exists"
  trino_sql "CALL delta.system.register_table(schema_name => 'crawled', table_name => '$1', table_location => '$2')" >/dev/null 2>&1 || true
}

trino_sql "CREATE SCHEMA IF NOT EXISTS delta.crawled" >/dev/null
register bronze_user     s3://bronze-delta/user
register bronze_tweet    s3://bronze-delta/tweet
register bronze_edge     s3://bronze-delta/edge
register user_features   s3://gold-delta/user_features
register predictions     s3://gold-delta/predictions

title "Medallion layer sizes (crawled)"
trino_sql "
SELECT 'bronze.user'  AS t, count(*) AS rows FROM delta.crawled.bronze_user  UNION ALL
SELECT 'bronze.tweet',      count(*)         FROM delta.crawled.bronze_tweet UNION ALL
SELECT 'bronze.edge',       count(*)         FROM delta.crawled.bronze_edge  UNION ALL
SELECT 'gold.user_features',count(*)         FROM delta.crawled.user_features UNION ALL
SELECT 'gold.predictions',  count(*)         FROM delta.crawled.predictions"

title "Streaming: Bronze tweet micro-batches (one Delta commit each)"
trino_sql "
SELECT version, timestamp, operation, operation_parameters['outputMode'] AS mode
FROM delta.crawled.\"bronze_tweet\$history\" ORDER BY version"

title "Prediction summary"
trino_sql "
SELECT prediction, count(*) AS users, round(avg(bot_probability), 3) AS avg_prob
FROM delta.crawled.predictions GROUP BY prediction"

title "Top 10 bot candidates"
trino_sql "
SELECT username, round(bot_probability, 3) AS bot_probability, prediction
FROM delta.crawled.predictions ORDER BY bot_probability DESC LIMIT 10"
