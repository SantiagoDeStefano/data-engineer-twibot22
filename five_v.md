## Volume (measured)
| File(s) | Size | Rows | Spark full-scan time |
|---|---|---|---|
| user.jsonl | 0.76 GB | 1,000,000 | 80 s |
| tweet_0..8.jsonl | 101.67 GB | 88,217,457 | 6,865 s |
| edge.csv | 6.64 GB | 170,185,937 | 435 s |
| label.csv | 0.02 GB | 1,000,000 | - |
| **Total** | **109.11 GB** |  |  |

## Variety (measured)
| Source | Format | Top-level fields / columns |
|---|---|---|
| user.jsonl | nested JSON (public_metrics, entities) | 14 |
| tweet_*.jsonl | nested JSON (public_metrics, entities, referenced_tweets) | 17 |
| edge.csv | CSV, heterogeneous graph | 3 columns, 14 relation types |
| label.csv / split.csv | CSV | 2 columns each |

| Relation | Edges | Share |
|---|---|---|
| post | 88,217,457 | 51.84% |
| discuss | 66,000,633 | 38.78% |
| mentioned | 4,759,388 | 2.80% |
| following | 2,626,979 | 1.54% |
| contain | 1,998,788 | 1.17% |
| retweeted | 1,580,643 | 0.93% |
| followers | 1,116,655 | 0.66% |
| replied_to | 1,114,980 | 0.66% |
| membership | 1,022,587 | 0.60% |
| like | 595,794 | 0.35% |
| followed | 493,556 | 0.29% |
| pinned | 347,131 | 0.20% |
| quoted | 289,476 | 0.17% |
| own | 21,870 | 0.01% |

## Veracity (measured)
| Check | Count | Rate |
|---|---|---|
| users with empty description | 124,230 | 12.42% |
| users with empty location | 291,730 | 29.17% |
| users with empty url | 483,077 | 48.31% |
| users with empty created_at | 0 | 0.00% |
| users with empty followers | 0 | 0.00% |
| users with default profile image | 32,481 | 3.25% |
| duplicate user ids | 0 | 0.00% |
| users with no tweet in tweet_*.jsonl | 66,128 | 6.61% |
| tweets whose author is not in user.jsonl | 0 | 0.00% |
| follow edges with both ends in user.jsonl | 3,743,634 | 100.00% |
| duplicate edges | 0 | 0.00% |

## Velocity (measured from timestamps)
| Metric | Value |
|---|---|
| tweet time span | 2006-03-21 → 2022-03-15 (5,399 active days) |
| tweets/day: mean / median / peak | 16,340 / 1,430 / 2,914,744 |
| peak tweets/second (peak day / 86,400) | 33.7 |

| Account creation year | Users |
|---|---|
| 1970 | 2 |
| 2006 | 982 |
| 2007 | 12,850 |
| 2008 | 39,021 |
| 2009 | 134,715 |
| 2010 | 80,089 |
| 2011 | 87,215 |
| 2012 | 69,276 |
| 2013 | 58,859 |
| 2014 | 53,799 |
| 2015 | 51,079 |
| 2016 | 49,078 |
| 2017 | 51,633 |
| 2018 | 51,259 |
| 2019 | 57,754 |
| 2020 | 81,460 |
| 2021 | 96,866 |
| 2022 | 24,063 |

## Single-machine (pandas) memory check
| Metric | Value | Type |
|---|---|---|
| pandas sample (200,000 tweets) | 224 MB raw → 226 MB in RAM (1.01×) | measured |
| pandas parse speed | 20,285 tweets/s | measured |
| RAM to load all tweets in pandas | ≈ 102.28 GB | extrapolated (raw size × ratio) |
| time to parse all tweets in pandas (1 core) | ≈ 1.2 h | extrapolated |
| RAM of this machine | 50.52 GB | measured |
| Spark full scan of all tweets | 6,865 s, streamed by partition | measured |

Needed / available RAM = **2.0×**: the tweet table cannot be held in memory on one machine, so it is processed partition by partition with Spark.
