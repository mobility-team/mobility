# GTFS table preparation measurement

The existing `GTFSFeed.read_table` was measured on a synthetic 50,000-row
`stops.txt` with five columns. Each number is the median of seven warm runs
on one local Windows machine. The comparison writes the resulting pandas
DataFrame to Parquet and reads it back; it does not include ZIP extraction,
network access, geographic filtering, or the rest of GTFS preparation.

| Operation | Median time | Size |
| --- | ---: | ---: |
| Parse stops.txt | 11.04 ms | 1,638,942 bytes |
| Write Parquet | 32.85 ms | 678,120 bytes |
| Read Parquet | 4.41 ms | 678,120 bytes |

For this small synthetic table, the extra write takes roughly five later reads
to repay at these observed speeds. This is not sufficient evidence to add a
persistent cache for this parser: actual feeds, cold storage, extraction, and
full preparation could change the tradeoff. Keep the existing behavior until
representative end-to-end measurements show a benefit.
