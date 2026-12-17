(gtfs-data-preparation)=
# GTFS preparation

Mobility combines GTFS feeds into one Tuesday timetable for the study area.

To audit the selected GTFS feeds, add the public transport mode to a batch:

```python
audit = mobility.GTFSAudit(public_transport)
results = mobility.batch(audit=mobility.outputs.asset(audit)).compute()
audit_files = results["audit"]
```

This replaces `public_transport.audit_gtfs()`. The audit writes GTFS
inspection files and returns their paths.

## Choose feeds

`gtfs_source` controls which feeds Mobility uses:

- `"auto"` (the default) selects feeds for the study area.
- `"files"` uses only the supplied `gtfs_files`, without looking up sources.
- `"both"` combines automatically selected feeds and `gtfs_files`.

For example, to use your own timetable without source discovery:

```python
routing_parameters = mobility.PublicTransportRoutingParameters(
    gtfs_source="files",
    gtfs_files=["inputs/timetable.zip"],
)
```

Files-only mode does not require `gtfs_reference_date` or `gtfs_sources_folder`.
You can still set both service dates to choose the period to model. The old
`additional_gtfs_files` argument has been removed: use `gtfs_files` and
`gtfs_source="both"` to retain its previous behaviour.

## Freeze sources

```python
routing_parameters = mobility.PublicTransportRoutingParameters(
    gtfs_reference_date="2026-09-01",
    gtfs_sources_folder="inputs/gtfs_sources",
)
```

The reference date selects archives published on or before that date. On the first run, Mobility records their URLs and checksums in a SQLite file. **Commit this file** so that later runs use the same sources. Mobility can download a missing ZIP again from its recorded URL, but keeping a backup is useful if the archive later disappears.

The snapshot also records each feed's service dates, allowing Mobility to skip feeds that cannot run during the study period. Older snapshots are enriched into a new SQLite file without replacing the original; review and commit the new file if you want to use it. In France, Mobility searches the full archive history of each discovered dataset, although datasets removed entirely from the catalogue may be missing. In Switzerland, it searches the relevant timetable years.

If an archive is missing, Mobility stops and lists the affected feeds. You can omit a feed deliberately by adding its ID to `excluded_gtfs_sources`. To refresh a snapshot or replace an incompatible one, choose a new sources folder.

For feeds with Tuesday service in the study window, calendar dates must by
default fall within one year before its start and one year after its end. When
a feed intentionally uses a wider range (including generated feeds), set
`gtfs_max_calendar_distance_years` to a larger number, or to `None` to disable
this check. Invalid dates and dates outside pandas' supported range still fail.

## Exclude parts of a feed

When an error identifies a problematic original trip, service or route, you can
exclude it while keeping the rest of the feed. For example:

```python
routing_parameters = mobility.PublicTransportRoutingParameters(
    gtfs_reference_date="2026-09-01",
    gtfs_sources_folder="inputs/gtfs_sources",
    gtfs_exclusions={
        "transport_data_gouv:example": {
            "services": ["bad-service"],
            "routes": ["bad-route"],
            "trips": ["bad-trip"],
        },
    },
)
```

These IDs are illustrative. Use the source and original IDs from the error or
feed, not the numbered prefixes in the output timetable. For an additional GTFS
file, use the path shown in the error as the source. The source must be selected
for the study area and service window. Unknown sources and IDs produce an error.

Excluding a service or route removes all its trips; excluding a trip removes
all rows with that trip ID. Related stop times, frequencies and specific
transfer rules are also removed. Review the lost service before excluding it:
removing a service can change the selected Tuesday and the modeled network.
The source report records the excluded trip count and IDs. Changes to exclusions
rebuild the timetable, but do not modify the source ZIP or frozen snapshot.
Some archive or table errors cannot be resolved by excluding individual records.

## Choose service dates

For automatically selected feeds, Mobility looks at the 28 days starting on the reference date and selects the Tuesday with the most scheduled stop visits, taking calendar exceptions into account. For files-only feeds without service dates, it considers the dates available in the files. This describes the level of service, not passenger demand. Set both `gtfs_service_start_date` and `gtfs_service_end_date` to use another window, or set both to the same Tuesday to model that particular day.

An old archive can still contain valid service, so Mobility does not limit archive age by default. You can set `max_gtfs_file_age_days` if you need a limit, and use `expected_agencies` to require particular operators on the selected day.

## Inspect the result

Request the router as a batch output to get a GeoPackage you can open in QGIS:

```python
results = mobility.batch(router=mobility.outputs.asset(router)).compute()
path = results["router"]["stops_and_lines"]
```

The GeoPackage contains:

- `stops` and `lines`: retained stops and straight segments, with whole-day service counts.
- `summary`: selected Tuesday and coverage warnings.
- `sources`: candidate feeds, checksums, selected-trip counts and exclusion reasons. Feeds filtered out earlier using their service dates remain listed in SQLite.
- `tuesdays`: service counts for candidate Tuesdays.
- `trip_overlaps`: cross-feed trip pairs with matching ordered stops and times,
  when any candidates exist. Trip IDs are prefixed by the feed number shown in
  `sources`. The table records the maximum stop distance and time difference.
- `within_feed_overlaps`: automatically removed same-feed trip IDs and the
  trip retained for each, when any exist.
- `headway_overlaps`: matching cross-feed headway intervals and priority decisions.
- `within_feed_headway_overlaps`: automatically removed duplicate headway intervals.

The counts cover the whole prepared day, before the routing graph applies its time restrictions.

## Deal with overlapping feeds

A regional feed can repeat trips already present in a city feed, causing the model to count the same service twice. Mobility checks for overlaps after selecting the Tuesday to model, so duplicates can still influence which Tuesday is chosen when the window contains more than one.

When two feeds appear to contain the same trips, Mobility stops and reports the feed IDs, matching-trip counts and agencies listed in each feed. The agency inventory covers the whole feed, including any agencies outside the study area.

Review the feeds, then tell Mobility which one to prefer. For example:

```python
routing_parameters = mobility.PublicTransportRoutingParameters(
    gtfs_reference_date="2026-10-06",
    gtfs_sources_folder="inputs/gtfs_sources",
    gtfs_feed_priority=["transport_data_gouv:80594", "transport_data_gouv:83634"],
)
```

The first feed has the highest priority. In this example, Mobility removes matching trips from the second feed but retains services found only there. List every feed named in the error, in your preferred order; for an additional GTFS file, use the path shown in the error. Changing the order rebuilds the cached timetable.

One trip can match several trips from another feed. Mobility pairs them one-to-one, so a single preferred trip cannot remove several trips from the other feed. It chooses as many pairs as possible and prefers closer matches. The `trip_overlaps` table records the chosen pairs and removed trips, while `sources` gives the number removed from each feed.

## How trips are compared

For scheduled trips, Mobility compares the stops kept in the study area and its buffer. Trips are candidates when they have the same number of stops in the same order, corresponding stops are within 10 metres, departure times are identical, and pickup and drop-off rules match. Route names and IDs are not used for matching across feeds.

Arrival times may differ even for the same vehicle. For example, an aggregated feed may record arrival and departure at the same time, while the original feed records an earlier arrival. The overlap error reports the largest arrival difference for each feed pair, and `trip_overlaps` records it for each candidate. Since arrival times affect travel times and connections, review these differences and rank the feed whose full timetable you want to keep first.

This check can miss a copy if one feed has an extra or missing stop. It can also match two separate vehicles, or trips that follow the same path locally but diverge outside the area. Transfer rules are not compared, so inspect the result before relying on it; a count of matching pairs is not necessarily a count of duplicate trips.

Within one feed, Mobility automatically removes scheduled trips only when their route, stop IDs, times, and pickup and drop-off rules match exactly. It keeps the trip with the first ID in alphabetical order and warns which feed was affected. Since separate vehicles can have identical schedules, review the warning and the `within_feed_overlaps` table when the number of vehicles matters.

## Services described by frequency

Some feeds describe a service as running every few minutes rather than giving exact departures. Mobility compares these services by their stop pattern, relative departure times, operating window and *headway*—the time between vehicles. The window is measured at the first stop kept inside the study area and buffer. Arrival-time differences are reported for these candidates too.

When two feeds describe the same window and headway, Mobility asks for a feed priority and removes the lower-priority interval. It removes identical intervals within one feed with a warning. If matching patterns have overlapping windows but different times or headways, Mobility stops for review rather than splitting the intervals. Resolved cases appear in the `headway_overlaps` and `within_feed_headway_overlaps` tables.

Mobility does not yet compare a frequency interval with individual scheduled trips, or check partially overlapping intervals within one feed. It warns when frequency-based services are present. GTFS records marked `exact_times=1` instead describe exact scheduled departures, so Mobility compares them as individual trips.

## How trips become a graph

Mobility groups trips on the same route when they visit the same remaining
stops in the same order. For example, two trips that join at a stop and then
follow the same route share their departures and estimated headway from that
stop. Arrivals into the stop remain separate when the trips came from different
stops. If a trip returns to a stop, each visit has its own node. Passengers
can transfer between patterns when the stop and GTFS transfer rules allow it.

This graph is an approximation, not a full timetable router. Travel times are
averaged across trips with the same pattern, so a path does not necessarily
correspond to one vehicle journey from start to finish. Trips that share an
initial section but later go to different stops remain separate. The model
therefore does not combine their frequencies when a passenger could take either
trip along that shared section.

Representative buildings are connected to the nearest graph vertices using
straight-line distances and the configured access and egress speeds. These
connections are included in the leg distances and travel times. The final
connection is also included when checking the target arrival time, rounded to
the graph's one-minute time steps. The complete
access and egress legs must each fit their configured time limit. Mobility
checks the selected graph path; it does not search for another path if that
path exceeds a limit after adding a building connection.

(gtfs-scenario-timetable)=
## Add a scenario feed

```python
builder = mobility.GTFSBuilder(
    agency_id="test", agency_name="Test Agency",
    route_id="line", route_short_name="T1", route_type="bus", service_id="service",
)
builder.add_stops({"a": [6.15, 46.21], "b": [6.19, 46.25]})
builder.add_line([("a", "b", 27 * 60)],
                 start_time=6 * 3600, end_time=9 * 3600, period=15 * 60)
custom_gtfs = builder.build_asset()
```

Pass the result as `gtfs_files=[custom_gtfs]` with `gtfs_source="files"` or `"both"`. The generated service runs daily from 2000 through 2100, and its ZIP is cached from the builder's inputs. Later edits to the builder do not change an existing asset.

You can also pass paths to external ZIPs. After saving an edit, run the same batch again; Mobility checks file size and modification time to identify changes. An edit that preserves both may be missed. The builder's `write_zip()` and `write_project_zip()` methods remain available when you need to write a ZIP directly.
