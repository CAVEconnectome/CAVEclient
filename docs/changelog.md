---
title: Changelog
---
## Unreleased

- Fixed `client.l2cache.get_l2data_table` filling in arbitrary numbers for
    attributes the L2 cache has no value for. The columns split out of
    `rep_coord_nm`, `pca`, `pca_val` and `chunk_intersect_count` came from
    uninitialized memory in that case, and are now NaN.

## 8.3.0 (unreleased)

- Server metadata -- the software version a service reports, the API versions it
    speaks, and a datastack's info payload -- can now be cached process-wide, so
    that building many clients against the same deployment performs each lookup
    once rather than once per client. This is aimed at a service endpoint that
    builds a client per request, or a worker that builds one per task.

    Caching of those construction-time lookups is **opt-in** and off by default.
    Enable it once at startup:

    ```python
    from caveclient import enable_server_cache

    enable_server_cache()
    ```

    Entries are shared across auth tokens, since they describe the deployment
    rather than the user. **Enable this only where datastack authorization is
    already checked before a client is built**, such as an endpoint behind an
    authorization decorator that uses the client to reach other services: with
    the cache warm, a caller whose token lacks access still gets a client and
    can read the cached info payload and materialization version history. Pass
    `token_scoped=True` if tokens in one process have different permissions on
    the same datastack. Concurrent lookups of the same cold value are collapsed
    into a single request. Failed lookups are never cached, so a momentary
    outage cannot pin a degraded answer.

    Two lifetimes cover everything: `ttl_slow` (twelve hours by default) for
    values that change only on deployment or reconfiguration, and `ttl_fast`
    (ten minutes) for the list of materialization versions and their metadata.
    `disable_server_cache()` turns caching off and drops entries. Use
    `caveclient.invalidate_server_cache()` to drop everything, or
    `invalidate_server_cache(server_address=...)` for one server, after a
    stale-metadata error rather than waiting out the lifetime.
    `caveclient.refresh_server_cache(client)` does the same and then rebuilds the client's
    sub-clients, so API version negotiation is repeated; references held to the
    old sub-client objects are not updated. Individual clients can override the
    process-wide switch with `CAVEclient(..., server_cache=True)`.

- **A service's version is now looked up on first use rather than at client
    construction.** Most code paths never read it, and fetching it eagerly cost a
    blocking request for every sub-client built. `server_version` returns exactly
    what it did before; only the timing of the request has changed. Constructing a
    client for a datastack now issues one request instead of two, and an
    unreachable service is reported on first use rather than at construction.

- `_api_versions` now goes through the configured session, so API negotiation
    during client construction respects the retry, backoff and connection-pool
    settings from `set_session_defaults`. It previously used a bare request with no
    timeout, which could block a caller indefinitely against an unresponsive host.
    Both metadata requests now carry a thirty second timeout
    (`caveclient.servermeta.METADATA_TIMEOUT`).

- `CachedClient` is now simply a client built with `server_cache=True`. The
    module-level `info_cache_cache` it used is gone; `server_key` and
    `stored_info_cache` remain importable.

- Fixed: a datastack's cached info payload was shared by reference between
    clients, so a request for a specific `image_mirror` overwrote the entry every
    other client was reading. Payloads are now copied, and mirror-specific requests
    bypass the cache.

- Fixed: `get_table_metadata` and `get_versions_metadata` keyed their
    twelve-hour caches on the client instance, pinning whole client graphs --
    sessions included -- for the lifetime of the entry. They, and
    `get_tables_metadata`, now live in the process-wide store keyed on server,
    datastack, version and table, and are memoized whether or not the cache is
    enabled. With the cache off (the default, or `server_cache=False`), their
    keys also carry the auth token, so one user's answer is never served to
    another; previously `get_tables_metadata` was shared across tokens.

- `get_versions_metadata` is now kept for ten minutes (`ttl_fast`) rather than
    twelve hours, so a newly materialized or expired version is picked up
    promptly -- including by `live_query`, which uses it to choose a base version.

- Requires `cachetools >= 6.0.0`.

## 8.1.0 (March 13, 2026)
- Added `fetch_skeletons()`: unified bulk retrieval of already-cached skeletons with a 500 root ID limit (vs. the 10-skeleton limit of `get_bulk_skeletons()`). Returns a plain `{root_id: skeleton}` dict; missing root IDs are simply absent. Requires server-side SkeletonService >= v0.22.51.
  - `method="server"` (default): root IDs are POSTed to the server, which decodes and returns skeletons. Supports both `"dict"` and `"swc"` output formats.
  - `method="gcs"`: the client obtains a short-lived downscoped GCS access token (cached client-side, auto-refreshed) and downloads skeleton H5 files directly from the storage bucket, bypassing the service for data transfer. Supports `"dict"` output only. Significantly faster for large batches.
  - `generate_missing_skeletons=True`: in either mode, root IDs absent from the cache are queued for asynchronous background generation.
- Added `h5py` as a required dependency (needed for H5 parsing in `method="gcs"`).

## 8.0.0 (November 2, 2025)
- Improved mangling of types from sql queries.  Previously, the server side method to read data from PostGres into pandas was via csv streaming, which was caused pandas to infer types.  There were cases where this inference was wrong or incomplete.  For example if you had a string column, but all your entries for your query happened to be numbers (i.e ["1", "2"]) the result would return those as numbers not strings, but then if your query changed so there was a mix of numbers and strings, those same rows which were numbers would go back to strings (i.e. ["1", "apple"]). Also, boolean columns were being returned as strings "t" or "f". 

 We solved this on the server side by improving the reading to avoid going through csv, but this is a breaking change to the API, since people might have written code which expected the mangled types.  We upgraded the service to require a new optional argument to avoid mangling, so that old clients will still get the old behavior.  8.0.0 and beyond will give the new behavior, but it requires a server side upgrade of Materialization Service to >5.13.0, so users who connect to a server that is not yet upgraded with this version will raise an Exception and be asked to downgrade their CAVEclient installation (and ask their server admin to upgrade).

## 7.7.4 (April 29, 2025)
- Added SkeletonService.get_refusal_list(), which requires server-side SkeletonService >= v0.21.0.

## 7.7.3 (April 29, 2025)
- Fixed version endpoint for Info Service
- Version endpoint fix enables the info service to be used to find image mirrors and to request image mirrors for getting datastack info.

## 7.7.2 (April 27, 2025)
- Removed node validation test from SkeletonClient.generate_bulk_skeletons_async() to significantly speed up that function. The tests will are still performed later in the pipeline.

## 7.7.1
- Added root id layer check and node validation check to SkeletonClient.generate_bulk_skeletons_async() to pull such checks as early in the process as possible. They are also performed in the server-side function associated with this function, as well as in the individual skeletonization process performed by the skeletonization workers for each individual root id.

## 7.7.0

## 7.6.3

## 7.6.2 (March 13, 2025)
- Bug fix. SWC skeletons weren't working through the skeleton client's get_bulk_skeletons().

## 7.6.1 (March 12, 2025)
- Verbose flags passed into skeleton client are now passed along to the server.

## 7.6.0 (February, 2025)
- Added tables.find() and views.find().
 Asynchronous skeleton generation and low/high priority skeleton generation (via PubSub).

## 7.5.1 (January 27, 2025)
- Skeleton client get_skeleton(), when called with a 'dict' output format request, now populates the dictionary with numpy arrays instead of Python lists.

## 7.4.3 (December 20, 2024)
- Enabled skeleton client to generate & retrieve the new V4 skeleton format (and all future skeleton versions without necessitating CAVEclient upgrades -- unless the hard-coded default version needs to be continually updated I suppose).

## 7.4.2 (December 18, 2024)
- Eliminated skeleton client skeleton_exists() issue in which passing a large number of root ids would cause a "URI too big" error.

## 7.4.1 (December 17, 2024)
- Enabled skeleton client skeleton_exists() and generate_bulk_skeletons_async() endpoints to accept a either a list or a numpy array of root ids.
- Eliminated skeleton client generate_bulk_skeletons_async() issue in which passing a large number of root ids would cause a "URI too big" error.

## 7.4.0 (December 12, 2024)
annotation module: Added support for "None", "none", etc. to remove notice_text and 
improved documentation on method

## 7.3.2 (December 10, 2024)
Dropped oldest supported numpy requirements and declared python 3.8 support

## 7.3.1 (December 5, 2024)
Improved documentation to annotation.update_table_metadata

## 7.3.0 (December 5, 2024)
Added get_minimal_covering_nodes to chunkedgraph (#274)

## 7.2.1 (December 3, 2024)
Added raw strings to avoid deprecation warning (#275)

## 7.2.0 (December 3, 2024)
Allow get_state_json to accept direct URLs (#271)

## 7.1.0 (December 3, 2024)
Added get_leaves_multiple to chunkedgraph module (#273)

## 7.0.0 (November 20, 2024)

- Simplified skeleton client interface to only accept formats of 'dict' and 'swc'
  Structure of the dictionary returned was also changed compared to previous "json" format, where the dict is flat with only one level of keys.
  Corresponding change made to MeshParty 1.18.0 allows for hydration of MeshParty Skeleton object from this dict format. 

## 6.5.0 (November 15, 2024)

- Added endpoints for bulk skeleton retrieval and querying whether a skeleton exists or not.

## 6.4.1

- Fix networkx deprecation warning.

## 6.4.0 (October 31, 2024)

- Added a CAVEclientMock function to ease the use of fully mocked CAVEclients in testing.
- Fix a bug about use of global server.
- Fix writing of local server secret to be more secure.

## 6.3.0

- Add a convenience function to get a complete L2 feature dataframe.

## 6.2.0

- Fix things so that auth will not error if the secrets directory is read-only.

## 6.1.2

- Fix query filter bug in tables interface.

## 6.1.1

- Fix warnings.

## 6.1.0

- Added support for inequality filters for numerical columns in materialization tables interface.

## 6.0.0 (October 14, 2024)

- Refactored CAVEclient internals away from a factory syntax. Most users should not notice a difference, but code that relied on specific subclient type logic may be affected.

## 5.25.0

- Added ability to suppress table warnings in client.materialize.query_table and similar methods by setting `log_warnings=False`

## 5.20.0 (April 8, 2024)

- Added generalized support for detecting server versions to provide timely exceptions to users
- Used new support to check that chunkegraph has updated version before using spatial bounds kwarg
  on client.chunkedgraph.level2_chunk_graph
- Added support for postign and getting segment properties files to client.state

## 5.18.0

- Added serialization support for pandas.index

## 5.17.3

- Minor documentation typo fix

## 5.17.2

- Bug fixes related to table_manager interface

## 5.17.1

- Bug fixes related to table_manager interface

## 5.17.0

- Fix attrs in dataframe attributes of client.materialize results to remove numpy arrays to allow concatenation of dataframes
- Added getting multiple schemas in one call to improve initialization of table_manager interface of materialization

## 5.16.1

- Bugfix on client.chunkedgrpah.level2_chunk_graph

## 5.16.0

- Added bounding box query to client.chunkedgraph.level2_chunk_graph
- Fix default materialization version client when server not advertising correctly

## 5.15.1 (Jan 18, 2024)

- minor improvements to release process

## 5.15.0 (Jan 18, 2024)

- Improved documentation with types
- Improved testing on more python versions
- Bugfixes for pyton 3.12 compatability

## 5.14.0 (November 24, 2023)

- Made automatic detection of neuroglancer versioning when constructing link shortener links

## 5.13.0 (October 26, 2023)

- Add option to get expired versions to client.materialize.get_versions

## 5.12.1 (October 16, 2023)

- Bugfixes for client.chunkedgraph.get_latest_roots

## 5.12.0 (October 16, 2023)

- Improved logic for client.chunkedgraph.get_latest_roots to work forward or backwards in time

## 5.11.0 (September 19, 2023)

- Added filter_regex_dict options to client.materialize.query_table interface

## 5.10.2 (August 16,2023)

- Fixed pyarrow support for live_live query

## 5.10.1 (August 14,2023)

- Changed random_sample argument to be an integer number of annotations rather than a floating fraction of table
- Added option to live_query

## 5.9.0 (August 14, 2023)

- Added support for native pyarrow deserialization, allowing upgrade to pyarrow version

## 5.8.0

- Allowed int64 root ids to serialize properly
- Added warning that client.materialize.tables interface is in beta

## 5.7.0

- Fix to ensure stop_layer is at least 1
- Added client.chunkedgraph.suggest_latest_roots

## 5.6.0

- Added views to client.materialize.tables interface
- Added optional argument to allow invalid root ids when querying live live, versus creating an exception

## 5.5.1

- documentation fixes on client.materialize.join_query

## 5.5.0

- added methods for different neuroglancer state formats to client.state.

## 5.4.3

- Added 'view' querying options to materialization
- Added client.materialize.tables interface
- Added client.materialize.get_tables_metadata to get all metadata in one call

## 5.2.0

- Added local caching of datastack names > server_address to simplify initialization of clients
  with servers other than global.daf-apis.com.

Cache is saved on a local file ~/.cloudvolume/secrets/cave_datastack_to_server_map.json

Cache will populate the first time caveclient.CAVEclient('my_datastack', server_address="https://my_server.com")
is called. Subsequent calls can then just be caveclient.CAVEclient('my_datastack').

## 5.1.0

- Added get_oldest_timestamp call to chunkedgraph

## 5.0.1

- Fixed bug with desired_resolution being set at the client level
  was being ignored in >5.0.0

## 5.0.0

- Added support for the new CAVE Materialization 3.0 API
  Includes support for the new materialization API, which allows for
  server side conversion of the units of position, and ensures that
  all positions are returned with the same units, even after joins.
- Added support for querying databases that were materialized without merging
  tables together. This will allow for faster materializations.
- Removed support for LiveLive query from the Materialization 2.0 API client.
  Note.. <5.0.0 clients interacting with MaterializationEngine >4.7.0 servers will
  use live live query but will doubly convert the units of position if you ask
  for a desired resolution, as the old client will also do a conversion server side.
- Fixed interaction with api version querying of servers from individual
  clients to work with verify=False. (useful for testing)
- Stored infromation from client about mapping between dataframe and table names
  and original column names.
- Added support for suffixes and select columns to be passed by dictionary rather than list
  making the selection an application of suffixes more explicit when there are collisions
  between column names in joined tables.

---

## Older Upgrade Notes

Change all select_column calls to pass dictionaries rather than lists.
Change all suffix calls to pass dictionaries rather than lists.
Advocate for your server administrator to upgrade to MaterializationEngine 4.7.0 or later,
so you can use the new MaterializationEngine 3.0 API and client.
