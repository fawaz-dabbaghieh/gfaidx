# TODO

This file tracks concrete work that has been intentionally deferred. Broader
design notes remain in `ideas.md`.

## Correctness

### Bind `.pcx` To Its Source `.pdx` And `.lnx`

Note (`.pdx` v5): `.pcx` checkpoints are cumulative sequence lengths, which do
not depend on node ids or the step encoding, so the move to locality node ids
does not by itself make an existing `.pcx` stale. The fingerprints below are
still needed to catch a `.pcx` built from different path content.

**Status:** deferred

The current `.pcx` validation checks counts and path metadata, but it does not
verify the packed path-step values or the rank-aligned node lengths that
produced its cumulative coordinates. A stale `.pcx` built from different,
same-shaped source indexes can therefore pass validation and silently emit
incorrect P/W coordinates.

Required work:

- fingerprint the ordered packed step table in `.pdx`
- fingerprint the rank-ordered `uint32` length array in `.lnx`
- store both expected fingerprints in a versioned `.pcx` header
- compare the stored source fingerprints in constant time when loading `.pcx`
- reject incompatible or legacy checkpoint indexes and use the existing
  path-prefix fallback with a warning
- add regression tests using same-sized indexes with different steps and
  different node lengths

Migration requirement:

- provide a way to fingerprint existing large `.pdx` and `.lnx` files without
  rebuilding their full indexes; a small versioned footer or an upgrade command
  should be considered

Performance constraint:

- do not hash the complete `.pdx` at every query, because that would remove the
  main performance benefit of `.pcx`

### Overlap-Aware Coordinates For De Bruijn Graphs

**Status:** deferred

Walk and path coordinates are computed by summing segment lengths from
`SeqStart`, which assumes consecutive segments do not overlap. In a de Bruijn
graph, consecutive k-mer nodes overlap by `k - 1` bases (`30M` links for
`k = 31`), so the summed length overshoots `SeqEnd`. gfaidx then warns
`W-line '...' has segment lengths beyond SeqEnd` and writes the subwalk
without coordinates. Example from `test_graphs/dbg_ecoli` (Bifrost, `KL:Z:31`),
walk `562.99687_AMP-R_CIP-S|0|562.99687.con.0002|136000|156000`:

- `SeqEnd - SeqStart`: 20,000 bp
- summed lengths of its 2,549 segments: 96,450 bp
- summed lengths minus 30 bp per link: 20,010 bp

Proposed approach: the user supplies one constant overlap for the whole graph,
for example `--overlap 30`, which covers de Bruijn graphs without per-link
CIGAR handling. Because the overlap is constant, the correction is linear in
the step rank: the start of step `i` is `prefix(i) - i * overlap`, and a
subwalk of `n` steps covers `sum(lengths) - (n - 1) * overlap` bases. Existing
`.pcx` checkpoints therefore stay valid; the correction is applied when they
are read, so no reindexing is needed.

Required work:

- add the overlap option to `get_path`, `get_subgraph`, `get_region`,
  `index_coordinates`, and the library/Python options
- apply the correction in both coordinate builders in `src/paths/walk_coords.cpp`
  (the full-slice path and the `.pcx` fast path)
- build `.cdx` tracks with the same correction, so region lookup by
  coordinate works on overlap graphs
- accept P lines whose overlaps all equal the given value, instead of
  refusing every P line with overlaps
- optionally check the given overlap against the `L` CIGARs, or default it from
  a `KL:Z:<k>` header tag as `k - 1`
- explain the 10 bp left over in the example above (trimmed walk ends, or a
  different coordinate convention in the tool that wrote the walks) before
  treating `SeqEnd` mismatches as errors
- add a small de Bruijn fixture with known coordinates to the tests

## Performance

### Index Shared Cross-Community Links Per Community

**Status:** deferred

The last `.idx` span is one gzip member holding every link between
communities. Since the region-context work, `bfs` and `--context` queries read
it once per query instead of once per visited community, but they still
decompress and scan the whole member. On large graphs this member can dominate
the cost of small queries.

Proposed approach: group the shared links by community, write each group as
its own gzip member, and index the members per community. A query would then
read only the shared links of the communities it visits.

### Reference-Mode Memory Above The Pre-Context Implementation

**Status:** deferred, not profiled

`--mode reference --context 0` writes output byte-identical to the earlier
reference mode, but peak RSS rose from about 14.5 MB to 36 MB on a 1 Mb chr22
query. The likely sources are the decompressed gzip members kept for
materialization and the in-memory link graph, but this has not been measured.

### Parallelize Path-Supported Subgraph And Region Extraction

**Status:** completed in version 1.9.4 for P/W formatting and coordinates

Version 1.9.4 parallelizes the dominant P/W phase for `get_subgraph` and
`get_region` while retaining deterministic main-thread output.

Implemented:

- `--threads` defaults to one and accepts 1 through 256 workers
- workers own independent `PathIndexReader` streams and share a frozen,
  immutable selected-node-name cache
- short records use bounded batches; chromosome-scale records remain separate
- a bounded ring preserves record order and limits in-flight output memory
- CMake `Threads::Threads` supplies portable Linux/macOS thread linkage

BFS, shared-edge construction, `.cdx` lookup, graph materialization, and the
final output writer intentionally remain serial.

Posting decoding and all-haplotype selected-step scanning were already small in
the measured workload. Parallelizing them remains deferred until new profiling
shows that either phase is a material bottleneck.

See `extraction_optimizations.md` for the design, correctness checks, and full
1/2/4/8-thread resource tables.

## Compatibility

### Allow `get_region --print_path_names` With A `.cdx` But No `.pdx`

**Status:** completed

Graphs indexed with `index_gfa --no_paths` do not have a `.pdx`, but
`index_coordinates` can still build a useful `.cdx` from rGFA `S` records.
The listing path now opens `.pdx` and `.cdx` independently, so these
`.cdx`-only coordinate tracks remain visible.

Implemented behavior:

- when both `.pdx` and `.cdx` exist, list all P/W records from `.pdx`, annotate
  tracks accelerated by `.cdx`, and retain `.cdx`-only tracks
- when only `.pdx` exists, list its P/W records and report whether on-the-fly
  coordinate lookup is available
- when only `.cdx` exists, list its coordinate tracks without requiring `.pdx`
- when neither exists, report that no path or coordinate index is available

Regression coverage:

- build a graph with `index_gfa --no_paths`
- build an rGFA S-derived `.cdx`
- verify that `get_region --print_path_names` lists the `.cdx` tracks

Implemented with the clearer `--list_coordinates` alias while retaining
`--print_path_names` for compatibility.

### Wire Up `get_region --debug_trace`

**Status:** deferred

`get_region` accepts `--debug_trace` but never reads it, so the flag has no
effect. Tracing currently works only through the `GFAIDX_DEBUG_SUBGRAPH=1`
environment variable. `get_subgraph` already passes its flag through.

## Features

### Query Indexes Stored Remotely (S3, HTTP)

**Status:** deferred, not started

Users who want a few queries on a large published graph should not have to
download the whole index first (tens of GB for an HPRC graph). gfaidx could
instead read only the bytes a query needs from an index on S3 or any HTTP
server, the way htslib reads a remote BAM with its `.bai`. Queries would be
much slower than on a local disk, but would need almost no local space.

What already fits: the `.gz` is a series of independent gzip members and the
`.idx` gives each member's offset and length, so fetching a community is one
HTTP range request (S3 `GetObject` with a `Range` header). Members are small in
the local test indexes: median 25 KB and largest 0.2 MB for Minigraph-Cactus
chr22, median 2.3 MB and largest 10 MB for HPRC v1 minigraph. The shared
member of links between communities was 15 KB for chr22, but see
[Index Shared Cross-Community Links Per Community](#index-shared-cross-community-links-per-community):
every query fetches the whole shared member, so it matters more remotely.

Why it does not work today:

- every reader opens a local file: `.ndx`, `.lnx` and `.pcx` with `mmap`,
  `.pdx` with `pread`, and `.gz`, `.idx` and `.cdx` with `ifstream`
- lookups are chains of dependent reads: a name lookup in `.ndx` and a
  coordinate lookup in `.cdx` are binary searches (about 20–30 reads one after
  another), and a region query then reads postings, then the step runs they
  point to, then node names. Each read takes microseconds locally but roughly
  10–100 ms against S3, and reads in a chain cannot overlap
- some queries make very many small reads: `--mode all` in repeats can produce
  millions of short path runs
- `IndexedGraph` serializes reader access with one mutex
  (`src/api/indexed_graph.cpp`, `reader_mutex`), because some readers keep
  `ifstream` seek state, so independent reads cannot run in parallel

Proposed approach:

- route every reader through one interface, `read_at(offset, length)` plus
  `read_many(ranges)`. The local implementation keeps `mmap`/`pread`, so local
  queries do not slow down
- add a remote implementation using HTTP range requests over libcurl, with
  presigned URLs or AWS SigV4 signing for private S3 buckets. htslib's `hFILE`
  layer already handles `https://`, `s3://` and `gs://` with credentials and
  could be used instead, at the cost of a new dependency
- keep a small local "plan" file holding everything needed to decide which
  bytes to fetch, so most remote reads are independent and can be issued in
  parallel:
  - the `.idx` and the `.ndx` community start array
  - sparse lookup tables over `.ndx` and `.cdx` (one key per 4 KB of file),
    so a name or coordinate lookup is a local search plus one range read
  - the `.pdx` header, path table and block offsets, and the `.pcx`

  Rough estimate for HPRC PGGB chr1: 0.4 MB of `.ndx` lookup table, about
  9 MB of `.pcx`, and about 80 MB of step superblock table (which could
  instead be fetched per path when needed), against about 10 GB of `.pdx`
- cache fetched blocks in memory, optionally on disk, so binary searches and
  repeated queries in one region become local
- turn `PathIndexReader::prefetch_runs`, which already collects every step
  range a query will read before reading any, into merged, parallel range
  requests instead of `posix_fadvise` hints
- make every reader use thread-safe positioned reads, so the mutex can go

Expected cost (estimate, not measured): about 4–5 rounds of parallel requests
per region query (coordinates, postings, steps and node names, community
members, lengths for `--with_coords`), so seconds per query, transferring
roughly the members and blocks the query touches.

First steps:

- try it without code changes: mount a bucket holding an index with a FUSE
  tool (`rclone mount` with its file cache, `s3fs`, or `mountpoint-s3`) and run
  queries against the mount. Check that the tool supports random reads and
  `mmap`. This measures how slow the current access pattern is and which file
  dominates
- add an option that logs every read of a query (file, offset, length, and
  which earlier read it depends on), to count round trips per query type and
  size the plan file

Open questions:

- how users name a remote index, for example `https://…/graph.gfa.gz` with
  sidecars found by appending `.ndx`, `.pdx` and so on, and how credentials
  are passed
- whether the plan file is a new sidecar published next to the index, or built
  on first use and cached locally
- where the block cache lives and how it is invalidated; the `.ndx`
  fingerprint already identifies an index build
