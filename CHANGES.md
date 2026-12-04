# Changelog

## 4.9.0 (2026-12-03)

A Windows executable. The release carries `pg_licht_mcp-windows-x86_64.zip`
beside the Linux and macOS packages: one program that needs nothing beside
it, built with MSVC and tested in CI against PostgreSQL 14 to 19. Nothing
changes on the other systems: no tool, argument or answer is different.

### Added

- **`pg_licht_mcp.exe` for Windows x86_64.** libpq, OpenSSL and libpqxx are
  linked in statically, from vcpkg at a pinned commit, and so is the C
  runtime: the program needs no PostgreSQL installation, no runtime and no
  DLL beside it. The archive holds the program, the licence, a `README.txt`
  and the notices of the libraries linked in; it is in `SHA256SUMS` and
  attested like every other asset.
  It is not signed, so Windows may ask before running it. INSTALL.md has the
  steps.
- **Where Windows differs.** The default files are
  `%APPDATA%\pg_licht\connections.ini` and `%APPDATA%\pg_licht\budgets.ini`,
  beside the `%APPDATA%\postgresql\` where libpq keeps `pgpass.conf`; `HOME`
  is not read there. The permissions of the two files are not tested, as
  libpq does not test its password file on Windows; `%APPDATA%` is closed to
  the machine's other users, open to its administrators, and roams with the
  profile. The path is read in the ANSI code page, so a profile directory
  named outside it is not found. There is no `SIGHUP`: a
  changed file is still read at the next request, known by its modification
  time and size. Standard input and output are binary, so an answer ends in
  a line feed with no carriage return. The manual has a Windows section.

### Build

- The release builds the Windows executable with `/WX` and refuses it unless
  it names its version, imports no library Windows lacks, declares ASLR with
  high entropy, DEP and Control Flow Guard in its header, and answers a
  request without a carriage return.
- CI compiles the test suite with MSVC (`windows-build`) and runs it against
  PostgreSQL 14 to 19 (`windows-pg14` to `windows-pg19`), from EnterpriseDB's
  Windows binaries, each archive pinned by SHA-256. Those carry contrib and
  nothing else, so the tests behind hypopg and the preloaded extensions skip
  there, as do the ones that need the replication and pooler rig. The pooler
  tools are compiled on Windows and not yet run there. An archive with no
  checksum is refused, and so is a command-line step that matched no test.
- `cpp/vcpkg.json` names the libraries and pins the vcpkg commit. BUILD.md
  has the Windows build; MinGW also builds the server, but is not what ships
  and is not in CI.

## 4.8.0 (2026-11-21)

PostgreSQL 19. Released on 2026-11-19, it renamed a column `subscriptionStats`
read, and the tool failed on every 19 server, subscriptions or not. Tested
against 19.0 before any change: that was the only break, and every other tool
answered, directly and through PgBouncer. This release fixes it, verifies
14 to 19 in CI, and reads what 19 adds for the questions these tools answer.

### Fixed

- **`subscriptionStats` answers on PostgreSQL 19.** 19 renamed
  `pg_stat_subscription_stats.sync_error_count` to `sync_table_error_count`,
  when sequences began to be synchronized and got a counter of their own, and
  the whole statement failed with `column "sync_error_count" does not exist`.
  `sync_error_count` stays on 19 with the table count it always carried, so a
  caller written against 15 to 18 reads the same key; `sync_table_error_count`
  and `sync_seq_error_count` are given beside it.

### Added

- **Each table, partition and index dates its own counters on 19.**
  PostgreSQL 19 records `stats_reset` per table and per index, set by
  `pg_stat_reset()` and by `pg_stat_reset_single_table_counters()`, null where
  the counters were not reset since the relation first had any. `tableStats`, `listTableStats`,
  `partitionDetails` and `duplicateIndexes` return it beside the counters it
  dates, `covered_by_stats_reset` for the covering index of a redundant one;
  and in `tableStats` the latest of the table's and its indexes' becomes
  `counters_since` wherever one is set, with `counters_since_source`
  `pg_stat_user_tables` or `pg_stat_user_indexes`: the latest, so that every
  count in the answer, the indexes' included, lies inside the window. A reset of one relation is
  what the instance-wide reading cannot see: it zeroes that table or that
  index alone, and an index with `idx_scan` 0 that was reset yesterday has
  been unused for a day, whatever the database says.
- **`replicationSlots`: why a standby skipped synchronizing a slot**, on 19:
  `slotsync_skip_reason`, `slotsync_skip_count` and `slotsync_last_skip`. A
  failover slot that is never synced looks healthy on the primary; on the
  standby this is the reason it would not be there to fail over to.
- **`progressStats`: `started_by` on vacuum and analyze**, on 19: `manual`,
  `autovacuum`, or for vacuum `autovacuum_wraparound`, the one that cannot be
  cancelled to release a lock. Before 19 it could only be read from the query
  text, which a role without `pg_read_all_stats` does not see.
- **`subscriptionStats`: the `update_deleted` conflict**, on 19, counted where
  the subscription has `retain_dead_tuples`; without it the same conflict is
  counted as `update_missing`.

### Documentation

- The manual said that `counters_since` is a lower bound because resetting
  one table moves nothing. It moves `pg_stat_database.stats_reset`, measured
  on 14, 17, 18 and 19, so every other relation's counters are dated later
  than they are: a shorter window than the truth, the side that errs towards
  keeping an index.

### Build

- CI runs the sanitizer, valgrind and pooled jobs on PostgreSQL 14 to 19, and
  the rig served to the FreeBSD clients on 19.
- clang-tidy 21, which CI installs since `ubuntu-latest` became Ubuntu 26.04,
  flags a pointer array in the payload cap whose pointers could be const;
  they are now, and CI's clang job passes again.
- The replication slot test drops its probe slot however it ends. A failed
  assertion used to leave the slot behind, and the next run on that server
  failed in two tests.

## 4.7.2 (2026-10-13)

What `explainQuery` let through, and a request the server could not survive.
`explainQuery` is the one tool that executes a statement the caller wrote, and
what it returns goes on to whoever operates the assistant. Each defect below
was reproduced on 4.7.1 before it was fixed.

### Fixed

- **`explainQuery` with `analyze` no longer runs a volatile function.** A
  read-only transaction and a plan without `ModifyTable` stop a write to a
  table, and nothing else: `SELECT pg_terminate_backend(pid)`, as a role
  holding only `pg_monitor` and `pg_read_all_data`, ended another session of
  that role and was answered `analyzed: true, read_only: true`. The functions
  a plan calls are now read from a `VERBOSE` plan, and when one of them is
  `VOLATILE` in `pg_proc` the statement is not executed: the plan comes back
  with `analyzed: false` and the functions under `volatile_functions`. Those
  with no effect outside the statement are let through, and the manual lists
  them: the ones that return a different value each time or wait (`random`,
  `clock_timestamp`, `gen_random_uuid`, `pg_sleep` and their kin), and the
  ones that only read the state of the server (the size functions, what the
  `pg_locks` view reads, the WAL positions, `currval`). **A
  statement that calls any other volatile function was analyzed through 4.7.1
  and is not now.** What the gate cannot see is in the manual: a function
  declared stable or immutable that has an effect anyway, one behind an
  operator or a cast, and what a function calls inside itself.

- **`budgets.ini` can forbid and allow functions for `analyze`.** The gate
  above reads what a function declares, and a function is `VOLATILE` unless
  someone declared otherwise, so on a database with functions of its own it
  errs both ways: a function declared `STABLE` whose body calls
  `pg_terminate_backend` is analyzed, and one that only reads is refused. Two
  keys in `[analyze]` let the operator correct it: `forbidden_functions`,
  never analyzed and reported under `forbidden_functions` in the answer, and
  `allowed_functions`, analyzed although volatile. Entries are `schema.name`
  and mean every function of that name; a name in both is forbidden. The
  refusal of a volatile function now says both ways out.

- **An error no longer quotes a value from a table.** `SELECT email::int FROM
  users` under `analyze` came back with one row's email in `detail`, because
  PostgreSQL's message for a failed cast names the value. `detail` is now
  returned only where the message is about the statement as written: a syntax
  or name error, an unsupported feature, a missing privilege, raised before
  the statement ran and not from inside a function. Any other error returns
  `sqlstate` and, new, `condition`, its standard name
  (`invalid_text_representation`), with no message.

- **Nothing is left on the connection when an explain fails.** The prepared
  statement was deallocated on the success path only, so a timeout left
  `pg_licht_explain_<pid>_<n>` behind, and a session advisory lock taken by
  the statement stayed too. Neither is undone by `ROLLBACK`. pg_licht keeps a
  connection for the next call, so both stayed for as long as it did; behind
  PgBouncer in transaction mode they stayed on a server connection that went
  back to the pool.
  The explain now runs inside a savepoint, and the statement is deallocated
  and advisory locks released in the same transaction whatever the outcome.

- **A deeply nested request no longer ends the server.** One request nested
  200,000 levels deep was a segmentation fault, and a 200 MB line was read
  whole, at 772 MB of memory. A request is now refused before it is parsed
  when it is nested deeper than 128 levels or longer than 16 MiB, with
  `-32600` and a null id, and the next request is answered.

- **A missing privilege is reported as one.** Explaining an `UPDATE` as a role
  without that privilege returned "explain failed" with an empty `sqlstate`.
  It now says which kind of error it is and why: PostgreSQL checks privileges
  for `EXPLAIN` as for the statement itself, with or without `analyze`.

- **`review-clustering` counts the updates that leave their page.** Step 5
  said "an update that is not HOT moves the row". One that changes an indexed
  column and still fits stays on its page, so `n_tup_upd - n_tup_hot_upd`
  overstates how fast a clustered order decays. The step now reads
  `n_tup_newpage_upd`, which PostgreSQL 16 and later count exactly, and names
  the old figure as an upper bound on 14 and 15.

### Changed

- **`rowScatter` says what its packing figure rests on.** In exact mode
  `rows_per_page` is `pg_class`'s `reltuples` over `relpages`, so on a bloated
  table the ratio understates the scatter. The note and the prompt say so and
  point to `tableBloat`.

- **The manual documents `application_name` and the keys passed to libpq.** A
  section that sets `application_name` replaces pg_licht's own, which tells
  apart several people behind one database role. It also says that the default
  connections file is used alone when it exists, `DATABASE_URL` unread, and
  that without `connect_timeout` an unreachable server is waited for as long
  as the operating system waits.

- **The manual says what `explainQuery` cannot be kept from**: functions run
  while planning, values confirmed by row counts or by whether a statement
  fails, and the write privilege a plain explain of a write needs.

## 4.7.1 (2026-10-11)

Three defects in the MCP layer, and two sentences that said more than is true
since 4.7.0.

### Fixed

- **A request without an id is not answered.** JSON-RPC calls it a
  notification and forbids a response; since 4.5.2 the server executed it and
  answered with `"id": null`, which no client can match to a call. Now
  `notifications/initialized` is taken as before and any other method sent
  without an id is dropped unexecuted. A request whose id is `null` has an id
  and is answered as it was.

- **A list cursor is one this server issued, or it is refused.** The decoder
  stopped at the first `=`, so a cursor with bytes after the padding was
  accepted, as was one with the padding left off or with a leading zero in
  the offset. A cursor is now accepted only when it is exactly what the
  server would have issued for that offset; anything else is `-32602`.

- **`tableIOStats` is titled "Table IO stats".** The title is derived from
  the name, and a run of capitals came out as "Table iOStats". A run is now
  kept as an acronym. No other tool's title changes.

### Changed

- **The landing page and the README say what the server returns, not what it
  reads.** `checkKey`, `explainQuery` and `rowScatter` read a table and return
  no row of it, so "It reads the catalog, not your tables" overstated. The
  heading is "It returns structure, not your rows", and the README says the
  server "answers from the catalog and the statistics views and never returns
  your rows".

## 4.7.0 (2026-10-11)

What the prompts could not answer. Seven of the twelve prompts were followed
step by step against a freshly loaded 106 GB database (PostgreSQL 18 on
FreeBSD, ZFS); this release is what they ran into.

### Added

- **`rowScatter`: what being out of physical order costs.** `tableStats`
  returns `physical_order_correlation`, which says a column is out of order
  and not what that costs. The reading that does was taken by hand: one
  city's 157,058 rows were on 140,257 pages where about 3,300 would hold
  them, and that ratio is what `CLUSTER` would gain a query reading them.
  `rowScatter` takes a table and a column. With a `value` it is exact: the
  rows that match, the distinct pages they sit on, `pages_if_packed` and
  `scatter_ratio`, reading at most `max_rows` rows and saying when that cap
  was reached. Without one it samples whole pages (`TABLESAMPLE SYSTEM`,
  about ten thousand unless `sample_percent` says otherwise) for the values
  pg_stats lists as most common, which answers which column is worth
  clustering on. At 100 percent the two forms agree to the row and the page,
  and a test holds them to it. It reads the table through `ctid` and needs
  `SELECT` on it; the exact form returns counts only, the sampled form only
  values `tableStats` already returns. A third tool that reads a table, with
  `checkKey` and `explainQuery`, and like them it returns no rows: the
  manual, `SECURITY.md` and the landing page say three where they said two.
  76 tools; a bare login role runs 59 of the 73 database tools and the
  monitoring role 67, measured again.

- **`review-clustering`, a thirteenth prompt.** Whether a table is worth
  clustering, on which columns and with what fill factor, as a sequence of
  readings: `physical_order_correlation` for which columns are out of
  order, `predicateStats` or `statementStats` for which of them queries
  filter on, `rowScatter` for what the scatter costs, the write counters for
  how fast the order decays, and `tableSize` for the space and the lock a
  `CLUSTER` takes. It asks for the fill factor to be justified by what it
  buys, since an update to an indexed column cannot stay on its page however
  much room is left. Its steps were worked out on one table.

### Fixed

- **`tableStats` and `listTableStats` return the write counters.**
  `n_tup_newpage_upd` was returned alone, and `bloat-and-vacuum-review` told
  the reader to compare it "against the update count", which was not there:
  two reviews said so in their reports, on a table where 0.6% of 7.9 million
  updates had stayed on their page. Both tools now return `n_tup_ins`,
  `n_tup_upd`, `n_tup_del` and `n_tup_hot_upd`, on every supported version,
  and the prompt names the two ratios.

- **`indexBloat` reads a GiST index.** It refused one with "pgstattuple has
  no statistics function for a gist index". There is no page-level function
  for GiST, but `pgstattuple(regclass)` reads one, and returns what a bloat
  review wants: length, live and dead tuples, free space. `WITHOUT OVERLAPS`
  keys are GiST, so on a temporal model the largest indexes in the database
  were the only ones the tool could say nothing about. The answer carries
  `source`, the function that produced it, on every access method. SP-GiST
  and BRIN are still refused, because `pgstattuple` refuses them itself --
  a test now checks that against the server -- and the message says "cannot
  read" instead of "no statistics function".

- **A statement with a typed literal is not called truncated.**
  pg_stat_statements records `DATE '2026-09-14'` as `DATE $6`: it replaces
  the string and keeps the type name, and that is not SQL. `explainQuery` by
  `queryid` answered the resulting syntax error with a hint to raise
  `track_activity_query_size`, which was not the cause. It now says what the
  statement had, shows the fragment, and says to pass the statement through
  `sql`. Recognised from the statement text, not the error message, which is
  in the server's `lc_messages`. The statement is still not rewritten.

- **`diagnose-slow-query` no longer stops at a utility statement.** After a
  bulk load or a migration the slowest statements on record are `ALTER
  TABLE`, `CREATE INDEX`, `VACUUM` and `COPY`, which have no plan; step 2
  called `explainQuery` on the first, was refused, and the prompt had nowhere
  to go. It now says to report what the statement was and how long it took,
  and to continue with the next one that can be planned. `statementStats`
  marks each statement `explainable`: false for a utility statement, true
  for one `explainQuery` will take -- one rule for both tools -- and null
  where the text is hidden. Nothing is left out of the ranking.

- **What could be installed is listed.** `listExtensions` returned the
  extensions installed and nothing else, so a plan that needed `bloom` could
  say only that it was not there. With `available: true` it also returns the
  extensions whose files are on the server and which are not created in this
  database, every entry then marked `installed` and carrying
  `default_version`. Without the argument the answer is unchanged.
  `checkPrivileges` draws the same line for the extensions pg_licht uses: a
  tool denied for a missing extension says whether it is one
  `CREATE EXTENSION` away or needs its package first.

- **`hostCapacity` can count memory the operating system has reserved.**
  Its worst case was `shared_buffers`, `work_mem` times `max_connections`
  and `maintenance_work_mem` times the autovacuum workers, against
  `host_ram_mb`. On a 32 GB server with a ZFS ARC capped at 8 GB it reported
  82% where the truth was over 100%, and nothing in the answer suggested
  looking. `host_reserved_mb` (per connection or instance, as
  `PG_LICHT_HOST_RESERVED_MB`, or the `reserved_mb` argument) declares
  memory held outside the page cache; it is added to
  `committed_worst_case` and reported as `host_reserved_bytes`, which is
  null, not zero, when nothing was declared -- and a note says what that
  leaves out.

- **`hostCapacity` reports what a hash may take.** Its arithmetic counted
  one `work_mem` per connection and its note said a query may use a multiple
  of that, without `hash_mem_multiplier`: the factor by which a hash table
  may exceed `work_mem`, 2 by default since PostgreSQL 15. One statement with
  seven hash nodes, eight workers and both settings raised by hand took a
  server down the day after a review had put its worst case at 82%. The
  setting is now among those reported, with two derived figures:
  `work_mem_times_hash_mem_multiplier_bytes`, the allowance of one hash
  table in one process, and `one_hash_node_all_processes_bytes`, that times
  `max_parallel_workers_per_gather` plus one -- about 1.2 GB for each hash in
  a plan at 64 MB, 2 and 8. `committed_worst_case` is unchanged; the two are
  beside it, and `capacity-check` reads them. Neither can see what a session
  sets for itself.

- **Statistics lost in a crash no longer read as a table nobody maintains.**
  Crash recovery discards every cumulative counter. A 73-million-row table
  vacuumed and analyzed that morning then came back from `tableStats` with
  `n_live_tup` 0 and no vacuum or analyze on record, and `counters_since`
  null: since PostgreSQL 15 a database has no reset time until somebody
  resets it, and recovery leaves none (14 stamps it with the recovery time;
  both reproduced with a `kill -9`). `counters_since` now falls back to the
  earliest reset among `pg_stat_archiver`, `pg_stat_bgwriter` and
  `pg_stat_wal`, which the same recovery resets, and
  `counters_since_source` says which view the time came from -- the
  earliest, since `pg_stat_reset_shared()` moves one of them and recovery
  all three. On `tableStats`, `duplicateIndexes` and `partitionDetails`.

  `tableStats` and `listTableStats` also say it per table:
  `cumulative_statistics_missing` is true where the catalog counts rows and
  the counters have none, with no vacuum or analyze on record. A restore and
  an upgrade leave the same picture, and so does every table on a standby,
  always, since vacuum and analyze are recorded on the primary -- measured
  on 18, and the flag is true there too. `tableStats` adds a note saying
  which of those the server is. `bloat-and-vacuum-review` reads the flag
  before calling a table neglected.

- **Sizes are no longer called "on disk".** Every size PostgreSQL reports is
  in logical bytes; on a filesystem that compresses or shares blocks with a
  snapshot the space occupied differs -- the database above occupied 68 GB on
  ZFS. `diskUsage`'s note says so, and `triage-disk-space` asks for the
  filesystem's own figure before promising what a cleanup returns, instead
  of reading WAL and temporary files as "actually on disk". The descriptions
  of `diskUsage`, `tableSize` and `listTableSizes`, and the pointers to them
  in `listTables` and `tableDetails`, say "as PostgreSQL counts it" too, and
  a test holds every description, output schema and prompt to it.

### Build

- **GitHub Actions updated**, to the versions Dependabot proposed:
  `checkout` 7.0.1, `upload-artifact` 7.0.2, `download-artifact` 8.0.2,
  `cache` 6.1.0, `upload-pages-artifact` 5.0.0, `deploy-pages` 5.0.1 and
  `vmactions/freebsd-vm` 1.5.9, each pinned to its commit.

## 4.6.0 (2026-10-03)

### Fixed

- **A request without an id read invalid memory.** The server built every
  response from `req["id"]` on a const JSON object, where a missing key is
  undefined behaviour: nlohmann dereferences the map's end. A request with no
  id -- a notification, in JSON-RPC terms, which a client may send for any
  method -- therefore read freed memory (under ASan, a heap-use-after-free in
  `send_response`). Present in every release before this one; found by the
  new JSON-RPC fuzzer within two seconds of its first run, on an
  `initialize` carrying no id. Such a request is now answered with a null id.

- **`verifyTopology` called a working route "unroutable".** A database
  section declaring `pooler =` whose name the console did not list was
  reported as an error: "no `[databases]` entry ... and no `*` fallback".
  But PgBouncer's `SHOW DATABASES` never lists a `*` fallback -- only
  explicit entries, and names a fallback has created, which it drops again
  once their pool is empty -- so the console cannot say there is none. It is now
  information when the connection works, and a warning
  naming the connection's own error when it does not. The `via_fallback`
  field, which could never be set, is gone. Found by the rig, whose PgBouncer
  has a `*` fallback, once a test happened to read the route after PgBouncer
  had dropped the name.

- **An integer argument too large for an `int` was converted anyway.**
  `statementStats` read `limit` and `explainQuery` read `timeout_ms` without
  checking the JSON type, and converting a number such as `1e80` to `int` is
  undefined behaviour. Found by an hour of the JSON-RPC fuzzer. Both now
  take their default for anything that is not an integer, as every other
  tool already did. And an integer that is one but does not fit -- a `pid`
  of 4294967297 arrived as pid 1 -- is clamped to the nearest `int`, never
  wrapped. The sanitizer builds now add `-fsanitize=float-cast-overflow`,
  which clang's `undefined` includes and GCC's does not, and
  `-fno-sanitize-recover`: by default UBSan prints its finding and carries
  on, so a test that provoked one passed.

- **A request that was valid JSON but not a valid request was answered as a
  parse error, without its id.** A `method` that is a number, a
  `protocolVersion` or a tool `name` that is not a string: `-32700` with no
  id, which a client waiting on that id never matched to its call. It is now
  `-32600` carrying the request's id; `-32700` is kept for text that is not
  JSON.

### Extension state

- **"Preloaded but not created" is told apart from "not installed".** The
  extension operations answered a library that was preloaded but whose
  extension was never created with "not installed" and a hint to add it to
  `shared_preload_libraries` -- where it already was. A measurement
  campaign in a test laboratory ran FreeBSD cells for weeks in exactly
  that state with pg_wait_sampling, giving up wait data for nothing. Now
  `waitEventProfile`, `statementKernelStats`, `predicateStats`,
  `suggestIndexes`, `statementStats` and `explainQuery` say "preloaded but not
  created in this database", with `CREATE EXTENSION` as the whole fix, and
  report `library_loaded` and `extension_created`; `checkPrivileges` gives the
  same reason.
- **`checkPrivileges` reports `extensions`**: for each of the four
  preload-backed extensions, `library_loaded`, `extension_created` and
  `functional` (its view answers a read, probed in a savepoint, with the
  reason when not), so a mismatch between them is visible in one call. A
  probe that fails for a reason of its own -- a timeout, a lock -- reports
  `functional` as null with a `probe_error`, not as false.

- **`statementKernelStats` no longer reports platform-shaped zeros.** Tests
  in a test laboratory found pg_stat_kcache's `exec_system_time` at 0.000 on
  FreeBSD and built two in-guest agents to work around it. Measured on
  PostgreSQL 18.6 with pg_stat_kcache 2.3.2: FreeBSD splits a thread's CPU
  time into user and system by sampling (~7.9 ms), so 567,895 short updates
  reported 9.0 s of user time and 0.000 s of system time, though each wrote
  WAL; and it charges a process only the I/O it did synchronously, so three
  sorts that spilled 1.08 GB of temp files reported 0.47 MB written, where
  Linux charged 257 MB. Each answer now names its `platform`, always gives
  `cpu_time_s` (user + system, exact everywhere), and outside Linux sets the
  split and the byte counts to null with the measured reason under
  `unavailable`, so a caller cannot mistake them for data. Tested against
  both a Linux and a FreeBSD server.
- **A failed query is never reported as an extension state.** The manual
  now states it, and a test holds the extension operations to it: with the
  extension's view locked by another session and a short statement
  timeout, `waitEventProfile` must answer with the timeout, as an error, and
  not as "not installed" or "not preloaded". It already behaved this way;
  the test laboratory's script did not, printing "wait sampling
  unavailable" when its own query broke.

### Testing

- **FreeBSD 14.5 and 15.1 are tested in CI, against the full Linux rig.**
  pg_licht is a client: what varies by platform is on its side, and the
  server features under test -- every extension preloaded, a standby, a
  cascade, a subscriber, split brain, a PgBouncer console -- are in the rig.
  So the rig is served on the runner and the test binary is built and run in
  a FreeBSD VM against it, with the require flags set: the extension tests
  that 4.5.1 had to skip on FreeBSD (it packages neither hypopg nor
  pg_wait_sampling for PostgreSQL 18) now run there. Rehearsed against the
  libvirt bridge first: 485 direct, 480 through PgBouncer.
- **And a FreeBSD server, for the one tool that depends on it.**
  `statementKernelStats` is the only answer that varies with the server's
  platform, and its FreeBSD side was tested by hand. The same CI job now
  starts PostgreSQL 18 in the FreeBSD VM with `pg_stat_statements` and
  `pg_stat_kcache` preloaded (`.github/scripts/freebsd-server.sh`) and runs
  the kernel-counter tests against it, required rather than skipped, so
  "null with a reason outside Linux" is checked against a real FreeBSD
  kernel on 14.5 and 15.1.
- **The Homebrew formula is built before the tag, not after.** The tap's
  formula is rewritten only once a release exists, so nothing built through
  it beforehand: the macOS release job installs the same dependencies but
  runs cmake itself. A new job takes the tap's real formula, points it at a
  tarball of the commit, and runs `brew install --build-from-source` and
  `brew test`, then checks the installed binary's version and man page. It
  runs on every pull request, and the release waits for it.
- **The extension failure paths are tested.** A coverage build through the
  rig showed 7 of the server's 320 functions never run by the suite, all of
  them extension failure paths: not preloaded, too old for a tool,
  pgstattuple missing, denied or moved while running. `ExtensionEdgeTest`
  and `NotPreloadedTest` run them, the second against the rig's subscriber,
  which preloads nothing.
- **The rig can be served.** `run-pooled-tests.sh` gains `RIG_HOST` (every
  cluster and PgBouncer also listen there, and the URLs it hands out use it;
  `0.0.0.0` for a client that substitutes its own route), `RIG_TRUST_NET`
  (the subnets the clusters trust from there; PgBouncer admits anyone who
  reaches its port, so serve the rig only on a CI runner or a private
  bridge, never a LAN address) and `RIG_SERVE` (write the tests' environment to a file and wait).
  The tests take PgBouncer's host from `POOLER_HOST`.

### Fuzzing

- **libFuzzer targets for the inputs from outside the process:**
  `fuzz_jsonrpc`, a client message through the real dispatch against a
  server whose only connections cannot be reached (so it exercises parsing,
  argument validation, sweep selection and the error paths, not a database);
  and `fuzz_connections` and `fuzz_budgets`, the two INI parsers. Built with
  `-DPGLICHT_FUZZ=ON` (clang), under ASan and UBSan, and seeded by
  `tools/fuzz-seeds.py`: every protocol method, the list methods in both
  eras, and one
  `tools/call` per tool, plain and as a sweep, from the arguments the
  reference shows. CI runs each for a minute on the clang job and uploads
  any crashing input. The parsers gain `from_ini_text` and
  `Budgets::parse_text`, so text is parsed without a file; the file paths
  keep their permission rules, and a test holds the two to the same result.

### Hardening

- **The release binaries are hardened.** CMake never applied a
  distribution's default flags, so the 4.5 binaries were PIE only because
  Debian's GCC defaults to it, had RELRO without `BIND_NOW`, and had no
  stack protector and no fortified calls -- in every deb, rpm and tarball.
  Now, each behind a check that the toolchain accepts it: PIE always,
  `-fstack-protector-strong`, `-fstack-clash-protection`, `-fcf-protection`
  (x86-64), full RELRO (`-z relro -z now`), a non-executable stack, and
  `_FORTIFY_SOURCE=3` in optimised builds without a sanitizer. The static
  libpqxx the release links is now built position-independent, which Rocky's
  gcc-toolset does not do by default.
- **Uninitialised locals start as zero in Release builds**
  (`-ftrivial-auto-var-init=zero`), so a read the code gets wrong is a
  predictable zero rather than stale stack data from an earlier call.
  Release and MinSizeRel only: never RelWithDebInfo, which CI's valgrind job
  runs, nor Debug or a sanitizer build, where it would hide the very reads
  those tools find. Measured cost: +2.6% on the server's own CPU work (3,000
  requests with no database, median of seven interleaved runs), about 25 us
  a request, against milliseconds a real call spends on the database; 12 kB
  of binary.
- **Hardening flags are checked with `-Werror`.** Apple clang accepts
  `-fstack-clash-protection` on arm64 with only "argument unused during
  compilation", so a plain check passed and the `-Werror` build failed on
  macOS -- found by CI on this release's first push.
- **`cpp/test/hardening-check.sh`** reads the binary with `readelf` and `nm`
  and fails unless all of it is there. It is a ctest in optimised builds, and
  the release workflow runs it on every Linux binary it ships, after `strip`.
  Fortified calls are required where libc is glibc: FreeBSD's libc fortifies
  C only, so a C++ binary there has none whatever the flags.

### Supply chain

- **Every GitHub Action is pinned to a commit SHA**, its version in a
  comment, and `.github/dependabot.yml` keeps the pins current. The release
  workflow publishes packages, the site and a Homebrew formula bump with
  write permissions, and a moving tag such as `actions/checkout@v4` could be
  re-pointed under it. The `actions_pinned` ctest fails on any unpinned
  `uses:`, and CI runs it.
- **Release assets carry build provenance.** Each tarball, `.deb` and `.rpm`
  is attested (`actions/attest-build-provenance`) before the release is
  created: a signed statement, kept by GitHub and logged publicly, that the
  file was built by this repository's release workflow from the tagged
  commit. `gh attestation verify <file> --repo sqlambda/pg_licht` checks a
  download against it, which tells a release asset from a file of the same
  name that came from somewhere else. INSTALL.md says how.
- **A `SHA256SUMS` file is published with every release**, covering each
  asset and the source tarball (under both names it downloads as), for a
  check that needs no GitHub CLI:
  `sha256sum -c --ignore-missing SHA256SUMS`.
- **A package's version is asserted, not trusted.** The install check for
  each `.deb` and `.rpm` compares the package's own version with what the
  installed binary reports, and on a tag both with the tag; the Homebrew job
  does the same for the formula build.
- **`SECURITY.md`**: how to report a vulnerability (GitHub's private
  reporting), and what pg_licht guarantees -- the READ ONLY transaction per
  database call, the bounded `explainQuery` exception, the pooler tools'
  fixed `SHOW` commands and the `stats_users` guard pg_licht cannot verify,
  no table rows and no held passwords returned -- with what can still reach
  the caller.

### Static analysis

- **clang-tidy runs in CI and fails on any finding**, from a checked-in
  `cpp/.clang-tidy` (`bugprone-*`, `cert-*`, `clang-analyzer-*`,
  `performance-*`, `cppcoreguidelines-pro-type-cstyle-cast`, each exclusion
  commented). Its first run reported 899 findings: 664 were locals that
  could be const (fixed, see below), 205 were three style checks, excluded
  with their reasons, and none of the other 30 was a bug:
  deliberate empty catches and one assignment-in-if now carry a `NOLINT`
  that says why, two transaction accesses clang-tidy could not prove safe
  are now guarded, `checkKey`'s type check lost a branch that duplicated its
  default, and a copy became a reference. `misc-const-correctness` is on as
  well: its 664 findings -- locals that could be `const` -- were fixed, so new
  code is held to it.

### Documented

- **The landing page says what a release now guarantees**: downloads that
  can be verified, hardened binaries, the wider test matrix (UBSan, split
  brain, FreeBSD, fuzzing, clang-tidy), the formula built on every change,
  and that a counter the platform does not measure is never a zero.
- **BUILD.md** is brought up to date with the options, checks and CI jobs
  this release adds.

### Build

- **`-Werror` is an option, `PGLICHT_WERROR`.** It was hard-coded, so a
  warning from a compiler newer than CI's failed the build for anyone
  building from source -- a Homebrew user on a new Xcode, since the formula
  builds the release tarball on the user's machine, or a FreeBSD user. It now
  defaults to on in a git checkout, where a warning can be fixed, and off in
  a source tarball; CI passes `-DPGLICHT_WERROR=ON` in every job but the one that
  builds through the Homebrew formula, which builds as a user does, so the
  zero-warning policy is unchanged where it is enforced.

- **More warnings, all clean:** `-Wnull-dereference`, `-Wformat=2`,
  `-Wimplicit-fallthrough`, `-Wold-style-cast`, `-Wnon-virtual-dtor`,
  `-Woverloaded-virtual`, `-Wcast-qual` and `-Wdouble-promotion`, plus
  `-Wuseless-cast` on GCC and `-Wextra-semi` on clang. Measured first: GCC 14
  found three casts to `std::string` of an expression that already was one,
  clang 22 found nothing new, and both found two C-style casts in the tests;
  all fixed in the same change.

## 4.5.1 (2026-09-28)

### Fixed

- **pg_licht did not link on FreeBSD.** The server starts threads -- the
  connection cache's reaper, parallel sweeps -- but the build never asked
  for the threads library. glibc 2.34+ has pthreads in libc and macOS links
  them implicitly, so neither noticed; FreeBSD keeps them in libthr, and the
  link failed on `pthread_create`. CMake now links `Threads::Threads`. With
  that, FreeBSD 14.5 (clang 21) and 15.1 (clang 19) build with no warnings
  under `-Werror`, and the full suite passes on both, directly and through
  PgBouncer, against packaged PostgreSQL 18 and PgBouncer 1.25.1.

- **The test rig assumed Linux's loopback.** A connection to 127.0.0.2
  comes from 127.0.0.1 on Linux and from 127.0.0.2 on FreeBSD, which
  `initdb`'s `pg_hba.conf` does not trust; the rig now trusts it. Where
  127.0.0.2 is not configured at all -- FreeBSD without the `lo0` alias --
  the two tests that need it skip, and the rig and the skip messages name
  the command that adds it. On Linux, which always has it, its absence
  fails the rig instead, so a broken rig cannot turn them into silent
  skips in CI.

### Documented

- **Building on FreeBSD**, in INSTALL.md: the packages, the build, and the
  loopback alias the test suite wants.

## 4.5.0 (2026-09-27)

### Added

- **Three tools for PgBouncer, the pooler in front of the database.**
  pg_licht has always run *through* PgBouncer; now it reads the pooler
  itself.
  - `poolerStatus`: per database, clients active and waiting, the longest
    current wait, and servers active, idle and logging in against the
    `pool_size` each database is allowed, with PgBouncer's averages per
    transaction, query and wait. `saturated` is true when a client is queued
    for a server, which is the pooler being the bottleneck, and `pool_mode`
    is the one in effect. The raw `SHOW POOLS`, `STATS` and `DATABASES` rows
    come beside the summary, keyed by whatever columns this PgBouncer version
    reports, and `SHOW LISTS` as totals.
  - `poolerConnections`: every client and server connection with its state,
    and counts by state (after the `database` filter, before `state` and
    `limit`).
  - `poolerConfig`: the settings that differ from PgBouncer's defaults (or
    all of them), with a literal `pattern`.

- **`kind = pgbouncer` in the connections file** names a PgBouncer admin
  console. Only the pooler tools run against it, and they run against
  nothing else, each refusal naming the reason before anything connects. A
  pooler takes `group` labels, so a group sweep can ask every pooler at once
  and skips the databases in the group (and the reverse); `instance` and
  `replication_group` describe PostgreSQL servers and are refused on it. It
  is never inferred into an instance, though a database reached through the
  same pooler shares its host and port. `listConnections` shows the kind,
  `verifyTopology` lists poolers apart from the servers it checks, and
  `checkPrivileges` counts only the tools a database can run. A call naming
  no connection goes to the first section that is not a pooler, no resources
  are listed for one, and `kind` given twice is refused.

- **Each `SHOW` is bounded by the section's `statement_timeout_ms`**, kept on
  the client side and cancelled on expiry, since the console has no
  `statement_timeout` to set. A command an older PgBouncer does not know is
  named under `unavailable` and the rest of the answer still comes back; only
  a console that answers nothing is an error, which like an absent extension
  is an answer carrying `error` and `hint`. Invalid UTF-8 a client sent as its
  `application_name` becomes U+FFFD rather than failing the call.

- **The guarantee is different for a pooler, and the documentation says
  so.** The console refuses `BEGIN` and `SET`, so no `READ ONLY` transaction
  can be opened there. The pooler tools send only `SHOW` commands fixed in
  the server, with nothing from the caller in them, and the section's user
  should be one of PgBouncer's `stats_users`, which may run `SHOW` and is
  refused `PAUSE`, `RELOAD`, `SET` and everything else. That second guard is
  the operator's: pg_licht cannot tell a stats user from an admin one without
  trying something only an admin may do. The MCP instructions, the
  manual, the README, the landing page and `llms.txt` all said every call ran
  in a read-only transaction; each now says which calls do and what guards
  the rest. The pooler tools return client addresses and application names,
  backend hosts and pool users, a new entry under "What reaches the caller";
  no statement text and no password reach the caller from the pooler.

  Found on the way, against a real PgBouncer 1.25.2: libpqxx refuses to
  connect to the console at all ("Unsupported server version; 9.0 is the
  minimum", since the console reports PgBouncer's own version), so the
  pooler tools speak to it through libpq directly.

### Fixed

- **`verifyTopology`'s reachability warning said the opposite of what it
  meant.** It read "every finding above covers only what answered:" followed
  by the connections that had *not* answered, and it was the one finding with
  an empty `name`. It is now named for its count ("3 of 9 connections
  unreached"), says "could not connect to" before the list, and says how many
  connections the other findings were checked against -- or that nothing
  could be checked, when none answered. Found on a lab registry of eight
  unreachable servers.

- **`verifyTopology` called one server reached through its own pooler two
  servers**, and reported a correct `instance` declaration as an error
  ("declare them as a replication_group instead"). It told a postmaster by
  the address it reported, and behind PgBouncer `inet_server_addr()` is the
  pooler's own hop to PostgreSQL -- `127.0.0.1` for a pooler on the
  database's machine -- so a database reached directly and through the pooler
  on the same host reported two addresses. A postmaster is now told by its
  system identifier and `pg_postmaster_start_time()`, both read from the
  server, and each connection reports its `postmaster_start_time`. A replica
  has its own postmaster and start time, so it is still caught; and a member
  on a Unix socket, which has no address, no longer leaves the question
  open. Found on a lab where the direct and pooled connections to one
  server were declared one instance, as they are. The test rig's primary
  now also listens on `127.0.0.2` to reproduce it.

- **A PgBouncer console configured as a database now says so.** A section
  with `dbname = pgbouncer` but no `kind = pgbouncer` reached libpqxx, which
  refused it with "Unsupported server version; 9.0 is the minimum" -- true,
  since the console reports PgBouncer's own version, but it named neither
  the console nor the fix. That error now carries the connection's name and
  "add kind = pgbouncer to its section", on every path that connects:
  tools, sweeps, `verifyTopology` and resources. It is not refused at
  startup, because a real database may be named `pgbouncer` -- `auth_query`
  functions often live in one -- and only connecting tells the two apart.

- **One invalid section no longer stops the server.** A section that did not
  validate -- a PgBouncer console left with an `instance` key, an unknown
  `kind` -- was fatal, so one mistake took every other connection down with
  it. It is now skipped: a line on stderr names it, `listConnections` and
  `verifyTopology` list it under `invalid` with the reason (and
  `verifyTopology` raises it as a `configuration` finding), and a call naming
  it gets the reason instead of "unknown connection". A skipped `[default]`
  stays the default, so a call naming no connection gets its reason rather
  than going quietly to another database. `pooler =` requires the section's
  own `dbname`, which the route is looked up by. What is not one
  section's still stops startup: an unreadable or malformed file, a duplicate
  header, a name reused across two axes, and a file with no usable section.

- **A startup failure reads "Configuration error:"**, not "Fatal DB Error:".
  Nothing has connected at that point -- connections open on the first call
  that needs one -- so the old label named a database no one had reached.

- **`verifyTopology` called one primary listed twice in a
  `replication_group` split brain.** The same mistake as the `instance` one
  above: two connections to one server counted as two primaries. Primaries
  are now counted by postmaster, so one server listed twice is a warning
  saying so, and split brain -- two postmasters of one lineage both taking
  writes -- is still an error. The rig now builds real split brain, a copy of
  the primary started as a primary, since the only fixture for it until now
  was the case that turned out not to be it.

- **`poolerConfig` reported defaults as changes.** PgBouncer prints
  `unix_socket_mode` in decimal and its default in octal, 511 against 0777,
  and a string compare called that a change; numbers are now compared as
  numbers. A setting with no default at all -- `conffile`, `auth_file` --
  was listed as changed on every pooler; it is returned under
  `without_default` with its value instead.

- **A pooler tool with no `connection` went to the default connection**,
  which is a database, so it was always refused while its schema said it
  "defaults to" that database. It now reads the only PgBouncer console
  configured, and with several it asks which, naming them; the schema says
  which applies.

- **`pooler = <section>` declares that a database connection goes through a
  PgBouncer console.** Nothing else in the file could say so: through the
  pooler, the server's address is the pooler's own hop. Declared, never
  inferred, and checked:
  - `verifyTopology` reads the console's `SHOW DATABASES` and reports the
    `route` beside the connection -- backend host, port and database,
    `force_user`, pool mode and size, and whether PgBouncer's `*` fallback
    routed it. A name the pooler cannot route, or routes to another database
    or port, is an error; an alias is noted; and the direct connection that
    is the same database -- one postmaster, one database, one user -- is
    named.
  - The pooler tools accept the database's name as `connection` and answer
    from its console, about its own pool, with `pooler` naming the console.
  - A per-database sweep answers that database once. The pooled member is
    skipped only when a direct member is declared the same instance,
    connects as the same user, and the console routes the pooled name to
    the direct member's database without forcing another user; the skip
    names the twin. Anything less keeps both. Guessing this from the
    configuration alone was considered and rejected, since a pooler alias or
    another user can make the two answers differ.
  - It must name a console that loaded, only a database section may carry
    it, and it may be given once; otherwise the section is skipped.

- **Editing the connections file no longer needs a restart.** It is
  watched: before each request its modification time, size and inode are
  compared with what was loaded, and a change reloads it -- the budgets file
  too. `SIGHUP` forces a reload; before, it ended the process. The new file
  is read in full first, and one that fails as a whole leaves the running
  configuration in place, reported on stderr, as `reload_error` in
  `listConnections` and as a `configuration` finding in `verifyTopology`.
  The swap happens between requests; connections whose section changed or
  went away are closed and the rest kept. The tool and resource lists
  depend on the configuration, so a reload sends
  `notifications/tools/list_changed` and `notifications/resources/list_changed`,
  and both capabilities now declare `listChanged` -- a client on the
  stateless revision is told too, and `tools/list` is cacheable for a minute
  rather than an hour, since it names connections. A file caught mid-write is
  not applied; the next request reads the finished one. A budgets file that
  disappears keeps the limits in force; one created after startup is read at
  the next start.

### Documented

- **Citus hides its shards from pg_licht.** On a worker, the shards are
  visible only to clients whose `application_name` matches
  `citus.show_shards_for_app_name_prefixes`, so every size and statistics
  tool reported a worker holding gigabytes as holding nothing. The manual
  (COMPATIBILITY) and the README give the one `ALTER ROLE` that shows them;
  pg_licht cannot set it itself, since it needs a superuser.

## 4.4.0 (2026-09-22)

### Added

- **Four tools for three extensions that keep their counters in shared
  memory**, all keyed by the same `query_id` as `statementStats`, so the four
  answers join into one explanation of a statement.
  - `waitEventProfile` reads `pg_wait_sampling`'s accumulated profile: what
    the instance has spent its time waiting on, which a single
    `currentActivity` sample cannot say. The raw profile has one row per pid,
    event and queryid and grows for as long as the server runs, so it is summed
    per event, or per `query_id` and event. Sample counts come with the
    collector's period, so they can be read as backend time. Background
    processes idling in their main loops are left out by default: on a quiet
    server they outnumbered every real sample by more than a hundred to one.
  - `statementKernelStats` reads `pg_stat_kcache`: CPU time and the bytes
    actually read from and written to storage, per statement, planning and
    execution separately. A `shared_blks_read` is a request to the kernel,
    which may answer it from its page cache; this is what came off the device.
    Read from the `pg_stat_kcache()` function, which is per queryid — the view
    of the same name is summed per database and has no queryid at all.
  - `predicateStats` reads `pg_qualstats`: which predicates filter the most
    rows, whether an index serves them, and by what factor the planner's row
    estimate missed.
  - `suggestIndexes` returns `pg_qualstats`' own index advisor's suggestions,
    each a complete `CREATE INDEX` statement that goes straight into
    `evaluateIndex`: the advisor suggests, `evaluateIndex` tests, neither
    builds anything. It needs `pg_qualstats` 2.1: before it the advisor
    returned bare strings, which would have read as suggestions with a null
    `ddl`. On PostgreSQL 14 and 15 the statement recovered for a `query_id`
    keeps its `$n` placeholders, which only 16 can plan, so values go in
    first.

  **No constant is ever returned.** `pg_qualstats` records the literal of
  every predicate it samples; neither its `constvalue` column nor its
  example-query functions are read, and a predicate reads
  `table.column op ?`. The test suite seeds a distinctive literal and fails
  if it appears anywhere in either answer.

- **Installed but not preloaded is reported, not answered empty.** All three
  extensions need `shared_preload_libraries`, and `CREATE EXTENSION` succeeds
  without it. Two then raise errors; `pg_qualstats` does not — it silently
  reports only the calling session's own predicates, an empty answer that
  looks like a real one. Each tool now refuses with the fix in its hint. The
  check works for any role: besides `shared_preload_libraries`, which only a
  superuser or `pg_read_all_settings` can read, it asks each extension's own
  settings, which declare a non-user-settable context only when the library
  was genuinely preloaded.

- `checkPrivileges` denies the four when their extension is absent, and
  when it is installed but not preloaded wherever that can be told from its
  session: always for a role that can read `shared_preload_libraries`, and
  for any other role once the library has been loaded in that backend. Before
  then it says nothing rather than guess, and the tools themselves still
  refuse. It reports `statementKernelStats` as degraded for a role without
  `pg_read_all_stats`: `pg_stat_statements` hides the queryid of other roles'
  statements, so the join to their call counts comes back null.

- **A payload cap, off by default.** With `max_kb` set in a new `[payload]`
  section of `budgets.ini`, an answer larger than it is refused with `{error,
  hint}`, the hint naming the arguments that make that tool's answer smaller
  (never its required ones, which name the object rather than shrink it), and
  for a sweep that fewer members would. It is a ceiling an operator chooses,
  not protection against loss: Claude Code moves a tool result over its own
  limit (`MAX_MCP_OUTPUT_TOKENS`, 25,000 tokens by default) into a file the
  model reads back. It shipped off because the limit is in bytes and how many
  bytes of these answers make a token has not been measured, and because at
  the 96 KB first proposed it refused fleet sweeps: `statementStats` answers
  ~19 KB a server, so a sweep of six was refused whole.

  **What it cannot help with.** With a cap set, one object that is simply large — a very wide
  table in `tableDetails`, a huge function body in `functionDetails`, a very
  large plan — has nothing to narrow, and is refused with a hint that says so
  and points at `max_kb`. Before 4.4 such an answer reached a client whose own
  limit was larger; now it reaches none until the limit is raised. Every
  schema-wide or search answer does have a way to narrow, and a test builds a
  1,000-relation, 300-schema database to hold that.

- **`pg_licht_mcp --version`** prints the version and exits.

- **`diagnose-slow-query` and `triage-active-sessions` use the new tools**
  where the extensions are installed: what a statement's time went on and
  what it waited on before reading its plan, whether a misestimate is typical
  across executions, the advisor's candidate index before `evaluateIndex`,
  and the accumulated wait profile beside the single `currentActivity`
  sample.

- **`pattern` on `listSchemas`, `listTables`, `listTableStats`,
  `listTableSizes`, `listSequences` and `listFunctions`**, a case-insensitive substring of the
  object's name, as on `listRoles`. Found by measuring every tool against the
  new guard before release: on a schema of 1,000 relations `listTables`
  answered 194 KB and `listTableStats` 294 KB, and with nothing to narrow by,
  a capped server's refusal would have been a dead end. `listSchemas` is up to
  0.7 KB a schema, which a schema-per-tenant database crosses at around 140. A test now builds such a
  schema and fails if any schema-wide tool is refused without a way to ask for
  less.

### Changed

- **`searchFunctions` leaves out PostgreSQL's own functions** in
  `pg_catalog` and `information_schema` unless `include_system` is true or
  one of those schemas is named. Measured on 18, they were 97–99% of a
  typical answer; on a real database the answer reached 126 KB, most of it
  PostgreSQL's own. A new `schema`
  argument narrows further, and a schema that does not exist is an error. The
  shape is unchanged; a search for a built-in needs the flag.

- **`partitionDetails` returns at most 100 partitions by default**, with
  `partition_count` and `partitions_truncated` beside them and `limit` to
  change it. Each partition is about 400 bytes: one real table answered 185 KB,
  and three years of daily partitions is ~430 KB. `order_by` — `name` (the
  default), `dead_tuples`, `mod_since_analyze`, `oldest_vacuum` or `size` —
  decides which are kept, since the partition autovacuum is failing is found
  by ranking rather than by name. The `DEFAULT` partition is always kept: by
  name it sorts last, exactly where a cap would cut it, and a growing default
  is what the tool exists to show.

- **An unknown command-line option is refused** with exit status 2. Through
  4.3.3 any argument other than `--config` or `--help` was taken for the
  connection string, so `--version` started a server that read stdin and
  exited silently — which looks like success.

- **Both workflows default to `permissions: contents: read`**, closing seven
  CodeQL `actions/missing-workflow-permissions` alerts. The jobs that publish
  keep the job-level grants they already declared.

### Fixed

- **`pattern` treated `_` and `%` as wildcards.** Every `pattern` is
  documented as a case-insensitive substring, and on `listRoles` and
  `serverSettings` it was `ILIKE '%x%'`, where `_` matches any character: a
  pattern of `user_` also matched `users`, and underscores are in most
  PostgreSQL names. All of them, the new ones included, are now a literal
  substring. Found by CI on this release's first run, where a test
  narrowing tenant schemas by `_42` matched every schema whenever the job's
  process id contained 42; an independent review had flagged it and it was
  wrongly waved through as consistent with the existing tools.

- **Which argument is a substring and which is full-text is now written
  down everywhere.** `pattern` (ten tools) is a literal substring;
  `web_search` (`searchTables`, `searchFunctions`, `searchEnums`) is
  full-text search, stemmed, with names split into words -- so a fragment of
  a word matches nothing there. The three `web_search` arguments had no
  description at all. Each argument now says which it is, the manual has a
  Matching section and the README a table, and the reference test fails if a
  tool taking either is missing from any of them.

- **The sanitizer and valgrind jobs skipped every extension-backed test.**
  They ran against stock `postgres:NN` service containers, which have no
  hypopg and preload nothing, so `evaluateIndex`, the `queryid` path and all
  four new tools ran only in the pooled job, never under AddressSanitizer,
  ThreadSanitizer or valgrind — while the site said the suite ran under all
  three. A step now installs the extensions into the running container,
  preloads them and restarts it, and both jobs fail rather than skip when one
  is missing. Two traps found by rehearsing it against real `postgres:14` and
  `postgres:18` containers first: `ALTER SYSTEM SET shared_preload_libraries
  = 'a,b'` sets one library named `a,b` and the postmaster will not start, and
  before 15 `ALTER SYSTEM` refuses a setting of an extension not yet loaded.

- **The manual's privilege counts were four releases stale.** It said a bare
  role runs 50 of 62 operations and a monitoring role 54, and that only the
  three row-reading tools remained for the latter. Re-measured on PostgreSQL
  18: 59 of 72 and 67 of 72, and the monitoring role also lacks
  `evaluateIndex` and replication origin progress.

## 4.3.3 (2026-09-16)

### Fixed

- **The reference page for `roleDependencies` said it takes no arguments of
  its own.** The generator files the shared arguments — `connection` and the
  sweep selectors — under one heading on the index rather than repeating them
  on sixty-eight pages, and it recognised them by name. That tool's own
  required `role` matched the sweep filter's name, so it was stripped from the
  page's Parameters section and re-listed as an argument every tool takes,
  with the filter's meaning. A reader was told a required argument did not
  exist.

  This is the same collision 4.3.2 fixed in the dispatcher and the schema
  generator, in a third place that fix did not reach, and it is the same rule
  again: a tool's own argument wins. `role` counts as the sweep filter only
  where the server publishes `replication_group` beside it, which is exactly
  where the filter exists.

  Rather than fix one name a third time, the reference test now asserts a
  general invariant: **every required argument of every tool appears on that
  tool's page.** Whatever name collides next, the build fails instead of
  publishing a page that contradicts the schema.

- **The guard 4.3.2 added is now general.** That fix recognised `role` by
  name, but this server reads five names out of a call's arguments before the
  tool sees them — `connection`, `instance`, `replication_group`, `group` and
  `role` — and any of them would have been swallowed the same way. No tool
  collides with the other four today, so nothing was broken; the guard was
  simply one name wide where the rule is five. Dispatch and the schema
  generator now both ask, per name, whether the tool declared an argument of
  its own, and a tool that did keeps it: it cannot be targeted by that
  selector, and its own description is what gets published. A tool added later
  that names an argument `group` works without anyone remembering why.

## 4.3.2 (2026-09-16)

### Fixed

- **`roleDependencies` could not be called at all.** It takes an argument named
  `role` — the role to ask about — and `role` is also the sweep filter that
  narrows a fan-out to a primary or a replica. Dispatch read every `role` as
  the filter, validated it against `primary`/`replica` and refused it before
  the tool saw it, so the tool answered nothing for any value while
  `tools/list` advertised the argument as required. It has been unusable over
  the protocol since it shipped in 4.3.0.

  The rule is now one rule, applied from both sides: **a tool's own argument
  wins.** Dispatch treats `role` as the sweep filter only for tools that do not
  declare one, reading that off the tool's own input schema; the schema
  generator no longer writes the filter's `role` over a property the tool
  declares. A tool that owns `role` cannot be narrowed by role, which the
  manual now says.

  The suite missed it because every test reached the query method directly
  rather than through a `tools/call`, and the published schema was self-
  consistent, so nothing short of a real call could see the conflict. Two tests
  close that: one calls `roleDependencies` over JSON-RPC and checks the
  argument arrives, and one drives **every** tool through dispatch with the
  arguments its reference example already carries, failing on `-32602`. The
  examples are validated against each tool's schema when the reference is
  built, so the second test costs almost nothing and covers every tool added
  from here on.

## 4.3.1 (2026-09-15)

### Added

- **`pattern` on `listConnections` and `listTopology`.** One pg_licht answers
  for a whole fleet, and the two tools that read the registry answered with all
  of it: `listConnections` returns every configured connection in one payload,
  roughly 400 bytes each, with no cursor and no cap — 59 kB at 150 connections,
  400 kB at 1,000. `pattern` is the same argument `listRoles` and
  `serverSettings` already take, a case-insensitive substring, applied here
  against the in-memory registry rather than pushed into SQL.

  It matches **labels as well as names**, which is the half a name-only filter
  would miss: `listConnections` matches the connection name and its `instance`,
  `replication_group` and `group` labels, so one group answers with the
  connections in it however they are named. `listTopology` matches each
  topology name **and** its member connection names, so "where does
  billing_prod live" and "show me the ha group" are one argument.

  A pattern that matches nothing returns an empty list rather than an error.
  The registry is configuration: asking about a connection that is not
  configured is a fair question with an empty answer.

### Fixed

- **`tableDetails` showed a disabled trigger as though it were live, and an
  invalid index as though it were usable.** Both fail in the direction that
  reads as healthy, the class 4.2.1 named. A trigger keeps its whole
  definition when it is switched off, since `ALTER TABLE ... DISABLE TRIGGER`
  changes no text, and only `tgenabled` moves; every trigger now carries
  `enabled`, one of `enabled`, `disabled`, `replica` or `always` — the last two
  being the `session_replication_role` states, which is how a trigger is off
  for the application and on for a replication apply worker. An index left
  behind by a failed `CREATE INDEX CONCURRENTLY` keeps its definition too,
  while occupying disk, being maintained on every write and never being used by
  the planner; every index now carries `valid`. `duplicateIndexes` has read
  `indisvalid` since it existed, so the two tools disagreed about the same
  index. Reported on every object rather than only the bad ones, because a
  field that appears only when something is wrong reads as fine when absent.

## 4.3.0 (2026-09-15)

Six new tools, from the twenty-four PostgreSQL catalogs this server did not
read. Each closes a question the existing tools could only get halfway to, and
one of them makes an instruction this server already gave finally executable.

Sixty-eight operations. Measured on PostgreSQL 18: a bare login role runs 56 of
them at full fidelity, a role with `pg_monitor` 63.

### Added

- **`listPartitions` and `partitionDetails`.** Nothing here read
  `pg_partitioned_table` or `pg_inherits`. `relkind = 'p'` appeared in five
  places and only ever printed the words "partitioned table", so a parent's
  children, its key, its bounds and its default partition were all invisible —
  while `tableSize`'s own description told the caller to *"measure the
  partitions"*, an instruction there was no way to follow. That is why this is
  the first item of the release: it makes existing advice executable rather than
  adding a new answer.

  `listPartitions` summarises every parent in a schema — strategy, key,
  partition count, combined rows and size, and whether a `DEFAULT` partition
  exists and how many rows it holds. It reads `reltuples` and `relpages`, which
  are catalog columns, so it opens no relation and takes no lock. Measured sizes
  are deliberately not folded in: a parent with three hundred children would be
  three hundred relation opens behind an innocent-looking call.

  `partitionDetails` carries the per-partition statistics, which is the point of
  it. **Autovacuum runs per partition**, so a parent has no vacuum state of its
  own — its `n_dead_tup` cannot move — and `bloat-and-vacuum-review` was ranking
  a relation whose counters are permanently zero while the child that had fallen
  behind went unlisted. The prompt now takes partitions from here and ranks
  those.

  Bounds are returned **verbatim, never parsed**. A bound carries whatever types
  the key columns have, so parsing one generically is not possible and a
  misparsed boundary is worse than an unparsed one. For a range parent, the
  highest upper bound against `now()` is how to see that next period's partition
  was never created — the classic overnight failure — and that is readable off
  the text.

  `default_rows` is the finding to look for: rows land in a `DEFAULT` partition
  when they match no bound, so a growing default is a missing partition that has
  not failed loudly *yet*. It is `null`, not `0`, until the default has been
  analyzed: `reltuples` is `-1` until the first `VACUUM` or `ANALYZE` and stays
  there after rows arrive, so a zero would call a filling default empty — the
  one reading the field exists to catch. `partitionDetails` does the same for
  each partition's `rows` and `size_estimate`.

  The parent's `rows` and `size_estimate` are summed over **leaf** partitions
  at any depth, and only over the ones that have been measured, with
  `leaf_partitions` and `never_analyzed` beside them. A sub-partitioned child
  has no storage of its own, so a sum over direct children leaves out every row
  a level down, and a never-analyzed leaf is not empty. The tree is walked
  through `pg_inherits` rather than `pg_partition_tree()`, which locks every
  partition it visits.

- **`roleDependencies`** — the inverse of `checkRoleAccess`. That tool answers
  whether a role may *use* an object; nothing answered what depends *on* it,
  which is the whole of

  ```
  ERROR:  role "x" cannot be dropped because some objects depend on it
  DETAIL: 4 objects in database app
  ```

  — a message that reports a count and names nothing. `by_kind` separates
  `owner`, which blocks `DROP ROLE` outright and is cleared by `REASSIGN OWNED`,
  from `acl` and `policy`, which `DROP OWNED` clears; that distinction is the
  fix, not a detail.

  `pg_shdepend` is shared across the cluster, and that cuts both ways. The count
  and the per-database breakdown cover **every** database. The names do not: an
  object id resolves only from the database it lives in, so `objects` carries
  this database and the shared catalogs while others appear as counts.
  Reporting only what is resolvable would have answered *"nothing depends on
  this role"* to somebody about to drop it.

  Every row this database can resolve carries a name. Tables, functions,
  schemas and types read as `schema.name`; every other class goes through
  PostgreSQL's own `pg_identify_object`, so a policy reads as
  `p on public.t` and a default privilege as
  `for role x in schema s on tables`. That matters most for `policy`, the
  kind `by_kind` separates out: a count with nothing to point at is the
  `DROP ROLE` error message over again.

  Reads `pg_roles`, never `pg_authid`, so a bare login role can ask. That is
  the role most likely to be asking: the one that cannot run `DROP ROLE`
  itself and wants to know what to hand the person who can.

- **`defaultPrivileges`** — `ALTER DEFAULT PRIVILEGES`, which decides what
  grants the **next** object gets. `checkRoleAccess` answers about the objects
  that exist, and a correct answer today that is wrong for tomorrow's table is
  the standing cause of "the new table is not readable and every old one is" —
  which presents as a broken grant and is a missing default. Scope `global`
  (`defaclnamespace = 0`) overrides the hard-wired defaults while per-schema
  entries are *added* to them, so two entries for one type are cumulative rather
  than conflicting, and `granted_by` is reported because a default applies only
  to objects that role creates. Naming a `schema` therefore returns that
  schema's entries **and** the global ones — both decide what the next table
  there gets — and a schema that does not exist is an error rather than an
  empty list that would read as "no defaults set".

- **`largeObjects`** — growth no size tool can see. Large objects live in a
  catalog rather than in any user relation, so `tableSize`, `listTableSizes` and
  `tableStats` are all blind to them while `diskUsage.databases` counts their
  bytes. The signature is *"the database grew and no table did"*, which
  `triage-disk-space` could not resolve: it would rank tables, find nothing, and
  stop.

  Counted and owned, **never sized**. The bytes are in `pg_largeobject`, which
  the documentation says is no longer publicly readable and directs callers away
  from, so a size is not available here and is not invented. The prompt is told
  not to propose `lo_unlink` from a count either: an object is unreferenced only
  if no column holds its oid, which the catalog cannot answer, and unlinking a
  live one loses data.

- **`replicationStats`** — the publisher side, and the only source of lag as a
  **time**. `replicationSlots` reports what a slot *retains*, in bytes;
  `subscriptionStats` cannot measure lag at all, because neither of its LSN
  columns references the publisher. So "how far behind is this replica, in
  seconds" had no answer anywhere. Serves physical standbys and logical
  subscribers alike, and both halves run on their own savepoint because they
  fail differently.

  The origin half needs the **superuser**. `pg_replication_origin_status` is
  granted to no predefined role — `pg_monitor` and `pg_read_all_stats` both
  lack it, verified on 18.6 — so a monitoring role gets complete senders and an
  error for `origins`. `checkPrivileges` reports the tool as degraded for every
  role that cannot read the view, naming which half falls short.

  It sweeps a `replication_group` — one answer per member, since each has its
  own senders — and refuses an `instance` sweep, since every database on one
  postmaster sees the same ones.

  Senders are keyed by `application_name` **plus pid**. A walreceiver's default
  `application_name` is the standby's `cluster_name`, and Debian packaging sets
  that per major rather than per host — `18/main` on every install — while
  unpackaged builds all default to `walreceiver`. Two such standbys share a
  name, and an object keyed by name alone keeps one of them, silently. The tool
  whose reason to exist is "which replica is behind" cannot be allowed to lose
  a replica.

  `replay_behind_bytes` works on a **cascading standby** too. There
  `pg_current_wal_lsn()` raises, so the gap is measured from the later of the
  WAL the standby has received and replayed — which is what a cascading
  walsender can send — rather than being null for exactly the server whose
  downstream replicas have no other byte reading.

  Two readings it states because both are routinely misread. The view is
  security-restricted **per row** rather than refused, so a role without
  `pg_read_all_stats` sees the senders exist with many columns null — which
  looks like an idle replica and is a permission answer. And the lag columns
  revert to `NULL` a short time after a standby has entirely caught up and WAL
  activity stops, so a null lag on an idle replica means caught up, while a
  non-null one there is the last measurement rather than the current state.

- **`explainQuery` and `evaluateIndex` take `settings` and `plan_as_role`.**
  4.2.1 made the mismatch visible — every `EXPLAIN` gained `SETTINGS`, so a plan
  said what environment produced it, and `hostCapacity.overrides` said what
  production uses. Neither removed it. `work_mem` alone changes the algorithm
  rather than the cost: measured on PostgreSQL 18 over 400,000 rows with
  identical statistics, one statement planned as `GroupAggregate` over a `Sort`
  at 64kB and as `HashAggregate` at 512MB.

  Three decisions carry the safety:

  `set_config(name, value, is_local := true)` rather than a built `SET LOCAL`
  string. It is a function call with bound parameters, so a value cannot escape
  into SQL text at all, and `is_local` means the setting reverts when the
  transaction ends — it cannot leak across a connection a pooler hands to
  somebody else. That is the property that made the read-only guard
  transaction-scoped rather than session-scoped, and the same reason. A test
  asserts it by planning again afterwards and requiring the setting to be gone.

  **An allowlist, not a denylist.** An arbitrary passthrough would let a caller
  turn off `default_transaction_read_only`, remove `statement_timeout`, or
  change `role` and `session_authorization` — three of this server's four safety
  properties, handed away through a convenience argument. The set that changes a
  plan is bounded and known, and every entry is `USERSET`. `enable_*` is
  admitted by prefix, because every one of them is a planner toggle by
  convention and new ones arrive most releases.

  **An unknown name is refused and nothing is planned.** Silently dropping it
  would return a plan the caller believes was built under an environment that
  was never applied — the exact failure class 4.2.1 and 4.2.2 kept correcting,
  reintroduced through the fix for it.

  `search_path` is excluded even though it changes plans, because it does so by
  changing *which objects the statement resolves to* rather than how they are
  joined; planning against a different table than the caller meant is worse than
  refusing, and the refusal says so. `plan_as_role` reads `pg_db_role_setting`
  and applies only the planner half, listing what it skipped rather than
  dropping it. A per-database entry (`ALTER ROLE ... IN DATABASE`) overrides
  the role-wide one, which is the precedence the server itself gives them; the
  entries are applied in that order so the last one applied is the one
  production runs under. Each is applied on its own savepoint: a refused value
  is reported under `skipped_from_role` and the rest still apply, rather than
  one bad entry aborting the transaction and taking the plan with it.

  `evaluateIndex` takes both for a reason of its own: its whole output is a
  before/after cost comparison, so an environment that does not match production
  makes **both halves** answer a different question.

  **Executing under `settings` is budgeted by the declared host.** `analyze`
  really runs the statement, and then `work_mem`, `hash_mem_multiplier` and the
  parallelism knobs set the footprint of something that executes. The read-only
  guard and the timeout bound what it writes and how long it runs, not what it
  allocates: `work_mem` goes to 2TB per node and `hash_mem_multiplier` to 1000,
  and one out-of-memory kill restarts every connection on the instance. So with
  explicit `settings`, `analyze` executes only if the worst case the plan's own
  memory limits permit — each sort-like node at `work_mem`, each hash node at
  `work_mem × hash_mem_multiplier`, times the processes running it — fits in a
  tenth of `host_ram_mb`, and the plan uses at most one parallel worker per four
  `host_vcpus`. With no declared capacity, no settings change is executed at
  all. Either way a refused plan is still returned, `analyzed` stays false, and
  `planning_environment.execution_budget` carries the arithmetic. Capacity comes
  from the connection, its `[instance:...]` section or the environment — never
  from a tool argument, so a caller cannot raise its own limit. `plan_as_role`
  on its own is not budgeted: it applies what that role already runs with.

  The two ratios live in an optional **`budgets.ini`** — `memory_percent` and
  `vcpus_per_worker` under `[analyze]`, 10 and 4 by default — read from
  `$PG_LICHT_BUDGETS`, beside the connections file, or
  `~/.config/pg_licht/budgets.ini`. It is strict: an unknown key or a value
  out of range stops the server at startup, and a file other users can write
  is refused, since a limit another user can edit is one they can raise.
  `execution_budget` names the values and the file they came from.

  `explain-and-fix` and `diagnose-slow-query` now plan twice and compare rather
  than noting a caveat. It is the same shape as the generic-versus-custom
  comparison they already make: two plans, one difference, and the difference is
  the answer. Where they agree, the environment is ruled *out* instead of
  carried.

- **`listPublications` reports the schemas published via `FOR TABLES IN SCHEMA`**
  (PostgreSQL 15+). The members were never missing —
  `pg_publication_tables` resolves them either way — but the *declaration* was,
  and it decides what happens next: a table created later in a published schema
  joins the publication by itself, while one added to a table-list publication
  does not. Two publications with identical members today can behave differently
  tomorrow.

- **`roleDependencies` names parameters granted with `GRANT SET ON PARAMETER`**
  (PostgreSQL 15+). Those are shared dependencies like any other grant, so the
  rows were already in the total and only the name was absent.

- **A site, and an `llms.txt` generated from the binary.** llms.txt
  (llmstxt.org) is how an agent that has not installed a tool yet learns what
  it is, and it is found by URL path — so it needs a site, and this project had
  none. The release workflow now publishes a minimal landing page, the man page
  rendered to HTML, and `llms.txt` to https://sqlambda.github.io/pg_licht/
  after each release. `llms.txt` is never written by hand:
  `tools/generate-llms-txt.py` asks the shipped binary for its version, tools
  and prompts over stdio, the same way a client does, and links each one to
  its own entry in the manual — failing if any has no entry. It drives the
  binary with a throwaway config so a developer's own connections file is
  never read. The `llms_txt` ctest runs it on every build.

  The landing page is an overview: one server for a whole fleet, read-only
  enforced by PostgreSQL rather than by convention, and exactly what can and
  cannot reach the caller. Its counts are filled in from the binary at build
  time, and every other number on it was measured — the tool listing is the
  same 135 KB with 1, 150 or 1,000 connections configured.

  Beside it, an **HTML reference**: one page per tool and per prompt, 80 in
  all, grouped by the manual's sections, in the shape of the PostgreSQL
  manual's command pages — synopsis, description, parameters with required
  and optional marked, output fields, where the answer varies, an example, and
  related tools. Prompt pages carry the full text `prompts/get` returns.
  `tools/gen-reference.py` builds it from the binary and the man page. The one
  hand-written input is `tools/reference/examples.json`, whose examples are
  **mocked** — invented values on a fictional database, nothing captured from
  a real server — and each is validated against its tool's own input and
  output schema, so a mock that drifts from its tool fails the build. Tools
  that can return values from your data are marked on their page. The
  `reference` ctest builds the whole site and checks that every tool has a
  page and every internal link and anchor resolves; `llms.txt` entries now
  link to these pages.

- **The manual says exactly what can reach the caller.** A new subsection of
  SECURITY CONSIDERATIONS, checked against the queries: pg_licht never writes
  and never returns rows from your tables, but statement text
  (`currentActivity`, `currentLocks`, `statementStats`, `explainQuery`),
  column statistics (`tableStats`, `columnHistogram`), plans, definitions as
  written, and settings such as a standby's `primary_conninfo` can carry
  values, each limited further by PostgreSQL's own permissions. No behaviour
  changes; this documents what 4.3.0 already does. Seven entries moved to the
  manual section that matches what they answer, which the reference groups by.

### Fixed

- **Tablespace comments were never readable.** `listTablespaces` read its
  description through `obj_description(oid, 'pg_tablespace')`. A tablespace is a
  **shared** object, so `COMMENT ON TABLESPACE` writes to `pg_shdescription`,
  and `obj_description()` reads `pg_description` — so every commented tablespace
  has reported `''` since the tool existed. Not null, not missing: empty, which
  reads as "no comment".

  Verified on PostgreSQL 18 before changing anything: the same tablespace gave
  `NULL` through `obj_description` and the comment through `shobj_description`.

- **Tool descriptions ran into their scope note.** Every tool's description
  gains a sentence saying where its answer varies — across databases, across
  replicas — and 65 of the 68 descriptions ended without a full stop, so a
  client read "…list for a schema A physical replica is byte-identical here".
  The note is now its own sentence. Found by the `llms.txt` generator, which
  splits descriptions into sentences.

- **The `.deb` declares what the binary needs, derived rather than written.**
  Its `Depends` was a hand-written, unversioned `libpq5` that named none of
  the C++ runtime the binary also links. CPack now runs `dpkg-shlibdeps`,
  which reads the binary's libraries and the symbols it uses: on the 4.2.2
  binary that is `libc6 (>= 2.38), libgcc-s1 (>= 4.3), libpq5 (>= 10~~),
  libstdc++6 (>= 14)`. Every libpq function called predates PostgreSQL 10, so
  Debian's own `libpq5` satisfies it — verified by installing the 4.2.2 `.deb`
  on plain Debian 13 — and the postgresql.org repository is not required.
  The RPM is unchanged and deliberately names PGDG's `libpq5`.

- **The RPM install instructions left out the repository it needs.** The package
  requires `libpq5`, which is the PostgreSQL project's own (PGDG) package, not the
  distribution's `libpq` — deliberately. INSTALL.md gave only
  `dnf install ./file.rpm`, and on a stock Rocky Linux 9 that stops with
  `nothing provides libpq5`. It now enables the PGDG repository first. Verified
  against the 4.2.2 RPM in a Rocky Linux 9 container: with the repository it
  installs `libpq5` from `pgdg-common` and runs, and where the distribution's
  `libpq` was already installed, `libpq5` replaces it.

### Compatibility

Additive except for one corrected field.

`listTablespaces.description` now returns the comment where one exists, having
previously returned `''` for every tablespace. A caller that treated empty as
"no comment" will start seeing text.

Everything else adds. `listPublications` gains `schemas` on PostgreSQL 15 and
later; `explainQuery` and `evaluateIndex` gain two optional input properties and
a `planning_environment` key that appears only when one of them is used; the six
new tools are new names. No existing tool's name or input schema changes and no
key is removed.

### Deliberately not built

`pg_seclabel`, `pg_shseclabel` and `pg_init_privs`. Security labels are
meaningful only with a label provider in use, and `init_privs` is extension
bookkeeping. Neither has an operational question behind it, which is the bar
this project sets for a new tool.

## 4.2.2 (2026-09-07)

4.2.1 was exercised against a real 617 GB cluster — 24 schemas, 3,165 tables,
723 roles — by running all twelve prompts end to end. Four tools returned
**nothing at all**, and one of them was a regression 4.2.1 had introduced hours
earlier.

The failure mode is the point. A tool whose payload exceeds the client's limit
does not return a truncated answer; it returns an empty one. So an oversized
reply is indistinguishable from an empty database, and a caller reads "no
roles", "no publications", "no schemas" and moves on. Every fix here is the
same shape: report the count, name a bounded sample, and say when the rest were
dropped.

### Fixed

- **`hostCapacity` returned nothing on a multi-tenant cluster — a 4.2.1
  regression.** That release added `overrides` from `pg_db_role_setting` and
  emitted one row per role. On a database with one login role per tenant that is
  one row per tenant: 701 rows, 105 kB, over the limit. The tool returned
  nothing and took `capacity-check` step 2 and `triage-active-sessions` step 1
  with it — both had a working answer before 4.2.1 and none after.

  It is now collapsed by `(scope, name, value)`, the only grouping that loses
  nothing: two roles with **different** values stay separate rows, and a value
  that differs from the global one is the entire reason to read this. What
  collapses is repetition. Each group carries `count`, up to five example names
  and `names_truncated`.

  Verified against the cluster that broke it: **701 rows became 9 groups**, the
  largest collapsing 688 roles into one, and all three overrides that mattered
  survived as their own rows.

  Worth recording plainly: this walked into a hazard already written down. The
  roadmap lists two unbounded payloads as known defects, and `tableStats`' own
  comment calls inlining a full histogram "the unbounded-payload mistake this
  project has already made once elsewhere". Same day, same mistake, in the
  commit that was fixing the tool.

- **`listSchemas` named every relation in every schema.** One schema held 1,816
  tables; the payload was 89 kB. Now `table_count` with up to 25 names and
  `tables_truncated`. The count is what a summary needs; `listTables` names them
  and takes one schema at a time precisely so the caller bounds its size.

- **`listPublications` inlined every member table.** A publication
  `FOR ALL TABLES` resolves through `pg_publication_tables` to every table in
  the database, so one line of DDL produces an unbounded list and nothing in the
  declaration hints at the size. Now `table_count`, up to 50 names, and
  `tables_truncated`.

- **`listRoles` returned every role.** 723 of them, 689 `client_*` with default
  attributes and no memberships, at 165 kB. Capped at 200 and **ordered so every
  role carrying a non-default attribute or a group membership comes first**, so
  the cap drops the identical crowd rather than the superusers. A new `pattern`
  argument searches by name when the role wanted falls outside the cap.

- **`serverSettings` dumped all 456 settings**, 99 kB, of which one category
  alone held 95. It now defaults to the settings that differ from their built-in
  default — the set that describes *this server* rather than PostgreSQL, which
  is the same set `EXPLAIN (SETTINGS)` reports and for the same reason.
  `all:true` restores the full dump, and `pattern` searches by name or category.

- **`idx_scan` was reported without the window it covers.** `pg_stat_reset()`
  zeroes `idx_scan` and `seq_scan` with everything else, so `idx_scan = 0` means
  "not since the reset", never "never". `stats_reset` was reported by six tools
  and by none of the six sites emitting a scan counter — the one place its
  absence changes a decision.

  This had already cost a wrong recommendation. On a database whose statistics
  were reset four days earlier the review produced *"1.91 GB reclaimable
  immediately — 0 scans, a drop candidate"*. Four days of evidence. A month-end
  report, a quarterly job and a failover path all read as zero over that window,
  and dropping a 1.9 GB index is not reversible in an afternoon.

  `duplicateIndexes` and `tableStats` now carry `counters_since`, and
  `bloat-and-vacuum-review` step 5 reads it **before** `idx_scan`, saying plainly
  that where the window is short `idx_scan = 0` is not evidence and waiting
  beats dropping. It is documented as a lower bound:
  `pg_stat_reset_single_table_counters()` zeroes one relation without moving
  `pg_stat_database.stats_reset`.

- **A missing schema read as a clean one.** An empty result from a schema-scoped
  tool had two causes that look identical and mean opposite things.
  `bloat-and-vacuum-review` defaults to `public`, and on a database that has no
  `public` schema a caller following that default got `{}` and would reasonably
  conclude the schema was clean. `listTables`, `listTableStats` and
  `listTableSizes` now check `pg_namespace` and name the missing schema, while a
  schema that exists and is empty still returns an empty answer rather than an
  error.

  One existing test asserted the old silence — `TablesUnknownSchemaReturnsEmpty`
  was pinning the defect — and is renamed and inverted.

- **An unplannable statement now says why, and whether params were applied.**
  `explainQuery` met SQLSTATE 42883 on a statement recovered from
  `pg_stat_statements`, fell through to a bare "explain failed", and gave the
  caller nothing. Supplying `params` produced the identical error with no
  indication they had been applied, so the natural next step was to retry with
  more params forever.

  The cause is the normalization rather than the statement: replacing a literal
  with `$n` strips its type, and a placeholder nothing constrains — 
  `CASE WHEN … THEN $6 ELSE $7` is the usual one — is assigned `text` when the
  statement is **parsed**, before any value is bound. No `params` argument can
  change that. The error now carries `params_supplied` and says that params
  cannot help here, along with the two things that do: inline the literals, or
  add explicit casts.

### Compatibility

Three tools change what a **default** call returns. Each previously returned
nothing on the databases affected, so every one of these is strictly more
information than before, not less.

| tool | before | after | who sees a change |
|---|---|---|---|
| `listSchemas` | every relation name per schema | `table_count` + 25 names + `tables_truncated` | any schema with more than 25 relations |
| `listPublications` | every member table | `table_count` + 50 names + `tables_truncated` | any publication with more than 50 tables |
| `listRoles` | every role | 200, attribute- and membership-carrying first | clusters with more than 200 roles |
| `serverSettings` | all settings | only those differing from the built-in default | **everyone**; `all:true` restores it |
| `hostCapacity` `overrides` | one row per role | collapsed by (scope, name, value) | anyone with per-role settings |

`serverSettings` is the one that changes on every server rather than only large
ones, which is why it takes an explicit `all` flag rather than a silent cap.

Additive alongside them: `counters_since` on `duplicateIndexes` and
`tableStats`; `pattern` on `listRoles`; `pattern` and `all` on `serverSettings`;
`params_supplied` on the 42883 error. `listTables`, `listTableStats` and
`listTableSizes` return an error object where they previously returned `{}` for
a schema that does not exist — a shape change only on an input that was already
a mistake.

## 4.2.1 (2026-09-07)

Every PostgreSQL-factual claim in the tool descriptions, the twelve prompts and
the man page, checked against `postgresql.org/docs/18` and — where the
documentation is silent — against the PostgreSQL source. Thirteen findings.
Eight were behaviour rather than prose, and six of those change a value a
caller reads.

The organising fact is that most of these were not documentation errors sitting
on top of a correct implementation. They were wrong answers with confident
names, and prose was simply the surface they were visible on. 4.2.0's audit
asked *"does every prompt read what its tools return"*; this one asks the
question underneath it — *"does every tool return what PostgreSQL says it
does"* — and the answer was no thirteen times.

**Three of the six failed in the same direction as 4.2.0's `last_vacuum`:
wrong in the way that reads as healthy.** Two million transactions of
wraparound headroom that did not exist, a memory worst case computed from
settings a role can override, and a replication slot losing its WAL described
as one holding it. That is now four occurrences across two releases, and the
common cause is not carelessness about PostgreSQL — it is that each was written
from a plausible mental model and never checked against the sentence that
defines the field. They survived review because they read correctly.

The check that catches this class is mechanical, and is now the rule for new
work: **for every field named after a catalog column, view column or GUC, quote
the documented definition beside it.**

### Fixed

- **The wraparound stop limit was off by 2,000,000 transactions, overstating
  the budget.** `varsup.c`'s `SetTransactionIdLimit()` computes

  ```c
  xidWrapLimit = oldest_datfrozenxid + (MaxTransactionId >> 1)
  xidStopLimit = xidWrapLimit - 3000000
  xidWarnLimit = xidWrapLimit - 40000000
  ```

  so the age at which a server refuses to assign new transaction ids is
  **2144483647**. `wraparoundStatus` used 2146483647 — a 1,000,000 delta
  PostgreSQL has not used for many releases — and reported two million
  transactions of headroom that do not exist.

  The warning threshold was not reported at all. It fires first, and it is what
  produces `WARNING: database "..." must be vacuumed within N transactions` in
  the log, so the one threshold an operator has usually already seen was the one
  this tool could not show them.

- **`wraparoundStatus` prescribed single-user mode. The documentation
  prescribes against it**, in as many words:

  > "contrary to what was sometimes recommended in earlier releases, it is not
  > necessary or desirable to stop the postmaster or enter single user-mode in
  > order to restore normal operation."

  A plain database-wide `VACUUM` in normal multi-user mode is the documented
  recovery, and the description now carries the two traps the docs name and it
  did not: `VACUUM FULL` requires an xid of its own and will fail, and
  `VACUUM FREEZE` does more than the minimum needed to restore service. This is
  the one finding here whose cost was an unnecessary outage rather than a wrong
  number, in the text a model reads at the moment it is deciding what to tell
  somebody at three in the morning.

- **`wal_status: unreserved` meant the opposite of what both prompts said.**
  `triage-disk-space` and `replication-slot-review` glossed it as "the slot is
  the only thing keeping that WAL". The documentation:

  > "`unreserved` means that the slot **no longer retains** the required WAL
  > files and some of them are to be removed at the next checkpoint. […] This
  > state can return to `reserved` or `extended`."

  It is the server having *stopped* retaining, one step short of `lost`. The
  direction matters most in the prompt that could least afford it: on a
  disk-space page it means the space is about to come back on its own and the
  consumer is about to break. Both prompts now also carry that the state is
  reversible, which is what decides between waiting and dropping the slot.

  `extended` was incomplete the same way — the WAL is retained "either by the
  replication slot **or by `wal_keep_size`**", so the old gloss could send
  someone hunting a slot when a GUC was the retainer.

  Both passages also replaced a derived budget with the reported one:
  `safe_wal_size` is documented as the bytes that can still be written before a
  slot is in danger of becoming `lost`, and both prompts were reconstructing it
  from WAL volume and `max_slot_wal_keep_size`. Its null is its own finding —
  `max_slot_wal_keep_size` is `-1` and nothing bounds the retention, which is
  worse than a large number rather than better.

- **"Ordinary VACUUM frees nothing back to the filesystem" was too absolute.**
  The documentation says space is not returned "(in most cases)", and `VACUUM`'s
  truncation does return empty pages at the end of a table. On a full disk that
  exception is the case worth knowing, so `triage-disk-space` now names it, and
  names `vacuum_truncate` as the reloption that disables it.

- **Statistics hidden by row-level security were indistinguishable from
  statistics never collected.** `pg_stats` is defined `WITH (security_barrier)`
  and its `WHERE` clause ends

  ```sql
  AND (c.relrowsecurity = false OR NOT row_security_active(c.oid))
  ```

  so for a role that RLS applies to the view returns **no row at all** — not a
  filtered row. Every per-column statistic in `tableStats` and the whole of
  `columnHistogram` then came back null, reading exactly like a table nobody
  has analyzed.

  This is not a corner case where RLS is the convention: on a multi-tenant
  schema it is the normal path, and three prompts now reach for these values.
  `explain-and-fix` and `diagnose-slow-query` separate skew from staleness with
  them and `plan-schema-change` picks partition boundaries off the bounds — all
  three would have concluded "never analyzed" about a table whose statistics
  the planner is actively using.

  Both tools now report `stats_hidden_by_rls`, and `columnHistogram`'s note
  says which of the three causes applies rather than listing two of them. The
  owner is exempt unless `FORCE ROW LEVEL SECURITY`, so the flag is false for
  exactly the role that does not have the problem.

- **`size_estimate` assumed an 8kB page.** It computed `relpages * 8192`.
  `pg_class.relpages` is documented as a count of pages "of size `BLCKSZ`", and
  `BLCKSZ` is a compile-time option between 1kB and 32kB. On a cluster built
  with any other page size every estimate was wrong by the ratio, silently.
  Now `relpages * current_setting('block_size')`.

- **`hostCapacity`'s worst case ignored every per-role and per-database
  override.** It multiplied `work_mem` by `max_connections`, reading `work_mem`
  from `pg_settings` — which reports the value for *this* session. An
  `ALTER ROLE app SET work_mem = '512MB'` is invisible to anyone connected as
  somebody else, so wherever the application role carries a larger `work_mem`
  the committed worst case was understated.

  `pg_db_role_setting` is that layer and nothing here read it. `overrides` now
  carries every entry with its scope — cluster, role, database or
  role-in-database — and `committed_worst_case_bytes` is computed from
  `GREATEST(global, any override)`, with `work_mem_is_overridden` saying when
  those differ. The two `work_mem_times_max_connections` fields keep the global
  value: they are named after the setting and are literally what their names
  say; `committed_worst_case` is the field that promises a worst case, so it is
  the one that had to change.

  All overrides are reported rather than only the memory ones. A
  `statement_timeout` of 0 or a `search_path` set on one role explains as much
  as a memory setting does, and none of it is visible in `pg_settings`.

- **`listExtendedStatistics` could not tell a defined statistics object from a
  built one.** `pg_statistic_ext` is the definition; `pg_statistic_ext_data` is
  the data. A `CREATE STATISTICS` that has never been `ANALYZE`d has the first
  and not the second — a catalog row, no statistics, no effect on any plan —
  and this reported it identically to a working one.

  That became load-bearing in 4.2.0, whose prompt audit added "check whether
  extended statistics exist" to `explain-and-fix` and `diagnose-slow-query`
  precisely so neither would recommend creating what was already there. Both
  then read existence as usability, and the advice came out as "statistics are
  already in place" when the correct advice was `ANALYZE`.

  Now reports `built` and `built_kinds` — which of the declared kinds were
  actually computed, since `ANALYZE` can build some and not others — and
  `built_for_inherited`, which carries `stxdinherit` on PostgreSQL 15 and later
  and is null on 14, where the question cannot arise.

- **A plan was reported without saying what environment produced it.**
  `explainQuery` plans in *this* server's session, not the one the statement
  runs in, and said nothing about the difference. `work_mem` alone changes the
  algorithm rather than the cost. Measured on PostgreSQL 18, 400,000 rows,
  identical statistics, one statement:

  ```
  work_mem = 64kB              work_mem = 512MB
    GroupAggregate               HashAggregate
      -> Sort                      -> Seq Scan on t
           -> Seq Scan on t
  ```

  Everything `explain-and-fix` reads off node types, `Sort Method` or whether a
  node spilled is then read off a plan production never runs — and the report
  gave a reader nothing to notice.

  Every `EXPLAIN` now carries `SETTINGS` — on all six paths: bare, generic,
  prepared, analyzed, and both of `evaluateIndex`'s — which names the settings
  differing from the built-in default and so names the environment the plan was
  built in. PostgreSQL 12 and later, so no gate on any supported major.

  **That half only became useful because of the fix above it.** `SETTINGS` says
  what planned the statement; `hostCapacity.overrides` says what production runs
  it with. Neither answers the question alone, which is exactly why this was
  invisible until the other existed. `explain-and-fix` and `diagnose-slow-query`
  both make the comparison a step, and both say plainly that where the executing
  role has its own `work_mem`, this plan is not the plan production gets —
  before anything else is drawn from it.

  This release reports the mismatch; it does not remove it. Planning under
  another role's settings needs a new argument and a new input schema, so it is
  the next minor release rather than a patch.

- **Multixacts had no wraparound budget, though both documents promised one.**
  The tool description and the man page both said "each age as a percentage of
  … the hard limit" while only the xid half was reported. Multixacts have the
  same three-million stop limit and the same forty-million warning, and
  members-space exhaustion is its own incident with its own ceiling.

- **`vacuum_failsafe_age` was described short, and with the wrong subject.** It
  said "autovacuum stops yielding and skips index cleanup". It is *any*
  `VACUUM`, not only autovacuum — and there is a third effect that was missing:
  the Buffer Access Strategy is disabled, so the vacuum is free to use all of
  `shared_buffers`. That is why the cache looks wrecked during a failsafe
  vacuum, a reading `bufferCacheSummary` will show and nothing else here
  explained. The default of 1.6 billion and the silent floor at 105% of
  `autovacuum_freeze_max_age` are stated too, since the effective value is not
  the configured one.

- **Five smaller claims narrowed to what the documentation supports.**
  `inactive_since` "dates the problem exactly" — except that once a slot becomes
  invalid the value is never updated again, so on an invalidated slot it dates
  the invalidation, which is precisely the slot the prompt exists for.
  `conflicting` is always null for a physical slot while `invalidation_reason` is
  set for both kinds, so the pair does not cover the same slots.
  `diskUsage` named one privilege gate and has two — `pg_ls_*` needs
  `pg_monitor`, while the tablespace and database sizes need `CREATE` on the
  tablespace or `pg_read_all_stats`, so a bare role gets the four cheap sections
  and is refused the two expensive ones, which is a partial answer that arrives
  fast and reads like a complete one. The histogram array is
  `statistics_target`**+1** entries wide. And `pgstattuple` ships no
  `pgstat*index` function for gist, spgist or brin, which is narrower and truer
  than "no function".

- **`subscriptionStats`' "no byte lag" rationale is now definitional.** It
  argued observationally that `received_lsn` and `latest_end_lsn` "track each
  other". The documented reason settles the question instead: one is the last
  WAL location **received** and the other the last one **reported back** to the
  publisher's WAL sender, so neither references the publisher's position and no
  difference between them *can* express backlog. What it expresses is feedback
  latency, bounded by the status-report interval. Stated the other way round it
  read as an empirical accident a later release might revisit. Also notes that
  both LSNs and both `last_msg_*` timestamps are null for a parallel apply
  worker, so such a row is not broken.

- **`progressStats`' description undersold its own implementation.** It has
  returned `num_dead_item_ids`, `indexes_total` and `indexes_processed` on
  PostgreSQL 17 since 4.2.0, and mentioned only blocks, tuples and
  `dead_tuple_unit` — omitting index vacuuming, which is the phase a long
  `VACUUM` usually sits in and where block counts look stalled throughout.

### Added

- **`wraparound_warn_limit`, and `xids_until_warn_limit` per database.** The
  log warning fires forty million transactions before wraparound, thirty-seven
  million before the stop, and nothing here reported it.

- **`mxid_percent_of_wraparound_limit`, `mxids_until_wraparound_limit` and
  `mxids_until_warn_limit`**, so both axes carry both budgets.

- **`hostCapacity.overrides`**, with `work_mem_effective_max_bytes` and
  `work_mem_is_overridden` beside it.

- **`stats_hidden_by_rls`** on `tableStats` and `columnHistogram`.

- **`built`, `built_kinds` and `built_for_inherited`** on
  `listExtendedStatistics`.

- **A `Settings` block on every plan**, from `EXPLAIN (SETTINGS)`.

- **`delay_time_ms` and `delay_percent`** on a running vacuum, from
  `pg_stat_progress_vacuum.delay_time` (PostgreSQL 18). The total time a vacuum
  has spent *asleep* on the cost-based delay. A throttled vacuum and a vacuum on
  a slow disk look identical in blocks scanned per second and have opposite
  fixes — raise `vacuum_cost_limit`, or buy I/O — and nothing else here told
  them apart. `bloat-and-vacuum-review` reads it before concluding autovacuum is
  too slow.

### Changed

Nothing observable, and it is recorded here because it is the reason several of
the fixes above were cheap.

- **One tool registry replacing two tables five thousand lines apart.** A tool's
  name, description, input schema and implementation lived in a JSON literal in
  `get_tools_list` and an if/else chain of 61 branches in `dispatch_tool`, with
  nothing making them agree. They did agree — verified 62/62 with no orphan on
  either side while the new table was generated from them — but a tool
  advertised and not dispatchable would have built cleanly and failed at runtime.

  They are now one table; `get_tools_list` projects over it and `dispatch_tool`
  is a map lookup. Twenty-four tools had re-typed the schema default longhand,
  where one copy differing from the rest would have been invisible; 52 of the 62
  handlers are now a single line.

- **The version gates are named.** Twenty-nine bare comparisons against
  `150000`, `160000`, `170000` and `180000`, scattered through five thousand
  lines, are one enum and one switch. `sess.has(Feature::PgStatIo)` says why the
  branch exists. Adding a new major is reading one table — and the two
  version-gated additions in this release each cost one line there rather than
  another magic number.

  This is the part of "compile a separate binary per PostgreSQL version" that is
  worth having. The rest is not: the version is a per-connection runtime fact,
  and `verifyTopology` deliberately talks to servers of several majors in one
  sweep and reports each one's version.

- **The two registries compile as their own translation units.** `server.h` was
  the whole program, so every edit recompiled everything. Measured, Release:

  | | before | after |
  |---|---|---|
  | full clean, `-j4` | 49.9s | **39.4s** |
  | touch `server.h`, `-j4` | 49.2s | **39.4s** |
  | touch `tool_defs.cpp` | — | **12.7s** |
  | touch `prompt_defs.cpp` | — | **4.4s** |

  The honest cost: a serial `-j1` clean build goes 72.3s → 78.8s, because the
  header is now parsed by four translation units instead of two. More total
  work, far less of it on the critical path.

  Verified rather than assumed: `tools/list`, `prompts/list` and
  `resources/list` are byte-identical across all three negotiated protocol
  revisions before and after each of the three refactor commits.

### Compatibility

Additive except for six corrected values, stated here rather than buried
because they are observable.

| field | before | after | who sees a change |
|---|---|---|---|
| `wraparoundStatus` `limits.wraparound_limit` | `2146483647` | `2144483647` | everyone |
| `wraparoundStatus` `xids_until_wraparound_limit` | 2,000,000 too high | correct | everyone |
| `wraparoundStatus` `xid_percent_of_wraparound_limit` | reads low | correct | everyone |
| `hostCapacity` `derived.committed_worst_case_bytes` | global `work_mem` only | largest applicable | anyone using `ALTER ROLE … SET work_mem` |
| `hostCapacity` `derived.committed_worst_case_percent_of_ram` | as above | as above | as above |
| `tableStats` / `listTableStats` `size_estimate` | `relpages * 8192` | `relpages * block_size` | non-default `BLCKSZ` builds only |

Each is a fix rather than a redefinition, on the bar §7 sets and the reasoning
4.2.0 used for `last_vacuum`: **the field is named for a documented PostgreSQL
quantity and returned a different one.** No key is removed, no type changes, and
every one of them moves a number toward what its name already claims.

Everything else is additive. No tool's name or input schema changes, and the
`Settings` block arrives inside the plan payload `explainQuery` already returned
verbatim.

## 4.2.0 (2026-09-05)

Three paths that walked the configured databases one at a time now use the
bounded worker pool 4.1.0 built, the connection cache that release added is
given a ceiling, and logical replication gains the runtime half it never had.

### Added

- **`subscriptionStats`** — the runtime state of every logical replication
  subscription in the current database. `listSubscriptions` reads
  `pg_subscription`, which is entirely static configuration: a subscription
  that is `enabled: true` and eight hours behind was indistinguishable from a
  healthy one. This reads the three sources that say otherwise —
  `pg_stat_subscription` for each worker, `pg_subscription_rel` for per-table
  sync state, and `pg_stat_subscription_stats` for the error and conflict
  counters — and answers whether the subscriber is keeping up and, if not,
  whether it is stuck copying a table or failing to apply.

  Tables that are not yet ready are listed individually; the ready ones are
  counted, because on a large subscription that list is the whole catalog and
  says nothing.

  **It reports no byte lag, deliberately.** `received_lsn` and `latest_end_lsn`
  track each other rather than the publisher: measured against a 19 MB backlog
  on a live subscriber, both sat at the same LSN and their difference was zero
  in either direction, before and after catch-up. Any field derived from them
  would read "no lag" at exactly the moment there was some. Byte lag is a
  publisher-side quantity — the slot's `confirmed_flush_lsn` against
  `pg_current_wal_lsn()` — and `replicationSlots` already reports it as
  `retained_wal_bytes`. What this tool carries instead is `msg_age_s`, which
  needs no clock agreement with the caller.

  It composes with `progressStats`: a table still copying has a worker with a
  real backend pid, and passing that pid to `progressStats` gives the byte and
  tuple counts of that exact copy. Note that `bytes_total` is zero there — a
  table sync streams from the publisher rather than reading a file of known
  size — so `bytes_percent` and `elapsed_s` are null and `bytes_processed` is
  the figure that moves.

  No role grants it. The catalog is world-readable here, so this works for a
  bare login role; `checkPrivileges` gains no entry for it and the counts move
  to 48 of 59 for a bare role and 55 of 59 for `pg_monitor`.

  Version-gated four ways: `errors` is absent entirely on PostgreSQL 14, which
  has no `pg_stat_subscription_stats`; `leader_pid` needs 16, `worker_type`
  needs 17 (below it the type is inferred from whether the worker is bound to a
  relation), and the seven `conflicts` counters need 18. An absent key means
  the server cannot answer, which is not the same as zero.

- **Every prompt was audited against what its tools actually return**, and one
  named a field that did not exist. `bloat-and-vacuum-review` said to read
  `last_vacuum` *and* `last_autovacuum`, and no payload contained the second.
  That turned out to be the tool's bug rather than the prompt's — see the
  `last_vacuum` entry under Fixed — so the field now exists and the prompt
  reads both, which is what it wanted all along.

  Six prompts gained readings the tools were already returning:

  | prompt | now reads | because |
  |---|---|---|
  | `bloat-and-vacuum-review` | `n_ins_since_vacuum`, `n_tup_newpage_upd` | ranking by dead tuples misses insert-only tables entirely, and failing HOT updates are a cause of bloat rather than a symptom of it |
  | `triage-lock-contention` | `mode`/`lock_type`, `granted`, `wait_start`, `leader_pid`, `backend_xmin`, `application_name`/`client_addr` | it concluded "the fix is in the application that left it open" without ever saying how to name that application |
  | `capacity-check` | `temp_files`/`temp_bytes`, the session counters | it computed worst-case memory and never checked whether anything actually spilled |
  | `buffer-cache-review` | `usage_counts`/`usagecount_avg`, `evictions`/`reuses` | it asked in step 5 whether the cache is being churned, using a tool that answers exactly that in step 1 |
  | `diagnose-slow-query`, `explain-and-fix` | `temp_blks_written`, `listExtendedStatistics` | the spill is already in hand from the first call, and extended statistics were recommended without checking whether any exist |

- **`explain-and-fix` was rebuilt to investigate before it proposes.** It went
  from plan to fix, and a plan is evidence rather than a verdict — a statement
  can be slow with a perfect plan because the data is cold, the table is
  bloated, or it waited instead of working.

  It had a functional bug: it told the model to call `explainQuery` with
  `analyze: true`, which is refused without a `timeout_ms`. That call errored.

  The larger gap was `params`. Supplying them decides which plan comes back —
  without them a statement carrying `$n` placeholders is planned `GENERIC_PLAN`,
  which is what a prepared statement settles on — and the *difference between
  the two plans* is the whole diagnosis for "fast when I run it by hand, slow
  from the application". The prompt now asks for that comparison in both
  directions and reads the `generic`/`analyzed` flags rather than assuming.

  It reads what `EXPLAIN (ANALYZE, BUFFERS)` was already returning and it was
  ignoring: `shared_read` against `shared_hit` (a cold cache or an oversized
  working set is a capacity answer, not a query one), `Heap Fetches` on an
  index-only scan (a stale visibility map, fixed by vacuum and not by an
  index), and time no node accounts for (it waited). It grounds all of it in
  `tableStats` — row count first, since a sequential scan of a few thousand rows
  is the right plan, then the analyze timestamps, then `most_common_vals` for
  the skew that makes one plan right for a common value and wrong for a rare
  one.

  It can now conclude that no fix is needed, which is a legitimate and often
  correct outcome. An index proposal is shaped deliberately rather than named:
  `duplicateIndexes` first because a prefix of an existing index buys nothing
  and costs writes forever, then column order (equality before range), `INCLUDE`
  for an index-only scan, a partial predicate, and the operator class where the
  default will not be used. And the report says how anyone would confirm the fix
  afterwards, which it never did.

  `triage-lock-contention` also hands off to `bloat-and-vacuum-review` when the
  chain root holds an old `backend_xmin`, since a backend blocking one wait
  chain is simultaneously stopping vacuum cluster-wide.

- **`replication-slot-review` reads the fields the tool was already
  returning.** It ranked slots by `active`, `restart_lsn` and `wal_status` and
  ignored three readings that answer questions it was otherwise estimating:
  `inactive_since` dates the problem exactly, where a slot idle for an hour and
  one idle since a deploy three weeks ago are different findings with identical
  `retained_wal_bytes`; `conflicting` and `invalidation_reason` say the server
  retired the slot rather than it merely falling behind, and `wal_removed`,
  `rows_removed`, `wal_level_insufficient` and `idle_timeout` each need a
  different fix; and the spill counters separate logical decoding that does not
  fit in `logical_decoding_work_mem` from a consumer that is simply slow.

  It also gains the state that looks like abandonment and is not. A
  subscription created with `disable_on_error` switches *itself* off the first
  time apply fails, so the symptom is an inactive slot, a disabled
  subscription, and WAL piling up behind a consumer that is neither broken nor
  gone. Dropping the slot there destroys a subscriber that was one
  `ALTER SUBSCRIPTION ENABLE` from resuming — which is why the prompt now reads
  `enabled` beside `disable_on_error` rather than treating inactive as
  abandoned.

- **`columnHistogram`**, and three points off the histogram added to
  `tableStats`. Both exist to answer one question: which real values to re-plan
  a statement with.

  `tableStats` claimed to return "the per-column `pg_stats` histograms" and
  returned everything except the histogram. It now carries `histogram_bounds`
  as `low`, `mid`, `high` and `count` — the observed minimum, median and maximum
  of the distribution. These are values that **actually occur in the column**,
  so they can be passed straight back to `explainQuery` as parameters: a plan
  built for them is a plan for real data rather than for an invented constant
  that may match nothing. Paired with `most_common_vals`, which is the other end
  of the same question, they make a test matrix — the plan for a frequent value
  against the plan for a rare one is where parameter sensitivity shows itself.

  Three points rather than the array, because the array is `statistics_target`
  wide — 101 entries by default, up to 10001 — and inlining that for every
  column of a wide table is the unbounded-payload defect this project already
  has one of.

  `columnHistogram` is the detail half, for one named column: the full bounds
  array, the MCV list with frequencies, and `statistics_target`, which says why
  the histogram is the width it is and is the knob that changes it. Two tools
  rather than a flag, on the reasoning locked for `bufferCacheSummary` and
  `bufferCacheContents` — a summary asked of every column and a detail asked
  about one have different call frequencies and different shapes.

  The two halves of a distribution are complements, not alternatives, and the
  descriptions say so: `ANALYZE` puts the most frequent values in
  `most_common_vals` and builds the histogram from **what is left**, so a value
  in the MCV list never appears in the bounds however common it is. A column
  with too few distinct values has no histogram at all, and that comes back as
  a null with the reason rather than as an empty array.

  Writing the test caught the summary and the detail disagreeing about types —
  `"1"` against `1`, because the summary reached the array through a `text[]`
  cast. Both now go through `to_jsonb`, so an integer column gives numbers in
  both and the summary compares equal to the detail it summarises.

  These return more literal column values than anything else here. `pg_stats`
  filters on `has_column_privilege`, so a role without `SELECT` on the column
  gets nulls rather than data.

  Three prompts reach for them. `explain-and-fix` uses the three points to
  decide whether the plan is stable and escalates to `columnHistogram` when it
  needs to find *where* the plan turns rather than merely that it does.
  `diagnose-slow-query` uses them to separate skew from staleness — statistics
  that are current with an estimate still wrong is a different fix from
  statistics nobody has refreshed. And `plan-schema-change` uses the full array
  for partition boundaries: choosing them without the distribution is guessing,
  the guess is usually uniform when the data is not, and a table partitioned by
  month is a table with one enormous partition wherever the traffic actually
  was. The bounds are equal-frequency, so every Nth one divides the existing
  rows evenly.

- **`checkRoleAccess`** — whether one role holds privileges on one table, view,
  sequence, function or procedure, answered by `has_table_privilege` and its
  relatives rather than reconstructed from ACLs. Role inheritance, grants to
  `PUBLIC`, ownership and superuser fold in the way the server folds them, which
  is laborious and easy to get subtly wrong by hand.

  It needs no grant of its own — those functions and the catalog are
  world-readable, so any role that can connect may ask about any other. The
  argument is `grantee` rather than `role`, because `role` is reserved
  server-wide for narrowing a sweep to a primary or a replica.

  Three things it reports rather than folds in, because folding them in would
  produce a confident wrong answer:

  - **Schema `USAGE` and database `CONNECT` come back beside the object
    privileges.** `SELECT` on a table is inert without `USAGE` on its schema,
    and the error names the *table*, which sends people to the wrong object.
  - **Column-level grants are listed when the table-level answer is no**, so a
    partial yes does not read as a flat no.
  - **Row-level security is not considered by `has_table_privilege` at all.** A
    true can still return zero rows. The `row_level_security` block carries
    whether RLS is on, whether it is *forced*, whether this particular role is
    subject to it, and every policy with whether it applies — because the owner
    is exempt unless forced, which is why checking as the owner proves nothing
    about anyone else.

  A routine name reports every overload with its signature and
  `security_definer`. A missing role and a missing object are both answers
  rather than errors.

  Measured against a purpose-built rig while writing it, and one result
  corrected the design: `has_table_privilege` **does** honour `rolinherit`, so a
  `NOINHERIT` member of a granted group gets `false` even though the privilege
  is one `SET ROLE` away. A false is therefore "not right now" rather than
  "never", and `role.inherits` and `role.member_of` are returned so the two can
  be told apart.

- **`diskUsage`, and `triage-disk-space` to go with it.** "The disk is filling"
  is the classic night page and was the one alert with no prompt — but a prompt
  alone would have been unexecutable, because answering it normally means `df`
  and this server speaks only SQL.

  It turns out almost all of it *is* reachable: `pg_ls_waldir()`,
  `pg_ls_archive_statusdir()`, `pg_ls_tmpdir()` and `pg_ls_logdir()` return
  names and sizes, and `pg_tablespace_size()` and `pg_database_size()` cover the
  data. So `diskUsage` reports WAL size and file count, the archive backlog,
  temp files on disk right now, the log directory, and sizes per tablespace and
  per database across the whole cluster — with no shell on the server.

  **What is genuinely unreachable is the headroom.** PostgreSQL exposes no
  function for total or free space, so the tool says what is consuming space and
  how it divides, never how much is left, and says so in its own payload rather
  than letting a caller assume otherwise.

  Two findings it makes available that were previously invisible here. A
  climbing `.ready` count in the archive status is a failing `archive_command`
  retaining every segment it has not archived — **indistinguishable from an
  abandoned replication slot by WAL size alone**, and a completely different
  fix. And a tablespace carries its location, so the database that is growing
  and the volume that is full need not be the same device; on a real server this
  showed a tablespace and the log directory on two volumes neither of which was
  `pg_default`.

  Each section runs on its own savepoint, because they fail independently and
  for ordinary reasons: `pg_ls_logdir()` *raises* rather than returning empty
  when `logging_collector` is off, and a role short of `pg_monitor` is refused
  the `pg_ls_*` family outright. One refusal returns an error in that key and
  leaves the rest answered.

  What it costs, measured: the four directory sections are 0.7 ms together, and
  the tablespace and database sizes are the whole cost — 314 ms for the complete
  call against a cluster of roughly a terabyte, where a bare `databaseSize` is
  already 163 ms. They walk the tree and `stat()` every segment, so they scale
  with **file count rather than bytes**, and the two overlap:
  `pg_tablespace_size(pg_default)` covers the same subtree the per-database
  sizes do. They are kept separate anyway because they answer different
  questions — which *volume* is full against which *database* grew — and
  deriving one from the other is wrong wherever a relation lives in a
  non-default tablespace. Nothing is read, no relation is opened and no lock is
  taken; it is metadata, not I/O. But those figures were measured with directory
  entries warm in the page cache, and a filling disk is exactly when they are
  not, so `statement_timeout` bounding the call matters — the failure mode is a
  timeout that names itself rather than a hang.

  The prompt ranks what can be freed by reversibility and leads with what makes
  the obvious response wrong: `VACUUM FULL` needs free space equal to the table
  and its indexes *before* it releases any, and holds an `AccessExclusiveLock`
  throughout — so it is not a disk-full action, and saying that is more useful
  than proposing it.

- **`wraparoundStatus` carries the runbook that would otherwise have been a
  prompt.** Wraparound is a single tool call, so the reasoning belongs in the
  description where it is read at the moment of the call rather than in a
  thirteenth prompt. It now separates the two alarms — past
  `autovacuum_freeze_max_age` is loud maintenance working as designed, while
  approaching the wraparound limit ends in a server refusing writes — and states
  the fact that makes most responses to that alert fail: **nothing can be frozen
  past the oldest transaction still visible to something**, so more workers and
  a manual `VACUUM FREEZE` achieve nothing while the horizon is held. It names
  the four holders, including the one this server cannot see —
  `pg_prepared_xacts`, invisible in `pg_stat_activity` and the answer whenever
  nothing else explains it.

- **`triage-active-sessions`, for a server running more sessions at once than
  it has cores.** Two things it establishes before anything else, because both
  are routinely assumed instead.

  **`active` does not mean on-CPU.** `pg_stat_activity` calls a backend active
  while it is executing a statement, and a backend waiting on a lock, on a disk
  read or on a parallel sibling is executing a statement. Fifty active sessions
  of which forty-five are lock waits is one blocker and a queue, not a shortage
  of cores. Only backends with no wait event compete for CPU, and that is the
  number compared against the core count — after parallel workers are collapsed
  into their leaders via `leader_pid`, since one query with four workers is five
  rows and one unit of user concurrency.

  The split by `wait_event_type` then decides which investigation this actually
  is, and hands off: locks to `triage-lock-contention`, I/O to
  `buffer-cache-review`, IPC back to the parallelism settings, LWLock to the
  write path.

  **High concurrency is usually a symptom.** Sessions in flight is arrival rate
  multiplied by duration, so it rises when statements get slower even though
  nothing about the load changed. Where the server really is CPU-bound,
  `statementStats` says which term moved: more calls is growth and a capacity
  answer, the same calls taking longer is a regression that belongs to
  `diagnose-slow-query`. A plan that flipped, statistics gone stale, a table
  that bloated or a working set that outgrew the cache all present as a load
  problem and none of them is one — and the prompt says plainly that a
  connection pooler bounds the damage without making any statement faster.

  `capacity-check` flags `max_parallel_workers_per_gather` as the setting that
  lets one query oversubscribe a machine; this is where that consequence is
  observed, and the two now name each other.

- **`check-role-access`, a tenth prompt.** Whether a role can use a table,
  view, function or procedure — and, separately, which rows it then sees.

  Access is a chain of gates and the first failure is the whole answer, so the
  prompt walks them in order rather than reporting an object ACL and stopping.
  The gate people miss is `USAGE` on the schema, because `SELECT` on the table
  is inert without it and the resulting error names the *table*, sending
  everyone to the wrong object. It also covers the cases where a grant map
  answers a different question than it appears to: `PUBLIC` is a grantee like
  any other, `EXECUTE` is granted to `PUBLIC` by default on every new function,
  an owner holds everything implicitly and need not appear at all, and a
  `NOINHERIT` member holds a role's privileges only after `SET ROLE` — which
  application code almost never issues, so a grant that looks present is absent
  in practice.

  **Row-level security is treated as a second gate, opening only after the
  grants have already said yes.** That ordering is the point: RLS enabled with
  no applicable permissive policy is deny-all, so every grant checks out,
  `has_table_privilege` says yes, and the table returns nothing — the state
  nobody can explain. The owner bypasses RLS unless `FORCE ROW LEVEL SECURITY`
  is set, which is why checking as the owner proves nothing about anyone else;
  permissive policies OR together while restrictive ones AND, so one
  restrictive policy vetoes everything; and `USING` gates reads while
  `WITH CHECK` gates writes, so reading a row you cannot write back is normal
  rather than broken.

  Views and functions each redirect whose privileges apply: a view's base
  tables are read as the *view owner*, unless `security_invoker` (PostgreSQL 15
  and later) flips it to the caller and brings base-table grants and policies
  back into play; a `SECURITY DEFINER` function runs its body as the owner, so
  `EXECUTE` on it is effectively a grant of whatever the body can do.

  The prompt leads with `checkRoleAccess` rather than reconstructing the answer,
  and the manual walk below it is how a verdict becomes something an operator
  can act on: which gate said no, or what a yes does not cover.

  `checkPrivileges` is unrelated despite the name and now says so: that tool
  reports which of *this server's operations* the *connecting* role can run.

- **`diagnose-deadlock`, a ninth prompt.** A deadlock is over before anyone
  reads about it: PostgreSQL detects the cycle, kills a transaction and
  releases the other, so the pids in the log no longer exist and the live lock
  views describe a server that has moved on. `triage-lock-contention` follows a
  wait chain you can still see and is the wrong tool for it, which is why this
  is a separate prompt rather than a branch of that one.

  It reconstructs the deadlock from the log entry plus the schema. The lock
  kind in the report already names the shape — `ShareLock on transaction N` is
  a row-ordering problem, `ExclusiveLock on tuple` is a queue for one row, a
  relation lock means DDL was in the cycle — and the statements alone do not
  show the lock footprint: a foreign key locks the parent row the statement
  never names, a trigger runs statements the log never shows, and the plan
  decides the order rows are locked, so an index scan against a sequential scan
  is enough to start a deadlock that was not happening last week.

  It ranks fixes as consistent acquisition order, then a smaller lock
  footprint, then a shorter transaction, and says plainly that
  `deadlock_timeout` is not a fix — it changes when the cycle is detected,
  never whether it forms — and that a retry loop is a mitigation that hides an
  ordering bug rather than fixing one.

  Recurrence escalates in three stages, and in each of them the statement
  merely *appearing* in a view is the finding, before any counter is read.
  Still in `statementStats` on a cluster that is evicting means it runs often
  enough to survive eviction, which is exactly what a deadlock needs — so
  `info.dealloc` has to be read first, because it decides what presence means.
  Absence settles nothing: evicted, reset, or never tracked are three different
  things and the prompt asks which were ruled out. Present in
  `currentActivity` means it is running now, so the next occurrence can be
  watched rather than the last one inferred. Live and slow earns
  `currentLocks`, because a deadlock is a wait chain that closed into a loop
  and the chains forming now are the same edges caught before the last one
  joined up — at which point `triage-lock-contention` takes over.

- **`listSubscriptions` returns five more of the columns it can already read.**
  `stream`, `disable_on_error`, `origin`, `run_as_owner` and `failover` were
  omitted; it returned 6 of the 17 publicly-readable `pg_subscription` columns.
  `disable_on_error` in particular changes how an apply error count should be
  read. Version-gated the same way, and `subconninfo` remains excluded — the
  catalog revokes that one column from `public` and grants the other
  seventeen, so selecting it would fail for any non-superuser as well as
  exposing a password.

### Fixed

- **`last_vacuum` did not mean `last_vacuum`.** `tableStats` and
  `listTableStats` returned `GREATEST(last_vacuum, last_autovacuum)` under the
  name `last_vacuum`, and the same for analyze. The four
  `pg_stat_user_tables` timestamps are now four fields with the catalog's own
  names and meanings.

  The merge collapsed the one distinction those columns exist to draw. A recent
  `last_autovacuum` says autovacuum is reaching the table; a recent
  `last_vacuum` beside a null `last_autovacuum` says the opposite — somebody is
  keeping the table alive by hand and the cron job is hiding the finding rather
  than being it. Merged, both read as "vacuumed recently", and *"is autovacuum
  keeping up"* is the question these tools exist to answer.

  Measured on a real database while fixing it: a table reporting
  `last_analyze: 2026-09-04T03:30:30` under 4.1.1 reports
  `last_analyze: null, last_autoanalyze: 2026-09-04T03:30:30` now. Nobody had
  ever run `ANALYZE` on it; the old shape said otherwise.

  `estimated_from` stays the latest of all four. That merge is correct and
  unchanged: it dates `relpages` and `reltuples`, which any of the four
  refreshes equally.

- **`verifyTopology` no longer walks the registry one server at a time.** It
  opened one connection per configured database sequentially, which made the
  one tool whose entire job is to touch every server the slowest thing in the
  server. Measured against twelve unreachable hosts at the five-second sweep
  connect timeout: **60.1s before, 5.0s after** — one timeout rather than
  twelve. The cost scaled with the registry, so a 400-database configuration
  spent roughly half an hour on a call that reads as cheap.

  Only the observing is parallel. Every conclusion the tool draws comes from
  comparing members against each other, so the comparison passes still run
  sequentially over results held in configuration order, and the payload is
  byte-identical to 4.1.1's.

- **`role:` is no longer a serial pre-pass in front of a parallel sweep.**
  Filtering a sweep by observed role costs one connect per member before the
  tool's own, and that loop sat directly in front of the worker pool without
  using it. On twelve members with no topology labels to collapse, adding
  `role: "primary"` took the same call from **5.0s to 60.1s**; it is now 5.0s
  either way.

  This is the call an operator makes during a failover, when they can least
  afford to wait. Every member is still probed even when only the primary is
  wanted — stopping at the first would hide split brain — and the ordering of
  `matched`, of the skip reasons and of the split-brain note is unchanged.

- **The connection cache is bounded.** It held one idle connection per database
  touched, evicted only by the sixty-second idle timer, so a single sweep of a
  large registry left one open socket per member for a full minute. macOS ships
  a 256 file-descriptor limit, so this did not present as slowness: the members
  that ran after the limit was reached reported connect failures, which read as
  an unreachable fleet rather than a local resource limit.

  At most 32 idle connections are now held, the least recently released being
  dropped first. An ordinary registry never reaches the cap and nothing about
  its behaviour changes; past it the cache reconnects, which is what every
  release before 4.1.0 did.

### Compatibility

Additive except for one corrected field, and that exception is stated here
rather than buried, because it is observable.

`tableStats` and `listTableStats` change what `last_vacuum` and `last_analyze`
contain. Both previously carried the later of the manual and automatic
timestamp; each now carries the manual one, with `last_autovacuum` and
`last_autoanalyze` added beside them. A caller reading `last_vacuum` will start
seeing null for any table only autovacuum has touched.

This is shipped as a fix rather than held for a major version because the field
was not doing what its name says: it is named for a `pg_stat_user_tables`
column and returned something else, in the direction that reads as healthy. No
other tool ever merged them — `wraparoundStatus` has always reported both — so
the change also removes a disagreement between two tools about the same two
catalog columns.

Everything else is additive. No tool's name or input schema changes,
`listSubscriptions` gains keys, and every other payload is byte-identical to
4.1.1's. The performance work is timing and resource behaviour only.


## 4.1.1 (2026-09-04)

A compatibility fix for the output format 4.0.0 introduced, and the escape
hatch that release should have shipped with.

### Fixed

- **Every client gets a text block again, by default.** 4.0.0 sent
  `structuredContent` *instead of* `content` to any client that negotiated MCP
  revision `2025-06-18` or later, on the reasoning that sending both serialises
  the same payload twice and a client feeding results into a model's context
  may inject both — doubling the tokens on every call. The compatibility the
  spec's "send both" advice protects was assumed to be covered by the
  negotiated revision: a client that cannot read `structuredContent` would not
  ask for a revision that has it.

  **That assumption was wrong, and a first-party client disproved it on the
  first day.** Claude Code negotiates `2025-06-18` and reads `content`, so
  every tool call came back looking empty — reported as *"the content was
  missing from the response object"*. A client can advertise a revision it does
  not fully implement, and this server cannot tell.

  The default is now what the specification advises. The single-format
  behaviour is opt-in:

  ```
  PG_LICHT_STRUCTURED_ONLY=1
  ```

  The token saving is real — 27–46% on a typical call — but it is not worth a
  silently empty answer, and only an operator who has confirmed their client
  reads structured content can know it is safe. That is the right way round for
  a switch whose failure mode is a result that looks like nothing at all.

- **The mitigation documented in 4.0.0 was unreachable.** CHANGES, the README
  and the man page all said that a client advertising `2025-06-18` while
  reading only `content` could be pinned to `2025-03-26`. There is no such
  setting: `claude mcp add` offers transport, environment, headers and scope,
  and no protocol version — the revision is chosen by the client's MCP library.
  Documenting a workaround nobody can apply was worse than the original
  decision. It is corrected wherever it appeared, and replaced with a switch
  that works:

  ```
  PG_LICHT_MAX_PROTOCOL=2025-03-26
  ```

  `initialize` answers with the requested revision only when this server will
  speak it, so trimming that list is how an operator forces an older response
  shape from the server side, without the client offering any way to ask.

- **An unsupported revision is answered with the highest this server speaks,
  not the oldest.** The fallback was hardcoded to `2024-11-05`, so capping at
  `2025-03-26` and being asked for `2025-06-18` dropped all the way to
  `2024-11-05` — costing the client the annotations and titles it could have
  used. The specification says to answer with another revision the server
  supports; the highest one is the useful choice.

### Notes

- `PG_LICHT_MAX_PROTOCOL` governs the `initialize` handshake. The stateless
  revision carries its version per request in `_meta` and is not negotiated, so
  a client using it is unaffected by the cap — which is why the default change
  above matters more: it covers both eras.
- Both switches are read once per process. A server that changed its wire shape
  mid-session would be worse than one that cannot, so they are deliberately not
  reloadable.
- A new `protocol_compat` ctest pins the whole contract end to end against the
  real binary: which client gets a text block, what each switch does, and that
  a nonsense cap is ignored rather than leaving nothing to negotiate. It needs
  no database, because `listConnections` answers from the registry.

## 4.1.0 (2026-09-03)

Latency and startup, for registries of remote databases. No tool's name, input
schema or payload shape changed; nothing needs a configuration edit. But this
is a minor rather than a patch because the way pg_licht uses your servers
changes: it now holds connections open between calls, and a sweep opens
several at once.

The motivation was a Mac driving thirty databases over a VPN, where a tool call
answered in one millisecond of server time took the better part of a second.
Measured from the server's own log, one call was: connect, authenticate,
`BEGIN`, the read-only guard, a second round trip to set the statement ceiling,
the query, `ROLLBACK`, disconnect. Four of those are round trips before the
query, and the connect was paid again for the very next call to the same
database.

### Startup no longer touches the network

- **The constructor does not connect.** It parsed and validated the registry
  and then opened the default connection to prove it worked. That was one round
  trip to a remote database before the client could do anything, and it was
  fatal: an unreachable default aborted the constructor, `main` reported
  `Fatal DB Error`, and the server did not start — so a registry of thirty
  databases was unusable in its entirety because one of them sat behind a VPN
  that happened to be down.

  A malformed conninfo still fails at startup, because the registry is still
  parsed there. Only *reachability* moved to the first call that needs it,
  which is where it belongs: reachability is a property of the moment, not of
  startup.

- **`resources/list` does not connect either.** It enumerated schemas, which
  meant one connection per configured connection, sequentially, on a call
  clients make eagerly. Measured against a registry with one live database and
  three unroutable hosts: **it was still hanging after 75 seconds; it now
  returns in 0.00 s having opened no connection at all.** The schema list is
  still addressable — `pglicht://{conn}/schemas` returns it — but only when
  something reads it, and `pglicht://{conn}/schema/{schema}` was already a
  published template.

### Connections are reused

- **A connection is held between calls and closed after 60 seconds idle.**
  Measured: ten tool calls used to open ten connections and close ten; they now
  open **one**. Against a local socket that was free; against a remote database
  the connect, TLS handshake and authentication were most of what a call spent,
  repeated milliseconds later for the next call to the same database.

  The cache holds **only idle connections**: acquiring removes the entry,
  releasing puts it back with a timestamp. That is what makes the reaper thread
  safe without an in-use flag and without a race to get wrong — a connection
  being used by a call is not in the map, so the reaper cannot see it. It is
  keyed on the connection *name*, and every registry entry carries its own
  user, so a reused connection never crosses identities.

  A cached socket can be dead by the time the next call wants it —
  `idle_session_timeout`, a restart, a NAT table that forgot. There is no way
  to know but to use it, so a failure discards it and retries once. The retry
  is safe because nothing of the caller's has run at that point: only `BEGIN`
  and the setup batch, neither of which is anything to replay.

  The reaper thread is joined on shutdown rather than detached. A detached
  thread racing `PQfinish` against process exit is the classic source of an
  intermittent crash nobody reproduces by hand.

  **What to expect operationally:** idle connections belonging to pg_licht now
  appear in `pg_stat_activity` for up to a minute after use, one per connection
  you have configured and actually called.

### Sweeps run their members concurrently

- **A fan-out sweep visits up to 16 members at once**, where it visited them
  one at a time. On a thirteen-member replication group — a primary and a dozen
  replicas — measured **449 ms sequential against 91 ms, in a single round**.
  The width is sized so an ordinary production group finishes in one round.

  Concurrency is safe here in a way it would not be generally: sweep members
  are *distinct servers* by definition, and a group sweep already collapses
  members that would answer identically, so the width is spread one connection
  per machine rather than piled onto one.

  **The payload is byte-identical to the sequential version.** Results are
  written to fixed slots rather than appended, so members stay in configuration
  order however they finish. Two tests assert it, each running the sweep twice,
  because a reordering race would not show every time.

  Two pieces of state had to move to be per-thread: the last observed role and
  the last applied statement timeout were process-wide statics. Left shared,
  a parallel sweep would have attributed one member's role to another —
  silently, and precisely during a failover, which is when the tool is used.

### One fewer round trip on every call

- **The statement ceiling rides in the setup batch.** It was
  `SELECT set_config('statement_timeout', $1, true)` in a round trip of its
  own, because a parameterised statement cannot be batched with others in one
  `PQexec`. The value is an `int` this server computes — from the config file
  or from `explainQuery`'s own validated argument, never a string a caller
  supplies — so `SET LOCAL` with the number written out is exactly as safe and
  rides along with the read-only guard. Per call: **five application round
  trips become four**, which is a fifth of what a call spends once a pooler has
  removed the connect.

  Visible in `pg_stat_statements` as a `SET LOCAL statement_timeout` utility
  entry where there used to be a normalised `SELECT set_config(...)`.

### Notes

- Running pg_licht behind a connection pooler remains supported and tested, and
  is worth doing for remote databases even with reuse: the pooler amortises TLS
  across processes and survives restarts. See the man page.
- Verified on PostgreSQL 14 through 18, directly and through a transaction-mode
  pooler, and under AddressSanitizer, UndefinedBehaviorSanitizer and
  ThreadSanitizer.

## 4.0.0 (2026-09-02)

A breaking release, and the first since 3.0.0. It closes the roadmap: the
statistics split, structured output, and the resources and prompts that were
waiting on both. No configuration file needs an edit, and the connection
registry and CLI flags are untouched.

Two themes. The first is **volatility** — separating what changes only on DDL
from what changes continuously, which is what makes the sweep classification
correct and makes resources possible at all. The second is **one format per
client**: a client that negotiated `2025-06-18` now receives `structuredContent`
and no text block, which cuts 27–46% off the bytes of a typical call.

The reason for the break is not the fields. `listTables`, `searchTables` and
`tableDetails` each returned two unrelated kinds of thing in one payload — the
shape of an object, which changes when someone issues DDL, and readings taken
off it, which change continuously — and that made all three
`per_server: true` in the sweep classification. A `replication_group` sweep of
`tableDetails` therefore re-ran the entire structural payload (columns,
constraints, triggers, policies, view definitions) once per replica to get
byte-identical results back. Structure is replicated verbatim by definition;
only the counters legitimately differ. Splitting the tools is what lets the
classification be correct, and the classification is keyed on tool *name*, so
no argument or flag could have fixed it.

### Breaking

- **`listTables`, `searchTables` and `tableDetails` return structure only.**
  Every reading moved out. Where each field went:

  | field | was on | now on |
  |---|---|---|
  | `rows` | all three | `tableStats`, `listTableStats` |
  | `size` | `listTables`, `searchTables` (from `relpages`) | `tableStats`, `listTableStats` as **`size_estimate`** |
  | `size`, `indexes_size` | `tableDetails` (measured) | `tableSize` |
  | `seq_scan`, `idx_scan` | all three | `tableStats`, `listTableStats` |
  | `n_live_tup`, `n_dead_tup` | all three | `tableStats`, `listTableStats` |
  | `n_mod_since_analyze`, `n_ins_since_vacuum` | all three | `tableStats`, `listTableStats` |
  | `last_vacuum`, `last_analyze` | all three | `tableStats`, `listTableStats` |
  | `n_tup_newpage_upd`, `last_seq_scan` (16+) | all three | `tableStats`, `listTableStats` |
  | `columns.*.null_frac`, `avg_width`, `n_distinct`, `physical_order_correlation`, `most_common_vals`, `most_common_freqs` | `tableDetails` | `tableStats` |
  | `indexes.*.index_uses`, `last_use` | `tableDetails` | `tableStats` |
  | `indexes.*.size` | `tableDetails` | `tableSize` |
  | `toast.size`, `toast.index_size` | `tableDetails` | `tableSize` |

  `toast.name` stays on `tableDetails`, so it still answers whether a table
  stores anything out of line. `reloptions` stays: it is DDL.

- **`size` is now `size_estimate` on the statistics tools, and it is not the
  same number.** It is `relpages * 8192`, which is only as fresh as the last
  vacuum or analyze — on a table that has doubled since, it is half the truth.
  The rename is deliberate: the old field had the same name in `listTables`
  (estimated) and `tableDetails` (measured), and callers had no way to tell.
  An `estimated_from` timestamp now carries the reading that produced it, and
  `tableSize` is where a measured number comes from.

- **`tableDetails` no longer returns sampled column values.**
  `most_common_vals` is literal data out of the column — on a customers table,
  customer names — and it was returned by the tool an agent calls most often
  to inspect structure, which the README describes as querying the catalog
  "to inspect the structure (lower risk to leak data)". It is now on
  `tableStats` alone, and that tool's description says what it contains.

- **Every tool payload is a JSON object.** `structuredContent` may only be an
  object, so two shapes that were legal before are not any more:

  - **`listConnections` returns `{connections: [...]}`** and **`currentLocks`
    returns `{locks: [...]}`**, where both previously returned a bare array.
    This is the same fix, for the same reason, that 3.0.0 applied to
    `statementStats`.
  - **An empty result is `{}`, not `null`.** Any tool whose query matched no
    rows previously returned JSON `null`. Beyond being unrepresentable as
    structured content, `{}` is the better answer: `null` reads as "the tool
    failed", `{}` says "nothing there".

### Output format

- **A client that negotiated `2025-06-18` or later receives `structuredContent`
  and no `content` text block.** A client on an earlier revision receives the
  text block and no `structuredContent`. Never both.

  The spec suggests serving both for backwards compatibility, and this
  deliberately does not. Sending both serialises the same payload twice in one
  response, and a client that feeds tool results into a model's context may
  inject both — doubling the tokens on every call. The compatibility that
  suggestion protects is already covered by the negotiated revision: a client
  that cannot read `structuredContent` does not ask for a revision that has it.
  This is the rule 3.2.0 settled on for `annotations` and `title` — a
  protocol-revision feature reaches only a client that negotiated the revision
  defining it.

  If you have a client that advertises `2025-06-18` but only reads `content`,
  see 4.1.1: this was the wrong default, and the mitigation originally
  documented here — "pin it to `2025-03-26`" — was not something a client could
  be made to do.

- **The text block is serialised compactly.** It was pretty-printed with
  two-space indentation, which measured 18–39% of the payload across real
  catalog reads and which no consumer reads — every one parses the text as
  JSON. Combined with dropping the duplicate block, a modern client's wire
  bytes fall by 27–46%:

  | call | 3.2.1 | 4.0.0 | saved |
  |---|---:|---:|---:|
  | `listTables pg_catalog` | 163,225 B | 88,312 B | 45.9% |
  | `tableDetails pg_catalog.pg_class` | 8,656 B | 5,158 B | 40.4% |
  | `listTableStats pg_catalog` | 58,502 B | 40,040 B | 31.6% |
  | `listFunctions pg_catalog` | 1,126,238 B | 819,030 B | 27.3% |

- **Errors stay a text block in both eras.** `structuredContent` is the format
  for a tool's answer; an error is a message about why there is no answer, and
  the spec pairs `isError` with `content`.

- **`outputSchema` is declared for all 58 tools**, to clients that negotiated
  `2025-06-18`. The schemas are deliberately permissive — they type the keys
  that are unconditional, mark nothing `required`, and allow additional
  properties. This is the design, not a shortcut: payloads here are
  version-conditional (`tableStats` gains two fields on PostgreSQL 16), every
  tool may answer `{error, hint}` when an extension is absent, and a client
  that validates against a schema turns any drift into a failed call. A schema
  that can describe but never reject is the only safe kind here. A test walks
  real payloads from 35 tools against their declared schema on every run, which
  already caught one wrong type before release.

### Caching hints and pagination

Both are required or supported by revision `2026-07-28` and were previously
absent. Both are gated on `resultType: "complete"` — that is, on the modern
era — for the same reason `resultType` itself is.

- **`ttlMs` and `cacheScope`** now accompany every result the caching utility
  names as cacheable: `server/discover`, `tools/list`, `prompts/list`,
  `resources/list`, `resources/templates/list` and `resources/read`. The spec
  says a client SHOULD treat a result with no `ttlMs` as immediately stale, so
  their absence meant **`tools/list` — about 93 kB once 58 tools carry
  descriptions, annotations, titles and output schemas — was re-fetched
  whenever a client needed the tool list.** That payload is entirely static,
  and it grew in this release.

  | result | `ttlMs` | `cacheScope` |
  |---|---:|---|
  | `server/discover` | 1 h | `public` |
  | `tools/list` | 1 h | `private` |
  | `prompts/list` | 1 h | `public` |
  | `resources/templates/list` | 1 h | `public` |
  | `resources/list` | 1 min | `private` |
  | `resources/read` | 1 min | `private` |

  An hour for anything compiled in or read from the config at startup: none of
  it can change while the process lives, and no `listChanged` capability is
  declared, so there is no mechanism by which it could. A minute for anything
  read from a live catalog — structure changes only on DDL, which is the
  premise of serving it as a resource, but DDL does happen.

  `tools/list` is `private` rather than `public` for two independent reasons.
  Its content varies by negotiated revision (`annotations`, `title` and
  `outputSchema` are each gated) while the cache key is the method and its
  params, and the revision travels in `_meta`; and the `connection` property
  description carries the operator's configured default connection name.
  Neither belongs in a cache a shared gateway may serve to another caller. A
  private cache still gives the calling client the full benefit, which is where
  the saving actually lands.

- **Pagination** (`cursor` in, `nextCursor` out) on `tools/list`,
  `prompts/list`, `resources/list` and `resources/templates/list`. An invalid
  cursor is rejected with `-32602`.

  The page size is deliberately larger than any list this server currently
  produces, so **nothing is truncated for a client that ignores `nextCursor`**
  — 58 tools, 8 prompts and 5 templates are each a single page. The list that
  can genuinely outgrow a page is `resources/list`, which is connections ×
  schemas, and that is the case pagination exists for. Cursors are opaque and
  stable.

### New: resources, prompts and completions

These were blocked on the statistics split, and are the reason it went first.
Before it, `listTables` and `tableDetails` carried `n_dead_tup`, `last_vacuum`
and `idx_scan` — serving them as documents would have invited a client to pin a
number that moves under it.

- **Resources** (`resources/list`, `resources/templates/list`,
  `resources/read`) serve structure as documents under a per-connection URI
  scheme:

  ```
  pglicht://{conn}/schemas
  pglicht://{conn}/schema/{schema}
  pglicht://{conn}/schema/{schema}/table/{table}
  pglicht://{conn}/schema/{schema}/{functions,enums,types}
  pglicht://{conn}/server/{roles,extensions,settings}
  ```

  `resources/list` is bounded: it enumerates connections and their schemas, and
  exposes tables, functions, enums and types through templates instead — a
  database with 10 000 tables would otherwise produce a 10 000-entry response
  on a call clients make eagerly. Enumerating schemas costs one connection per
  configured connection; one that cannot be reached is skipped rather than
  failing the list. The topology axes are deliberately absent from the URI
  space: a resource names exactly one object in one database, and partial
  failure across members can only be reported per member, which belongs to
  tools.

  Readings stay tools. `currentActivity`, `currentLocks`, `statementStats`,
  `progressStats`, `tableStats`, `tableSize`, `tableBloat`, `indexBloat`,
  `wraparoundStatus`, `explainQuery` and both buffer-cache tools are
  measurements, and the model must decide when to take them.

- **Prompts** (`prompts/list`, `prompts/get`) — eight templates, each encoding
  an order of investigation that is easy to get wrong. Static text with
  argument substitution; they touch no database until the model acts on them.

  | prompt | arguments |
  |---|---|
  | `diagnose-slow-query` | `query_id?`, `min_duration_s?` |
  | `triage-lock-contention` | `connection?` |
  | `bloat-and-vacuum-review` | `schema?` |
  | `buffer-cache-review` | `connection?` |
  | `capacity-check` | `connection?` |
  | `replication-slot-review` | `connection?` |
  | `plan-schema-change` | `change`, `schema?`, `table?` |
  | `explain-and-fix` | `sql`, `params?` |

  **`diagnose-slow-query` is the hub.** A slow statement can end in a plan fix,
  a vacuum change, an index, or a schema change, so it now branches: if the
  plan shows a sequential scan where an index exists, or an index scan fetching
  far more heap pages than it returns rows, it routes to `tableBloat` and
  `indexBloat`; if bloat is confirmed it routes to `bloat-and-vacuum-review`
  rather than reaching for a REINDEX; and if the answer is DDL it routes to
  `plan-schema-change`, because an index that is *correct* and an index that is
  *safe to create on a live server* are different questions.

  **`replication-slot-review`** is the runbook for the failure mode that
  presents as something else: an unconsumed slot holds back the xmin horizon so
  vacuum cannot remove dead tuples anywhere in the cluster, and pins WAL until
  the disk fills. Both get diagnosed as bloat or as a disk problem. It reads
  `wal_status` (`reserved` / `extended` / `unreserved` / `lost`), establishes
  whose slot it is before proposing anything, weighs `max_slot_wal_keep_size`
  against the disk, and treats dropping a slot as irreversible for its
  consumer.

  **`plan-schema-change`** answers "how should I apply this DDL here?" by
  measuring the table rather than by prescribing a method. It deliberately
  contains **no DDL recipes**. A model already knows what
  `CREATE INDEX CONCURRENTLY` is; what it cannot know is this table's row
  count, measured size, existing indexes and what is holding a lock right now,
  and those are the only things that decide the answer.

  The reason is that a recipe is wrong at one end of the scale. The same
  statement that is instant on one table is an outage on another: a table with
  no rows can be rewritten in place and nobody notices, while the same rewrite
  at a billion rows is hours under an exclusive lock. Partitioning is the
  extreme case — trivial before there is data, a migration with a cutover
  after it. Reaching for the safest-at-scale approach on a small table is
  machinery nobody needs; reaching for the simple one on a large table is the
  outage.

  So the prompt sends the model to measure — and to measure **every object the
  change touches, not only the one named**. A statement that names one table
  routinely locks more than one: a foreign key locks the table it references as
  well as the table it is added to, a partitioned table means the parent and
  every partition, and the object you did not name is often the busier one.
  The readings are `tableStats` for rows and `most_common_vals`, `tableSize`
  for what a rewrite would move, `tableDetails` for the indexes and constraints
  that multiply it and for foreign keys in both directions, `currentActivity`
  and `currentLocks` for the oldest transaction and anything already queued on
  any of those objects, `replicationSlots` if it rewrites — then asks it to classify the change as metadata-only, a scan,
  or a full rewrite, and to state **the size at which its answer would flip**,
  so the reasoning can be checked against a different table later. It also
  insists that lock *level* settles nothing on its own: a strong lock held for
  a millisecond is safe and a weak one held for an hour may not be, and
  duration comes from the measurements.

  **`diagnose-slow-query` and `explain-and-fix` now choose the *kind* of fix
  rather than defaulting to DDL.** Both end by classifying the remedy as one of
  four — a query rewrite, a statistics fix, a configuration change, or DDL —
  and preferring them in that order, because that is the order of what they
  cost: an `ANALYZE` is free and instant, a rewrite costs a deploy and nothing
  in the database, configuration changes the behaviour of every other query
  too, and an index is a write cost paid by every `INSERT` and `UPDATE` for as
  long as it exists to buy speed for one read pattern. They must say why the
  cheaper options were rejected rather than passing over them.

  They then verify what can be verified, which is an asymmetry this server can
  actually exploit: a rewrite is checkable on the spot — call `explainQuery` on
  the rewritten statement and show the plan changed — while an index's benefit
  is a prediction, and must be presented as one. Index creation is handed to
  `plan-schema-change`, because whether an index is *correct* and whether it is
  *safe to build on this server* are different questions.

  **Every prompt whose core tools are privilege-gated now opens by calling
  `checkPrivileges`.** A restricted role gets null statistics rather than an
  error, so a plan built on tools that will not answer looks like it worked.

- **Completions** (`completion/complete`) for the `conn`, `schema` and `table`
  variables that appear in prompt arguments and resource templates, backed by
  the queries that already exist. A completion is a convenience, so an argument
  it does not know or a catalog it cannot read returns an empty list rather
  than an error.

- The `resources`, `prompts` and `completions` capabilities are declared in
  both `initialize` and `server/discover`, so a modern client does not see a
  smaller server than a legacy one.

### New tools

- **`evaluateIndex`** — plan a statement as if the indexes were different,
  using [hypopg](https://github.com/HypoPG/hypopg). `create` takes
  `CREATE INDEX` statements to plan against without building them; `hide` takes
  the names of existing indexes to plan *without*, which is how to ask whether
  an index is safe to drop — the question `duplicateIndexes` raises and cannot
  settle, since neither redundancy nor a zero `idx_scan` proves the planner
  would not miss it.

  Nothing is built, no lock is taken, no catalog row is written, and the
  statement is never executed: hypopg cannot serve `EXPLAIN ANALYZE`, so this
  is plan-only and strictly safer than `explainQuery` with `analyze`. It
  returns the plan and total cost before and after, and **for each index
  whether the planner actually used it** — a proposed index the planner ignores
  is the common case, and a cost figure alone hides it.

  Measured on hypopg 1.4.3: a candidate index on a 200k-row table moved the
  plan from a Seq Scan at cost 4970 to a Bitmap Index Scan at 2709; hiding a
  primary key moved it the other way, 8.44 → 4970, which is the answer to "can
  I drop this".

  **The reset bracket is not optional, and this is the finding worth carrying
  forward.** A hypothetical index lives in backend-local memory for the whole
  session and is cleared by none of the things that would be expected to clear
  it — measured: not `ROLLBACK`, not a new transaction, and **not `DISCARD
  ALL`**, PgBouncer's default `server_reset_query`. Only `hypopg_reset()`
  removes it. Behind a transaction-mode pooler that would leave one caller's
  hypothetical index on the backend, silently reshaping the next caller's
  plans — and the pooler cannot be asked to help: in transaction mode it runs
  no reset query at all unless `server_reset_query_always` is set, and forcing
  that on does not clear hypopg either, because `DISCARD ALL` does not.
  Measured end to end through a real PgBouncer, both ways. So `hypopg_reset()` runs on the way in, protecting this
  call from whatever a previous one left, and again on the way out through a
  scope guard that survives an exception. A test asserts a second call's
  baseline is unchanged — it can only fail behind the pooler, and passes
  trivially without one.

  `hide` needs hypopg 1.4.0+ and is gated on the extension version, not the
  server version — the same treatment `pg_buffercache` needed, for the same
  reason: the two move independently.

- **`checkPrivileges`** — which tools the current role can actually use on this
  connection, and how the rest fall short.

  Most of this server works for any role that can connect, because the catalog
  is world-readable. Measured on PostgreSQL 18: a bare `LOGIN` role with no
  grants runs **47 of 58 tools** at full fidelity; the monitoring role takes
  that to **54**; the three that remain are exactly the three that read row
  data (`tableStats` histograms, `checkKey`, `explainQuery`).

  The reason to ask once rather than discover it tool by tool is that the
  discovery is misleading. `tableStats` on a role without `SELECT` returns
  every column present with null statistics — byte-for-byte what a table that
  was never analyzed looks like. `statementStats` returns rows whose query text
  is `<insufficient privilege>`, with no count of what was hidden.

  Three deliberate choices in the payload:

  - **Tools absent from both lists are fully available**, and `available` is a
    count rather than a list. Enumerating 53 working tool names would be most
    of the payload, and the exceptions are the answer.
  - **No role memberships and no `GRANT` statements.** Which predefined role
    gates a tool is PostgreSQL's business; the caller needs to know what works.
    And emitting DDL would contradict what this server tells every client about
    itself — plans verbatim, no heuristics, no generated DDL. Naming a grant in
    the hint of a tool that *failed* is diagnosis; listing grants beside every
    unavailable tool is a standing recommendation to escalate privilege, which
    is not this server's to make.
  - **`denied` means the tool cannot answer at all; `degraded` means it answers
    less.** The three row-data tools are always `degraded`, never `denied`,
    because privilege there is per object — a role without blanket read access
    may still hold `SELECT` on some tables and not others. Reporting them as
    unavailable would be as wrong as reporting them as available.

  It distinguishes an absent extension from a missing privilege, because those
  send an operator to different fixes — the same defect the `42501` handling
  corrected in 3.2.0.

- **`tableStats`** and **`listTableStats`** — the readings, from
  `pg_stat_user_tables`, `pg_stats` and the `pg_class` counters that ANALYZE
  maintains. No relation is opened and no file is measured, so they cost a
  catalog scan and nothing else. `tableStats` adds the per-column histograms
  and per-index scan counts; `listTableStats` omits the histograms, because
  `default_statistics_target` sample values for every column of every table in
  a schema is a payload nobody asked for.

  Both are `{per_database: true, per_server: true, primary_authoritative:
  true}`: scan counts and dead tuples are each server's own, and vacuum only
  runs on a primary. This is the half of the split that is worth sweeping, and
  the reason to do it.

- **`tableSize`** and **`listTableSizes`** — measured size, and the only place
  a measured number now comes from. `tableSize` reports the main fork, table
  size including TOAST and the free space and visibility maps, index size,
  grand total, the TOAST relation, and each index individually;
  `listTableSizes` reports table, index and total size for every relation in a
  schema.

  These are separate tools rather than a flag because of what they cost, and
  the cost is not what it looks like. `pg_table_size()` and its relatives are
  not physical reads — they `stat()` one file per 1 GB segment and read no
  blocks. What makes them worth gating is the lock: each opens the relation
  with `AccessShareLock`, so a table being rewritten by an `ALTER TABLE` holds
  the call behind `AccessExclusiveLock` until `statement_timeout_ms` fires.
  Across a schema that means the call stalls on precisely the table an
  incident is about. A separate tool puts that warning in the description the
  model reads while *choosing* a tool, rather than in an argument it reads
  after having already chosen.

  Both are `per_server: false`: the same files are measured on every member of
  a replication group.

### Changed

- **Every session now ends in `ROLLBACK`, explicitly.** `pqxx::work` already
  aborted an uncommitted transaction on destruction, so no behaviour changed —
  but nothing here ever commits, every statement runs under
  `SET TRANSACTION READ ONLY`, and stating it makes "the server is as you found
  it" provable rather than incidental. A test asserts it across a spread of
  tools.

  One thing rollback does *not* undo, worth naming because the assumption is
  natural: backend-local state set by an extension. A hypopg hypothetical index
  survives `ROLLBACK`, the next transaction, and `DISCARD ALL`, which is why
  `evaluateIndex` resets it explicitly.


- **The sweep classification is corrected, which is the point of the
  release.** `listTables`, `searchTables` and `tableDetails` are now
  `{per_database: true, per_server: false, primary_authoritative: false}` and
  no longer advertise `replication_group` or `role`; a sweep across replicas
  is refused with the same reasoning `tableBloat` has always used. `tableSize`
  and `listTableSizes` join them. `tableStats` and `listTableStats` take their
  place on the per-server row.

- **`tableDetails` is no longer version-conditional.** Every field it dropped
  on PostgreSQL 14 and 15 was a statistic, so the `server_version()` probe and
  the string-erase fixup that removed `last_idx_scan` from the finished query
  are both gone. The gate lives in `tableStats` now, and is built by
  concatenation rather than by erasing a literal — the old approach failed
  silently if the literal ever drifted from the query.

- `tableBloat`'s description pointed at "the ANALYZE-time estimates in
  `listTables`/`tableDetails`"; it now points at `listTableStats`/`tableStats`.

- `tableIOStats` and `tableStats` now cross-reference each other. They sit
  next to each other alphabetically and report different views —
  `pg_statio_all_tables` against `pg_stat_user_tables` — so each description
  now says what the other one answers.

- Tool count is 58, up from 52. The server now also serves 9 resource kinds,
  5 resource templates and 8 prompts.

## 3.2.1 (2026-08-21)

Three fixes to behaviour shipped in 3.2.0 and earlier. No payload shape
changed and no configuration file needs an edit, but one default did change:
every call now runs under a `statement_timeout`.

### Fixed

- **A fan-out sweep did not bound the connection that did its work.** 3.2.0
  added `with_connect_timeout()` so that "one unreachable host must cost
  seconds, not whatever the kernel's TCP timeout happens to be", and applied it
  in `verifyTopology` and in the optional role probe. The connection each
  member's tool actually opened went through `active_cfg()` instead, which
  returns the configured conninfo unchanged — and nothing supplies a default
  `connect_timeout`.

  A member that refuses a connection fails immediately, so this was invisible
  in testing; a member that *drops* the packets — a decommissioned database, a
  security group that changed, a host that went away — cost the kernel's
  SYN-retry budget instead. On a Linux default of six retries that is about
  two minutes, and sweeps are sequential, so each such member added two minutes
  to the whole call. A handful of stale sections in a connections file was the
  difference between a sweep that took seconds and one that took a quarter of
  an hour.

  There was an inversion in it worth naming: a sweep narrowed with
  `role: "primary"` was fast, because the role probe *was* bounded and skipped
  the member before its tool ever ran, while the same sweep without a role
  filter was slow. Fast when narrowed and slow when not is the opposite of what
  anyone would predict, which is part of why this took a while to see.

  The sweep now swaps in a bounded copy of the member's config for the whole of
  that member's turn, so every connection it opens carries the 5-second limit,
  not just the probe. The regression test uses a TEST-NET-1 address
  (192.0.2.1, RFC 5737) rather than a refused port, because a refused port
  never exercises a timeout at all: against the previous code that test takes
  134 seconds and fails, against this one it takes 5 and passes.

- **Only `explainQuery` bounded how long a statement could run.** `Session`
  took a `timeout_ms` defaulting to 0 and issued `SET LOCAL statement_timeout`
  only when it was positive, and `explainQuery` was the sole caller that passed
  one. Every other operation — all fifty-odd — ran with no upper bound.

  For a catalog read that is academic. It is not academic for the three whose
  cost scales with the server rather than with the query: `tableBloat` calls
  `pgstattuple()`, a full sequential scan of the table (and `pgstattuple_approx()`,
  the default, still reads every page the visibility map does not mark
  all-visible, which on a write-heavy table is most of them); `indexBloat` reads
  the whole index for btree and hash; and `bufferCacheContents` scans every
  buffer in `shared_buffers`. On the machines this server is written for, those
  are the calls that run for ten minutes, and nothing stopped them.

  Nor could an operator stop them. `statement_timeout` is a GUC rather than a
  libpq keyword, so it cannot go in a conninfo, and the `options` keyword that
  could carry it is rejected at parse time — with a message that said pg-licht
  "sets what it needs per transaction (BEGIN READ ONLY, SET LOCAL
  statement_timeout) instead". The first half was true and the second was not,
  so the message blocked the only available workaround by pointing at a setting
  that was not being applied.

  Every transaction now sets `statement_timeout`, defaulting to 120000ms and
  configurable per connection with `statement_timeout_ms` (0 restores the old
  unbounded behaviour), or with `PG_LICHT_STATEMENT_TIMEOUT_MS` on the single
  `DATABASE_URL` path. It is transaction-scoped for the same reason the
  read-only guard is: that is the scope a transaction-mode pooler preserves.
  The `options` message now names the key that actually works.

  A statement that reaches the ceiling is reported as the ceiling being
  reached, with the value and the key to raise it, rather than as an execution
  error — the two call for opposite responses and PostgreSQL's own message does
  not distinguish them for the caller. Testing `sqlstate() == "57014"` is
  reliable here, unlike the `42501` comparison fixed in 3.2.0: libpqxx has no
  dedicated class for a cancelled statement, so it arrives as a plain
  `pqxx::sql_error` that does carry its code. Verified against libpqxx 7.10,
  the same version that leaves it empty on `insufficient_privilege`.

- **`bufferCacheContents` measured every cached relation to return twenty.**
  `pg_relation_size()` was called inside the CTE that resolved relation names,
  so it ran once per relation holding a buffer and the `LIMIT` applied after.
  Each call is a `stat()`. On a 16GB `shared_buffers` instance with 12,417
  relations, that was 9,762 syscalls to produce 20 rows; on network storage
  with a cold dentry cache it is the dominant cost of the tool. The limit is
  now applied before any fork is measured. Measured at 513ms → 464ms locally,
  where `stat()` is nearly free; the gap widens with the storage.

  The join to `pg_class` was left alone deliberately. It reads
  `pg_relation_filenode(c.oid)`, which cannot use
  `pg_class_tblspc_relfilenode_index`, but a mapped catalog carries
  `relfilenode = 0` in `pg_class` and can only be resolved through that
  function — so an index-friendly predicate would drop exactly the relations
  that are most heavily cached. Measured at ~25ms of 513ms, it is not where the
  time goes.

### Known limitations

- The cost of `bufferCacheContents` and `bufferCacheSummary` is O(`shared_buffers`)
  and independent of any argument: `pg_buffercache` materialises one row per
  buffer before any `WHERE` clause is evaluated, so narrowing the question does
  not narrow the scan. Measured at 2.1M buffers: 465ms for the contents,
  5ms for the summary, which uses `pg_buffercache_summary()` and never
  materialises rows. Prefer the summary for routine checks.

## 3.2.0 (2026-08-20)

No existing tool's payload shape changed, and a legacy protocol response is
byte-identical to 3.1.1. An existing configuration file and an existing client
config keep working with no edit.

### Added

- **Connection topology: `instance`, `replication_group` and `group`.** Three
  optional keys per section in the connections file say how the configured
  databases relate. An `instance` is one postmaster, whose databases share
  `shared_buffers`, WAL, autovacuum workers and disk. A `replication_group` is a
  primary and its replicas: the same data on different servers, each keeping its
  own statistics counters. A `group` is an arbitrary operator label and implies
  nothing, which is what makes it the way to ask about "dev" without knowing any
  connection name.

  There is no `cluster` key, deliberately. PostgreSQL's glossary uses that word
  for the first sense — the databases one instance manages — and RDS and Aurora
  use it for the second, so it means opposite things to the two people most
  likely to read the file.

  An `instance` is inferred when two sections share a host *and* port, and
  reported as `inferred` rather than `declared`: behind a pooler one endpoint can
  front several instances, so it groups output without licensing a claim about
  shared memory.

- **Fan-out.** Passing `instance`, `replication_group` or `group` in place of
  `connection` runs the tool once per member and returns one result per member,
  in configuration file order. A member that cannot be reached is reported in
  place rather than failing the sweep — a partial answer during an incident beats
  an exception.

  Which of the three a tool accepts depends on where its answer actually varies,
  and its input schema now says which. `currentActivity`, `currentLocks`,
  `statementStats` and the buffer cache tools report the whole instance from any
  one of its databases, so sweeping them across an instance would repeat one
  answer and is refused with `-32602`. Catalogs and `tableBloat` are
  byte-identical across a replication group for the mirror-image reason.

  `duplicateIndexes`, `indexBloat` and `tableIOStats` are the case the feature
  exists for: they carry `idx_scan`, which is each server's own. An index that
  reads as unused on the primary may be carrying a replica's entire reporting
  workload, and only that replica's scan counts show it.

- **Role is observed, never configured.** Every connection reports `primary` or
  `replica` from `pg_is_in_recovery()`, read on connect and never cached —
  failover swaps it, and failover is exactly when this server gets used. The
  probe rides along on the round trip the read-only guard already spends, so it
  costs nothing. `role: "primary"` or `role: "replica"` narrows a sweep; two
  primaries are reported as split brain with none chosen, and no primary at all
  is stated as a finding rather than returned as an empty result.

- **`listTopology`** — every instance, replication group and group with its
  members, plus the connections carrying no label. Reads the configuration file
  and opens no connection.

- **`verifyTopology`** — connects to each configured connection and checks the
  declared topology against what the servers report. A system identifier names a
  replication *lineage*, not a postmaster: a physical replica carries its
  primary's value forever, so the identifier is read alongside the endpoint. Same
  identifier and endpoint is one instance; same identifier on different hosts is
  a replication group. Reports contradicted declarations, connections that share
  an identifier without being declared together, and split brain. Logical
  replication is reported as "cannot verify" rather than as a mismatch.

- **`bufferCacheSummary`** and **`bufferCacheContents`** — `pg_buffercache`.
  `tableIOStats` counts only what `shared_buffers` served, so a miss there may
  still have come from the OS page cache at RAM speed; these are the only
  in-core view of that split. `bufferCacheContents` aggregates per relation and
  fork, never raw per-buffer rows. Requires `pg_monitor`; the summary needs
  extension version 1.4, gated on the *extension* version rather than the server
  version. 1.4 ships with PostgreSQL 16, so on 14 and 15 the summary says there
  is no 1.4 to update to and points at `bufferCacheContents`, which reads the
  view and works on every supported version.

- **Host capacity may be declared once per instance.** A reserved
  `[instance:<name>]` section carries the four host capacity keys and its members
  inherit them; an explicit per-connection value still wins. Inheritance follows
  `instance` only, never `replication_group`: replicas routinely run on smaller
  machines, and inheriting the primary's RAM would give every replica a
  confidently wrong `shared_buffers` ratio.

- **Dual-era MCP.** The stateless `2026-07-28` revision is served alongside the
  handshake-based ones. The era is discriminated on the presence of
  `params._meta["io.modelcontextprotocol/protocolVersion"]` specifically, never on
  `_meta` itself — `progressToken` has lived in `_meta` since the legacy
  revisions, and keying on `_meta` would reject a working 3.1.1 client for using
  a legacy feature correctly. Adds `server/discover`, `resultType` and
  `io.modelcontextprotocol/serverInfo` on modern results, `-32022` for an
  unsupported version and `-32602` for a modern request missing a required
  `_meta` key. Legacy responses are unchanged.

- **Tool annotations.** `readOnlyHint`, `destructiveHint` and `openWorldHint` on
  every tool, honest because every statement runs inside `SET TRANSACTION READ
  ONLY`; `explainQuery` additionally carries `idempotentHint: false`, since with
  `analyze: true` it really executes. `annotations` and `title` are emitted only
  to a client that negotiated the revision defining them (`2025-03-26` and
  `2025-06-18`), so a `2024-11-05` client's `tools/list` is unchanged.

- **`initialize` honours `params.protocolVersion`.** 3.1.1 ignored it and always
  replied `2024-11-05`. The requested version is now echoed when it is one CI
  exercises, and otherwise falls back rather than claiming support for something
  untested.

### Fixed

- **Permission errors reported the raw exception instead of the missing grant.**
  `tableBloat` and `indexBloat` tested `e.sqlstate() == "42501"` to turn a denied
  `pgstattuple` call into the `GRANT pg_stat_scan_tables` hint, but libpqxx
  constructs `pqxx::insufficient_privilege` with an *empty* `sqlstate()` — verified
  against libpqxx 7.10, where `undefined_table` and `undefined_function` both
  carry their codes and `insufficient_privilege` does not. The comparison
  therefore never matched, the branch never ran, and a read-only role missing the
  grant got a raw exception. All four privilege branches now catch the exception
  by type, where the string is unreliable.

### Changed

- `listConnections` entries carry their `instance`, `replication_group` and
  `group` labels where configured. Additive; no existing field changed.
- Tool descriptions state where each tool's answer varies, since the payload
  cannot say it and a sweep that silently repeated one answer would read as
  agreement between databases.

## 3.1.1 (2026-08-18)

### Fixed

- **The release workflow no longer dead-ends when it is re-run.** `Create GitHub release` ran `gh release create` unconditionally, and that command fails with "a release with the same tag name already exists" once the release is there. The two steps that follow it — the source checksum and the Homebrew formula update — therefore became unreachable the moment anything after the release creation failed: the release is made once, everything after it is not, and re-running the job to reach those steps fails at the first one instead. Recovering meant deleting a published release, with its download links, to get back to a state the job could run from.

  The step now checks whether the release exists and refreshes its assets with `gh release upload --clobber` instead, so the job is idempotent from the release onward and a re-run resumes at whatever actually failed. This is what stranded 3.1.0's tap update at 3.0.1.

- **The Homebrew tap step says what is wrong with its token.** The step cloned the tap with the token embedded in the URL, so an expired or missing `HOMEBREW_TAP_TOKEN` surfaced as git's generic `remote: Invalid username or token. Password authentication is not supported for Git operations.` That message describes the credential git *fell back to*, not the one the workflow supplied, and it reads like the workflow transmitted a password — sending whoever is debugging it after a leak that never happened rather than after an expiry. Fine-grained tokens default to 30 days, so this is a failure the workflow should expect.

  The token is now checked before anything is cloned: empty is reported as an unset secret, and a token the GitHub API rejects for the tap repository is reported as expired, revoked, or misscoped, each naming the permission to grant. The clone itself dropped the credential — the tap is public and never needed one — which also keeps the token out of the checkout's `.git/config`, and the push supplies it per-invocation rather than storing it in a remote.

## 3.1.0 (2026-08-18)

### New tools

- **`indexBloat`** — physical statistics for one index, from whichever `pgstattuple` function fits its access method: `pgstatindex` for btree (tree level, internal/leaf/empty/deleted pages, average leaf density, leaf fragmentation), `pgstatginindex` for GIN (pending list pages and tuples), `pgstathashindex` for hash (bucket, overflow, bitmap and unused pages, live and dead items, free percent).

  The access method is resolved from the catalog rather than asked of the caller. The three functions share no name and no columns, and `pgstatindex` raises a bare "is not a btree index" when pointed at the wrong kind — so a caller made to choose would first have to look the index up, which is the work this tool exists to do. `gist`, `spgist` and `brin` have no `pgstattuple` function at all and are reported as unsupported by name, pointing at `pageinspect`; a partitioned index is reported as having no storage of its own.

  The metrics are deliberately **not** normalized across access methods, unlike `tableBloat`'s exact/approximate pair: `leaf_fragmentation` and `pending_tuples` are not two spellings of one quantity, and shared field names would invent a comparison that does not exist. `access_method` says which set came back.

  GIN's `pending_pages` is returned alongside the `fastupdate` reloption and the effective `gin_pending_list_limit` — the pending list only exists when `fastupdate` is on, and its size is meaningless without the limit it is filling toward. It is also the one variant that is free: `pgstatginindex` reads the metapage only, where the btree and hash functions read the whole index.

  `index_size` and `idx_scan` accompany every result, since a fragmented index that nothing has scanned since the last statistics reset is a candidate for dropping rather than for `REINDEX` — a call that cannot be made from density alone.

### Fixed

- **`tableBloat` now explains a permission failure instead of raising.** Every `pgstattuple` function is installed with `EXECUTE` revoked from `PUBLIC` and granted to `pg_stat_scan_tables`, so a role holding every read privilege on the data is still refused the statistics with SQLSTATE 42501. That surfaced as an unhandled exception reading like an internal fault, sending the caller after a bug rather than after the one grant that fixes it. Both `tableBloat` and `indexBloat` now return the error with the grant named.

## 3.0.1 (2026-08-12)

### Fixed

- **Extensions installed outside `public` are now found.** `tableBloat`, `statementStats` and `explainQuery`'s `queryid` path referenced `pgstattuple`, `pgstattuple_approx`, `pg_stat_statements` and `pg_stat_statements_info` unqualified, and so depended on the extension's schema happening to be on the connecting role's `search_path`. It commonly is not: `CREATE EXTENSION ... SCHEMA extensions` is ordinary practice for keeping operator tooling out of an application's schemas, and a hardened cluster keeps extensions out of `public` entirely. The tools reported "pgstattuple is not installed" for an extension that was plainly installed, and the hint told the operator to run a `CREATE EXTENSION` that would then fail as already existing — a dead end.

  Each extension's schema is now read from `pg_extension` and every object reference is qualified with it. A `search_path` could not have fixed this: the server sets no session state, because the target deployment is a transaction-mode pooler that discards it, and PgBouncer rejects a GUC passed through the `options` connection keyword outright.

  The location is resolved once per configured connection and remembered, since one connection addresses one database for the life of the process. Only a positive answer is cached — caching "not installed" would pin that verdict until a restart, so a `CREATE EXTENSION` run in response to the tool's own hint would never be picked up — and a remembered location is discarded whenever the object turns out not to be there, so `ALTER EXTENSION ... SET SCHEMA` is picked up on the next call.

  The test fixtures now install `pgstattuple` and `pg_stat_statements` into a schema that is on no `search_path`, which makes every existing `tableBloat`, `statementStats` and `explainQuery` test a regression test for this: eleven of them fail against the previous code.

## 3.0.0 (2026-08-06)

### Breaking

- **`statementStats` now returns an object, not an array.** The rows moved under `statements`, joined by an `info` block from `pg_stat_statements_info` and the configured `max`. The reason is `info.dealloc`: it counts how often the extension has evicted its least-used entries, and a non-zero value means the returned list is not the slowest queries in the cluster but the slowest of those that survived eviction. That cannot be inferred from the rows themselves, and a caller reading the old array had no way to know it was looking at a truncated picture.

- **`query_id` is now text everywhere.** `statementStats` previously returned it as a JSON number. A queryid is 64-bit, so any client parsing JSON numbers as doubles — every JavaScript-based MCP client — silently rounded it, and the rounded value would then not be found by `explainQuery`, which has always documented the field as a string for exactly this reason. `explainQuery`'s own echoed `statement.query_id` changed with it, and the new `currentActivity.query_id` follows the same rule.

### New tools

- **`wraparoundStatus`** — transaction id and multixact headroom, the one failure mode where a monitoring gap ends in a full cluster outage rather than a slowdown. Reports `age(datfrozenxid)` and `age(datminmxid)` for every database and the oldest tables by `age(relfrozenxid)`, each expressed both as a percentage of `autovacuum_freeze_max_age` (where an anti-wraparound autovacuum is forced) and of the hard limit of 2 146 483 647 (where the cluster stops accepting commands that assign a transaction id) — two thresholds that are an order of magnitude apart and are routinely confused.

  Per-table freeze storage parameters are resolved, so a table with its own `autovacuum_freeze_max_age` is measured against *its* limit, not the server's, and the output says which one applied. TOAST tables are included and labelled with the table they belong to: they carry their own `relfrozenxid`, never appear in `pg_stat_user_tables`, and are frequently the relation actually holding the horizon back.

- **`duplicateIndexes`** — indexes that duplicate, or are covered by, another index on the same table. `identical` groups indexes matching on key columns, operator classes, collations, sort order, `INCLUDE` columns and partial predicate; `redundant` reports an index whose keys are a leading prefix of a wider index that also covers its `INCLUDE` columns.

  The comparison key is a per-column signature built from the column *expression* rather than `indkey`. Comparing attribute numbers instead would call any two expression indexes identical (an expression column is attnum 0) and would treat `(a DESC)` as covered by `(a, b)`, which it cannot serve. A unique index is never reported as redundant for being a prefix — dropping it would drop a constraint the wider index does not enforce. Each entry carries size, `idx_scan`, the backing constraint name, and the replica identity and validity flags, since those decide whether the index can be dropped at all.

- **`checkpointStats`** — checkpoint, WAL and background writer activity: timed against requested checkpoints and the ratio between them, write and sync time, buffers written by the checkpointer, by the background writer, and directly by backends, plus `pg_stat_wal` volume and the settings that govern all of it.

  PostgreSQL 17 split the checkpointer counters out of `pg_stat_bgwriter` into `pg_stat_checkpointer`, renamed them, and moved the backend-written buffer counts to `pg_stat_io`; PostgreSQL 18 dropped four more columns from `pg_stat_wal`. All of that is gated on the server version and normalized to one set of field names, so a caller never branches on the major; a `source` field names the views that produced the numbers.

- **`tableIOStats`** — buffer cache hit ratio per object from `pg_statio_all_tables`: `heap_blks_read` against `heap_blks_hit`, the index pair, the TOAST and TOAST-index pairs, and a combined ratio, with relation size and scan counts. Naming a single table adds a per-index breakdown. A ratio is null rather than zero for an object that has seen no reads, so "no traffic" is not misread as "every read missed the cache".

- **`hostCapacity`** — memory and parallelism settings correlated with the machine PostgreSQL runs on. Every memory-related setting is resolved to bytes whatever unit it is counted in (8kB pages for `shared_buffers`, kB for `work_mem`, …), alongside `shared_buffers` and `effective_cache_size` as a percentage of RAM, `work_mem × max_connections`, `maintenance_work_mem × autovacuum_max_workers`, their combined total, and parallel workers per vCPU.

  Numbers only, no verdicts, matching `explainQuery`'s stance that interpretation belongs to the caller — with two factual caveats returned inline, since the worst-case figures are easy to misread: `work_mem` is a per-node rather than per-connection limit, and the OS page cache is not counted.

- **`progressStats`** — every long-running maintenance command currently reporting progress: `VACUUM`, `ANALYZE`, `CREATE INDEX`, `CLUSTER`, `COPY`, and base backups, each with its phase, blocks or tuples done against the total, a completion percentage, and elapsed time. This is the companion to `wraparoundStatus`: knowing an XID age is only half of "will the vacuum finish in time". All six categories are always present, empty when nothing is running, so an absent key never has to be read as either "idle" or "unsupported here".

  PostgreSQL 17 renamed the vacuum dead-tuple columns from counts to bytes (`max_dead_tuples` → `max_dead_tuple_bytes`, `num_dead_tuples` → `num_dead_item_ids`). Both are reported under their own names with a `dead_tuple_unit` label rather than forced into one field, because they measure genuinely different things.

- **`ioStats`** — `pg_stat_io` per backend type, object and context: reads, writes, extends, hits, evictions, reuses, fsyncs and their timings, with a hit percentage. This is where buffers written directly by backends, vacuum's ring-buffer reuse, and bulk read/write I/O become visible separately from the aggregate counters. Rows with no activity are omitted, since the view is a dense matrix of combinations most of which are structurally impossible. Requires PostgreSQL 16, and says so plainly on older servers rather than failing with an undefined-table error.

### Targeted lookups

The monitoring tools were all-or-nothing: they returned the whole view, which is fine on a test box and unusable on a server with several hundred backends. They now take optional filters, all of which preserve the unfiltered shape when omitted. There are only two correlation keys in play, `pid` and `query_id`, and threading both through turns the tool set into a path rather than a pile:

```
statementStats → query_id → currentActivity(query_id) → pid → currentLocks(pid)
                                                            → progressStats(pid)
                                                            → ioStats(pid)
                                                            → explainQuery(query_id)
```

- **`currentActivity`** takes `pid`, `query_id`, `min_duration_s` and `state`. A `pid` brings that backend's parallel workers with it, matched on `leader_pid` — being shown a leader without its workers hides where the work is happening, which is the reason for asking. `min_duration_s` excludes plain idle backends, since an idle connection's `query_start` dates a statement that already finished and would otherwise be reported as a long-running query.

- **`currentLocks`** takes `pid`, and resolves the **transitive** blocking chain through `pg_blocking_pids` rather than merely filtering rows. Each row is tagged with `chain_depth`: 0 is the backend asked about, and the largest depth is the one at the root of the pile-up. A flat lock dump left you to reconstruct that graph by hand, which is the work the tool should be doing. The recursion carries a path array, because a deadlock is a cycle in that graph and would otherwise not terminate.

- **`ioStats`** takes `pid`, `backend_type`, `object` and `context`. With a `pid` it reports one backend via `pg_stat_get_backend_io`, plus its WAL volume from `pg_stat_get_backend_wal` — a backend can be quiet in I/O and still be generating WAL heavily. That is a different source rather than a filter, since `pg_stat_io` has no pid column at all, and it requires PostgreSQL 18.

- **`statementStats`** takes `query_id`, `order_by` and `min_calls`. `order_by` is arguably a bug fix: the list was hardcoded to `total_exec_time DESC`, which buries a statement called twice at 40 seconds under one called ten million times at 2 ms, and there was no way to ask the other question. The sort column cannot be a bind parameter, so it is resolved through a fixed table and anything outside it is rejected — nothing caller-supplied reaches the SQL text. Naming a `query_id` also returns the query text whole instead of truncated.

- **`progressStats`** takes `pid` and `relation`. A relation is matched by name against `pg_class` rather than cast to `regclass`, so a name that matches nothing comes back as an empty result rather than as an error.

### Enriched existing tools

- **`currentActivity`** now returns `query_id`, the join key to `statementStats` and `explainQuery` — without it there was no route from "this statement is running now" to "this is its plan". Also added: `leader_pid` (which parallel worker belongs to which query), `backend_xid` and `backend_xmin`, and pre-computed transaction and query durations. On PostgreSQL 17+ each wait event carries its prose description from `pg_wait_events`, turning a bare `BufFileRead` into something actionable without leaving the output.

- **`replicationSlots`** now returns `wal_status` and `safe_wal_size` — the verdict that `retained_wal_bytes` only hints at, since `extended` means the slot is already past `max_wal_size` and `lost` means the WAL it needs is gone and the slot is unusable. It also joins `pg_stat_replication_slots`, a different view entirely, for the spill and stream counters: logical decoding spilling large transactions to disk is invisible in the slot's own row and is a common, silent throughput cliff. Plus `two_phase`, `conflicting` (16+), and `invalidation_reason` / `inactive_since` (17+).

- **`databaseStats`** now returns the session counters `session_time`, `active_time`, `idle_in_transaction_time`, `sessions`, `sessions_abandoned`, `sessions_fatal` and `sessions_killed`, which distinguish a database that is busy from one merely holding transactions open — something the commit and rollback counts cannot tell apart. On PostgreSQL 18, `parallel_workers_to_launch` and `parallel_workers_launched`, whose shortfall means queries planned for parallelism ran without it.

- **`statementStats`** now also returns temporary block I/O and WAL volume per statement, plus `stats_since` / `minmax_stats_since` (17+) and `wal_buffers_full` and the parallel worker counters (18+).

- **`listTables` and `tableDetails`** now return `n_tup_newpage_upd` and `last_seq_scan` on PostgreSQL 16 and newer. The first counts updates that had to move the row to another page — the direct measure of failed HOT updates, usually a too-high fillfactor or an index on a frequently updated column. The second dates the last sequential scan, which turns a large `seq_scan` count into something you can act on.

- **`wraparoundStatus`** now returns `frozen_percent` (from `pg_class.relallfrozen`) and the cumulative vacuum and autovacuum times per table on PostgreSQL 18. These turn an age into an estimate of work remaining: an old `relfrozenxid` on a table that is already almost entirely frozen is a different problem from the same age with nothing frozen, and the timings say whether autovacuum has been trying and failing or has simply never run.

- **`checkpointStats`** now returns `checkpoints_done` and `slru_written` on PostgreSQL 18.

### Configuration

- **Host capacity injection.** Total RAM and vCPU count are properties of the host, not of the cluster: no catalog holds them, and a backend could not read them portably in any case — it would read the *client's* host. Three paths supply them, and `hostCapacity` reports which one did:

  - `host_ram_mb`, `host_vcpus`, `host_storage` and `host_note` keys per section of the connections file. They are consumed by pg-licht and never reach libpq, which would reject the whole connection string over an unrecognised keyword. A non-numeric or non-positive value is rejected at startup naming the section and the key: `64GB` where megabytes are meant would be wrong by three orders of magnitude and would silently invalidate every derived ratio.
  - `PG_LICHT_HOST_RAM_MB`, `PG_LICHT_HOST_VCPUS`, `PG_LICHT_HOST_STORAGE` and `PG_LICHT_HOST_NOTE`, honoured only with the single-connection `DATABASE_URL` form, where there is no question which host they describe. With a connections file each section declares its own, since the sections may live on different machines.
  - `ram_mb` and `vcpus` arguments to `hostCapacity` itself, taking precedence over both — the path for an agent that inspects the host at run time.

  Nothing is ever inferred: with no RAM figure, every ratio that needs one is null and the result carries a hint naming the three ways to supply it.

- **`listConnections`** now echoes the configured host capacity per connection, so a caller can see which ones still need it injected.

## 2.2.0 (2026-08-04)

### Documentation

- **`pg_licht_mcp(1)` manual page.** Configuration, connection strings, all 40 operations with their arguments, MCP client setup, environment, files, diagnostics, and compatibility now live in a real man page, readable from the terminal where the server actually runs. It is hand-written mdoc (FreeBSD style), installed to `share/man/man1` by every channel — Homebrew, deb, rpm, and tarball — so `man pg_licht_mcp` works after any install. A `manpage_lint` ctest gates it with `mandoc -Tlint -Wwarning`.
- **README split by audience.** `README.md` drops from 297 to ~70 lines and now covers only purpose, safety summary, quick start, and links. Installing pre-built packages moved to `INSTALL.md`; building from source, testing, sanitizers, CI, and the release process moved to `BUILD.md`.
- **Release tarballs now carry the man page.** They are staged through `cmake --install` instead of being tarred out of the build tree, so they contain `bin/pg_licht_mcp` + `share/man/man1/pg_licht_mcp.1` and can be unpacked straight onto a prefix (`sudo tar -xzf … -C /usr/local`). This changes the archive layout from a single flat binary.
- `--help` output is now English and points at `pg_licht_mcp(1)`.

## 2.1.0 (2026-07-22)

### Security

- **The read-only guard is now per transaction, not per session.** Previously the server ran `SET default_transaction_read_only = on` once at startup and committed. Behind a connection pooler in transaction mode — PgBouncer's `pool_mode = transaction` with `server_reset_query = DISCARD ALL` — the server connection is returned to the pool at commit and its session state is wiped, so that setting silently stopped applying to every subsequent tool call. Each tool call now opens its own `READ ONLY` transaction, which is the scope a transaction pooler preserves. The setting cannot be moved into the connection string instead: PgBouncer rejects GUCs in the startup packet (`unsupported startup parameter in options: ...`).

### New tools

- **`explainQuery`** — returns the raw `EXPLAIN (FORMAT JSON)` plan for a statement, closing the loop left open by `statementStats`: you could see *that* a query was slow but never *why*. Takes either a `queryid` (the full untruncated text is re-fetched from `pg_stat_statements` server-side) or `sql` directly, so a proposed rewrite can be explained and compared against the original.

  Statements recovered from `pg_stat_statements` are normalized, with literals replaced by `$1`/`$2`. Plain `EXPLAIN` rejects that text outright, so they are planned with `EXPLAIN (GENERIC_PLAN)` (PostgreSQL 16+). Supplying `params` instead has the statement `PREPARE`d and planned with real values, which also enables `ANALYZE`.

  Nothing that modifies data is ever executed. Four layers, in order: utility statements are rejected before any SQL is sent (`pg_stat_statements` tracks `CREATE DATABASE`, `SET`, `VACUUM`, … which have no plan at all); multi-statement text is rejected; the plan is inspected for a `ModifyTable` node anywhere in the tree, which catches data-modifying CTEs such as `WITH d AS (DELETE … RETURNING *) SELECT * FROM d` where the node is nested under a CTE subplan; and the enclosing `READ ONLY` transaction aborts anything a plan cannot reveal, such as a `VOLATILE` function that writes at runtime. `analyze: true` additionally requires an explicit `timeout_ms` (clamped to 100–30000) — these are by construction the slowest statements in the cluster, so the caller has to state a bound rather than inherit one.

  Parameter values reach `EXECUTE` as SQL text, since `EXECUTE` arguments cannot be bind parameters. Every non-null value is emitted as a quoted literal of unknown type through a single escaping path and coerced by PostgreSQL to the inferred parameter type, so there is one place to get escaping right rather than one per JSON type.

  The output is the plan verbatim plus `generic`/`analyzed`/`read_only` flags, the timeout used, the statement text actually explained, and the `pg_stat_statements` row. No heuristics and no generated DDL — interpretation is left to the caller.

- **`listConnections`** — returns the configured connections by name, with the libpq `service` name or host/port/dbname/user for each, and which is the default. Passwords are never returned and a service file is never expanded.

### Enhancements

- **Multiple databases from one server.** Connections are defined as named sections in an INI file (`--config`, `$PG_LICHT_CONFIG`, or `~/.config/pg_licht/connections.ini`). Every tool accepts an optional `connection` argument selecting one; omitting it uses the default. `DATABASE_URL` and `argv[1]` keep working unchanged and become the single `default` connection.
- **libpq `service` support** — a section may use `service = name` in place of `host`/`port`/`dbname`/`user`, resolved from `~/.pg_service.conf`, `$PGSERVICEFILE`, or `$PGSYSCONFDIR/pg_service.conf`, and may combine it with explicit keys. Each section must set either `service` or at least `dbname`, so a misconfigured section is named at startup rather than failing obscurely at connect time.
- **Connect-execute-release.** Connections are opened per tool call and closed afterwards rather than held open, which suits a pooler and leaves no idle backends or lingering session state.
- Config files must not be group- or world-accessible (the `~/.pgpass` rule), since sections may carry credentials. `options` is rejected with an explanation, as PgBouncer refuses it.

### Compatibility

- **Supports PostgreSQL 14 and newer** (previously effectively 16+), verified in CI on 14 through 18. The blocker was pervasive: ~40 catalog queries used aliasless `LEFT JOIN LATERAL (...) ON true`, which only PostgreSQL 16+ accepts — every such subquery now carries an alias, valid on all versions. Three version-gated catalog fields are handled too: `explainQuery`'s `GENERIC_PLAN` path (PG16+) returns an actionable hint on 14/15 instead of failing (supplying `params` works everywhere); index `last_use` (`last_idx_scan`, PG16+) and subscription `two_phase` (`subtwophasestate`, PG15+) are omitted where the column doesn't exist. Server version is read from the connection handshake (no extra round trip) and gates per connection, so mixed-version multi-database setups are correct.

### Testing

- The CI matrix (sanitizers, valgrind, pooled) now spans PostgreSQL 14, 15, 16, 17, and 18.
- **`cpp/test/run-pooled-tests.sh`** — stands up a throwaway PostgreSQL cluster and a companion PgBouncer in transaction mode (`server_reset_query=DISCARD ALL`) in a temp directory, runs the full suite both directly and through the pooler, and tears it all down. This is the end-to-end proof that the transaction-scoped read-only guard holds under transaction pooling — the deployment a session-scoped guard silently fails on. Verified: 176/176 tests pass in both modes on PostgreSQL 14 through 18.
- The main test fixture now drops its scratch database with `WITH (FORCE)`, so teardown succeeds even when a transaction pooler is still holding idle server connections to it.

## 1.3.0 (unreleased)

### New tools

- **`checkKey`** — checks whether a row exists by primary key. Accepts `schema`, `table`, and `values` (an ordered array matching the PK columns). Validates each value's type against the actual PK column type (integer, float, string, UUID, boolean) before issuing the query, returning `{ "exists": true/false }`.

### Enhancements

- **`tableDetails`** now includes a `primary_key` field: an ordered array of the PK column names (e.g. `["id"]` or `["tenant_id", "order_id"]`). Absent when the table has no primary key.
- **`tableDetails`** FK column ordering fix — `source_columns` and `target_columns` inside both `foreign_keys` and `referenced_by` are now ordered by their position in the constraint definition (via `array_position`) rather than by system attribute number, so composite FK column lists are always in the correct order.

## 1.2.0 (2026-04-30)

### Enhancements

- **`tableDetails`** now returns `referenced_by` — an object of all foreign keys from *other* tables that point at the described table (inbound references). Each entry includes `source_table`, `source_columns`, `target_columns`, and `definition`. Absent when no other table references this one.
- **`tableDetails`** column entries now include a `default` field with the SQL expression for the column's default value (e.g. `now()`, `nextval('orders_id_seq'::regclass)`, `'pending'::order_status`). Absent when the column has no default.

## 1.1.0 (2026-04-27)

### New tools

- **`databaseSize`** — returns the current database name and its total disk size via `pg_database_size(current_database())`. Takes no parameters; cannot query other databases.

### Enhancements

- **`searchTables`** now also searches column names and column descriptions, making it possible to find tables by the columns they contain (e.g. searching `username` returns every table with that column).
- **`tableDetails`** now reports accurate disk sizes:
  - `size` uses `pg_table_size()` (table data only, excluding indexes).
  - `indexes_size` (new field) uses `pg_indexes_size()` for the total size of all indexes on the table.
  - Each entry in `indexes` now includes a `size` field via `pg_relation_size()` for that individual index.

## 1.0.0

Initial release with the following tools:

- **`listSchemas`** — lists non-system schemas with their tables and ACL roles.
- **`listTables`** — lists tables, views, and materialized views in a schema with basic statistics.
- **`tableDetails`** — full table introspection: columns with stats and histograms, indexes, constraints, foreign keys, triggers, and ACL roles.
- **`searchTables`** — full-text search across table names, descriptions, role names, and enum types used by the table's columns.
- **`listFunctions`** — lists functions and procedures in a schema.
- **`functionDetails`** — function details including source, trigger usage, and ACL roles.
- **`searchFunctions`** — full-text search across function names, source, language, trigger names, and descriptions.
- **`listEnums`** — lists enum types in a schema with their ordered values and descriptions.
- **`enumDetails`** — returns full details for a single enum type including every column that references it.
- **`searchEnums`** — full-text search across enum names, values, and descriptions.
