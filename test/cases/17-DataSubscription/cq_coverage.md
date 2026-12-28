# Continuous Query T-01 to T-60 Coverage

| Scenario | SQL | Current automated evidence | P9 system test | Remaining environment evidence |
| --- | --- | --- | --- | --- |
| T-01 | SQL-10, SQL-11 | Parser CQ definition tests, CQ definition codec tests | `test_cq_query.py`, `test_cq_seek_sql.py` | Cross-process restart and real-time-zone cluster |
| T-02 | SQL-01, SQL-04 | `tmqCqTest` window sequencing and empty-window tests | `test_cq_query.py` | Controlled clock in a real client process |
| T-03 | SQL-02 | `tmqCqTest` poll result tests | `test_cq_query.py` | Empty-table aggregation SQL |
| T-04 | SQL-03, SQL-06 | `tmqCqTest` independent result windows | `test_cq_query.py` | Same-second partial-window SQL |
| T-05 | SQL-05 | `tmqCqTest` outcome tests | `test_cq_query.py` | Business-filter SQL |
| T-06 | SQL-07 | `tmqCqTest` result result lifecycle | `test_cq_query.py` | ORDER BY and outer LIMIT SQL |
| T-07 | SQL-08 | Parser query translation tests | `test_cq_query.py` | Nested ORDER BY/LIMIT with 101 rows |
| T-08 | SQL-09 | `tmqCqTest` window advancement | `test_cq_query.py` | Start-only predicate through public client |
| T-09 | SQL-10 | `tmqCqTest` completion transitions | `test_cq_query.py` | Exact exclusive-end SQL |
| T-10 | SQL-12 | `tmqCqTest` result and commit state | `test_cq_lifecycle.py` | Late insert/update/delete replay |
| T-11 | SQL-13 | `tmqCqTest` result window hooks | `test_cq_query.py` | OR predicate exact 3/2/3 result |
| T-12 | SQL-16 | Reliability fetch, timeout, context-lost tests | `test_cq_progress.py` | Real network drop and delayed response |
| T-13 | SQL-14, SQL-16 | `tmqCqTest` commit and result-offset tests | `test_cq_progress.py` | Real multi-batch delivery |
| T-14 | SQL-14 | `tmqCqTest` old-result commit tests | `test_cq_progress.py` | Restart and automatic-commit isolation |
| T-15 | SQL-14, SQL-16 | `tmqCqTest` seek and logical-vgd tests | `test_cq_progress.py` | Invalid timestamp and old-query public API |
| T-16 | SQL-15, SQL-16 | `tmqCqTest` multi-topic wait and complete tests | `test_cq_progress.py` | Real multi-topic poll |
| T-17 | SQL-01 | `cqSubscribeRpcTest` group occupancy and persistence | `test_cq_lifecycle.py` | HA takeover |
| T-18 | SQL-01, SQL-16 | `tmqCqTest` clock override tests | `test_cq_progress.py` | Same-call clock rollback |
| T-19 | SQL-01, SQL-02 | Parser/catalog query-cache tests | `test_cq_query.py` | Plan-cache invalidation after source changes |
| T-20 | SQL-01 | CQ query identity tests | `test_cq_compatibility.py` | Consumer user privileges in a real cluster |
| T-21 | SQL-01, SQL-10, SQL-14 | `tmqCqTest` ms/us/ns boundaries | `test_cq_seek_sql.py` | Public API seek precision |
| T-22 | SQL-02, SQL-14, SQL-16, SQL-17 | P8 show-row construction and heartbeat tests | `test_cq_lifecycle.py` | Real information_schema/performance_schema queries |
| T-23 | SQL-18 | `tmqCqTest` precision state tests | `test_cq_seek_sql.py` | Cross-precision source query |
| T-24 | SQL-14 | `tmqCqTest` numeric commit tests | `test_cq_progress.py` | Sync/async commit acknowledgement |
| T-25 | SQL-14, SQL-16 | `tmqCqTest` assignment/result offset tests | `test_cq_progress.py` | Public result metadata |
| T-26 | SQL-16 | `tmqCqTest` EOF and retained-batch tests | `test_cq_progress.py` | Real retained batch timeout |
| T-27 | SQL-19 | Mixed subscription rejection tests | `test_cq_lifecycle.py` | Client and mnode reject mixed requests; pure-type switch control |
| T-28 | SQL-20 | CQ time-overflow tests | `test_cq_query.py` | Public SQL ns boundary |
| T-29 | SQL-11, SQL-21 | CQ calendar/time-zone tests | `test_cq_query.py` | DST and leap-year cluster |
| T-30 | SQL-01, SQL-18 | Consumer identity tests | `test_cq_compatibility.py` | Revoke, schema change, precision change |
| T-31 | SQL-14, SQL-16 | Commit callback sequencing tests | `test_cq_progress.py` | Late response after seek |
| T-32 | SQL-01, SQL-19 | Capability protocol tests | `test_cq_compatibility.py` | Not supported: mixed-version deployment and downgrade are out of scope; old binaries are never a passing target and only their explicit rejection of CQ is recorded |
| T-33 | SQL-14, SQL-19 | Offset reset and recovery tests | `test_cq_progress.py` | Snapshot/reset configuration matrix |
| T-34 | SQL-22 | Parser creation-context tests | `test_cq_lifecycle.py` | Dynamic now() and cross-database source |
| T-35 | SQL-14, SQL-17 | P8 stale heartbeat and retirement tests | `test_cq_lifecycle.py` | Session timeout and takeover timing |
| T-36 | SQL-23 | CQ Topic tombstone and recreate tests | `test_cq_lifecycle.py` | Delayed old request after recreate |
| T-37 | SQL-24 | `tmqCqTest` budget and fairness tests | `test_cq_progress.py` | Real 100-empty-window latency |
| T-38 | SQL-12 | Result re-query tests | `test_cq_query.py` | Deleted-row re-query |
| T-39 | SQL-16, SQL-17 | `tmqCqTest` delivered-row accounting | `test_cq_lifecycle.py` | Real SHOW rows before result read/free |
| T-40 | SQL-16 | Context-lost and multi-topic scheduling tests | `test_cq_progress.py` | Sustained context loss |
| T-41 | SQL-14, SQL-16 | Commit retry tests | `test_cq_progress.py` | Persist-before-loss and ACK loss |
| T-42 | SQL-15 | Multi-CQ commit tests | `test_cq_progress.py` | Sync/async partial success |
| T-43 | SQL-15, SQL-17 | Subscription rollback and admission tests | `test_cq_compatibility.py` | Failed subscribe with late responses |
| T-44 | SQL-25 | Parser/source identity tests | `test_cq_lifecycle.py` | Supported source schema change |
| T-45 | SQL-11 | Parser option tests | `test_cq_query.py` | Missing/negative/fractional delay matrix |
| T-46 | SQL-26 | P7 all-group SEEK tests | `test_cq_seek_sql.py` | Group before/after SQL ordering |
| T-47 | SQL-26 | P7/P8 SEEK plus heartbeat tests | `test_cq_lifecycle.py` | Real SHOW and commit overwrite order |
| T-48 | SQL-27 | P7 literal/time-zone tests | `test_cq_seek_sql.py` | Cross-time-zone restart |
| T-49 | SQL-27 | P7 end-boundary tests | `test_cq_seek_sql.py` | No-end and past-end public client |
| T-50 | SQL-28 | P7 invalid input/type/permission tests | `test_cq_seek_sql.py` | Disabled/subscription-only users |
| T-51 | SQL-28 | P7 atomic SEEK tests | `test_cq_seek_sql.py` | Transaction failure and ACK loss |
| T-52 | SQL-28 | P7 stale-instance tests | `test_cq_lifecycle.py` | Concurrent group lifecycle barriers |
| T-53 | SQL-26 | P6/P7 committed-cache tests | `test_cq_progress.py` | Same-process close/recreate |
| T-54 | SQL-27 | P6/P7 SQL-save versus submit tests | `test_cq_progress.py` | Past-end recovery and later overwrite |
| T-55 | SQL-28 | P3 pending/staged tests | `test_cq_compatibility.py` | Failed subscription rollback |
| T-56 | SQL-28 | P3/P7 init sequence tests | `test_cq_seek_sql.py` | Late init response around SEEK |
| T-57 | SQL-16 | P5/P6/P7 result/progress tests | `test_cq_progress.py` | Close-time and automatic commit |
| T-58 | SQL-24 | `tmqCqTest` single-call clock budget tests | `test_cq_progress.py` | Real in-call clock wakeup |
| T-59 | SQL-16 | Context tracking tests | `test_cq_progress.py` | Hung execution and explicit recovery |
| T-60 | SQL-14, SQL-23 | P3/P6 exact ownership tests | `test_cq_lifecycle.py` | Same-handle resubscribe and late responses |

Status:

- The C++ rows mean deterministic module or process tests exist in the current branch.
- The Python files were executed against real taosd in `td-ws03`: 15 passed and 2 skipped. The skips need an old mnode binary and an explicit connector matrix; both are out-of-scope diagnostics, not compatibility evidence.
- The real-system run covered query windows, a two-vgroup exchange path, progress recovery, SEEK SQL, mixed-subscription rejection at the client and mnode, SHOW CONSUMERS, SHOW SUBSCRIPTIONS, topic drop/recreate and ordinary Topic control.
- Mixed-version deployment and downgrade are not supported: T-32 and the old-node binary matrix are excluded from the passing criteria. Only the explicit rejection of CQ by an old node is recorded as a diagnostic.
- HA/multi-node, GCC 7/13, Windows/community, full privilege combinations and long-duration network/pressure cases still require external environment evidence and must not be marked passed from local tests.
