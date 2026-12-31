# Strict SQL mode during TiFlash expression evaluation

This investigation records where materialized view (MV) refresh can commit a result that TiDB would reject. The first goal is to enforce errors during TiFlash evaluation while preserving successful writes. Check local warnings when a statement downgrades a conversion error. End-to-end warning collection, warning order, identical error codes and message text are outside this phase.

TiFlash merged the request settings and error policy in [#11463](https://github.com/pingcap/tiflash/pull/11463). The [CAST plan](2026-12-16-tiflash-strict-mode/implementation.md#2-align-conversion-semantics-before-aggregation) splits the next step into four reviews. [#11477](https://github.com/pingcap/tiflash/pull/11477) covers integer and real targets and shared CAST behavior. The [DECIMAL changes](https://github.com/windtalker/tiflash/compare/58baf57453f0179d178415bd11eb7bbd7a376508...a2b39439756a7b2c9f1df04714614b450dd68947) follow it. The temporal and string branches can land in either order after DECIMAL. TiDB request changes and real-cluster validation remain open.

- [Implementation plan, test commands and rollout checks](2026-12-16-tiflash-strict-mode/implementation.md)
- [Short-circuit evaluation, 36 root predicates and refresh request signatures](2026-12-16-tiflash-strict-mode/short-circuit.md)
- [Refresh cases, inputs and observed rows](2026-12-16-tiflash-strict-mode/refresh.md)
- [Request compatibility experiment](2026-12-16-tiflash-strict-mode/compatibility.md)
- [Pushdown candidates and CAST mappings](2026-12-16-tiflash-strict-mode/coverage.md)

## Motivation and scope

A strict write can fail **during expression evaluation** or **when converting the final row**. For example, when the source contains `'2x'`, root evaluation of `SUM(varchar_col)` fails with 1292. Both TiFlash refresh methods stored 2 and advanced `LAST_SUCCESS_READ_TSO`. At that point the [target column conversion](https://github.com/pingcap/tidb/blob/02af11a6e8e2af00da02f4b027ca3bdd9986ad07/pkg/executor/internal/util/mview_cast.go#L25-L48) sees a valid number. It cannot recover the lost conversion error. A predicate that silently becomes NULL can also discard a group before the write.

The baseline for each case is `INSERT ... SELECT` evaluated at TiDB root under the MV definition's SQL mode, with a target cloned from the MV. On failure the refresh must leave **both the MV rows and the last successful read TSO unchanged**. On success it must produce the same groups and values and advance the TSO for these inputs. A separate FAST limitation is recorded below.

### Version boundary

The [December 21 audit](2026-12-16-tiflash-strict-mode/implementation.md#surprises--discoveries) uses newer master revisions with the MV statement context changes already present. It distinguishes TiDB root results and serialized requests from the earlier cluster results below.

The measurements used a single-node test deployment with TiDB [02af11a6e8](https://github.com/pingcap/tidb/commit/02af11a6e8e2af00da02f4b027ca3bdd9986ad07) from [PR #74796](https://github.com/pingcap/tidb/pull/74796) (build reported `dirty`), TiFlash [60f351db6](https://github.com/pingcap/tiflash/commit/60f351db6b9207355771deea773d392b4aad71cd), TiKV [055c284ed3](https://github.com/tikv/tikv/commit/055c284ed32d243eefc3df7dadf03dc2558b3fc4) and PD `31aba24fc5`. TiFlash MV branch [9dfacdaa1](https://github.com/pingcap/tiflash/commit/9dfacdaa17743f7a2c9e2982550375b2a54b6178) was reviewed in source only.

The master snapshot [abcbeb6bae5](https://github.com/pingcap/tidb/blob/abcbeb6bae5a43b6a5cf092ddd14d722a17c3b30/pkg/executor/select.go#L1133-L1152) handles `InsertStmt` alone in that switch arm. The measured [MV revision](https://github.com/pingcap/tidb/blob/02af11a6e8e2af00da02f4b027ca3bdd9986ad07/pkg/executor/select.go#L1133-L1170) also handles `RefreshMaterializedViewImplementStmt` there. PR #74796 was still pending at that snapshot. Reproducing the experiment requires its changes to the statement context and MV definition checks. All runtime counts below refer to the measured build.

## How errors reach a storage engine

1. [The optimizer](https://github.com/pingcap/tidb/blob/abcbeb6bae5a43b6a5cf092ddd14d722a17c3b30/pkg/planner/optimize.go#L268-L280) normally removes TiFlash for strict non-read-only statements. MV maintenance is exempt. A successful ordinary strict DML test can therefore miss the TiFlash path entirely.
2. On the measured revision, [MV session initialization](https://github.com/pingcap/tidb/blob/02af11a6e8e2af00da02f4b027ca3bdd9986ad07/pkg/ddl/materialized_view.go#L300-L400) restores the definition's SQL mode and time zone for evaluation. [CREATE MATERIALIZED VIEW with SUM](https://github.com/pingcap/tidb/blob/02af11a6e8e2af00da02f4b027ca3bdd9986ad07/pkg/ddl/materialized_view.go#L718-L724) requires `STRICT_TRANS_TABLES` or `STRICT_ALL_TABLES`. Keep this check at definition time. It prevents creating a SUM view under a non-strict mode but cannot guarantee correct strict evaluation.
3. FAST and COMPLETE DELTA APPLY use the internal refresh statement with the error policy of `INSERT ... SELECT`. The default statement arm sets `WithIgnoreTruncateErr(true)`, which can suppress truncation during evaluation. Ordinary UPDATE and DELETE have dedicated context setup. COMPLETE IN PLACE uses DELETE and INSERT. COMPLETE OUT OF PLACE builds a replacement table through INSERT or IMPORT. These last two methods need separate regression tests.
4. [Insert type flags](https://github.com/pingcap/tidb/blob/02af11a6e8e2af00da02f4b027ca3bdd9986ad07/pkg/util/misc.go#L637-L647) and statement error levels resolve strictness, `IGNORE`, zero dates and division by zero. [PushDownFlags](https://github.com/pingcap/tidb/blob/02af11a6e8e2af00da02f4b027ca3bdd9986ad07/pkg/sessionctx/stmtctx/stmtctx.go#L1380-L1422) encodes statement kind, truncation policy, zero-in-date handling and whether division by zero can be downgraded. A DML request with `DIVIDED_BY_ZERO_AS_WARNING` clear already identifies the error case. A non-error flag can represent either ignore or warn.
5. [ConstructDAGReq](https://github.com/pingcap/tidb/blob/abcbeb6bae5a43b6a5cf092ddd14d722a17c3b30/pkg/executor/internal/builder/builder_utils.go#L64-L87), also used by [MPP](https://github.com/pingcap/tidb/blob/abcbeb6bae5a43b6a5cf092ddd14d722a17c3b30/pkg/executor/internal/mpp/local_mpp_coordinator.go#L204), sets `Flags` and leaves the optional `SqlMode` unset. [TiFlash DAGContext](https://github.com/pingcap/tiflash/blob/60f351db6b9207355771deea773d392b4aad71cd/dbms/src/Flash/Coprocessor/DAGContext.cpp#L378-L424) reads flags for truncation and also consults SQL mode for division and invalid times. The measured revision handles overflow using truncation flags. The MV source snapshot checks `OVERFLOW_AS_WARNING` separately.

## Observations

Each row covers the same 90 targeted cases. Root rejected 55. A missed error means refresh succeeded after root rejected the write. An extra error means refresh rejected a successful root write. Every observed success advanced the watermark. All failed refreshes preserved the rows and watermark.

| Refresh path | Missed error | Extra error | Both failed | Same rows | Different rows | FAST boundary |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| TiFlash FAST | 39 | 10 | 16 | 23 | 1 | 1 |
| TiFlash COMPLETE DELTA APPLY | 39 | 10 | 16 | 24 | 1 | 0 |
| TiKV COMPLETE DELTA APPLY | 19 | 8 | 36 | 26 | 1 | 0 |

The same 39 errors were missed on both TiFlash paths, including 38 strict cases and one non-strict overflow. Comparing the two COMPLETE DELTA APPLY plans gives 24 shared discrepancies (16 missed, 7 extra, 1 different result), 26 unique to the TiFlash plan and 4 unique to the TiKV plan. The 54 cases fall into 14 investigation groups. Several may share a conversion or execution path. The sample deliberately targets edge cases and cannot estimate production frequency.

### Investigation groups

The IDs map each group to the [case tables](2026-12-16-tiflash-strict-mode/refresh.md#results). Engine labels describe observed plans. Verify the location of the actual expression before attributing behavior to an operator.

| ID | Plan | Outcome | Cases | Observation and next check |
| --- | --- | --- | ---: | --- |
| 1 | Both | Missed | 1 | `'abc'` to DECIMAL(8,2) rejects at root. Both refreshes filter out the row. Check the no-digits path. |
| 2 | Both | Missed | 5 | Division and remainder by zero under `ERROR_FOR_DIVISION_BY_ZERO`. Check integer, real and decimal dispatch separately, including NULL and mode-off controls. |
| 3 | Both | Missed | 10 | Invalid dates, zero dates, partial zeros and malformed text. Isolate conversion before diagnosing YEAR, DATEDIFF, DATE_FORMAT and TIMESTAMPDIFF. |
| 4 | Both | Extra | 7 | Unused CAST, ABS or JSON expressions fail inside IF, CASE, COALESCE, IFNULL or OR. Trace which rows reach each child. |
| 5 | Both | Different rows | 1 | With `ALLOW_INVALID_DATES` and `'2024-02-31'`, `CAST(ds AS DATE) IS NOT NULL` retains `(2,1)` at root. Both refreshes return no group and advance the watermark. Compare values even on success. |
| 6 | TiFlash | Missed | 10 | Numeric parsing of `'2x'`, `'abc'`, empty strings, fractional values and exponents. Check consumed length and target-specific grammar for casts and implicit comparisons. |
| 7 | TiFlash | Missed | 2 | SUM of VARCHAR values `'2x'` and `'abc'` stores 2 and 0 respectively. Check the conversion feeding partial aggregation. |
| 8 | TiFlash | Missed | 9 | Integer addition, subtraction, multiplication, DOUBLE arithmetic, EXP and POW. Check signed overflow and non-finite results. `intloose` still requires 1690 with empty SQL mode. |
| 9 | TiFlash | Missed | 2 | STR_TO_DATE accepts invalid input without an error. It stayed at root in the TiKV plans. |
| 10 | TiFlash | Extra | 2 | DOUBLE and VARCHAR 1.25 to DECIMAL(4,1) fail on legal rounding. Compare the successful DECIMAL input and distinguish invalid suffixes and range errors. |
| 11 | TiFlash | Extra | 1 | `z <> 0` is false yet the other AND predicate fails. Inspect predicate reordering and staged filtering as well as expression evaluation. |
| 12 | TiKV | Missed | 1 | `v DIV z` with zero denominator succeeds. DIV stayed at root in the TiFlash plan. |
| 13 | TiKV | Missed | 2 | Adding a day to `9999-12-31` and DAYOFWEEK on a zero date succeed despite root errors 1441 and 1292. |
| 14 | TiKV | Extra | 1 | `IF(z=0,1,n+1)` raises 1690 on the unused addition. TiFlash also misses the standalone overflow, so success there cannot establish short-circuit behavior. |

### FAST SUM at the lower BIGINT bound

**Keep the input type of SUM.** The [incremental plan](https://github.com/pingcap/tidb/blob/02af11a6e8e2af00da02f4b027ca3bdd9986ad07/pkg/planner/mview/mview.go#L1435) computes `SUM(IF(added, x, -x))` with conversion to DECIMAL after IF in the observed plan. Negating `-9223372036854775808` requires a value above signed BIGINT's upper bound. Widening before negation can change IF type inference, the aggregate input type and result precision or type.

A separate insert followed by a delete of that single value reproduced FAST failure on both engines for each operation. COMPLETE DELTA APPLY succeeded after each failure. Skipping an unused branch may help inserts. Deletes actually need the negated value. We accept this boundary and count `sumneg` separately from the ten extra TiFlash FAST errors. The TiKV FAST probe covered this boundary only. The VARCHAR conversion failures in group 7 remain in scope.

## Decisions and alternatives

- **Scope changes to TiFlash.** Retain the existing flags. Where the receiver needs the full mode, populate `DAGRequest.SqlMode` only for `storeType == kv.TiFlash` using the effective execution session. Preserve field absence for TiKV. Sending it globally changed success into failure in 12 of 19 TiKV probes, including ordinary reads. Track TiKV findings independently.
- **Verify short-circuit evaluation before rollout.** The [last TiFlash step](2026-12-16-tiflash-strict-mode/implementation.md#4-evaluate-only-the-required-rows) reuses the failing inputs from the conversion and operator tests. [Branch argument construction](https://github.com/pingcap/tiflash/blob/60f351db6b9207355771deea773d392b4aad71cd/dbms/src/Flash/Coprocessor/DAGExpressionAnalyzerHelper.cpp#L80-L123) and the extra failures warrant tests of unselected branches, NULLs, constant folding and reordered predicates. A silent inner operation can mask eager evaluation.
- **Detect errors at their source.** Follow [conversion](https://github.com/pingcap/tiflash/blob/60f351db6b9207355771deea773d392b4aad71cd/dbms/src/Functions/FunctionsTiDBConversion.h#L453-L487), [division](https://github.com/pingcap/tiflash/blob/60f351db6b9207355771deea773d392b4aad71cd/dbms/src/Functions/divide.cpp#L94-L130) and [remainder](https://github.com/pingcap/tiflash/blob/60f351db6b9207355771deea773d392b4aad71cd/dbms/src/Functions/modulo.cpp#L67-L109) through vector and constant paths. Operators returning NULL or a number directly can bypass existing error handlers even with full SQL mode. Preserve statement-specific downgrades and unconditional errors.
- **If pushdown cannot preserve semantics**, consider keeping the error-producing expression and its controlling condition together at TiDB root. Blocking just the outer function can leave an implicit cast or partial aggregate below it. Redirecting all such work to TiKV still misses 19 errors in this sample. Measure whether a root fallback prevents an MPP plan or increases data transfer.

## Verification still needed

Repeat the matrix on the implementation revision. Inspect plans for expression placement and test strict modes, non-strict controls, `IGNORE` and ordinary SELECT on TiFlash Cop and MPP. Cover other refresh methods, partial aggregation across nodes, old and new TiFlash versions during upgrades and rollback, and retry after a failed refresh. Confirm TiKV wire behavior remains unchanged. Benchmark expression evaluation, refresh latency and fallback cost before enabling any broad pushdown restriction. These deployment and performance checks remain open.
