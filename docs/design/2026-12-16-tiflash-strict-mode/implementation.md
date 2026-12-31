# Enforce strict expression evaluation during TiFlash MV refresh

## Purpose / Big Picture

A materialized view (MV) can silently lose a group when TiFlash turns an invalid predicate into NULL. It can also store a plausible sum after parsing only the numeric prefix of a string. After this change, `REFRESH MATERIALIZED VIEW ... FAST` and `... COMPLETE DELTA APPLY` must reject the same evaluated inputs as a TiDB root write under the view's definition SQL mode. A valid refresh must still succeed when the bad input is confined to an unused branch.

The observable contract is the full set of MV rows and `mysql.tidb_mview_refresh_info.last_success_read_tso`. The latter is the timestamp through which the last successful refresh consumed changes. On failure both must stay unchanged. On a successful refresh with new source changes, compare every group and value with the reference result and check that the timestamp advances. Exact error text, error code translation and warning order are outside this phase. Keep existing warning behavior where possible.

This is a living ExecPlan governed by [PLANS.md](../../../PLANS.md). Update the four sections below at each handoff. The [investigation](../2026-12-16-tiflash-strict-mode.md) describes earlier cluster measurements. This plan describes work on the newer master revisions.

## Progress

- [x] (2026-12-21 06:43Z) Compare TiDB root writes with controls, inspect both refresh plans and decode serialized TiFlash requests before dispatch.
- [x] (2026-12-21 07:00Z) Rebase the investigation onto TiDB `9fcb9b887d` and separate the current baseline from the original cluster results.
- [x] (2026-12-21 07:21Z) Reproduce the [36 short-circuit predicates](short-circuit.md) on a four-column fixture and verify their signatures on both refresh paths.
- [x] (2026-12-22 10:32Z) 1. Preserve request settings and share expression error policy in TiFlash [#11463](https://github.com/pingcap/tiflash/pull/11463).
- [ ] 2a. Align integer and real targets, including the input of partial SUM, and shared CAST behavior in [TiFlash #11477](https://github.com/pingcap/tiflash/pull/11477).
- [ ] 2b. Align DECIMAL targets, including exponent parsing, rounding, precision checks and unsigned conversions.
- [ ] 2c. Align temporal CASTs, `MyTime` parsing and the related `DATE()` zero-date and warning behavior.
- [ ] 2d. Apply target field metadata to string, JSON and vector conversions.
- [ ] 3. Fix arithmetic, temporal, network and size checks in independently testable batches.
- [ ] 4. Reuse the existing masks for `multiIf`, `coalesce` and `elt`, check the IN rewrite and fix constant JSON path parsing.
- [ ] 5. Populate the two existing request fields in TiDB and verify the wire boundary.
- [ ] 6. Verify real refreshes, retry, compatibility and performance before rollout.

## Surprises & Discoveries

At [TiDB 9fcb9b887d](https://github.com/pingcap/tidb/commit/9fcb9b887d29b1cc808f66201ccfd45403253a4f), `RefreshMaterializedViewImplementStmt` already shares the INSERT statement setup. The historical prerequisite concerning PR #74796 is satisfied on this base. At [TiFlash f7a03174f7](https://github.com/pingcap/tiflash/commit/f7a03174f788f9dcd7e385c98cd6edb18eb0e398), `FunctionTiDBCast` still assumes that pushed value conversions only see SELECT policies. A real refresh request can reach a throwing CAST today.

The December 21 audit ran 268 single-row probes with vectorized expressions on and off. With vectorization on, 124 failed only on strict writes, 31 failed on both strict and loose writes and 113 succeeded on both. Of the 124, 121 had corresponding accepted MV definitions. One of those predicates, a Boolean conversion of JSON, stayed at root. A probe can exercise more than one function. These counts describe the chosen input set.

TiDB testkit marked the source, change log and view as replicated. Of 268 attempted definitions, 263 passed. Across 526 FAST and COMPLETE DELTA APPLY attempts, the first MPP dispatch of each was intercepted after serialization and before sending. MIN and MAX needed a mixed-engine retry for FAST index lookup. Across the requests, all 36 CAST signatures in the [inventory](coverage.md#cast-signatures) appeared on each refresh path. A compact trace follows.

    DAGRequest count    1570
    flags               2056 = IN_RESTRICTED_SQL (2048) + IN_INSERT_STMT (8)
    sql_mode            absent
    max_allowed_packet  absent

A missing `sql_mode` still permits CAST errors. With `flags=2056`, neither `IGNORE_TRUNCATE` nor `TRUNCATE_AS_WARNING` is set. The [string-to-integer conversion](https://github.com/pingcap/tiflash/blob/f7a03174f788f9dcd7e385c98cd6edb18eb0e398/dbms/src/Functions/FunctionsTiDBConversion.h#L453-L487) can call [truncation and overflow handlers](https://github.com/pingcap/tiflash/blob/f7a03174f788f9dcd7e385c98cd6edb18eb0e398/dbms/src/Flash/Coprocessor/DAGContext.cpp#L388-L419) that throw based on flags alone. Division by zero also depends on SQL mode.

The audit measured TiDB and the outgoing request. It did not execute TiFlash. Keep this evidence separate from the [90 original cases on a real cluster](refresh.md#results). A plan showing an engine name alone gives no proof that a particular expression ran there.

In a separate [short-circuit audit](short-circuit.md), 19 of 36 predicates differed between TiDB vectorized and scalar writes on at least one input. For example, two rows can select different ELT options. Vectorized execution can evaluate the first option on both rows and fail on the row that selected the second. Both refresh methods carried the same [target expression tree](short-circuit.md#request-signatures) for every predicate.

The FAST plan for `SUM(txt)` includes both `CastStringAsReal` and `CastRealAsString` in the [same expression](#2-align-conversion-semantics-before-aggregation). Test the numeric input directly in step 2a and replay the whole expression once both conversions are available.

The previous DECIMAL converter calls `TiDBConvertToInteger::toInt` to parse exponents. Step 2a retains that helper and its unsigned counterpart. Step 2b replaces the exponent parser and removes the old helpers. DECIMAL inputs converted to integer or real targets stay in 2a.

## Decision Log

- **2026-12-21 · MV scope.** Implement the receiver first using constructed requests. Send the extra fields only to TiFlash for MV maintenance with INSERT semantics in the first rollout. This narrows the earlier engine-wide proposal because the [compatibility experiment](compatibility.md) found 12 changed TiKV outcomes in 19 probes when SQL mode was sent globally. Keep ordinary DML eligibility and TiKV requests unchanged.
- **2026-12-21 · Release scope.** All six steps target one release. There are no intermediate releases. Test conversions and operators directly in steps 2 and 3, keeping `canThrow()` accurate as each function changes. Use those inputs for short-circuit and old-request regression tests in step 4. Test mixed-version upgrades with the complete implementation in step 6.
- **2026-12-21 · Compatibility.** Keep existing protocol fields and aggregate types. Treat a missing packet limit as unavailable. Preserve legacy behavior for missing request information and retain errors already determined by the statement flags. Never infer strictness from an internal session alone.
- **2026-12-21 · Uncertain baselines.** Track TiDB discrepancies separately. For any unresolved case that would change the committed result, keep the controlling expression, its conversions and dependent aggregation at TiDB root until its semantics are verified. Confirm placement before relying on this fallback.
- **2026-12-30 · CAST reviews.** Split step 2 by target type. Both follow-ups reuse the shared CAST policy from 2a and can be reviewed independently. Keep the related `DATE()` zero-date checks from 3b with temporal CASTs so both paths apply the same rules. Step 4 still covers short-circuit evaluation across operators.
- **2026-12-31 · DECIMAL targets.** Review the DECIMAL converter, its tests and its compatibility cases separately after 2a. Keep the temporal and string branches at their original commits so their incremental diffs remain stable.

## Outcomes & Retrospective

The four-column fixture reproduced all 144 strict write outcomes. The target predicate signatures also matched the wider fixture in all 72 captures. Step 1 landed in [TiFlash 51548b3f0a](https://github.com/pingcap/tiflash/commit/51548b3f0ab1189ff791200ebd3fbca993056b22). The TiDB sender change and real-cluster refresh checks remain open. Record each fix's failing input, selected signature, before/after result, engine revisions and outstanding exceptions here. Keep changes to the original observation tables separate from new measurements.

On December 30, targeted TiFlash builds passed 119 tests on the [original numeric branch](https://github.com/windtalker/tiflash/commit/84ce1471aba243917a4aaf71569ed9bbd4d4c20a), 131 with the [temporal changes](https://github.com/windtalker/tiflash/commit/08b9e1f933c84a8e9266b2dfd723f55c18fe1262) and 124 with the [string and vector changes](https://github.com/windtalker/tiflash/commit/54a04aa347682b5d725cba1327778ddf608dd296). A local merge of both follow-ups passed 136 tests. These are function and expression tests. Real FAST and COMPLETE DELTA APPLY refreshes remain open.

On December 31, the targeted build passed 77 tests at [the integer and real commit](https://github.com/windtalker/tiflash/commit/58baf57453f0179d178415bd11eb7bbd7a376508) and 83 at [the DECIMAL commit](https://github.com/windtalker/tiflash/commit/a2b39439756a7b2c9f1df04714614b450dd68947). Both runs used `--gtest_filter='StrictCast.*:TestTidbConversion.*:DAGContextTest.*:ShortCircuit.*'`. The six additional tests cover DECIMAL targets. The DECIMAL commit has the same Git tree as [the pre-split branch](https://github.com/windtalker/tiflash/commit/69a547e2325d07329b7689072fefa30d92a61e6b). The temporal and string branch tips are unchanged.

Direct TiDB writes at [edfca069d099](https://github.com/pingcap/tidb/commit/edfca069d099534fdbc03c8dd6215d2a41fd5d28) and TiFlash `CastStringAsReal` agreed on the malformed input to partial SUM. With `STRICT_TRANS_TABLES,NO_ZERO_DATE,NO_ZERO_IN_DATE,ERROR_FOR_DIVISION_BY_ZERO`, converting the VARCHAR value `'2x'` failed. Removing `STRICT_TRANS_TABLES` returned 2 with one warning. Both policies returned 2 for `'2e'` without a warning. The [DECIMAL note](https://github.com/windtalker/tiflash/blob/a2b39439756a7b2c9f1df04714614b450dd68947/docs/note/tidb_cast_strict_mode.md) records differences in exponent shifts and scale on permissive writes. The [temporal note](https://github.com/windtalker/tiflash/blob/08b9e1f933c84a8e9266b2dfd723f55c18fe1262/docs/note/tidb_temporal_cast_strict_mode.md) covers the stored year overflow and warning code differences.

## Context and Orientation

TiDB root is the SQL process evaluating an expression locally. TiFlash can execute pushed expressions in a coprocessor request (Cop) or a distributed parallel plan (MPP). Both carry a serialized `tipb.DAGRequest`. A signature identifies one typed implementation, such as `CastStringAsReal`. TiDB can insert it even if the SQL never mentions CAST.

In TiDB, `pkg/ddl/materialized_view.go` saves `DefinitionSQLMode` and `InitMViewSession` restores it. `pkg/executor/select.go` sets INSERT semantics, `pkg/util/misc.go` resolves type flags and `pkg/sessionctx/stmtctx/stmtctx.go` encodes `PushDownFlags()`. The strict non-read-only guard in `pkg/planner/optimize.go` exempts MV maintenance. Keep that distinction. The final row conversion in `pkg/executor/internal/util/mview_cast.go` cannot recover a group already discarded by a pushed filter.

FAST reads the change log and combines signed changes with the stored MV. COMPLETE DELTA APPLY recomputes the source groups and applies the differences. `pkg/planner/mview/mview.go` constructs additional IF, negation, count and extrema expressions for FAST. Look at the inputs of partial aggregates on each node as well as the final merge.

Use S for `STRICT_TRANS_TABLES,NO_ZERO_DATE,NO_ZERO_IN_DATE,ERROR_FOR_DIVISION_BY_ZERO`. L removes only `STRICT_TRANS_TABLES` from S. T enables only `STRICT_TRANS_TABLES`. A adds `ALLOW_INVALID_DATES` to S. Repeat key cases with `STRICT_ALL_TABLES` in place of `STRICT_TRANS_TABLES`, with empty mode, and as SELECT and INSERT IGNORE controls. For the latter two, test the effective policies even if the optimizer keeps the SQL at root. SUM definitions require strict mode. Use a plain root write for their loose controls.

## Plan of Work

### 1. Make error policy explicit in TiFlash

TiFlash #11463 added `DAGContext::initSQLSettings()` in `dbms/src/Flash/Coprocessor/DAGContext.cpp`. Cop, MPP, disaggregated and test contexts preserve the difference between absence and explicit zero for the 64-bit SQL mode and packet limit. Remote reads and disaggregated scans use `fillSQLSettings()` to forward flags and both optional fields. For regression tests use `checkContextConstructors` in `dbms/src/Flash/Coprocessor/tests/gtest_dag_context.cpp`.

`DAGContext::canThrowOnTruncate()` and `canThrowOnDivisionByZero()` expose the execution policy to `canThrow()` without appending warnings. Conversion overflow and recoverable invalid times follow the truncation policy. Each operator still needs to detect errors on the rows it evaluates. Compare with TiDB `pkg/expression/errors.go`, `pkg/errctx/context.go` and `pkg/util/misc.go`.

| Event | Required behavior |
| --- | --- |
| Invalid conversion or out-of-range target | Honor `IGNORE_TRUNCATE` and `TRUNCATE_AS_WARNING`. In a strict write without a downgrade, raise the conversion error. |
| Representable DECIMAL rounding | Preserve the rounded value even where TiDB emits a warning. |
| Non-NULL division by zero | Fail under S. Under T, L, SELECT or IGNORE follow TiDB's resolved nonfatal policy. Distinguish a NULL operand from a zero divisor. |
| Invalid temporal value | Check the applicable zero-date and calendar rules first. Avoid raising a second error after the statement policy downgraded one. |
| Unconditional operator error | Keep errors such as signed BIGINT arithmetic overflow fatal even with empty SQL mode, provided the row actually needs the result. |

Test a missing mode, a present zero, S, T and A with each relevant flag combination. Include bit 32 for `ALLOW_INVALID_DATES`. Run the context suite below. A SELECT with a strict mode must still pass the same nonfatal conversion control.

### 2. Align conversion semantics before aggregation

Review four changes by target type. Land 2a first, then apply the single DECIMAL commit from 2b. The two remaining diffs use their original numeric base `84ce1471ab`. After 2b, apply only the commit from each of 2c and 2d. They can land in either order.

| Review | Branch in `windtalker/tiflash` | Scope |
| --- | --- | --- |
| 2a · PR 1 [#11477](https://github.com/pingcap/tiflash/pull/11477) | [`feat/mv-refresh-strict-cast`](https://github.com/windtalker/tiflash/tree/feat/mv-refresh-strict-cast) | Integer and real targets, the input of partial SUM, CAST expression reuse, UNION, NULL handling and short-circuit evaluation for AND and OR. |
| 2b · [DECIMAL diff](https://github.com/windtalker/tiflash/compare/58baf57453f0179d178415bd11eb7bbd7a376508...a2b39439756a7b2c9f1df04714614b450dd68947) | [`feat/mv-refresh-strict-decimal-cast`](https://github.com/windtalker/tiflash/tree/feat/mv-refresh-strict-decimal-cast) | DECIMAL targets, including string exponents, rounding before precision checks, unsigned conversions and the [compatibility cases](https://github.com/windtalker/tiflash/blob/a2b39439756a7b2c9f1df04714614b450dd68947/docs/note/tidb_cast_strict_mode.md). |
| 2c · [Temporal diff](https://github.com/windtalker/tiflash/compare/84ce1471aba243917a4aaf71569ed9bbd4d4c20a...08b9e1f933c84a8e9266b2dfd723f55c18fe1262) | [`feat/mv-refresh-strict-temporal-cast`](https://github.com/windtalker/tiflash/tree/feat/mv-refresh-strict-temporal-cast) | Temporal targets, `dbms/src/Common/MyTime.cpp` parsing, rounding and time zone conversion, and the related `DATE()` zero-date and warning handling from step 3b. |
| 2d · [String diff](https://github.com/windtalker/tiflash/compare/84ce1471aba243917a4aaf71569ed9bbd4d4c20a...54a04aa347682b5d725cba1327778ddf608dd296) | [`feat/mv-refresh-strict-string-cast`](https://github.com/windtalker/tiflash/tree/feat/mv-refresh-strict-string-cast) | String output from all sources, including JSON and vectors. Preserve field metadata and check string lengths, binary padding against `max_allowed_packet` and vector dimensions. |

In 2a, use the policy from step 1 in both `FunctionTiDBCast::canThrow()` and execution. Compare conversion of a negative value to an unsigned target inside and outside UNION. Test a nullable column with an invalid value under a NULL mask. A skipped row must produce no warning or error, and the same invalid value on a required row must follow the statement flags. Repeat these checks for the new paths in 2b, 2c and 2d. Step 4 covers the consumers that decide which rows reach CAST.

For steps 2 and 3, use constructed requests with explicit settings to check each function's result or error on required rows. Keep `canThrow()` accurate as each operator changes. If the decision cannot be made safely at planning time, mark the function conservatively and measure the cost.

Use TiDB `pkg/expression/builtin_cast.go` and `builtin_cast_vec.go`, `pkg/types/convert.go` and `pkg/types/datum.go` as references. `newBaseBuiltinFuncWithTp` in `pkg/expression/builtin.go` and `WrapCastForAggArgs` in `pkg/expression/aggregation/base_func.go` explain conversions introduced by type inference. Inspect the serialized children of comparisons, truth tests, filters and partial aggregates.

The audit found strict-write differences in these 21 signatures. Each row describes an exact `Cast<source>As<target>` family. Use `dbms/src/Functions/FunctionsTiDBConversion.h` for the ordinary conversion templates. The JSON and vector string paths have separate implementations in `FunctionsJson.h` and `FunctionsVector.h`.

| Target | Sources | First tests and expected behavior under S |
| --- | --- | --- |
| Int | String, Decimal, Real | Reject an empty string, `2x`, `1.25` and `1e2` as integer text. Check rounded out-of-range Decimal and Real, signed boundaries and negative-to-unsigned exceptions. |
| Real | String | Reject `2x` and `2e+`. Preserve valid exponent syntax and the successful empty-string DOUBLE control. Check how much text the floating parser consumed. |
| Decimal | String, Real, Decimal, Int, Time | Reject malformed text and integer overflow after rounding. For Real, Decimal and String input `1.25`, `DECIMAL(4,1)` succeeds and `DECIMAL(1,1)` overflows. |
| String | String, Int, Real, Decimal, Time, Json, VectorFloat32 | Compare `CHAR(1)` truncation, multibyte length, trailing spaces and binary padding. Use a vector such as `[1,2]` to expose missing width checks. |
| Time | String, Int, Real, Decimal, Time | Separate bad syntax, invalid calendar dates, all-zero dates and partial zeros. Test stored `2024-01-00` converted to DATETIME under S and A. |

In 2b, compare exponent parsing with TiDB `pkg/types/helper.go` and `pkg/types/mydecimal.go`. Check that `1e 2` converts to `100.0` for `DECIMAL(4,1)` and that rounding `999.95` overflows this target. Check both strict rejection and the value retained on a permissive write.

In 2c, compare values, errors and warning counts with TiDB `pkg/types/time.go` and `pkg/expression/builtin_time.go`. Vary `NO_ZERO_DATE` and `NO_ZERO_IN_DATE` independently for CAST and `DATE()`. Check truncation after fractional digits. Rounding `0000-01-01 23:59:59.999999` to DATETIME(0) must yield `0000-01-02 00:00:00`. In UTC, validate `2024-02-30 00:00:00+01:00` before applying the offset, even under A. Without an offset, the [`allowdate` case](refresh.md#fixture-a-results-47-cases) with `2024-02-31` under A must retain its group.

In 2d, verify the target field metadata reaches each conversion. Compare character limits with byte limits for multibyte text and binary output. Test JSON and vector formatting with a narrow target, malformed JSON and vector dimension mismatches. Some failures are independent of strictness. Check the `CAST AS BINARY(N)` padding limit here and keep the other string functions in step 3d.

For each family include a valid value, NULL, a constant and a column, and an L control. Save each failing direct input for the paired branch tests in step 4. Compare the actual value after successful clipping or rounding. Preserve target precision, scale, signedness and nullability. Run the conversion suites below, then replay all [36 candidate signatures](coverage.md#cast-signatures) across the combined changes.

Validate the input to `SUM(txt)` separately. With `txt='2x'`, root fails under S. These are simplified shapes decoded from the two requests, with the condition and columns labelled for readability.

    FAST   CastStringAsReal(IfString(added, txt,
               CastRealAsString(UnaryMinusReal(CastStringAsReal(txt)))))
    DELTA  CastStringAsReal(txt)

Verify the direct `CastStringAsReal(txt)` failure before a partial sum can absorb the value. Try valid text as well. Replay both complete expression trees in step 4 with inserts, updates and deletes.

### 3. Fix operators in small batches

There are 22 directly sensitive scalar names in the current MV scope, counting aliases. The inventory also includes DAYNAME and GROUP_CONCAT, which this revision rejects in MV definitions. Keep each batch small enough to test separately. Run the matching function suite after each change. Collect the inputs for the full short-circuit tests in step 4.

**3a. Division, remainder and range errors.** Trace `DivideReal` and `DivideDecimal` to `tidbDivide` in `dbms/src/Functions/divide.cpp`, and the modulo signatures to `modulo.cpp`. Cover integer signedness combinations for remainder, real and decimal operands, constant divisors, constant NULL and mixed nullable columns. Call the policy only for a zero divisor on a selected row with two non-NULL operands. Under S, `v/z` and `v%z` with `v=150,z=0` fail, while `NULL/z` succeeds and returns NULL. Under T both zero-divisor expressions return NULL. The SQL integer `DIV` operator is outside this TiFlash entry.

In a separate change, test `plus.h`, `minus.h`, `multiply.h`, `negate.cpp`, `abs.cpp` and `FunctionsMath.h` for signed and unsigned overflow, non-finite DOUBLE results, EXP and POW. Keep `intloose` failing with empty SQL mode. Test `NO_UNSIGNED_SUBTRACTION` independently. Keep valid NULL results for negative SQRT and nonpositive LOG. Verify the standalone overflow first. Use the same input for the selected and skipped variants of `ifplus` in step 4.

**3b. Dates.** Step 2c covers the `DATE()` zero-date and warning checks shared with temporal CASTs. For the remaining functions follow `FunctionsConversion.h`, `FunctionsDateTime.h` and the date arithmetic rewrites in `DAGExpressionAnalyzerHelper.cpp`. Cover MONTHNAME, DATEDIFF, TIMESTAMPDIFF, DATE_FORMAT, DAYOFWEEK, DAYOFYEAR, LAST_DAY, STR_TO_DATE, DATE_ADD/ADDDATE and DATE_SUB/SUBDATE. Start with stored date columns, then repeat with text and numeric inputs to isolate CAST failures. Vary NO_ZERO_DATE and NO_ZERO_IN_DATE independently. Check month zero versus day zero in LAST_DAY, failed parsing in STR_TO_DATE and adding one day to `9999-12-31`.

**3c. Network addresses.** In `FunctionsCoding.h` change the path where both IPv6 and IPv4 parsing fail for INET6_ATON. Use the TiDB error policy from `pkg/expression/builtin_miscellaneous.go` and its vectorized counterpart. With `bad='abc'`, `INET6_ATON(bad) IS NOT NULL` fails under S and yields no group under L. Test valid IPv4, IPv6 and SQL NULL. Save the invalid address for the skipped-branch test in step 4. Keep INET_ATON separate pending the baseline decision below.

**3d. Result size.** In `FunctionsString.cpp` check CONCAT, CONCAT_WS, REPEAT, SPACE, LPAD and RPAD before allocating or growing a result. Compare with the step 2d controls for `CAST AS BINARY(N)` padding from String, Int, Real, Decimal and Time. Mirror TiDB `pkg/expression/builtin_string.go` and `padZeroForBinaryType`, including the conservative character-width calculation for UTF-8 padding. JSON and vector inputs did not show the same padding error. Keep those controls distinct.

With a synthetic limit of 8192 bytes, `REPEAT('2x',4096)` and `BINARY(8192)` fit. `REPEAT('2xx',2731)` and `BINARY(8193)` exceed it. Use column arguments to prevent folding. Expect a strict failure or the corresponding loose NULL. Cover zero lengths, empty strings, separators, NULL arguments, multibyte pads and lengths large enough to overflow a naive multiplication. Check sizes with bounded arithmetic before allocation. A missing field must never mean a zero-byte limit.

### 4. Evaluate only the required rows

A mask identifies which rows in a block need an expression. TiFlash already propagates `canThrow()` through expressions in `ExpressionActions::prepareShortCircuitActions` in `dbms/src/Interpreters/ExpressionActions.cpp`. The [existing interfaces](short-circuit.md#existing-support-and-scope) in `dbms/src/Functions/IFunction.h` and `IFunction.cpp` distinguish a function that consumes deferred arguments, a function safe to evaluate on a filtered block and a function that may throw.

**Verify the error declarations from steps 2 and 3.** Check that `canThrow()` reflects each tested error policy and that `executeWithMask` skips the bad rows, including through a nonthrowing wrapper. Run the selected and skipped cases with explicit SQL mode and packet limit. Then replay the captured request with `flags=2056` and both optional fields absent. Compare with the previous receiver, preserving flag-driven errors on required rows and checking that unused branches introduce no new failures.

**Run regression tests for the existing logical functions.** Exercise `and`, `or` and `two_value_and` in `FunctionsLogical.h`. Test a nullable first argument, an empty mask, all rows, mixed rows, reused expressions, shared eager consumers, constants and failed constant folding. A shared expression used by an unconditional output must still raise on a bad row required by that output.

For `z=0` and `bad='abc'` compare these predicates under S. The first succeeds with no group, the second fails, the third and fourth retain the group.

    z <> 0 AND CAST(bad AS SIGNED) > 0
    CAST(bad AS SIGNED) > 0 AND z <> 0
    IF(z <> 0 AND CAST(bad AS SIGNED) > 0, 0, 1) > 0
    z = 0 OR CAST(bad AS SIGNED) > 0

At the measured revisions, the first two became distinct ordered `Selection.conditions` entries. `DAGExpressionAnalyzer::buildFilterColumn` in `dbms/src/Flash/Coprocessor/DAGExpressionAnalyzer.cpp` combines them into `and` or `two_value_and`. The third retained `LogicalAnd` inside IF. Inspect the serialized order and scan filters. DRY RUN can print a different order. If the wrong rows reach a producer after a predicate moves to a scan, address that placement separately.

**Extend argument selection in three places.** For each consumer, start with the incoming mask when nested. Use `isShortCircuit()` to let the planner defer eligible arguments after the first. Intersect each child mask with the active rows, skip empty masks and preserve the row order, type and nullability of the output. An equivalent rewrite must defer the arguments before they are materialized.

1. [IF, CASE and IFNULL](short-circuit.md#branches-and-first-non-null-values) use `FunctionMultiIf` in `FunctionsConditional.h` and `FunctionsConditional.cpp`. Evaluate each condition on remaining rows, the result on true rows, and ELSE on the remainder. A NULL condition falls through. Guard any conversions to the result type inside the function. Exercise the implicit NULL ELSE and the IFNULL rewrite in `DAGExpressionAnalyzerHelper.cpp`. In `case1` even the next condition must be skipped.
2. For `FunctionCoalesce` in `FunctionsNull.h` and `FunctionsNull.cpp`, keep only unresolved rows after each argument. Its internal `multiIf` call comes too late to protect an argument already evaluated. Test the all-NULL result and `condcomixed`, which must fail on the single row and retain both mixed groups.
3. For [ELT](short-circuit.md#indexed-selection-with-elt), extend `FunctionElt` in `FunctionsString.cpp` or rewrite it to guarded branches. Evaluate the index once. Select option `i` only for active rows whose index is `i`. NULL and out-of-range indexes return NULL without reading an option. Require the one-row `elt` control to pass and `elty` to fail. Keep `condmixed` as a separate TiDB baseline decision.

**Verify the IN rewrite.** For [IN and NOT IN](short-circuit.md#dynamic-in-candidates), test `buildInFunction` with a constant match, a dynamic match, a miss and NULL. Confirm that the existing set lookup and logical comparisons preserve the required evaluations after rewriting.

**Defer constant JSON path parsing.** For [JSON_CONTAINS_PATH](short-circuit.md#json-path-parsing), change `doExecuteForTypeAndPathConst` in `FunctionsJson.h` to parse and cache each constant path only when an active row reaches it. Stop `one` at a hit and `all` at a miss. Require `jpone` and `jpall` to succeed and `jpmiss` to fail. The `jpexpr` discrepancy concerns evaluation of an argument before parsing.

Add paired selected and skipped tests to `gtest_short_circuit.cpp` and the function suites below. Cover CAST, ABS, malformed JSON and division, nested guards, masks shared across branches and FAST-generated IF expressions. Verify both the successful values and a failure with the same invalid input selected. Treat [NULL operands](short-circuit.md#null-operands) according to each function's rules. A blanket skip after the first NULL would hide required comparison errors.

**Replay the generated FAST expressions.** Check both `SUM(txt)` trees from step 2. For signed BIGINT the FAST shape is `CastIntAsDecimal(IfInt(added, x, UnaryMinusInt(x)))`. An insert of the minimum BIGINT must skip the negation. A deletion really needs it and may overflow. Preserve the [documented FAST boundary](../2026-12-16-tiflash-strict-mode.md#fast-sum-at-the-lower-bigint-bound) and aggregate result type. Test an isolated delete after a successful baseline refresh in step 6.

### 5. Send the effective TiDB settings to TiFlash

After the direct and guarded receiver tests in steps 1 through 4 pass, change `ConstructDAGReq` in `pkg/executor/internal/builder/builder_utils.go`. Use the execution session already supplying the flags and time zone. Keep the existing `sc.PushDownFlags()` call and add the following assignment immediately after it.

    vars := ctx.GetSessionVars()
    if storeType == kv.TiFlash && vars.InMViewMaintenance && sc.InInsertStmt {
        mode := uint64(vars.SQLMode)
        limit := vars.MaxAllowedPacket
        dagReq.SqlMode = &mode
        dagReq.MaxAllowedPacket = &limit
    }

Use the MV definition's restored SQL mode and the active evaluation session's packet limit. The latter is read by `GetMaxAllowedPacket` in `pkg/expression/sessionexpr/sessionctx.go`. Verify that the expressions were built with this same limit. Do not assume that a setting on the caller, a global change or the definition's SQL mode persists a packet size. Test with an explicit zero SQL mode and a nondefault packet size.

Use `buildMockDAGRequest` in `pkg/executor/table_readers_required_rows_test.go` as a starting point for a new `TestMViewTiFlashDAGRequest` in package `pkg/executor`. Construct valid plans for each store. Check optional pointer presence after marshal and unmarshal, values, flags, time zone and division precision. Test the TiFlash write case, ordinary SELECT, a non-MV statement, a maintenance read and a TiKV request. Check that a pooled session restores prior state. A getter returning zero cannot distinguish explicit zero from absence.

Verify the table reader in `pkg/executor/builder.go` and every serialized fragment in `pkg/executor/internal/mpp/local_mpp_coordinator.go`. Extend `TestMaterializedViewRefreshCastValues` in `pkg/executor/test/materializedview/materialized_view_refresh_test.go` with opposite caller and definition modes. Exercise both refresh paths. The TiDB tests below must fail on the missing-field assertions before the change and pass afterward. Preserve every previously absent TiKV field, including those in the compatibility probes.

### 6. Validate on real TiFlash and roll out

Start on an isolated cluster built from the two candidate revisions. Use the smoke test below followed by both [fixture tables](refresh.md#inputs). Recreate the views before each independent run so a successful method cannot consume the next method's log. Compare rows, timestamp, expected errors, retry and expression placement. Run FAST and COMPLETE DELTA APPLY with multiple groups split across TiFlash nodes. Include changed rows with a zero count, repeated extrema and removal of the last minimum or maximum. An index lookup during FAST MIN/MAX can require a mixed plan. Check where each expression ran.

Repeat the [23 compatibility probes](compatibility.md#reproduction) for ordinary reads and writes. Exercise TiFlash Cop with `tidb_allow_tiflash_cop=ON` and `tidb_allow_mpp=OFF` where a Cop plan is available. Compare MPP with `tidb_enforce_mpp=ON`. Report a route that stayed at root as uncovered. Run separate regressions for COMPLETE IN PLACE and COMPLETE OUT OF PLACE since another maintenance INSERT can satisfy the sender condition. Keep broader strict DML pushdown and TiKV fixes out of these changes.

Test old/old, old/new, new/old and new/new TiDB/TiFlash pairs. The first pair is the historical control. Deploy the receiver before the sender. During a mixed rollout, keep affected refreshes off unverified workers or pause them. A sender cannot infer receiver support from an existing protobuf tag. Compare refresh time, rows and bytes transferred, and peak memory on clean data and on selective guards with sparse and dense masks. Record regressions and the plan change responsible before broadening scope.

## Concrete Steps

### TiFlash checks for steps 1 through 4

Run from the TiFlash repository root with submodules and the development toolchain available. Configure once, then rebuild `unit-tests` after each edit. Reproduce each new failing case on its parent revision before applying the fix. Keep tests in the existing suites where possible. Check the test counts, especially after renaming a suite.

    cmake --preset dev
    cmake --build --preset unit-tests
    tests=cmake-build-debug/dbms/gtests_dbms
    "$tests" --gtest_filter='DAGContextTest.*'
    "$tests" --gtest_filter='TestTidbConversion.*:TestCastJsonAsString.*:Vector.*'
    "$tests" --gtest_filter='TestBinaryArithmeticFunctions.*:TestInetAtonNtoa.*'
    "$tests" --gtest_filter='TestDateOrDatetimeToSomething.*:TestDateTimeDayMonthYear.*:TestLastDay.*:TestTimestampDiff.*:Dateadd.*:Datesub.*'
    "$tests" --gtest_filter='StringTidbConcat.*:StringRepeatTest.*:StringSpace.*:StringPad.*'
    "$tests" --gtest_filter='ShortCircuit.*:Logical.*:TwoValueAnd.*:TestIfNull.*:CoalesceTest.*'
    "$tests" --gtest_filter='TestFunctionElt.*:TestJsonContainsPath.*'

### TiDB checks for step 5

Run from the TiDB root after adding the proposed request test. Adding a top-level test triggers Bazel metadata regeneration in this repository. The package test wrapper enables failpoints and cleans up afterward. Confirm the named tests actually run, including the source truncation and target conversion subtests.

    make bazel_prepare
    ./tools/check/failpoint-go-test.sh pkg/executor -run '^TestMViewTiFlashDAGRequest$' -count=1 -v
    ./tools/check/failpoint-go-test.sh pkg/executor/test/materializedview -run '^TestMaterializedViewRefresh(CastValues|SessionVars|FastDryRun)$' -count=1 -v
    make lint

### Cluster smoke test for step 6

Use a fresh, disposable schema in a SQL client. Run statements individually. Start with a valid group so a failed refresh also tests preservation of existing rows.

    SET tidb_mview_enable = ON;
    SET sql_mode = 'STRICT_TRANS_TABLES,NO_ZERO_DATE,NO_ZERO_IN_DATE,ERROR_FOR_DIVISION_BY_ZERO';
    CREATE TABLE src (g INT NOT NULL, v VARCHAR(8) NOT NULL);
    CREATE MATERIALIZED VIEW LOG ON src(g,v);
    INSERT INTO src VALUES (1,'1');
    CREATE MATERIALIZED VIEW mv_cast (g,c) REFRESH FAST AS
      SELECT g,COUNT(*) FROM src WHERE CAST(v AS SIGNED)>0 GROUP BY g;
    ALTER TABLE src SET TIFLASH REPLICA 1;
    ALTER TABLE `$mlog$src` SET TIFLASH REPLICA 1;
    ALTER TABLE mv_cast SET TIFLASH REPLICA 1;
    SELECT table_name, available FROM information_schema.tiflash_replica
      WHERE table_schema = DATABASE() AND table_name IN ('src','$mlog$src','mv_cast');

Wait for all three replicas to report `AVAILABLE=1`. Insert one invalid row. Compare with a root INSERT under the definition mode. Only the scan and LIMIT should be pushed into TiKV. The root INSERT must fail with 1292.

    INSERT INTO src VALUES (2,'2x');
    SET tidb_isolation_read_engines = 'tikv,tidb';
    CREATE TEMPORARY TABLE expected LIKE mv_cast;
    EXPLAIN FORMAT='brief' INSERT INTO expected
      SELECT g,COUNT(*) FROM (SELECT * FROM src LIMIT 1000) t
      WHERE CAST(v AS SIGNED)>0 GROUP BY g;
    INSERT INTO expected
      SELECT g,COUNT(*) FROM (SELECT * FROM src LIMIT 1000) t
      WHERE CAST(v AS SIGNED)>0 GROUP BY g;

Use a fresh refresh session in the same schema with the opposite caller mode. Save the output of the last two SELECTs. Repeat both SELECTs after each attempt.

    SET tidb_mview_enable = ON;
    SET sql_mode = '';
    SET tidb_enforce_mpp = ON;
    SET tidb_mview_maintain_isolation_read_engines = 'tiflash,tidb';
    SELECT * FROM mv_cast ORDER BY g;
    SELECT last_success_read_tso FROM mysql.tidb_mview_refresh_info
      WHERE mview_id = (SELECT tidb_table_id FROM information_schema.tables
                        WHERE table_schema = DATABASE() AND table_name = 'mv_cast');

Run one pair per fresh fixture. Inspect DRY RUN for the cast in a TiFlash selection. Verify `CastStringAsInt` on the wire before attributing success or failure to TiFlash. Retry the failing command without changing input.

    REFRESH MATERIALIZED VIEW mv_cast FAST DRY RUN;
    REFRESH MATERIALIZED VIEW mv_cast FAST;

    REFRESH MATERIALIZED VIEW mv_cast COMPLETE DELTA APPLY DRY RUN;
    REFRESH MATERIALIZED VIEW mv_cast COMPLETE DELTA APPLY;

Each attempt must fail, leave exactly `(1,1)` and retain the saved timestamp. On a fresh fixture change only the predicate to `IF(g=2,1,CAST(v AS SIGNED))>0`. Both paths must now succeed with `(1,1),(2,1)` and a later timestamp. Also recreate the original view under L and refresh under S to check the reverse override. It must succeed and retain both groups.

## Validation and Acceptance

For every failure keep the input columns and types, definition mode, effective flags, packet limit, execution method, actual signature and location, reference outcome, rows and timestamps. Use the root INSERT with a cloned target for value comparisons. A COUNT-only predicate check can miss wrong values. Track successful root fallbacks separately from TiFlash function coverage.

Replay the [short-circuit matrix](short-circuit.md#reproduce-the-root-writes) under both settings of `tidb_enable_vectorized_expression`. Use cases where the settings agree to verify selected and skipped errors. For disagreements in mixed ELT, dynamic IN, path argument expressions and NULL handling, record the chosen TiDB semantics and repeat with the same rows in one chunk and in separate chunks. Until resolved, apply the root fallback decision above to affected expressions. Confirm that the controlling expression and all throwing children stay together.

Resolve four additional TiDB baselines from the initial audit before using them to approve a TiFlash change. Under S with a stored `2024-01-00`, vectorized WEEKOFYEAR returned no group for the predicate `>0` and TO_DAYS and TO_SECONDS retained the group. With vectorization disabled all three failed with 1292. For invalid `INET_ATON('abc')` passed via a column, vectorized evaluation returned NULL, and non-vectorized evaluation failed with 1411 even in loose mode. Compare both `tidb_enable_vectorized_expression` settings. For `CAST('2x' AS DECIMAL(8,2))` both settings failed in strict writes, with different error codes. This already agrees on the phase-one contract.

Track `NullEQJson` separately. TiDB emitted it for a JSON null-safe comparison, while the corresponding mapping in `dbms/src/Flash/Coprocessor/DAGUtils.cpp` is commented out. Reproduce the unsupported-signature path independently of strictness. Do not broaden JSON pushdown to solve this issue.

## Idempotence and Recovery

Use one new schema per fixture and method. Capture the state before retrying an error. Correcting the base row can still leave the old bad value in the log, so a successful recovery may need COMPLETE DELTA APPLY after correction. Verify the recomputed contents and timestamp, then apply a new valid change and confirm FAST resumes without duplicate counts. Never edit the watermark manually.

If a new error or silent mismatch appears during rollout, pause affected refreshes, stop sending the new fields by reverting the TiDB change first, and repeat the old-request controls before rolling back TiFlash. Treat earlier successful refreshes that may have lost errors as suspect. Compare them against a verified root recomputation and rebuild affected views through a verified path before resuming.

## Artifacts and Notes

Use the [original input and result tables](refresh.md), [short-circuit cases](short-circuit.md), [engine compatibility controls](compatibility.md) and [function inventory](coverage.md) as the regression index. Add a new dated result set when the cluster checks run. Include selected and skipped inputs, packet boundaries, the actual request tree and results after retry.

## Interfaces and Dependencies

Both [TiDB's tipb revision](https://github.com/pingcap/tipb/blob/50c2ce536d1acfea10fbb0c0e895f31f6719eb26/proto/select.proto#L143-L159) and [TiFlash's tipb revision](https://github.com/pingcap/tipb/blob/7c87d589c7b014e94383f5fc0a90e69b79399429/proto/select.proto#L143-L159) already define `optional uint64 sql_mode = 9` and `optional uint64 max_allowed_packet = 13` in `DAGRequest`. Keep the wire format and `ConstructDAGReq` signature unchanged. TiFlash checks `has_sql_mode()` and `has_max_allowed_packet()` on the wire. Use `DAGContext::hasSQLMode()` and `std::optional<UInt64> DAGContext::getMaxAllowedPacket() const` to distinguish absent fields from explicit zeros. Use the existing `bool canThrow() const` interface when exposing error behavior to expression planning.

Revision note · 2026-12-21. Added the receiver-first sequence, scoped sender change and real-cluster acceptance criteria after inspecting the master request path. Moved short-circuit evaluation to the last TiFlash step so direct operator behavior can be tested independently. Consolidated old-request and skipped-branch checks in step 4 because no intermediate build will ship.

Revision note · 2026-12-30. Recorded the merged receiver policy and split CAST work into three reviews so temporal and string changes can be tested independently against the shared numeric CAST branch.

Revision note · 2026-12-31. Split DECIMAL targets into step 2b and updated the incremental comparisons, verification results and merge order. Temporal and string conversions are now steps 2c and 2d.
