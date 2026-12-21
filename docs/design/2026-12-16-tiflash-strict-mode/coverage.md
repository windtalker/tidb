# Pushdown inventory

[Back to the investigation](../2026-12-16-tiflash-strict-mode.md)

For the current implementation order and the 21 CAST signatures with strict-write differences, see the [conversion plan](implementation.md#2-align-conversion-semantics-before-aggregation). The [short-circuit audit](short-circuit.md) maps conditional functions to TiFlash implementations and covers dynamic IN candidates, JSON paths and NULL operands. The tables below preserve the original experiment's coverage.

These are static candidates at the measured TiDB revision. The [scalar dispatch](https://github.com/pingcap/tidb/blob/02af11a6e8e2af00da02f4b027ca3bdd9986ad07/pkg/expression/infer_pushdown.go#L292) and [aggregate dispatch](https://github.com/pingcap/tidb/blob/02af11a6e8e2af00da02f4b027ca3bdd9986ad07/pkg/expression/aggregation/aggregation.go#L319) include 148 scalar and 11 aggregate AST names, including aliases and internal functions. The measured MV definition supports COUNT, SUM, MIN and MAX, with SUM taking a column. Signatures, types, engine versions and the pushdown blacklist further constrain actual plans.

Case references include indirect conversions and downstream consumers. Treat these as leads for additional tests. A blank entry means no case was associated in the inventory. Verify the actual expression and signature in the plan and serialized request before claiming coverage.

## AST names

### Temporal conversion and range (33)

`Date`, `Year`, `Month`, `Day`, `Quarter`, `DayName`, `MonthName`, `DateDiff`, `TimestampDiff`, `DateFormat`, `FromUnixTime`, `DayOfWeek`, `DayOfMonth`, `DayOfYear`, `LastDay`, `WeekOfYear`, `ToSeconds`, `FromDays`, `ToDays`, `Hour`, `Minute`, `Second`, `MicroSecond`, `TimeToSec`, `DateAdd`, `AddDate`, `DateSub`, `SubDate`, `UnixTimestamp`, `Extract`, `StrToDate`, `Sysdate`, `GetFormat`.

| AST name | Related cases |
| --- | --- |
| `Year` | year |
| `MonthName` | datemonth |
| `DateDiff` | datediff |
| `TimestampDiff` | tz |
| `DateFormat` | format |
| `DayOfWeek` | dayofweek |
| `ToDays` | todays |
| `DateAdd` | dateadd |
| `DateSub` | datesub |
| `StrToDate` | strdate, strdt |

### Strings, encoding and formatting (23)

`ASCII`, `Length`, `Trim`, `Position`, `Format`, `Elt`, `LTrim`, `RTrim`, `Substr`, `Substring`, `Left`, `Right`, `CharLength`, `SubstringIndex`, `Reverse`, `Replace`, `Upper`, `Ucase`, `Lower`, `Lcase`, `Hex`, `Unhex`, `Bin`.

### Implicit conversion, comparisons and NULL (17)

`GE`, `LE`, `EQ`, `NE`, `NullEQ`, `LT`, `GT`, `In`, `IsNull`, `Like`, `Ilike`, `Strcmp`, `Least`, `Greatest`, `IsTruthWithNull`, `IsTruthWithoutNull`, `IsFalsity`.

| AST name | Related cases |
| --- | --- |
| `GT` | compare, empty |

### Math, rounding and base conversion (15)

`Floor`, `Ceil`, `Ceiling`, `Sqrt`, `Log`, `Log2`, `Log10`, `Ln`, `Sign`, `Radians`, `Degrees`, `Conv`, `CRC32`, `Round`, `Truncate`.

| AST name | Related cases |
| --- | --- |
| `Sqrt` | sqrt |
| `Ln` | log |

### Aggregates and internal aggregates (11)

`AggFuncCount`, `AggFuncMin`, `AggFuncMax`, `AggFuncMaxCount`, `AggFuncMinCount`, `AggFuncFirstRow`, `AggFuncApproxCountDistinct`, `AggFuncSum`, `AggFuncSumInt`, `AggFuncAvg`, `AggFuncGroupConcat`.

| AST name | Related cases |
| --- | --- |
| `AggFuncCount` | All 90 cases include COUNT(*) |
| `AggFuncSum` | sumtxt, sumbad, sumint, sumdec, sumhuge, sumneg, sumvalid, sumdouble, sumfrac |

### Vectors, full-text search and grouping (10)

`VecDims`, `VecL1Distance`, `VecL2Distance`, `VecNegativeInnerProduct`, `VecCosineDistance`, `VecL2Norm`, `VecAsText`, `FTSMatchWord`, `FTSMysqlMatchAgainst`, `Grouping`.

### Arithmetic and numeric range (10)

`UnaryMinus`, `Plus`, `Minus`, `Div`, `Mul`, `Abs`, `Mod`, `Exp`, `Pow`, `Power`.

| AST name | Related cases |
| --- | --- |
| `UnaryMinus` | minus, sumneg |
| `Plus` | plus, fadd, real, abc, intloose |
| `Minus` | sub |
| `Div` | div, divreal, fdiv, divoff, nullzero |
| `Mul` | times, fmul |
| `Abs` | abs, ifabs |
| `Mod` | mod, dmod, decmod, nozero |
| `Exp` | exp |
| `Pow` | pow |

### JSON input and paths (9)

`JSONLength`, `JSONDepth`, `JSONExtract`, `JSONUnquote`, `JSONObject`, `JSONArray`, `JSONContainsPath`, `JSONValid`, `JSONKeys`.

| AST name | Related cases |
| --- | --- |
| `JSONLength` | ifjson |
| `JSONExtract` | json |
| `JSONValid` | jsonvalid |

### Logic and bit operations (7)

`UnaryNot`, `BitNeg`, `Xor`, `And`, `Or`, `RightShift`, `LeftShift`.

### String length limits (6)

`Concat`, `ConcatWS`, `Repeat`, `Lpad`, `Rpad`, `Space`.

### Conditional evaluation (6)

`LogicOr`, `LogicAnd`, `If`, `Ifnull`, `Case`, `Coalesce`.

| AST name | Related cases |
| --- | --- |
| `LogicOr` | orexpr |
| `LogicAnd` | andexpr |
| `If` | if, guard, ifplus, ifdate, ifabs, ifjson |
| `Ifnull` | ifnull |
| `Case` | case |
| `Coalesce` | coalesce |

### Network addresses (6)

`InetNtoa`, `InetAton`, `Inet6Ntoa`, `Inet6Aton`, `IsIPv4`, `IsIPv6`.

### Regular expressions (5)

`Regexp`, `RegexpLike`, `RegexpInStr`, `RegexpSubstr`, `RegexpReplace`.

### Casts (1)

`Cast`.

| AST name | Related cases |
| --- | --- |
| `Cast` | ints, intabc, intempty, intbig, real, abc, compare, empty, decstr, decabc, decimal, decround, char, date, zerodate, datebad, smallint, realbig, realtodec, bigtodec, strround, decdec, fracint, exponent, wrongexp, numdate, timezero |

## CAST signatures

Both TiFlash source snapshots (60f351db6 and 9dfacdaa1) contain the same direct DAGUtils mappings for these 36 candidates. The cases are grouped by source and destination types. The experiment did not capture each serialized signature.

| Signature | TiFlash function | Related cases |
| --- | --- | --- |
| `CastDecimalAsInt` | `tidb_cast` |  |
| `CastIntAsInt` | `tidb_cast` |  |
| `CastRealAsInt` | `tidb_cast` | signed, realbig |
| `CastTimeAsInt` | `tidb_cast` |  |
| `CastStringAsInt` | `tidb_cast` | ints, intabc, intempty, intbig, smallint, fracint, exponent, wrongexp |
| `CastIntAsReal` | `tidb_cast` |  |
| `CastRealAsReal` | `tidb_cast` |  |
| `CastStringAsReal` | `tidb_cast` | real, abc, compare, sumtxt, sumbad, sumfrac, sumvalid |
| `CastTimeAsReal` | `tidb_cast` |  |
| `CastDecimalAsReal` | `tidb_cast` |  |
| `CastDecimalAsDecimal` | `tidb_cast` | decdec |
| `CastIntAsDecimal` | `tidb_cast` | decimal, loosedecimal |
| `CastRealAsDecimal` | `tidb_cast` | decround, realtodec |
| `CastTimeAsDecimal` | `tidb_cast` |  |
| `CastStringAsDecimal` | `tidb_cast` | decstr, decabc, strround, bigtodec, validstr |
| `CastDecimalAsString` | `tidb_cast` |  |
| `CastIntAsString` | `tidb_cast` |  |
| `CastRealAsString` | `tidb_cast` |  |
| `CastTimeAsString` | `tidb_cast` |  |
| `CastStringAsString` | `tidb_cast` | char |
| `CastJsonAsString` | `cast_json_as_string` |  |
| `CastDecimalAsTime` | `tidb_cast` |  |
| `CastIntAsTime` | `tidb_cast` | numdate |
| `CastRealAsTime` | `tidb_cast` |  |
| `CastTimeAsTime` | `tidb_cast` | normdate |
| `CastStringAsTime` | `tidb_cast` | date, zerodate, datebad, timezero, allowdate, zerooff |
| `CastTimeAsDuration` | `tidb_cast` |  |
| `CastVectorFloat32AsString` | `cast_vector_float32_as_string` |  |
| `CastVectorFloat32AsVectorFloat32` | `cast_vector_float32_as_vector_float32` |  |
| `CastIntAsJson` | `cast_int_as_json` |  |
| `CastRealAsJson` | `cast_real_as_json` |  |
| `CastDecimalAsJson` | `cast_decimal_as_json` |  |
| `CastStringAsJson` | `cast_string_as_json` | json |
| `CastTimeAsJson` | `cast_time_as_json` |  |
| `CastDurationAsJson` | `cast_duration_as_json` |  |
| `CastJsonAsJson` | `cast_json_as_json` |  |
