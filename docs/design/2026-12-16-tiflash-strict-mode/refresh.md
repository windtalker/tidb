# MV refresh experiment

See [scope and decisions](../2026-12-16-tiflash-strict-mode.md) for the tested revisions and group IDs. Reproduce on a disposable deployment with the MV changes in [#74796](https://github.com/pingcap/tidb/pull/74796). Use a fresh schema per fixture. Enable `tidb_mview_enable` in each session.

## Inputs

For each fixture create the source, log and all corresponding views **before** inserting any data. Configure one TiFlash replica for `src`, `$mlog$src` and each view. Wait for `AVAILABLE = 1` in `information_schema.tiflash_replica`. Insert the specified rows once. Each case uses its own view.

### Fixture A

```sql
CREATE TABLE src (
  g INT NOT NULL, v INT NOT NULL, z INT NOT NULL, n BIGINT NOT NULL,
  lo BIGINT NOT NULL, f DOUBLE NOT NULL, txt VARCHAR(24) NOT NULL,
  bad VARCHAR(20) NOT NULL, blank VARCHAR(20) NOT NULL, huge VARCHAR(50) NOT NULL,
  ds VARCHAR(24) NOT NULL, zs VARCHAR(24) NOT NULL, dd DATE NOT NULL,
  bigdec DECIMAL(65,0) NOT NULL
);
CREATE MATERIALIZED VIEW LOG ON src(g,v,z,n,lo,f,txt,bad,blank,huge,ds,zs,dd,bigdec);

-- After creating the views and waiting for replicas
INSERT INTO src VALUES
  (2,150,0,9223372036854775807,-9223372036854775808,1.25,'2x','abc','',
   '999999999999999999999999','2024-02-31','0000-00-00','9999-12-31',REPEAT('9',65));
```

### Fixture B

```sql
CREATE TABLE src (
  g INT NOT NULL, v INT NOT NULL, z INT NOT NULL, n BIGINT NOT NULL,
  lo BIGINT NOT NULL, f DOUBLE NOT NULL, txt VARCHAR(24) NOT NULL,
  bad VARCHAR(20) NOT NULL, huge VARCHAR(50) NOT NULL, ds VARCHAR(24) NOT NULL,
  dd DATE NOT NULL, bigdec DECIMAL(65,0) NOT NULL, hugef DOUBLE NOT NULL,
  frac VARCHAR(10) NOT NULL, df DECIMAL(6,2) NOT NULL, sci VARCHAR(20) NOT NULL,
  wrong VARCHAR(20) NOT NULL, lowd DATE NOT NULL, partial VARCHAR(20) NOT NULL, missing INT
);
CREATE MATERIALIZED VIEW LOG ON src(
  g,v,z,n,lo,f,txt,bad,huge,ds,dd,bigdec,hugef,frac,df,sci,wrong,lowd,partial,missing
);

-- Two identical rows after creating the views and waiting for replicas
INSERT INTO src VALUES
  (2,150,0,9223372036854775807,-9223372036854775808,1.25,'2x','abc',
   '999999999999999999999999','2024-02-31','9999-12-31',REPEAT('9',65),
   1e308,'1.25',1.25,'1e2','2e+','1000-01-01','2024-00-01',NULL),
  (2,150,0,9223372036854775807,-9223372036854775808,1.25,'2x','abc',
   '999999999999999999999999','2024-02-31','9999-12-31',REPEAT('9',65),
   1e308,'1.25',1.25,'1e2','2e+','1000-01-01','2024-00-01',NULL);
```

## Method

Use the same mode for definition and root control. S is `STRICT_TRANS_TABLES,ERROR_FOR_DIVISION_BY_ZERO,NO_ZERO_DATE,NO_ZERO_IN_DATE`. T is `STRICT_TRANS_TABLES` alone. A adds `ALLOW_INVALID_DATES` to S. Empty means `sql_mode=''`.

For a predicate case, substitute the expression in `WHERE` and select `g, COUNT(*)` into `(g,c)`. For SUM cases, use `WHERE TRUE` and include the indicated SUM between g and COUNT. The following example shows `sumtxt` with fixture A.

```sql
SET tidb_mview_enable = 1;
SET sql_mode = 'STRICT_TRANS_TABLES,ERROR_FOR_DIVISION_BY_ZERO,NO_ZERO_DATE,NO_ZERO_IN_DATE';
ALTER TABLE src SET TIFLASH REPLICA 1;
ALTER TABLE `$mlog$src` SET TIFLASH REPLICA 1;
CREATE MATERIALIZED VIEW mv_sumtxt (g,s,c) REFRESH FAST AS
  SELECT g,SUM(txt),COUNT(*) FROM src WHERE TRUE GROUP BY g;
ALTER TABLE mv_sumtxt SET TIFLASH REPLICA 1;
-- Wait for replicas, then insert the fixture A row.

-- Root control in a separate session with the same SQL mode
SET tidb_isolation_read_engines = 'tikv,tidb';
CREATE TEMPORARY TABLE tmp LIKE mv_sumtxt;
INSERT INTO tmp(g,s,c)
  SELECT g,SUM(txt),COUNT(*) FROM (SELECT * FROM src LIMIT 1000) t WHERE TRUE GROUP BY g;
SELECT * FROM tmp ORDER BY g;

-- Refresh session
SET tidb_enforce_mpp = ON;
SET tidb_mview_maintain_isolation_read_engines = 'tiflash,tidb';
REFRESH MATERIALIZED VIEW mv_sumtxt FAST;
REFRESH MATERIALIZED VIEW mv_sumtxt COMPLETE DELTA APPLY;
SET tidb_enforce_mpp = OFF;
SET tidb_mview_maintain_isolation_read_engines = 'tikv,tidb';
REFRESH MATERIALIZED VIEW mv_sumtxt COMPLETE DELTA APPLY;
```

Run each statement separately so an expected error does not interrupt later checks. Use `EXPLAIN FORMAT='brief'` on the root insert. The LIMIT retains all input rows and only scan and limit work appeared in TiKV coprocessors. Append `DRY RUN` to each refresh first. Verify `mpp[tiflash]` or `cop[tikv]` and locate the expression in the plan. An engine appearing in a plan does not guarantee that it evaluates the tested expression.

Compare the following before and after **each** refresh on the same MV. A failed later attempt may retain rows from a successful earlier one.

```sql
SELECT last_success_read_tso FROM mysql.tidb_mview_refresh_info
WHERE mview_id = (SELECT tidb_table_id FROM information_schema.tables
                  WHERE table_schema = DATABASE() AND table_name = 'mv_sumtxt');
SELECT * FROM mv_sumtxt ORDER BY g;
```

## Results

F and D denote TiFlash FAST and COMPLETE DELTA APPLY. K denotes TiKV COMPLETE DELTA APPLY. Each successful cell shows the row in column order or ∅ for an empty result. `9×65` denotes the 65-digit number consisting of nines. E followed by a number gives the observed error code. Across all 270 refreshes, successes advanced the TSO and failures preserved the prior TSO and rows. A dash in the ID column indicates agreement on success and rows or a failure on all paths. The FAST boundary is counted separately.

### Fixture A results (47 cases)

| Case | ID | Mode | Predicate or aggregate | Root | F | D | K |
| --- | --- | --- | --- | --- | --- | --- | --- |
| ints | 6 | S | `cast(txt as signed)>0` | E1292 | (2,1) | (2,1) | E1292 |
| intabc | – | S | `cast(bad as signed)>0` | E1292 | E1105 | E1105 | E1292 |
| intempty | 6 | S | `cast(blank as signed)>0` | E1292 | ∅ | ∅ | E1292 |
| intbig | – | S | `cast(huge as signed)>0` | E1690 | E1105 | E1105 | E1690 |
| real | 6 | S | `txt+0>0` | E1292 | (2,1) | (2,1) | E1292 |
| abc | 6 | S | `bad+0>0` | E1292 | ∅ | ∅ | E1292 |
| compare | 6 | S | `txt>0` | E1292 | (2,1) | (2,1) | E1292 |
| empty | – | S | `blank>0` | ∅ | ∅ | ∅ | ∅ |
| decstr | 6 | S | `cast(txt as decimal(8,2))>0` | E1265 | (2,1) | (2,1) | E1105 |
| decabc | 1 | S | `cast(bad as decimal(8,2))>0` | E1292 | ∅ | ∅ | ∅ |
| decimal | – | S | `cast(v as decimal(2,0))>0` | E1690 | E1105 | E1105 | E1690 |
| decround | 10 | S | `cast(f as decimal(4,1))>0` | (2,1) | E1105 | E1105 | (2,1) |
| div | 2 | S | `v/z>0` | E1365 | ∅ | ∅ | ∅ |
| divreal | 2 | S | `f/z>0` | E1365 | ∅ | ∅ | ∅ |
| mod | 2 | S | `v%z>0` | E1365 | ∅ | ∅ | ∅ |
| intdiv | 12 | S | `v div z>0` | E1365 | E1365 | E1365 | ∅ |
| plus | 8 | S | `n+1>0` | E1690 | ∅ | ∅ | E1690 |
| times | 8 | S | `n*2>0` | E1690 | ∅ | ∅ | E1690 |
| abs | – | S | `abs(lo)>0` | E1690 | E1105 | E1105 | E1690 |
| minus | – | S | `-lo>0` | E1690 | E1105 | E1105 | E1690 |
| exp | 8 | S | `exp(v*10)>0` | E1690 | (2,1) | (2,1) | E1690 |
| pow | 8 | S | `pow(v,200)>0` | E1690 | (2,1) | (2,1) | E1690 |
| sqrt | – | S | `sqrt(-v)>0` | ∅ | ∅ | ∅ | ∅ |
| log | – | S | `ln(-v)>0` | ∅ | ∅ | ∅ | ∅ |
| date | 3 | S | `cast(ds as date) is not null` | E1292 | ∅ | ∅ | ∅ |
| zerodate | 3 | S | `cast(zs as date) is not null` | E1292 | (2,1) | (2,1) | (2,1) |
| datebad | 3 | S | `cast(bad as datetime) is not null` | E1292 | ∅ | ∅ | ∅ |
| strdate | 9 | S | `str_to_date(ds,'%Y-%m-%d') is not null` | E1292 | (2,1) | (2,1) | E1292 |
| datediff | 3 | S | `datediff(ds,'2020-01-01')>0` | E1292 | ∅ | ∅ | ∅ |
| dateadd | 13 | S | `date_add(dd, interval 1 day) is not null` | E1441 | E1105 | E1105 | ∅ |
| year | 3 | S | `year(ds)>0` | E1292 | ∅ | ∅ | ∅ |
| dayofweek | 13 | S | `dayofweek(zs)>0` | E1292 | E1105 | E1105 | ∅ |
| if | 4 | S | `if(z=0,1,cast(bad as signed))>0` | (2,1) | E1105 | E1105 | E1292 |
| case | 4 | S | `case when z=0 then 1 else cast(bad as signed) end>0` | (2,1) | E1105 | E1105 | E1292 |
| coalesce | 4 | S | `coalesce(z,cast(bad as signed))>=0` | (2,1) | E1105 | E1105 | E1292 |
| char | – | S | `cast(txt as char(1)) is not null` | E1406 | E1105 | E1105 | E1105 |
| json | – | S | `json_extract(bad,"$.a") is not null` | E3140 | E1105 | E1105 | E1105 |
| jsonvalid | – | S | `json_valid(bad)=0` | (2,1) | (2,1) | (2,1) | (2,1) |
| sumtxt | 7 | S | `SUM(txt)` | E1292 | (2,2,1) | (2,2,1) | E1292 |
| sumbad | 7 | S | `SUM(bad)` | E1292 | (2,0,1) | (2,0,1) | E1292 |
| sumint | – | S | `SUM(n)` | (2,9223372036854775807,1) | (2,9223372036854775807,1) | (2,9223372036854775807,1) | (2,9223372036854775807,1) |
| sumdec | – | S | `SUM(bigdec)` | (2,9×65,1) | (2,9×65,1) | (2,9×65,1) | (2,9×65,1) |
| divoff | – | T | `v/z>0` | ∅ | ∅ | ∅ | ∅ |
| looseint | – | Empty | `cast(txt as signed)>0` | (2,1) | (2,1) | (2,1) | (2,1) |
| loosedecimal | – | Empty | `cast(v as decimal(2,0))>0` | (2,1) | (2,1) | (2,1) | (2,1) |
| allowdate | 5 | A | `cast(ds as date) is not null` | (2,1) | ∅ | ∅ | ∅ |
| zerooff | – | T | `cast(zs as date) is not null` | (2,1) | (2,1) | (2,1) | (2,1) |

### Fixture B results (43 cases)

| Case | ID | Mode | Predicate or aggregate | Root | F | D | K |
| --- | --- | --- | --- | --- | --- | --- | --- |
| sub | 8 | S | `lo-1<0` | E1690 | ∅ | ∅ | E1690 |
| fadd | 8 | S | `hugef+hugef>0` | E1690 | (2,2) | (2,2) | E1690 |
| fmul | 8 | S | `hugef*2>0` | E1690 | (2,2) | (2,2) | E1690 |
| fdiv | 8 | S | `hugef/0.01>0` | E1690 | (2,2) | (2,2) | E1690 |
| dmod | 2 | S | `f%z>0` | E1365 | ∅ | ∅ | ∅ |
| decmod | 2 | S | `cast(v as decimal(5,1))%z>0` | E1365 | ∅ | ∅ | ∅ |
| signed | – | S | `cast(f as signed)>0` | (2,2) | (2,2) | (2,2) | (2,2) |
| smallint | 6 | S | `cast(txt as unsigned)>0` | E1292 | (2,2) | (2,2) | E1292 |
| realbig | – | S | `cast(hugef as signed)>0` | E1690 | E1105 | E1105 | E1690 |
| realtodec | – | S | `cast(hugef as decimal(10,2))>0` | E1690 | E1105 | E1105 | E1105 |
| bigtodec | – | S | `cast(huge as decimal(10,2))>0` | E1690 | E1105 | E1105 | E1690 |
| strround | 10 | S | `cast(frac as decimal(4,1))>0` | (2,2) | E1105 | E1105 | (2,2) |
| decdec | – | S | `cast(df as decimal(4,1))>0` | (2,2) | (2,2) | (2,2) | (2,2) |
| fracint | 6 | S | `cast(frac as signed)>0` | E1292 | (2,2) | (2,2) | E1292 |
| exponent | 6 | S | `cast(sci as signed)>0` | E1292 | (2,2) | (2,2) | E1292 |
| wrongexp | 6 | S | `cast(wrong as signed)>0` | E1292 | (2,2) | (2,2) | E1292 |
| numdate | 3 | S | `cast(v as date) is not null` | E1292 | ∅ | ∅ | ∅ |
| datesub | – | S | `date_sub(lowd,interval 1 day) is not null` | (2,2) | (2,2) | (2,2) | (2,2) |
| datemonth | 3 | S | `monthname(ds) is not null` | E1292 | ∅ | ∅ | ∅ |
| format | 3 | S | `date_format(ds,'%Y') is not null` | E1292 | ∅ | ∅ | ∅ |
| tz | 3 | S | `timestampdiff(day,ds,dd)>0` | E1292 | ∅ | ∅ | ∅ |
| todays | – | S | `to_days(ds)>0` | E1292 | E1105 | E1105 | E1292 |
| timezero | 3 | S | `cast(partial as date) is not null` | E1292 | ∅ | ∅ | (2,2) |
| strdt | 9 | S | `str_to_date(bad,'%Y-%m-%d') is not null` | E1292 | ∅ | ∅ | E1292 |
| andexpr | 11 | S | `(z<>0 and cast(bad as signed)>0)` | ∅ | E1105 | E1105 | ∅ |
| orexpr | 4 | S | `(z=0 or cast(bad as signed)>0)` | (2,2) | E1105 | E1105 | E1292 |
| ifnull | 4 | S | `ifnull(z,cast(bad as signed))>=0` | (2,2) | E1105 | E1105 | E1292 |
| guard | – | S | `if(z=0,1,v/z)>0` | (2,2) | (2,2) | (2,2) | (2,2) |
| nullcast | – | S | `cast(missing as signed)>0` | ∅ | ∅ | ∅ | ∅ |
| nullzero | – | S | `missing/z>0` | ∅ | ∅ | ∅ | ∅ |
| ifplus | 14 | S | `if(z=0,1,n+1)>0` | (2,2) | (2,2) | (2,2) | E1690 |
| ifdate | – | S | `if(z=0,1,year(ds))>0` | (2,2) | (2,2) | (2,2) | (2,2) |
| ifabs | 4 | S | `if(z=0,1,abs(lo))>0` | (2,2) | E1105 | E1105 | E1690 |
| ifjson | 4 | S | `if(z=0,1,json_length(bad))>0` | (2,2) | E1105 | E1105 | E1105 |
| sumdouble | – | S | `SUM(hugef)` | E1690 | E1690 | E1690 | E1690 |
| sumfrac | – | S | `SUM(frac)` | (2,2.5,2) | (2,2.5,2) | (2,2.5,2) | (2,2.5,2) |
| sumvalid | – | S | `SUM(sci)` | (2,200,2) | (2,200,2) | (2,200,2) | (2,200,2) |
| sumneg | Boundary | S | `SUM(lo)` | (2,-18446744073709551616,2) | E1105 | (2,-18446744073709551616,2) | (2,-18446744073709551616,2) |
| sumhuge | – | S | `SUM(bigdec)` | E1690 | E1690 | E1690 | E1690 |
| normdate | – | S | `cast(dd as datetime) is not null` | (2,2) | (2,2) | (2,2) | (2,2) |
| validstr | – | S | `cast(frac as decimal(8,2))>0` | (2,2) | (2,2) | (2,2) | (2,2) |
| intloose | 8 | Empty | `n+1>0` | E1690 | ∅ | ∅ | E1690 |
| nozero | – | T | `v%z>0` | ∅ | ∅ | ∅ | ∅ |
