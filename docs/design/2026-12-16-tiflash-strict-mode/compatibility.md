# DAGRequest.SqlMode compatibility experiment

[Back to the investigation](../2026-12-16-tiflash-strict-mode.md)

These 23 probes tested ordinary reads and writes separately from the MV experiment. They isolate the impact of filling in the optional SQL mode field. A temporary TiDB build varied only the field assignment in [ConstructDAGReq](https://github.com/pingcap/tidb/blob/02af11a6e8e2af00da02f4b027ca3bdd9986ad07/pkg/executor/internal/builder/builder_utils.go#L64-L87). All three variants preserved the same `PushDownFlags()` for each query.

| Variant | TiKV requests | TiFlash Cop and MPP requests |
| --- | --- | --- |
| Baseline | Absent | Absent |
| Global | Session SQL mode | Session SQL mode |
| Flash | Absent | Session SQL mode |

The proposed assignment for the Flash variant is shown below. No production switch or runtime change is included.

```go
if storeType == kv.TiFlash {
    mode := uint64(ctx.GetSessionVars().SQLMode)
    dagReq.SqlMode = &mode
}
```

## Why changing TiKV is risky

[TiKV EvalConfig](https://github.com/tikv/tikv/blob/055c284ed32d243eefc3df7dadf03dc2558b3fc4/components/tidb_query_datatype/src/expr/ctx.rs#L90-L120) reads supported bits when present and uses an empty mode otherwise. [Division by zero](https://github.com/tikv/tikv/blob/055c284ed32d243eefc3df7dadf03dc2558b3fc4/components/tidb_query_datatype/src/expr/ctx.rs#L251-L306) also depends on statement flags and the resolved warning policy. Integer DIV and some remainder paths bypass that handler. [Time decoding](https://github.com/tikv/tikv/blob/055c284ed32d243eefc3df7dadf03dc2558b3fc4/components/tidb_query_datatype/src/codec/mysql/time/mod.rs#L1520-L1569) can reject a stored zero date during a SELECT. Check bit definitions per version. The evaluated TiKV revision recognizes INVALID_DATES at bit 25, while [TiDB](https://github.com/pingcap/tidb/blob/02af11a6e8e2af00da02f4b027ca3bdd9986ad07/pkg/parser/mysql/const.go#L513-L549) has a separate ALLOW_INVALID_DATES at bit 32.

Global changed 12 of 19 TiKV probes from success to failure, including default-mode SELECT, INSERT IGNORE and division in writes. Flash preserved all 19 TiKV results. The two MPP and two TiFlash Cop probes were unchanged across all variants. These four controls cannot establish compatibility for other TiFlash reads. Verify broader SELECT behavior before enabling this for the engine. Keep TiKV changes out of this effort.

## Reproduction

```sql
SET sql_mode = '';
CREATE TABLE probe (
  g INT NOT NULL, v INT NOT NULL, z INT NOT NULL, d DATE NOT NULL,
  ds VARCHAR(20) NOT NULL, txt VARCHAR(8) NOT NULL
);
INSERT INTO probe VALUES
  (1,1,0,'0000-00-00','2024-02-31','2x'),
  (2,6,2,'2024-01-02','2024-01-02','3');
ALTER TABLE probe SET TIFLASH REPLICA 1;
```

Use a fresh session for each execution. Create `TEMPORARY TABLE dst(g INT)` for writes and read it back with `SELECT g FROM dst ORDER BY g`. Use `tidb_isolation_read_engines='tikv,tidb'` for TiKV and `'tiflash,tidb'` for TiFlash after the replica is available. Set `tidb_enforce_mpp=ON` for MPP. For TiFlash Cop set `tidb_allow_tiflash_cop=ON` and `tidb_allow_mpp=OFF`. Verify the plan with `EXPLAIN FORMAT='brief'` and inspect outgoing requests for field presence.

S is `STRICT_TRANS_TABLES,NO_ZERO_DATE,NO_ZERO_IN_DATE,ERROR_FOR_DIVISION_BY_ZERO`. T is `STRICT_TRANS_TABLES` alone. Z is `ERROR_FOR_DIVISION_BY_ZERO` alone. Default repeats two probes with the observed server default `ONLY_FULL_GROUP_BY,STRICT_TRANS_TABLES,NO_ZERO_IN_DATE,NO_ZERO_DATE,ERROR_FOR_DIVISION_BY_ZERO,NO_AUTO_CREATE_USER,NO_ENGINE_SUBSTITUTION`.

Cells show returned g values, ∅ for no rows or E followed by the error code.

| Probe | Plan | Mode | SQL | Baseline | Global | Flash |
| --- | --- | --- | --- | --- | --- | --- |
| div | TiKV | S | `insert into dst select g from probe where v/z>0` | 2 | E1365 | 2 |
| realdiv | TiKV | S | `insert into dst select g from probe where (v+0e0)/z>0` | 2 | E1365 | 2 |
| decmod | TiKV | S | `insert into dst select g from probe where cast(v as decimal(4,1))%z>0` | ∅ | E1365 | ∅ |
| realmod | TiKV | S | `insert into dst select g from probe where (v+0e0)%z>0` | ∅ | ∅ | ∅ |
| mod | TiKV | S | `insert into dst select g from probe where v%z>0` | ∅ | ∅ | ∅ |
| intdiv | TiKV | S | `insert into dst select g from probe where v div z>0` | 2 | 2 | 2 |
| year | TiKV | S | `insert into dst select g from probe where year(d)=0` | 1 | E1105 | 1 |
| day | TiKV | S | `insert into dst select g from probe where dayofmonth(d)=0` | 1 | E1105 | 1 |
| date | TiKV | S | `insert into dst select g from probe where cast(ds as date) is not null` | 2 | E1292 | 2 |
| trunc | TiKV | S | `insert into dst select g from probe where cast(txt as signed)>0` | E1292 | E1292 | E1292 |
| zero | TiKV | S | `insert into dst select g from probe where dayofweek(d)>0` | 2 | E1105 | 2 |
| year_read | TiKV | S | `select g from probe where year(d)=0 order by g` | 1 | E1105 | 1 |
| day_read | TiKV | S | `select g from probe where dayofmonth(d)=0 order by g` | 1 | E1105 | 1 |
| div_read | TiKV | S | `select g from probe where v/z>0 order by g` | 2 | 2 | 2 |
| ignore | TiKV | S | `insert ignore into dst select g from probe where cast(ds as date) is not null` | 2 | E1292 | 2 |
| divoff | TiKV | T | `insert into dst select g from probe where v/z>0` | 2 | 2 | 2 |
| loose | TiKV | Z | `insert into dst select g from probe where v/z>0` | 2 | 2 | 2 |
| year_mpp | MPP | S | `select g from probe where year(d)=0 order by g` | 1 | 1 | 1 |
| year_cop | TiFlash Cop | S | `select g from probe where year(d)=0 order by g` | 1 | 1 | 1 |
| div_mpp | MPP | S | `select g from probe where v/z>0 order by g` | 2 | 2 | 2 |
| div_cop | TiFlash Cop | S | `select g from probe where v/z>0 order by g` | 2 | 2 | 2 |
| default_read | TiKV | Default | `select g from probe where year(d)=0 order by g` | 1 | E1105 | 1 |
| default_write | TiKV | Default | `insert into dst select g from probe where v/z>0` | 2 | E1365 | 2 |
