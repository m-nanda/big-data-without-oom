# Efficient Big Data Processing - Pandas vs Polars on London Smart Meters (LCL)

## Technical Domain

Smart-meter datasets grow far beyond what a single in-memory dataframe can hold: the London Smart Meters (LCL) dataset used here contains 167 CSV files (about 8.5 GB extracted, roughly 10 million rows per 10 files). Before any visualization, statistics, or business question can be answered, the data must first be *processable* within available RAM and time. If ingestion and aggregation run out of memory, there is no plot and no analysis at all - the pipeline simply dies.

This project therefore studies a technical question, not a business one: **how to process big data efficiently - fast and memory-saving - using Pandas and Polars**. Swapping one library for another is not by itself a sufficient answer. A faster engine that still tries to load everything into RAM will OOM exactly like a slower one at full scale; conversely, a memory strategy that streams or chunks the data makes the full dataset tractable on either engine. The benchmark isolates these two factors: engine (Pandas vs Polars) and memory strategy (three combinations, below), so the report can state which factor actually decides whether processing succeeds, and which factor then decides how fast it is.

Notebook: `Big_Data_v1_London_Smart_Meters_Run.ipynb`. Its narrative and code are in English; display labels (figures, tables, labelled CSVs) are dual-language (`id`/`en`) and are selected with `LANG = "id"` or `LANG = "en"` in the Setup cell. Numbers do not change with `LANG` - only labels do.

## Technical Understanding

### Problem Statements

1. In-memory processing does not scale to the full dataset: loading all 167 files into RAM fails (OOM) before any aggregation result exists.
2. It is unclear how much of the observed speed/memory difference comes from the data-processing library (Pandas vs Polars) and how much comes from the memory strategy (chunking/streaming, dtype width, categorical encoding).

### Goals

1. Process the full 167-file dataset to completion on a modest machine (google colab), with peak RAM measured per configuration.
2. Separate the effects: compare engines at fixed memory strategy, and compare memory strategies at fixed engine, on identical aggregation tasks.

### Solution Statements

1. **Out-of-core processing:** pandas reads in chunks of 500,000 rows; Polars scans files lazily in batches of 20 files with the streaming engine. Each block is immediately reduced to partial `Sum/SumSq/Count` aggregates, which combine exactly by summation.
2. **Out-of-core plus reduced dtypes:** the same chunking/streaming, with float32/int8 instead of float64/int64 and a categorical encoding for the tariff column.
3. **Isolated benchmark workers:** every configuration runs in a separate subprocess that monitors its own peak RSS, so an OOM in one configuration is recorded as a failed run instead of killing the notebook kernel.
4. Engine comparison (Pandas vs Polars) at each combination/scale, measured on `Total_Sec` and `Peak_RAM_MB`.

## Data Understanding

Source: London Smart Meters (LCL) dataset, London Datastore - partitioned LCL data ZIP (see the `URL` constant in notebook cell 4): https://data.london.gov.uk/download/vqm0d/04feba67-f1a3-4563-98d0-f3071e3d56d1/Partitioned%20LCL%20Data.zip

Scale: 167 CSV files, about 8.5 GB after extraction. The benchmark uses two scales: 10 files (about 10 million rows) and the full 167 files.

### Variables (fixed as the `SCHEMA` constant and asserted against the CSV header)

| Schema key | CSV column | Meaning |
|---|---|---|
| `entity` | `LCLid` | Household/customer identifier |
| `tariff` | `stdorToU` | Tariff group of the household (std / ToU) |
| `datetime` | `DateTime` | Reading timestamp, half-hourly (`YYYY-MM-DD HH:MM:SS`) |
| `kwh` | `KWH/hh (per half hour)` | Electricity consumption per half hour (note: the original header has a trailing space, stripped on read) |

Derived fields: `Hour` (0-23) and `DayOfWeek` (0-6, Monday=0 in both engines) from the timestamp; `Tariff` as a short categorical/string key. Both engines therefore work on identical derived columns.

Exploratory use in the project: two aggregation questions (BQ1/BQ2, see Modeling) are computed by every configuration, and the same aggregates feed a descriptive business view (consumption by weekday x hour and by tariff). The business view is descriptive only - see Limitations under Evaluation.

## Data Preparation

1. **Acquisition:** download the ZIP if absent, verify it is a valid ZIP, and extract CSV files in natural filename order (`_1, _2, ..., _10`, not lexicographic `_1, _10, _2`), up to 167 files.
2. **Schema verification:** read the first file's header, strip whitespace, and assert that all `SCHEMA` columns are present. Column resolution is by stripped name, never by position, and raises if a required column is missing.
3. **Cleaning (per engine, identical semantics):** strip the tariff/entity/datetime strings; parse the timestamp; coerce kWh to numeric; drop rows with null timestamp or kWh; derive `Hour` and `DayOfWeek`. For Polars, `weekday() - 1` aligns Polars (Monday=1) with pandas `dayofweek` (Monday=0).
4. **Partial aggregation:** every chunk/batch emits `Sum`, `SumSq`, and `Count` per-group aggregates only. Mean and (population) standard deviation are produced once by a single shared function (`finalize_moments`: `mean = Sum/Count`, `var = SumSq/Count - mean^2`), so chunked and in-memory paths yield identical formulas.

## Modeling

This project has no predictive ML model; the "modeling" stage is the benchmark pipeline design (notebook sections 3-5).

### Aggregation tasks (identical for every configuration)

- **Business Question (BQ) 1:** How the mean kWh per day-of-week x hour behave?
- **Business Question (BQ) 2:** How the mean and standard deviation of kWh per tariff (`stdorToU`) x hour behave?

### Combinations (memory strategies) x Engines

| Key | Strategy | Dtypes |
|---|---|---|
| Combination 1 (`L1`) | In-memory: read all files fully, then aggregate | float64/int64 |
| Combination 2 (`L2`) | Out-of-core: pandas chunking (500k rows/chunk) / Polars lazy streaming (batches of 20 files) | float64/int64 |
| Combination 3 (`L3`) | Out-of-core as in L2, plus reduced dtypes and categorical tariff | float32/int8 + categorical |

All three combinations are defined by one frozen `LayerConfig` dataclass (`in_memory`, `float_dtype`, `int_dtype`, `use_categorical`); L2/L3 share a single code path per engine and differ only in those fields. Engines: Pandas and Polars. Each (scale x combination x engine) run executes as an isolated subprocess worker (`benchmark_workspace/worker.py`) with a peak-RAM monitor thread; results are stored once with neutral keys in `benchmark_workspace/benchmark_results.csv`, and exported labelled as `result-id.csv` / `result-en.csv` with figures `fig_benchmark_{id,en}.png` and `fig_business_{id,en}.png`.

### Known design trade-off

The two engines chunk differently (pandas: fixed row chunks; Polars: file batches, lazy until collection). This is therefore a comparison of *pipelines*, not a micro-benchmark of identical functions, and only total time is comparable across engines (see Evaluation).

## Evaluation

### Metrics

- **`Total_Sec`** - total wall time (IO + clean + aggregate). The only timing metric comparable across engines: in lazy Polars, IO/clean time is near zero because work is deferred to collection, so the per-phase breakdown is meaningful only within one engine.
- **`Peak_RAM_MB`** - peak resident memory (RSS) sampled inside the worker subprocess. For an OOM run this is `NaN` with a note (`OOM: subprocess killed before it could report`), never a substitute number, because the process was killed before it could report.
- **`Check_Mean_KWH`** - mean of the BQ1 `Mean_KWH` values; a correctness checksum that must match across engines and combinations at the same scale (within float32 tolerance for Combination 3, about 1e-6).
- Derived: `Faster_Time_Factor` / `Reduce_RAM_Factor` against Pandas at the same (scale, combination).

### Results 

| Scale | Combination 1 (in-memory) | Combination 2 (out-of-core) | Combination 3 (out-of-core + float32/int8/cat) |
|---|---|---|---|
| 10 files | Polars 12.0 s / 2,276 MB; Pandas 25.9 s / 1,538 MB | Polars 10.4 s / 441 MB; Pandas 24.9 s / 728 MB | Polars 8.9 s / 427 MB; Pandas 23.9 s / 680 MB |
| Full (167 files) | **OOM on both engines** | Polars 173.8 s / 504 MB; Pandas 409.7 s / 1,306 MB | Polars 181.0 s / 452 MB; Pandas 415.0 s / 1,219 MB |

`Check_Mean_KWH` at full scale is 0.211965 for every successful configuration except Polars Combination 3 (0.211964, float32 rounding) - the out-of-core paths reproduce the in-memory aggregation exactly.

![Pandas vs Polars by scale and combination](image/benchmark_pandas_polars.png)

*Figure 1: Total execution time (left) and peak RAM (right), from `result-en.csv`. The Full (167 files) | Combination 1 row is empty because both engines OOM there, no timing exists to plot.*

### Interpretation

1. **Memory strategy decides feasibility.** Combination 1 OOMs at full scale on both engines, so no timing, plot, or analysis exists for it. Combinations 2 and 3 complete the full dataset on both engines precisely because partial `Sum/SumSq/Count` aggregates replace holding all rows in RAM. Going from Combination 1 to 2 cuts peak RAM about 5x (Polars) to 2x (Pandas) at 10 files, and at full scale is the difference between failure and success.
2. **Engine decides speed, once processing is feasible.** Where both engines succeed, Polars is about 2.3-2.7x faster than Pandas on `Total_Sec`. This factor is only measurable after a memory strategy keeps the process alive - changing library alone would not have saved Combination 1 at full scale.
3. **Combination 3 is a refinement, not a rescue.** Over Combination 2 it saves roughly 3-10% peak RAM at similar total time, because after chunking/streaming the remaining cost is dominated by IO and cleaning rather than dtype width. Its benefit is extra headroom at no measurable correctness cost.

### Business view (descriptive)

The same aggregates feed a descriptive view of consumption patterns (notebook Section 7). It is secondary to the benchmark question, but it is the view that only becomes available once the pipeline finishes:

![London consumption pattern by weekday x hour and by tariff](image/london_consumption_patterns.png)

*Figure 2: Mean consumption by weekday x hour (top) and by hour x tariff (bottom left) peaks in the evening (17:00-21:00); the bottom-right panel shows the highest-consuming households. Descriptive only, the tariff comparison is observational and must not be read causally (see Limitations).*

### Limitations

- Per-phase times (IO/Clean/Agg) are not comparable across engines (lazy evaluation shifts time into Agg); only `Total_Sec` and successful-run `Peak_RAM_MB` are compared.
- Chunking differs by engine (500k rows vs 20-file batches): a pipeline comparison, not a function-level micro-benchmark.
- Default repetitions are few; single-run gaps have no variance estimate. Raise `N_REPEATS` (e.g. 3) and report medians (median time, maximum peak RAM) for publication-grade numbers.
- The business charts (Section 7 of the notebook) are descriptive: they show average consumption patterns by weekday, hour, and tariff, but the tariff comparison is observational and must not be read causally (whether the ToU tariff applied throughout the period, and group comparability, require verification in the dataset documentation).

## Conclusion / Key Takeaways

Pick the memory strategy first (out-of-core before in-memory), then the dtype refinement (float32/int8/categorical), and only then compare engines. In this dataset that ordering is decisive: at full scale the in-memory pipeline dies on both Pandas and Polars, while the out-of-core pipelines finish with peak RAM between about 450 MB and 1,300 MB and identical aggregate results. Polars is consistently faster where both finish, but a faster library cannot help a pipeline that never finishes - efficient big-data processing is first a memory-strategy problem, and only second a library-choice problem.

## The Code Difference: Baseline In-Memory vs Out-of-Core

The decisive difference is not the aggregation math, it is identical in every combination, but *how the data is read*. Three levels, from the naive baseline to the refined out-of-core form:

| Level | Reading strategy | Dtypes | Outcome at full scale |
|---|---|---|---|
| **L1 - Baseline (naive in-memory)** | Read all files fully into RAM, then aggregate | float64/int64 | OOM on both engines |
| **L2 - Out-of-core (chunked / streamed)** | Process block by block; keep only partial `Sum`/`SumSq`/`Count` | float64/int64 | Completes on both engines |
| **L3 - Out-of-core, reduced precision** | Same block processing as L2 | float32/int8 + categorical tariff | Completes, ~3-10% less peak RAM than L2 |

**L1 - baseline: load everything, then aggregate**

```python
# pandas
df = pd.concat([pd.read_csv(f, usecols=usecols) for f in files],
               ignore_index=True)          # all 167 files materialized in RAM
result = df.groupby([...]).agg(...)        # never reached at full scale

# polars (eager equivalent)
df = pl.concat([pl.read_csv(f) for f in files])
```

**L2 - out-of-core: stream blocks, retain only partial aggregates**

```python
# pandas: chunked reads, never hold more than one chunk
for f in files:
    for chunk in pd.read_csv(f, usecols=usecols, chunksize=500_000):
        parts.append(partial_aggregate(chunk))   # Sum/SumSq/Count per group

# polars: lazy scan in batches of 20 files, streaming execution
lf = pl.scan_csv(batch, low_memory=True, rechunk=False)
r1, r2 = pl.collect_all([q1, q2], engine="streaming")
parts.append(...)  # small partial result only; raw rows are discarded
```

**L3 - out-of-core with reduced-precision dtypes (plain equivalent)**

```python
# pandas: narrow dtypes requested directly from the reader
for f in files:
    for chunk in pd.read_csv(
        f,
        usecols=["stdorToU", "DateTime", "KWH/hh (per half hour)"],
        chunksize=500_000,
        dtype={"KWH/hh (per half hour)": "float32",
               "stdorToU": "category"},
    ):
        chunk["Hour"] = chunk["DateTime"].dt.hour.astype("int8")  # after parsing
        parts.append(partial_aggregate(chunk))

# polars: narrow dtypes via schema overrides on the lazy scan
lf = pl.scan_csv(
    batch,
    schema_overrides={"KWH/hh (per half hour)": pl.Float32,
                      "stdorToU": pl.Categorical},
    low_memory=True, rechunk=False,
)
r1, r2 = pl.collect_all([q1, q2], engine="streaming")
```

> The snippets above are simplified, equivalent forms. In the notebook, L1/L2/L3 share one code path per engine and differ only in a frozen `LayerConfig` (`in_memory`, `float_dtype`, `int_dtype`, `use_categorical`); cleaning and grouping details are implemented in `benchmark_workspace/worker.py`. The partial aggregates combine exactly (`finalize_moments`: `mean = Sum/Count`, `var = SumSq/Count - mean^2`), which is why L2/L3 reproduce the L1 results bit-for-bit at float64 precision, same answer, without ever holding the dataset in RAM.