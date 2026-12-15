<!--
  raptrix-psse-rs
  Copyright (c) 2026 Raptrix PowerFlow

  This Source Code Form is subject to the terms of the Mozilla Public License, v. 2.0.
  If a copy of the MPL was not distributed with this file, You can obtain one at
  https://mozilla.org/MPL/2.0/.
-->

# PSS/E → Raptrix PowerFlow Interchange — Field Mapping

**raptrix-psse-rs**
Copyright (c) 2026 Raptrix PowerFlow

This document provides the field-by-field rules for translating PSS/E RAW (v23–v35)
and DYR records into the Raptrix PowerFlow Interchange (`.rpf` / RPF **v0.14.5**) Apache
Arrow schema.

**Scope:** Describes **current** export behavior for this crate revision. It is **not** a commitment that every omitted PSS/E field will gain a dedicated column, or that partial sections will be completed in any particular order—those follow interchange and product releases independently.

> **Fidelity policy**: numeric fields are written exactly as they appear in the
> source RAW file unless an explicit normalisation rule is documented below.
> No value clamping, substitution, or scaling is applied at parse time except
> where required to match the RPF schema units (e.g. MVA → per-unit on SBASE,
> transformer CW / CZ / CM → system-base `r` / `x` / `tap_ratio` / MAG).
> Validation and singularity handling are the responsibility of the downstream solver.

---

## Version compatibility

| PSS/E RAW revision | Supported | Notes |
|---|---|---|
| v23 – v34 | ✓ | v33 is the most common; treated as baseline layout. |
| v35 | ✓ | Extra fields (branch NAME, generator NREG/BASLOD, switched-shunt NAME/NREG) detected via `VersionOffsets` struct. |

### v0.14.7 contract (current)

- **19** required root tables (`dc_converters` promoted to required table #19, zero rows allowed; see `raptrix-cim-rs` `docs/schema-contract.md`). **`ibr_devices` is removed**; inverter-based resources are modeled only on **`generators`** (`is_ibr`, `ibr_subtype`).
- **Emit v0.14.7**; readers accept only **`v0.14.7`** and **`0.14.7`**. Earlier files must be re-emitted from authoritative inputs. `v0.15.0` remains reserved for the external product freeze.
- RAW/DYR does not carry IT/PE fraction, cooling carve-out, multi-sag, envelope preset, or CLO verification. The default export omits `computational_load_profiles` and leaves `computational_load_mode` null. `ExportOptions.computational_load_profiles` emits caller-supplied rows; fields the caller leaves unset stay null.
- Dynamics `params` positional keys are `p1`..`pN`. Dictionary names are added when the DYR length matches. `WTTQA1` breakpoints are `pwr1`..`pwr4`. `GENSAL` / `GENSAE` `H` / `D` / `xd_prime` follow the dictionary.
- `dc_lines_2w` stays **15** columns. `p_setpoint_mw` is rectifier DC power. `q_from_mvar` and `q_to_mvar` stay null on this path. The DC schedule is not copied into `buses.p_sched`.
- `dc_converters` is required table #19 (zero rows allowed; no `raptrix.features.dc_converters` flag). A three-record LCC group writes rectifier and inverter rows. A shorthand DC line and a section-9 VSC line do not. `is_meter_end` does not move `p_setpoint_mw`. LCC rows leave the eight VSC columns null. `alpha_deg` and `gamma_deg` stay null.
- `branches` carries `g_from`, `b_from`, `g_to`, `b_to` directly from parsed `GI` / `BI` / `GJ` / `BJ` in **native per-unit** on `metadata.base_mva` (no division by `base_mva`). A parsed 0 is `0`, including out-of-service lines. Positive susceptance is capacitive. `branches.b_shunt` remains total line charging, not the sum of the end shunts. **Option A (v0.14.7):** `buses.g_shunt` and `buses.b_shunt` are strictly bus-attached shunts; branch-end admittances are never folded into bus aggregates.
- `facts_devices` is the sole authoritative FACTS table (`raptrix.features.facts_devices=true` only when non-empty). The eight duplicated FACTS columns are removed from `branches`.
- `facility_memberships` is an optional sidecar table (omitted by raw PSS/E converter); `is_secured`, `is_bes`, `is_bps`, `is_bptf` are removed from core tables.
- All string dictionaries use `Dictionary(Int32, Utf8)`. Both `switched_shunts.shunt_id` and `switched_shunt_banks.shunt_id` are non-null `Dictionary(Int32, Utf8)` using deterministic `"{bus_id}_shunt_{n}"` assigned once at ingestion.
- `metadata.computational_load_mode` stays null unless `ExportOptions.computational_load_profiles` is supplied.
- Trailing nullable `switched_shunts.shunt_control_mode` / `regulated_bus_id` map PSS/E MODSW 0/1/2 and SWREG/SWREM. Other MODSW → null + `unknown_modsw`.
- Trailing nullable transformer tap / PST control (`tap_min` / `tap_max` / `tap_limit_unit` / `n_positions` / `tap_step` / `tap_control_mode` / `regulated_bus_id` / `operation_time_min`) is mapped from RAW COD1/CONT1/RMA1/RMI1/NTP1. **3W is winding H / COD1 only** (M/L LTC is out of scope). `operation_time_min` is always null from RAW.
- Optional root tables **`remedial_action_schemes`**, **`contingency_island_analysis`**, and **`contingency_sequences`** are **not** emitted by this PSS/E converter (no RAW mapping today).
- `contingencies` is a zero-row stub (`raptrix.features.contingencies_stub=true`, `tpl_category` / `reserved` null) unless `convert --con` is set. `--con` reads a PSS/E `CONTINGENCY` / `END` file. A contingency is written only when every action resolves to one in-service record. `DISCONNECT BRANCH` and `OPEN BRANCH` become `branch_outage` with `status_change` true. `CLOSE BRANCH` is the same element with `status_change` false. `REMOVE MACHINE` and `REMOVE UNIT` become `gen_trip` (`bus_id` and the machine id). `REMOVE LOAD` becomes `load_shed` of that load's constant-power MW. A zero constant-power load is dropped as an action and does not shed the bus. `SET BUS … LOAD TO 0 MW` becomes one `load_shed` with `amount_mw` 0 and one in-service load id at that bus. Any other load setpoint is omitted. Branch actions also store `equipment_kind=psse_branch` and `equipment_id={from}|{to}|{ckt}` in the file's bus order. A line stores the 1-based `branches.branch_id`. A two-winding or three-winding transformer stores `branch_id=-1`; the endpoint key is the identity. A three-winding match is the whole transformer, on any of its winding pairs. Endpoint lookup accepts either bus order and a trimmed circuit id, quoted or not. An unknown action, a miss, or more than one match omits the whole contingency. An empty body is omitted. A repeated name keeps the first occurrence. The converter prints counts only.
- `loads` includes additive ZIP fidelity columns in v0.9.1+: `p_i_pu`, `q_i_pu`, `p_y_pu`, `q_y_pu`, plus trailing nullable **`mrid`** (null from PSS/E).
- Required tables include `multi_section_lines`, `dc_lines_2w`, and `switched_shunt_banks`.
- `branches` includes nullable linkage fields `parent_line_id` and `section_index`.
- `branches.from_nominal_kv` / `to_nominal_kv`, `transformers_2w.from_nominal_kv` / `to_nominal_kv`, and `transformers_3w.nominal_kv_h/m/l` are required non-null in v0.9.3+. Export uses RAW values when valid and falls back to connected bus nominal-kV.
- `buses` includes v0.9.4+ aggregates **`qd_load_pu`** and **`qg_sched_pu`** (required non-null); `q_sched` remains the net bus injection. **`buses.type`** is Dictionary tokens `PQ` / `PV` / `Slack`.
- **`generators.controlled_bus_id`** (nullable Int32): PSS/E **IREG** as dense `bus_id`; **`null` = local regulation** (IREG unset or same as machine bus). Do not write `0` for local.
- `metadata` includes modern-grid fields plus nullable provenance / readiness columns:
  - **`source_format`** = `psse_raw`, **`source_format_version`** = RAW REV string, **`source_identity_scheme`** = `dense_bus_id`
  - native UTC timestamps (`timestamp_utc`, `snapshot_timestamp_utc`; `sal_enhancement_timestamp` null on this path)
  - `baseline_source_case_id` and other baseline-provenance columns (null on standard planning exports)
  - `modern_grid_profile`, `ibr_penetration_pct`, `has_ibr`, `has_smart_valve`, `has_multi_terminal_dc`, `study_purpose`, `scenario_tags`
  - `hour_ahead_uncertainty_band`, `commitment_source`, `solver_q_limit_infeasible_count`, `pv_to_pq_switch_count`, `real_time_discovery`
  - **`default_shunt_control_mode`** (nullable Dictionary): for typical **planning** exports this converter sets **`planning_full`** when `case_mode` is `flat_start_planning`, `warm_start_planning`, or `hour_ahead_advisory`; optional file-level IPC key **`rpf.default_shunt_control_mode`** mirrors the same string when set.
  - **`computational_load_mode`** (v0.10.0+, nullable Boolean): always **null** for standard PSS/E exports from this crate; the optional **`computational_load_profiles`** root table is **not** emitted here (optional CLP columns therefore absent / would be null if authored elsewhere).
- Root metadata stamps **`rpf.identity.model=hybrid_solver_flat_v1`**.
- **`dynamics_models.perc1_params`** (nullable struct): all **null** until PERC1 parameters are mapped from DYR.
- **`dynamics_models.classical_params`** (v0.13.0+, nullable struct `{H,D,xd_prime,mbase_mva}`): populated when DYR params supply classical first-swing fields.
- Optional **`scenario_context`** table: not emitted by this converter by default; see interchange contract for when writers may populate it.

---

## Units and per-unit conventions

All power quantities in RPF are **per-unit on the system MVA base (SBASE)** unless
stated otherwise. Reactive limits, ratings, and shunt values are normalised:

```
value_pu = value_mva / SBASE
```

Angles are stored in **radians** in RPF (PSS/E uses degrees).

Transformer series `r` / `x` and `tap_ratio` are written in **system-base**
units. RAW CW / CZ / CM coding is converted at export (2W) or at parse before
star expansion (3W pairwise Z, each on its own SBASE). Missing CW/CZ/CM tokens
default to 1. Unknown codes and **CM=2** fail conversion; they are not written
through as raw numbers. CZ=3 is load loss in watts plus |Z| pu on winding
SBASE — not ohms.

---

## Bus aggregation

Before writing the `buses` table the converter accumulates a `BusAggregate` per bus
from generators, loads, fixed shunts, and line-end admittances. The aggregate drives
several `buses` columns:

| `buses` column | Aggregation rule |
|---|---|
| `p_sched` | Σ(in-service generator PG) − Σ(in-service load PL), all / SBASE |
| `q_sched` | Σ(in-service generator QG) − Σ(in-service load QL), all / SBASE (= `qg_sched_pu − qd_load_pu`) |
| `qd_load_pu` | Σ(in-service load QL) / SBASE — signed reactive load (positive = inductive, negative = capacitive when QL < 0) **(v0.9.4+)** |
| `qg_sched_pu` | Σ(in-service generator QG) / SBASE — pure scheduled reactive injection (any sign) **(v0.9.4+)** |
| `g_shunt` | Bus GL/SBASE + Σ(in-service fixed-shunt GL/SBASE) (bus-only; branch-end GI/GJ stay on `branches`) |
| `b_shunt` | Bus BL/SBASE + Σ(in-service fixed-shunt BL/SBASE) (bus-only; branch-end BI/BJ stay on `branches`) |
| `q_min` | min(QB) over in-service generators at bus; −9999 pu for PQ load buses |
| `q_max` | max(QT) over in-service generators at bus; 9999 pu for PQ load buses |
| *(ordering)* | — | — | After aggregation, if `q_min` > `q_max`, the exporter **swaps** them so the bus row satisfies interchange `q_min` ≤ `q_max`. PSS/E `QB`/`QT` on each `generators` row are unchanged; this only normalizes the **bus-level** envelope for solvers that assume ordered limits. |
| `p_min_agg` | Σ(in-service generator PB / SBASE) |
| `p_max_agg` | Σ(in-service generator PT / SBASE); 9999 pu for PQ load buses |
| `v_mag_set` | Last in-service generator **VS** when finite and non-zero (PSS/E “unset” VS is 0); otherwise **Bus VM** — no band clamp on export |
| `v_ang_set` | Bus VA in degrees |

> **Design note (Option A, v0.14.7+)**: `GI` / `BI` / `GJ` / `BJ` are native per-unit
> line-end admittances on `metadata.base_mva` (PSS/E §4.1.1.5) and are written
> exclusively on `branches.g_from` / `b_from` / `g_to` / `b_to` with no division
> by `base_mva`. They are **never** folded into `buses.g_shunt` / `buses.b_shunt`.

---

## Section 0 — Case identification → `metadata` table

| PSS/E field | Rust `CaseId` field | RPF `metadata` column | Notes |
|---|---|---|---|
| SBASE | `sbase` | `base_mva` | System MVA base; default 100 MVA if absent. |
| REV | `rev` | `source_format_version` | RAW revision as Utf8 (e.g. `"33"`, `"35"`); paired with `source_format=psse_raw`. |
| BASFRQ | `basfrq` | `frequency_hz` | Nominal system frequency (Hz). |
| `/` comment | `title` | `study_name` | Free-form title on line 1 of the RAW file. `/` starts a comment only **outside** quoted fields. |
| — | — | `source_format` | Always `psse_raw` for this converter. |
| — | — | `source_identity_scheme` | Always `dense_bus_id` for this converter. |
| — | — | `raptrix_version` | Locked schema stamp (`v0.14.5`), the same value as file metadata `raptrix.version`. |
| — | — | `is_planning_case` | Always `true` for PSS/E RAW imports. |
| — | — | `case_mode` | `"flat_start_planning"` when all RAW bus voltages are approximately flat (`VM≈1.0`, `VA≈0`); otherwise `"warm_start_planning"`. |
| — | — | `timestamp_utc` | UTC wall-clock time of conversion as Arrow `Timestamp(Microsecond, UTC)`. |

---

## Section 1 — Bus data → `buses` table

| PSS/E field | RAW col | Rust `Bus` field | RPF column | Notes |
|---|---|---|---|---|
| I | 1 | `i` | `bus_id` | Positive integer ≤ 999 997. |
| NAME | 2 | `name` | `name` | Trailing spaces stripped; dictionary-encoded. Names may contain `/`; a `/` is a comment only outside quotes. |
| BASKV | 3 | `baskv` | `nominal_kv` | Base voltage in kV (required Float64). |
| IDE | 4 | `ide` | `type` | Dictionary tokens: **`PQ`**, **`PV`**, **`Slack`**. Per the PSS®E Program Operation Manual: `IDE=1` (load) and `IDE=4` (disconnected/isolated) map to `PQ`, `IDE=2` (voltage-regulating generator) maps to `PV`, and `IDE=3` (swing) maps to `Slack`. |
| AREA | 5 | `area` | `area` | Foreign key → `areas.area_id`. |
| ZONE | 6 | `zone` | `zone` | Foreign key → `zones.zone_id`. |
| OWNER | 7 | `owner` | `owner` | Foreign key → `owners.owner_id`. |
| GL | 8* | `gl` | `g_shunt` (partial) | Inline bus shunt conductance (MW @ 1 pu); folded into aggregated `g_shunt`. |
| BL | 9* | `bl` | `b_shunt` (partial) | Inline bus shunt susceptance (MVAr @ 1 pu); folded into aggregated `b_shunt`. |
| VM | — | `vm` | `v_mag_set` (fallback) | Used when no in-service generator supplies a non-zero finite **VS** for `v_mag_set` aggregation. |
| VA | — | `va` | `v_ang_set` | Bus.VA in degrees (contract units; do not convert to radians). |
| NVHI | — | `nvhi` | `v_max` | Normal voltage upper limit (pu); stored as parsed (missing tail fields → 0.0). |
| NVLO | — | `nvlo` | `v_min` | Normal voltage lower limit (pu); stored as parsed. |
| EVHI | — | `evhi` | *(not stored)* | Emergency voltage limits have no canonical column in v0.8.8. |
| EVLO | — | `evlo` | *(not stored)* | " |

\* GL/BL appear at columns 8–9 in some legacy RAW variants; absent in standard v35 bus records
where they belong in fixed shunt section 3.

If no explicit RAW `IDE=3` (swing) bus is present after parsing, export applies
a deterministic fallback and marks exactly one connected bus as slack before
writing `buses.type` (largest connected online generation, then degree, then
lowest bus id tie-break). RAW `IDE=4` (disconnected/isolated) buses are folded
into the PQ pool to mirror raptrix-core's RAW import convention and are never
considered as slack candidates.

**Aggregated-only columns** (no direct PSS/E bus field — derived via `BusAggregate`):

| RPF column | Source |
|---|---|
| `p_sched` | Net scheduled active injection (see bus aggregation table above). |
| `q_sched` | Net scheduled reactive injection = `qg_sched_pu − qd_load_pu`. |
| `qd_load_pu` | Σ(in-service load QL) / SBASE; signed. **(v0.9.4+)** |
| `qg_sched_pu` | Σ(in-service generator QG) / SBASE. **(v0.9.4+)** |
| `g_shunt` | Bus GL + fixed shunts + in-service line-end `g_from` / `g_to`. The branch row keeps the ends separately. |
| `b_shunt` | Bus BL + fixed shunts + in-service line-end `b_from` / `b_to`. The branch row keeps the ends separately. |
| `q_min` / `q_max` | Generator reactive capability range at bus. |
| `p_min_agg` / `p_max_agg` | Generator active range at bus. |
| `bus_uuid` | Synthesized as `"psse:bus:{bus_id}"` for stable cross-file identity. |

---

## Section 2 — Load data → `loads` table

| PSS/E field | Rust `Load` field | RPF column | Notes |
|---|---|---|---|
| I | `i` | `bus_id` | Foreign key → `buses.bus_id`. |
| ID | `id` | `id` | 1–2 char identifier; dictionary-encoded. |
| STATUS | `status` | `status` | Bool: 1 → true, 0 → false. |
| PL | `pl` | `p_pu` | Constant-power active load; PL / SBASE. |
| QL | `ql` | `q_pu` | Constant-power reactive load; QL / SBASE. |
| IP | `ip` | `p_i_pu` | Constant-current active component; IP / SBASE. Nullable when source term is not present in the LOAD row. |
| IQ | `iq` | `q_i_pu` | Constant-current reactive component; IQ / SBASE. Nullable when source term is not present in the LOAD row. |
| YP | `yp` | `p_y_pu` | Constant-admittance active component; YP / SBASE. Nullable when source term is not present in the LOAD row. |
| YQ | `yq` | `q_y_pu` | Constant-admittance reactive component; YQ / SBASE. Nullable when source term is not present in the LOAD row. |
| AREA | `area` | *(not stored)* | |
| ZONE | `zone` | *(not stored)* | |
| OWNER | `owner` | *(not stored)* | |
| SCALE | `scale` | *(not stored)* | Wind-machine flag. |
| INTRPT | `intrpt` | *(not stored)* | Interruptible load flag. |
| — | — | `name` | Always null (PSS/E loads have no display name). |

> **ZIP load note**: RPF v0.9.1 carries full constant-power + constant-current + constant-admittance terms on `loads`. Source sign is preserved exactly; missing ZIP source terms are exported as null (not fabricated zeros).

---

## Section 3 — Fixed shunt data → `fixed_shunts` table

| PSS/E field | Rust `FixedShunt` field | RPF column | Notes |
|---|---|---|---|
| I | `i` | `bus_id` | |
| ID | `id` | `id` | |
| STATUS | `status` | `status` | Bool. |
| GL | `gl` | `g_pu` | GL / SBASE. |
| BL | `bl` | `b_pu` | BL / SBASE. |

**Inline bus shunts**: any Bus record with `GL ≠ 0` or `BL ≠ 0` generates a
synthetic `fixed_shunts` row with `id = "1"`, in addition to being folded into
the `buses.g_shunt` / `buses.b_shunt` aggregate. This ensures downstream readers
that rebuild shunt injections from `fixed_shunts` alone get the correct totals.

---

## Section 4 — Generator data → `generators` table

| PSS/E field | Rust `Generator` field | RPF column | Notes |
|---|---|---|---|
| I | `i` | `bus_id` | |
| ID | `id` | `id` | Dictionary-encoded. |
| PG | `pg` | `p_sched_mw` | MW as in RAW. |
| PT | `pt` | `p_max_mw` | MW. Blank PT (exactly 0) falls back to MBASE. A negative PT is kept. |
| PB | `pb` | `p_min_mw` | MW. Negative PB is kept. If PB > PT, PB is set to PT. |
| QT | `qt` | `q_max_mvar` | MVAr. |
| QB | `qb` | `q_min_mvar` | MVAr. |
| STAT | `stat` | `status` | Bool. |
| MBASE | `mbase` | `mbase_mva` | Machine MVA base in MVA (not normalised). |
| O1 | `o1` | `owner_id` | Nullable when 0. v35: follows `BASLOD` (not stored). |
| IREG | `ireg` | `controlled_bus_id` | Nullable: `null` when IREG unset/`0` or same as machine `bus_id` (local regulation); else remote regulated bus (**dense `bus_id`**). |
| VS, IREG, ZR, ZX, RT, XT, GTAP, RMPCT, QG | `vs`, `ireg`, … | `params` | Map keys: `vs`, `ireg` (only when IREG > 0 in RAW), `zr`, `zx`, `rt`, `xt`, `gtap`, `rmpct`, `qg` (MVAr) — same numeric units as PSS/E RAW. |
| WMOD, WPF | `wmod`, `wpf` | `params` | Parsed after owner block `O1,F1,…,O4,F4` (v33: idx 26–27; v35: idx 28–29). DYR-first IBR classification; WMOD is fallback when DYR has no IBR model. |
| — | DYR (`DyrGeneratorData`) | `params` | Adds `H`, `xd_prime`, `D` when finite (alongside RAW keys above). |
| VS | `vs` | *(also bus aggregate)* | With other in-service machines at the bus, last **non-zero** finite `VS` sets `buses.v_mag_set` when present; else `buses` uses bus `VM`. |
| QG | `qg` | `q_sched_mvar` | MVAr schedule per generator; also contributes to `buses.q_sched` aggregate. |
| — | — | `name` | Always null (PSS/E generators have no display name in RAW). |

---

## Section 5 — Branch data → `branches` table

| PSS/E field | Rust `Branch` field | RPF column | Notes |
|---|---|---|---|
| I | `i` | `from_bus_id` | |
| J | `j` | `to_bus_id` | |
| CKT | `ckt` | `ckt` | Dictionary-encoded. |
| R | `r` | `r` | Per-unit on system base. |
| X | `x` | `x` | Per-unit on system base. |
| B | `b` | `b_shunt` | Total line charging susceptance (pu system base). |
| RATEA | `ratea` | `rate_a` | RATEA / SBASE (per-unit). |
| RATEB | `rateb` | `rate_b` | RATEB / SBASE. |
| RATEC | `ratec` | `rate_c` | RATEC / SBASE. |
| ST | `st` | `status` | Bool. Out-of-service rows stay in the table with `status=false`. |
| GI | `gi` | `g_from` | From-end conductance in native per-unit (no division by `base_mva`). A parsed 0 is 0, including out-of-service lines. Not added to `buses.g_shunt`. |
| BI | `bi` | `b_from` | From-end susceptance in native per-unit. Positive is capacitive. A parsed 0 is 0. Not added to `buses.b_shunt`. |
| GJ | `gj` | `g_to` | To-end conductance in native per-unit. Same zero and out-of-service rule as `g_from`. |
| BJ | `bj` | `b_to` | To-end susceptance in native per-unit. Positive is capacitive. |
| MET | `met` | *(not stored)* | Metered end flag. |
| LEN | `len` | *(not stored)* | Line length (user units). |
| O1 | `o1` | *(not stored)* | Owner number. |
| — | — | `tap` | Always 1.0 (PSS/E lines carry no tap). |
| — | — | `phase` | Always 0.0 (no phase shift on line branches). |
| — | — | `branch_id` | 1-based row index synthesized at export time. |
| — | — | `name` | Always null. |
| — | — | `from_nominal_kv` | Required. Resolved from `buses.nominal_kv` at export time. |
| — | — | `to_nominal_kv` | Required. Resolved from `buses.nominal_kv` at export time. |

`branches.b_shunt` remains total line charging (`B`). It is not the sum of `b_from` and `b_to`.

Out-of-service branches stay in `branches` with `status=false`, so the row count matches the non-terminator branch records in the source. A view that lists only in-service equipment will show fewer rows. The end-shunt columns are still filled on those rows.

**v0.8.6+ FACTS extension columns** (nullable; populated when section-18 rows can be matched safely):

| RPF column | Type | Notes |
|---|---|---|
| `device_type` | Dict<Int32,Utf8> | From section-18 model token when a unique branch match exists. |
| `control_mode` | Dict<Int32,Utf8> | Currently null unless parsed by a model-specific decoder. |
| `control_target_flow_mw` | Float64 | Currently null unless parsed by a model-specific decoder. |
| `x_min_pu` | Float64 | Currently null unless parsed by a model-specific decoder. |
| `x_max_pu` | Float64 | Currently null unless parsed by a model-specific decoder. |
| `injected_voltage_mag_pu` | Float64 | Currently null unless parsed by a model-specific decoder. |
| `injected_voltage_angle_deg` | Float64 | Currently null unless parsed by a model-specific decoder. |
| `facts_params` | Map<Utf8,Float64> | Numeric FACTS tokens preserved as `p1..pN` for matched rows. |

> FACTS rows are now ingested from PSS/E section 18 in a conservative first pass.
> Branch-level FACTS columns are populated only when a FACTS row can be matched
> to exactly one branch by endpoint bus pair. Ambiguous matches remain null.
> This preserves schema compatibility while enabling incremental model coverage.

---

## Section 6 — Transformer data → `transformers_2w` table

PSS/E two-winding transformer records span **four lines** in the RAW file.
Three-winding transformers (K ≠ 0) are expanded at parse time into **three
2-winding legs** with a synthetic star bus for solver compatibility.
At export time the converter enforces one representation policy per file:
`native_3w` (default) exports only native rows in `transformers_3w`, while
`expanded` exports only star-leg rows in `transformers_2w`.

| PSS/E field | RAW line | Rust `TwoWindingTransformer` field | RPF column | Notes |
|---|---|---|---|---|
| I | 1 | `i` | `from_bus_id` | Winding 1 bus. |
| J | 1 | `j` | `to_bus_id` | Winding 2 bus. |
| CKT | 1 | `ckt` | `ckt` | |
| STAT | 1 | `stat` | `status` | Bool. |
| MAG1 | 1 | `mag1` | `g` | Magnetising conductance. CM=1: pu system base (written as-is). CM=2 rejected. |
| MAG2 | 1 | `mag2` | `b` | Magnetising susceptance. Same CM rule as MAG1. |
| R1-2 | 2 | `r12` | `r` | Series resistance, **pu on system SBASE** after CZ convert. CZ=1 identity; CZ=2 `× SBASE/SBASE1-2`; CZ=3 watts + \|Z\| on winding base, then the CZ=2 scale. |
| X1-2 | 2 | `x12` | `x` | Series reactance, same CZ convert as `r`. |
| SBASE1-2 | 2 | `sbase12` | *(not stored)* | Winding MVA base; used for CZ=2/3 convert. 3W also reads SBASE2-3 / SBASE3-1 and converts each pair before star expansion. |
| WINDV1 | 3 | `windv1` | `tap_ratio` | From-side off-nominal tap = (winding-1 pu of BASKV) / (winding-2 pu of BASKV). CW=1: WINDV already pu of BASKV. CW=2: WINDV/BASKV (kV). CW=3: WINDV×NOMV/BASKV. |
| NOMV1 | 3 | `nomv1` | `from_nominal_kv` | Required. Uses `NOMV1` when positive, else falls back to connected bus nominal-kV. |
| ANG1 | 3 | `ang1` | `phase_shift` | Degrees on the wire (core converts to radians on materialize). |
| RATA1 | 3 | `rata1` | `rate_a` | RATA1 / SBASE (pu). |
| RATB1 | 3 | `ratb1` | `rate_b` | RATB1 / SBASE. |
| RATC1 | 3 | `ratc1` | `rate_c` | RATC1 / SBASE. |
| COD1 | 3 | `cod1` | `tap_control_mode` | RAW COD. All eight tap-control columns null when COD=0 or the discrete grid is incomplete. Not `branches.control_mode`. |
| CONT1 | 3 | `cont1` | `regulated_bus_id` | Null when CONT=0. Dense bus_id. |
| RMA1 | 3 | `rma1` | `tap_max` | Null unless `usable_tap_control`. |
| RMI1 | 3 | `rmi1` | `tap_min` | Null unless `usable_tap_control`. |
| — | — | — | `tap_limit_unit` | **This writer's default:** `degrees` when `abs(COD)==3`, else `ratio`. Not a physics law — other decks may use degrees on other CODs. On-wire authority is this column; readers must not re-derive from COD. Null with the rest when fixed. |
| NTP1 | 3 | `ntp1` | `n_positions` | Null unless NTP>1 and RMA>RMI. |
| — | — | — | `tap_step` | `(RMA-RMI)/(NTP-1)` when NTP>1. Never inferred from WINDV1. |
| — | — | — | `operation_time_min` | Always null from RAW (not in PSS/E). |
| WINDV2 | 4 | `windv2` | *(denominator of `tap_ratio`)* | Defaults to 1.0 when missing/zero. Used with WINDV1 after CW convert. |
| NOMV2 | 4 | `nomv2` | `to_nominal_kv` | Required. Uses `NOMV2` when positive, else falls back to connected bus nominal-kV (or opposite-side bus for synthetic star-leg rows). |
| — | — | — | `nominal_tap_ratio` | Derived as `NOMV1 / NOMV2` when both rated voltages are present; falls back to `1.0` otherwise. |
| — | — | — | `vector_group` | Always `"unknown"`. PSS/E RAW does not directly encode IEC vector-group semantics; `CW` / `CZ` describe voltage and impedance coding, not winding connection group. |
| — | — | — | `winding1_r` / `winding1_x` | Placeholder 0.0 in this exporter; series branch R/X carry the modeled impedance. |
| — | — | — | `winding2_r` / `winding2_x` | Always 0.0. |
| — | — | — | `name` | Always null. |

**3W tap control:** only winding-H / COD1 is mapped onto the shared eight-column block. M/L LTC is out of scope for v0.14.2 and is not a converter bug.

**3-winding representation policy**: PSS/E 3W transformers produce both native
and star-expanded forms during parsing, but exporter normalization guarantees
that only one active form is written per file. Root metadata key
`rpf.transformer_representation_mode` is set to `native_3w` or `expanded`.
In `native_3w` mode, only `transformers_3w` rows are written with pairwise
impedances (`r_hm/x_hm`, `r_hl/x_hl`, `r_ml/x_ml`), winding taps, scalar
ratings (`rate_a/rate_b/rate_c` as minimum across windings), and `star_bus_id`
for stable identity. In `expanded` mode, the file contains three
`transformers_2w` rows (H→star, M→star, L→star) per 3-winding device. Synthetic
star bus IDs are greater than 10 000 000 and are not emitted in the exported
`buses` table.

---

## Section 7 — Area interchange data → `areas` table

| PSS/E field | Rust `Area` field | RPF column | Notes |
|---|---|---|---|
| I | `i` | `area_id` | Integer area number. |
| ARNAM | `arnam` | `name` | Up to 12 characters. |
| PDES | `pdes` | `interchange_mw` | Desired net interchange in MW (Float64). |
| ISW | `isw` | *(not stored)* | Swing bus for the area; no RPF column in v0.8.7. |
| PTOL | `ptol` | *(not stored)* | Interchange tolerance bandwidth in MW. |

---

## Section 13 — Zone data → `zones` table

| PSS/E field | Rust `Zone` field | RPF column | Notes |
|---|---|---|---|
| I | `i` | `zone_id` | Integer zone number. |
| ZONAM | `zonam` | `name` | Up to 12 characters. |

---

## Section 15 — Owner data → `owners` table

| PSS/E field | Rust `Owner` field | RPF column | Notes |
|---|---|---|---|
| I | `i` | `owner_id` | Integer owner number. |
| OWNAM | `ownam` | `name` | Up to 12 characters. |

---

## Section 17 — Switched shunt data → `switched_shunts` table

| PSS/E field | Rust `SwitchedShunt` field | RPF column | Notes |
|---|---|---|---|
| I | `i` | `bus_id` | |
| STAT | `stat` | `status` | Bool. |
| VSWHI | `vswhi` | `v_high` | Voltage upper control limit (pu). |
| VSWLO | `vswlo` | `v_low` | Voltage lower control limit (pu). |
| BINIT | `binit` | `b_init_pu` | BINIT / SBASE. Authoritative initial susceptance. |
| N1–N8 / B1–B8 | `steps` (expanded) | `b_steps` | List<Float64>: each Nk copies of Bk/SBASE. |
| — | — | `current_step` | Estimated from BINIT: closest cumulative step sum index. |
| — | — | `shunt_id` | Synthesized: `"{bus_id}_shunt_{n}"` (1-indexed per bus). |
| MODSW | `modsw` | `shunt_control_mode` | 0 → `locked`, 1 → `discrete_voltage`, 2 → `continuous_voltage`. Any other code → null + `unknown_modsw` (bus I and the integer). |
| ADJM | `adjm` | *(not stored)* | Adjustment method. |
| SWREM | `swrem` | `regulated_bus_id` | 0 or I → null (local). Remote dense `bus_id` otherwise. |
| RMPCT | `rmpct` | *(not stored)* | Remote reactive fraction. |
| RMIDNT | `rmidnt` | *(not stored)* | Remote bus name. |

---

## DYR dynamic models → `dynamics_models` table

The optional `.dyr` file is parsed record-by-record and every numeric model row
is preserved in `dynamics_models`. This includes synchronous machines, exciters,
governors, PSS models, plant controllers, and renewable controls present in the
input deck.

| DYR record field | Rust field | RPF column | Notes |
|---|---|---|---|
| Bus number | `DyrModelData.bus_id` | `bus_id` | Model attachment bus. |
| Machine / device ID | `DyrModelData.id` | `gen_id` | Preserved as the PSS/E ID token; machine-linked models join via `generators.mrid` / `generators.generator_id` (there is no `generators.id`). |
| Model name | `DyrModelData.model` | `model_type` | Examples: `"GENROU"`, `"ESST4B"`, `"GGOV1"`, `"PSS2A"`, `"REGCA1"`. |
| Parameter 1..N | `DyrModelData.params` | `params["p1"]` ... `params["pN"]` | Numeric parameters are written in source order using 1-based keys. A non-numeric token is not stored as 0. |
| Named ICON/CON | dictionary | `params["H"]`, `params["vdip"]`, … | When `raptrix-cim-arrow` `dyn_dictionary` knows the model and the token count matches, each column is also stored under its canonical name. `params_named=1`, `dict_code`, `icon_count`, `con_count`. A length mismatch sets `token_count_mismatch=1` and keeps positional keys only. |
| Provenance | — | `params["source_dyr"]=1` | Every DYR row. |
| REPCA1 monitor | RAW branch table | `mon_from_bus`, `mon_to_bus`, `mon_ckt`, `mon_branch_id` | `mon_branch_id` is the 1-based `branches.branch_id` when the from/to/ckt triple matches. |
| USRMDL | header NI/NC | `model_type=USRMDL:<name>`, `icon1..`, `con1..` | `params_named=0`. |
| — | — | `perc1_params` | **v0.10.0+**: nullable struct column required by the interchange contract. This exporter writes **null** on every row until PERC1 parameters are mapped from DYR. |

**Interaction with `generators` table**: a supported synchronous-machine subset
is lifted into the `generators` table so common machine parameters (`h`, `xd_prime`, `D`) are available on generator rows where DYR data allows.

| Supported machine family | `generators.h` source | `generators.D` source | `generators.xd_prime` source |
|---|---|---|---|
| `GENROU`, `GENROE` | DYR parameter 5 (`p5`) | DYR parameter 6 (`p6`) | DYR parameter 9 (`p9`) |
| `GENSAL`, `GENSAE` | DYR parameter 4 (`p4`) | DYR parameter 5 (`p5`) | DYR parameter 8 (`p8`) |
| `GENCLS` | DYR parameter 1 (`p1`) | DYR parameter 2 (`p2`) | falls back to RAW `ZX` |

When no matching supported machine model is present, `generators.h = 0.0`,
`generators.D = 0.0`, and `generators.xd_prime = ZX` are written as fallbacks.

---

## RAW sections — coverage snapshot

| PSS/E section | RPF table | Status (this crate) |
|---|---|---|
| Section 8 — Two-terminal DC | `dc_lines_2w` and `dc_converters` | A named MDC=1 line is the three-record group (control, rectifier, inverter). Rectifier is `from_bus_id`. SETVL is `p_setpoint_mw` (rectifier DC power; METER does not move it). RDC is `r_ohm`. VSCHD is `v_setpoint_kv`. Each terminal row stores `n_bridges`, `ebas_kv`, `tr`, `tap`, `tap_max` (TMX), `tap_min` (TMN), and `xc_ohm`. A missing or non-numeric ratio or tap is null; a parsed 0 stays 0. ANMX/ANMN are not written to `alpha_deg` / `gamma_deg`. METER `I` sets `is_meter_end` on the inverter only; METER `R` sets it on the rectifier only; any other token leaves both false. One-line bus-pair rows stay a `dc_lines_2w` row with no converter row. |
| Section 9 — VSC DC | `dc_lines_2w` | Shorthand rows use `converter_type=vsc` and do not invent `dc_converters` rows. |
| Section 10 — Impedance correction | — | Not converted here. |
| Section 11 — Multi-terminal DC | — | Not converted here. |
| Section 12 — Multi-section line | `multi_section_lines` (+ `branches` linkage) | Converted for supported records; malformed rows are skipped with parser accounting. |
| Section 14 — Inter-area transfer | — | Not converted here. |
| Section 18 — FACTS devices | `branches` FACTS columns | Subset: parser may attach FACTS metadata to matching branches when the deck allows a safe mapping. |
| Section 19 — GNE devices | — | Not converted here. |
| Section 20 — Induction machines | — | Not converted here. |
| v35 System Switching Devices | — | Parser advances past these records without emitting them. |

**DYR → RPF behavior (factual)**

| Topic | Behavior |
|---|---|
| Numeric model rows in `dynamics_models` | Written for parsed DYR records. |
| Synchronous-machine parameters on `generators` | Populated for `GENROU`, `GENROE`, `GENSAL`, `GENSAE`, `GENCLS` where parameters map cleanly. |
| Other DYR families (e.g. exciters, governors, PSS, renewables) | Retained as `dynamics_models` rows; consumers read `model_type` / `params` as needed. |
| Non-numeric / user-defined payloads | Not represented in `dynamics_models.params` (`Map<Utf8, Float64>` only). |

---

## PSS/E RAW coverage (solver-oriented)

**Exported today (static RAW path):** bus, load (PQ + ZIP columns — see `loads` schema), fixed shunt, generator, branch (including native per-unit per-end `g_from` / `b_from` / `g_to` / `b_to`), 2W/3W transformer, area, zone, owner, switched shunt (+ derived `switched_shunt_banks` joined by non-null `shunt_id`), multi-section line, two-terminal / VSC DC (`dc_lines_2w`, plus required table #19 `dc_converters` for three-record LCC lines), and optional `facts_devices` (sole authoritative FACTS table).

**Parser skips (records discarded in `parser.rs`):** SYSTEM-WIDE DATA, SYSTEM SWITCHING DEVICE, impedance correction, inter-area transfer, GNE device, induction machine blocks — no `Network` fields today. Multi-terminal DC is only flagged via `has_multi_terminal_dc`; no MTDC table in the interchange.

**Interchange schema limits (not PSS/E gaps):** load AREA/ZONE/OWNER/SCALE/INTRPT have no dedicated `loads` columns; `buses` has no EVHI/EVLO columns; `transformers_2w` has no `params` map for residual RAW-only knobs (CW/CZ/CM themselves are converted into system-base `r`/`x`/`tap_ratio`/MAG, not stored as codes). Closing remaining gaps requires `raptrix-cim-arrow` / schema-contract changes plus exporter updates.

---

## RPF table inventory (from PSS/E import)

| RPF table | Rows populated from | Always present |
|---|---|---|
| `metadata` | CaseId (section 0) + converter metadata | ✓ |
| `buses` | Section 1 (Bus) | ✓ |
| `branches` | Section 5 (Branch) | ✓ |
| `generators` | Section 4 (Generator) + optional DYR | ✓ |
| `loads` | Section 2 (Load) | ✓ |
| `fixed_shunts` | Section 3 (FixedShunt) + inline Bus GL/BL | ✓ |
| `switched_shunts` | Section 17 (SwitchedShunt) | ✓ |
| `transformers_2w` | Section 6 (2W and 3W star legs) | ✓ |
| `transformers_3w` | Section 6 (native 3W records, K≠0) | ✓ (0 rows when none present) |
| `areas` | Section 7 (Area) | ✓ |
| `zones` | Section 13 (Zone) | ✓ |
| `owners` | Section 15 (Owner) | ✓ |
| `contingencies` | *(not populated by PSS/E importer)* | ✓ (0 rows) |
| `interfaces` | *(not populated by PSS/E importer)* | ✓ (0 rows) |
| `dynamics_models` | Optional `.dyr` (GENROU/GENSAL/GENCLS) | ✓ (0 rows if no DYR) |
