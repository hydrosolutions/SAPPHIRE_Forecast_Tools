# PREPG-028 Recap weather cycle fallback and late forecast recovery

**Status** In Progress · **Priority** High · **Modules** `preprocessing_gateway`, `pipeline`, forecast recovery

Keep Kyrgyzhydromet’s morning forecast slots and the full operational ML horizon. Use the newest Recap weather cycle that meets the forecast’s input requirements. When no cycle qualifies, run the products whose inputs are ready and retry the pending products after weather arrives, keeping their original hydrological issue date.

## Incident and evidence

[PR #554](https://github.com/hydrosolutions/SAPPHIRE_Forecast_Tools/pull/554) switched Kyrgyz weather preprocessing to Recap and assumed a later cron schedule. Its operational test used the issue-day cycle after publication. The legacy control request let the gateway choose the weather run, and the legacy ensemble path tried the previous day when the current export was absent. Recap weather explicitly requests issue-day 00 UTC. Recap snow already tries the previous 12 UTC cycle when the issue-day export is unavailable. [Recap control and snow selection](../../../apps/preprocessing_gateway/recap_gateway.py) · [Legacy control and ensemble handling](../../../apps/preprocessing_gateway/Quantile_Mapping_OP.py)

The weather-dependent ML, postprocessing, and due monthly workflows can reach the gateway before the issue-day Recap export is available. Snow can use its independent fallback, and LR can run once its runoff inputs are ready. The deployment guide gives about 10:20 UTC, or 16:20 Bishkek time, for the publication of issue-day 00 UTC weather. [Deployment guidance](../../prod/update_deployment_checklist.md#25-update-crontabs-required)

The test fixtures model a missing issue-day export and older runs whose weather is too short or contains mixed timestamp spacing and a partial final day. An older run with nine complete future days is insufficient for the canonical ML forecast.

Both operational Pentad and Decad postprocessing use the same 11-target TFT, TiDE, and TSMixer forecasts. The current final-day fallback can fill only the last target after all preceding target days are complete. Nine complete days therefore cannot support the shared ML forecast, even if the intended Pentad display covers a shorter period. Keep this forecast contract in the first release. [Canonical generation](../../../apps/machine_learning/scr/utils_ml_forecast.py) · [Final-day fallback](../../../apps/iEasyHydroForecast/forecast_day_imputation.py)

## Approach and implementation phases

Moving every job after expected publication is a useful staging comparison and leaves the morning products waiting. Automatically reusing stored weather rows gives no reliable issue, cycle, or coverage check. Use bounded cycle selection and one same-day recovery path so morning delivery and late weather can coexist.

### Phase 1 Select and validate Recap weather

**Goal** Choose one usable weather cycle for the requested issue and product requirements before publishing any of its outputs. **Depends on** the baseline above. **Work** Gateway implementation and focused tests. [Recap gateway adapter](../../../apps/preprocessing_gateway/recap_gateway.py) · [Gateway caller and API writers](../../../apps/preprocessing_gateway/Quantile_Mapping_OP.py)

- Carry the hydrological issue date separately from the UTC weather cycle. Start with issue-day 00 UTC, then try previous-day 12 UTC and previous-day 00 UTC. That is a 24-hour lookback from the nominal weather cycle. Select the newest usable run among those three. Validate the whole candidate before publishing. Verify the exported IFS provenance on future target days against the requested cycle, and check the expected geometry set from deployment mappings or an independently verified gateway inventory. Use one cycle for precipitation, temperature and, where required, all configured ensemble HRUs and members. Retain the existing ensemble-consumption gate.
- Advance on an explicit missing export or a well-formed export with insufficient coverage. Keep the existing bounded transport retries and surface exhausted transport, authentication, configuration, and malformed-data failures with redacted diagnostics. Log the attempted cycles, coverage rejection, and accepted cycle when applicable.
- Check paired finite control values per geometry and each required ensemble member across the consumer’s required contiguous dates, including recent inputs. The shared ML run needs 11 future dates or 10 real dates when the approved final-day fallback is available. Determine whether that fallback applies before accepting shorter coverage. Mirror its check for any later finite precipitation or temperature, including unpaired data. Check coverage again on the quantile-mapped outputs used by the model. Keep the existing daily conversion for this release. Treat mixed timestamp grids according to that validator. Support for aggregating mixed intervals requires Recap’s interval-boundary contract and separate tests for accumulated precipitation and temperature.
- Verify the normal issue-day path, an older fully usable cycle, and the late-publication case where every morning candidate is too short. Prove that both variables and any required ensemble come from the accepted cycle.

### Phase 2 Make gateway completion specific to the inputs

**Goal** Let a forecast reuse published forcing only when it satisfies that forecast’s issue and coverage requirements. **Depends on** Phase 1. **Work** Gateway publication, Luigi dependency checks, and pipeline tests. [Gateway publication and stale-tail handling](../../../apps/preprocessing_gateway/Quantile_Mapping_OP.py) · [Luigi gateway dependency and marker](../../../apps/pipeline/pipeline_docker.py)

- Extend the existing per-issue completion record or add a versioned companion record. Record the provider, issue date, effective UTC cycle, verified coverage, completed input streams, and publication time. Write readiness atomically after outputs required by that record have been written and checked. Check the same explicit issue and coverage predicate in `get_gateway_dependency`, `ExternalPreprocessingGateway`, the running gateway task, and the gateway workflow. Separate readiness from `/app/log_*.txt` targets and identify distinct retry attempts in Luigi. Verify the final API values after both quantile mapping and `extend_era5_reanalysis.py`, which can write the same keys. Refresh Recap readiness when only a legacy date marker exists. Preserve the existing marker behavior for legacy-provider deployments.
- Validate the entire candidate before publishing. Serialize updates to the shared forcing files and API date range across morning jobs, late recovery, and maintenance. Prevent a stale worker from replacing a newer usable cycle. Bind readiness to the input read so a consumer cannot load forcing during an incomplete replacement. A failed or partial replacement must leave the affected inputs unavailable for reuse until read-back and repair succeed. Test a consumer reading during replacement and a restart between precipitation and temperature writes. Check stale interior and trailing values by code and variable. Coordinate both inputs and forecast writes across ordinary Luigi and recovery invocations, which use shared data and forecast keys.
- Use the actual input requirements at the affected dependency edges. Include every overlapping writer in the publication lock and invalidation path before enabling the new workflow. The ordinary and maintenance gateway tasks, direct gateway scripts, meteo history initialization, new-station backfill, and reanalysis CSV refresh can touch data used by forecasts. Keep the scheduled runoff and LR path available when its own inputs are ready. Let snow continue through its existing independent processing path. Confirm the input requirements for each due long-term mode before letting it proceed with only a subset of streams. The separate [INFRA-046 plan](mid_prio_gi_draft_infra_gateway_failure_blocks_non_consumers.md) tracks the general ensemble-stage dependency issue. The separate [LR-010 plan](mid_prio_gi_draft_lr_skip_reported_as_api_write_failure.md) tracks misleading reporting of LR skips.
- Verify that a marker for a different issue date, incomplete coverage, or a failed publication cannot satisfy a full ML job. Verify that an interrupted or older retry cannot replace a newer complete publication.

### Phase 3 Retry deferred forecasts when weather arrives

**Goal** Recover missing forecasts for the same issue date and report any outstanding products. **Depends on** Phase 2. **Work** Operational wrapper, regression tests, and staging verification. [Gateway entry point](../../../bin/run_preprocessing_gateway.sh) · [Latest-issue recovery wrapper](../../../bin/run_latest_forecast_recovery.sh) · [Existing recovery plan](review_gi_draft_automatic_forecast_recovery.md)

- Capture the hydrological issue date in the deployment’s configured timezone (Asia/Bishkek for Kyrgyzhydromet) and persist the pending issue and affected products. Keep the hydrological date fixed through each attempt. The weather cycle selection still uses UTC. Use a bounded same-day retry window informed by Recap publication timing. Keep the morning schedule, retry after the expected release, and coordinate with the maintenance window. For a pending issue, refresh and verify gateway readiness before recovery. Pass the captured date and exact pending scope through producers and both postprocessing readers, including across a restart or a UTC date boundary. Existing latest selectors can pick an older boundary for another product, so give this path an explicit issue and horizon or long-term mode. Keep waits for unpublished weather separate from hard failures and from Luigi success. Cover the shared temporary Luigi configuration and container cleanup paths when testing overlap.
- Reuse the existing protected writes and verified period rebuilds for the exact pending scope. Preserve the standalone latest-only run. Its current limit of three attempted units per model and five minutes is a repair budget, so keep incomplete units pending and work through bounded, resumable batches even when all stations are absent. Match same-day ML forcing to the operational final-day policy while retaining strict historical recovery behavior. Repair a missing derived period even if its daily sources were already healthy. Build a missing ensemble after all sources required for its composition are verified or explicitly excluded by the product’s eligibility rules. Check runoff and forcing at the model input boundary. A ready weather record alone cannot establish that the forecast was generated. [Daily maintenance integration](../../../bin/run_daily_maintenance.sh)
- Distinguish a weather-dependent product waiting on publication, a verified recovery, and a failure after the final retry. Report state, issue date, selected weather cycle, missing span, and affected products to operators. Treat configuration or authentication errors as failures requiring diagnosis. Confirm that a replay of the same completed issue makes no forecast changes.

## Implementation in the isolated worktree

- [Cycle selection](../../../apps/preprocessing_gateway/recap_gateway.py) tries up to three runs and checks provenance, independently configured geometries, and daily inputs before publication.
- [Explicit gateway publication](../../../apps/preprocessing_gateway/publish_recap_weather.py) verifies mapped CSVs and the final shared API values. It uses the inventory named by `SAPPHIRE_RECAP_WEATHER_INVENTORY` under the deployment configuration directory. The tested ensemble file layout has one shape per HRU.
- The [staged gateway launcher](../../../bin/run_preprocessing_gateway.sh) accepts an explicit issue date, coverage, streams, and attempt ID. Luigi records the attempt separately from the active weather generation. The launcher distinguishes verified readiness, deferred weather, and hard failure.
- The [durable retry dispatcher](../../../apps/pipeline/src/recap_deferred_issue.py) retains the original issue and planned products. The [DAY](../../../apps/machine_learning/recover_failed_forecasts.py), [short-term derived](../../../apps/postprocessing_forecasts/src/recovered_periods.py), [long-term raw](../../../apps/long_term_forecasting/recover_latest_forecasts.py), and [long-term derived](../../../apps/postprocessing_forecasts/src/recovered_long_term.py) recovery code can work on exact scopes. Late-weather ML uses its own audit directory so each recovery path resumes only the writes it started.
- Operational acceptance requires the scheduler to register the morning scope and call the exact recovery code on retry. Publishers and readers must use the same verified API endpoint or mounted control-member CSV directory. It also requires forecast-write lease coverage for overlapping jobs, admission rules for maintenance and migrations, and a test-server run with weather arriving after the morning schedule.

## Acceptance criteria

- [x] Selection verifies the entire candidate, including source cycle and expected geometry coverage, before any older-cycle outputs can be published.
- [ ] Gateway readiness describes the final published generation and stays correct across readers, overlapping writers, retries, and existing Luigi logs.
- [ ] Same-day recovery handles a missed batch beyond the maintenance repair cap, preserves healthy keys and the original issue date, and reports what still awaits weather or runoff.
- [x] Legacy-provider output and the existing standalone recovery remain covered by regression tests.

## Verification and rollout

- Add focused tests in [Recap gateway tests](../../../apps/preprocessing_gateway/test/test_recap_gateway.py) and [pipeline recovery tests](../../../apps/pipeline/tests/test_latest_recovery_wrapper.py). Reproduce the late-publication timing and coverage with synthetic fixtures, including the mixed timestamp day and the partial final day. Exercise the ready-by-morning, older-usable, insufficient-morning-coverage, late-arrival, stale-marker, overlapping-writer, and retry-exhaustion paths. Cover complete existing forecasts, absent issue rows, and a due monthly issue without using operational station data in fixtures.
- Run `apps/run_tests.sh` for the affected modules and consumers, plus the gateway and pipeline image checks. On the test deployment, verify forecast data and timestamps through the API in a morning run with insufficient weather and a later run that supplies full coverage. Confirm the original issue date, selected cycle, and that healthy forecasts remain unchanged. Run the same checks with the legacy provider before rollout.
- Update the [gateway README](../../../apps/preprocessing_gateway/README.md) and [deployment checklist](../../prod/update_deployment_checklist.md) with the cycle limit, readiness rule, deferred state, retry schedule, and operator recovery steps. Validate actual cron timezone, image revisions, publication timing, and maintenance overlap on the target. Stage and review the implementation before proposing live scheduling changes.

The first release retains the existing forecast lengths and final-day imputation policy. A shorter morning ML product or new precipitation aggregation belongs in a separate model validation.

```json
{
  "phases": {
    "select_and_validate_weather": {"depends_on": []},
    "verify_published_inputs": {"depends_on": ["select_and_validate_weather"]},
    "recover_deferred_forecasts": {"depends_on": ["verify_published_inputs"]}
  }
}
```
