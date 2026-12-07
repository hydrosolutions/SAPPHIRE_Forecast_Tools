# Use the same five-day issue window for scheduling and execution (LTF-007)

- **Status**. High-priority draft, reviewed 2026-12-07.
- **Implementation baseline**. `origin/maxat_sapphire_2` at `228fb20e` (PR #552). The fetched
  `origin/main` at `eb904b2f` has no long-term forecasting application or cron entry point.
- **Scope**. `apps/long_term_forecasting` and its scheduling consumers. The Kyrgyz
  validation also required a scoped local validator check and a postprocessing
  quantile guard for incomplete bands.
- **Related**. LTF-012 (models reporting success with unusable output), LTF-014 (quarterly
  schedule), INFRA-022 (validator gating), INFRA-028 (run manifest).

## Evidence

Maxat reported that three monthly modes succeeded on the test server while `month_0` skipped
at 10 days from its 2026-12-10 issue date. Its dependent models were logged as blocked by
failed dependencies. The forecast task exited 1 and the long-term cron wrapper exited 8.

A local replay on `228fb20e` used synthetic model configurations and input data with the real
Python scheduler, forecast CLI, Luigi workflow and shell wrapper. Docker execution was stubbed
at the workflow boundary. The replay used Nov 30 to reconstruct the reported 10-day offset.

| Reference date | Distance to Dec 10 | `month_0` | `month_1`–`month_3` |
|---|---:|---|---|
| 2026-11-26 | 14 days | Scheduler excluded it | Forecast CLI exited 0 |
| 2026-11-29 | 11 days | Scheduler excluded it | Forecast CLI exited 0 |
| 2026-11-30 | 10 days | Scheduler admitted it. No model ran or wrote a forecast. CLI exit 1, workflow exit 8. | Forecast CLI exited 0 |

The documented Nov 26 pre-merge run exercised 27 model executions across the three active
monthly modes. The local replay explains why that date passed. Existing tests checked the
scheduler, execution date gate and exit-code plumbing separately. The execution test labelled
“outside window” is 15 days from the issue date, outside both tolerances. The Docker schedule
smoke checks that a fixed 2026-03-25 query returns active modes. These checks left the 6–10 day
handoff untested. [PR #551 validation](https://github.com/hydrosolutions/SAPPHIRE_Forecast_Tools/pull/551)

The mismatch was documented on 2026-08-18 and confirmed in Tajik production the next day,
meeting the owner's condition for High priority. The production crontab used days 10 and 25
against an issue day of 1. PR #456 aligned that cron with its configured issue day. The
forecast CLI exited 0 for the reproduced skip at the time. PR #537 later made failed model
results propagate to the process exit code. The currently shipped code counts an ordinary
date skip as a failed model result. The proposed LTF-014 calendar-quarter schedule would
have the same exposure on Dec 19 when the issue date is Dec 25.
[PR #456](https://github.com/hydrosolutions/SAPPHIRE_Forecast_Tools/pull/456) · [PR #537](https://github.com/hydrosolutions/SAPPHIRE_Forecast_Tools/pull/537)

## Current behavior on the deployment branch

| Entry point | Current decision |
|---|---|
| `lt_schedule_query.py` | Applies a 10-day limit to an approximate day-of-month distance. The mode is active when any member qualifies. Unrestricted member calendars bypass the second, exact-date check. |
| `lt_utils.check_valid_forecast_issue_date` | Resolves the nearest real issue date for each model's `forecast_months` and accepts offsets within five days, inclusive. Late execution snaps back to the issue date. Early execution keeps the reference date. |
| `run_forecast.py` | Loads forecast inputs before evaluating model dates. A date skip returns `False`. Dependency checks and the final `all(...)` treat it as a failure. |
| `apps/run_locally.sh` | Falls back to a hard-coded five-day, approximate calendar and guessed modes when the query fails. JSON parse errors can be read as an empty schedule. |
| `RunLongTermWorkflow` and the cron wrapper | An empty valid schedule completes as a no-op. A failed mode blocks downstream work. The wrapper reports Luigi's `not_run = 8` result when the root workflow cannot complete. |

Calendar arithmetic matters independently of the tolerance. For a Feb 25 issue on Mar 1,
2026, the real distance is four days and the 30-day approximation gives six. For a Feb 6 issue
on Jan 31, 2026, the real distance is six days and the approximation gives five. A constant
change alone would leave incorrect decisions in both directions.

## Implementation plan

1. **Add the regression before changing behavior.** Use the same synthetic configs and fixed
   reference date in the real schedule query, the normal forecast CLI and the Luigi workflow.
   Assert the intended Nov 30 result from the acceptance criteria and confirm the test fails
   on the baseline because `month_0` is admitted and the workflow fails. Use Nov 26 or 29 as
   a control. Stub external data, model calculation and Docker execution while retaining
   the scheduling, CLI and workflow logic.
2. **Share the exact five-day model rule.** Keep the owner decision from 2026-08-18. Put the
   inclusive window and its date predicate in the planned flat `lt_schedule_rules.py` module.
   Reuse `nearest_scheduled_issue_date` in the scheduler and model gate, with the existing
   month restrictions and end-of-month clamping. Apply the exact check even for all-month
   calendars. Admit a mode when at least one member qualifies. Preserve mode order, the
   calibration-only mode exclusion, and the `active_modes`, `skipped_modes` and
   `skill_metric_types` JSON fields. Preserve the default all-month calendar for an omitted
   `forecast_months`. Surface invalid member calendars as configuration diagnostics. Retire the
   approximate distance from the scheduling path and update the comments and tests that
   claim model execution uses ten days.
3. **Classify ordinary scheduling skips before executing models.** In the ordinary forecast
   command, evaluate the selected models against the reference date before loading forecast
   data and evaluating dependencies. Log off-window candidates as skipped. A valid run with
   no eligible models exits 0 with no forecast writes. In a mixed mode, due models run in
   dependency order. A due model with an unmet required dependency, a model execution error
   or a delivery failure still causes a nonzero result under the existing execution rules.
   Preserve explicitly selected model handling, early and late effective dates, and the
   single-model return and delivery contract used by latest recovery.
4. **Remove the local shell fallback.** Preserve the 2026-08-18 owner decision to remove
   `is_lt_issue_window`. Both schedule-query callers in `run_locally.sh` must distinguish a
   valid empty schedule from a failed query or invalid JSON. Record query failures with a
   diagnostic and a nonzero final result, including under `--continue-on-error`. Prevent
   forecast and long-term postprocessing dispatch after query failure. Keep the explicit
   forecast-date override and mode-selection entry points. Check available deployment logs
   for repeated fallback use before rollout and flag any configuration that needs repair.
5. **Land the narrow extraction with this fix.** Reuse the placement from revision 4 of the
   [schedule authority extraction plan](../working/lt_schedule_authority_extraction_plan.md).
   That plan predates the incident and describes a behavior-preserving refactor. Extract only
   the pieces needed for the shared rule here. The production scheduling fix can ship
   independently of the validator and manifest work.

## Acceptance criteria

- At five days inclusive both gates allow a configured model. At six and ten days both
  decline it. Cover past and future offsets, restricted and unrestricted model calendars,
  a short February, a 31-day month boundary and a year rollover. Verify issue-date clamping
  and the existing early and late execution dates.
- The Nov 30 fixture selects `month_1`–`month_3` and skips `month_0`. Those three modes
  still complete and the automatic long-term workflow exits 0. A date with zero active
  modes leaves the workflow successful with no long-term model or postprocessing tasks.
  The direct ordinary CLI exits 0 with an explicit skip, zero forecast data reads and zero
  forecast writes.
- A mixed model calendar exercises a due member and an off-window sibling. Verify a
  separate due-model failure and a failed required dependency still reach the workflow
  status. Keep existing dated and latest recovery tests passing.
- For both local schedule-query callers, test a valid empty result, nonzero query exit
  and malformed or incomplete JSON. Verify a failure stays visible with
  `--continue-on-error`, and that no guessed modes are launched. Check the Docker
  schedule smoke's positive date against its fixture's configured issue day.
- Before implementation is merged, run the long-term and pipeline suites and the full test
  suite through `apps/run_tests.sh`. Run the local operational pipeline and Docker smoke
  tests per the repository's
  [testing workflow](../../dev/testing_workflow.md). Include the fixed-date boundary
  replay in the release validation.

## Implementation validation

The fixed November 30 replay completed through Luigi and the cron wrapper with
`month_1`–`month_3` and postprocessing. An empty schedule exited 0. A delivery failure
in a due mode still produced wrapper exit 8. The rebuilt Docker image reproduced the
schedule and the successful explicit `month_0` no-op. All eight Docker builds and smoke
checks in `apps/run_docker_tests.sh --skip-ml` passed.

The full `apps/run_tests.sh` run reported 9,761 passed, 12 inherited skips and two
expected failures. The locked long-term environment exercised all 256 tests with
zero skips, including the three fixture-conditional tests skipped in the full suite.
The locked ML environment passed 530 tests.

`apps/run_locally.sh all` finished in 34 minutes on an isolated copy of the
Kyrgyz development data. All 11 stages and three validation invocations passed.

On the Kyrgyz development configuration, the December 7 short-term pipeline
completed. The latest pentad and decade issue dates initially had failed daily ML
rows. After restoring missing runoff inputs and rebuilding those two issue dates,
the development API returned 247 usable combined forecasts for the December 5
pentad and 237 for the November 30 decade. Each issue also had 52 usable linear
regression forecasts. The rebuilt forecasts covered all three configured daily ML
models and both short-term ensemble models, with zero crossed quantiles in either
issue. December 7 daily inference produced 561 usable target rows per ML model.

The December 7 Kyrgyz operational schedule selected `month_0`, three days before
its December 10 issue day. All nine due models completed. The development API
returned 448 model rows dated December 7, of which 337 contained a usable forecast.
The two models blocked in the November 30 incident both delivered usable forecasts.
Monthly postprocessing, skill recalculation and gap-fill completed. Gap-fill
published 52 Skilled Mean and 52 Naive Mean rows for the December 7 issue. Direct
API readback found 441 monthly rows with values across the model and ensemble outputs.

The operational wrapper exited 1 at the validator. It required quarterly and
seasonal records even though the schedule selected only monthly work (INFRA-022).
It also found 33 crossed quantile pairs across 21 Naive Mean rows. Each affected
row lacked `q50`. The postprocessing monotonicity guard skips incomplete bands,
and a synthetic band with missing `q50` reproduced both crossing types. Stored
Naive Mean forecasts from September through November show the same defect.
Track this under [PP-020](mid_prio_gi_draft_pp_probabilistic_forecast_quality.md).

The local operational runner now passes the same reference date to scheduling and
execution. Each active mode records its expected model issue dates before writing
forecasts. The validator checks those exact dates, horizons and leads, requires a
usable row per model, and keeps historical skill checks across all horizons. The
runner refuses to save publishable forecasts carrying a different issue date
from the plan. An early Kyrgyz rerun showed that MC_ALD also returns placeholders
without issue dates or validity bounds. The date check and the API writer both
exclude those placeholders, and a focused rerun published the 20 valid MC_ALD rows.
This fixes the local operational false failures while the full orchestration
manifest design remains tracked under INFRA-028.

Naive Mean averages each quantile over its available members. In the affected
December rows, the middle bounds each included three more models than the outer
bounds. The guard now applies its running maximum across the available values and
preserves nulls. The development repair updated the 21 affected December bands.
API readback confirmed that the point forecasts, missing medians and other record
fields were preserved. The scoped validator found zero failures in the repaired
issue. Two point means previously inside the central quantile interval fell
outside it after reordering the bounds.

The final Kyrgyz `long-term-operational` run exited 0 after 28 minutes. All six
stages and the operational validator passed. API readback confirmed the 441
usable December 7 outputs and the validator found zero crossed quantile pairs.

## Related investigations

INFRA-022 and INFRA-028 still cover schedule-aware validation and manifest transport
across the remaining orchestration paths. The local operational manifest carries
the exact dates and output keys required by this run, including a late model's
effective date.

Latest recovery selects a due issue date before it computes. The investigation reproduced
`Selected model produced no usable forecast` with an unusable prediction on that selected
date. The off-window fixture was blocked before computation. Diagnosis of the server's
unusable `LR_Base` output and the separate 900-second `PostProcessingMaintenance` timeout
remain open.
