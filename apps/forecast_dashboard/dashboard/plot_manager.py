
# dashboard/plot_manager.py
"""
Centralises all plot pane creation, update, tab-rendering logic,
and rendering-related callback wiring.
"""

import panel as pn
import holoviews as hv
from calendar import month_abbr, month_name

from dashboard.logger import setup_logger
from skill_lead_aware_flag import skill_lead_aware_enabled
from src.month_lead import month_lead_for_mode, primary_month_lead

logger = setup_logger()


def _primary_month_lead() -> int:
    """Resolve the deployment's primary monthly lead for caption/visibility."""
    return primary_month_lead()


def _ordinal(n: int) -> str:
    """Return day number with English ordinal suffix (1st, 2nd, 3rd, 4th, ...)."""
    if 11 <= (n % 100) <= 13:
        return f"{n}th"
    return f"{n}{['th', 'st', 'nd', 'rd', 'th'][min(n % 10, 4)]}"


def _format_forecast_info(issue_date, horizon_label: str, lead: int | None = None) -> str:
    """Build the info text for a monthly forecast card.

    Args:
        issue_date: The forecast issue date (datetime-like with .month, .day, .year).
        horizon_label: "month_1" or "month_0" (kept verbatim in the rendered text).
        lead: The resolved operational lead. When provided (lead-aware path), the
            target month is issue_month + lead with year rollover. When None
            (legacy kill-switch), the target is derived from ``horizon_label``.
    """
    target_year = None
    if lead is not None:
        target_month_num = ((issue_date.month - 1 + lead) % 12) + 1
        # Roll the target year forward whenever the lead pushes the target
        # month past December (e.g. Dec-issued lead-1 -> January NEXT year).
        target_year = issue_date.year + ((issue_date.month - 1 + lead) // 12)
    elif horizon_label == "month_1":
        target_month_num = (issue_date.month % 12) + 1
    else:
        target_month_num = issue_date.month
    target = month_name[target_month_num]
    issue_month = month_name[issue_date.month]
    day = _ordinal(issue_date.day)
    # Only show the target year when it differs from the issue year — keeps
    # the common (same-year) case unchanged, and the flag-OFF path (lead is
    # None) never computes target_year at all, so it is byte-identical.
    if target_year is not None and target_year != issue_date.year:
        target = f"{target} {target_year}"
    return (
        f"Monthly runoff forecast for {target}  \n"
        f"Forecast issue date: {day} of {issue_month} {issue_date.year} ({horizon_label})"
    )


def _format_quarterly_forecast_info(
    _, site, issue_date, *, valid_from=None, valid_to=None, quarter_issue_date=None,
) -> str:
    """Build the info text for the quarterly forecast card.

    Args:
        _: Gettext translation callable.
        site: SapphireSite object with quarterly_valid_from / quarterly_valid_to.
            Only consulted when `valid_from`/`valid_to` are not given (see
            below) — kept for backward compatibility.
        issue_date: The forecast issue date (datetime-like). Only consulted
            when `valid_from`/`valid_to` are not given.
        valid_from: FD-029 P1 item 9 — the selected target quarter's start,
            taken from the selected forecast rows. When given (together
            with `valid_to`), the period is read from it instead of
            `site.quarterly_valid_from/to`, which can be stale (belong to a
            different quarter than the one actually shown).
        valid_to: The selected target quarter's end. See `valid_from`.
        quarter_issue_date: The schedule-computed issue date of the
            selected target quarter (FD-029 P1 item 4), read from the
            selected rows. When given (together with `valid_from`/
            `valid_to`), it is shown as the issue date instead of
            `issue_date`/lead arithmetic. Not given (None/NaT), with
            `valid_from`/`valid_to` given, means "degraded" (item 3): the
            period is known but the issue date is not.

    Returns:
        Translated info string describing the quarterly period and issue date.
    """
    if valid_from is not None and valid_to is not None:
        period = f"{valid_from.strftime('%b %Y')} – {valid_to.strftime('%b %Y')}"
        if quarter_issue_date is not None and quarter_issue_date == quarter_issue_date:
            issue_month = month_name[quarter_issue_date.month]
            day = _ordinal(quarter_issue_date.day)
            date_str = f"{day} of {issue_month} {quarter_issue_date.year}"
        else:
            date_str = _("issue date not available")
        return (
            _("Quarterly runoff forecast for") + f" {period}.  \n"
            + _("Forecast issue date:") + f" {date_str}."
        )

    vf = getattr(site, "quarterly_valid_from", None)
    vt = getattr(site, "quarterly_valid_to", None)
    if vf is not None and vt is not None:
        period = f"{vf.strftime('%b %Y')} – {vt.strftime('%b %Y')}"
    else:
        if issue_date is not None:
            start_month = (issue_date.month % 12) + 1
            start_year = issue_date.year + (1 if issue_date.month == 12 else 0)
            end_offset = (start_month - 1 + 2)
            end_month = (end_offset % 12) + 1
            end_year = start_year + (end_offset // 12)
            period = (
                f"{month_abbr[start_month]} {start_year}"
                f" – {month_abbr[end_month]} {end_year}"
            )
        else:
            period = _("unknown period")
    if issue_date is not None:
        issue_month = month_name[issue_date.month]
        day = _ordinal(issue_date.day)
        date_str = f"{day} of {issue_month} {issue_date.year}"
    else:
        date_str = _("unknown date")
    return (
        _("Quarterly runoff forecast for") + f" {period}.  \n"
        + _("Forecast issue date:") + f" {date_str}."
    )


_LONG_TERM_HORIZONS = ("month", "quarter", "season")


class PlotManager:
    """Owns every plot pane and knows how to (re-)render them."""

    # ------------------------------------------------------------------
    # Construction
    # ------------------------------------------------------------------
    def __init__(self, dm, wm, cfg, gettext):
        self._dm = dm
        self._wm = wm
        self._cfg = cfg
        self._ = gettext  # i18n helper

        # --- pane creation ---
        self._init_daily_panes()
        self._init_snow_panes()
        self._init_forecast_panes()
        self._init_skill_table()

    # ------------------------------------------------------------------
    # Callback wiring — call once after layout exists
    # ------------------------------------------------------------------
    def wire(self, dashboard_tabs) -> None:
        """Register all rendering-related callbacks."""
        self._wm.apply_changes_button.on_click(self.update_forecast_plots)

        # Attach the callback to the tabs and station
        dashboard_tabs.param.watch(
            lambda event: self.render_active_tab(dashboard_tabs, event),
            "active",
        )
        dashboard_tabs.param.watch(
            lambda event: self._cfg.viz.update_sidepane_card_visibility(
                dashboard_tabs, self._wm.horizon_card, self._wm.station_card,
                self._wm.forecast_card, self._wm.basin_card, self._wm.reload_card, event,
                horizon_selector=self._wm.horizon_selector,
            ),
            "active",
        )

    # ------------------------------------------------------------------
    # Forecast-tab card visibility (month horizon hides plots)
    # ------------------------------------------------------------------
    def set_forecast_cards_visibility(self, visible: bool, is_month: bool = False) -> None:
        """Show/hide forecast-tab cards.

        visible: True when short-horizon cards (linreg, hydrograph, skill_*) should
                 be shown — pentad/decade only.
        is_month: True only for the month horizon — drives the m0 summary table card.
        """
        for attr in ("linreg_card", "hydrograph_card",
                     "skill_metrics_card", "skill_table_card"):
            card = getattr(self, attr, None)
            if card is not None:
                card.visible = visible
        m0_card = getattr(self, "summary_table_m0_card", None)
        if m0_card is not None and not is_month:
            m0_card.visible = False
        q_card = getattr(self, "summary_table_q_card", None)
        if q_card is not None and not is_month:
            q_card.visible = False
        # Adjust summary table height for month vs pentad/decade
        st_card = getattr(self, "summary_table_card", None)
        if st_card is not None:
            if visible:
                st_card.sizing_mode = "stretch_both"
                st_card.height = None
            else:
                st_card.sizing_mode = "stretch_width"
                st_card.height = 600 if len(self._wm.forecast_summary_table.value) > 1 else 240
        # The forecast warning (missing models / outdated period) applies to all
        # horizons; it renders nothing when there are no warnings.
        self._wm.forecast_warning.visible = True

    # ------------------------------------------------------------------
    # Pane factories and initilisation helpers
    # ------------------------------------------------------------------
    @staticmethod
    def _empty_curve():
        return pn.pane.HoloViews(hv.Curve([]), sizing_mode="stretch_both")
    
    def _markdown(self, text):
        return pn.pane.Markdown(self._(text))
    
    _NO_PRECIP = "No precipitation data from SAPPHIRE Data Gateway available."
    _NO_TEMP = "No temperature data from SAPPHIRE Data Gateway available."
    _NO_SNOW = "No snow data from SAPPHIRE Data Gateway available."

    def _init_daily_panes(self):
        self.daily_hydrograph = self._empty_curve()
        if self._dm.rain is None:
            self.daily_rainfall = self._markdown(self._NO_PRECIP)
            self.daily_temperature = self._markdown(self._NO_TEMP)
        else:
            self.daily_rainfall = self._empty_curve()
            self.daily_temperature = self._empty_curve()

    def _init_snow_panes(self):
        if self._dm.snow_data is None:
            self.snow_plots = self._markdown(self._NO_SNOW)
        else:
            self.snow_plots = {k: self._empty_curve() for k in ("SWE", "HS", "RoF")}

    def _init_forecast_panes(self):
        # Linear regression
        self.forecast_data_and_plot = pn.Column(sizing_mode="stretch_both")

        # Hydrograph
        self.pentad_forecast = self._empty_curve()

        # Forecast skill metrics
        self.effectiveness = self._empty_curve()
        self.accuracy = self._empty_curve()
        self.forecast_skill = pn.Column(self.effectiveness, self.accuracy)

    def _init_skill_table(self):
        horizon = self._wm.horizon_selector.value
        if horizon in _LONG_TERM_HORIZONS:
            self.skill_table = pn.Column()
            self.skill_download_filename = None
            self.skill_download_button = None
            return
        self.skill_table = pn.panel(
            self._cfg.viz.create_skill_table(
                self._, horizon, self._dm.get_forecast_stats_all(horizon)
            ),
            sizing_mode="stretch_width",
        )
        (
            self.skill_download_filename,
            self.skill_download_button,
        ) = self.skill_table.download_menu(
            text_kwargs={
                "name": self._("Enter filename:"),
                "value": "forecast_skill_metrics.csv",
            },
            button_kwargs={
                "name": self._("Download currently visible table"),
            },
        )

    # ------------------------------------------------------------------
    # Shared helpers
    # ------------------------------------------------------------------
    def _common_plot_kwargs(self) -> dict:
        """Keyword bundle consumed by most visualisation helpers."""
        wm = self._wm
        return dict(
            forecasts_all=self._dm.forecasts_all,
            station=wm.station_selector.value,
            title_date=wm.date_picker.value,
            model_selection=wm.model_checkbox.value,
            range_type=wm.range_selector.value,
            range_slider=wm.range_slider.value,
            range_visibility=wm.range_radiobutton.value,
        )

    def _build_forecast_hydrograph(self):
        """Build the forecast hydrograph based on current widget state."""
        kw = self._common_plot_kwargs()
        if self._wm.aggregate_radiobutton.value == self._("Yes"):
            return self._cfg.viz.plot_pentad_forecast_hydrograph_data(
                self._,
                horizon=self._wm.horizon_selector.value,
                hydrograph_pentad_all=self._dm.hydrograph_pentad_all,
                **kw,
            )
        return self._cfg.viz.plot_pentad_forecast_hydrograph_data_v2(
            self._,
            horizon=self._wm.horizon_selector.value,
            hydrograph_day_all=self._dm.hydrograph_day_all,
            linreg_predictor=self._dm.linreg_predictor,
            rram_forecast=self._dm.rram_forecast,
            ml_forecast=self._dm.ml_forecast,
            **kw,
        )

    # ------------------------------------------------------------------
    # Forecast tabulator
    # ------------------------------------------------------------------
    def update_forecast_tabulator(self):
        # Initial tabulator fill
        self._cfg.viz.create_forecast_summary_tabulator(
            self._,
            self._wm,
            self._dm.forecasts_all,
            self._wm.station_selector,
            self._wm.date_picker,
            self._wm.model_checkbox,
            self._wm.range_selector,
            self._wm.range_slider,
            self._wm.forecast_tabulator,
        )
        # Update m1 info text for monthly horizon only
        if self._wm.horizon_selector.value == "month":
            df = self._dm.forecasts_all
            if df is not None and not df.empty:
                issue_date = df['date'].max()
                lead = _primary_month_lead() if skill_lead_aware_enabled() else None
                self._wm.forecast_info_m1.object = _format_forecast_info(
                    issue_date, "month_1", lead=lead)
            else:
                self._wm.forecast_info_m1.object = ""
        else:
            self._wm.forecast_info_m1.object = ""

    def update_forecast_tabulator_m0(self):
        """Update the month_0 summary table."""
        m0 = self._dm.long_forecasts_m0
        if m0 is None or m0.empty:
            self.summary_table_m0_card.visible = False
            return
        forecasts_all = self._dm.forecasts_all
        if forecasts_all is None or forecasts_all.empty:
            self.summary_table_m0_card.visible = False
            return
        _issue_month = forecasts_all['date'].max().month
        m0_issue_month = m0['date'].max().month
        if skill_lead_aware_enabled():
            summary_target_month = ((_issue_month - 1 + _primary_month_lead()) % 12) + 1
            # The m0 card is not guaranteed to be the lead-0 product — resolve
            # its lead from config the same way src/db.py does
            # (_safe_lead("month_0", 0)), so the visibility gate compares like
            # with like (m0's own TARGET month, not its issue month).
            m0_lead = month_lead_for_mode("month_0", 0)
            m0_target_month = ((m0_issue_month - 1 + m0_lead) % 12) + 1
        else:
            summary_target_month = (_issue_month % 12) + 1
            m0_lead = None
            m0_target_month = m0_issue_month
        if summary_target_month != m0_target_month:
            self.summary_table_m0_card.visible = False
            return
        self.summary_table_m0_card.visible = True
        # Use m0's own max date instead of the shared date_picker
        m0_max_date = m0['date'].max()
        if hasattr(m0_max_date, 'date'):
            m0_max_date = m0_max_date.date()
        self._cfg.viz.create_forecast_summary_tabulator(
            self._,
            self._wm,
            m0,
            self._wm.station_selector,
            m0_max_date,
            self._wm.model_checkbox,
            self._wm.range_selector,
            self._wm.range_slider,
            self._wm.forecast_tabulator_m0,
        )
        # Update m0 info text with the same resolved lead used for the
        # visibility gate above (config-resolved under the flag; None
        # under the kill-switch — legacy issue-month fallback).
        self._wm.forecast_info_m0.object = _format_forecast_info(
            m0_max_date, "month_0", lead=m0_lead)

    def update_quarterly_summary_tabulator(self):
        """Update the quarterly summary table card.

        Visible only when:
        1. horizon == "month"
        2. Selected station is a reservoir (contains 'вдхр' in punkt_name_ru)
        3. quarterly DataFrame has at least one row for the selected station

        Side-effect: sets ``wm._quarterly_source_df`` to the ``selected``
        source DataFrame (with model_short, valid_from, valid_to) when the
        card is shown, or ``None`` when it is hidden.  Bulletin-add paths
        read this to resolve identity for the quarterly snapshot.
        """
        # Reset source df so a hidden card leaves no stale identity behind.
        self._wm._quarterly_source_df = None

        card = getattr(self, "summary_table_q_card", None)
        if card is None:
            return

        # Condition 1: must be month horizon
        if self._wm.horizon_selector.value != "month":
            card.visible = False
            return

        # Condition 2: must be a reservoir station
        station_value = self._wm.station_selector.value
        site = None
        for s in self._dm.sites_list:
            if hasattr(s, "code") and station_value.startswith(s.code):
                site = s
                break
        punkt_name_ru = getattr(site, "punkt_name_ru", None) if site else None
        if "вдхр" not in (punkt_name_ru or ""):
            card.visible = False
            return

        # Condition 3: quarterly DataFrame must have at least one row for station
        quarterly_df = self._dm.long_forecasts_quarter
        if quarterly_df is None or quarterly_df.empty:
            card.visible = False
            return

        station_label = station_value
        if "station_labels" in quarterly_df.columns:
            filtered = quarterly_df[quarterly_df["station_labels"] == station_label]
        else:
            card.visible = False
            return
        if filtered.empty:
            card.visible = False
            return

        # FD-029 P1 item 6: select ALL models' rows for the station's
        # latest eligible target quarter (max valid_from) — not the latest
        # issue date. get_long_forecasts_quarter already dropped ineligible
        # rows, so the remaining rows' max valid_from IS the latest eligible
        # target quarter. Under mixed native/rewrite/derived dating, "latest
        # date" alone can pick a different quarter per model and hide some
        # of them from the card (Problem 3).
        #
        # V1/Y2: compute that selection only over rows the RENDERER would
        # actually display. Names the three renderer filters it mirrors
        # (create_forecast_summary_table, src/vizualization.py):
        #   - model_short in model_checkbox.options (via
        #     `model_selection.options.values()`);
        #   - a non-null forecasted_discharge (the renderer's own
        #     null-discharge drop);
        #   - a non-null date (Y2: the renderer's `date <= date_picker +
        #     1 day` comparison is always False against a NaT `date`, so
        #     it drops those rows too — a single in-options row with a
        #     NaT `date` would otherwise pass this selection but render
        #     an empty table).
        # Selecting over every row, including ones the renderer would
        # drop anyway, can pick a quarter whose displayable rows are ALL
        # filtered out downstream — an empty table with a caption for
        # that quarter, where trunk fell back to older displayable rows.
        displayable_models = set(self._wm.model_checkbox.options.values())
        if "model_short" in filtered.columns and "forecasted_discharge" in filtered.columns:
            displayable = filtered[
                filtered["model_short"].isin(displayable_models)
                & filtered["forecasted_discharge"].notna()
            ]
            if "date" in filtered.columns:
                displayable = displayable[displayable["date"].notna()]
        else:
            displayable = filtered.iloc[0:0]
        if displayable.empty:
            card.visible = False
            return

        if "valid_from" in displayable.columns and displayable["valid_from"].notna().any():
            selected = filtered[filtered["valid_from"] == displayable["valid_from"].max()].copy()
        else:
            selected = displayable.copy()
        if selected.empty:
            card.visible = False
            return

        # All conditions met: populate the table and show the card. Pass
        # max(date) OF THE SELECTED ROWS as date_picker, and skip the
        # renderer's own max-date reduction (filter_by_date=False) so every
        # selected model's row survives regardless of its own issue date.
        selected_date = selected["date"].max() if "date" in selected.columns else None
        date_for_picker = selected_date
        if date_for_picker is not None and hasattr(date_for_picker, "date"):
            date_for_picker = date_for_picker.date()

        self._cfg.viz.create_forecast_summary_tabulator(
            self._,
            self._wm,
            selected,
            self._wm.station_selector,
            date_for_picker if date_for_picker is not None else self._wm.date_picker.value,
            self._wm.model_checkbox,
            self._wm.range_selector,
            self._wm.range_slider,
            self._wm.forecast_tabulator_q,
            filter_by_date=False,
        )

        # Assign source df only after renderer succeeds and produces a nonempty
        # table.  A renderer failure (exception propagating up) or an empty
        # result leaves _quarterly_source_df=None so _capture_quarterly_snapshot
        # finds no data and returns None — no stale snapshot can be saved.
        rendered_df = getattr(self._wm.forecast_tabulator_q, 'value', None)
        if rendered_df is None or rendered_df.empty:
            card.visible = False
            return

        # Store the source DataFrame so bulletin-add paths can resolve
        # model identity (model_short, valid_from, valid_to) independently
        # of the rendered/editable tabulator columns.
        self._wm._quarterly_source_df = selected

        # FD-029 P1 item 9: the caption is built from the SELECTED rows'
        # valid_from/valid_to/quarter_issue_date — never from (possibly
        # stale) site attributes, never from lead arithmetic.
        selected_valid_from = (
            selected["valid_from"].iloc[0] if "valid_from" in selected.columns else None
        )
        selected_valid_to = (
            selected["valid_to"].iloc[0] if "valid_to" in selected.columns else None
        )
        selected_issue_date = (
            selected["quarter_issue_date"].iloc[0]
            if "quarter_issue_date" in selected.columns else None
        )
        self._wm.forecast_info_q.object = _format_quarterly_forecast_info(
            self._, site, date_for_picker,
            valid_from=selected_valid_from,
            valid_to=selected_valid_to,
            quarter_issue_date=selected_issue_date,
        )
        card.visible = True

    # ------------------------------------------------------------------
    # Forecast-tab plots (2nd, 3rd, 4th panels)
    # ------------------------------------------------------------------
    def update_forecast_plots(self, event=None):
        """Refresh the forecast hydrograph and skill plots."""
        horizon = self._wm.horizon_selector.value
        if horizon in _LONG_TERM_HORIZONS:
            # Long-term Apply: refresh tables only — chart code below is for
            # pentad/decade and must not run for month/quarter/season horizons.
            self.update_forecast_tabulator()
            if horizon == "month":
                self.update_forecast_tabulator_m0()
                self.update_quarterly_summary_tabulator()
            return

        # Updates 2nd, 3rd and 4th plots on Forecast tab
        self.pentad_forecast.object = self._build_forecast_hydrograph()

        eff, acc = self._cfg.viz.plot_forecast_skill(
            self._,
            self._wm,
            self._dm.hydrograph_pentad_all,
            self._dm.forecasts_all,
            station_widget=self._wm.station_selector.value,
            date_picker=self._wm.date_picker.value,
            model_checkbox=self._wm.model_checkbox.value,
            range_selection_widget=self._wm.range_selector.value,
            manual_range_widget=self._wm.range_slider.value,
            show_range_button=self._wm.range_radiobutton.value,
        )
        self.effectiveness.object = eff.object
        self.accuracy.object = acc.object

        self.update_forecast_tabulator()

    def update_skill_table(self, event=None):
        """Refresh the all-stations skill metrics table (horizon-scoped).

        Replaces the Tabulator + download menu widgets inside the skill
        table card because column structure differs between pentad and
        decade horizons and the download menu is tied to a specific
        Tabulator instance.
        """
        horizon = self._wm.horizon_selector.value
        if horizon in _LONG_TERM_HORIZONS:
            card = getattr(self, "skill_table_card", None)
            if card is not None:
                card.visible = False
            return
        card = getattr(self, "skill_table_card", None)
        if card is not None:
            card.visible = True
        new_table = self._cfg.viz.create_skill_table(
            self._, horizon, self._dm.get_forecast_stats_all(horizon)
        )
        new_filename, new_button = new_table.download_menu(
            text_kwargs={"name": self._("Enter filename:"),
                         "value": "forecast_skill_metrics.csv"},
            button_kwargs={"name": self._("Download currently visible table")},
        )

        self.skill_table = new_table
        self.skill_download_filename = new_filename
        self.skill_download_button = new_button

        # Swap the widgets inside the Card's Column (if the card has been built)
        card = getattr(self, "skill_table_card", None)
        if card is not None:
            card[0][:] = [new_table, new_filename, new_button]

    # ------------------------------------------------------------------
    # Full visualisation refresh (used after data reload)
    # ------------------------------------------------------------------
    def refresh_all_visualizations(self):
        """Re-render every forecast-related visualisation."""
        self.update_forecast_plots()
        self.update_skill_table()

    # ------------------------------------------------------------------
    # Tab-activation renderer (lazy rendering per station)
    # ------------------------------------------------------------------
    def render_active_tab(self, dashboard_tabs, event=None):
        """Render plots only when a tab is first activated for a station.

        The Predictors tab shows daily-resolution data (hydrograph / rain /
        temp / snow) that is fetched the same way for every horizon, so it
        re-renders on station change regardless of horizon. The Forecast
        tab's short-horizon code path doesn't apply under month/quarter/
        season — long horizons drive their own summary table updates from
        widget_manager._on_change instead.
        """
        active = dashboard_tabs[dashboard_tabs.active].name if dashboard_tabs.active >= 0 else None
        wm, dm, viz = self._wm, self._dm, self._cfg.viz
        is_long = wm.horizon_selector.value in ("month", "quarter", "season")

        # with pn.io.hold(pn.state.curdoc):
        if active == "Predictors" and dm.should_render_predictors(wm.station_selector.value):
            self._render_predictors_tab(viz, dm, wm)
        elif (
            active == "Forecast"
            and not is_long
            and dm.should_render_forecast(wm.station_selector.value)
        ):
            self._render_forecast_tab(viz, dm, wm)

    def _render_predictors_tab(self, viz, dm, wm):
        self.daily_hydrograph.object = viz.plot_daily_hydrograph_data(
            self._, dm, wm, dm.hydrograph_day_all, dm.linreg_predictor,
            wm.station_selector.value, wm.date_picker.value,
        )
        if self._cfg.display_weather_data:
            self.daily_rainfall.object = viz.plot_daily_rainfall_data(
                self._, wm, dm.rain, wm.station_selector.value,
                wm.date_picker.value, dm.linreg_predictor,
            )
            self.daily_temperature.object = viz.plot_daily_temperature_data(
                self._, wm, dm.temp, wm.station_selector.value,
                wm.date_picker.value, dm.linreg_predictor,
            )
        if self._cfg.display_snow_data:
            for var in dm.snow_data.keys():
                if dm.snow_data[var] is not None:
                    self.snow_plots[var].object = viz.plot_daily_snow_data(
                        self._, wm, dm.snow_data, var, wm.station_selector.value,
                        wm.date_picker.value, dm.linreg_predictor,
                        snow_display_start_month=self._cfg.snow_display_start_month,
                        snow_display_start_day=self._cfg.snow_display_start_day,
                        snow_ref_date=dm.snow_ref_date,
                    )
                else:
                    self.snow_plots[var].object = pn.pane.Markdown(
                        self._(
                            "No snow data from SAPPHIRE Data Gateway available."
                        )
                    )


    def _render_forecast_tab(self, viz, dm, wm):
        plot = viz.select_and_plot_data(
            self._, dm, wm, dm.linreg_predictor, wm.station_selector.value,
            wm.pentad_selector.value, wm.decad_selector.value,
            self._cfg.save_directory,
        )
        if plot is None:
            self.forecast_data_and_plot[:] = []
            return
        self.forecast_data_and_plot[:] = plot.objects
        self.update_forecast_plots()
