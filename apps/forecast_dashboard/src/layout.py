# functions to create the layout of the dashboard
import datetime as dt
import os
from html import escape

import panel as pn

from .vizualization import update_sidepane_card_visibility

SNOWMAPPER_URL = "https://snowmapper.ch/ca-forecast/"

# region Widget update functions

# def update_station_widget(event, station):
#     station.name = _("Select discharge station:")
#     print("update_station_widget: new name: ", station.name)

# endregion


# May be deprecated, could not get it to work
# class DashboardTitle(param.Parameterized):
#     value = param.String(default="SAPPHIRE Central Asia - Pentadal forecast dashboard")


# Define components of the layout
# def define_sidebar(_, station_card, forecast_card, basin_card, message_pane,
#                    reload_card):
#     return pn.Column(
#         pn.Row(station_card),
#         #pn.Row(pentad_card),
#         #pn.Row(pn.Card(pentad_selector, title=_('Pentad:'))),
#         #pn.Row(pn.Card(date_picker, date_picker_with_pentad_text,
#                        #title=_('Date:'),
#                        #width_policy='fit', width=station.width,
#                        #collapsed=False)),
#         pn.Row(forecast_card),
#         pn.Row(basin_card),
#         pn.Row(message_pane),
#         pn.Row(reload_card),
#         #pn.Row(range_selection),
#         #pn.Row(manual_range),
#         #pn.Row(print_button),
#         #pn.Row(pn.Card(warning_text_pane, title=_('Notifications'),
#         #            width_policy='fit', width=station.width)),
#     )


def define_sidebar_2(_, wm):
    return pn.Column(
        pn.Row(wm.horizon_card),
        pn.Row(wm.station_card),
        pn.Row(wm.forecast_card),
        pn.Row(wm.basin_card),
        pn.Row(wm.message_pane),
        pn.Row(wm.reload_card),
    )


def get_logos(in_docker_flag):
    # overwrite in_docker_flag
    in_docker_flag = "False"
    if in_docker_flag == "True":
        return pn.Row(
            pn.pane.Image(
                os.path.join("apps", "forecast_dashboard", "www", "sapphire_project_logo.jpg"),
                width=70,
            ),
            pn.pane.Image(
                os.path.join("apps", "forecast_dashboard", "www", "zrb.jpg"),
                width=150,
            ),
            pn.pane.Image(
                os.path.join("apps", "forecast_dashboard", "www", "hydrosolutionsLogo.jpg"),
                width=100,
            ),
            pn.pane.Image(os.path.join("apps", "forecast_dashboard", "www", "sdc.jpeg"), width=150),
        )
    else:
        return pn.Row(
            pn.pane.Image(os.path.join("www", "sapphire_project_logo.jpg"), width=70),
            pn.pane.Image(os.path.join("www", "zrb.jpg"), width=260),
            pn.pane.Image(os.path.join("www", "hydrosolutionsLogo.jpg"), width=100),
            pn.pane.Image(os.path.join("www", "sdc.jpeg"), width=150),
        )


def define_disclaimer(_, in_docker_flag):
    logos = get_logos(in_docker_flag)
    return pn.Column(
        pn.pane.HTML(_("disclaimer_who")),
        pn.pane.HTML("<p> </p>"),
        logos,
        pn.pane.HTML("<p> </p>"),
        pn.pane.Markdown(_("disclaimer_waranty")),
        pn.pane.Markdown(_("Last updated on ") + dt.datetime.now().strftime("%b %d, %Y") + "."),
    )


def _create_snow_card(_, snow_plot_panes):
    """Create a card with all available snow plots in a specific order."""
    preferred_order = ["SWE", "HS", "RoF"]

    valid_plots = [
        snow_plot_panes[var]
        for var in preferred_order
        if var in snow_plot_panes and snow_plot_panes[var].object is not None
    ]

    if not valid_plots:
        return pn.Card(
            pn.pane.Markdown(_("No snow data available")),
            title=_("Snow Data (SnowMapper)"),
            collapsed=False,
        )

    # Calculate height: e.g., 400px per plot + some padding
    card_height = len(valid_plots) * 400 + 100

    return pn.Card(
        *valid_plots,
        title=_("Snow Data"),
        collapsed=False,
        collapsible=True,
        sizing_mode="stretch_both",
        min_height=card_height,
    )


def _create_snowmapper_pane(_):
    open_label = escape(_("Open SnowMapper in a new tab"))
    return pn.pane.HTML(
        f'<p><a href="{SNOWMAPPER_URL}" target="_blank" rel="noopener noreferrer">'
        f'{open_label}</a></p>'
        f'<iframe title="SnowMapper Central Asia" src="{SNOWMAPPER_URL}" '
        'referrerpolicy="no-referrer" '
        'sandbox="allow-scripts allow-same-origin allow-downloads allow-popups '
        'allow-popups-to-escape-sandbox" '
        'style="display: block; width: 100%; height: max(600px, 75vh); border: 0;">'
        '</iframe>',
        sizing_mode="stretch_width",
    )


def define_tabs(
    _,
    predictors_warning,
    forecast_warning,
    daily_hydrograph_plot,
    rainfall_plot,
    temperature_plot,
    daily_snow_plot,
    # daily_rel_norm_runoff, daily_rel_to_norm_rainfall,
    forecast_data_and_plot,
    forecast_summary_table,
    pentad_forecast_plot,
    effectiveness_plot,
    bulletin_table,
    write_bulletin_button,
    bulletin_download_panel,
    disclaimer,
    station_card,
    forecast_card,
    add_to_bulletin_button,
    basin_card,
    pentad_card,
    reload_card,
    add_to_bulletin_popup,
    show_daily_data_widget,
    skill_table,
    skill_metrics_download_filename,
    skill_metrics_download_button,
):
    # Organize the panes in tabs
    no_date_overlap_flag = True
    if no_date_overlap_flag == False:
        tabs = pn.Tabs(
            # Predictors tab
            (
                _("Predictors"),
                pn.Column(
                    pn.Row(pn.Card(daily_hydrograph_plot, title=_("Hydrograph"))),
                    pn.Row(pn.Card(rainfall_plot, title=_("Precipitation"))),
                    pn.Row(pn.Card(temperature_plot, title=_("Temperature"))),
                    pn.Row(_create_snow_card(_, daily_snow_plot)),
                    name="Predictors",
                ),
            ),
            (
                _("Forecast"),
                pn.Column(
                    #     pn.Row(
                    #        pn.Card(data_table, title=_('Data table'), collapsed=True),
                    #        pn.Card(linear_regression, title=_("Linear regression"), collapsed=True)
                    #        ),
                    #     pn.Row(
                    #         pn.Card(norm_table, title=_('Norm statistics'), sizing_mode='stretch_width'),),
                    #     pn.Row(
                    #         pn.Card(forecast_table, title=_('Forecast table'), sizing_mode='stretch_width')),
                    pn.Card(
                        pentad_forecast_plot,
                        title=_("Hydrograph"),
                    ),
                    pn.Card(
                        forecast_summary_table,
                        title=_("Summary table"),
                    ),
                    pn.Card(daily_hydrograph_plot, title=_("Analysis of the forecast")),
                    #     pn.Row(
                    #         pn.Card(pentad_effectiveness, title=_("Effectiveness of the methods"))),
                    #     pn.Row(
                    #         pn.Card(pentad_skill, title=_("Forecast accuracy")))
                    name="Forecast",
                ),
            ),
            (_("Disclaimer"), disclaimer),
            dynamic=True,
            sizing_mode="stretch_both",
        )
    else:  # If no_date_overlap_flag == True
        tabs = pn.Tabs(
            # Predictors tab
            (
                _("Predictors"),
                pn.Column(
                    predictors_warning,
                    pn.Row(
                        pn.Card(daily_hydrograph_plot, title=_("Hydrograph")),
                        # pn.Card(daily_rel_norm_runoff, title=_("Relative to norm runoff")),
                        sizing_mode="stretch_width",
                        min_height=400,
                    ),
                    pn.Row(
                        pn.Card(rainfall_plot, title=_("Precipitation")),
                        # pn.Card(daily_rel_to_norm_rainfall, title=_("Relative to norm rainfall")),
                        sizing_mode="stretch_width",
                        min_height=400 if not daily_hydrograph_plot.object.data.empty else 0,
                    ),
                    pn.Row(
                        pn.Card(temperature_plot, title=_("Temperature")),
                        sizing_mode="stretch_width",
                        min_height=400 if not daily_hydrograph_plot.object.data.empty else 0,
                    ),
                    pn.Row(
                        _create_snow_card(_, daily_snow_plot),
                        sizing_mode="stretch_both",
                    ),
                    name="Predictors",
                ),
            ),
            (
                _("Forecast"),
                pn.Column(
                    forecast_warning,
                    pn.Card(
                        pn.Row(forecast_data_and_plot),
                        title=_("Linear regression"),
                        sizing_mode="stretch_width",
                        collapsible=True,
                        collapsed=False,
                        min_height=560,
                        max_height=560,
                    ),
                    pn.Card(
                        pn.Row(add_to_bulletin_button, add_to_bulletin_popup),
                        forecast_summary_table,
                        title=_("Summary table"),
                        sizing_mode="stretch_both",
                        min_height=500 if len(forecast_summary_table.value) > 1 else 240,
                    ),
                    pn.Card(
                        pn.Column(
                            pn.Row(
                                pn.pane.Markdown(
                                    _("Show forecasts aggregated to pentadal values:")
                                ),
                                show_daily_data_widget,
                            ),
                            pentad_forecast_plot,
                        ),
                        title=_("Hydrograph"),
                        height=600,
                        # height=None,
                        collapsible=True,
                        collapsed=False,
                    ),
                    # pn.Card(
                    #    skill_table,
                    #    title = 'test card',
                    #    height=600,
                    # ),
                    pn.Card(
                        pn.Row(
                            effectiveness_plot,
                        ),
                        title=_("Forecast skill metrics"),
                        height=800,
                        collapsible=True,
                    ),
                    pn.Card(
                        pn.Column(
                            skill_table,
                            skill_metrics_download_filename,
                            skill_metrics_download_button,
                        ),
                        title=_("Table of forecast skill metrics"),
                        height=600,
                        collapsible=True,
                        # sizing_mode='stretch_width',
                    ),
                    name="Forecast",
                ),
            ),  # end of Forecast tab
            (
                _("Bulletin"),
                pn.Column(
                    pn.Card(
                        pn.Column(
                            bulletin_table,
                            write_bulletin_button,
                        ),
                        title=_("Forecast bulletin"),
                        sizing_mode="stretch_width",
                    ),
                    pn.Card(
                        pn.Row(
                            bulletin_download_panel,
                        ),
                        title=_("Download bulletin"),
                        sizing_mode="stretch_width",
                        collapsed=True,
                    ),
                    name="Bulletin",
                ),
            ),
            (_("Disclaimer"), disclaimer),
            dynamic=True,
            sizing_mode="stretch_both",
        )
    tabs.param.watch(
        lambda event: update_sidepane_card_visibility(
            tabs, station_card, forecast_card, basin_card, pentad_card, reload_card, event
        ),
        "active",
    )
    return tabs


def define_tabs_2(_, wm, pm, cfg, disclaimer):
    pm.linreg_card = pn.Card(
        pn.Row(pm.forecast_data_and_plot),
        title=_("Linear regression"),
        sizing_mode="stretch_width",
        collapsible=True,
        collapsed=False,
        min_height=560,
        max_height=560,
    )
    pm.hydrograph_card = pn.Card(
        pn.Column(
            pn.Row(
                pn.pane.Markdown(_("Show forecasts aggregated to pentadal values:")),
                wm.aggregate_radiobutton,
            ),
            pm.pentad_forecast,
        ),
        title=_("Hydrograph"),
        height=600,
        # height=None,
        collapsible=True,
        collapsed=False,
    )
    pm.skill_metrics_card = pn.Card(
        pn.Row(
            pm.forecast_skill,
        ),
        title=_("Forecast skill metrics"),
        height=800,
        collapsible=True,
    )
    pm.skill_table_card = pn.Card(
        pn.Column(
            pm.skill_table,
            pm.skill_download_filename,
            pm.skill_download_button,
        ),
        title=_("Table of forecast skill metrics"),
        height=600,
        collapsible=True,
        # sizing_mode='stretch_width',
    )
    pm.summary_table_card = pn.Card(
        pn.Row(wm.add_to_bulletin_button, wm.forecast_info_m1, wm.add_to_bulletin_popup),
        wm.forecast_summary_table,
        title=_("Summary table"),
        sizing_mode="stretch_both",
        min_height=500 if len(wm.forecast_summary_table.value) > 1 else 240,
    )
    pm.summary_table_m0_card = pn.Card(
        pn.Row(wm.add_to_bulletin_m0_button, wm.forecast_info_m0, wm.add_to_bulletin_m0_popup),
        wm.forecast_summary_table_m0,
        title=_("Current month forecast"),
        sizing_mode="stretch_both",
        min_height=240,
        visible=False,
    )
    pm.summary_table_q_card = pn.Card(
        pn.Row(wm.forecast_info_q),
        wm.forecast_summary_table_q,
        title=_("Quarterly forecast"),
        sizing_mode="stretch_both",
        min_height=240,
        visible=False,
    )
    tabs = pn.Tabs(
        ("SnowMapper", _create_snowmapper_pane(_)),
        (
            _("Predictors"),
            pn.Column(
                wm.predictors_warning,
                pn.Row(
                    pn.Card(pm.daily_hydrograph, title=_("Hydrograph")),
                    sizing_mode="stretch_width",
                    min_height=400 if pm.daily_hydrograph.object is not None else 0,
                    height=450 if not (cfg.display_weather_data or cfg.display_snow_data) else None,
                ),
                pn.Row(
                    pn.Card(pm.daily_rainfall, title=_("Precipitation")),
                    sizing_mode="stretch_width",
                    min_height=400 if pm.daily_rainfall.object is not None else 0,
                    visible=cfg.display_weather_data,
                ),
                pn.Row(
                    pn.Card(pm.daily_temperature, title=_("Temperature")),
                    sizing_mode="stretch_width",
                    min_height=400 if pm.daily_temperature.object is not None else 0,
                    visible=cfg.display_weather_data,
                ),
                pn.Row(
                    _create_snow_card(_, pm.snow_plots),
                    sizing_mode="stretch_both",
                    visible=cfg.display_snow_data,
                ),
                name="Predictors",
            ),
        ),
        (
            _("Forecast"),
            pn.Column(
                wm.forecast_warning,
                pm.linreg_card,
                pm.summary_table_card,
                pm.summary_table_m0_card,
                pm.summary_table_q_card,
                pm.hydrograph_card,
                pm.skill_metrics_card,
                pm.skill_table_card,
                name="Forecast",
            ),
        ),  # end of Forecast tab
        (
            _("Bulletin"),
            pn.Column(
                pn.Card(
                    pn.Column(
                        wm.bulletin_table,
                        wm.write_bulletin_button,
                        wm.write_bulletin_popup,
                    ),
                    title=_("Forecast bulletin"),
                    sizing_mode="stretch_width",
                ),
                pn.Card(
                    pn.Row(
                        wm.bulletin_download_panel,
                    ),
                    title=_("Download bulletin"),
                    sizing_mode="stretch_width",
                    collapsed=True,
                ),
                pn.Card(
                    pn.Column(
                        wm.publish_horizon_multiselect,
                        wm.publish_station_multiselect,
                        wm.generate_links_button,
                        wm.publish_results_pane,
                    ),
                    title=_("Publish bulletin"),
                    sizing_mode="stretch_width",
                    collapsed=True,
                ),
                name="Bulletin",
            ),
        ),
        (_("Disclaimer"), disclaimer),
        active=1,  # Start on Predictors. SnowMapper loads on selection.
        dynamic=True,
        sizing_mode="stretch_both",
    )
    return tabs
