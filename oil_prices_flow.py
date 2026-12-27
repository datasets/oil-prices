import csv
import datetime
from decimal import Decimal

from dataflows import (
    Flow,
    PackageWrapper,
    validate,
)
from dataflows import add_metadata, dump_to_path, load, set_type, printer
import tabulator.config

# tabulator's default User-Agent is an old Chrome string, which EIA now answers with 403; use the house one.
tabulator.config.HTTP_HEADERS = {"User-Agent": "datahub-commons-refresh/1.0 (+https://github.com/datasets; hello@datahub.io)"}


_RESOURCE_META = [
    ("brent-daily",   "data/brent-daily.csv",   "Europe Brent crude oil spot price, daily observations, in USD per barrel (FOB). Data start: May 1987."),
    ("brent-week",    "data/brent-weekly.csv",   "Europe Brent crude oil spot price, weekly averages, in USD per barrel (FOB). The Date is the Friday ending each week. Data start: May 1987."),
    ("brent-month",   "data/brent-monthly.csv",  "Europe Brent crude oil spot price, monthly averages, in USD per barrel (FOB). The Date is reported as the 15th of each month. Data start: May 1987."),
    ("brent-year",    "data/brent-year.csv",     "Europe Brent crude oil spot price, annual averages, in USD per barrel (FOB). The Date is reported as June 30 of each year. Data start: 1987."),
    ("wti-daily",     "data/wti-daily.csv",      "WTI (West Texas Intermediate) crude oil spot price at Cushing, OK, daily observations, in USD per barrel (FOB). Data start: January 1986."),
    ("wti-week",      "data/wti-weekly.csv",     "WTI (West Texas Intermediate) crude oil spot price at Cushing, OK, weekly averages, in USD per barrel (FOB). The Date is the Friday ending each week. Data start: January 1986."),
    ("wti-month",     "data/wti-monthly.csv",    "WTI (West Texas Intermediate) crude oil spot price at Cushing, OK, monthly averages, in USD per barrel (FOB). The Date is reported as the 15th of each month. Data start: January 1986."),
    ("wti-year",      "data/wti-year.csv",       "WTI (West Texas Intermediate) crude oil spot price at Cushing, OK, annual averages, in USD per barrel (FOB). The Date is reported as June 30 of each year. Data start: 1986."),
]


def rename_resources(package: PackageWrapper):
    for i, (name, path, description) in enumerate(_RESOURCE_META):
        package.pkg.descriptor["resources"][i]["name"] = name
        package.pkg.descriptor["resources"][i]["path"] = path
        package.pkg.descriptor["resources"][i]["description"] = description

    yield package.pkg
    res_iter = iter(package)
    for res in res_iter:
        yield res.it
    yield from package


def filter_out_empty_rows(rows):
    for row in rows:
        if row["Date"]:
            yield row


def restore_missing_rows(rows):
    """Put back days and weeks that EIA's downloads have lacked since 17 September 2026.

    That day's download was short of 1,657 older daily and weekly prices (1986 to 2015), though EIA's own
    monthly averages still include them. The archive file holds them as EIA published them up to
    11 September 2026. A row is added only while the download lacks its date, so EIA's figures always win.
    """
    with open("archive/rows-missing-since-2026-09-17.csv", newline="") as f:
        saved = [r for r in csv.DictReader(f) if r["resource"] == rows.res.name]
    if not saved:
        yield from rows
        return
    merged = {datetime.date.fromisoformat(r["Date"]): {"Date": datetime.date.fromisoformat(r["Date"]), "Price": Decimal(r["Price"])} for r in saved}
    merged.update({row["Date"]: row for row in rows if row["Date"]})
    for date in sorted(merged):
        yield merged[date]


OIL_PRICES = Flow(
    add_metadata(
        name="oil-prices",
        title="Brent and WTI Spot Prices",
        description="Brent crude went from $61 a barrel in January 2026 to $138 in April, the most since 2008, and was $93 on 22 December. Daily, weekly, monthly and annual Brent and WTI spot prices in US dollars per barrel, from the US Energy Information Administration.",
        upkeep={"mode": "living", "refresh": "daily", "workflow": ".github/workflows/actions.yml",
                # EIA posts the daily prices once a week: data/ can sit unchanged for a week or more.
                "maxLagDays": 12},
        status="monitored",
        sources=[
            {
                "name": "Daily Europe Brent Spot Price",
                "path": "https://www.eia.gov/dnav/pet/hist_xls/RBRTEd.xls",
                "title": "Daily Europe Brent Spot Price",
            },
            {
                "name": "Weekly Europe Brent Spot Price",
                "path": "https://www.eia.gov/dnav/pet/hist_xls/RBRTEw.xls",
                "title": "Weekly Europe Brent Spot Price",
            },
            {
                "name": "Monthly Europe Brent Spot Price",
                "path": "https://www.eia.gov/dnav/pet/hist_xls/RBRTEm.xls",
                "title": "Monthly Europe Brent Spot Price",
            },
            {
                "name": "Annual Europe Brent Spot Price",
                "path": "https://www.eia.gov/dnav/pet/hist_xls/RBRTEa.xls",
                "title": "Annual Europe Brent Spot Price",
            },
            {
                "name": "Daily Cushing, OK WTI Spot Price",
                "path": "http://www.eia.gov/dnav/pet/hist_xls/RWTCd.xls",
                "title": "Daily Cushing, OK WTI Spot Price",
            },
            {
                "name": "Weekly Cushing, OK WTI Spot Price",
                "path": "http://www.eia.gov/dnav/pet/hist_xls/RWTCw.xls",
                "title": "Weekly Cushing, OK WTI Spot Price",
            },
            {
                "name": "Monthly Cushing, OK WTI Spot Price",
                "path": "http://www.eia.gov/dnav/pet/hist_xls/RWTCm.xls",
                "title": "Monthly Cushing, OK WTI Spot Price",
            },
            {
                "name": "Annual Cushing, OK WTI Spot Price",
                "path": "http://www.eia.gov/dnav/pet/hist_xls/RWTCa.xls",
                "title": "Annual Cushing, OK WTI Spot Price",
            },
        ],
        licenses=[
            {
                "name": "ODC-PDDL-1.0",
                "path": "http://opendatacommons.org/licenses/pddl/",
                "title": "Open Data Commons Public Domain Dedication and License v1.0",
            }
        ],
        keywords=["Oil", "Brent", "WTI", "Oil Prices", "eia", "oil eia"],
        views=[
            {'name': 'brent-price-history',
             'title': 'In April 2026 Brent crude reached $138 a barrel, the most since 2008',
             'description': 'Brent spot price each trading day, US dollars per barrel, not adjusted for inflation. It has ranged from $9 in December 1998 to '
                            '$144 in July 2008. It cost $61 on 7 January 2026, $138 on 7 April and $93 on 22 December.',
             'resources': ['brent-daily'],
             'specType': 'vega-lite',
             'spec': {'width': 'container',
                      'height': 400,
                      'config': {'view': {'stroke': None},
                                 'axis': {'labelFontSize': 12,
                                          'titleFontSize': 12,
                                          'titleFontWeight': 'normal',
                                          'labelColor': '#4b5563',
                                          'titleColor': '#4b5563',
                                          'gridColor': '#e5e7eb',
                                          'domainColor': '#d1d5db',
                                          'tickColor': '#d1d5db'}},
                      'transform': [{'calculate': 'toDate(datum.Date)', 'as': 'd'},
                                    {'calculate': 'toNumber(datum.Price)', 'as': 'p'},
                                    {'calculate': "year(datum.d) >= 2026 ? '2026' : 'before'", 'as': 'now'}],
                      'layer': [{'mark': {'type': 'line', 'strokeWidth': 1.4},
                                 'encoding': {'x': {'field': 'd',
                                                    'type': 'temporal',
                                                    'axis': {'title': None,
                                                             'format': '%Y',
                                                             'grid': False,
                                                             'tickCount': {'expr': 'width < 450 ? 4 : 8'},
                                                             'labelOverlap': True}},
                                              'y': {'field': 'p',
                                                    'type': 'quantitative',
                                                    'axis': {'title': None, 'tickCount': 5, 'format': '$,.0f'},
                                                    'scale': {'domain': [0, 165], 'nice': False}},
                                              'color': {'field': 'now',
                                                        'type': 'nominal',
                                                        'legend': None,
                                                        'scale': {'domain': ['before', '2026'], 'range': ['#111827', '#f97316']}},
                                              'tooltip': [{'field': 'd', 'type': 'temporal', 'format': '%d %b %Y', 'title': 'Date'},
                                                          {'field': 'p', 'type': 'quantitative', 'format': '$.2f', 'title': 'Price'}]}},
                                {'data': {'values': [{'d': '1990-10-01', 'p': 43, 't': 'Gulf War', 'a': 'center'}]},
                                 'transform': [{'calculate': 'toDate(datum.d)', 'as': 'd'}],
                                 'mark': {'type': 'text',
                                          'align': 'center',
                                          'fontSize': 12,
                                          'color': '#4b5563',
                                          'fontWeight': 400,
                                          'lineHeight': 14,
                                          'baseline': 'line-bottom',
                                          'dy': 0,
                                          'dx': 0},
                                 'encoding': {'x': {'field': 'd', 'type': 'temporal'}, 'y': {'field': 'p', 'type': 'quantitative'}, 'text': {'field': 't'}}},
                                {'data': {'values': [{'d': '2008-07-03', 'p': 145, 't': 'July 2008: $144', 'a': 'center'}]},
                                 'transform': [{'calculate': 'toDate(datum.d)', 'as': 'd'}],
                                 'mark': {'type': 'text',
                                          'align': 'center',
                                          'fontSize': 12,
                                          'color': '#111827',
                                          'fontWeight': 600,
                                          'lineHeight': 14,
                                          'baseline': 'line-bottom',
                                          'dy': 0,
                                          'dx': 0},
                                 'encoding': {'x': {'field': 'd', 'type': 'temporal'}, 'y': {'field': 'p', 'type': 'quantitative'}, 'text': {'field': 't'}}},
                                {'data': {'values': [{'d': '2020-04-21', 'p': 2, 't': 'Covid: $9', 'a': 'right', 'dx': -6}]},
                                 'transform': [{'calculate': 'toDate(datum.d)', 'as': 'd'}],
                                 'mark': {'type': 'text',
                                          'align': 'right',
                                          'fontSize': 12,
                                          'color': '#4b5563',
                                          'fontWeight': 400,
                                          'lineHeight': 14,
                                          'baseline': 'line-bottom',
                                          'dy': 0,
                                          'dx': -6},
                                 'encoding': {'x': {'field': 'd', 'type': 'temporal'}, 'y': {'field': 'p', 'type': 'quantitative'}, 'text': {'field': 't'}}},
                                {'data': {'values': [{'d': '2022-02-20', 'p': 128, 't': 'Ukraine war', 'a': 'right'}]},
                                 'transform': [{'calculate': 'toDate(datum.d)', 'as': 'd'}],
                                 'mark': {'type': 'text',
                                          'align': 'right',
                                          'fontSize': 12,
                                          'color': '#4b5563',
                                          'fontWeight': 400,
                                          'lineHeight': 14,
                                          'baseline': 'line-bottom',
                                          'dy': 0,
                                          'dx': 0},
                                 'encoding': {'x': {'field': 'd', 'type': 'temporal'}, 'y': {'field': 'p', 'type': 'quantitative'}, 'text': {'field': 't'}}},
                                {'data': {'values': [{'d': '2026-12-22', 'p': 142, 't': ['Iran war', 'Apr 2026: $138'], 'a': 'right'}]},
                                 'transform': [{'calculate': 'toDate(datum.d)', 'as': 'd'}],
                                 'mark': {'type': 'text',
                                          'align': 'right',
                                          'fontSize': 12,
                                          'color': '#f97316',
                                          'fontWeight': 600,
                                          'lineHeight': 14,
                                          'baseline': 'bottom',
                                          'dy': -16,
                                          'dx': 0},
                                 'encoding': {'x': {'field': 'd', 'type': 'temporal'}, 'y': {'field': 'p', 'type': 'quantitative'}, 'text': {'field': 't'}}}]}},
        ],
    ),
    load(
        load_source="https://www.eia.gov/dnav/pet/hist_xls/RBRTEd.xls",
        format="xls",
        sheet=2,
        skip_rows=[1, 2, 3],
        headers=["Date", "Price"],
    ),
    load(
        load_source="https://www.eia.gov/dnav/pet/hist_xls/RBRTEw.xls",
        format="xls",
        sheet=2,
        skip_rows=[1, 2, 3],
        headers=["Date", "Price"],
    ),
    load(
        load_source="https://www.eia.gov/dnav/pet/hist_xls/RBRTEm.xls",
        format="xls",
        sheet=2,
        skip_rows=[1, 2, 3],
        headers=["Date", "Price"],
    ),
    load(
        load_source="https://www.eia.gov/dnav/pet/hist_xls/RBRTEa.xls",
        format="xls",
        sheet=2,
        skip_rows=[1, 2, 3],
        headers=["Date", "Price"],
    ),
    load(
        load_source="http://www.eia.gov/dnav/pet/hist_xls/RWTCd.xls",
        format="xls",
        sheet=2,
        skip_rows=[1, 2, 3],
        headers=["Date", "Price"],
    ),
    load(
        load_source="http://www.eia.gov/dnav/pet/hist_xls/RWTCw.xls",
        format="xls",
        sheet=2,
        skip_rows=[1, 2, 3],
        headers=["Date", "Price"],
    ),
    load(
        load_source="http://www.eia.gov/dnav/pet/hist_xls/RWTCm.xls",
        format="xls",
        sheet=2,
        skip_rows=[1, 2, 3],
        headers=["Date", "Price"],
    ),
    load(
        load_source="http://www.eia.gov/dnav/pet/hist_xls/RWTCa.xls",
        format="xls",
        sheet=2,
        skip_rows=[1, 2, 3],
        headers=["Date", "Price"],
    ),
    rename_resources,
    set_type("Date", resources=["brent-daily", "wti-daily"], type="date", format="default",
             description="Observation date in YYYY-MM-DD format."),
    set_type("Date", resources=["brent-week", "wti-week"], type="date", format="default",
             description="End-of-week date (Friday) in YYYY-MM-DD format."),
    set_type("Date", resources=["brent-month", "wti-month"], type="date", format="default",
             description="Reported as the 15th of the month in YYYY-MM-DD format; represents the monthly average period."),
    set_type("Date", resources=["brent-year", "wti-year"], type="date", format="default",
             description="Reported as June 30 of the year in YYYY-MM-DD format; represents the annual average period."),
    set_type("Price", resources=None, type="number",
             description="Spot price in US dollars per barrel (FOB)."),
    restore_missing_rows,
    validate(),
    printer(),
    filter_out_empty_rows,
    dump_to_path(),
)


if __name__ == "__main__":
    OIL_PRICES.process()
