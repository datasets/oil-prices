<a className="gh-badge" href="https://datahub.io/core/oil-prices"><img src="https://badgen.net/badge/icon/View%20on%20datahub.io/orange?icon=https://datahub.io/datahub-cube-badge-icon.svg&label&scale=1.25" alt="badge" /></a>

Brent crude went from $61 a barrel in January 2026 to $138 in April, and was $93 on 22 December. Since 1987 it has ranged from $9 (December 1998) to $144 (July 2008). Daily observations and weekly, monthly and annual averages of Europe Brent and Cushing, Oklahoma WTI crude oil spot prices, in US dollars per barrel (FOB), from the US Energy Information Administration.

## What stands out

- **Brent more than doubled in early 2026.** It cost $61 a barrel on 7 January and $138 on 7 April, the most since July 2008.
- **It fell and then came back.** After averaging $84 in July, it averaged $124 in October, the highest month since March 2012, and was $93 on 22 December.
- **The record is still July 2008**, when Brent reached $144 and West Texas Intermediate (WTI) $145.
- **On 20 April 2020 WTI closed below zero, at minus $37.** Sellers were paying buyers to take it. Brent never went below $9.
- **2025 was the cheapest year since 2020**, at $69 for Brent on average.

These prices are not adjusted for inflation. Figures quoted are as of 22 December 2026.

## Stories from this data

- [Who still buys Russia's oil and gas?](https://datahub.io/blog/who-buys-russian-oil): Europe paid Russia €184 billion for fuel in 2022, the year Russia invaded Ukraine, then mostly stopped. Nobody made up the difference. So why did Russia's income go up again in 2026?
- [WTI Went Negative. Brent Didn't.](https://datahub.io/datapressr/wti-went-negative): On 20 April 2020 the WTI spot price was -$36.98 a barrel, the only negative value in Brent and WTI prices going back to 1986.

## Data

This series is available through the EIA open data API

- [Europe Brent Spot Price FOB (Dollars per Barrel)](https://www.eia.gov/dnav/pet/hist/RBRTEd.htm) - From 20 May 1987 till today
- [Cushing, OK WTI Spot Price FOB (Dollars per Barrel)](https://www.eia.gov/dnav/pet/hist/RWTCD.htm) - From 02 January 1986 till today

### Date conventions

The date field follows different conventions depending on granularity:

- **Daily**: the exact observation date.
- **Weekly**: the Friday ending the week.
- **Monthly**: the 15th of the month (e.g. `1987-05-15` represents the May 1987 average).
- **Annual**: June 30 of the year (e.g. `1987-06-30` represents the 1987 annual average).

### Restored rows

Since 17 September 2026 the daily and weekly files we get from the EIA have been short of about 1,650 older prices, from 1986 to 2015 (890 Brent days, 743 WTI days and 24 weeks). The EIA's own monthly averages still match the full set, so we keep those rows, as the EIA published them up to 11 September 2026. They are listed in `archive/rows-missing-since-2026-09-17.csv`.

### Definitions

#### Brent
> A blended crude stream produced in the North Sea region which serves as a reference or "marker" for pricing a number of other crude streams.
[source](https://www.eia.gov/dnav/pet/TblDefs/pet_pri_spt_tbldef2.asp)

#### West Texas Intermediate (WTI - Cushing)
> A crude stream produced in Texas and southern Oklahoma which serves as a reference or "marker" for pricing a number of other crude streams and which is traded in the domestic spot market at Cushing, Oklahoma.
[source](https://www.eia.gov/dnav/pet/TblDefs/pet_pri_spt_tbldef2.asp)

## Preparation

You will need Python 3.6 or greater and dataflows library to run the script

To update the data run the process script locally:

```
# Install dataflows
pip install dataflows

# Run the script
python oil_prices_flow.py
```

## License

> U.S. government publications are in the public domain and are not subject to copyright protection. You may use and/or distribute any of our data, files, databases, reports, graphs, charts, and other information products that are on our website or that you receive through our email distribution service. However, if you use or reproduce any of our information products, you should use an acknowledgment, which includes the publication date, such as: "Source: U.S. Energy Information Administration (Oct 2008)."

You may find further information [here](https://www.eia.gov/about/copyrights_reuse.cfm)

### Additional work

> All the additional work made to build this Data Package is made available under the Public Domain Dedication and License v1.0 whose full text can be found at: http://www.opendatacommons.org/licenses/pddl/1.0/
