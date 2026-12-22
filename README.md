# Dublin Bikes: which stations let commuters down?

[![CI](https://github.com/ItsTheBravo/dublin-bikes-lakehouse/actions/workflows/ci.yml/badge.svg)](https://github.com/ItsTheBravo/dublin-bikes-lakehouse/actions/workflows/ci.yml)
[![License: MIT](https://img.shields.io/badge/License-MIT-blue.svg)](LICENSE)

A year of open data, 7.15 million station readings, turned into one answer: where you're most likely to find no bike in the morning, or nowhere to park it in the evening. Built with PySpark and Delta Lake on Databricks Free Edition.

## The answer

- **Evenings are worst at Heuston.** Heuston Bridge (South) has no free docks for **66.5%** of the evening peak.
- **The north inner city runs out of bikes at both ends of the day.** Mountjoy Square East has none for **38.1%** of the morning peak, and Eccles Street East for **55.2%** of the evening one.
- **Some stations flip.** Heuston Bridge (South) runs out of bikes in the morning (**33.7%** of the time) and out of docks in the evening. Benson Street, in the docklands, does the opposite: full in the morning (**12.9%**), empty in the evening (**41.9%**).
- **Some stay stuck.** Of the empty spells that touch the morning peak, half end within **20** minutes at Heuston Bridge (South). At Grangegorman Lower (Central), half last more than **12** hours.

![Share of peak time each station spends empty or full](docs/img/commuter_reliability.png)

Weekdays from July 2025 to June 2026, without bank holidays. The morning peak is 07:00 to 09:30 and the evening peak 16:30 to 19:00.

## Running on Databricks

This is the end of the Gold step, as Databricks exported it after the job finished, cropped to fit. The whole job takes three to four minutes.

![The Databricks notebook after the job, showing the rows written, the query and the answer](docs/img/databricks_answer.png)

## How it works

![Open data to Bronze, Silver and Gold tables, with impossible readings set aside](docs/img/architecture.png)

| Step | What it does |
|---|---|
| **Bronze** | Loads 12 monthly files exactly as published: `7,145,706` readings, each marked with the file it came from. |
| **Silver** | Sets types and Irish time, removes duplicates, and checks every reading. `174` were impossible (more bikes and docks than the station has spaces), so they're kept apart with the reason. If more than 1% fail, the job stops. |
| **Gold** | Works out how long each station is empty or full at each peak, plus a profile by area and hour, and by month. |

Tables live in Unity Catalog. Delta also rejects any later write to Silver with negative counts, or with more bikes and docks than the station has spaces.

## Three things the data gets wrong if you let it

1. **Stuck stations report less often.** All the results above count time: each reading holds until the next one, for 15 minutes at most. At peak times a reading from an empty or full station covers 8.2 minutes on average, and one from a station with both bikes and free docks covers 6.6. So at Heuston Bridge (South), 58.4% of evening peak readings showed no free docks. Weighted by time, that becomes 66.5% of the peak.
2. **A dead station looks both empty and full.** York Street West sent `20,038` readings with no bikes and no docks while saying it was open. Taken at face value, it would be the worst station in Dublin for both problems in the morning peak. Here those readings count as out of order, and it drops to 38th for empty mornings.
3. **The times have no time zone.** They're UTC, not Irish time. On the files' clock, Benson Street is half way to its morning high at `07:05` in summer and `07:55` in winter, and there are readings from 01:05 to 01:55 on the March morning when the Irish clocks skipped that hour. Read as Irish time, seven months of the year would be an hour out.

## How it's checked

- **The main table was worked out twice.** [`check_with_duckdb.py`](scripts/check_with_duckdb.py) rebuilds it from the raw files in DuckDB, sharing no code with the pipeline. All `2,552` figures match: 116 stations, two peaks, 11 figures each.
- **Tests run on every push, without Databricks.** They cover the clock changes, bank holidays, gaps in the data, spells that last overnight, and a station ID that was reused for a different stand.

## Is Delta faster than the CSV files?

Yes. For the same raw text it was `2.4` times faster, and `4.0` times once the text had been prepared the way the pipeline stores it. The test asks how often 12 stations reported empty or full from January to June. It counts readings, not time, because only the speed matters here. After a warm-up, each version ran eight times, taking turns, and gave identical answers.

| Stored as | Left to do when asked | Median | Range |
|---|---|---:|---:|
| Gzipped CSV, the 6 files it needs | Unzip, then set types and times | `2.50s` | 2.40s to 2.71s |
| Bronze: the same text in Delta | Set types and times | `1.05s` | 0.98s to 1.15s |
| Silver in Delta, split by month for this test | Nothing | `0.60s` | 0.58s to 0.77s |
| Silver in Delta, Liquid Clustering, as the pipeline stores it | Nothing | `0.63s` | 0.60s to 0.64s |

Liquid Clustering was no faster than splitting by month. The table is only 56 MB, so there may be too little for it to skip. These are repeat runs, and Databricks can [keep copies of Delta files on local disk](https://learn.microsoft.com/en-us/azure/databricks/optimizations/disk-cache), so some of the gain may come from that. I haven't measured how much.

## Run it yourself

**The tests** need Python 3.11 or later and Java 21, but no Databricks account. These commands are for a Mac or Linux. On Windows, use `py -m venv .venv` and `.venv\Scripts\activate` instead.

```bash
git clone https://github.com/ItsTheBravo/dublin-bikes-lakehouse.git
cd dublin-bikes-lakehouse
python3 -m venv .venv
source .venv/bin/activate
pip install -e ".[dev]"
pytest
```

**The whole pipeline** runs on a free Databricks account. Copy `.env.example` to `.env` and add your workspace address and token, then:

```bash
python scripts/stage_to_uc_volume.py
python scripts/deploy_and_run_job.py
python scripts/check_with_duckdb.py
python scripts/generate_diagrams_and_charts.py
```

In order, they download the open data and upload it, run the job and save its results, work the main table out again to compare, and redraw the chart and the diagram.

## What it doesn't tell you

- How many people wanted a bike and couldn't get one. The data shows stations, not demand.
- Anything about 25 January to 4 February 2026, which is missing from the published files. The morning peaks of 3, 7 and 29 July 2025 and 5 February 2026 have no readings either. That leaves readings in 240 morning peaks and 244 evening peaks, out of 251 working days.
- What's happening now. The job runs when I start it. A weekly schedule is set up but switched off, and each new month has to be added to the list of files first.

## Data and licence

Station data from [Smart Dublin and Dublin City Council](https://data.gov.ie/dataset/dublinbikes-api), licensed under [CC BY 4.0](https://creativecommons.org/licenses/by/4.0/). The code is under the [MIT licence](LICENSE).
