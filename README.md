# BGFIS
Bhanu Global Financial Intelligence System V2.0

## Daily market dashboard

- [GitHub Actions](https://github.com/Bhanujha/BGFIS/actions): daily at 11:00 UTC (16:30 IST), plus manual workflow dispatch.
- [Historical snapshots](history/): dated JSON files with data, collection timestamps, observation dates, sources, and explicit coverage audits. Multiple runs on the same IST date update that date's file; Git history retains earlier committed versions.
- [Collector](bgfis/pipeline.py): standard-library Python 3.12 + curl; no personal API keys required.
- [Workflow](.github/workflows/bgfis.yml): builds a searchable mobile-friendly HTML dashboard, retains a downloadable dashboard artifact for 30 days, saves snapshots and deploys to Pages when public.

### Setup and use

In Settings → Pages choose **GitHub Actions** as the build and deployment source. In Actions → BGFIS daily dashboard choose **Run workflow** for an immediate refresh. The expected project site address is https://bhanujha.github.io/BGFIS/ (available only after a successful deployment). Scheduled jobs can be delayed. Use the source dates on each tile, not the collection date alone.

### Data and limitations

NSE dated archives and the current Nifty 500 membership list, global daily-bar provider, CoinGecko, FRED, US Treasury and official RSS feeds. Provider quotes can be delayed, partial or unavailable; official source data is not necessarily independently corroborated. India weekly/monthly comparisons require accumulated distinct stored observations. FII/DII, MCX, GIFT Nifty, non-US yield curves, complete foreign sector/stock universes, oil inventory series and economic/earnings calendars require coverage checks or additional adapters. No trading signals. Review upstream provider terms and permissions before redistribution; public hosting does not confer rights to source data.
