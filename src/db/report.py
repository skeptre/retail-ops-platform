"""Print a Markdown summary of the latest pipeline run.

The weekly workflow appends this to the GitHub Actions job summary, so the
numbers are visible on the run page without opening the logs.

    python -m src.db.report
"""
from sqlalchemy import text

from src.db.connection import get_engine

RUN_SQL = """
SELECT status, started_at, finished_at, source_rows, records_loaded,
       records_quarantined, load_seconds, source_origin, source_sha256, error_message
FROM bronze.pipeline_runs
ORDER BY started_at DESC
LIMIT 1
"""

TOTALS_SQL = """
SELECT MIN(report_date), MAX(report_date), COUNT(DISTINCT country),
       ROUND(SUM(gross_revenue), 2), ROUND(SUM(returns_value), 2), ROUND(SUM(net_revenue), 2)
FROM gold.daily_market_sales
"""


def build_report(conn) -> str:
    run = conn.execute(text(RUN_SQL)).fetchone()
    if run is None:
        return '## Pipeline run\n\nNo runs recorded yet.\n'

    lines = [
        '## Pipeline run',
        '',
        '| | |',
        '|---|---|',
        f'| Status | **{run.status}** |',
        f'| Started | {run.started_at:%Y-%m-%d %H:%M:%S %Z} |',
    ]
    if run.status == 'success':
        quarantine_pct = (run.records_quarantined or 0) * 100 / max(run.source_rows or 1, 1)
        lines += [
            f'| Source rows | {run.source_rows:,} |',
            f'| Loaded to silver | {run.records_loaded:,} |',
            f'| Quarantined | {run.records_quarantined:,} ({quarantine_pct:.2f}%) |',
            f'| Load time | {run.load_seconds}s |',
            f'| Source | {run.source_origin}, sha256 `{(run.source_sha256 or "")[:12]}` |',
        ]
        totals = conn.execute(text(TOTALS_SQL)).fetchone()
        if totals and totals[0] is not None:
            lines += [
                '',
                '## Gold layer',
                '',
                '| | |',
                '|---|---|',
                f'| Date range | {totals[0]} to {totals[1]} |',
                f'| Markets | {totals[2]} |',
                f'| Gross revenue | {totals[3]:,} |',
                f'| Returns | {totals[4]:,} |',
                f'| Net revenue | {totals[5]:,} |',
            ]
    elif run.error_message:
        lines += ['', '```', run.error_message, '```']

    return '\n'.join(lines) + '\n'


def main():
    with get_engine().connect() as conn:
        print(build_report(conn))


if __name__ == '__main__':
    main()
