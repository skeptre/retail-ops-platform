"""Print a Markdown summary of the latest pipeline run.

The weekly workflow appends this to the GitHub Actions job summary, so the
numbers are visible on the run page without opening the logs.

    python -m src.db.report [--since 2026-12-15T05:30:00+00:00]

Without --since only a run from the last hour counts. The workflow can pass
the time it started the pipeline, so an earlier run is never shown as this one.
"""
import argparse
import sys
from datetime import datetime, timezone

from sqlalchemy import text

from src.db.connection import get_engine
from src.db.runs import RUN_STATUS_SQL
from src.errors import PipelineError, hide_database_errors

# Only a run from the last hour can be the one that just ended. If the
# pipeline stopped before it could record a run (for example while preparing
# the schema), the newest row is last week's, and showing it would look like
# a good run.
RUN_SQL = f"""
SELECT {RUN_STATUS_SQL} AS status, started_at, finished_at, source_rows, records_loaded,
       records_quarantined, load_seconds, source_origin, source_sha256, mode, business_date, covered_from, covered_to, note,
       error_message
FROM bronze.pipeline_runs
WHERE started_at > COALESCE(:since, NOW() - INTERVAL '1 hour')
ORDER BY started_at DESC
LIMIT 1
"""

TOTALS_SQL = """
SELECT MIN(report_date), MAX(report_date), COUNT(DISTINCT country),
       ROUND(SUM(gross_revenue), 2), ROUND(SUM(returns_value), 2), ROUND(SUM(net_revenue), 2)
FROM gold.daily_market_sales
"""


def build_report(conn, since: datetime = None) -> str:
    run = conn.execute(text(RUN_SQL), {'since': since}).fetchone()
    if run is None:
        return (
            '## Pipeline run\n\n'
            f'No run was recorded {"since " + since.isoformat() if since else "in the last hour"}. The pipeline did not start '
            'or stopped before it could record one: see the job log.\n'
        )

    lines = [
        '## Pipeline run',
        '',
        '| | |',
        '|---|---|',
        f'| Status | **{run.status}** |',
        f'| Started | {run.started_at:%Y-%m-%d %H:%M:%S %Z} |',
    ]
    if run.mode:
        lines += [f'| Mode | {run.mode} |', f'| Business date | {run.business_date or "all weeks"} |']
    if run.status == 'success':
        quarantine_pct = (run.records_quarantined or 0) * 100 / max(run.source_rows or 1, 1)
        lines += [
            f'| Source rows | {run.source_rows:,} |',
            f'| Loaded to silver | {run.records_loaded:,} |',
            f'| Quarantined | {run.records_quarantined:,} ({quarantine_pct:.2f}%) |',
            f'| Load time | {run.load_seconds}s |',
            f'| Source | {run.source_origin}, sha256 `{(run.source_sha256 or "")[:12]}` |',
        ]
        if run.covered_from:
            lines.append(f'| Dates covered | {run.covered_from} to {run.covered_to} |')
        if run.note:
            lines.append(f'| Note | {run.note} |')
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


def parse_args(argv=None):
    parser = argparse.ArgumentParser(description='Print a Markdown summary of the latest pipeline run.')
    parser.add_argument('--since', type=_iso_time, help='Only a run that started after this ISO time counts')
    return parser.parse_args(argv)


def _iso_time(text_value: str) -> datetime:
    when = datetime.fromisoformat(text_value)
    return when if when.tzinfo else when.replace(tzinfo=timezone.utc)


def main():
    """Print the report. A database that cannot be reached ends the command with one safe line.

    The raw error names the host, port, user and database, and this output
    goes to a public job log.
    """
    args = parse_args()
    try:
        with hide_database_errors():
            with get_engine().connect() as conn:
                print(build_report(conn, args.since))
    except PipelineError as exc:
        sys.exit(f'Error: {exc}')


if __name__ == '__main__':
    main()
