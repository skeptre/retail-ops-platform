"""Wait until the database accepts connections.

A new Azure firewall rule takes a short while to apply, so the first
connection attempts after creating one are refused. Used by the weekly
workflow between "open the firewall" and "run the pipeline".

    python -m src.db.wait --timeout 300
"""
import argparse
import sys
import time

from sqlalchemy import text

from src.db.connection import get_engine


def wait_for_database(timeout: float = 300, interval: float = 10) -> bool:
    engine = get_engine()
    deadline = time.monotonic() + timeout
    attempt = 0
    while True:
        attempt += 1
        try:
            with engine.connect() as conn:
                conn.execute(text('SELECT 1'))
            print(f'Database reachable after {attempt} attempt(s)')
            return True
        except Exception as exc:
            if time.monotonic() >= deadline:
                # Only the error type: the full message can include the host.
                print(f'Database still unreachable after {timeout:.0f}s ({type(exc).__name__})')
                return False
            print(f'Attempt {attempt}: not reachable yet, retrying in {interval:.0f}s')
            time.sleep(interval)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--timeout', type=float, default=300)
    parser.add_argument('--interval', type=float, default=10)
    args = parser.parse_args()
    sys.exit(0 if wait_for_database(args.timeout, args.interval) else 1)


if __name__ == '__main__':
    main()
