"""
Shared helpers for the locust tests in this folder

Plain functions, registered by each test file itself, so that importing this module
has no side effects and a reader of a test file sees every hook it uses
"""

import logging


def add_failure_ratio_argument(parser) -> None:
    """Add --max-failure-ratio, the option `check_failure_ratio` reads

    Kept next to the check, so a test that uses the check cannot forget the option
    """
    parser.add_argument(
        "--max-failure-ratio",
        type=float,
        default=0.01,
        help="Fail the run above this fraction of failed requests (default: 0.01)",
    )


def check_failure_ratio(environment, **kwargs) -> None:
    """Turn the run into pass/fail with a tolerance

    locust exits 1 on any failed request by default, so a single stray failure
    would fail a nightly run; this replaces that with a threshold. Crashed
    tasks (Python exceptions) still fail the run through locust's own rule

    Register with `events.quitting.add_listener(check_failure_ratio)`
    """
    ratio = environment.stats.total.fail_ratio
    limit = environment.parsed_options.max_failure_ratio
    if ratio > limit:
        logging.error(f"Failure ratio {ratio:.2%} is above the limit of {limit:.2%}")
        environment.process_exit_code = 1
    elif not environment.runner.exceptions:
        # below the limit and no crashed tasks: pass, overriding "any failure = 1"
        environment.process_exit_code = 0
