#!/usr/bin/env python3
"""Step 2c: filter a generated benchmark into balanced subsets, each saved as a separate file.

Both generators already run this step after writing the full benchmark. Use this script to
re-filter with other settings without regenerating (generation can take hours).

    python filter_benchmark.py --input artifacts/benchmarks/edgar.parquet
    python filter_benchmark.py --input artifacts/benchmarks/broker.parquet --filter-per-size 30 20 10 --overwrite
    python filter_benchmark.py --input artifacts/benchmarks/edgar.parquet --filter-per-size 15 --filter-min-size 10 \\
        --filter-max-size 50 --filter-size-step 5
    python filter_benchmark.py --self-test

Input : <name>.parquet + <name>.metadata.parquet (from either generator; never modified).
Output: one <name>.filtered<N>.parquet + <name>.filtered<N>.metadata.parquet per --filter-per-size value
        (default N = 30, 20 and 10).

Selection: for every difficulty (L1-L3) and every context size from --filter-min-size to
--filter-max-size (defaults 5 and 50) in steps of --filter-size-step (default 1), keep up to N
examples. Within each difficulty x size, examples are ranked by SHA-256 of their base_id: no
randomness, the same base questions tend to be kept at every size, and the N=10 subset is always a
subset of the N=20 subset, which is a subset of the N=30 subset. Sizes with fewer examples keep all of
them; each metadata file's filter_report lists available vs selected for every stratum.
Exit codes: 0 ok, 1 error, 130 interrupted.
"""
from __future__ import annotations

import argparse
from pathlib import Path

from pipeline_common import (add_common_arguments, add_filter_arguments, audit_path_for, check_output,
                             check_parquet_support, exclusive_lock, filter_all, filtered_paths,
                             get_logger, metadata_path_for, require, run_main, self_test_filter, setup_logging,
                             validate_filter_args)

LOG = get_logger("filter_benchmark")


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--input", type=Path, help="Full benchmark Parquet file written by a generator")
    add_filter_arguments(parser)
    add_common_arguments(parser)
    args = parser.parse_args()
    setup_logging(args.log_level)
    if args.self_test:
        self_test_filter(LOG)
        return 0
    if args.input is None:
        parser.error("--input is required")
    validate_filter_args(parser, args)
    check_parquet_support()
    source = args.input.resolve()
    outputs = filtered_paths(source, args)
    protected = {source, metadata_path_for(source), audit_path_for(source)}
    require(all(path not in protected and metadata_path_for(path) not in protected for path in outputs),
            "Input and outputs must differ")
    with exclusive_lock(source):
        for path in outputs:
            check_output(path, args.overwrite)
        filter_all(source=source, args=args, script=__file__, logger=LOG)
    return 0


if __name__ == "__main__":
    run_main(main, LOG)
