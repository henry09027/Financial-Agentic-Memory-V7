#!/usr/bin/env python3
"""Step 2b: generate the 3-level broker evidence-retrieval benchmark (rule-based; pyarrow for Parquet output).

    python generate_broker_benchmark.py
    python generate_broker_benchmark.py --max-candidates-per-level 100000 --overwrite
    python generate_broker_benchmark.py --self-test

Input : artifacts/raw/broker_revisions.json (download_broker.py; must be status=complete unless --allow-partial)
        artifacts/raw/broker_splits.json    (optional; used to reject L3 windows that span a stock split)
Output: artifacts/benchmarks/broker.parquet                     (all examples, schema fam-benchmark-v3)
        artifacts/benchmarks/broker.audit.parquet               (logged candidates)
        artifacts/benchmarks/broker.metadata.parquet            (run information)
        artifacts/benchmarks/broker.filtered<N>.parquet         (balanced subset, one per --filter-per-size value;
        artifacts/benchmarks/broker.filtered<N>.metadata.parquet  default N = 30, 20, 10 per difficulty x context size 5-50)

Templates (QUESTION_DESIGN v6, one per level). Every question = PREAMBLE + template body.
  L1_report_lookup       (1 gold)  one firm's report on one ticker on one date; no cutoff
  L2_latest_two_tickers  (2 gold)  one firm's latest report on two tickers as of a cutoff; larger % revision
  L3_two_firm_change     (4 gold)  two firms' first and last reports on one ticker in a window; which turned
                                   more bullish (% change in current target)

Distractors (all levels): each distractor pairs with one gold record ("slot") and differs from it in one
identity field (ticker = entity, firm = series) or, with the same identity, only in date. Its answer-relevant
value differs from its paired gold; firm aliases (same name after removing case and punctuation) and share
classes (same CIK) are never distractors; adding the context must leave the gold unchanged; every context
contains at least one distractor that changes private_answer when swapped in for its paired gold.
  L1  date: same firm, same ticker, other dates | series: other firms, same ticker |
      entity: same firm, other tickers (--entity-distractors tickers, nearest in time)
  L2  date: the firm's earlier reports on each ticker | post_cutoff (--include-post-cutoff): its first report
      after the cutoff | series: every report by other firms on each ticker as of the cutoff | entity: every report
      by the firm on other tickers as of the cutoff
  L3  date_inside: each firm's other reports inside the window | date_boundary: its last report before the window
      and first after it | series: every report of third firms in the window (--series-distractors firms) |
      entity: the same firm's first and last report on other tickers in the window (--entity-distractors tickers)
Contexts (one distractor ladder per base question): the checked distractors dated within max(--radii) days of a
gold report are ranked by (day gap to the nearest gold date, evidence_id), with the nearest answer-flipping
distractor moved to rank 1; context size k = gold + the first k - gold_count ranks, so contexts nest.
  anchor  the sizes the --radii produce (gold + every distractor within r days; default radii 0 14 180 380 750);
          larger than --max-context-size are rejected
  fill    any other size: a rule-ordered trim (farthest distractors dropped first), emitted only for strata still
          below --target-per-size, largest shortfall first, <= --max-fills-per-family per base question, >=
          --fill-spacing sizes from its other variants, and refused once --max-per-facet examples of its stratum share
          one of its facets (firm / ticker). Flagged diagnostics.variant = "fill".

Hardness (--hardness, default hard; standard = the earlier generator):
  L2 cutoffs fall on no report day of the firm (any ticker), and the firm's first report after the cutoff
  (post_cutoff) is required in every context; L3 windows end 1-30 days after the anchor report and neither edge falls
  on a report day of the ticker, and a report just outside the window (date_boundary) is required. Every context holds
  an answer-flipping hard trap (date, date_inside, date_boundary or post_cutoff; another firm or ticker never counts),
  and within each radius ring hard distractors rank first. --max-margin F keeps only L2/L3 questions whose compared
  % changes differ by at most F of the larger. diagnostics.traps lists the flipping hard-trap types of each context.

Proposals use no random numbers: proposal n of a level derives its anchor, cutoff, firms, tickers and window
from SHA-256 of (level, n); --max-candidates-per-level proposals are tried per level.
"""
from __future__ import annotations

import argparse
from bisect import bisect_left
from collections import Counter, defaultdict
import copy
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
from fractions import Fraction
import json
import math
from pathlib import Path
import re
import tempfile
from typing import Any

from pipeline_common import (BENCHMARK_CODEC, BROKER_EVIDENCE_SCHEMA as SCHEMA, DEFAULT_PATHS, GOLD_CONTRACT_VERSION,
                             LEVELS, AuditLog, CandidateRejected, DeterministicStream, ExampleSink, FamilyChecker, Ladder,
                             ParquetSpoolWriter, PipelineError, add_generator_arguments, audit_path_for, base_identifier,
                             benchmark_metadata, check_output, check_parquet_support, compose_question, decimal_text,
                             build_ladder, check_fill_rules, exclusive_lock, hardness, margin_ok, filter_all, plan_fills, StratumTarget, filtered_paths, generator_config, get_logger, make_example,
                             metadata_path_for, open_raw_input, publish_benchmark, quiet, reference, require, run_main,
                             self_test_filter, setup_logging, short_id, stable_hash, stable_index, stable_order,
                             stable_pick, stable_sample, validate_generator_args, verify_common_example)

LOG = get_logger("generate_broker_benchmark")
DOMAIN = "broker"
GENERATOR_VERSION = "broker-generator-v5-ladder"
QUESTION_WINDOW_DAYS = (30, 90, 180, 365)
DEFAULT_ENTITY_DISTRACTORS = 5
DEFAULT_SERIES_DISTRACTORS = 6
PROJECTION = ["date", "ticker", "firm", "currentPriceTarget", "priorPriceTarget"]
SOURCE_POLICY = {
    "name": "complete_positive_targets_v1",
    "required_nonempty": ["date", "ticker", "firm"],
    "required_finite_positive": ["currentPriceTarget", "priorPriceTarget"],
    "date_rule": "UTC calendar date of Yahoo GradeDate, YYYY-MM-DD",
    "deduplicate_on": PROJECTION,
}
TEMPLATES = {"L1_report_lookup": 1, "L2_latest_two_tickers": 2, "L3_two_firm_change": 3}
TEMPLATE_BY_LEVEL = {level: name for name, level in TEMPLATES.items()}
PREAMBLE = ("Rules: Each record is one analyst price-target report with a date, ticker, firm, current target and prior "
            "target. A report's revision is 100 × (current target − prior target) / prior target. \"As of\" a "
            "date means reports dated on or before that date. A firm's \"latest\" report is its report with the most "
            "recent date. Return only the IDs of the records needed to answer; do not compute the answer.")
TYPE_PRIORITY = ("date", "date_inside", "date_boundary", "post_cutoff", "series", "entity")
# Hard traps: another report of the gold firm on the gold ticker (another date, inside or just outside the window, or
# after the cutoff). series (another firm) and entity (another ticker) are ruled out by reading one field.
HARD_TYPES = frozenset({"date", "date_inside", "date_boundary", "post_cutoff"})
REQUIRED_TRAPS = {2: frozenset({"post_cutoff"}), 3: frozenset({"date_boundary"})}
MAX_WINDOW_END_SHIFT = 30  # hard L3: window end = anchor report day + 1..30 days, on no report day of the ticker


# ---------------------------------------------------------------------------
# Evidence preparation
# ---------------------------------------------------------------------------
def utc_day(value: Any) -> str | None:
    if not isinstance(value, str) or not value.strip():
        return None
    try:
        moment = datetime.fromisoformat(value.strip().replace("Z", "+00:00"))
    except ValueError:
        return None
    if moment.tzinfo is None:
        moment = moment.replace(tzinfo=timezone.utc)
    return moment.astimezone(timezone.utc).date().isoformat()


def positive_target(value: Any) -> float | None:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return None
    value = float(value)
    return value if math.isfinite(value) and value > 0 else None


def prepare_evidence(source, width: int) -> tuple[list[dict], dict, dict]:
    """Returns (evidence, audit, ticker -> CIK)."""
    audit, registry, seen, records, ciks = Counter(), {}, set(), [], {}
    for row in source:
        audit["source_rows"] += 1
        day = utc_day(row.get("GradeDate"))
        ticker, firm = row.get("ticker"), row.get("Firm")
        if day is None or not isinstance(ticker, str) or not ticker.strip() or not isinstance(firm, str) or not firm.strip():
            audit["invalid_identity_or_date_rows"] += 1
            continue
        targets = {field: positive_target(row.get(field)) for field in ("currentPriceTarget", "priorPriceTarget")}
        if None in targets.values():
            audit["excluded_target_rows"] += 1
            continue
        ticker = ticker.strip()
        cik = row.get("cik")
        require(isinstance(cik, str) and ciks.setdefault(ticker, cik) == cik, f"Ticker {ticker} has missing or inconsistent CIKs")
        record = {"date": day, "ticker": ticker, "firm": firm.strip(), **targets}
        fingerprint = stable_hash(record)
        if fingerprint in seen:
            audit["projected_duplicate_rows"] += 1
            continue
        seen.add(fingerprint)
        records.append(dict(evidence_id=short_id("e_", fingerprint, registry, width), **record))
    records.sort(key=lambda record: (record["date"], record["evidence_id"]))
    require(records, "No complete-target evidence remains")
    audit_out = dict(sorted(audit.items()), evidence_rows=len(records), earliest=records[0]["date"],
                     latest=records[-1]["date"], source_policy=SOURCE_POLICY)
    return records, audit_out, ciks


def load_splits(path: Path | None, allow_partial: bool) -> tuple[dict[str, list[str]] | None, dict | None]:
    """ticker -> sorted split dates, or (None, None) when the archive is absent."""
    if path is None or not path.exists():
        return None, None
    splits: dict[str, list[str]] = defaultdict(list)
    with open_raw_input(path, "broker_splits", allow_partial, LOG) as reader:
        for row in reader:
            ticker, day = row.get("ticker"), row.get("date")
            if isinstance(ticker, str) and isinstance(day, str) and day:
                splits[ticker.strip()].append(day[:10])
        source = reference(reader)
    return {ticker: sorted(days) for ticker, days in splits.items()}, source


def firm_key(name: str) -> str:
    """Alias key: firm names equal after removing case and punctuation are the same firm."""
    return re.sub(r"[^a-z0-9]", "", name.lower())


def decimal_value(value: Any) -> Decimal:
    return Decimal(repr(float(value)))


def percent_change(earlier: Any, later: Any) -> Fraction:
    """Exact 100 * (later - earlier) / earlier; earlier is a positive price target."""
    base = Fraction(decimal_value(earlier))
    return 100 * (Fraction(decimal_value(later)) - base) / base


def revision(record: dict) -> Fraction:
    return percent_change(record["priorPriceTarget"], record["currentPriceTarget"])


def stance(record: dict) -> str:
    change = revision(record)
    return "raised" if change > 0 else ("cut" if change < 0 else "maintained")


def ordinal(day: str) -> int:
    return date.fromisoformat(day).toordinal()


# ---------------------------------------------------------------------------
# Gold resolution, implementation 1: procedural, returns the gold records in slot order
# ---------------------------------------------------------------------------
def choose(rows: list[dict], mode: str) -> dict:
    if not rows:
        raise CandidateRejected("missing_endpoint")
    if mode != "exact":
        day = (min if mode == "first" else max)(row["date"] for row in rows)
        rows = [row for row in rows if row["date"] == day]
    if len(rows) != 1:
        raise CandidateRejected("ambiguous_same_day")
    return rows[0]


def resolve_slots(records: list[dict], level: int, params: dict) -> list[dict]:
    if level == 1:
        return [choose([row for row in records if row["ticker"] == params["ticker"] and row["firm"] == params["firm"]
                        and row["date"] == params["report_date"]], "exact")]
    if level == 2:
        slots = [choose([row for row in records if row["ticker"] == ticker and row["firm"] == params["firm"]
                         and row["date"] <= params["cutoff"]], "last") for ticker in params["tickers"]]
        if revision(slots[0]) == revision(slots[1]):
            raise CandidateRejected("tied_comparison")
        return slots
    slots = []
    for firm in params["firms"]:
        window = [row for row in records if row["ticker"] == params["ticker"] and row["firm"] == firm
                  and params["window_start"] <= row["date"] <= params["window_end"]]
        first, last = choose(window, "first"), choose(window, "last")
        if first["evidence_id"] == last["evidence_id"]:
            raise CandidateRejected("endpoints_not_distinct")
        slots += [first, last]
    if decision(3, slots) == "tie":
        raise CandidateRejected("tied_comparison")
    return slots


def scores(level: int, slots: list[dict]) -> list[Fraction]:
    """The two compared scores of an L2/L3 question: % revisions (L2) or % changes in current target (L3)."""
    if level == 2:
        return [revision(slot) for slot in slots]
    return [percent_change(slots[index]["currentPriceTarget"], slots[index + 1]["currentPriceTarget"]) for index in (0, 2)]


def decision(level: int, slots: list[dict]) -> Any:
    """The answer-determining outcome of a slot assignment (used for the answer-flip rule)."""
    if level == 1:
        return (decimal_value(slots[0]["currentPriceTarget"]), decimal_value(slots[0]["priorPriceTarget"]))
    if level == 2:
        values = [revision(slot) for slot in slots]
    else:
        values = [percent_change(slots[index]["currentPriceTarget"], slots[index + 1]["currentPriceTarget"])
                  for index in (0, 2)]
    return "tie" if values[0] == values[1] else (0 if values[0] > values[1] else 1)


def slot_value(level: int, record: dict) -> Any:
    """What the answer reads from one record at this level."""
    if level == 1:
        return (decimal_value(record["currentPriceTarget"]), decimal_value(record["priorPriceTarget"]))
    if level == 2:
        return revision(record)
    return decimal_value(record["currentPriceTarget"])


# ---------------------------------------------------------------------------
# Gold resolution, implementation 2: structured contract + independent evaluator
# ---------------------------------------------------------------------------
def predicate(field, operator, value):
    return {"field": field, "operator": operator, "value": value}


def golden_conditions(level: int, params: dict) -> dict:
    branches = []

    def branch(name, ticker, firm, times, mode):
        branches.append({"name": name, "entity_filters": [predicate("ticker", "=", ticker), predicate("firm", "=", firm)],
                         "time_filters": times, "selection": {"mode": mode, "order_by": "date", "tie_policy": "reject"}})

    if level == 1:
        branch("report", params["ticker"], params["firm"], [predicate("date", "=", params["report_date"])], "exactly_one")
        comparison = None
    elif level == 2:
        for index, ticker in enumerate(params["tickers"]):
            branch(f"ticker_{index}_latest", ticker, params["firm"], [], "latest")
        comparison = {"metric": "revision_pct", "expression": "100 * (currentPriceTarget - priorPriceTarget) / priorPriceTarget",
                      "pairs": [[0], [1]], "reject_ties": True}
    else:
        times = [predicate("date", ">=", params["window_start"]), predicate("date", "<=", params["window_end"])]
        for index, firm in enumerate(params["firms"]):
            branch(f"firm_{index}_first", params["ticker"], firm, copy.deepcopy(times), "earliest")
            branch(f"firm_{index}_last", params["ticker"], firm, copy.deepcopy(times), "latest")
        comparison = {"metric": "target_change_pct",
                      "expression": "100 * (last currentPriceTarget - first currentPriceTarget) / first currentPriceTarget",
                      "pairs": [[0, 1], [2, 3]], "reject_ties": True}
    return {"version": GOLD_CONTRACT_VERSION, "domain": DOMAIN, "template_id": TEMPLATE_BY_LEVEL[level], "difficulty": level,
            "parameters": params,
            "cutoff_filter": None if params.get("cutoff") is None else predicate("date", "<=", params["cutoff"]),
            "temporal_order": "date", "tie_policy": "reject", "combine": "UNION_DISTINCT", "branches": branches,
            "comparison": comparison, "expected_gold_count": {1: 1, 2: 2, 3: 4}[level]}


def condition_matches(record: dict, condition: dict) -> bool:
    value, expected, operator = record[condition["field"]], condition["value"], condition["operator"]
    if operator == "=":
        return value == expected
    if operator == "<=":
        return value <= expected
    if operator == ">=":
        return value >= expected
    raise PipelineError("Unknown condition operator")


def evaluate_golden_conditions(records: list[dict], contract: dict) -> set[str]:
    """Independent evaluator over the structured contract; never calls resolve_slots()."""
    require(contract["version"] == GOLD_CONTRACT_VERSION and contract["combine"] == "UNION_DISTINCT", "Unsupported contract")
    cutoff = contract["cutoff_filter"]
    eligible = [record for record in records if cutoff is None or condition_matches(record, cutoff)]
    chosen_rows = []
    for branch in contract["branches"]:
        conditions = branch["entity_filters"] + branch["time_filters"]
        rows = [record for record in eligible if all(condition_matches(record, item) for item in conditions)]
        if not rows:
            raise CandidateRejected("missing_endpoint")
        mode = branch["selection"]["mode"]
        if mode in ("earliest", "latest"):
            target = (min if mode == "earliest" else max)(record["date"] for record in rows)
            rows = [record for record in rows if record["date"] == target]
        elif mode != "exactly_one":
            raise PipelineError("Unsupported selection")
        if len(rows) != 1:
            raise CandidateRejected("ambiguous_same_day")
        chosen_rows.append(rows[0])
    comparison = contract["comparison"]
    if comparison is not None:
        scores = []
        for pair in comparison["pairs"]:
            if len(pair) == 1:
                row = chosen_rows[pair[0]]
                current, prior = Fraction(decimal_value(row["currentPriceTarget"])), Fraction(decimal_value(row["priorPriceTarget"]))
                scores.append((current - prior) / prior)
            else:
                first, last = (chosen_rows[index] for index in pair)
                if first["evidence_id"] == last["evidence_id"]:
                    raise CandidateRejected("endpoints_not_distinct")
                base = Fraction(decimal_value(first["currentPriceTarget"]))
                scores.append((Fraction(decimal_value(last["currentPriceTarget"])) - base) / base)
        if comparison["reject_ties"] and scores[0] == scores[1]:
            raise CandidateRejected("tied_comparison")
    gold = {row["evidence_id"] for row in chosen_rows}
    require(len(gold) == contract["expected_gold_count"], "incorrect_gold_count")
    return gold


# ---------------------------------------------------------------------------
# Questions and answers
# ---------------------------------------------------------------------------
def question_text(level: int, params: dict) -> str:
    if level == 1:
        body = (f"What price target did {params['firm']} set for {params['ticker']} in its report dated "
                f"{params['report_date']}, and did it raise, cut or maintain its prior target? "
                "Return the ID of the 1 report needed.")
    elif level == 2:
        firm, (ticker_a, ticker_b) = params["firm"], params["tickers"]
        body = (f"As of {params['cutoff']}, take {firm}'s latest report on {ticker_a} and its latest report on "
                f"{ticker_b}. In which of the two reports did {firm} revise its target by the larger percentage? "
                "Return the IDs of the 2 reports needed.")
    else:
        firm_1, firm_2 = params["firms"]
        body = (f"Between {params['window_start']} and {params['window_end']}, which firm turned more bullish on "
                f"{params['ticker']}: {firm_1} or {firm_2}? Measure each firm's change as the percentage change in its "
                "current target from its first report in that period to its last. Return the IDs of the 4 reports needed.")
    return compose_question(PREAMBLE, body)


def private_answer(level: int, slots: list[dict]) -> dict:
    def text(value):
        return decimal_text(decimal_value(value))

    if level == 1:
        report = slots[0]
        return {"currentPriceTarget": text(report["currentPriceTarget"]), "priorPriceTarget": text(report["priorPriceTarget"]),
                "revision_pct": decimal_text(revision(report)), "stance": stance(report)}
    if level == 2:
        winner = decision(2, slots)
        return {"latest_reports": [{"ticker": slot["ticker"], "date": slot["date"],
                                    "priorPriceTarget": text(slot["priorPriceTarget"]),
                                    "currentPriceTarget": text(slot["currentPriceTarget"]),
                                    "revision_pct": decimal_text(revision(slot))} for slot in slots],
                "larger_revision_ticker": slots[winner]["ticker"]}
    changes = {}
    for index in (0, 2):
        first, last = slots[index], slots[index + 1]
        changes[first["firm"]] = {"first_date": first["date"], "last_date": last["date"],
                                  "first_target": text(first["currentPriceTarget"]),
                                  "last_target": text(last["currentPriceTarget"]),
                                  "change_pct": decimal_text(percent_change(first["currentPriceTarget"],
                                                                            last["currentPriceTarget"]))}
    return {"changes": changes, "more_bullish_firm": slots[2 * decision(3, slots)]["firm"]}


# ---------------------------------------------------------------------------
# Generation
# ---------------------------------------------------------------------------
class Benchmark:
    def __init__(self, evidence: list[dict], audit: dict, ciks: dict, splits: dict | None, args):
        self.evidence, self.audit, self.ciks, self.splits, self.args = evidence, audit, ciks, splits, args
        self.data_end = audit["latest"]
        self.snapshot = stable_hash(sorted(record["evidence_id"] for record in evidence))
        self.by_ticker, self.by_pair = defaultdict(list), defaultdict(list)
        self.tickers_by_firm, self.names = defaultdict(set), defaultdict(lambda: defaultdict(set))
        for record in evidence:  # evidence is sorted by (date, evidence_id)
            self.by_ticker[record["ticker"]].append(record)
            self.by_pair[(record["firm"], record["ticker"])].append(record)
            self.tickers_by_firm[record["firm"]].add(record["ticker"])
            self.names[record["ticker"]][firm_key(record["firm"])].add(record["firm"])
        self.pair_days = {pair: [ordinal(row["date"]) for row in rows] for pair, rows in self.by_pair.items()}
        self.multi_ticker_firms = sorted(firm for firm, tickers in self.tickers_by_firm.items() if len(tickers) > 1)
        self.first = ordinal(audit["earliest"])
        self.span = ordinal(audit["latest"]) - self.first + 1

    # -- helpers ------------------------------------------------------------
    def aliased(self, ticker: str, firm: str) -> bool:
        return len(self.names[ticker][firm_key(firm)]) > 1

    def nearest_gap(self, firm: str, ticker: str, day: int, rows_filter=None) -> int | None:
        rows = self.by_pair[(firm, ticker)]
        if rows_filter is not None:
            rows = [row for row in rows if rows_filter(row)]
            return min((abs(ordinal(row["date"]) - day) for row in rows), default=None)
        days = self.pair_days[(firm, ticker)]
        position = bisect_left(days, day)
        gaps = [abs(days[index] - day) for index in (position - 1, position) if 0 <= index < len(days)]
        return min(gaps, default=None)

    def entity_tickers(self, firm: str, exclude: set[str], day: int, key: list, rows_filter=None) -> list[str]:
        """Up to --entity-distractors other tickers the firm covers: different company (CIK), no alias, nearest in time."""
        excluded_ciks = {self.ciks[ticker] for ticker in exclude}
        ranked = []
        for ticker in sorted(self.tickers_by_firm[firm]):
            if ticker in exclude or self.ciks[ticker] in excluded_ciks or self.aliased(ticker, firm):
                continue
            gap = self.nearest_gap(firm, ticker, day, rows_filter)
            if gap is not None:
                ranked.append((gap, stable_hash(key + ["entity", ticker]), ticker))
        return [ticker for _, _, ticker in sorted(ranked)[:self.args.entity_distractors]]

    def source_history(self, params: dict) -> list[dict]:
        tickers = params["tickers"] if "tickers" in params else [params["ticker"]]
        return [record for ticker in tickers for record in self.by_ticker[ticker]]

    # -- proposals ----------------------------------------------------------
    def proposal(self, level: int, attempt: int) -> dict:
        key = [DOMAIN, TEMPLATE_BY_LEVEL[level], attempt]
        if level == 1:
            anchor = stable_pick(self.evidence, *key, "anchor")
            if self.aliased(anchor["ticker"], anchor["firm"]):
                raise CandidateRejected("firm_alias_conflict")
            return {"ticker": anchor["ticker"], "firm": anchor["firm"], "report_date": anchor["date"], "cutoff": None}
        if level == 2:
            cutoff = date.fromordinal(self.first + stable_index(self.span, *key, "cutoff")).isoformat()
            if not self.multi_ticker_firms:
                raise CandidateRejected("no_multi_ticker_firm")
            firm = stable_pick(self.multi_ticker_firms, *key, "firm")
            covered = [ticker for ticker in sorted(self.tickers_by_firm[firm])
                       if self.by_pair[(firm, ticker)][0]["date"] <= cutoff and not self.aliased(ticker, firm)]
            if len(covered) < 2:
                raise CandidateRejected("no_second_ticker")
            first = stable_pick(covered, *key, "ticker_a")
            others = [ticker for ticker in covered if self.ciks[ticker] != self.ciks[first]]
            if not others:
                raise CandidateRejected("no_second_company")
            tickers = [first, stable_pick(others, *key, "ticker_b")]
            if hardness(self.args) == "hard" and any(row["date"] == cutoff for ticker in self.tickers_by_firm[firm]
                                                     for row in self.by_pair[(firm, ticker)]):
                raise CandidateRejected("cutoff_on_report_day")
            return {"firm": firm, "tickers": tickers, "cutoff": cutoff}
        anchor = stable_pick(self.evidence, *key, "anchor")
        ticker, end = anchor["ticker"], anchor["date"]
        if hardness(self.args) == "hard":  # the stated window end names no report
            end = (date.fromisoformat(end) + timedelta(days=1 + stable_index(MAX_WINDOW_END_SHIFT, *key, "end_shift"))).isoformat()
        start = (date.fromisoformat(end) - timedelta(days=stable_pick(QUESTION_WINDOW_DAYS, *key, "window"))).isoformat()
        if hardness(self.args) == "hard" and any(row["date"] in (start, end) for row in self.by_ticker[ticker]):
            raise CandidateRejected("window_on_report_day")
        if self.splits is not None and any(start < day <= end for day in self.splits.get(ticker, [])):
            raise CandidateRejected("split_in_window")
        firms = sorted({row["firm"] for row in self.by_ticker[ticker] if start <= row["date"] <= end})
        eligible = [firm for firm in firms if not self.aliased(ticker, firm)
                    and len({row["date"] for row in self.by_pair[(firm, ticker)] if start <= row["date"] <= end}) >= 2]
        if len(eligible) < 2:
            raise CandidateRejected("insufficient_temporal_coverage")
        return {"ticker": ticker, "firms": stable_sample(eligible, 2, *key, "firms"), "window_start": start,
                "window_end": end, "cutoff": None}

    # -- distractor pool ----------------------------------------------------
    def distractor_pool(self, level: int, params: dict, slots: list[dict]) -> list[tuple[dict, str, list[int]]]:
        """(record, type, candidate slots) for every rule-defined distractor of the question, before validity checks."""
        out, seen = [], {slot["evidence_id"] for slot in slots}
        key = [DOMAIN, level, stable_hash(params)]

        def add(record, kind, candidates):
            if record is not None and record["evidence_id"] not in seen:
                seen.add(record["evidence_id"])
                out.append((record, kind, candidates))

        def unique(rows, mode):
            try:
                return choose(rows, mode)
            except CandidateRejected:
                return None

        if level == 1:
            gold = slots[0]
            for record in self.by_pair[(gold["firm"], gold["ticker"])]:
                add(record, "date", [0])
            for record in self.by_ticker[gold["ticker"]]:
                if firm_key(record["firm"]) != firm_key(gold["firm"]):
                    add(record, "series", [0])
            for ticker in self.entity_tickers(gold["firm"], {gold["ticker"]}, ordinal(gold["date"]), key):
                for record in self.by_pair[(gold["firm"], ticker)]:
                    add(record, "entity", [0])
        elif level == 2:
            firm, cutoff = params["firm"], params["cutoff"]
            for index, ticker in enumerate(params["tickers"]):
                history = self.by_pair[(firm, ticker)]
                for record in history:
                    if record["date"] <= cutoff:
                        add(record, "date", [index])
                if self.args.include_post_cutoff:
                    add(unique([row for row in history if row["date"] > cutoff], "first"), "post_cutoff", [index])
                for record in self.by_ticker[ticker]:  # every other firm's reports as of the cutoff
                    if record["date"] <= cutoff and firm_key(record["firm"]) != firm_key(firm):
                        add(record, "series", [index])
            for ticker in self.entity_tickers(firm, set(params["tickers"]), ordinal(cutoff), key,
                                              rows_filter=lambda row: row["date"] <= cutoff):
                for record in self.by_pair[(firm, ticker)]:  # every report as of the cutoff
                    if record["date"] <= cutoff:
                        add(record, "entity", [0, 1])
        else:
            ticker, start, end = params["ticker"], params["window_start"], params["window_end"]

            def window(firm, symbol):
                return [row for row in self.by_pair[(firm, symbol)] if start <= row["date"] <= end]

            for index, firm in enumerate(params["firms"]):
                for row in window(firm, ticker):  # every inside report; pairs with whichever endpoint it flips
                    add(row, "date_inside", [2 * index, 2 * index + 1])
                history = self.by_pair[(firm, ticker)]
                add(unique([row for row in history if row["date"] < start], "last"), "date_boundary", [2 * index])
                add(unique([row for row in history if row["date"] > end], "first"), "date_boundary", [2 * index + 1])
            gold_keys = {firm_key(firm) for firm in params["firms"]}
            third = sorted({row["firm"] for row in self.by_ticker[ticker] if start <= row["date"] <= end
                            and firm_key(row["firm"]) not in gold_keys and not self.aliased(ticker, row["firm"])})
            for firm in sorted(third, key=lambda name: stable_hash(key + ["series", name]))[:self.args.series_distractors]:
                for row in window(firm, ticker):  # every report of the third firm in the window
                    add(row, "series", [0, 1, 2, 3])
            for index, firm in enumerate(params["firms"]):
                in_window = lambda row: start <= row["date"] <= end
                for symbol in self.entity_tickers(firm, {ticker}, ordinal(end), key + [index], rows_filter=in_window):
                    rows = window(firm, symbol)
                    first, last = unique(rows, "first"), unique(rows, "last")
                    if first is not None and last is not None and first["evidence_id"] != last["evidence_id"]:
                        add(first, "entity", [2 * index])
                        add(last, "entity", [2 * index + 1])
        return out

    def checked_pool(self, level: int, params: dict, slots: list[dict]) -> list[dict]:
        """Validity rules: the distractor's value differs from its paired gold; it pairs with the first candidate slot
        where swapping it in changes the answer, else the first slot whose value differs."""
        baseline, pool = decision(level, slots), []
        for record, kind, candidates in self.distractor_pool(level, params, slots):
            paired, flips = None, False
            for index in candidates:
                if slot_value(level, record) == slot_value(level, slots[index]):
                    continue
                swapped = list(slots)
                swapped[index] = record
                if decision(level, swapped) != baseline:
                    paired, flips = index, True
                    break
                if paired is None:
                    paired = index
            if paired is not None:
                pool.append({"record": record, "type": kind, "slot": paired, "flips": flips})
        return pool

    @staticmethod
    def facets(level: int, params: dict) -> list[str]:
        """Diversity keys capped per difficulty x size stratum when fills are chosen."""
        if level == 1:
            return [f"firm:{params['firm']}", f"ticker:{params['ticker']}"]
        if level == 2:
            return [f"firm:{params['firm']}"] + [f"ticker:{ticker}" for ticker in params["tickers"]]
        return [f"ticker:{params['ticker']}"] + [f"firm:{firm}" for firm in params["firms"]]

    def ladder(self, level: int, params: dict, slots: list[dict]) -> Ladder:
        hard = hardness(self.args) == "hard"
        return build_ladder(self.checked_pool(level, params, slots), [ordinal(slot["date"]) for slot in slots],
                            lambda record: ordinal(record["date"]), self.args.radii, len(slots), self.args.max_context_size,
                            hard_types=HARD_TYPES if hard else None,
                            required_types=REQUIRED_TRAPS.get(level) if hard else None)

    def context_problem(self, level: int, params: dict, contract: dict, gold_ids: list[str], rows: list[dict],
                        chosen: list[dict]) -> str | None:
        if not chosen:
            return "no_distractor"
        if not any(entry["flips"] for entry in chosen):
            return "no_flipping_distractor"
        try:
            if [row["evidence_id"] for row in resolve_slots(rows, level, params)] != gold_ids:
                return "context_gold_mismatch"
            if evaluate_golden_conditions(rows, contract) != set(gold_ids):
                return "context_contract_mismatch"
        except CandidateRejected as error:
            return str(error)
        return None

    def variant(self, level: int, params: dict, slots: list[dict], base_id: str, contract: dict, history: list[dict],
                ladder: Ladder, size: int, frozen: list) -> tuple[dict | None, str]:
        """The context of `size` on the ladder (anchor or fill), or None and the rejection reason."""
        gold_ids = [slot["evidence_id"] for slot in slots]
        chosen = ladder.chosen(size)
        rows = slots + [entry["record"] for entry in chosen]
        problem = self.context_problem(level, params, contract, gold_ids, rows, chosen)
        if problem:
            return None, problem
        diagnostics = {
            "variant": ladder.variant(size), "facets": self.facets(level, params), "hardness": hardness(self.args),
            "traps": sorted({entry["type"] for entry in chosen if entry["flips"] and entry["type"] in HARD_TYPES}),
            "distractor_types": {entry["record"]["evidence_id"]: entry["type"] for entry in chosen},
            "paired_gold": {entry["record"]["evidence_id"]: gold_ids[entry["slot"]] for entry in chosen},
            "flipping_ids": sorted(entry["record"]["evidence_id"] for entry in chosen if entry["flips"]),
            "post_cutoff_ids": sorted(entry["record"]["evidence_id"] for entry in chosen if entry["type"] == "post_cutoff"),
            "type_counts": dict(sorted(Counter(entry["type"] for entry in chosen).items())),
            "gold_slots": gold_ids, "source_history_count": len(history)}
        return make_example(
            example_id=f"{base_id}_{size}", base_id=base_id, domain=DOMAIN, difficulty=level,
            template_id=TEMPLATE_BY_LEVEL[level], entity_ciks=sorted({self.ciks[slot["ticker"]] for slot in slots}),
            question=question_text(level, params), cutoff=params["cutoff"] or self.data_end, context_size=size,
            gold_count=len(slots), gold_fraction=len(slots) / size, adjacency_radius_days=ladder.radius(size),
            evidence_list=stable_order([dict(row) for row in rows], lambda row: [base_id, size, row["evidence_id"]]),
            golden_evidence_ids=sorted(gold_ids),
            distractor_ids=sorted(entry["record"]["evidence_id"] for entry in chosen),
            parameters=frozen[0], golden_conditions=frozen[1], private_answer=frozen[2],
            snapshot_hash=self.snapshot, diagnostics=diagnostics), "accepted"

    def build_examples(self, level: int, params: dict, slots: list[dict], base_id: str, contract: dict, answer: dict,
                       history: list[dict], sink: ExampleSink | None = None,
                       target: StratumTarget | None = None) -> tuple[list[dict], list[dict]]:
        """Anchors (one per distinct radius size), then, with a sink and target, the planned fills."""
        ladder = self.ladder(level, params, slots)
        frozen = copy.deepcopy([params, contract, answer])  # one copy per family, shared by its variants
        family, neighborhoods = [], [dict(entry) for entry in ladder.neighborhoods]
        for outcome in neighborhoods:
            if outcome["reason"] == "pending":
                example, outcome["reason"] = self.variant(level, params, slots, base_id, contract, history, ladder,
                                                          outcome["context_size"], frozen)
                if example is not None:
                    family.append(example)
        if sink is not None and target is not None:
            def build(size):
                return self.variant(level, params, slots, base_id, contract, history, ladder, size, frozen)[0]
            fills = plan_fills(level=level, base_id=base_id, ladder=ladder,
                               taken=[example["context_size"] for example in family], facets=self.facets(level, params),
                               sink=sink, target=target, args=self.args, build=build)
            for example in fills:
                neighborhoods.append({"radius_days": example["adjacency_radius_days"],
                                      "context_size": example["context_size"], "reason": "accepted_fill"})
            family = sorted(family + fills, key=lambda example: example["context_size"])
        return family, neighborhoods

    def screen(self, level: int, params: dict) -> tuple[list[dict], list[dict], dict, dict]:
        """Resolve gold on the full history with both implementations; raises CandidateRejected."""
        tickers = params["tickers"] if level == 2 else [params["ticker"]]
        firms = params["firms"] if level == 3 else [params["firm"]]
        if any(self.aliased(ticker, firm) for ticker in tickers for firm in firms):
            raise CandidateRejected("firm_alias_conflict")
        history = self.source_history(params)
        slots = resolve_slots(history, level, params)
        if level > 1 and not margin_ok(scores(level, slots), self.args):
            raise CandidateRejected("margin_too_wide")
        contract = golden_conditions(level, params)
        require(evaluate_golden_conditions(history, contract) == {slot["evidence_id"] for slot in slots},
                "Source gold resolvers disagree")
        return history, slots, contract, private_answer(level, slots)

    def generate(self, audit_log: AuditLog, sink: ExampleSink) -> None:
        target, self.stopping = StratumTarget(self.args), {}
        for level in LEVELS:
            template_id, seen_effective = TEMPLATE_BY_LEVEL[level], set()
            tried = 0
            for attempt in range(self.args.max_candidates_per_level):
                if target.complete(sink, level) or target.stalled(sink, level, attempt):
                    break
                tried += 1
                if attempt and attempt % 10000 == 0:
                    LOG.info("L%d: %d candidates; %d examples; %d sizes below target", level, attempt,
                             sink.level_total(level), len(target.shortfalls(sink, level)))
                try:
                    params = self.proposal(level, attempt)
                    history, slots, contract, answer = self.screen(level, params)
                except CandidateRejected as error:
                    audit_log.count(level, template_id, str(error))
                    continue
                gold = sorted(slot["evidence_id"] for slot in slots)
                identity = {key: value for key, value in params.items() if key != "cutoff"}
                effective = stable_hash([template_id, identity, gold])
                if effective in seen_effective:
                    audit_log.count(level, template_id, "duplicate_effective_question")
                    continue
                seen_effective.add(effective)
                base_id = base_identifier(DOMAIN, self.snapshot, template_id, [identity, gold])
                family, neighborhoods = self.build_examples(level, params, slots, base_id, contract, answer, history,
                                                            sink=sink, target=target)
                if not family:
                    audit_log.outcome(level, template_id, attempt, neighborhoods, base_id=base_id)
                    continue
                sink.add_family(family)
                audit_log.add(level, template_id, attempt, "accepted", base_id=base_id, parameters=params,
                              neighborhoods=neighborhoods)
            self.stopping[f"L{level}"] = target.report(sink, level, tried, LOG)
            LOG.info("L%d final: %d examples", level, sink.level_total(level))

    def verify_example(self, row: dict) -> None:
        """Rebuilds the base question's ladder once (cached by base_id) and requires the variant of this context size
        (anchor or fill, decided by the rules) to equal the example field for field; both gold implementations are
        re-run on every context. Which fills were emitted depends on run order; what each fill contains does not."""
        verify_common_example(row, SCHEMA)
        level, params = row["difficulty"], row["parameters"]
        require(row["template_id"] == TEMPLATE_BY_LEVEL[level], "Template mismatch")
        cache = getattr(self, "_verified", None)
        if cache is None or cache[0] != row["base_id"]:
            history, slots, contract, answer = self.screen(level, params)
            cache = self._verified = (row["base_id"], (params, slots, history, self.ladder(level, params, slots),
                                      copy.deepcopy([params, contract, answer])), contract)
        params_, slots, history, ladder, frozen = cache[1]
        size = row["context_size"]
        require(ladder.min_size <= size <= ladder.max_size or size in ladder.anchors, "Context size not on the ladder")
        rebuilt, _ = self.variant(level, params_, slots, row["base_id"], cache[2], history, ladder, size, frozen)
        require(rebuilt is not None and rebuilt == row, "Example differs from its rule-defined rebuild")
        records = row["evidence_list"]
        require([item["evidence_id"] for item in resolve_slots(records, level, params)] == row["diagnostics"]["gold_slots"]
                and evaluate_golden_conditions(records, cache[2]) == set(row["golden_evidence_ids"]), "Context gold mismatch")

    def verify_all(self, examples: list[dict]) -> None:
        require(len({example["example_id"] for example in examples}) == len(examples), "Duplicate example IDs")
        families = FamilyChecker()
        for example in examples:
            self.verify_example(example)
            families.add(example, SCHEMA)
        families.verify()


POLICIES = {
    "proposal": "Proposal n of a level derives its anchor report, cutoff, firm, tickers and window from SHA-256 of "
                "(level, n); no random numbers. --max-candidates-per-level proposals are tried per level.",
    "cutoff": "L2: a hash-derived calendar day between the earliest and latest evidence dates. L1 and L3 state no "
              "as-of date; their cutoff field is the snapshot's last report date.",
    "distractors": "Each distractor pairs with one gold record and differs from it in one identity field (ticker or "
                   "firm) or only in date; its answer-relevant value differs from its paired gold; firm aliases "
                   "(names equal after removing case and punctuation) and share classes (same CIK) are excluded; the "
                   "context must resolve to the same gold; at least one distractor per context changes the answer "
                   "when swapped in for its paired gold. Types are recorded in diagnostics.distractor_types.",
    "hardness": "Hard: L2 cutoffs and L3 window edges fall on no report day; L2 contexts hold the firm's first report "
                "after the cutoff and L3 contexts a report just outside the window; every context holds an "
                "answer-flipping date-type distractor; hard distractors rank first within each radius ring.",
    "neighborhood": "Anchor: gold + every rule-defined distractor dated within radius days of a gold report, for each "
                    "radius. Fill: a prefix of the same distance-ranked ladder (see config.fills.ladder_policy).",
    "fills": "Fills target strata below --target-per-size; per-family budget, size spacing and per-stratum facet caps "
             "keep them diverse (see config.fills.fill_policy); balanced subsets rank anchors first.",
    "deduplication": "Duplicate effective questions (same template, parameters except cutoff, and gold) are rejected.",
    "context_size": "Anchors larger than max_context_size are rejected (context_too_large); a fill may trim the ladder "
                    "to any size up to max_context_size.",
    "revision_measure": "Revisions and changes are percentages of the earlier target, so they compare across stocks.",
    "splits": "L3 windows that contain a stock split of the ticker are rejected when broker_splits.json is present.",
}
LIMITATIONS = [
    "Report dates are not verified availability dates; targets are not split-adjusted (L3 windows spanning a split are rejected).",
    "Firm aliases are detected only when names match after removing case and punctuation; questions on aliased firms are rejected.",
    "Anchor sizes follow the data; fills even out the size distribution but are trims of an anchor's ladder, so "
    "context variants of one base question are not independent.",
    "Which fills are emitted depends on generation order (live stratum counts); each fill's content does not.",
    "Gold-centered contexts may reveal proximity cues; method neutrality is not guaranteed.",
]


# ---------------------------------------------------------------------------
# Self-tests
# ---------------------------------------------------------------------------
def fixture(evidence_id, day, firm="A", current=120.0, prior=100.0, ticker="TEST"):
    return dict(evidence_id=evidence_id, date=f"2020-01-{day:02d}", ticker=ticker, firm=firm,
                currentPriceTarget=current, priorPriceTarget=prior)


def synthetic_raw(count: int = 4000) -> list[dict]:
    rng, rows = DeterministicStream("broker-self-test-raw-v4"), []
    firms, tickers = ["Alpha", "Beta", "Gamma", "Delta", "Epsilon"], [f"T{index}" for index in range(1, 9)]
    for _ in range(count):
        ticker = rng.choice(tickers)
        prior = float(rng.randrange(50, 150))
        rows.append({"GradeDate": f"2020-{rng.randint(1, 12):02d}-{rng.randint(1, 28):02d}T{rng.randint(0, 23):02d}:00:00+00:00",
                     "ticker": ticker, "cik": f"{int(ticker[1:]):010d}", "Firm": rng.choice(firms),
                     "currentPriceTarget": prior + rng.choice([-20, -10, -5, 0, 5, 10, 25]), "priorPriceTarget": prior})
    return rows


def check_hard_rules(examples: list[dict], evidence: list[dict]) -> None:
    report_days = defaultdict(set)
    for row in evidence:
        report_days[row["ticker"]].add(row["date"])
    for example in examples:
        diagnostics, params = example["diagnostics"], example["parameters"]
        require(diagnostics["hardness"] == "hard" and diagnostics["traps"], "Hard context without a flipping hard trap")
        types = set(diagnostics["distractor_types"].values())
        require(REQUIRED_TRAPS.get(example["difficulty"], frozenset()) <= types, "Hard context without its required trap")
        if example["difficulty"] == 2:
            require(not any(row["date"] == params["cutoff"] and row["firm"] == params["firm"]
                            for row in example["evidence_list"]), "Hard cutoff falls on a report day")
        if example["difficulty"] == 3:
            require(not {params["window_start"], params["window_end"]} & report_days[params["ticker"]],
                    "Hard window edge falls on a report day")


def run_self_tests() -> None:
    checks = 0
    rows = [fixture("a1", 1, current=100), fixture("a2", 15, current=120), fixture("a3", 31, current=140),
            fixture("b1", 1, firm="B", current=100), fixture("b2", 15, firm="B", current=110),
            fixture("b3", 31, firm="B", current=120), fixture("o1", 20, ticker="OTHER", current=200, prior=100)]

    def check(level, params, expected=None, error=None):
        nonlocal checks
        for resolver in (lambda: [row["evidence_id"] for row in resolve_slots(rows_in, level, params)],
                         lambda: sorted(evaluate_golden_conditions(rows_in, golden_conditions(level, params)))):
            try:
                actual = resolver()
            except CandidateRejected as caught:
                require(str(caught) == error, f"L{level}: {caught} != {error}")
            else:
                require(error is None and sorted(actual) == sorted(expected), f"Wrong gold at L{level}: {actual}")
            checks += 1

    rows_in = rows
    check(1, {"ticker": "TEST", "firm": "A", "report_date": "2020-01-15", "cutoff": None}, ["a2"])
    check(2, {"firm": "A", "tickers": ["TEST", "OTHER"], "cutoff": "2020-01-20"}, ["a2", "o1"])
    check(3, {"ticker": "TEST", "firms": ["A", "B"], "window_start": "2020-01-01", "window_end": "2020-01-31",
              "cutoff": None}, ["a1", "a3", "b1", "b3"])
    rows_in = rows + [fixture("tie", 15)]
    check(1, {"ticker": "TEST", "firm": "A", "report_date": "2020-01-15", "cutoff": None}, error="ambiguous_same_day")
    rows_in = [fixture("x1", 1, current=110), fixture("y1", 1, ticker="OTHER", current=110)]
    check(2, {"firm": "A", "tickers": ["TEST", "OTHER"], "cutoff": "2020-01-31"}, error="tied_comparison")
    rows_in = [fixture("a1", 1, current=100), fixture("a2", 15, current=120), fixture("b1", 1, firm="B", current=200),
               fixture("b2", 15, firm="B", current=240)]
    check(3, {"ticker": "TEST", "firms": ["A", "B"], "window_start": "2020-01-01", "window_end": "2020-01-31",
              "cutoff": None}, error="tied_comparison")
    require(private_answer(3, resolve_slots(rows, 3, {"ticker": "TEST", "firms": ["A", "B"], "window_start": "2020-01-01",
                                                      "window_end": "2020-01-31", "cutoff": None}))["more_bullish_firm"] == "A",
            "Wrong L3 answer")
    require(private_answer(1, [rows[1]]) == {"currentPriceTarget": "120", "priorPriceTarget": "100", "revision_pct": "20",
                                             "stance": "raised"}, "Wrong L1 answer")
    require(firm_key("J.P. Morgan") == firm_key("JP Morgan") != firm_key("Morgan Stanley"), "Alias key changed")
    require(utc_day("2020-01-01T23:30:00-05:00") == "2020-01-02", "UTC date conversion failed")
    # Alias handling: an alias of the gold firm on the ticker rejects the question.
    evidence, audit, ciks = prepare_evidence(synthetic_raw(), 12)
    args = argparse.Namespace(radii=[0, 14, 180, 380, 750], max_candidates_per_level=60, max_context_size=60,
                              entity_distractors=DEFAULT_ENTITY_DISTRACTORS, series_distractors=DEFAULT_SERIES_DISTRACTORS,
                              include_post_cutoff=False, target_per_size=3, stall_attempts=0, filter_per_size=[3],
                              filter_min_size=5, filter_max_size=50, filter_size_step=1, max_fills_per_family=2,
                              fill_spacing=3, max_per_facet=2)
    aliased = list(evidence) + [dict(evidence[0], evidence_id="e_alias000000", firm=evidence[0]["firm"].upper() + ".")]
    engine = Benchmark(aliased, audit, ciks, {}, args)
    try:
        engine.screen(1, {"ticker": evidence[0]["ticker"], "firm": evidence[0]["firm"], "report_date": evidence[0]["date"],
                          "cutoff": None})
    except CandidateRejected as error:
        require(str(error) == "firm_alias_conflict", "Alias rejection changed")
    else:
        raise PipelineError("Alias of the gold firm was not rejected")
    # End-to-end mini generation, twice (determinism), with and without post-cutoff distractors.
    for mode, include_post in (("standard", False), ("standard", True), ("hard", True)):
        run_args = argparse.Namespace(**dict(vars(args), include_post_cutoff=include_post, hardness=mode, max_margin=0.0))
        engine = Benchmark(evidence, audit, ciks, {"T1": ["2020-06-15"]}, run_args)
        runs = []
        for _ in range(2):
            examples = []
            with tempfile.TemporaryDirectory() as directory:
                audit_log = AuditLog(Path(directory) / "audit.parquet")
                try:
                    engine.generate(audit_log, ExampleSink(SCHEMA, engine.verify_example, examples.append,
                                                           max_context_size=run_args.max_context_size))
                finally:
                    audit_log.close()
            runs.append(examples)
        require(stable_hash(runs[0]) == stable_hash(runs[1]), "Generation is not reproducible")
        examples = runs[0]
        by_level = Counter(example["difficulty"] for example in examples)
        require(all(by_level[level] for level in LEVELS), f"Mini generation missed a level: {dict(by_level)}")
        engine.verify_all(examples)
        for example in examples:
            types = example["diagnostics"]["distractor_types"]
            require(example["gold_count"] == {1: 1, 2: 2, 3: 4}[example["difficulty"]], "Gold count changed")
            require(example["diagnostics"]["flipping_ids"], "Context without an answer-flipping distractor")
            require(set(types) == set(example["distractor_ids"]), "Untyped distractor")
            require(include_post or "post_cutoff" not in types.values(), "Post-cutoff distractor without the flag")
            require(example["difficulty"] != 3 or example["parameters"]["ticker"] != "T1"
                    or not example["parameters"]["window_start"] < "2020-06-15" <= example["parameters"]["window_end"],
                    "Split window accepted")
        type_mix = Counter(kind for example in examples for kind in example["diagnostics"]["distractor_types"].values())
        check_fill_rules(examples, run_args)
        if mode == "hard":
            check_hard_rules(examples, evidence)
        require({"date", "series", "entity"} <= set(type_mix), f"Distractor types not exercised: {dict(type_mix)}")
        if include_post:
            require(type_mix["post_cutoff"], "Post-cutoff distractors not exercised")
        tampered = dict(examples[0], golden_evidence_ids=examples[0]["golden_evidence_ids"][:-1] or ["e_x"])
        try:
            engine.verify_example(tampered)
        except (PipelineError, CandidateRejected):
            pass
        else:
            raise PipelineError("Tampered gold was not detected")
    self_test_filter(LOG)
    LOG.info("Broker generator self-test passed: %d resolver checks; %d mini examples %s; distractor types %s",
             checks, len(examples), dict(sorted(by_level.items())), dict(sorted(type_mix.items())))


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    add_generator_arguments(parser, input_default=DEFAULT_PATHS["broker_revisions"],
                            output_default=DEFAULT_PATHS["broker_benchmark"], max_candidates=400000)
    parser.add_argument("--splits", type=Path, default=DEFAULT_PATHS["broker_splits"],
                        help="Stock-split archive from download_broker.py; L3 windows spanning a split are rejected "
                             "(skipped with a warning if the file is absent)")
    parser.add_argument("--include-post-cutoff", action="store_true",
                        help="Flagged variant: add each L2 firm's first report after the cutoff as a distractor")
    parser.add_argument("--entity-distractors", type=int, default=DEFAULT_ENTITY_DISTRACTORS,
                        help=f"Other tickers used for entity distractors (default: {DEFAULT_ENTITY_DISTRACTORS})")
    parser.add_argument("--series-distractors", type=int, default=DEFAULT_SERIES_DISTRACTORS,
                        help=f"Third firms used for L3 series distractors (default: {DEFAULT_SERIES_DISTRACTORS})")
    parser.add_argument("--skip-preflight", action="store_true",
                        help="Skip the ~2-minute rule self-test that runs before generation")
    args = parser.parse_args()
    setup_logging(args.log_level)
    if args.self_test:
        run_self_tests()
        return 0
    if args.skip_preflight:
        LOG.warning("Preflight self-test skipped (--skip-preflight)")
    else:
        with quiet(LOG):  # preflight: rule checks are cheap insurance before an hours-long generation
            run_self_tests()
        LOG.info("Preflight self-test passed")
    validate_generator_args(parser, args)
    if args.entity_distractors < 0 or args.series_distractors < 0:
        parser.error("--entity-distractors and --series-distractors must be nonnegative")
    check_parquet_support()
    source_path, output = args.input.resolve(), args.output.resolve()
    subsets = filtered_paths(output, args)
    protected = {output, audit_path_for(output), metadata_path_for(output)} | set(subsets) | {metadata_path_for(path) for path in subsets}
    require(source_path not in protected, "Input and outputs must differ")
    with exclusive_lock(output):
        for path in [output] + subsets:
            check_output(path, args.overwrite)
        with open_raw_input(source_path, "broker_revisions", args.allow_partial, LOG) as reader:
            evidence, source_audit, ciks = prepare_evidence(reader, args.id_width)
            source = reference(reader)
        splits, splits_source = load_splits(args.splits, args.allow_partial)
        if splits is None:
            LOG.warning("No split archive at %s: L3 windows are not checked for stock splits", args.splits)
        LOG.info("Source audit: %s", json.dumps(source_audit, sort_keys=True))
        engine = Benchmark(evidence, source_audit, ciks, splits, args)
        audit = AuditLog(audit_path_for(output))
        writer = ParquetSpoolWriter(output, BENCHMARK_CODEC)
        try:
            sink = ExampleSink(SCHEMA, engine.verify_example, writer.add, max_context_size=args.max_context_size)
            engine.generate(audit, sink)
            require(sink.total, "No valid questions generated")
            config = generator_config(args, question_window_days=list(QUESTION_WINDOW_DAYS), templates=TEMPLATES,
                                      include_post_cutoff=args.include_post_cutoff,
                                      entity_distractors=args.entity_distractors,
                                      series_distractors=args.series_distractors, preamble=PREAMBLE)
            metadata = benchmark_metadata(domain=DOMAIN, script=__file__, generator_version=GENERATOR_VERSION, config=config,
                                          sink=sink, source=dict(source, splits=splits_source),
                                          source_audit=source_audit, snapshot_hash=engine.snapshot, output=output,
                                          limitations=LIMITATIONS, policies=dict(POLICIES, source_prefilter=SOURCE_POLICY))
            metadata["stopping"] = engine.stopping
            code = publish_benchmark(output=output, audit=audit, examples=writer, metadata=metadata,
                                     check=lambda example: verify_common_example(example, SCHEMA, args.max_context_size),
                                     logger=LOG)
        finally:
            writer.close()
            audit.close()
        # The full benchmark is published first; each balanced subset is filtered from that file.
        filter_all(source=output, args=args, script=__file__, logger=LOG)
        return code


if __name__ == "__main__":
    run_main(main, LOG)
