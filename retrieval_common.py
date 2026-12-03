#!/usr/bin/env python3
"""Shared harness for the retrieval benchmarks (run_knowledge_graph_benchmark.py, run_mcp_benchmark.py).

One definition of: CLI flags, example selection, the vLLM backend and CPU fake backend,
the append-only journal with fingerprinted resume, output parsing, scoring, the result
record, summaries, and the run-directory layout:

    artifacts/results/<benchmark>/<method>/<split>[_perlevelN][_fake]/
        run.log            log of every session
        journal.jsonl      append-only events: header, runtime, batch, stage (raw model I/O), result, fatal, session_timing (per-session elapsed wall time)
        run_metadata.json  configuration, fingerprint, environment, status
        results.json       fam-envelope-v1 kind=retrieval_results, one record per (example, condition)
        results.csv        flat view of results.json
        summary.json/.csv  accuracy, P/R/F1, tokens, latency by condition x {overall, difficulty,
                           context size, template}, plus a paired comparison of the two conditions

Scoring (identical for every method): predictions are deduplicated in order;
exact_match = predicted set equals gold set; strict_match additionally requires no
duplicate and no unknown IDs; unknown IDs are counted as extra (never a crash); a
failed pipeline scores 0. Input-validation failures are excluded from denominators
and reported separately. Engine latency comes only from vLLM request metrics; batch
wall time is reported per batch and NEVER divided into per-request latency.
"""
from __future__ import annotations

import argparse
import copy
import csv
from dataclasses import dataclass, field
from importlib import metadata as importlib_metadata
import json
import logging
import math
import os
from pathlib import Path
import platform
import re
import signal
import statistics
import sys
import tempfile
import time
from typing import Any, Callable
import uuid

from pipeline_common import (ARTIFACTS_DIR, EVIDENCE_SCHEMAS, EXIT_ERROR, LEVELS,
                             EXIT_INTERRUPTED, EXIT_OK, PipelineError,
                             add_common_arguments, atomic_write_json, exclusive_lock, file_sha256, open_benchmark, read_envelope,
                             require, setup_logging, stable_hash, utc_now, validate_evidence_row,
                             validate_evidence_schema, write_envelope)

DEFAULT_SEED = 42
DEFAULT_MODEL = "Qwen/Qwen3.5-4B"
DEFAULT_REVISION = "851bf6e806efd8d0a36b00ddf55e13ccb7b8cd0a"
DEFAULT_INPUT = ARTIFACTS_DIR / "benchmarks" / "edgar.filtered10.parquet"  # sidecar: edgar.filtered10.metadata.parquet (generators also write filtered20/30)
# Display label -> official Hugging Face repository. --model accepts either form (or any other ID / local dir).
MODEL_NAMES = {
    "Gemma 4 (E4B)": "google/gemma-4-E4B-it",
    "Gemma 4 (12B)": "google/gemma-4-12B-it",
    "Gemma 4 (26B-A4B)": "google/gemma-4-26B-A4B-it",
    "Qwen3.5 (4B)": "Qwen/Qwen3.5-4B",
    "Qwen3.5 (9B)": "Qwen/Qwen3.5-9B",
    "Qwen3.5 (27B)": "Qwen/Qwen3.5-27B",
    "Phi 4-mini (3.8B)": "microsoft/Phi-4-mini-instruct",
    "Phi 4 (14B)": "microsoft/phi-4",
}
# Pinned default revisions apply ONLY to their own model; every other model defaults to "main",
# which VLLMBackend resolves to a commit SHA at load time and records as resolved_revision.
PINNED_REVISIONS = {DEFAULT_MODEL: DEFAULT_REVISION}
LATENCY_MODES = ("auto", "engine", "serial")
SQL_OUTCOMES = ("invalid_code", "policy_rejected", "execution_error", "invalid_result_shape", "valid_correct", "valid_incorrect")
OUTPUT_ERROR_KINDS = ("invalid_json", "invalid_shape", "unfinished_reasoning", "other")
# --thinking is accepted only for model families whose reasoning delimiter final_answer_text parses
# (Qwen3/Qwen3.5 emit <think>...</think>). Gemma 4 uses channel markers, not </think>; no verified parser
# for it is implemented, so --thinking is rejected for it and every other family (non-thinking works).
THINKING_MODEL_PATTERNS = {"qwen-think-tags": re.compile(r"(?i)(^|/)qwen3")}


def thinking_policy(model: str) -> str | None:
    """Name of the reasoning-output parser for this model, or None when --thinking is unsupported."""
    name = Path(model).name if Path(model).is_dir() else model
    return next((policy for policy, pattern in THINKING_MODEL_PATTERNS.items() if pattern.search(name)), None)


# Generation-error policy: a task whose stage ended in generation_error gets a final result row
# (status generation_error, scored as a failure) exactly like any other outcome, and resume keeps it.
# Only --retry-generation-errors (explicit opt-in, recorded in run metadata) re-runs those tasks, and
# only them: ok/invalid/truncated outputs are never regenerated, so trials cannot be cherry-picked.
REPORTING_ONLY_ARGS = {"confidence_level", "bootstrap_samples", "input_cost_per_million", "output_cost_per_million",
                       "compute_cost_per_hour"}
STATUSES = ("ok", "input_error", "context_overflow", "truncated", "generation_error", "invalid_output", "execution_error")
LIMITATIONS = [
    "Accuracy is exact evidence-ID set equality; see strict_match for duplicate/unknown-ID-free answers.",
    "Partial runs cover completed results only; compare completed_results with expected_results.",
    "Concurrent batching makes request latency include scheduler queueing; it is not isolated sequential latency.",
    "Latency is never estimated from batch wall time. --latency-mode auto (default) always runs serial timed "
    "requests because vLLM request metrics are not guaranteed per request; --latency-mode engine batches for "
    "throughput and leaves latency null (latency_source=engine_metrics_missing) for any request without metrics. "
    "Token counts are only those observed.",
    "latency_source labels each request: vllm_request_metrics (engine arrival->finish) or serial_wall_clock "
    "(one request per generate() call, timed by the harness; isolated latency at the cost of throughput).",
    "Confidence intervals are percentile cluster bootstraps over base_id (context variants of one base are correlated).",
    "Retrieval methods see only pipeline_common.retriever_payload(); gold and private answers never enter prompts.",
]


class EngineFailure(RuntimeError):
    """The inference engine failed for every request in a batch; stop and resume later."""


class Terminated(Exception):
    pass


# ---------------------------------------------------------------------------
# CLI
# ---------------------------------------------------------------------------
def resolve_model_name(name: str) -> str:
    """Dictionary label (exact or case-insensitive) or known ID -> Hugging Face ID; anything else passes through."""
    name = name.strip()
    if name in MODEL_NAMES:
        return MODEL_NAMES[name]
    folded = {label.casefold(): model for label, model in MODEL_NAMES.items()}
    return folded.get(name.casefold(), name)


def default_revision(model: str) -> str:
    return PINNED_REVISIONS.get(model, "main")


def add_benchmark_arguments(parser: argparse.ArgumentParser) -> None:
    parser.add_argument("--input", type=Path, default=DEFAULT_INPUT,
                        help=f"Parquet benchmark with metadata sidecar, or legacy JSON; default: {DEFAULT_INPUT}")
    parser.add_argument("--run-dir", type=Path, help="Default: artifacts/results/<benchmark>/<method>/<split>[_perlevelN]")
    parser.add_argument("--resume", action="store_true", help="Continue the run in --run-dir; configuration must be identical")
    parser.add_argument("--split", choices=["train", "dev", "test", "all"], default="all",
                        help="Default: all; named splits require explicit split labels in the input")
    parser.add_argument("--per-level", type=int, help="Balanced sample: N distinct base questions per difficulty")
    parser.add_argument("--smoke-test", action="store_true", help="Shortcut for --per-level 4 (12 examples across all 3 levels)")
    parser.add_argument("--seed", type=int, default=DEFAULT_SEED, help="Generation (sampling) seed")
    parser.add_argument("--split-seed", type=int, default=DEFAULT_SEED,
                        help="Example-selection seed for --per-level sampling; independent of --seed so changing the "
                             "generation seed keeps the same examples")
    parser.add_argument("--backend", choices=["vllm", "fake"], default="vllm",
                        help="'fake' is a CPU harness check with meaningless scores")
    parser.add_argument("--model", default=DEFAULT_MODEL,
                        help="Model under test: a label (" + "; ".join(f"{label!r}" for label in MODEL_NAMES)
                        + f"), a Hugging Face model ID, or a local model directory (default: {DEFAULT_MODEL})")
    parser.add_argument("--revision", help="Hugging Face revision; models in PINNED_REVISIONS use their pinned SHA, others "
                                           "use main, resolved to a commit SHA at load time")
    parser.add_argument("--dtype", default="bfloat16")
    parser.add_argument("--tensor-parallel-size", type=int, default=1)
    parser.add_argument("--gpu-memory-utilization", type=float, default=0.85)
    parser.add_argument("--max-model-len", type=int, default=16384)
    parser.add_argument("--max-num-seqs", type=int, default=32, help="Concurrent sequences in the engine")
    parser.add_argument("--batch-size", type=int, default=32, help="(example, condition) tasks per batch")
    parser.add_argument("--max-tokens", type=int, default=2048, help="Output budget of the final retrieval stage")
    parser.add_argument("--temperature", type=float, default=0.0)
    parser.add_argument("--thinking", action="store_true",
                        help="Enable thinking mode identically in all conditions; only for models with a supported "
                             "reasoning parser (Qwen3/Qwen3.5 </think>); rejected otherwise")
    parser.add_argument("--retry-generation-errors", action="store_true",
                        help="Opt-in, with --resume: re-run only tasks whose result is generation_error (engine "
                             "failures). Default keeps them as final failures; other outputs are never retried")
    parser.add_argument("--enforce-eager", action="store_true", help="Disable CUDA graphs")
    parser.add_argument("--prefix-caching", action="store_true", help="Enable vLLM prefix caching (off by default for comparable timing)")
    parser.add_argument("--latency-mode", choices=LATENCY_MODES, default="auto",
                        help="auto (default) = serial: one timed request at a time, so every successful request has a measured "
                             "latency (engine metrics when reported, else harness wall clock), at lower throughput; "
                             "engine: batched for throughput, latency null and labelled when metrics are missing")
    parser.add_argument("--confidence-level", type=float, default=0.95, help="Bootstrap confidence level (default 0.95)")
    parser.add_argument("--bootstrap-samples", type=int, default=1000,
                        help="Cluster-bootstrap resamples over base_id; 0 disables intervals (default 1000)")
    parser.add_argument("--input-cost-per-million", type=float, help="USD per 1M input tokens (cost stays null if unset)")
    parser.add_argument("--output-cost-per-million", type=float, help="USD per 1M output tokens (cost stays null if unset)")
    parser.add_argument("--compute-cost-per-hour", type=float, help="USD per hour of generation wall time (null if unset)")
    add_common_arguments(parser, overwrite=False)


def validate_benchmark_args(parser: argparse.ArgumentParser, args: argparse.Namespace) -> None:
    if not args.self_test and args.input is None:
        parser.error("--input is required")
    args.model = args.model.strip()
    if not args.model:
        parser.error("--model must be a nonempty Hugging Face model ID or local model directory")
    args.model = resolve_model_name(args.model)
    if args.revision is None:
        args.revision = default_revision(args.model)
    else:
        args.revision = args.revision.strip()
        if not args.revision:
            parser.error("--revision must be a nonempty revision name or commit SHA")
    if args.thinking and thinking_policy(args.model) is None:
        parser.error(f"--thinking is not supported for {args.model}: only Qwen3/Qwen3.5 <think>...</think> output is "
                     "parsed (Gemma 4 uses channel markers, which this harness does not parse); run without --thinking")
    if args.smoke_test:
        if args.per_level is not None and args.per_level != 4:
            parser.error("--smoke-test conflicts with --per-level (requires 4)")
        args.per_level = 4
    for name in ("tensor_parallel_size", "max_model_len", "max_num_seqs", "batch_size", "max_tokens"):
        if getattr(args, name) < 1:
            parser.error(f"--{name.replace('_', '-')} must be positive")
    if args.per_level is not None and args.per_level < 1:
        parser.error("--per-level must be positive")
    if not 0 < args.gpu_memory_utilization < 1:
        parser.error("--gpu-memory-utilization must be between 0 and 1")
    if not math.isfinite(args.temperature) or args.temperature < 0:
        parser.error("--temperature must be finite and nonnegative")
    if not 0 < args.confidence_level < 1:
        parser.error("--confidence-level must be between 0 and 1")
    if args.bootstrap_samples < 0:
        parser.error("--bootstrap-samples must be nonnegative")
    for name in ("input_cost_per_million", "output_cost_per_million", "compute_cost_per_hour"):
        value = getattr(args, name)
        if value is not None and (not math.isfinite(value) or value < 0):
            parser.error(f"--{name.replace('_', '-')} must be finite and nonnegative")
    if getattr(args, "retry_generation_errors", False) and not args.resume:
        parser.error("--retry-generation-errors only applies with --resume")
    if args.resume and args.run_dir is None and args.input is None:
        parser.error("--resume needs the same --input (and --run-dir if one was given)")


# ---------------------------------------------------------------------------
# Benchmark loading and selection
# ---------------------------------------------------------------------------
@dataclass
class Benchmark:
    path: Path
    file_sha256: str
    metadata: dict
    schema: dict
    domain: str
    examples: list[dict]
    selection: dict


def load_benchmark(path: Path, split: str, per_level: int | None, seed: int, logger: logging.Logger) -> Benchmark:
    """Two streaming passes: select by lightweight fields, then load only selected examples."""
    light, seen = [], set()
    with open_benchmark(path) as (metadata, rows):
        schema = validate_evidence_schema(metadata.get("evidence_schema"))
        domain = metadata.get("domain")
        require(domain in EVIDENCE_SCHEMAS, f"Unknown benchmark domain {domain!r}")
        for index, example in enumerate(rows):
            require(isinstance(example, dict), f"examples[{index}] is not an object")
            identifier = example.get("example_id")
            require(isinstance(identifier, str) and identifier not in seen, f"Missing or duplicate example_id at {index}")
            seen.add(identifier)
            light.append((index, identifier, example.get("base_id"), example.get("difficulty"),
                          example.get("template_id"), example.get("context_size"), example.get("split")))
    if metadata.get("complete") is False:
        logger.warning("Benchmark metadata explicitly reports complete=false")
    available = {}
    for row in light:
        available[row[6]] = available.get(row[6], 0) + 1
    if split != "all":
        require(all(row[6] is not None for row in light),
                "Benchmark has examples without split labels; use --split all (no split is inferred)")
    pool = [row for row in light if split == "all" or row[6] == split]
    require(pool, f"No examples in split {split!r}")
    if per_level is None:
        chosen = {row[0] for row in pool}
        policy = f"all examples in split {split}"
    else:
        chosen = set()
        for level in sorted({row[3] for row in pool}):
            families: dict[str, dict[str, list]] = {}
            for row in pool:
                if row[3] == level:
                    families.setdefault(row[4], {}).setdefault(row[2], []).append(row)
            queues = {template: sorted(bases, key=lambda base: stable_hash([seed, "base", base]))
                      for template, bases in families.items()}
            used_sizes: dict[int, int] = {}
            picked = 0
            while picked < per_level:
                progressed = False
                for template in sorted(queues):
                    if picked == per_level or not queues[template]:
                        continue
                    variants = families[template][queues[template].pop(0)]
                    fewest = min(used_sizes.get(row[5], 0) for row in variants)
                    variant = min((row for row in variants if used_sizes.get(row[5], 0) == fewest),
                                  key=lambda row: stable_hash([seed, "variant", row[1]]))
                    chosen.add(variant[0])
                    used_sizes[variant[5]] = used_sizes.get(variant[5], 0) + 1
                    picked += 1
                    progressed = True
                require(progressed, f"Only {picked} distinct base questions at difficulty {level}; lower --per-level")
        policy = (f"{per_level} distinct base questions per difficulty from split {split}: templates in rotation, bases "
                  "hash-ranked by seed, one context variant per base balancing context sizes")
    examples = []
    with open_benchmark(path) as (second_metadata, rows):
        require(metadata == second_metadata, "Benchmark metadata changed during selection")
        for index, example in enumerate(rows):
            if index in chosen:
                examples.append(example)
    selection = {"split": split, "per_level": per_level, "seed": seed, "split_seed": seed, "policy": policy,
                 "selected_examples": len(examples), "available_by_split": available}
    return Benchmark(path, file_sha256(path), metadata, schema, domain, examples, selection)


def validate_example(example: dict, schema: dict) -> None:
    require(isinstance(example.get("question"), str) and example["question"].strip(), "Question must be a nonempty string")
    evidence, gold = example.get("evidence_list"), example.get("golden_evidence_ids")
    require(isinstance(evidence, list) and evidence and isinstance(gold, list), "evidence_list/golden_evidence_ids must be arrays")
    ids = set()
    for row in evidence:
        validate_evidence_row(row, schema)
        require(row[schema["id_field"]] not in ids, "Duplicate evidence_id")
        ids.add(row[schema["id_field"]])
    require(all(isinstance(value, str) for value in gold) and len(gold) == len(set(gold)) and set(gold) <= ids,
            "Gold IDs must be unique members of the evidence list")


# ---------------------------------------------------------------------------
# Output parsing and scoring
# ---------------------------------------------------------------------------
FENCE = re.compile(r"```[A-Za-z0-9_-]*[ \t]*\n?([\s\S]*?)\s*```")


def final_answer_text(raw: str, thinking: bool) -> tuple[str, bool]:
    """Text after the last </think>; one wrapping Markdown fence is format noise and is removed (and recorded)."""
    text = raw.strip()
    if "</think>" in text:
        text = text.rsplit("</think>", 1)[1].strip()
    elif thinking or "<think>" in text:
        raise ValueError("No completed final answer after reasoning")
    match = FENCE.fullmatch(text)
    if match:
        return match.group(1).strip(), True
    return text, False


def strict_json(text: str) -> Any:
    def reject_constant(value):
        raise ValueError("Non-JSON numeric constant: " + value)

    def unique_keys(pairs):
        result = {}
        for key, value in pairs:
            if key in result:
                raise ValueError("Duplicate JSON key: " + key)
            result[key] = value
        return result
    return json.loads(text, parse_constant=reject_constant, object_pairs_hook=unique_keys)


def parse_id_list(text: str) -> list[str]:
    value = strict_json(text)
    if not isinstance(value, list) or not all(isinstance(item, str) for item in value):
        raise ValueError("Expected a JSON list of evidence_id strings")
    return value


def classify_output_error(error: dict | None) -> str | None:
    """invalid_json (JSON syntax / strict-JSON violation), invalid_shape, unfinished_reasoning, other."""
    if not error:
        return None
    kind, message = error.get("type"), str(error.get("message") or "")
    if kind == "JSONDecodeError" or message.startswith(("Non-JSON numeric constant", "Duplicate JSON key")):
        return "invalid_json"
    if message.startswith("No completed final answer after reasoning"):
        return "unfinished_reasoning"
    if message.startswith("Expected a JSON list"):
        return "invalid_shape"
    return "other"


def score_predictions(predicted: list[str], gold: list[str], supplied: list[str], success: bool) -> dict:
    predicted = predicted if success else []
    actual, gold_set, supplied_set = set(predicted), set(gold), set(supplied)
    hits = len(actual & gold_set)
    precision = hits / len(actual) if actual else float(not gold_set)
    recall = hits / len(gold_set) if gold_set else 1.0
    duplicates, invalid = len(predicted) - len(actual), sorted(actual - supplied_set)
    exact = bool(success and actual == gold_set)
    return {"exact_match": exact, "strict_match": exact and duplicates == 0 and not invalid,
            "precision": precision if success else 0.0, "recall": recall if success else 0.0,
            "f1": 2 * precision * recall / (precision + recall) if success and precision + recall else 0.0,
            "predicted_count": len(actual), "gold_count": len(gold_set), "missed_ids": sorted(gold_set - actual),
            "extra_ids": sorted(actual - gold_set), "invalid_ids": invalid, "duplicate_count": duplicates}


# ---------------------------------------------------------------------------
# Backends
# ---------------------------------------------------------------------------
def new_stage() -> dict:
    return {"status": None, "invoked": False, "input_tokens": None, "output_tokens": None, "finish_reason": None,
            "engine_latency_seconds": None, "raw_output": None, "error": None}


def request_latency(response) -> float | None:
    timing = getattr(response, "metrics", None)
    arrival, finished = getattr(timing, "arrival_time", None), getattr(timing, "finished_time", None)
    if all(isinstance(value, (int, float)) and math.isfinite(value) for value in (arrival, finished)) and finished >= arrival:
        return finished - arrival
    return None


class VLLMBackend:
    """One in-process engine; whole batches are submitted and continuously batched on the GPU(s)."""

    def __init__(self, args: argparse.Namespace, logger: logging.Logger):
        os.environ.setdefault("VLLM_WORKER_MULTIPROC_METHOD", "spawn")
        try:
            import torch
            from vllm import LLM, SamplingParams
        except ImportError as error:
            raise PipelineError(f"vLLM/torch not importable ({error}); pip install -r requirements-gpu.txt") from error
        if not torch.cuda.is_available() or torch.cuda.device_count() < args.tensor_parallel_size:
            raise PipelineError("Insufficient CUDA devices for the requested tensor parallelism")
        self.args, self.logger = args, logger
        started = time.perf_counter()
        if Path(args.model).is_dir():
            revision, self.resolved_revision = None, "local-directory-not-content-hashed"
        else:
            try:
                from huggingface_hub import HfApi
                revision = self.resolved_revision = HfApi().model_info(args.model, revision=args.revision, timeout=30).sha
            except Exception as error:  # noqa: BLE001
                if not re.fullmatch(r"[0-9a-f]{40}", args.revision):
                    raise PipelineError(f"Cannot resolve revision {args.revision!r} ({error}); pass a full commit SHA") from error
                logger.warning("Hugging Face lookup failed (%s); using pinned revision %s from cache", error, args.revision)
                revision = self.resolved_revision = args.revision
        kwargs = dict(model=args.model, revision=revision, tokenizer_revision=revision, trust_remote_code=False,
                      dtype=args.dtype, seed=args.seed, tensor_parallel_size=args.tensor_parallel_size,
                      gpu_memory_utilization=args.gpu_memory_utilization, max_model_len=args.max_model_len,
                      max_num_seqs=args.max_num_seqs, enforce_eager=args.enforce_eager,
                      enable_prefix_caching=args.prefix_caching, generation_config="vllm",
                      limit_mm_per_prompt={"image": 0, "video": 0}, disable_log_stats=False)
        for _ in range(4):
            try:
                self.engine = LLM(**kwargs)
                break
            except TypeError as error:
                optional = [key for key in ("limit_mm_per_prompt", "generation_config", "disable_log_stats")
                            if key in str(error) and key in kwargs]
                if not optional:
                    raise
                logger.warning("This vLLM version rejects %s; retrying without it", optional[0])
                kwargs.pop(optional[0])
        self.SamplingParams = SamplingParams
        self.tokenizer = self.engine.get_tokenizer()
        self.info = {
            "backend": "vllm", "model": args.model, "requested_revision": args.revision,
            "resolved_revision": self.resolved_revision, "engine_kwargs": {key: value for key, value in kwargs.items()},
            "load_seconds": time.perf_counter() - started,
            "hardware": [{"name": torch.cuda.get_device_name(index),
                          "total_vram_gib": round(torch.cuda.get_device_properties(index).total_memory / 2**30, 2)}
                         for index in range(torch.cuda.device_count())],
            "cuda_visible_devices": os.environ.get("CUDA_VISIBLE_DEVICES"),
            "versions": {name: _version(name) for name in ("vllm", "torch", "transformers", "huggingface-hub", "PyYAML")},
            "request_latency_source": "RequestOutput.metrics.finished_time - arrival_time; null when unavailable",
        }
        warmup = self._prompt_ids([{"role": "user", "content": "Reply with []"}])
        started = time.perf_counter()
        response = self._run([warmup], 8)[0]
        self.info.update(warmup_seconds=time.perf_counter() - started, warmup_input_tokens=len(response.prompt_token_ids),
                         warmup_output_tokens=len(response.outputs[0].token_ids) if response.outputs else None)
        requested = getattr(args, "latency_mode", "auto")
        metrics_available = request_latency(response) is not None
        # auto is always serial: a warmup that reports metrics does not guarantee every later request will
        # (vLLM may omit RequestOutput.metrics per request/version), and a batched request without metrics can
        # only be measured by regenerating it or by dividing batch wall time, both of which are disallowed.
        self.latency_mode = "batched" if requested == "engine" else "serial"
        self.info.update(latency_mode_requested=requested, engine_request_metrics_available=metrics_available,
                         latency_mode=self.latency_mode, latency_tradeoff=(
                             "serial: each request runs alone, so latency is isolated per request but throughput "
                             "(responses_per_second) is far below batched serving" if self.latency_mode == "serial" else
                             "batched: latency from engine request metrics includes scheduler queueing; requests "
                             "without metrics keep null latency (latency_source=engine_metrics_missing)"))
        if requested == "auto":
            logger.info("latency-mode auto: serial timed requests (metrics %s at warmup)",
                        "reported" if metrics_available else "absent")

    def _prompt_ids(self, messages: list[dict]) -> list[int]:
        ids = self.tokenizer.apply_chat_template(messages, tokenize=True, add_generation_prompt=True,
                                                 enable_thinking=self.args.thinking)
        if hasattr(ids, "keys"):
            ids = ids["input_ids"]
        return list(ids)

    def _run(self, prompts: list[list[int]], max_tokens: int):
        params = self.SamplingParams(temperature=self.args.temperature, max_tokens=max_tokens, seed=self.args.seed)
        return self.engine.generate([{"prompt_token_ids": ids} for ids in prompts], params, use_tqdm=False)

    @staticmethod
    def _fill(stage: dict, response, wall_seconds: float | None = None) -> None:
        """Engine metrics when reported; otherwise the harness wall time of a single-request call, if given."""
        latency, source = request_latency(response), "vllm_request_metrics"
        if latency is None:
            latency, source = ((wall_seconds, "serial_wall_clock") if wall_seconds is not None
                               else (None, "engine_metrics_missing"))
        stage.update(invoked=True, engine_latency_seconds=latency, latency_source=source,
                     input_tokens=len(response.prompt_token_ids) if response.prompt_token_ids is not None else None)
        if not response.outputs:
            stage.update(status="generation_error", error={"type": "EmptyCompletion", "message": "No completion returned"})
            return
        completion = response.outputs[0]
        stage.update(output_tokens=len(completion.token_ids), raw_output=completion.text,
                     finish_reason=completion.finish_reason,
                     status="truncated" if completion.finish_reason == "length" else "ok")

    @staticmethod
    def _clear_cuda() -> None:
        try:
            import torch
            torch.cuda.empty_cache()
        except Exception:  # noqa: BLE001
            pass

    def generate(self, messages_list: list[list[dict]], max_tokens: int) -> tuple[list[dict], dict]:
        stages, runnable = [new_stage() for _ in messages_list], []
        for index, messages in enumerate(messages_list):
            try:
                ids = self._prompt_ids(messages)
            except Exception as error:  # noqa: BLE001
                stages[index].update(status="generation_error", error={"type": type(error).__name__, "message": f"Tokenization failed: {error}"})
                continue
            stages[index]["prepared_input_tokens"] = len(ids)
            if len(ids) + max_tokens > self.args.max_model_len:
                stages[index].update(status="context_overflow", error={
                    "type": "ContextOverflow",
                    "message": f"{len(ids)} prompt + {max_tokens} output tokens > max_model_len {self.args.max_model_len}; no truncation"})
            else:
                runnable.append((index, ids))
        serial = getattr(self, "latency_mode", "batched") == "serial"
        info = {"requested": len(messages_list), "submitted": len(runnable), "mode": "serial" if serial else "batched",
                "error": None}
        started = time.perf_counter()
        if runnable and serial:
            failures = 0
            for index, ids in runnable:
                try:
                    single_started = time.perf_counter()
                    response = self._run([ids], max_tokens)[0]
                    self._fill(stages[index], response, time.perf_counter() - single_started)
                except Exception as single:  # noqa: BLE001
                    failures += 1
                    stages[index].update(status="generation_error", invoked=True,
                                         error={"type": type(single).__name__, "message": str(single)})
                    self._clear_cuda()
            if failures == len(runnable):
                raise EngineFailure("Every request failed individually; the engine is likely unusable")
        elif runnable:
            try:
                responses = self._run([ids for _, ids in runnable], max_tokens)
                require(len(responses) == len(runnable), "vLLM returned an unexpected number of responses")
                for (index, _), response in zip(runnable, responses):
                    self._fill(stages[index], response)
                missing = sum(stages[index]["latency_source"] == "engine_metrics_missing" for index, _ in runnable)
                info["latency_missing"] = missing
                if missing:
                    self.logger.warning("%d/%d batched requests had no vLLM request metrics; their latency is null "
                                        "(use --latency-mode auto/serial for measured latency)", missing, len(runnable))
            except Exception as error:  # noqa: BLE001 - isolate one bad request (or OOM) from the batch
                self.logger.warning("Batch of %d failed (%s: %s); retrying one at a time", len(runnable), type(error).__name__, error)
                info.update(mode="individual_retry", error=f"{type(error).__name__}: {error}")
                self._clear_cuda()
                failures = 0
                for index, ids in runnable:
                    try:
                        single_started = time.perf_counter()
                        response = self._run([ids], max_tokens)[0]
                        self._fill(stages[index], response, time.perf_counter() - single_started)
                    except Exception as single:  # noqa: BLE001
                        failures += 1
                        stages[index].update(status="generation_error", invoked=True,
                                             error={"type": type(single).__name__, "message": str(single)})
                        self._clear_cuda()
                if failures == len(runnable):
                    raise EngineFailure("Every request failed individually; the engine is likely unusable") from error
        info.update(wall_seconds=time.perf_counter() - started, returned=sum(stage["invoked"] for stage in stages))
        return stages, info


class FakeBackend:
    """CPU stand-in: deterministic responder plus periodic truncation to exercise failure paths."""

    def __init__(self, responder: Callable[[list[dict], int], str]):
        self.responder, self.calls = responder, 0
        self.info = {"backend": "fake", "model": "fake", "resolved_revision": "fake", "versions": {}, "hardware": []}

    def generate(self, messages_list: list[list[dict]], max_tokens: int) -> tuple[list[dict], dict]:
        started, stages = time.perf_counter(), []
        for messages in messages_list:
            self.calls += 1
            request_started = time.perf_counter()
            text = self.responder(messages, self.calls)
            elapsed = time.perf_counter() - request_started
            stage = new_stage()
            stage.update(status="ok", invoked=True, input_tokens=len(json.dumps(messages)) // 4, output_tokens=len(text) // 4,
                         raw_output=text, finish_reason="stop", engine_latency_seconds=elapsed,
                         latency_source="fake_responder_wall_clock")
            if self.calls % 13 == 0:
                stage.update(status="truncated", finish_reason="length")
            stages.append(stage)
        return stages, {"requested": len(messages_list), "submitted": len(messages_list), "returned": len(messages_list),
                        "mode": "batched", "error": None, "wall_seconds": time.perf_counter() - started}


def _version(name: str) -> str | None:
    try:
        return importlib_metadata.version(name)
    except importlib_metadata.PackageNotFoundError:
        return None


# ---------------------------------------------------------------------------
# Journal (append-only, fsynced; only a torn final line is discarded on resume)
# ---------------------------------------------------------------------------
class Journal:
    def __init__(self, path: Path, resume: bool):
        self.path, self.header = path, None
        self.stages: dict[tuple[str, str], dict] = {}
        self.results: dict[str, dict] = {}
        if resume:
            require(path.is_file(), f"--resume requires an existing journal at {path}")
            with path.open("r+b") as source:
                while True:
                    offset = source.tell()
                    line = source.readline()
                    if not line:
                        break
                    if not line.endswith(b"\n"):
                        source.truncate(offset)
                        break
                    self._absorb(json.loads(line))
            require(self.header is not None, "Journal has no header")
        else:
            require(not path.exists(), f"{path} exists; pass --resume to continue it or choose another --run-dir")
        self._sink = path.open("a" if resume else "x", encoding="utf-8")

    def _absorb(self, event: dict) -> None:
        kind, data = event["type"], event["data"]
        if kind == "header":
            require(self.header is None, "Duplicate journal header")
            self.header = data
        elif kind == "stage":
            self.stages[(data["key"], data["stage"])] = data
        elif kind == "result":
            self.results[data["result_key"]] = data

    def append(self, kind: str, data: dict) -> None:
        event = {"type": kind, "at_utc": utc_now(), "data": data}
        self._sink.write(json.dumps(event, ensure_ascii=False, allow_nan=False) + "\n")
        self._sink.flush()
        os.fsync(self._sink.fileno())
        self._absorb(event)

    def events(self, kind: str):
        with self.path.open(encoding="utf-8") as source:
            for line in source:
                event = json.loads(line)
                if event["type"] == kind:
                    yield event["data"]

    def close(self) -> None:
        self._sink.close()


# ---------------------------------------------------------------------------
# Method plumbing
# ---------------------------------------------------------------------------
@dataclass
class Method:
    name: str
    script: Path
    conditions: tuple[str, ...]  # any number of conditions; pairwise comparisons cover every pair
    prompts: dict
    process: Callable[["RunContext", list[tuple[dict, str]]], list[dict]]
    responder: Callable[[list[dict], int], str]
    setup: Callable[["RunContext"], None] = lambda context: None
    add_arguments: Callable[[argparse.ArgumentParser], None] = lambda parser: None


@dataclass
class RunContext:
    args: argparse.Namespace
    method: Method
    benchmark: Benchmark
    journal: Journal | None
    logger: logging.Logger
    state: dict = field(default_factory=dict)
    fingerprint_extra: dict = field(default_factory=dict)
    _backend: Any = None

    def resolved_revision(self) -> str | None:
        """Commit actually loaded: this session's backend, else the run's first runtime record, else requested."""
        if self._backend is not None:
            return self._backend.info.get("resolved_revision")
        first = first_runtime(self.journal) if self.journal is not None else None
        if first is not None and first.get("resolved_revision"):
            return first["resolved_revision"]
        return getattr(self.args, "revision", None)

    @property
    def schema(self) -> dict:
        return self.benchmark.schema

    def backend(self):
        if self._backend is None:
            backend = (FakeBackend(self.method.responder) if self.args.backend == "fake"
                       else VLLMBackend(self.args, self.logger))
            check_resumed_revision(self.journal, backend.info)
            self._backend = backend
            self.journal.append("runtime", dict(self._backend.info, python=sys.version, platform=platform.platform()))
        return self._backend


def first_runtime(journal: "Journal") -> dict | None:
    return next(iter(journal.events("runtime")), None)


def check_resumed_revision(journal: "Journal | None", info: dict) -> None:
    """A resumed run must load the same commit as its first session; 'main' may have moved upstream."""
    first = first_runtime(journal) if journal is not None else None
    if first is None:
        return
    before, now = first.get("resolved_revision"), info.get("resolved_revision")
    if before != now:
        raise PipelineError(f"Resume rejected: run started on revision {before!r} but {now!r} resolved now "
                            f"(requested {info.get('requested_revision')!r}); pass --revision {before} or use a new --run-dir")


def result_key(example: dict, condition: str) -> str:
    return f"{example['example_id']}::{condition}"


def run_stage(context: RunContext, items: list[tuple[str, list[dict]]], stage: str, max_tokens: int) -> dict[str, dict]:
    """Generate one stage for many tasks, reusing journaled outputs on resume.

    generation_error stages are regenerated only under --retry-generation-errors (see the policy note above)."""
    output, pending = {}, []
    retry = getattr(context.args, "retry_generation_errors", False)
    for key, messages in items:
        cached = context.journal.stages.get((key, stage))
        if cached is not None and not (retry and cached["status"] == "generation_error"):
            output[key] = dict(cached, cached=True)
        else:
            pending.append((key, messages))
    if pending:
        records, info = context.backend().generate([messages for _, messages in pending], max_tokens)
        batch_id = uuid.uuid4().hex
        context.journal.append("batch", dict(info, batch_id=batch_id, stage=stage))
        for (key, messages), record in zip(pending, records):
            record.update(key=key, stage=stage, batch_id=batch_id, messages=messages)
            context.journal.append("stage", record)
            output[key] = dict(record, cached=False)
    return output


def stage_failure(stage_name: str, stage: dict) -> tuple[str, dict]:
    error = stage.get("error") or {"type": stage["status"], "message": f"finish_reason={stage.get('finish_reason')}"}
    return stage["status"], dict(error, stage=stage_name)


def make_result(context: RunContext, example: dict, condition: str, *, status: str, error: dict | None,
                predicted: list[str], stages: dict[str, dict], artifacts: dict, postprocessing_seconds: float) -> dict:
    require(status in STATUSES, f"Unknown status {status}")
    ok = status == "ok"
    supplied = [row[context.schema["id_field"]] for row in example.get("evidence_list") or [] if isinstance(row, dict)]
    metrics = None if status == "input_error" else score_predictions(predicted, example.get("golden_evidence_ids") or [], supplied, ok)
    invoked = [stage for stage in stages.values() if stage.get("invoked")]

    def total(name):
        values = [stage.get(name) for stage in invoked]
        return None if any(value is None for value in values) else sum(values)
    summary_stages = {name: {key: stage.get(key) for key in ("status", "invoked", "cached", "input_tokens", "output_tokens",
                                                            "finish_reason", "engine_latency_seconds", "latency_source",
                                                            "raw_output", "error", "batch_id")}
                      for name, stage in stages.items()}
    raw_outputs = [stage.get("raw_output") for stage in stages.values() if stage.get("raw_output") is not None]
    raw_text = artifacts.get("raw_model_output_text", raw_outputs[-1] if raw_outputs else None)
    llm_text = artifacts.get("llm_output_text")
    if llm_text is None and artifacts.get("sql") is not None:
        llm_text = artifacts["sql"]
    if llm_text is None and raw_text is not None:
        try:
            llm_text = final_answer_text(raw_text, False)[0]
        except ValueError:
            llm_text = raw_text
    error_kind = classify_output_error(error) if status == "invalid_output" else None
    if "invalid_json" in artifacts:
        invalid_json = bool(artifacts["invalid_json"])
    else:
        invalid_json = error_kind == "invalid_json"
    sources = sorted({stage.get("latency_source") for stage in invoked if stage.get("latency_source")})
    return {"result_key": result_key(example, condition), "example_id": example.get("example_id"),
            "base_id": example.get("base_id"), "domain": context.benchmark.domain, "difficulty": example.get("difficulty"),
            "template_id": example.get("template_id"), "context_size": example.get("context_size"),
            "split": example.get("split"), "method": context.method.name, "condition": condition,
            "model": context.args.model, "revision": (context.resolved_revision() if hasattr(context, "resolved_revision")
                                                     else getattr(context.args, "revision", None)),
            "requested_revision": getattr(context.args, "revision", None),
            "temperature": context.args.temperature, "seed": context.args.seed, "status": status,
            "output_error_kind": error_kind, "invalid_json": invalid_json,
            "llm_output_text": llm_text, "raw_model_output_text": raw_text,
            "error": error, "predicted_evidence_ids": list(dict.fromkeys(predicted)) if ok else [],
            "golden_evidence_ids": example.get("golden_evidence_ids"), "metrics": metrics, "stages": summary_stages,
            "artifacts": artifacts, "tokens": {"input": total("input_tokens"), "output": total("output_tokens")},
            "timing": {"engine_latency_seconds": total("engine_latency_seconds"),
                       "latency_source": "+".join(sources) if sources else None,
                       "postprocessing_seconds": postprocessing_seconds}}


def input_error_result(context: RunContext, example: dict, condition: str, error: Exception) -> dict:
    return make_result(context, example, condition, status="input_error",
                       error={"stage": "input_validation", "type": type(error).__name__, "message": str(error)},
                       predicted=[], stages={}, artifacts={}, postprocessing_seconds=0.0)


# ---------------------------------------------------------------------------
# Summaries and exports
# ---------------------------------------------------------------------------
CI_METRICS = ("accuracy", "strict_accuracy", "precision", "recall", "f1")
_METRIC_FIELDS = {"accuracy": "exact_match", "strict_accuracy": "strict_match", "precision": "precision",
                  "recall": "recall", "f1": "f1"}


@dataclass
class ReportOptions:
    """Post-hoc reporting settings (not part of the resume fingerprint)."""
    confidence_level: float = 0.95
    bootstrap_samples: int = 1000
    seed: int = DEFAULT_SEED
    input_cost_per_million: float | None = None
    output_cost_per_million: float | None = None
    compute_cost_per_hour: float | None = None

    @classmethod
    def from_args(cls, args: argparse.Namespace) -> "ReportOptions":
        return cls(**{name: getattr(args, name) for name in ("confidence_level", "bootstrap_samples", "seed",
                                                              "input_cost_per_million", "output_cost_per_million",
                                                              "compute_cost_per_hour") if getattr(args, name, None) is not None})

    def cost_metadata(self) -> dict:
        return {"input_cost_per_million_usd": self.input_cost_per_million,
                "output_cost_per_million_usd": self.output_cost_per_million,
                "compute_cost_per_hour_usd": self.compute_cost_per_hour,
                "configured": any(value is not None for value in (self.input_cost_per_million, self.output_cost_per_million,
                                                                    self.compute_cost_per_hour)),
                "note": "Unconfigured prices leave costs null. Compute cost = generation wall time x hourly rate, "
                        "reported per run (batches mix conditions)."}


def _quantile(sorted_values: list[float], q: float) -> float:
    position = q * (len(sorted_values) - 1)
    low, high = math.floor(position), math.ceil(position)
    return sorted_values[low] + (sorted_values[high] - sorted_values[low]) * (position - low)


def cluster_bootstrap_ci(rows: list[dict], confidence_level: float = 0.95, samples: int = 1000,
                         seed: int = DEFAULT_SEED) -> dict[str, tuple[float | None, float | None]]:
    """Percentile cluster bootstrap over base_id for every metric in CI_METRICS.

    Each resample draws base_id clusters with replacement and computes the ratio estimator
    sum(metric) / count(scored rows) over the drawn clusters, so all metrics share one denominator and
    failures score 0 (input errors, metrics=None, are excluded as everywhere else)."""
    scored = [row for row in rows if row.get("metrics") is not None]
    empty = {name: (None, None) for name in CI_METRICS}
    if not scored or samples < 1:
        return empty
    clusters: dict[Any, list[float]] = {}
    for row in scored:
        entry = clusters.setdefault(row.get("base_id") or row.get("example_id"), [0.0] * (len(CI_METRICS) + 1))
        for position, name in enumerate(CI_METRICS):
            entry[position] += float(row["metrics"][_METRIC_FIELDS[name]])
        entry[-1] += 1.0
    table = list(clusters.values())
    alpha = (1.0 - confidence_level) / 2.0
    try:
        import numpy as np
        data = np.asarray(table, dtype=float)
        rng = np.random.default_rng(seed)
        weights = rng.multinomial(len(table), [1.0 / len(table)] * len(table), size=samples)
        totals = weights @ data
        estimates = totals[:, :-1] / totals[:, -1:]
        columns = [sorted(estimates[:, position].tolist()) for position in range(len(CI_METRICS))]
    except ImportError:
        import random
        rng = random.Random(seed)
        columns = [[] for _ in CI_METRICS]
        for _ in range(samples):
            drawn = [table[rng.randrange(len(table))] for _ in table]
            count = sum(entry[-1] for entry in drawn)
            for position in range(len(CI_METRICS)):
                columns[position].append(sum(entry[position] for entry in drawn) / count)
        columns = [sorted(column) for column in columns]
    return {name: (_quantile(column, alpha), _quantile(column, 1.0 - alpha)) for name, column in zip(CI_METRICS, columns)}


def _sql_aggregates(rows: list[dict]) -> dict:
    # Denominator: rows where SQL was actually attempted and produced an outcome. Rows that never reached SQL
    # (context overflow, generation error, ...) carry sql_outcome None and/or sql_attempted False and are excluded.
    sql_rows = [row for row in rows if (row.get("artifacts") or {}).get("sql_outcome") is not None
                and (row.get("artifacts") or {}).get("sql_attempted", True) is not False]
    if not sql_rows:
        return {"sql_rows": 0, **{f"sql_{outcome}_count": None for outcome in SQL_OUTCOMES},
                **{f"sql_{outcome}_rate": None for outcome in SQL_OUTCOMES},
                "sql_invalid_code_count": None, "sql_invalid_code_rate": None,
                "sql_executed_count": None, "sql_executed_rate": None,
                "sql_valid_incorrect_given_executed_count": None, "sql_valid_incorrect_given_executed_rate": None}
    out = {"sql_rows": len(sql_rows)}
    for outcome in SQL_OUTCOMES:
        count = sum(row["artifacts"]["sql_outcome"] == outcome for row in sql_rows)
        out[f"sql_{outcome}_count"], out[f"sql_{outcome}_rate"] = count, count / len(sql_rows)
    for flag in ("sql_invalid_code", "sql_executed"):
        count = sum(bool(row["artifacts"].get(flag)) for row in sql_rows)
        out[f"{flag}_count"], out[f"{flag}_rate"] = count, count / len(sql_rows)
    # Conditional rate: among rows whose SQL actually executed, how often the result was valid but wrong.
    # (sql_valid_incorrect_rate above keeps the attempted-rows denominator.)
    executed = [row for row in sql_rows if row["artifacts"].get("sql_executed")]
    wrong = sum(row["artifacts"]["sql_outcome"] == "valid_incorrect" for row in executed)
    out["sql_valid_incorrect_given_executed_count"] = wrong
    out["sql_valid_incorrect_given_executed_rate"] = wrong / len(executed) if executed else None
    return out


def token_cost(input_tokens: int | None, output_tokens: int | None, options: ReportOptions | None) -> dict:
    """USD costs; each stays None unless its price is configured and its token count is known."""
    options = options or ReportOptions()
    input_cost = (input_tokens * options.input_cost_per_million / 1e6
                  if options.input_cost_per_million is not None and input_tokens is not None else None)
    output_cost = (output_tokens * options.output_cost_per_million / 1e6
                   if options.output_cost_per_million is not None and output_tokens is not None else None)
    total = input_cost + output_cost if input_cost is not None and output_cost is not None else None
    return {"input_cost_usd": input_cost, "output_cost_usd": output_cost, "token_cost_usd": total}


def aggregate(rows: list[dict], options: ReportOptions | None = None) -> dict:
    options = options or ReportOptions()
    scored = [row for row in rows if row["metrics"] is not None]
    latencies = [row["timing"]["engine_latency_seconds"] for row in rows if row["timing"]["engine_latency_seconds"] is not None]
    attempted = [row for row in rows if row["status"] != "input_error"]

    def mean(name):
        return statistics.mean(row["metrics"][name] for row in scored) if scored else None

    def count_kind(kind):
        return sum((row.get("output_error_kind") or classify_output_error(row.get("error"))
                    if row["status"] == "invalid_output" else None) == kind for row in rows)
    invalid_json = sum(bool(row.get("invalid_json", row["status"] == "invalid_output"
                                    and classify_output_error(row.get("error")) == "invalid_json")) for row in rows)
    result = {"results": len(rows), "scored": len(scored), "input_errors": len(rows) - len(scored),
              "correct": sum(row["metrics"]["exact_match"] for row in scored), "accuracy": mean("exact_match"),
              "strict_accuracy": mean("strict_match"), "precision": mean("precision"), "recall": mean("recall"),
              "f1": mean("f1")}
    intervals = cluster_bootstrap_ci(rows, options.confidence_level, options.bootstrap_samples, options.seed)
    for name in CI_METRICS:
        result[f"{name}_lower"], result[f"{name}_upper"] = intervals[name]
    result.update({
        "confidence_level": options.confidence_level, "bootstrap_samples": options.bootstrap_samples,
        "bootstrap_clusters": len({row.get("base_id") or row.get("example_id") for row in scored}),
        "ok_rate": statistics.mean(row["status"] == "ok" for row in rows) if rows else None,
        "status_counts": {status: sum(row["status"] == status for row in rows) for status in STATUSES},
        "invalid_json_count": invalid_json,
        "invalid_json_rate": invalid_json / len(attempted) if attempted else None,
        "invalid_shape_count": count_kind("invalid_shape"),
        "unfinished_reasoning_count": count_kind("unfinished_reasoning"),
        **_sql_aggregates(rows),
        "input_tokens": sum(row["tokens"]["input"] or 0 for row in rows),
        "output_tokens": sum(row["tokens"]["output"] or 0 for row in rows),
        "token_counts_complete": all(row["tokens"]["input"] is not None and row["tokens"]["output"] is not None
                                     for row in attempted),
    })
    costs = token_cost(result["input_tokens"], result["output_tokens"], options)
    if not result["token_counts_complete"]:
        costs = {key: None for key in costs}
    result.update(costs)
    sources: dict[str, int] = {}
    for row in rows:
        source = row["timing"].get("latency_source")
        if source and row["timing"]["engine_latency_seconds"] is not None:
            sources[source] = sources.get(source, 0) + 1
    result.update({"engine_latency_available": len(latencies), "latency_sources": sources,
                   "engine_latency_seconds_mean": statistics.mean(latencies) if latencies else None,
                   "engine_latency_seconds_p95": sorted(latencies)[math.ceil(0.95 * len(latencies)) - 1] if latencies else None})
    return result


def paired_comparison(results: list[dict], first: str, second: str) -> dict:
    """Exact-match agreement table for one ordered pair of conditions (legacy key layout)."""
    paired: dict[str, dict] = {}
    for row in results:
        if row["metrics"] is not None and row["condition"] in (first, second):
            paired.setdefault(row["example_id"], {})[row["condition"]] = row["metrics"]["exact_match"]
    pairs = [pair for pair in paired.values() if first in pair and second in pair]
    return {"conditions": [first, second], "scored_pairs": len(pairs),
            "both_correct": sum(pair[first] and pair[second] for pair in pairs),
            f"only_{first}_correct": sum(pair[first] and not pair[second] for pair in pairs),
            f"only_{second}_correct": sum(pair[second] and not pair[first] for pair in pairs),
            "both_wrong": sum(not pair[first] and not pair[second] for pair in pairs)}


def paired_comparisons(results: list[dict], conditions: tuple[str, ...] | list[str]) -> list[dict]:
    """Every unordered pair of conditions, in declaration order."""
    conditions = list(conditions)
    return [paired_comparison(results, conditions[i], conditions[j])
            for i in range(len(conditions)) for j in range(i + 1, len(conditions))]


RUN_IDENTITY = ("model", "revision", "temperature", "seed", "split_seed")


def _run_identity(results: list[dict], run_info: dict | None) -> dict:
    """model/revision/temperature/seed for every summary row: explicit run_info, else the (single) value in results."""
    identity = {}
    for name in RUN_IDENTITY:
        if run_info and name in run_info:
            identity[name] = run_info[name]
        else:
            values = {row.get(name) for row in results if row.get(name) is not None}
            identity[name] = values.pop() if len(values) == 1 else (sorted(map(str, values)) or None)
    return identity


def summarize(results: list[dict], conditions: tuple[str, ...], batches: list[dict],
              options: ReportOptions | None = None, run_info: dict | None = None) -> dict:
    options = options or ReportOptions()
    identity = _run_identity(results, run_info)
    groups = {"overall": lambda row: "all", "difficulty": lambda row: row["difficulty"],
              "context_size": lambda row: row["context_size"], "template_id": lambda row: row["template_id"]}
    table = []
    for group_by, key in groups.items():
        values = sorted({key(row) for row in results}, key=str)
        for value in values:
            for condition in conditions:
                rows = [row for row in results if row["condition"] == condition and key(row) == value]
                if rows:
                    table.append({**identity, "group_by": group_by, "group_value": value, "condition": condition,
                                  **aggregate(rows, options)})
    comparisons = paired_comparisons(results, conditions)
    throughput = {}
    for batch in batches:
        entry = throughput.setdefault(batch["stage"], {"batches": 0, "wall_seconds": 0.0, "returned_responses": 0,
                                                       "modes": {}})
        entry["batches"] += 1
        entry["wall_seconds"] += batch.get("wall_seconds") or 0.0
        entry["returned_responses"] += batch.get("returned") or 0
        mode = batch.get("mode") or "unknown"
        entry["modes"][mode] = entry["modes"].get(mode, 0) + 1
    for entry in throughput.values():
        entry["responses_per_second"] = entry["returned_responses"] / entry["wall_seconds"] if entry["wall_seconds"] else None
    wall = sum(entry["wall_seconds"] for entry in throughput.values())
    cost = dict(options.cost_metadata(), generation_wall_seconds=wall, compute_cost_basis="generation_only",
                compute_cost_usd=wall / 3600 * options.compute_cost_per_hour if options.compute_cost_per_hour is not None else None)
    return {"table": table, "paired_comparison": comparisons[0] if comparisons else None,
            "paired_comparisons": comparisons, "throughput_by_stage": throughput, "cost": cost,
            "confidence_interval": {"method": "percentile cluster bootstrap over base_id", "level": options.confidence_level,
                                    "samples": options.bootstrap_samples, "seed": options.seed,
                                    "scope": "this run only (--confidence-level/--bootstrap-samples); pooled sweep "
                                             "intervals are owned by run_benchmark_matrix.py and its own settings"},
            "timing_note": "Batch wall time is per batch; it is never divided into per-request latency. "
                           "Per-request latency is engine request metrics or serial wall-clock timing (see latency_source)."}


CSV_COLUMNS = ["result_key", "example_id", "base_id", "domain", "difficulty", "template_id", "context_size", "split",
               "method", "condition", "model", "revision", "requested_revision", "temperature", "seed", "status", "error_stage", "error_message",
               "output_error_kind", "invalid_json", "sql_attempted", "sql_outcome", "sql_invalid_code", "sql_executed",
               "exact_match", "strict_match", "precision",
               "recall", "f1", "predicted_count", "gold_count", "duplicate_count", "invalid_count", "input_tokens",
               "output_tokens", "input_cost_usd", "output_cost_usd", "token_cost_usd", "engine_latency_seconds",
               "latency_source", "postprocessing_seconds", "llm_output_text", "raw_model_output_text"]

SUMMARY_COLUMNS = [*RUN_IDENTITY, "group_by", "group_value", "condition", "results", "scored", "input_errors", "correct", "accuracy",
                   *(f"{name}_{bound}" for name in ("accuracy",) for bound in ("lower", "upper")),
                   "strict_accuracy", "strict_accuracy_lower", "strict_accuracy_upper",
                   "precision", "precision_lower", "precision_upper", "recall", "recall_lower", "recall_upper",
                   "f1", "f1_lower", "f1_upper", "confidence_level", "bootstrap_samples", "bootstrap_clusters",
                   "ok_rate", "invalid_json_count", "invalid_json_rate", "invalid_shape_count", "unfinished_reasoning_count",
                   "sql_rows", *(f"sql_{outcome}_{kind}" for outcome in SQL_OUTCOMES for kind in ("count", "rate")),
                   "sql_invalid_code_count", "sql_invalid_code_rate", "sql_executed_count", "sql_executed_rate",
                   "sql_valid_incorrect_given_executed_count", "sql_valid_incorrect_given_executed_rate",
                   "input_tokens", "output_tokens", "token_counts_complete", "input_cost_usd", "output_cost_usd",
                   "token_cost_usd", "engine_latency_available", "latency_sources", "engine_latency_seconds_mean",
                   "engine_latency_seconds_p95", "status_counts"]


def flat_result(row: dict, options: ReportOptions | None = None) -> dict:
    metrics = row["metrics"] or {}
    error = row["error"] or {}
    artifacts = row.get("artifacts") or {}
    return {"result_key": row["result_key"], "example_id": row["example_id"], "base_id": row["base_id"],
            "domain": row["domain"], "difficulty": row["difficulty"], "template_id": row["template_id"],
            "context_size": row["context_size"], "split": row["split"], "method": row["method"],
            "condition": row["condition"], "model": row.get("model"), "revision": row.get("revision"),
            "requested_revision": row.get("requested_revision"),
            "temperature": row.get("temperature"), "seed": row.get("seed"), "status": row["status"],
            "error_stage": error.get("stage"), "error_message": error.get("message"),
            "output_error_kind": row.get("output_error_kind"), "invalid_json": row.get("invalid_json"),
            "sql_attempted": artifacts.get("sql_attempted"), "sql_outcome": artifacts.get("sql_outcome"), "sql_invalid_code": artifacts.get("sql_invalid_code"),
            "sql_executed": artifacts.get("sql_executed"), "exact_match": metrics.get("exact_match"),
            "strict_match": metrics.get("strict_match"), "precision": metrics.get("precision"),
            "recall": metrics.get("recall"), "f1": metrics.get("f1"), "predicted_count": metrics.get("predicted_count"),
            "gold_count": metrics.get("gold_count"), "duplicate_count": metrics.get("duplicate_count"),
            "invalid_count": len(metrics.get("invalid_ids", [])) if metrics else None,
            "input_tokens": row["tokens"]["input"], "output_tokens": row["tokens"]["output"],
            **token_cost(row["tokens"]["input"], row["tokens"]["output"], options),
            "engine_latency_seconds": row["timing"]["engine_latency_seconds"],
            "latency_source": row["timing"].get("latency_source"),
            "postprocessing_seconds": row["timing"]["postprocessing_seconds"],
            "llm_output_text": row.get("llm_output_text"), "raw_model_output_text": row.get("raw_model_output_text")}


def write_csv(path: Path, columns: list[str], rows: list[dict]) -> None:
    temporary = path.with_name("." + path.name + ".partial")
    with temporary.open("w", newline="", encoding="utf-8") as handle:
        writer = csv.DictWriter(handle, fieldnames=columns, extrasaction="ignore")
        writer.writeheader()
        for row in rows:
            writer.writerow({key: json.dumps(value) if isinstance(value, (list, dict)) else value for key, value in row.items()})
        handle.flush()
        os.fsync(handle.fileno())
    os.replace(temporary, path)


def session_timing_totals(sessions: list[dict]) -> dict:
    """Aggregate journaled session_timing events (one per run_benchmark session, deduplicated by session_id).

    session_wall_seconds sums sessions that had pending work (benchmark load, method setup, model load, embeddings,
    generation, SQL/postprocessing); no-op sessions (resume of a complete run: nothing pending) are reported
    separately in noop_session_wall_seconds. Report serialization (finalize) is never included.
    """
    unique: dict[str, dict] = {}
    for entry in sessions:
        unique.setdefault(entry.get("session_id") or f"anon-{len(unique)}", entry)
    work = [max(0.0, float(e.get("wall_seconds") or 0.0)) for e in unique.values() if (e.get("pending_tasks") or 0) > 0]
    noop = [max(0.0, float(e.get("wall_seconds") or 0.0)) for e in unique.values() if not (e.get("pending_tasks") or 0) > 0]
    return {"session_wall_seconds": float(sum(work)), "noop_session_wall_seconds": float(sum(noop)),
            "work_sessions": len(work), "noop_sessions": len(noop), "session_timing": list(unique.values())}


def finalize(context: RunContext, run_dir: Path, run_metadata: dict, tasks: list[tuple[dict, str]]) -> dict:
    order = {result_key(example, condition): position for position, (example, condition) in enumerate(tasks)}
    results = sorted((row for key, row in context.journal.results.items() if key in order), key=lambda row: order[row["result_key"]])
    batches = list(context.journal.events("batch"))
    options = ReportOptions.from_args(context.args)
    args = context.args
    identity = {name: getattr(args, name, None) for name in RUN_IDENTITY}
    identity["revision"] = context.resolved_revision()
    summary = summarize(results, context.method.conditions, batches, options, identity)
    timing = session_timing_totals(list(context.journal.events("session_timing")))
    summary["cost"].update(
        session_wall_seconds=timing["session_wall_seconds"],
        noop_session_wall_seconds=timing["noop_session_wall_seconds"],
        total_runtime_compute_cost_basis="session_wall (all work sessions incl. resumes; excludes report serialization "
                                         "and no-op sessions)",
        total_runtime_compute_cost_usd=(timing["session_wall_seconds"] / 3600 * options.compute_cost_per_hour
                                        if options.compute_cost_per_hour is not None else None))
    atomic_write_json(run_dir / "summary.json", summary)
    write_csv(run_dir / "summary.csv", SUMMARY_COLUMNS, summary["table"])
    write_csv(run_dir / "results.csv", CSV_COLUMNS, [flat_result(row, options) for row in results])
    run_metadata.update(completed_results=len(results), expected_results=len(tasks),
                        runtime_sessions=list(context.journal.events("runtime")),
                        failures=list(context.journal.events("fatal")), finished_at=utc_now(),
                        model=context.args.model, resolved_revision=identity["revision"],
                        requested_revision=getattr(args, "revision", None),
                        retry_generation_errors=bool(getattr(args, "retry_generation_errors", False)), temperature=context.args.temperature, seed=context.args.seed, split_seed=getattr(context.args, "split_seed", None),
                        session_wall_seconds=timing["session_wall_seconds"],
                        noop_session_wall_seconds=timing["noop_session_wall_seconds"],
                        session_timing=timing["session_timing"],
                        cost=summary["cost"], confidence_interval=summary["confidence_interval"])
    metadata = {"method": context.method.name, "conditions": list(context.method.conditions), "status": run_metadata["status"],
                "run": {key: value for key, value in run_metadata.items() if key not in {"runtime_sessions"}},
                "runtime_sessions": run_metadata["runtime_sessions"],
                "summary_overall": [row for row in summary["table"] if row["group_by"] == "overall"],
                "paired_comparison": summary["paired_comparison"], "paired_comparisons": summary["paired_comparisons"],
                "limitations": LIMITATIONS}
    write_envelope(run_dir / "results.json", "retrieval_results", metadata, results)
    atomic_write_json(run_dir / "run_metadata.json", run_metadata)
    return summary


def model_slug(model: str) -> str:
    """Filesystem-safe model name: local directories use their basename, HF IDs replace '/' by '__'."""
    name = Path(model).name if Path(model).is_dir() else model.replace("/", "__")
    return re.sub(r"[^A-Za-z0-9._-]+", "_", name) or "model"


def default_run_dir(input_path: Path, method: str, args: argparse.Namespace) -> Path:
    """<split>[_perlevelN]_<model>_t<temperature>_s<seed>[_fake]: distinct models/temperatures/seeds never collide."""
    leaf = (args.split + (f"_perlevel{args.per_level}" if args.per_level else "")
            + f"_{model_slug(getattr(args, 'model', DEFAULT_MODEL))}_t{getattr(args, 'temperature', 0.0):g}"
            + f"_s{getattr(args, 'seed', DEFAULT_SEED)}" + ("_fake" if args.backend == "fake" else ""))
    return ARTIFACTS_DIR / "results" / input_path.stem / method / leaf


def run_benchmark(method: Method, args: argparse.Namespace, logger: logging.Logger) -> int:
    if args.self_test:
        return self_test_harness(method, args, logger)
    input_path = args.input.resolve()
    run_dir = (args.run_dir or default_run_dir(input_path, method.name, args)).resolve()
    run_dir.mkdir(parents=True, exist_ok=True)
    setup_logging(args.log_level, run_dir / "run.log")
    with exclusive_lock(run_dir / "run"):
        session_id, session_start, session_started_at = uuid.uuid4().hex, time.monotonic(), utc_now()
        benchmark = load_benchmark(input_path, args.split, args.per_level, getattr(args, "split_seed", args.seed), logger)
        if args.smoke_test:
            require({example["difficulty"] for example in benchmark.examples} == set(LEVELS)
                    and len(benchmark.examples) == 4 * len(LEVELS),
                    f"--smoke-test requires four examples at each of the {len(LEVELS)} levels")
        context = RunContext(args=args, method=method, benchmark=benchmark, journal=None, logger=logger)
        method.setup(context)
        scripts = {Path(path).name: file_sha256(path) for path in
                   (method.script, Path(__file__), Path(__file__).with_name("pipeline_common.py"))}
        config = {key: (str(value) if isinstance(value, Path) else value) for key, value in vars(args).items()
                  if key not in {"input", "run_dir", "resume", "log_level", "self_test", "smoke_test",
                                "retry_generation_errors"} | REPORTING_ONLY_ARGS}
        parts = {"benchmark_sha256": benchmark.file_sha256, "benchmark_metadata_sha256": stable_hash(benchmark.metadata),
                 "scripts": scripts, "prompts_sha256": stable_hash(method.prompts),
                 "config": config, **context.fingerprint_extra}
        fingerprint = stable_hash(parts)
        context.journal = journal = Journal(run_dir / "journal.jsonl", args.resume)
        try:
            if args.resume:
                require(journal.header["fingerprint"] == fingerprint,
                        "Resume rejected: benchmark, scripts, prompts, semantic model or configuration changed; use a new --run-dir")
            else:
                journal.append("header", {"created_at": utc_now(), "fingerprint": fingerprint, **parts,
                                          "benchmark_path": str(input_path), "domain": benchmark.domain,
                                          "selection": benchmark.selection, "prompts": method.prompts})
            examples = benchmark.examples
            tasks = [(example, condition) for position, example in enumerate(examples)
                     for condition in (method.conditions if position % 2 == 0 else method.conditions[::-1])]
            retry = getattr(args, "retry_generation_errors", False)
            pending = [task for task in tasks if result_key(*task) not in journal.results
                       or (retry and journal.results[result_key(*task)]["status"] == "generation_error")]
            if retry:
                logger.info("--retry-generation-errors: re-running %d generation_error task(s)",
                            sum(result_key(*task) in journal.results for task in pending))
            run_metadata = {"method": method.name, "run_dir": str(run_dir), "status": "running",
                            "benchmark": {"path": str(input_path), "file_sha256": benchmark.file_sha256,
                                          "domain": benchmark.domain, "complete": benchmark.metadata.get("complete"),
                                          "evidence_schema": benchmark.schema["name"]},
                            "selection": benchmark.selection, "fingerprint": fingerprint, "fingerprint_parts": parts,
                            "started_at": journal.header["created_at"], "session_started_at": session_started_at}
            atomic_write_json(run_dir / "run_metadata.json", run_metadata)
            logger.info("%s on %s (%s): %d examples x %d conditions = %d tasks, %d pending; run dir %s", method.name,
                        input_path.name, benchmark.domain, len(examples), len(method.conditions), len(tasks), len(pending), run_dir)

            def on_sigterm(signum, frame):
                raise Terminated(f"signal {signum}")
            previous = signal.signal(signal.SIGTERM, on_sigterm)
            code = EXIT_OK
            try:
                for start in range(0, len(pending), args.batch_size):
                    batch = pending[start:start + args.batch_size]
                    for row in method.process(context, batch):
                        journal.append("result", row)
                    logger.info("Results %d/%d", len([key for key in journal.results if key in {result_key(*t) for t in tasks}]), len(tasks))
                run_metadata["status"] = "complete"
            except (KeyboardInterrupt, Terminated) as error:
                logger.warning("Interrupted (%s); rerun the same command with --resume", error)
                journal.append("fatal", {"type": type(error).__name__, "message": str(error)})
                run_metadata["status"], code = "interrupted", EXIT_INTERRUPTED
            except Exception as error:  # noqa: BLE001 - record, export partial results, then fail
                logger.exception("Run failed; partial results exported. Fix the cause, then --resume")
                journal.append("fatal", {"type": type(error).__name__, "message": str(error)})
                run_metadata["status"], code = "failed", EXIT_ERROR
            finally:
                signal.signal(signal.SIGTERM, previous)
                journal.append("session_timing", {"session_id": session_id, "started_at": session_started_at,
                                                  "ended_at": utc_now(), "status": run_metadata["status"],
                                                  "pending_tasks": len(pending),
                                                  "wall_seconds": max(0.0, time.monotonic() - session_start)})
                summary = finalize(context, run_dir, run_metadata, tasks)
            for row in summary["table"]:
                if row["group_by"] in {"overall", "difficulty"}:
                    logger.info("%-12s %-6s %-16s acc=%s (%d/%d) ok_rate=%s", row["group_by"], row["group_value"],
                                row["condition"], _fmt(row["accuracy"]), row["correct"], row["scored"], _fmt(row["ok_rate"]))
            return code
        finally:
            journal.close()


def _fmt(value) -> str:
    return "n/a" if value is None else f"{value:.3f}"


# ---------------------------------------------------------------------------
# Self-test: synthetic benchmarks for both domains, fake backend, resume, fingerprint
# ---------------------------------------------------------------------------
def synthetic_examples(domain: str) -> list[dict]:
    schema = EVIDENCE_SCHEMAS[domain]
    examples = []
    for level in LEVELS:
        for variant in range(2):
            rows = []
            for index in range(6):
                day = f"2021-0{1 + index}-1{variant}"
                if domain == "broker":
                    content = {"date": day, "ticker": "TST", "firm": f"Firm{index % 2}",
                               "currentPriceTarget": 100.0 + index, "priorPriceTarget": 90.0 + index}
                else:
                    content = {"cik": "0000000001", "ticker": "TST", "entity_name": "Test Co", "taxonomy": "us-gaap",
                               "concept": "Revenues", "item": "revenue", "label": None, "unit": "USD", "start": "2020-01-01",
                               "end": "2020-12-31", "val": 1000 + index, "accn": f"0000000001-21-00000{index}",
                               "form": "10-K", "filed": day, "source_url": "https://www.sec.gov/"}
                rows.append(dict(evidence_id="e_" + stable_hash(content)[:12], **content))
            base = f"b_{domain}{level}{variant}"
            gold_count = {1: 1, 2: 2, 3: 4}.get(level, level)
            gold = sorted(row["evidence_id"] for row in rows[:gold_count])
            examples.append({"example_id": f"{base}_6", "base_id": base, "domain": domain, "difficulty": level,
                             "template_id": f"L{level}_synthetic", "split": "test", "entity_ciks": ["0000000001"],
                             "question": f"Synthetic question {level}. Return only a JSON list of evidence_id values.",
                             "cutoff": "2021-12-31", "context_size": 6, "gold_count": len(gold),
                             "gold_fraction": len(gold) / 6, "adjacency_radius_days": 30, "evidence_list": rows,
                             "golden_evidence_ids": gold,
                             "distractor_ids": sorted(row["evidence_id"] for row in rows[gold_count:]),
                             "parameters": {}, "golden_conditions": {}, "private_answer": {}, "snapshot_hash": "x",
                             "diagnostics": {}})
    examples[-1]["evidence_list"][0]["ticker"] = None  # one invalid example exercises input_error
    return examples


def self_test_harness(method: Method, args: argparse.Namespace, logger: logging.Logger) -> int:
    for raw, thinking, expected in [("[\"a\"]", False, ("[\"a\"]", False)), ("x</think>\n```json\n[]\n```", True, ("[]", True))]:
        require(final_answer_text(raw, thinking) == expected, "final_answer_text changed")
    try:
        final_answer_text("<think>unfinished", False)
    except ValueError:
        pass
    else:
        raise PipelineError("Unfinished reasoning accepted")
    scored = score_predictions(["a", "a", "zz"], ["a"], ["a", "b"], True)
    require(not scored["exact_match"] and scored["duplicate_count"] == 1 and scored["invalid_ids"] == ["zz"], "Scoring changed")
    require(score_predictions(["a"], ["a"], ["a"], True)["strict_match"], "Strict match changed")
    require(score_predictions(["a"], ["a"], ["a"], False)["f1"] == 0.0, "Failure scoring changed")
    with tempfile.TemporaryDirectory() as directory:
        root = Path(directory)
        for domain in ("broker", "edgar"):
            path = root / f"{domain}.json"
            metadata = {"domain": domain, "complete": True, "evidence_schema": EVIDENCE_SCHEMAS[domain]}
            examples = synthetic_examples(domain)
            write_envelope(path, "benchmark", metadata, examples)
            test_args = copy.copy(args)
            test_args.__dict__.update(input=path, run_dir=root / domain / method.name, self_test=False, smoke_test=False, resume=False,
                                      backend="fake", split="test", per_level=None, batch_size=3)
            require(run_benchmark(method, test_args, logger) == EXIT_OK, f"{domain} fake run failed")
            reader, results = read_envelope(test_args.run_dir / "results.json", "retrieval_results")
            require(len(results) == len(examples) * len(method.conditions), "Result count mismatch")
            require(sum(row["status"] == "input_error" for row in results) == len(method.conditions), "input_error path not exercised")
            require({row["status"] for row in results} - {"input_error"}, "No model results")
            test_args.resume = True
            require(run_benchmark(method, test_args, logger) == EXIT_OK, "Resume of a finished run failed")
            require(len(read_envelope(test_args.run_dir / "results.json")[1]) == len(results), "Resume duplicated results")
            test_args.seed += 1
            try:
                run_benchmark(method, test_args, logger)
            except PipelineError:
                pass
            else:
                raise PipelineError("Changed configuration was accepted on resume")
            test_args.__dict__.update(resume=False, seed=args.seed, per_level=1, run_dir=root / domain / "sample")
            require(run_benchmark(method, test_args, logger) == EXIT_OK, "Sampled run failed")
            require(len(read_envelope(test_args.run_dir / "results.json")[1]) == 5 * len(method.conditions), "Sampling wrong")
    setup_logging(args.log_level)
    logger.info("%s harness self-test passed for both domains", method.name)
    return EXIT_OK
