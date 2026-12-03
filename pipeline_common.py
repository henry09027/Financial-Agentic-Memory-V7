#!/usr/bin/env python3
"""Shared conventions for the Financial Agentic Memory pipeline.

Standard library only, except the benchmark Parquet writer/reader, which imports pyarrow
lazily (build_universe.py and the downloaders never need it).

Every pipeline script imports this module, so keep it in the same directory.
It is the single definition of:

* artifact layout ............ DEFAULT_PATHS (everything under ./artifacts beside the scripts)
* file formats ............... fam-envelope-v1 for raw downloads (EnvelopeWriter / EnvelopeReader);
                               fam-parquet-v1 for benchmarks, audits and run metadata
                               (ParquetSpoolWriter / read_benchmark)
* safety ..................... locked, atomic, read-back-verified writes; --overwrite / --resume
* exit codes ................. 0 ok, 1 error, 2 incomplete (partial download), 130 interrupted
* identities ................. 10-digit CIK, listed ticker (BRK.B), Yahoo symbol (BRK-B)
* determinism ................ no random numbers; every arbitrary choice or order is a SHA-256 of its inputs
* evidence schemas ........... EDGAR_EVIDENCE_SCHEMA, BROKER_EVIDENCE_SCHEMA
* retriever contract ......... retriever_payload(): question + visible evidence fields only
* generator/downloader rules . shared CLI flags, coverage, audit log, retry policy

Envelope layout (metadata always precedes the payload, one payload item per line):

    {"format_version":"fam-envelope-v1","kind":"<kind>","schema":"<schema>","metadata":{...},"<payload>":[
    {...item...},
    {...item...}
    ]}

metadata.item_count and metadata.items_sha256 (SHA-256 over each canonical item
followed by a newline) are added by the writer and checked by every reader.

Benchmark outputs are three Parquet files beside each other:

    <name>.parquet           one row per example (nested fields as canonical JSON text)
    <name>.audit.parquet     one row per logged candidate
    <name>.metadata.parquet  run information: one row per (artifact, key), value as JSON text

plus one balanced subset per --filter-per-size value (default 30, 20 and 10), each with its own
run information:

    <name>.filtered<N>.parquet           same columns as <name>.parquet
    <name>.filtered<N>.metadata.parquet  filter settings, per-stratum availability, source checksum

The metadata file carries item_count and items_sha256 for both data files, computed the same
way as above, so content identity can be checked independently of the Parquet library version.
"""
from __future__ import annotations

import argparse
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import date, datetime, timezone
from decimal import Decimal, localcontext
from fractions import Fraction
import fcntl
import hashlib
import json
import logging
import math
import os
from pathlib import Path
import platform
import re
import shutil
import sys
import tempfile
import time
from typing import Any, Callable, Iterable, Iterator

PIPELINE_DIR = Path(__file__).resolve().parent
ARTIFACTS_DIR = PIPELINE_DIR / "artifacts"
ENVELOPE_FORMAT = "fam-envelope-v1"
BENCHMARK_SCHEMA = "fam-benchmark-v3"
GOLD_CONTRACT_VERSION = "gold-contract-v3"

EXIT_OK, EXIT_ERROR, EXIT_INCOMPLETE, EXIT_INTERRUPTED = 0, 1, 2, 130

DEFAULT_PATHS = {
    "universe": ARTIFACTS_DIR / "raw" / "universe.json",
    "edgar_facts": ARTIFACTS_DIR / "raw" / "edgar_facts.json",
    "broker_revisions": ARTIFACTS_DIR / "raw" / "broker_revisions.json",
    "broker_splits": ARTIFACTS_DIR / "raw" / "broker_splits.json",
    "edgar_benchmark": ARTIFACTS_DIR / "benchmarks" / "edgar.parquet",
    "broker_benchmark": ARTIFACTS_DIR / "benchmarks" / "broker.parquet",
    "results": ARTIFACTS_DIR / "results",
}
PAYLOAD_KEYS = {
    "universe": "records", "edgar_facts": "records", "broker_revisions": "records",
    "broker_splits": "records", "benchmark": "examples", "benchmark_audit": "attempts",
    "retrieval_results": "results",
}
SCHEMAS = {
    "universe": "universe-v1", "edgar_facts": "edgar-facts-v2", "broker_revisions": "broker-revisions-v2",
    "broker_splits": "broker-splits-v2", "benchmark": BENCHMARK_SCHEMA, "benchmark_audit": "benchmark-audit-v1",
    "retrieval_results": "retrieval-results-v1",
}
# Metadata keys summarized rather than copied when one artifact references another.
LARGE_METADATA_KEYS = frozenset({"entity_status", "coverage", "rejection_counts"})


class PipelineError(RuntimeError):
    """Expected, user-actionable failure. Scripts exit with code 1."""


class CandidateRejected(ValueError):
    """A benchmark candidate failed an eligibility rule. This is not an implementation error."""


def require(condition: Any, message: str) -> None:
    # Explicit checks still run under python -O, unlike assert statements.
    if not condition:
        raise PipelineError(message)


# ---------------------------------------------------------------------------
# Hashing, time, numbers
# ---------------------------------------------------------------------------
def canonical(value: Any) -> bytes:
    return json.dumps(value, sort_keys=True, ensure_ascii=True, allow_nan=False, separators=(",", ":")).encode()


def stable_hash(value: Any) -> str:
    return hashlib.sha256(canonical(value)).hexdigest()


def file_sha256(path: str | Path) -> str:
    digest = hashlib.sha256()
    with Path(path).open("rb") as source:
        for chunk in iter(lambda: source.read(1 << 20), b""):
            digest.update(chunk)
    return digest.hexdigest()


def utc_now() -> str:
    return datetime.now(timezone.utc).isoformat()


def short_id(prefix: str, full_hash: str, registry: dict[str, str], width: int) -> str:
    """Truncated hash identifier with explicit collision detection."""
    require(1 <= width <= 64, "Invalid identifier width")
    identifier = prefix + full_hash[:width]
    require(registry.get(identifier, full_hash) == full_hash,
            f"Identifier collision for {identifier}; increase --id-width and regenerate")
    registry[identifier] = full_hash
    return identifier


def decimal_text(value: int | float | Decimal | Fraction) -> str:
    """Exact, normalized decimal string used for every numeric value in private answers."""
    if isinstance(value, bool):
        raise ValueError("Boolean is not numeric")
    if isinstance(value, Fraction):
        with localcontext() as context:
            context.prec = 28
            number = Decimal(value.numerator) / Decimal(value.denominator)
    elif isinstance(value, float):
        if not math.isfinite(value):
            raise ValueError("Nonfinite number")
        number = Decimal(repr(value))
    else:
        number = Decimal(value)
    if not number.is_finite():
        raise ValueError("Nonfinite number")
    if number == number.to_integral_value():
        return str(int(number))
    return format(number.normalize(), "f")


def iso_date(value: str) -> str:
    """Validate YYYY-MM-DD and return it unchanged."""
    if not isinstance(value, str) or not re.fullmatch(r"\d{4}-\d{2}-\d{2}", value):
        raise ValueError(f"Expected YYYY-MM-DD date, got {value!r}")
    date.fromisoformat(value)
    return value


# ---------------------------------------------------------------------------
# Identities
# ---------------------------------------------------------------------------
TICKER_PATTERN = re.compile(r"[A-Z0-9][A-Z0-9.\-^=]{0,19}")


def normalize_cik(value: Any) -> str:
    text = str(value).strip()
    if not re.fullmatch(r"[0-9]{1,10}", text) or int(text) == 0:
        raise ValueError(f"Invalid CIK: {value!r}")
    return text.zfill(10)


def normalize_ticker(value: Any) -> str:
    text = str(value).strip().upper()
    if not TICKER_PATTERN.fullmatch(text):
        raise ValueError(f"Invalid ticker: {value!r}")
    return text


def yahoo_symbol(ticker: str) -> str:
    """Listed share-class tickers use '.', Yahoo uses '-': BRK.B -> BRK-B."""
    return normalize_ticker(ticker).replace(".", "-")


# ---------------------------------------------------------------------------
# Determinism: no random numbers anywhere in the pipeline
# ---------------------------------------------------------------------------
ORDER_SALT = "fam-order-v1"
ORDERING_POLICY = ("No random numbers are used. Every arbitrary choice or order is derived from SHA-256 over the "
                   "canonical JSON of [fam-order-v1, purpose, inputs], so identical inputs give identical outputs on "
                   "any machine, operating system, Python version or PYTHONHASHSEED.")


def stable_index(count: int, *key: Any) -> int:
    """Deterministic index in [0, count) derived from key."""
    require(count > 0, "Cannot choose from an empty collection")
    return int(stable_hash([ORDER_SALT, *key]), 16) % count


def stable_pick(options: list, *key: Any) -> Any:
    return options[stable_index(len(options), *key)]


def stable_sample(options: Iterable[Any], count: int, *key: Any) -> list:
    """count distinct options, ranked by hash; options must be canonical-JSON values such as strings."""
    ranked = sorted(set(options), key=lambda option: stable_hash([ORDER_SALT, *key, option]))
    require(len(ranked) >= count, "Not enough options to sample from")
    return ranked[:count]


def stable_order(items: Iterable[Any], key: Callable[[Any], Any]) -> list:
    """Reorder items by hash of key(item): a fixed scramble that is identical everywhere."""
    return sorted(items, key=lambda item: stable_hash([ORDER_SALT, key(item)]))


class DeterministicStream:
    """Hash-counter number stream for self-test fixtures: varied, yet identical on every platform and Python version."""

    def __init__(self, label: str):
        self.label, self.counter = label, 0

    def below(self, bound: int) -> int:
        self.counter += 1
        return int(stable_hash([ORDER_SALT, self.label, self.counter]), 16) % bound

    def choice(self, options: list) -> Any:
        return options[self.below(len(options))]

    def randint(self, low: int, high: int) -> int:
        return low + self.below(high - low + 1)

    def randrange(self, low: int, high: int) -> int:
        return low + self.below(high - low)

    def chance(self, probability: float) -> bool:
        return self.below(1_000_000) < round(probability * 1_000_000)


# ---------------------------------------------------------------------------
# Logging and process conventions
# ---------------------------------------------------------------------------
LOG_FORMAT = "%(asctime)s %(levelname)s %(name)s: %(message)s"


def get_logger(script: str) -> logging.Logger:
    return logging.getLogger("fam." + script)


@contextmanager
def quiet(logger: logging.Logger, level: int = logging.WARNING) -> Iterator[None]:
    """Silence routine progress logs, e.g. during the preflight self-test before a real run."""
    previous = logger.level
    logger.setLevel(level)
    try:
        yield
    finally:
        logger.setLevel(previous)


def setup_logging(level: str = "INFO", log_file: Path | None = None) -> None:
    handlers: list[logging.Handler] = [logging.StreamHandler(sys.stderr)]
    if log_file is not None:
        log_file.parent.mkdir(parents=True, exist_ok=True)
        handlers.append(logging.FileHandler(log_file, encoding="utf-8"))
    logging.basicConfig(level=level.upper(), format=LOG_FORMAT, handlers=handlers, force=True)


def run_main(main: Callable[[], int], logger: logging.Logger) -> None:
    """Uniform exception-to-exit-code mapping for every script."""
    try:
        code = main()
    except KeyboardInterrupt:
        logger.error("Interrupted; completed work is preserved. Re-run with --resume where supported.")
        code = EXIT_INTERRUPTED
    except (PipelineError, CandidateRejected, OSError, ValueError, RuntimeError) as error:
        logger.error("%s: %s", type(error).__name__, error)
        code = EXIT_ERROR
    except Exception:  # noqa: BLE001 - last-resort reporting with a traceback
        logger.exception("Unexpected failure")
        code = EXIT_ERROR
    raise SystemExit(code)


def add_common_arguments(parser: argparse.ArgumentParser, *, overwrite: bool = True) -> None:
    parser.add_argument("--log-level", default="INFO", choices=["DEBUG", "INFO", "WARNING", "ERROR"])
    parser.add_argument("--self-test", action="store_true", help="Run offline checks only; writes no artifacts")
    if overwrite:
        parser.add_argument("--overwrite", action="store_true", help="Replace an existing output")


def producer(script: str | Path) -> dict:
    return {"script": Path(script).name, "script_sha256": file_sha256(script),
            "pipeline_common_sha256": file_sha256(__file__), "python": platform.python_version(),
            "platform": platform.platform(), "created_at": utc_now()}


def check_output(path: Path, overwrite: bool) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    if path.exists() and not overwrite:
        raise PipelineError(f"{path} exists; pass --overwrite to replace it")


@contextmanager
def exclusive_lock(target: Path) -> Iterator[None]:
    """Non-blocking advisory lock on a hidden sibling file; prevents concurrent writers."""
    target.parent.mkdir(parents=True, exist_ok=True)
    lock_path = target.with_name("." + target.name + ".lock")
    with lock_path.open("a") as handle:
        try:
            fcntl.flock(handle, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError as error:
            raise PipelineError(f"Another process is writing {target}") from error
        try:
            yield
        finally:
            fcntl.flock(handle, fcntl.LOCK_UN)


def _publishable(path: Path) -> None:
    """Temporary files are created 0600; published artifacts get normal umask permissions."""
    mask = os.umask(0)
    os.umask(mask)
    os.chmod(path, 0o666 & ~mask)


def atomic_write_json(path: Path, value: Any) -> None:
    """Small human-readable documents (checkpoints, run metadata, summaries)."""
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = None
    try:
        with tempfile.NamedTemporaryFile("w", encoding="utf-8", dir=path.parent, prefix="." + path.name,
                                         suffix=".partial", delete=False) as handle:
            temporary = Path(handle.name)
            json.dump(value, handle, ensure_ascii=False, allow_nan=False, indent=2)
            handle.write("\n")
            handle.flush()
            os.fsync(handle.fileno())
        _publishable(temporary)
        os.replace(temporary, path)
        temporary = None
    finally:
        if temporary is not None:
            temporary.unlink(missing_ok=True)


# ---------------------------------------------------------------------------
# Envelope reading (streaming, bounded memory per item)
# ---------------------------------------------------------------------------
class JSONStream:
    """Incremental JSON tokenizer built on the standard decoder."""

    def __init__(self, source):
        self.source, self.buffer, self.position, self.eof = source, "", 0, False
        self.decoder = json.JSONDecoder(parse_constant=self._reject_constant)

    @staticmethod
    def _reject_constant(value):
        raise ValueError(f"Nonstandard JSON constant: {value}")

    def _fill(self) -> None:
        self.buffer = self.buffer[self.position:]
        self.position = 0
        chunk = self.source.read(1 << 16)
        self.eof = not chunk
        self.buffer += chunk
        if len(self.buffer) > 64 * 1024 * 1024:
            raise ValueError("A single JSON value exceeds the 64 MiB safety limit")

    def peek(self) -> str:
        while True:
            while self.position < len(self.buffer) and self.buffer[self.position].isspace():
                self.position += 1
            if self.position < len(self.buffer):
                return self.buffer[self.position]
            if self.eof:
                return ""
            self._fill()

    def take(self, token: str) -> None:
        if self.peek() != token:
            raise ValueError(f"Expected JSON token {token!r}")
        self.position += 1

    def value(self) -> Any:
        if not self.peek():
            raise ValueError("Unexpected end of JSON")
        while True:
            try:
                value, end = self.decoder.raw_decode(self.buffer, self.position)
                if end == len(self.buffer) and not self.eof:  # a primitive may straddle chunks
                    self._fill()
                    continue
                self.position = end
                return value
            except json.JSONDecodeError as error:
                if self.eof:
                    raise ValueError(f"Malformed or truncated JSON: {error}") from error
                self._fill()


class EnvelopeReader:
    """Context manager: header attributes are available immediately; iterate for payload items.

    Full iteration verifies item_count and items_sha256 (unless verify=False).
    """

    def __init__(self, path: str | Path, kind: str | None = None, schema: str | None = None, verify: bool = True):
        self.path = Path(path)
        if not self.path.is_file():
            raise PipelineError(f"Input file not found: {self.path}")
        self.verify = verify
        self._handle = self.path.open(encoding="utf-8")
        self._stream = JSONStream(self._handle)
        self._consumed = False
        header: dict[str, Any] = {}
        try:
            self._stream.take("{")
            while True:
                key = self._stream.value()
                if not isinstance(key, str) or key in header:
                    raise ValueError("Invalid or duplicate envelope key")
                self._stream.take(":")
                if key in set(PAYLOAD_KEYS.values()):
                    self.payload_key = key
                    break
                header[key] = self._stream.value()
                self._stream.take(",")
        except ValueError as error:
            self._handle.close()
            raise PipelineError(f"{self.path} is not a {ENVELOPE_FORMAT} file ({error}). "
                                "Regenerate it with the current pipeline scripts.") from error
        self.header = header
        self.format_version = header.get("format_version")
        self.kind = header.get("kind")
        self.schema = header.get("schema")
        self.metadata = header.get("metadata")
        problems = []
        if self.format_version != ENVELOPE_FORMAT:
            problems.append(f"format_version {self.format_version!r} != {ENVELOPE_FORMAT!r}")
        if self.kind not in PAYLOAD_KEYS or PAYLOAD_KEYS[self.kind] != self.payload_key:
            problems.append(f"kind {self.kind!r} does not match payload {self.payload_key!r}")
        if kind is not None and self.kind != kind:
            problems.append(f"expected kind {kind!r}, found {self.kind!r}")
        if schema is not None and self.schema != schema:
            problems.append(f"expected schema {schema!r}, found {self.schema!r}")
        if not isinstance(self.metadata, dict) or "item_count" not in self.metadata or "items_sha256" not in self.metadata:
            problems.append("metadata with item_count/items_sha256 is missing")
        if problems:
            self._handle.close()
            raise PipelineError(f"{self.path}: " + "; ".join(problems))

    def __enter__(self) -> "EnvelopeReader":
        return self

    def __exit__(self, *exc) -> None:
        self.close()

    def close(self) -> None:
        self._handle.close()

    def __iter__(self) -> Iterator[Any]:
        require(not self._consumed, "Envelope payload can be iterated only once")
        self._consumed = True
        digest, count, stream = hashlib.sha256(), 0, self._stream
        try:
            stream.take("[")
            if stream.peek() == "]":
                stream.take("]")
            else:
                while True:
                    item = stream.value()
                    if self.verify:
                        digest.update(canonical(item) + b"\n")
                    count += 1
                    yield item
                    if stream.peek() == "]":
                        stream.take("]")
                        break
                    stream.take(",")
            stream.take("}")
            if stream.peek() != "":
                raise ValueError("Trailing content after envelope (payload must be the last key)")
        except ValueError as error:
            raise PipelineError(f"{self.path}: corrupt envelope payload ({error})") from error
        require(count == self.metadata["item_count"], f"{self.path}: item count {count} != metadata {self.metadata['item_count']}")
        if self.verify:
            require(digest.hexdigest() == self.metadata["items_sha256"], f"{self.path}: payload checksum mismatch")


def read_envelope(path: str | Path, kind: str | None = None, schema: str | None = None) -> tuple[EnvelopeReader, list]:
    with EnvelopeReader(path, kind, schema) as reader:
        return reader, list(reader)


def reference(reader: EnvelopeReader) -> dict:
    """Compact provenance pointer from one artifact to another."""
    metadata = {key: value for key, value in reader.metadata.items() if key not in LARGE_METADATA_KEYS}
    return {"path": str(reader.path), "file_sha256": file_sha256(reader.path), "kind": reader.kind,
            "schema": reader.schema, "metadata": metadata}


# ---------------------------------------------------------------------------
# Envelope writing (spool, publish, verify, atomically replace)
# ---------------------------------------------------------------------------
class EnvelopeWriter:
    def __init__(self, path: Path, kind: str):
        require(kind in PAYLOAD_KEYS, f"Unknown envelope kind {kind}")
        self.path, self.kind, self.schema = Path(path), kind, SCHEMAS[kind]
        self.path.parent.mkdir(parents=True, exist_ok=True)
        # Spool on the destination filesystem rather than memory-backed /tmp.
        self._spool = tempfile.TemporaryFile(mode="w+b", dir=self.path.parent, prefix="." + self.path.name + ".spool")
        self._digest = hashlib.sha256()
        self.count = 0

    def __enter__(self) -> "EnvelopeWriter":
        return self

    def __exit__(self, *exc) -> None:
        self._spool.close()

    def add(self, item: Any) -> None:
        data = canonical(item) + b"\n"
        self._spool.write(data)
        self._digest.update(data)
        self.count += 1

    def publish(self, metadata: dict, check: Callable[[Any], None] | None = None) -> dict:
        """Write, independently re-read and verify, then atomically replace the destination."""
        metadata = dict(metadata, item_count=self.count, items_sha256=self._digest.hexdigest())
        header = {"format_version": ENVELOPE_FORMAT, "kind": self.kind, "schema": self.schema, "metadata": metadata}
        temporary = None
        try:
            with tempfile.NamedTemporaryFile(mode="wb", dir=self.path.parent, prefix="." + self.path.name,
                                             suffix=".partial", delete=False) as output:
                temporary = Path(output.name)
                output.write(b"{")
                for key, value in header.items():
                    output.write(canonical(key) + b":" + canonical(value) + b",")
                output.write(canonical(PAYLOAD_KEYS[self.kind]) + b":[\n")
                self._spool.flush()
                self._spool.seek(0)
                for index, line in enumerate(self._spool):
                    output.write((b",\n" if index else b"") + line.rstrip(b"\n"))
                output.write(b"\n]}\n")
                output.flush()
                os.fsync(output.fileno())
            with EnvelopeReader(temporary, self.kind, self.schema) as reader:
                require(reader.metadata == json.loads(canonical(metadata)), "Envelope metadata read-back mismatch")
                for item in reader:
                    if check is not None:
                        check(item)
            _publishable(temporary)
            os.replace(temporary, self.path)
            temporary = None
        finally:
            if temporary is not None:
                temporary.unlink(missing_ok=True)
        return metadata


def write_envelope(path: Path, kind: str, metadata: dict, items: Iterable[Any]) -> dict:
    with EnvelopeWriter(path, kind) as writer:
        for item in items:
            writer.add(item)
        return writer.publish(metadata)


# ---------------------------------------------------------------------------
# Universe (shared by both downloaders)
# ---------------------------------------------------------------------------
def load_universe(path: Path) -> tuple[list[dict], dict]:
    reader, records = read_envelope(path, "universe", SCHEMAS["universe"])
    require(records, f"{path} contains no companies")
    for record in records:
        require(set(record) >= {"ticker", "yahoo_symbol", "cik", "name", "primary_listing"}, "Universe record is missing fields")
        normalize_cik(record["cik"])
        normalize_ticker(record["ticker"])
    return records, reference(reader)


# ---------------------------------------------------------------------------
# Evidence schemas and the retriever contract
# ---------------------------------------------------------------------------
def _field(name: str, kind: str, description: str, nullable: bool = False, positive: bool = False,
           visible: bool = True) -> dict:
    """visible=False: kept in stored evidence (generation, verification, audits) but never shown to retrieval methods."""
    return {"name": name, "type": kind, "nullable": nullable, "positive": positive, "description": description,
            "visible": visible}


BROKER_EVIDENCE_SCHEMA = {
    "name": "broker-evidence-v2", "domain": "broker", "id_field": "evidence_id", "date_field": "date",
    "history_key": ["ticker", "firm"],
    "fields": [
        _field("evidence_id", "string", "Stable evidence identifier."),
        _field("date", "date", "Report date (UTC calendar date of the Yahoo grade timestamp), YYYY-MM-DD."),
        _field("ticker", "string", "Listed ticker symbol, e.g. BRK.B."),
        _field("firm", "string", "Broker or research firm name exactly as supplied by Yahoo."),
        _field("currentPriceTarget", "number", "Price target in USD after this report.", positive=True),
        _field("priorPriceTarget", "number", "Price target in USD before this report.", positive=True),
    ],
    "notes": ["One row is one broker report on one ticker.",
              "Every supplied report has positive current and prior price targets.",
              "Ticker and firm names must match exactly and case-sensitively.",
              "Targets are not split-adjusted."],
}
EDGAR_EVIDENCE_SCHEMA = {
    "name": "edgar-evidence-v3", "domain": "edgar", "id_field": "evidence_id", "date_field": "filed",
    "history_key": ["cik", "taxonomy", "concept", "unit", "start", "end"],
    "fields": [
        _field("evidence_id", "string", "Stable evidence identifier."),
        _field("cik", "string", "SEC Central Index Key, 10 digits with leading zeros."),
        _field("ticker", "string", "Primary listed ticker symbol of the company."),
        _field("entity_name", "string", "Company name."),
        _field("taxonomy", "string", "XBRL taxonomy, always us-gaap."),
        _field("concept", "string", "XBRL concept name, e.g. Revenues. Stored only; retrieval methods see item.",
               visible=False),
        _field("item", "string", "Metric family, e.g. revenue, net_income, diluted_eps, gross_profit or interest_expense; one family groups one or more XBRL concepts."),
        _field("unit", "string", "Unit of val: USD or USD/shares."),
        _field("start", "date", "First day of the measured period, YYYY-MM-DD."),
        _field("end", "date", "Last day of the measured period, YYYY-MM-DD."),
        _field("val", "number", "Reported value for the period in this filing."),
        _field("accn", "string", "SEC accession number of the filing that reported the value."),
        _field("form", "string", "Filing form: 10-K, 10-K/A, 10-Q or 10-Q/A."),
        _field("filed", "date", "Filing date, YYYY-MM-DD."),
    ],
    "notes": ["One row is one value of one concept for one measured period, as reported in one filing.",
              "filed is when the value was reported; start and end define the measured period.",
              "The same period can be reported again by later filings, possibly with a revised value.",
              "Values are as reported (not split-adjusted) and may be negative.",
              "The SEC filing index is https://www.sec.gov/Archives/edgar/data/<int(cik)>/<accn without dashes>/<accn>-index.html."],
}
EVIDENCE_SCHEMAS = {"broker": BROKER_EVIDENCE_SCHEMA, "edgar": EDGAR_EVIDENCE_SCHEMA}


def evidence_fields(schema: dict) -> list[str]:
    """Every stored evidence field."""
    return [field["name"] for field in schema["fields"]]


def visible_fields(schema: dict) -> list[str]:
    """The evidence fields a retrieval method sees (schemas without the flag show every field)."""
    return [field["name"] for field in schema["fields"] if field.get("visible", True)]


def validate_evidence_schema(schema: Any) -> dict:
    require(isinstance(schema, dict) and isinstance(schema.get("fields"), list) and schema["fields"], "Invalid evidence_schema")
    names = evidence_fields(schema)
    require(len(set(names)) == len(names), "Duplicate evidence schema fields")
    require(schema.get("id_field") in names and schema.get("date_field") in names, "evidence_schema id/date field missing")
    for field in schema["fields"]:
        require(field.get("type") in {"string", "date", "number", "integer"}, f"Unsupported evidence type {field.get('type')}")
        require(re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", field["name"]), f"Unsafe evidence field name {field['name']!r}")
        require(isinstance(field.get("visible", True), bool), f"Evidence field {field['name']!r}: visible must be boolean")
    require(schema["id_field"] in visible_fields(schema), "The evidence id field must be visible")
    return schema


def validate_evidence_row(row: Any, schema: dict) -> None:
    if not isinstance(row, dict) or set(row) != set(evidence_fields(schema)):
        raise ValueError("Evidence fields do not match evidence_schema")
    for field in schema["fields"]:
        value = row[field["name"]]
        if value is None:
            if not field["nullable"]:
                raise ValueError(f"Evidence {field['name']} is null")
            continue
        kind = field["type"]
        if kind in {"string", "date"}:
            if not isinstance(value, str) or not value:
                raise ValueError(f"Evidence {field['name']} must be a nonempty string")
            if kind == "date":
                iso_date(value)
        else:
            valid = isinstance(value, int) if kind == "integer" else isinstance(value, (int, float))
            if isinstance(value, bool) or not valid or not math.isfinite(value):
                raise ValueError(f"Evidence {field['name']} must be a finite {kind}")
            if field["positive"] and value <= 0:
                raise ValueError(f"Evidence {field['name']} must be positive")


RETRIEVER_CONTRACT = {
    "visible": ["question", "evidence_list (evidence_schema fields with visible = true only)"],
    "hidden": ["golden_evidence_ids", "distractor_ids", "private_answer", "golden_conditions", "parameters",
               "diagnostics", "template_id", "difficulty", "adjacency_radius_days"],
    "cutoff": "When a question states an as-of date, evidence_list contains no evidence dated after it, except "
              "post-cutoff distractors listed in diagnostics.post_cutoff_ids (only with --include-post-cutoff). "
              "Questions that state no as-of date (L1, broker L3) carry the snapshot's last date as cutoff.",
    "answer_format": "JSON list of evidence_id strings",
}
ANSWER_INSTRUCTION = ("Return only a JSON list of the selected evidence_id values, each once. "
                      "Do not return values, calculations or a written answer.")


def finalize_question(body: str, cutoff: str, rules: str) -> str:
    """Legacy (5-level) question ending; kept for old benchmark files. New generators use compose_question."""
    return f"{body} {rules} Cutoff: {cutoff}, inclusive; ignore later evidence. {ANSWER_INSTRUCTION}"


def compose_question(preamble: str, body: str) -> str:
    """3-level questions: the domain rules preamble, then the template body (which states its own as-of date)."""
    return f"{preamble} {body}"


def retriever_payload(example: dict, schema: dict) -> dict:
    """The ONLY example content a retrieval method may see."""
    fields = visible_fields(schema)
    return {"question": example["question"],
            "evidence_list": [{name: row[name] for name in fields} for row in example["evidence_list"]]}


# ---------------------------------------------------------------------------
# Benchmark generator conventions
# ---------------------------------------------------------------------------
LEVELS = (1, 2, 3)
# Anchor radii. 380/750 sit just past the one/two-year filing cycle, so last year's report is inside them.
DEFAULT_RADII = (0, 14, 180, 380, 750)
# Fill contexts (rule-ordered trims of the distractor ladder) for strata still below target.
DEFAULT_MAX_FILLS_PER_FAMILY = 2
DEFAULT_FILL_SPACING = 3
DEFAULT_MAX_PER_FACET = 4
DEFAULT_ID_WIDTH = 12
DEFAULT_MAX_CONTEXT_SIZE = 60
# Balanced subset: per_size examples per difficulty x context size, for sizes min_size..max_size every size_step.
DEFAULT_FILTER = {"per_size": 10, "min_size": 5, "max_size": 50, "size_step": 1}
# Generators and filter_benchmark.py write one subset per value, largest first: <name>.filtered30/20/10.parquet.
DEFAULT_FILTER_PER_SIZES = (30, 20, 10)
EXAMPLE_FIELDS = frozenset({
    "example_id", "base_id", "domain", "difficulty", "template_id", "entity_ciks", "question", "cutoff",
    "context_size", "gold_count", "gold_fraction", "adjacency_radius_days", "evidence_list", "golden_evidence_ids",
    "distractor_ids", "parameters", "golden_conditions", "private_answer", "snapshot_hash", "diagnostics"})


def add_generator_arguments(parser: argparse.ArgumentParser, *, input_default: Path, output_default: Path,
                            max_candidates: int) -> None:
    parser.add_argument("--input", type=Path, default=input_default, help=f"Raw download (default: {input_default})")
    parser.add_argument("--output", type=Path, default=output_default,
                        help=f"Benchmark Parquet file (default: {output_default}); the .audit.parquet and "
                             ".metadata.parquet files are written beside it")
    parser.add_argument("--radii", type=int, nargs="+", default=list(DEFAULT_RADII), help="Neighborhood radii in days")
    parser.add_argument("--max-context-size", type=int, default=DEFAULT_MAX_CONTEXT_SIZE,
                        help=f"Largest context kept, in evidence records (default: {DEFAULT_MAX_CONTEXT_SIZE}); larger "
                             "anchor neighborhoods are rejected; fills may trim the ladder down to it")
    parser.add_argument("--max-candidates-per-level", type=int, default=max_candidates,
                        help=f"Safety cap on candidates tried per difficulty (default: {max_candidates})")
    parser.add_argument("--target-per-size", type=int, default=None,
                        help="Stop a difficulty once every context size from --filter-min-size to --filter-max-size "
                             "(every --filter-size-step) has at least this many examples (default: the largest "
                             "--filter-per-size value, 30; 0 = never stop early, use the whole candidate cap)")
    parser.add_argument("--stall-attempts", type=int, default=20000,
                        help="Also stop a difficulty after this many consecutive candidates add nothing toward the "
                             "target in sizes still below it (default: 20000; 0 = never)")
    group = parser.add_argument_group("hardness")
    group.add_argument("--hardness", choices=HARDNESS_LEVELS, default="hard",
                       help="hard (default): cutoffs and window ends fall between report/filing days, post-cutoff versions "
                            "are shown and required, every context holds an answer-flipping hard trap (another version, "
                            "period or date of the gold's own series) and hard distractors fill small contexts first. "
                            "standard: the earlier generator (comparable with older benchmarks).")
    group.add_argument("--max-margin", type=float, default=0.0,
                       help="Keep only L2/L3 questions whose two compared scores differ by at most this fraction of the "
                            "larger one, e.g. 0.1 (default: 0 = off)")
    group = parser.add_argument_group("fill contexts (rule-ordered trims for strata below --target-per-size)")
    group.add_argument("--max-fills-per-family", type=int, default=DEFAULT_MAX_FILLS_PER_FAMILY,
                       help="Fill contexts a base question may add beyond its anchor radii "
                            f"(default: {DEFAULT_MAX_FILLS_PER_FAMILY}; 0 = anchors only, the old behaviour)")
    group.add_argument("--fill-spacing", type=int, default=DEFAULT_FILL_SPACING,
                       help="Minimum context-size gap between any two variants (anchor or fill) of one base question "
                            f"that a fill may create (default: {DEFAULT_FILL_SPACING})")
    group.add_argument("--max-per-facet", type=int, default=DEFAULT_MAX_PER_FACET,
                       help="A fill is refused when its difficulty x size stratum already holds this many examples sharing "
                            "one of its facets (company, metric, firm, ticker) "
                            f"(default: {DEFAULT_MAX_PER_FACET}; 0 = no cap)")
    parser.add_argument("--id-width", type=int, default=DEFAULT_ID_WIDTH, help="Hex characters in evidence IDs (12-64)")
    parser.add_argument("--allow-partial", action="store_true", help="Accept a raw download whose status is partial")
    add_filter_arguments(parser)
    add_common_arguments(parser)


def add_filter_arguments(parser: argparse.ArgumentParser) -> None:
    group = parser.add_argument_group("balanced subsets (one <name>.filtered<N>.parquet file per --filter-per-size value)")
    group.add_argument("--filter-per-size", type=int, nargs="+", default=list(DEFAULT_FILTER_PER_SIZES),
                       help="Examples kept per difficulty x context size; one subset file per value "
                            f"(default: {' '.join(map(str, DEFAULT_FILTER_PER_SIZES))})")
    group.add_argument("--filter-min-size", type=int, default=DEFAULT_FILTER["min_size"],
                       help=f"Smallest context size in the subset (default: {DEFAULT_FILTER['min_size']})")
    group.add_argument("--filter-max-size", type=int, default=DEFAULT_FILTER["max_size"],
                       help=f"Largest context size in the subset (default: {DEFAULT_FILTER['max_size']})")
    group.add_argument("--filter-size-step", type=int, default=DEFAULT_FILTER["size_step"],
                       help=f"Step between subset context sizes (default: {DEFAULT_FILTER['size_step']})")


def validate_filter_args(parser: argparse.ArgumentParser, args: argparse.Namespace, max_context_size: int | None = None) -> None:
    sizes = args.filter_per_size if isinstance(args.filter_per_size, list) else [args.filter_per_size]
    if not sizes or any(size < 1 for size in sizes) or len(set(sizes)) != len(sizes):
        parser.error("--filter-per-size values must be distinct positive integers")
    if args.filter_min_size < 2:
        parser.error("--filter-min-size must be >= 2 (one gold record plus one distractor)")
    if args.filter_max_size < args.filter_min_size:
        parser.error("--filter-max-size must be >= --filter-min-size")
    if args.filter_size_step < 1:
        parser.error("--filter-size-step must be positive")
    if max_context_size is not None and args.filter_max_size > max_context_size:
        parser.error(f"--filter-max-size ({args.filter_max_size}) cannot exceed --max-context-size ({max_context_size})")


def filter_per_sizes(args: argparse.Namespace) -> list[int]:
    """The --filter-per-size values, largest first."""
    sizes = args.filter_per_size if isinstance(args.filter_per_size, list) else [args.filter_per_size]
    return sorted(set(sizes), reverse=True)


def filter_options(args: argparse.Namespace, per_size: int | None = None) -> dict:
    if per_size is None:
        per_size = filter_per_sizes(args)[0]
    return {"per_size": per_size, "min_size": args.filter_min_size, "max_size": args.filter_max_size,
            "size_step": args.filter_size_step}


def filtered_path_for(output: Path, per_size: int | None = None) -> Path:
    """<stem>.filtered<N>.parquet (or <stem>.filtered.parquet when per_size is None)."""
    return output.with_name(output.stem + f".filtered{'' if per_size is None else per_size}.parquet")


def filtered_paths(output: Path, args: argparse.Namespace) -> list[Path]:
    return [filtered_path_for(output, size) for size in filter_per_sizes(args)]


def filter_all(*, source: Path, args: argparse.Namespace, script: str | Path, logger: logging.Logger) -> list[Path]:
    """Write one balanced subset per --filter-per-size value (largest first) from a published benchmark."""
    outputs = []
    for size in filter_per_sizes(args):
        target = filtered_path_for(source, size)
        filter_benchmark(source=source, output=target, options=filter_options(args, size), script=script, logger=logger)
        outputs.append(target)
    return outputs


def validate_generator_args(parser: argparse.ArgumentParser, args: argparse.Namespace, allow_unbounded: bool = False) -> None:
    """allow_unbounded: the generator enumerates a finite candidate set, so 0 (no cap) terminates."""
    if args.max_candidates_per_level < (0 if allow_unbounded else 1):
        parser.error("--max-candidates-per-level must be " + ("nonnegative (0 = no cap)" if allow_unbounded else "positive"))
    if not 12 <= args.id_width <= 64:
        parser.error("--id-width must be 12..64")
    if any(radius < 0 for radius in args.radii) or len(set(args.radii)) != len(args.radii):
        parser.error("--radii must be distinct nonnegative integers")
    if args.max_context_size < 5:
        parser.error("--max-context-size must be >= 5 (L3 needs four gold records plus a distractor)")
    validate_filter_args(parser, args, args.max_context_size)
    args.radii = sorted(args.radii)
    if getattr(args, "target_per_size", None) is None:
        args.target_per_size = filter_per_sizes(args)[0]
    if args.target_per_size < 0:
        parser.error("--target-per-size must be nonnegative (0 = never stop early)")
    if getattr(args, "stall_attempts", 0) < 0:
        parser.error("--stall-attempts must be nonnegative (0 = never)")
    if getattr(args, "max_margin", 0) < 0:
        parser.error("--max-margin must be nonnegative (0 = off)")
    if hardness(args) == "hard":
        args.include_post_cutoff = True  # hard mode shows (and requires) post-cutoff versions
    for name in ("max_fills_per_family", "fill_spacing", "max_per_facet"):
        if getattr(args, name, 0) < 0:
            parser.error(f"--{name.replace('_', '-')} must be nonnegative")


# ---------------------------------------------------------------------------
# Context ladder: anchor radii plus rule-ordered fill contexts
# ---------------------------------------------------------------------------
ACCEPTED_REASONS = frozenset({"accepted", "accepted_fill"})
HARDNESS_LEVELS = ("hard", "standard")
HARDNESS_POLICY = ("hard: (1) as-of cutoffs and window ends fall strictly between report/filing days, so the stated date "
                   "never names a record; (2) where the question has a cutoff, the first later version of a gold figure "
                   "with a different value is in the context and required, so 'newest record of the series' is wrong; "
                   "(3) every context contains an answer-flipping hard trap (another version, period or date of a gold "
                   "series, never just another company or metric); (4) within each radius ring hard distractors rank "
                   "first, so small contexts are dense with them. --max-margin optionally keeps only close comparisons.")


def hardness(args: argparse.Namespace) -> str:
    """Namespaces without the flag (old self-tests, old configs) mean the earlier generator."""
    return getattr(args, "hardness", "standard")


def margin_ok(scores: list, args: argparse.Namespace) -> bool:
    """True when --max-margin is off or the two compared scores differ by at most that fraction of the larger one."""
    limit = getattr(args, "max_margin", 0.0)
    if not limit:
        return True
    first, second = (abs(Fraction(score)) for score in scores)
    top = max(first, second)
    return top == 0 or abs(Fraction(scores[0]) - Fraction(scores[1])) <= Fraction(str(limit)) * top
LADDER_POLICY = ("Every checked distractor within the largest radius of a gold date is ranked by (smallest day gap to "
                 "a gold date, evidence_id), with the nearest answer-flipping distractor moved to rank 1. Context size k "
                 "is the gold plus the first k - gold_count ranks, so contexts nest and every context keeps a flipping "
                 "distractor. Anchor contexts are the sizes the --radii produce (all distractors within r days); every "
                 "other size is a fill: a deterministic trim that drops the farthest distractors first.")
FILL_POLICY = ("Fills are emitted only for difficulty x size strata still below --target-per-size when the base question "
               "is generated, largest shortfall first (ties by SHA-256 of base_id and size); at most "
               "--max-fills-per-family per base question; each fill is at least --fill-spacing sizes from every other "
               "variant of its base question; a fill is refused when its stratum already holds --max-per-facet examples "
               "sharing one of its facets (company, metric or metric pair, firm, ticker); a facet type with only n values may hold "
               "ceil(2 x target / n) instead. Fills are flagged diagnostics.variant = fill "
               "and rank after anchors in the balanced subsets.")


def facet_cap(cap: int, target: int, facet: str, universe: dict | None) -> int:
    """Per-stratum cap of one facet ("type:value"). A facet type with only n possible values (e.g. the 8 EDGAR L3
    metric pairs) may hold up to twice its even share, ceil(2 * target / n), so a small vocabulary cannot cap a
    stratum below its target. 0 = no cap."""
    if not cap:
        return 0
    size = (universe or {}).get(facet.split(":", 1)[0])
    return max(cap, math.ceil(2 * target / size)) if size else cap


def fill_config(args: argparse.Namespace) -> dict:
    return {"hardness": hardness(args), "max_margin": getattr(args, "max_margin", 0.0), "hardness_policy": HARDNESS_POLICY,"max_fills_per_family": getattr(args, "max_fills_per_family", 0),
            "fill_spacing": getattr(args, "fill_spacing", 0), "max_per_facet": getattr(args, "max_per_facet", 0),
            "ladder_policy": LADDER_POLICY, "fill_policy": FILL_POLICY}


def example_facets(example: dict) -> list[str]:
    diagnostics = example.get("diagnostics")
    return list(diagnostics.get("facets", [])) if isinstance(diagnostics, dict) else []


def example_variant(example: dict) -> str:
    diagnostics = example.get("diagnostics")
    return diagnostics.get("variant", "anchor") if isinstance(diagnostics, dict) else "anchor"


def _row_variant(row: dict) -> str:
    """Variant of a filter row; its diagnostics may be absent, a dict, or the raw JSON text of the column."""
    diagnostics = row.get("diagnostics")
    if isinstance(diagnostics, str):
        try:
            diagnostics = json.loads(diagnostics)
        except ValueError:
            return "anchor"
    return diagnostics.get("variant", "anchor") if isinstance(diagnostics, dict) else "anchor"


@dataclass(frozen=True)
class Ladder:
    """Ranked distractors (pool entries with their day gap) and the anchor sizes the radii produce."""
    ranked: list           # [(entry, gap_days)], flipping distractor first
    anchors: dict          # context size -> smallest radius producing it
    neighborhoods: list    # per-radius outcomes for the audit log
    gold_count: int
    max_size: int          # largest fill size: min(gold + ranked, max_context_size)
    min_size: int = 0      # smallest fill size: gold + the promoted distractors

    def chosen(self, size: int) -> list[dict]:
        return [entry for entry, _ in self.ranked[:size - self.gold_count]]

    def radius(self, size: int) -> int:
        """Anchor: its configured radius. Fill: the largest day gap actually inside the context."""
        if size in self.anchors:
            return self.anchors[size]
        return max(gap for _, gap in self.ranked[:size - self.gold_count])

    def variant(self, size: int) -> str:
        return "anchor" if size in self.anchors else "fill"

    def fill_sizes(self) -> list[int]:
        low = max(self.gold_count + 1, self.min_size)
        return [size for size in range(low, self.max_size + 1) if size not in self.anchors]


def build_ladder(pool: list[dict], gold_days: list[int], day_of: Callable[[dict], int], radii: list[int],
                 gold_count: int, max_context_size: int, hard_types: frozenset | None = None,
                 required_types: frozenset | None = None) -> Ladder:
    """pool: checked-pool entries ({"record", "type", "slot", "flips"}); day_of(record) -> ordinal day.

    Standard (hard_types None): rank by (gap, evidence_id); the nearest flipping distractor is rank 1.
    Hard: rank by (radius ring, hard type first, gap, evidence_id); the nearest flipping distractor of a hard type is
    rank 1 and the nearest distractor of each required type follows it. Ranking ring by ring keeps every anchor (all
    distractors within r days) a prefix, so contexts still nest. A question without a hard flip or a required type
    gets no context (reason no_hard_trap / no_required_trap)."""
    radii = sorted(radii)
    widest = radii[-1]
    gapped = []
    for entry in pool:
        gap = min(abs(day_of(entry["record"]) - day) for day in gold_days)
        if gap <= widest:
            gapped.append((entry, gap))
    if hard_types is None:
        gapped.sort(key=lambda item: (item[1], item[0]["record"]["evidence_id"]))
        flip = next((index for index, (entry, _) in enumerate(gapped) if entry["flips"]), None)
        promoted = [] if flip is None else [gapped[flip]]
        missing = "no_flipping_distractor"
    else:
        def ring(gap):
            return next(index for index, radius in enumerate(radii) if gap <= radius)
        gapped.sort(key=lambda item: (ring(item[1]), item[0]["type"] not in hard_types, item[1],
                                      item[0]["record"]["evidence_id"]))
        by_gap = sorted(gapped, key=lambda item: (item[1], item[0]["record"]["evidence_id"]))
        flip = next((item for item in by_gap if item[0]["flips"] and item[0]["type"] in hard_types), None)
        promoted, missing = ([], "no_hard_trap") if flip is None else ([flip], None)
        for kind in sorted(required_types or ()):
            if promoted and not any(item[0]["type"] == kind for item in promoted):
                found = next((item for item in by_gap if item[0]["type"] == kind), None)
                if found is None:
                    promoted, missing = [], "no_required_trap"
                else:
                    promoted.append(found)
    if promoted:
        ids = {item[0]["record"]["evidence_id"] for item in promoted}
        gapped = promoted + [item for item in gapped if item[0]["record"]["evidence_id"] not in ids]
    anchors, neighborhoods, seen = {}, [], set()
    reach = max((gap for _, gap in promoted), default=None)
    for radius in radii:
        count = sum(1 for _, gap in gapped if gap <= radius)
        size = count + gold_count
        outcome = {"radius_days": radius, "context_size": size}
        neighborhoods.append(outcome)
        if size in seen:
            outcome["reason"] = "duplicate_neighborhood"
            continue
        seen.add(size)
        if size > max_context_size:
            outcome["reason"] = "context_too_large"
        elif not count:
            outcome["reason"] = "no_distractor"
        elif reach is None:
            outcome["reason"] = missing or "no_flipping_distractor"
        elif reach > radius:
            outcome["reason"] = "no_flipping_distractor" if hard_types is None else "trap_outside_radius"
        else:
            outcome["reason"] = "pending"
            anchors[size] = radius
    smallest = gold_count + len(promoted)
    max_size = min(len(gapped) + gold_count, max_context_size) if promoted else gold_count
    return Ladder(gapped, anchors, neighborhoods, gold_count, max_size, smallest)


def plan_fills(*, level: int, base_id: str, ladder: Ladder, taken: list[int], facets: list[str], sink: "ExampleSink",
               target: "StratumTarget", args: argparse.Namespace, build: Callable[[int], dict | None],
               facet_universe: dict | None = None) -> list[dict]:
    """Fill examples for this base question: under-target strata only, largest shortfall first, with the per-family
    budget, size spacing and per-stratum facet caps. build(size) returns the verified example or None."""
    budget, spacing, cap = (getattr(args, "max_fills_per_family", 0), getattr(args, "fill_spacing", 0),
                            getattr(args, "max_per_facet", 0))
    if not budget or not target.target:
        return []
    wanted, chosen, occupied = set(target.sizes), [], list(taken)
    options = []
    for size in ladder.fill_sizes():
        have = sink.counts.get((level, size), 0)
        if size in wanted and have < target.target:
            options.append((have - target.target, stable_hash([base_id, "fill", size]), size))
    for _, _, size in sorted(options):
        if len(chosen) >= budget:
            break
        if any(abs(size - other) < spacing for other in occupied):
            continue
        if cap and any(sink.facet_counts.get((level, size, facet), 0) >= facet_cap(cap, target.target, facet, facet_universe)
                       for facet in facets):
            continue
        example = build(size)
        if example is None:
            continue
        chosen.append(example)
        occupied.append(size)
    return sorted(chosen, key=lambda example: example["context_size"])



def check_fill_rules(examples: list[dict], args: argparse.Namespace, facet_universe: dict | None = None) -> None:
    """Fill rules: some fills exist, spacing holds within each family, facet caps hold per stratum."""
    fills = [example for example in examples if example["diagnostics"]["variant"] == "fill"]
    require(fills, "Self-test produced no fill contexts")
    by_base: dict[str, list[dict]] = {}
    for example in examples:
        by_base.setdefault(example["base_id"], []).append(example)
    for members in by_base.values():
        sizes = sorted(member["context_size"] for member in members)
        fill_sizes = [member["context_size"] for member in members if member["diagnostics"]["variant"] == "fill"]
        require(len(fill_sizes) <= args.max_fills_per_family, "Fill budget exceeded")
        for size in fill_sizes:
            require(all(abs(size - other) >= args.fill_spacing for other in sizes if other != size), "Fill spacing violated")
    # A fill is admitted only while every facet of its stratum is below the cap (anchors and fills counted), so the
    # fills sharing one facet in one stratum can never exceed it.
    fill_facets: dict = {}
    for example in fills:
        for facet in example["diagnostics"]["facets"]:
            key = (example["difficulty"], example["context_size"], facet)
            fill_facets[key] = fill_facets.get(key, 0) + 1
    require(all(not args.max_per_facet or count <= facet_cap(args.max_per_facet, args.target_per_size, key[2], facet_universe)
                for key, count in fill_facets.items()), "Facet cap exceeded by fills")


class StratumTarget:
    """Early stopping: a difficulty is complete once every filter context size holds target_per_size examples.

    Reads the sink's live (difficulty, context_size) counts, so it costs nothing per candidate.
    """

    def __init__(self, args: argparse.Namespace):
        self.target = getattr(args, "target_per_size", 0) or 0
        self.sizes = filter_sizes(filter_options(args)) if self.target else []
        self.stall = getattr(args, "stall_attempts", 0) or 0
        self.level, self.best, self.last_gain, self.reason = None, -1, 0, "cap"

    def complete(self, sink: "ExampleSink", level: int) -> bool:
        done = bool(self.target) and all(sink.counts.get((level, size), 0) >= self.target for size in self.sizes)
        if done:
            self.reason = "complete"
        return done

    def progress(self, sink: "ExampleSink", level: int) -> int:
        """Examples still counting toward the target: sum over sizes of min(count, target)."""
        return sum(min(sink.counts.get((level, size), 0), self.target) for size in self.sizes)

    def stalled(self, sink: "ExampleSink", level: int, attempt: int) -> bool:
        """True once stall_attempts consecutive candidates added nothing toward the target."""
        if level != self.level:
            self.level, self.best, self.last_gain, self.reason = level, -1, attempt, "cap"
        if not (self.target and self.stall):
            return False
        value = self.progress(sink, level)
        if value > self.best:
            self.best, self.last_gain = value, attempt
            return False
        if attempt - self.last_gain >= self.stall:
            self.reason = "stalled"
            return True
        return False

    def shortfalls(self, sink: "ExampleSink", level: int) -> dict[int, int]:
        """context_size -> examples, for sizes still below target."""
        return {size: sink.counts.get((level, size), 0) for size in self.sizes
                if sink.counts.get((level, size), 0) < self.target}

    def report(self, sink: "ExampleSink", level: int, attempts: int, logger: logging.Logger) -> dict:
        missing = self.shortfalls(sink, level)
        if not self.target:
            return {"target_per_size": 0, "attempts": attempts}
        if missing:
            why = (f"no progress in the last {self.stall} candidates" if self.reason == "stalled"
                   else "candidate cap reached")
            logger.warning("L%d: %s after %d attempts with %d of %d sizes below %d examples: %s",
                           level, why, attempts, len(missing), len(self.sizes), self.target,
                           ", ".join(f"{size}:{count}" for size, count in sorted(missing.items())[:12]))
        else:
            logger.info("L%d: every size %d-%d has >= %d examples after %d attempts; stopped early",
                        level, self.sizes[0], self.sizes[-1], self.target, attempts)
        return {"target_per_size": self.target, "attempts": attempts, "complete": not missing,
                "stopped": "complete" if not missing else self.reason, "stall_attempts": self.stall,
                "sizes_below_target": {str(size): count for size, count in sorted(missing.items())}}


def generator_config(args: argparse.Namespace, **extra: Any) -> dict:
    return {"radii": list(args.radii), "max_context_size": args.max_context_size,
            "max_candidates_per_level": args.max_candidates_per_level,
            "fills": fill_config(args),
            "target_per_size": getattr(args, "target_per_size", None),
            "stall_attempts": getattr(args, "stall_attempts", None), "id_width": args.id_width,
            "filter": dict(filter_options(args), per_size=filter_per_sizes(args)), "ordering": ORDERING_POLICY, **extra}


def base_identifier(domain: str, snapshot_hash: str, template_id: str, identity: Any) -> str:
    return "b_" + stable_hash([BENCHMARK_SCHEMA, domain, snapshot_hash, template_id, identity])[:24]


DOWNLOADERS = {"edgar_facts": "download_edgar.py", "broker_revisions": "download_broker.py"}


def failure_report(entity_status: dict, limit: int = 8) -> list[str]:
    """Failed/pending entities grouped by error message, most common first."""
    groups: dict[str, list[str]] = {}
    for key, item in entity_status.items():
        if item.get("status") in {"failed", "pending"}:
            message = item.get("error") or "pending (never attempted; the run was interrupted or aborted)"
            groups.setdefault(message[:200], []).append(key)
    lines = []
    for message, keys in sorted(groups.items(), key=lambda pair: -len(pair[1]))[:limit]:
        sample = ", ".join(keys[:6]) + (f", ... (+{len(keys) - 6})" if len(keys) > 6 else "")
        lines.append(f"{len(keys):4d} x {message}  [{sample}]")
    return lines


def open_raw_input(path: Path, kind: str, allow_partial: bool, logger: logging.Logger | None = None) -> EnvelopeReader:
    reader = EnvelopeReader(path, kind, SCHEMAS[kind])
    metadata = reader.metadata
    status = metadata.get("status")
    if status not in {"complete", "partial"}:
        reader.close()
        raise PipelineError(f"{path}: missing download status")
    if status == "partial":
        missing = metadata.get("entities_failed_or_pending", "?")
        report = "\n  ".join(failure_report(metadata.get("entity_status", {})))
        summary = (f"{path} is a partial download: {missing} of {metadata.get('entities_requested', '?')} "
                   f"entities failed or were never fetched:\n  {report}")
        if not allow_partial:
            reader.close()
            raise PipelineError(
                f"{summary}\nNext step: python {DOWNLOADERS.get(kind, 'the downloader')} --resume  (retries only those "
                "entities). If the same entities keep failing (e.g. delisted or unsupported symbols), pass --allow-partial; "
                "the benchmark is then built without them and the gap is recorded in its source metadata.")
        if logger is not None:
            logger.warning("%s\nContinuing because --allow-partial was given.", summary)
    return reader


def coverage_table(counts: dict) -> list[dict]:
    """Examples generated per difficulty x observed context size (sizes are outcomes, not targets)."""
    return [{"difficulty": level, "context_size": size, "generated": counts[(level, size)]}
            for level, size in sorted(counts)]


def make_example(**fields: Any) -> dict:
    require(set(fields) == EXAMPLE_FIELDS, f"Example fields mismatch: {sorted(set(fields) ^ EXAMPLE_FIELDS)}")
    return fields


def verify_common_example(example: dict, schema: dict, max_context_size: int | None = None) -> None:
    """Structural rules shared by every benchmark; domain verifiers check gold semantics."""
    require(set(example) == EXAMPLE_FIELDS, "Example field set mismatch")
    require(max_context_size is None or example["context_size"] <= max_context_size, "Context exceeds max_context_size")
    require(example["domain"] == schema["domain"], "Domain mismatch")
    require(example["difficulty"] in LEVELS, "Unexpected difficulty")
    require(example["template_id"].startswith(f"L{example['difficulty']}_"), "Template/difficulty mismatch")
    require(example["example_id"] == f"{example['base_id']}_{example['context_size']}", "example_id format mismatch")
    iso_date(example["cutoff"])
    rows = example["evidence_list"]
    ids = [row[schema["id_field"]] for row in rows]
    gold, distractors = example["golden_evidence_ids"], example["distractor_ids"]
    require(len(ids) == len(set(ids)) == example["context_size"], "Context size or duplicate evidence")
    require(gold == sorted(set(gold)) and distractors == sorted(set(distractors)), "Gold/distractor lists must be sorted and unique")
    require(gold and distractors and set(gold).isdisjoint(distractors) and set(gold) | set(distractors) == set(ids),
            "Invalid gold/distractor partition")
    require(example["gold_count"] == len(gold) and example["gold_fraction"] == len(gold) / len(ids), "Gold counts mismatch")
    id_field = schema["id_field"]
    post_cutoff = set(example["diagnostics"].get("post_cutoff_ids", [])) if isinstance(example["diagnostics"], dict) else set()
    require(post_cutoff <= set(distractors), "Post-cutoff evidence must be a distractor")
    for row in rows:
        validate_evidence_row(row, schema)
        require(row[schema["date_field"]] <= example["cutoff"] or row[id_field] in post_cutoff, "Evidence dated after cutoff")
        identifier = row[id_field]
        content = {key: value for key, value in row.items() if key != id_field}
        require(len(identifier) >= 14 and identifier == "e_" + stable_hash(content)[:len(identifier) - 2],
                "evidence_id does not match the evidence content hash")
    require(example["entity_ciks"] == sorted(set(example["entity_ciks"])) and example["entity_ciks"], "entity_ciks invalid")
    require(example["golden_conditions"].get("version") == GOLD_CONTRACT_VERSION, "Gold contract version mismatch")


class FamilyChecker:
    """Context variants of one base question must share question, cutoff and gold; contexts nest by size (anchors
    by radius, fills as prefixes of the same distractor ladder, so a smaller context is always a subset)."""

    def __init__(self):
        self.families: dict[str, list] = {}

    def add(self, example: dict, schema: dict) -> None:
        ids = frozenset(row[schema["id_field"]] for row in example["evidence_list"])
        self.families.setdefault(example["base_id"], []).append(
            (example["adjacency_radius_days"], example["context_size"], example["question"], example["cutoff"],
             tuple(example["golden_evidence_ids"]), ids))

    def verify(self) -> int:
        for members in self.families.values():
            require(len({member[1] for member in members}) == len(members), "Repeated context size within a family")
            require(len({member[2:5] for member in members}) == 1, "Inconsistent question/cutoff/gold within a family")
            previous: frozenset = frozenset()
            for member in sorted(members, key=lambda member: member[1]):
                require(previous <= member[5], "Family contexts do not nest by size")
                previous = member[5]
        return len(self.families)


class ExampleSink:
    """Receives the context variants of one base question at a time, verifies them, then passes them to emit
    (the Parquet spool in a real run, a list in self-tests).

    Without quotas a run can produce millions of examples, so only counters stay in memory:
    examples are verified family by family as they are produced and then spooled to disk.
    """

    def __init__(self, schema: dict, verify: Callable[[dict], None], emit: Callable[[dict], None],
                 observe: Callable[[dict], None] | None = None, max_context_size: int | None = None):
        self.schema, self.verify, self.emit, self.observe = schema, verify, emit, observe
        self.max_context_size = max_context_size
        self.counts: dict[tuple[int, int], int] = {}
        self.facet_counts: dict[tuple[int, int, str], int] = {}  # (difficulty, size, facet) -> examples
        self.variants: dict[str, int] = {}
        self.templates: dict[str, int] = {}
        self.bases: set[str] = set()
        self.total = 0

    def add_family(self, examples: list[dict]) -> None:
        if not examples:
            return
        base = examples[0]["base_id"]
        require(base not in self.bases and all(example["base_id"] == base for example in examples),
                f"Duplicate or mixed base question {base}")
        family = FamilyChecker()
        for example in examples:
            require(self.max_context_size is None or example["context_size"] <= self.max_context_size,
                    f"Context of {example['context_size']} exceeds max_context_size")
            self.verify(example)
            family.add(example, self.schema)
        family.verify()
        self.bases.add(base)
        for example in examples:
            self.emit(example)
            key = (example["difficulty"], example["context_size"])
            self.counts[key] = self.counts.get(key, 0) + 1
            for facet in example_facets(example):
                self.facet_counts[key + (facet,)] = self.facet_counts.get(key + (facet,), 0) + 1
            kind = example_variant(example)
            self.variants[kind] = self.variants.get(kind, 0) + 1
            self.templates[example["template_id"]] = self.templates.get(example["template_id"], 0) + 1
            self.total += 1
            if self.observe is not None:
                self.observe(example)

    def level_total(self, level: int) -> int:
        return sum(count for (difficulty, _), count in self.counts.items() if difficulty == level)


# ---------------------------------------------------------------------------
# Parquet artifacts: benchmark, audit, run metadata (pyarrow imported lazily)
# ---------------------------------------------------------------------------
PARQUET_FORMAT = "fam-parquet-v1"
PARQUET_ROWS_PER_GROUP = 1000
# Every writer option is explicit so output never depends on library defaults.
PARQUET_OPTIONS = {"compression": "zstd", "compression_level": 3, "use_dictionary": False,
                   "write_statistics": True, "version": "2.6", "data_page_version": "1.0"}


def _pyarrow():
    try:
        import pyarrow
        import pyarrow.parquet
    except ImportError as error:
        raise PipelineError("Benchmark Parquet files need pyarrow: pip install -r requirements.txt") from error
    return pyarrow, pyarrow.parquet


def check_parquet_support() -> None:
    """Fail before an hours-long generation, not at publish time, when pyarrow is missing."""
    _pyarrow()


def _json_text(value: Any) -> str:
    return canonical(value).decode("ascii")


class ParquetCodec:
    """Fixed column layout of one Parquet artifact.

    Column kinds: string, int, float, bool, strings (list of strings), neighborhoods (list of
    radius/size/reason structs) and json (canonical JSON text, for nested values whose shape varies
    by template; decoding restores the exact original value, so evidence_id hashes still verify).
    """

    def __init__(self, kind: str, columns: list[tuple[str, str]], encode: Callable[[Any], dict],
                 decode: Callable[[dict], Any]):
        self.kind, self.columns, self.encode, self.decode = kind, columns, encode, decode
        self.json_columns = [name for name, column_kind in columns if column_kind == "json"]

    def arrow_schema(self, pa) -> Any:
        types = {"string": pa.string(), "json": pa.large_string(), "int": pa.int64(), "float": pa.float64(),
                 "bool": pa.bool_(), "strings": pa.list_(pa.string()),
                 "neighborhoods": pa.list_(pa.struct([pa.field("radius_days", pa.int64()),
                                                      pa.field("context_size", pa.int64()),
                                                      pa.field("reason", pa.string())]))}
        return pa.schema([pa.field(name, types[kind]) for name, kind in self.columns])


BENCHMARK_COLUMNS = [
    ("example_id", "string"), ("base_id", "string"), ("domain", "string"), ("difficulty", "int"),
    ("template_id", "string"), ("entity_ciks", "strings"), ("question", "string"), ("cutoff", "string"),
    ("context_size", "int"), ("gold_count", "int"), ("gold_fraction", "float"), ("adjacency_radius_days", "int"),
    ("evidence_list", "json"), ("golden_evidence_ids", "strings"), ("distractor_ids", "strings"),
    ("parameters", "json"), ("golden_conditions", "json"), ("private_answer", "json"), ("snapshot_hash", "string"),
    ("diagnostics", "json")]
if {name for name, _ in BENCHMARK_COLUMNS} != EXAMPLE_FIELDS:
    raise RuntimeError("Benchmark Parquet columns must match EXAMPLE_FIELDS")
JSON_KINDS = {name for name, kind in BENCHMARK_COLUMNS if kind == "json"}


def _encode_example(example: dict) -> dict:
    require(set(example) == EXAMPLE_FIELDS, "Example field set mismatch")
    return {name: _json_text(example[name]) if name in JSON_KINDS else example[name] for name, _ in BENCHMARK_COLUMNS}


def _decode_example(row: dict) -> dict:
    return {name: json.loads(row[name]) if name in JSON_KINDS else row[name] for name, _ in BENCHMARK_COLUMNS}


AUDIT_FIXED = ("level", "template_id", "attempt", "accepted", "reason")
AUDIT_COLUMNS = [("level", "int"), ("template_id", "string"), ("attempt", "int"), ("accepted", "bool"),
                 ("reason", "string"), ("base_id", "string"), ("neighborhoods", "neighborhoods"), ("details", "json")]


def _encode_attempt(item: dict) -> dict:
    details = {key: value for key, value in item.items() if key not in AUDIT_FIXED + ("base_id", "neighborhoods")}
    return {**{key: item[key] for key in AUDIT_FIXED}, "base_id": item.get("base_id"),
            "neighborhoods": item.get("neighborhoods"), "details": _json_text(details) if details else None}


def _decode_attempt(row: dict) -> dict:
    item = {key: row[key] for key in AUDIT_FIXED}
    if row["base_id"] is not None:
        item["base_id"] = row["base_id"]
    if row["neighborhoods"] is not None:
        item["neighborhoods"] = [dict(entry) for entry in row["neighborhoods"]]
    if row["details"] is not None:
        item.update(json.loads(row["details"]))
    return item


METADATA_COLUMNS = [("artifact", "string"), ("key", "string"), ("value", "json")]
BENCHMARK_CODEC = ParquetCodec("benchmark", BENCHMARK_COLUMNS, _encode_example, _decode_example)
AUDIT_CODEC = ParquetCodec("benchmark_audit", AUDIT_COLUMNS, _encode_attempt, _decode_attempt)
METADATA_CODEC = ParquetCodec("run_metadata", METADATA_COLUMNS,
                              lambda item: dict(item, value=_json_text(item["value"])),
                              lambda row: dict(row, value=json.loads(row["value"])))


def _write_parquet_temporary(target: Path, codec: ParquetCodec, items: Iterable[Any]) -> Path:
    """Write items to a hidden temporary file beside target, in fixed-size row groups."""
    pa, pq = _pyarrow()
    schema = codec.arrow_schema(pa)
    target.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.NamedTemporaryFile(mode="wb", dir=target.parent, prefix="." + target.name, suffix=".partial",
                                     delete=False) as handle:
        temporary = Path(handle.name)
    try:
        writer = pq.ParquetWriter(str(temporary), schema, **PARQUET_OPTIONS)
        try:
            batch: list[dict] = []
            for item in items:
                batch.append(codec.encode(item))
                if len(batch) == PARQUET_ROWS_PER_GROUP:
                    writer.write_table(pa.Table.from_pydict({name: [row[name] for row in batch] for name, _ in codec.columns},
                                                            schema=schema), row_group_size=PARQUET_ROWS_PER_GROUP)
                    batch = []
            if batch:
                writer.write_table(pa.Table.from_pydict({name: [row[name] for row in batch] for name, _ in codec.columns},
                                                        schema=schema), row_group_size=PARQUET_ROWS_PER_GROUP)
        finally:
            writer.close()
        with temporary.open("rb") as handle:
            os.fsync(handle.fileno())
    except BaseException:
        temporary.unlink(missing_ok=True)
        raise
    return temporary


def iter_parquet(path: str | Path, codec: ParquetCodec) -> Iterator[Any]:
    """Decoded items of a fam-parquet-v1 data file, in file order."""
    pa, pq = _pyarrow()
    path = Path(path)
    if not path.is_file():
        raise PipelineError(f"Input file not found: {path}")
    with path.open("rb") as handle:
        parquet = pq.ParquetFile(handle)
        require(parquet.schema_arrow.equals(codec.arrow_schema(pa)), f"{path}: unexpected Parquet schema for {codec.kind}")
        for batch in parquet.iter_batches(batch_size=PARQUET_ROWS_PER_GROUP):
            for row in batch.to_pylist():
                yield codec.decode(row)


def _verify_parquet(path: Path, codec: ParquetCodec, count: int, digest: str,
                    check: Callable[[Any], None] | None = None) -> None:
    actual, seen = hashlib.sha256(), 0
    for item in iter_parquet(path, codec):
        actual.update(canonical(item) + b"\n")
        seen += 1
        if check is not None:
            check(item)
    require(seen == count, f"{path}: Parquet read-back count {seen} != {count}")
    require(actual.hexdigest() == digest, f"{path}: Parquet read-back checksum mismatch")


class ParquetSpoolWriter:
    """Spools items as canonical JSON lines on the destination filesystem; stage() converts them to Parquet.

    item_count and items_sha256 (SHA-256 over each canonical item followed by a newline, as in
    fam-envelope-v1) identify the content independently of the Parquet library version.
    """

    def __init__(self, path: Path, codec: ParquetCodec):
        self.path, self.codec = Path(path), codec
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self._spool = tempfile.TemporaryFile(mode="w+b", dir=self.path.parent, prefix="." + self.path.name + ".spool")
        self._digest = hashlib.sha256()
        self.count = 0

    def __enter__(self) -> "ParquetSpoolWriter":
        return self

    def __exit__(self, *exc) -> None:
        self.close()

    def close(self) -> None:
        self._spool.close()

    def add(self, item: Any) -> None:
        data = canonical(item) + b"\n"
        self._spool.write(data)
        self._digest.update(data)
        self.count += 1

    def _items(self) -> Iterator[Any]:
        self._spool.flush()
        self._spool.seek(0)
        for line in self._spool:
            yield json.loads(line)

    def stage(self, check: Callable[[Any], None] | None = None) -> tuple[Path, dict]:
        """Write a temporary Parquet file, re-read and verify it; returns (temporary path, content summary)."""
        digest = self._digest.hexdigest()
        temporary = _write_parquet_temporary(self.path, self.codec, self._items())
        try:
            _verify_parquet(temporary, self.codec, self.count, digest, check)
        except BaseException:
            temporary.unlink(missing_ok=True)
            raise
        return temporary, {"item_count": self.count, "items_sha256": digest}


def _metadata_rows(sections: dict[str, dict]) -> list[dict]:
    return [{"artifact": artifact, "key": key, "value": metadata[key]}
            for artifact, metadata in sections.items() for key in sorted(metadata)]


def _stage_metadata(target: Path, sections: dict[str, dict]) -> Path:
    rows = _metadata_rows(sections)
    temporary = _write_parquet_temporary(target, METADATA_CODEC, rows)
    try:
        require(read_run_metadata(temporary) == json.loads(canonical(sections)), "Run metadata read-back mismatch")
    except BaseException:
        temporary.unlink(missing_ok=True)
        raise
    return temporary


def read_run_metadata(path: str | Path) -> dict[str, dict]:
    """{artifact: {key: value}} from a .metadata.parquet file."""
    sections: dict[str, dict] = {}
    for row in iter_parquet(path, METADATA_CODEC):
        section = sections.setdefault(row["artifact"], {})
        require(row["key"] not in section, f"{path}: duplicate metadata key {row['artifact']}.{row['key']}")
        section[row["key"]] = row["value"]
    return sections


def _artifact_header(codec: ParquetCodec, path: Path) -> dict:
    return {"format_version": PARQUET_FORMAT, "kind": codec.kind, "schema": SCHEMAS[codec.kind], "file": str(path),
            "json_columns": codec.json_columns, "parquet_options": PARQUET_OPTIONS,
            "rows_per_group": PARQUET_ROWS_PER_GROUP}


@contextmanager
def open_benchmark(path: str | Path, verify: bool = True) -> Iterator[tuple[dict, Iterator[dict]]]:
    """Stream Parquet or JSON benchmarks; fully consume rows to verify count and checksum.

    Parquet metadata is resolved beside the input, not from archived producer paths.
    """
    path = Path(path)
    require(path.is_file(), f"Input file not found: {path}")
    if path.suffix.lower() == ".json":
        with EnvelopeReader(path, "benchmark", BENCHMARK_SCHEMA, verify=verify) as reader:
            yield reader.metadata, iter(reader)
        return
    require(path.suffix.lower() == ".parquet", f"Unsupported benchmark format: {path}; use .parquet or .json")
    metadata = read_run_metadata(metadata_path_for(path)).get("benchmark")
    require(isinstance(metadata, dict) and metadata.get("format_version") == PARQUET_FORMAT
            and metadata.get("kind") == "benchmark" and metadata.get("schema") == SCHEMAS["benchmark"],
            f"{metadata_path_for(path)} does not describe a {SCHEMAS['benchmark']} benchmark")
    require("item_count" in metadata and "items_sha256" in metadata,
            f"{metadata_path_for(path)}: missing item_count/items_sha256")

    def checked_rows() -> Iterator[dict]:
        digest, count = hashlib.sha256(), 0
        for example in iter_parquet(path, BENCHMARK_CODEC):
            if verify:
                digest.update(canonical(example) + b"\n")
            count += 1
            yield example
        require(count == metadata["item_count"], f"{path}: item count {count} != metadata {metadata['item_count']}")
        if verify:
            require(digest.hexdigest() == metadata["items_sha256"], f"{path}: content checksum mismatch")

    rows = checked_rows()
    try:
        yield metadata, rows
    finally:
        rows.close()


def read_benchmark(path: str | Path, verify: bool = True) -> tuple[dict, list[dict]]:
    """Read and verify a benchmark, decoding nested fields into their original values."""
    with open_benchmark(path, verify=verify) as (metadata, rows):
        return metadata, list(rows)


class AuditLog:
    """The benchmark's .audit.parquet sidecar.

    Every candidate is counted by level, template and reason (rejection_counts and candidate_counts in
    the run metadata). Detailed rows (with per-radius neighborhood outcomes) are written only for
    informative candidates: accepted ones, and ones whose neighborhoods failed for a substantive reason.
    Early rejections, and candidates whose only neighborhood outcomes were duplicates of a smaller
    radius or larger than max_context_size, are counted, not logged, because enumeration can try
    tens of millions.
    """

    def __init__(self, path: Path):
        self.path = path
        self.writer = ParquetSpoolWriter(path, AUDIT_CODEC)
        self.reasons: dict[str, int] = {}
        self.attempts: dict[str, int] = {}

    def count(self, level: int, template_id: str, reason: str) -> None:
        self.reasons[f"L{level}:{template_id}:{reason}"] = self.reasons.get(f"L{level}:{template_id}:{reason}", 0) + 1
        self.attempts[f"L{level}"] = self.attempts.get(f"L{level}", 0) + 1

    def skip(self, level: int, template_id: str, reason: str, count: int) -> None:
        """Bulk-count candidates excluded before they were tried (not added to candidate_counts)."""
        if count:
            key = f"L{level}:{template_id}:{reason}"
            self.reasons[key] = self.reasons.get(key, 0) + count

    def add(self, level: int, template_id: str, attempt: int, reason: str, **details: Any) -> None:
        self.count(level, template_id, reason)
        self.writer.add({"level": level, "template_id": template_id, "attempt": attempt,
                         "accepted": reason == "accepted", "reason": reason, **details})

    ROUTINE_NEIGHBORHOOD_REASONS = frozenset({"duplicate_neighborhood", "context_too_large"})

    def outcome(self, level: int, template_id: str, attempt: int, neighborhoods: list[dict], **details: Any) -> None:
        """Record a gold-resolving candidate. Detailed only when informative: something was accepted, or a
        neighborhood failed for a substantive reason (not merely a duplicate or an oversized context)."""
        accepted = any(entry["reason"] in ACCEPTED_REASONS for entry in neighborhoods)
        reason = "accepted" if accepted else "no_valid_neighborhood"
        if accepted or any(entry["reason"] not in self.ROUTINE_NEIGHBORHOOD_REASONS for entry in neighborhoods):
            self.add(level, template_id, attempt, reason, neighborhoods=neighborhoods, **details)
        else:
            self.count(level, template_id, reason)

    def close(self) -> None:
        self.writer.close()


def audit_path_for(output: Path) -> Path:
    return output.with_name(output.stem + ".audit.parquet")


def metadata_path_for(output: Path) -> Path:
    return output.with_name(output.stem + ".metadata.parquet")


def publish_benchmark(*, output: Path, audit: AuditLog, examples: ParquetSpoolWriter, metadata: dict,
                      check: Callable[[dict], None], logger: logging.Logger) -> int:
    """Stage and verify all three Parquet files, then move them into place together.

    The data files (benchmark, audit) contain no run information, so the same input always gives the
    same rows; everything that varies by run (timestamps, platform, paths) lives in the metadata file.
    """
    audit_metadata = {key: metadata[key] for key in ("domain", "generator", "config", "coverage",
                                                     "actual_examples", "snapshot_hash")}
    audit_metadata.update(benchmark_file=str(output), rejection_counts=dict(sorted(audit.reasons.items())),
                          candidate_counts=dict(sorted(audit.attempts.items())))
    metadata_path = metadata_path_for(output)
    staged: list[tuple[Path, Path]] = []
    try:
        audit_temporary, audit_content = audit.writer.stage()
        staged.append((audit_temporary, audit.path))
        benchmark_temporary, benchmark_content = examples.stage(check)
        staged.append((benchmark_temporary, output))
        sections = {"benchmark": dict(metadata, **_artifact_header(BENCHMARK_CODEC, output), **benchmark_content),
                    "audit": dict(audit_metadata, **_artifact_header(AUDIT_CODEC, audit.path), **audit_content)}
        staged.append((_stage_metadata(metadata_path, sections), metadata_path))
        _commit(staged)
        staged = []
    finally:
        for temporary, _ in staged:
            temporary.unlink(missing_ok=True)
    logger.info("Wrote audit %s (%d logged candidates)", audit.path, audit_content["item_count"])
    logger.info("Wrote %s: %d examples; run metadata in %s", output, benchmark_content["item_count"], metadata_path)
    return EXIT_OK


def _commit(staged: list[tuple[Path, Path]]) -> None:
    """Move already-verified temporary files into place."""
    for temporary, destination in staged:
        _publishable(temporary)
        os.replace(temporary, destination)


# ---------------------------------------------------------------------------
# Balanced subset: a fixed number of examples per difficulty x context size
# ---------------------------------------------------------------------------
FILTER_POLICY = ("Keep the full benchmark; separately keep up to per_size examples for every difficulty and every "
                 "context size from min_size to max_size in steps of size_step. Within a stratum, anchor contexts rank before fill "
                 "contexts (diagnostics.variant), then by SHA-256 of their base_id, so the same base questions tend to win at every size (matched context "
                 "variants survive filtering) and a smaller per_size always gives a subset of a larger one. Strata with "
                 "fewer examples keep all of them and are listed as shortfalls.")


def filter_sizes(options: dict) -> list[int]:
    return list(range(options["min_size"], options["max_size"] + 1, options["size_step"]))


def select_balanced(rows: Iterable[dict], options: dict) -> tuple[set[str], list[dict]]:
    """Selected example_ids and a per-stratum report from rows with difficulty, context_size, example_id and base_id.

    Memory is bounded by the number of strata x per_size, not by the size of the benchmark.
    """
    sizes, keep = filter_sizes(options), options["per_size"]
    wanted = set(sizes)
    pools: dict[tuple[int, int], list[tuple[str, str]]] = {}
    available: dict[tuple[int, int], int] = {}
    for row in rows:
        key = (row["difficulty"], row["context_size"])
        if key[1] not in wanted:
            continue
        available[key] = available.get(key, 0) + 1
        pool = pools.setdefault(key, [])
        fill = int(_row_variant(row) == "fill")
        pool.append((fill, stable_hash([ORDER_SALT, "filter", row["base_id"]]), row["example_id"]))
        if len(pool) >= 2 * keep + 64:
            pool.sort()
            del pool[keep:]
    selected, report = set(), []
    for level in LEVELS:
        for size in sizes:
            chosen = sorted(pools.get((level, size), []))[:keep]
            selected.update(entry[-1] for entry in chosen)
            report.append({"difficulty": level, "context_size": size, "available": available.get((level, size), 0),
                           "selected": len(chosen), "requested": keep, "fills": sum(entry[0] for entry in chosen)})
    return selected, report


def self_test_filter(logger: logging.Logger) -> None:
    """Offline checks of select_balanced: bounds, per-stratum counts, shortfalls, nesting, matched bases."""
    rows = [{"difficulty": level, "context_size": size, "example_id": f"b{base}_{size}", "base_id": f"b{base}"}
            for level in LEVELS for base in range(level * 100, level * 100 + 40) for size in (4, 5, 6, 50, 51)
            if not (level == 2 and size == 6 and base % 2)]
    options = {"per_size": 30, "min_size": 5, "max_size": 50, "size_step": 1}
    selected, report = select_balanced(rows, options)
    require(len(report) == len(LEVELS) * 46 and [entry["context_size"] for entry in report[:3]] == [5, 6, 7],
            "Filter sizes changed")
    by_stratum = {(entry["difficulty"], entry["context_size"]): entry for entry in report}
    require(by_stratum[(1, 5)]["selected"] == 30 and by_stratum[(2, 6)]["selected"] == 20
            and by_stratum[(1, 7)]["selected"] == 0 and by_stratum[(3, 50)]["available"] == 40, "Filter counts changed")
    require(not any(example_id.endswith(("_4", "_51")) for example_id in selected), "Filter bounds ignored")
    require(select_balanced(reversed(rows), options)[0] == selected, "Filter depends on input order")
    smaller, _ = select_balanced(rows, dict(options, per_size=10))
    require(smaller < selected, "A smaller per_size must select a subset")
    bases = {size: {example_id.rsplit("_", 1)[0] for example_id in selected if example_id.startswith("b1")
                    and example_id.endswith(f"_{size}")} for size in (5, 50)}
    require(bases[5] == bases[50], "Matched base questions should be kept across sizes")
    mixed = [dict(row, diagnostics={"variant": "fill"}) for row in rows if row["context_size"] == 5 and row["difficulty"] == 1]
    mixed += [dict(row, example_id=row["example_id"] + "a", base_id=row["base_id"] + "a") for row in mixed[:10]]
    for row in mixed[-10:]:
        row["diagnostics"] = {"variant": "anchor"}
    picked, _ = select_balanced(mixed, dict(options, per_size=10))
    require(picked == {row["example_id"] for row in mixed[-10:]}, "Anchor contexts must outrank fills")
    stepped, report = select_balanced(rows, dict(options, size_step=5))
    require([entry["context_size"] for entry in report[:10]] == [5, 10, 15, 20, 25, 30, 35, 40, 45, 50], "Filter step ignored")
    logger.info("Filter self-test passed")


def _iter_parquet_columns(path: Path, codec: ParquetCodec, columns: list[str]) -> Iterator[dict]:
    """Raw values of a few scalar columns, without decoding the large JSON columns."""
    pa, pq = _pyarrow()
    with Path(path).open("rb") as handle:
        parquet = pq.ParquetFile(handle)
        require(parquet.schema_arrow.equals(codec.arrow_schema(pa)), f"{path}: unexpected Parquet schema for {codec.kind}")
        for batch in parquet.iter_batches(batch_size=PARQUET_ROWS_PER_GROUP, columns=columns):
            yield from batch.to_pylist()


# Descriptive keys copied from the full benchmark's metadata into the subset's metadata.
FILTER_COPIED_METADATA = ("domain", "generator", "generator_version", "config", "evidence_schema", "retriever_contract",
                          "contains_private_gold", "source", "source_audit", "snapshot_hash", "policies", "limitations")


def filter_benchmark(*, source: Path, output: Path, options: dict, script: str | Path, logger: logging.Logger) -> dict:
    """Write the balanced subset of a published benchmark to output (+ its .metadata.parquet).

    Pass 1 reads four small columns and selects; pass 2 streams the full rows, verifies the source
    checksum, and spools the selected rows in their original order. Returns the subset metadata.
    """
    source_metadata = read_run_metadata(metadata_path_for(source)).get("benchmark")
    require(isinstance(source_metadata, dict) and source_metadata.get("format_version") == PARQUET_FORMAT
            and source_metadata.get("kind") == "benchmark", f"{metadata_path_for(source)} does not describe a benchmark")
    cap = source_metadata.get("config", {}).get("max_context_size")
    require(cap is None or options["max_size"] <= cap,
            f"Filter max_size {options['max_size']} exceeds the benchmark's max_context_size {cap}")
    selected, report = select_balanced(
        _iter_parquet_columns(source, BENCHMARK_CODEC, ["difficulty", "context_size", "example_id", "base_id",
                                                     "diagnostics"]), options)
    domain = source_metadata["domain"]
    counts: dict[tuple[int, int], int] = {}
    templates: dict[str, int] = {}
    bases: set[str] = set()
    digest, seen = hashlib.sha256(), 0
    with ParquetSpoolWriter(output, BENCHMARK_CODEC) as writer:
        for example in iter_parquet(source, BENCHMARK_CODEC):
            digest.update(canonical(example) + b"\n")
            seen += 1
            if example["example_id"] in selected:
                writer.add(example)
                key = (example["difficulty"], example["context_size"])
                counts[key] = counts.get(key, 0) + 1
                templates[example["template_id"]] = templates.get(example["template_id"], 0) + 1
                bases.add(example["base_id"])
        require(seen == source_metadata["item_count"] and digest.hexdigest() == source_metadata["items_sha256"],
                f"{source} does not match its metadata checksum; regenerate it")
        require(writer.count == len(selected), "Filter selection and output disagree")
        shortfalls = [entry for entry in report if entry["selected"] < entry["requested"]]
        metadata = {key: source_metadata[key] for key in FILTER_COPIED_METADATA if key in source_metadata}
        metadata.update(
            filtered_by=producer(script), filter=dict(options, sizes=filter_sizes(options), policy=FILTER_POLICY),
            filter_report=report, shortfall_strata=len(shortfalls), coverage=coverage_table(counts),
            actual_examples=writer.count, unique_base_questions=len(bases), template_mix=dict(sorted(templates.items())),
            source_benchmark={"file": str(source), "metadata_file": str(metadata_path_for(source)),
                              "item_count": source_metadata["item_count"], "items_sha256": source_metadata["items_sha256"]},
            metadata_file=str(metadata_path_for(output)))
        schema = EVIDENCE_SCHEMAS[domain]

        def check(example: dict) -> None:
            require(example["example_id"] in selected, "Unexpected example in subset")
            verify_common_example(example, schema, cap)

        metadata_path = metadata_path_for(output)
        staged: list[tuple[Path, Path]] = []
        try:
            temporary, content = writer.stage(check)
            staged.append((temporary, output))
            sections = {"benchmark": dict(metadata, **_artifact_header(BENCHMARK_CODEC, output), **content)}
            staged.append((_stage_metadata(metadata_path, sections), metadata_path))
            _commit(staged)
            staged = []
        finally:
            for temporary, _ in staged:
                temporary.unlink(missing_ok=True)
    logger.info("Wrote balanced subset %s: %d of %d examples (%d per difficulty x size, sizes %d-%d step %d)",
                output, writer.count, seen, options["per_size"], options["min_size"], options["max_size"],
                options["size_step"])
    if shortfalls:
        logger.warning("%d of %d strata have fewer than %d examples and were kept whole (see filter_report in %s); "
                       "smallest: %s", len(shortfalls), len(report), options["per_size"], metadata_path,
                       ", ".join(f"L{entry['difficulty']}/size {entry['context_size']}: {entry['available']}"
                                 for entry in sorted(shortfalls, key=lambda entry: entry["available"])[:5]))
    return metadata


def benchmark_metadata(*, domain: str, script: str | Path, generator_version: str, config: dict, sink: ExampleSink,
                       source: dict, source_audit: dict, snapshot_hash: str, output: Path, limitations: list[str],
                       policies: dict) -> dict:
    return {
        "domain": domain, "generator": producer(script), "generator_version": generator_version, "config": config,
        "coverage": coverage_table(sink.counts), "actual_examples": sink.total,
        "unique_base_questions": len(sink.bases),
        "template_mix": dict(sorted(sink.templates.items())),
        "evidence_schema": EVIDENCE_SCHEMAS[domain], "retriever_contract": RETRIEVER_CONTRACT,
        "contains_private_gold": True, "source": source, "source_audit": source_audit,
        "snapshot_hash": snapshot_hash, "audit_file": str(audit_path_for(output)),
        "metadata_file": str(metadata_path_for(output)), "policies": policies, "limitations": limitations,
    }


def _count(values: Iterable[Any]) -> dict:
    counts: dict[str, int] = {}
    for value in values:
        counts[str(value)] = counts.get(str(value), 0) + 1
    return dict(sorted(counts.items()))


# ---------------------------------------------------------------------------
# Downloader conventions: resumable per-entity driver with one retry policy
# ---------------------------------------------------------------------------
class RetryableFetchError(RuntimeError):
    def __init__(self, message: str, retry_after: float | None = None):
        super().__init__(message)
        self.retry_after = retry_after


class AbortDownload(RuntimeError):
    """A failure that will affect every entity (for example HTTP 403); stop instead of retrying 500 times."""


def add_downloader_arguments(parser: argparse.ArgumentParser, *, output_default: Path, delay_default: float) -> None:
    parser.add_argument("--universe", type=Path, default=DEFAULT_PATHS["universe"],
                        help="Company universe from build_universe.py (default: artifacts/raw/universe.json)")
    parser.add_argument("--output", type=Path, default=output_default, help=f"Default: {output_default}")
    parser.add_argument("--resume", action="store_true", help="Continue the checkpointed snapshot; retry failed entities")
    parser.add_argument("--attempts", type=int, default=5, help="Attempts per request, including the first")
    parser.add_argument("--delay", type=float, default=delay_default, help="Minimum seconds between requests")
    parser.add_argument("--timeout", type=float, default=60.0, help="Seconds per request where the client allows it")
    add_common_arguments(parser)


def validate_downloader_args(parser: argparse.ArgumentParser, args: argparse.Namespace, minimum_delay: float = 0.0) -> None:
    if not 1 <= args.attempts <= 10:
        parser.error("--attempts must be 1..10")
    if not math.isfinite(args.delay) or args.delay < minimum_delay:
        parser.error(f"--delay must be finite and >= {minimum_delay}")
    if not math.isfinite(args.timeout) or args.timeout <= 0:
        parser.error("--timeout must be finite and positive")


def backoff_seconds(attempt: int, retry_after: float | None = None) -> float:
    wait = min(60.0, 2.0 ** (attempt + 1))
    if retry_after is not None:
        if not math.isfinite(retry_after) or retry_after > 600:
            raise AbortDownload("Server requested a retry delay above 10 minutes; resume later")
        wait = max(wait, retry_after)
    return wait


class Throttle:
    def __init__(self, delay: float):
        self.delay, self.last = delay, -math.inf

    def wait(self) -> None:
        time.sleep(max(0.0, self.last + self.delay - time.monotonic()))
        self.last = time.monotonic()


def fetch_with_retries(fetch: Callable[[], dict], *, attempts: int, throttle: Throttle,
                       logger: logging.Logger, label: str, sleep: Callable[[float], None] = time.sleep) -> dict:
    """fetch() returns {"status": "ok"|"empty", "records": [...], ...} or raises.

    RetryableFetchError is retried with exponential backoff; AbortDownload propagates;
    any other exception is retried too (clients such as yfinance raise arbitrary types).
    """
    for attempt in range(attempts):
        throttle.wait()
        try:
            result = fetch()
            require(result.get("status") in {"ok", "empty"} and isinstance(result.get("records"), list), "Bad fetch result")
            return dict(result, attempts_used=attempt + 1, retrieved_at=utc_now(), error=None)
        except AbortDownload:
            raise
        except Exception as error:  # noqa: BLE001 - recorded per entity, never silently dropped
            retry_after = getattr(error, "retry_after", None)
            message = f"{type(error).__name__}: {error}"
            logger.warning("%s attempt %d/%d failed: %s", label, attempt + 1, attempts, message)
            if attempt + 1 == attempts:
                return {"status": "failed", "records": [], "attempts_used": attempts, "retrieved_at": utc_now(), "error": message}
            sleep(backoff_seconds(attempt, retry_after))
    raise RuntimeError("Unreachable retry state")


def run_download(*, script: str | Path, args: argparse.Namespace, logger: logging.Logger, entities: list[dict],
                 entity_key: str, universe_reference: dict, endpoints: dict[str, tuple[Path, str]],
                 fetch: Callable[[dict, str], Callable[[], dict]], base_metadata: dict,
                 sleep: Callable[[float], None] = time.sleep) -> int:
    """Shared resumable download loop.

    endpoints maps endpoint name -> (output path, envelope kind). Each entity/endpoint
    result is cached under <first output>.cache/<snapshot_id>/ and reused on --resume.
    Outputs are always exported (status complete or partial) even after interruption.
    """
    primary = next(iter(endpoints.values()))[0]
    cache_root = primary.with_name("." + primary.name + ".cache")
    checkpoint_path = cache_root / "checkpoint.json"
    keys = [entity[entity_key] for entity in entities]
    require(len(keys) == len(set(keys)), f"Duplicate {entity_key} values in universe")
    with exclusive_lock(primary):
        if args.resume:
            require(checkpoint_path.is_file(), "--resume requires an existing checkpoint; start without --resume")
            state = json.loads(checkpoint_path.read_text(encoding="utf-8"))
            require(state.get("format") == "fam-download-checkpoint-v1", "Unsupported checkpoint format")
            require(state["universe_sha256"] == universe_reference["file_sha256"] and state["keys"] == keys,
                    "Universe changed since the checkpoint; start a new snapshot with --overwrite")
            require(state["client_versions"] == base_metadata.get("client_versions"),
                    "Client library versions changed since the checkpoint; reinstall them or start over with --overwrite")
            require(state.get("metrics_sha256") == stable_hash(base_metadata.get("metrics")),
                    "The configured metrics/concepts changed since the checkpoint; cached entities would mix old and "
                    "new concept sets. Start a new snapshot with --overwrite")
        else:
            for path, _ in endpoints.values():
                check_output(path, args.overwrite)
            require(args.overwrite or not checkpoint_path.exists(),
                    f"A checkpoint exists in {cache_root}; pass --resume to continue it or --overwrite to start over")
            if cache_root.exists():  # --overwrite: discard the previous snapshot's cache
                shutil.rmtree(cache_root)
            started = utc_now()
            state = {"format": "fam-download-checkpoint-v1", "started_at": started, "keys": keys,
                     "snapshot_id": stable_hash([started, keys, universe_reference["file_sha256"]])[:32],
                     "universe_sha256": universe_reference["file_sha256"],
                     "client_versions": base_metadata.get("client_versions"),
                     "metrics_sha256": stable_hash(base_metadata.get("metrics"))}
            atomic_write_json(checkpoint_path, state)
        snapshot_dir = cache_root / state["snapshot_id"]
        results: dict[str, dict[str, dict]] = {}
        for key in keys:
            for endpoint in endpoints:
                cached = snapshot_dir / f"{stable_hash(key)[:20]}_{endpoint}.json"
                if cached.exists():
                    results.setdefault(key, {})[endpoint] = json.loads(cached.read_text(encoding="utf-8"))
        throttle = Throttle(args.delay)
        interrupted = aborted = False
        try:
            for index, entity in enumerate(entities, 1):
                key = entity[entity_key]
                for endpoint in endpoints:
                    if results.get(key, {}).get(endpoint, {}).get("status") in {"ok", "empty"}:
                        continue
                    result = fetch_with_retries(fetch(entity, endpoint), attempts=args.attempts, throttle=throttle,
                                                logger=logger, label=f"{key} {endpoint}", sleep=sleep)
                    atomic_write_json(snapshot_dir / f"{stable_hash(key)[:20]}_{endpoint}.json", result)
                    results.setdefault(key, {})[endpoint] = result
                logger.info("[%d/%d] %s %s", index, len(entities), key,
                            " ".join(f"{name}={results[key][name]['status']}" for name in endpoints))
        except KeyboardInterrupt:
            logger.warning("Interrupted; exporting partial outputs. Re-run with --resume to continue.")
            interrupted = True
        except AbortDownload as error:
            logger.error("Download aborted: %s. Exporting partial outputs; fix the cause, then --resume.", error)
            aborted = True
        failures = 0
        for endpoint, (path, kind) in endpoints.items():
            failures += _export_endpoint(path, kind, endpoint, keys, entity_key, results, state, universe_reference,
                                         base_metadata, script, logger)
    if interrupted:
        return EXIT_INTERRUPTED
    if aborted:
        return EXIT_ERROR
    return EXIT_INCOMPLETE if failures else EXIT_OK


def _export_endpoint(path, kind, endpoint, keys, entity_key, results, state, universe_reference, base_metadata, script, logger) -> int:
    statuses, failed = {}, 0
    with EnvelopeWriter(path, kind) as writer:
        for key in keys:
            result = results.get(key, {}).get(endpoint)
            if result is None:
                statuses[key] = {"status": "pending"}
                failed += 1
                continue
            for record in result["records"]:
                writer.add(record)
            statuses[key] = {name: value for name, value in result.items() if name != "records"}
            statuses[key]["record_count"] = len(result["records"])
            failed += result["status"] == "failed"
        metadata = dict(base_metadata, endpoint=endpoint, producer=producer(script), snapshot_id=state["snapshot_id"],
                        started_at=state["started_at"], exported_at=utc_now(), status="partial" if failed else "complete",
                        entity_key=entity_key, entities_requested=len(keys), entities_failed_or_pending=failed,
                        status_counts=_count(item["status"] for item in statuses.values()),
                        universe=universe_reference, entity_status=statuses)
        writer.publish(metadata)
    logger.info("Saved %s: %d records; %d failed/pending entities", path, writer.count, failed)
    if failed:
        logger.warning("%s failures by cause:\n  %s\nRe-run with --resume to retry only these.",
                       endpoint, "\n  ".join(failure_report(statuses)))
    return failed


def self_test_download_driver(logger: logging.Logger) -> None:
    """Offline end-to-end check of run_download: failure, partial export, resume, completion."""
    with tempfile.TemporaryDirectory() as directory:
        root = Path(directory)
        universe_path = root / "universe.json"
        entities = [{"ticker": t, "yahoo_symbol": t, "cik": normalize_cik(i + 1), "name": t, "sector": None,
                     "primary_listing": True} for i, t in enumerate(["AAA", "BBB", "CCC"])]
        write_envelope(universe_path, "universe", {"source": "self-test"}, entities)
        records, universe_reference = load_universe(universe_path)
        output = root / "out.json"
        calls = {"BBB": 0}

        def fetch(entity, endpoint):
            def run():
                if entity["ticker"] == "BBB":
                    calls["BBB"] += 1
                    if calls["BBB"] <= 2:
                        raise RetryableFetchError("temporary", retry_after=0)
                if entity["ticker"] == "CCC":
                    return {"status": "empty", "records": []}
                return {"status": "ok", "records": [{"ticker": entity["ticker"], "value": 1}]}
            return run

        args = argparse.Namespace(resume=False, overwrite=False, attempts=2, delay=0.0)
        common = dict(script=__file__, logger=logger, entities=records, entity_key="ticker",
                      universe_reference=universe_reference, endpoints={"main": (output, "broker_splits")},
                      fetch=fetch, base_metadata={"client_versions": {"x": "1"}}, sleep=lambda seconds: None)
        require(run_download(args=args, **common) == EXIT_INCOMPLETE, "Partial download must exit 2")
        reader, items = read_envelope(output, "broker_splits")
        require(reader.metadata["status"] == "partial" and len(items) == 1, "Partial export wrong")
        try:
            run_download(args=args, **common)
        except PipelineError:
            pass
        else:
            raise PipelineError("Existing output was not protected")
        args.resume = True
        require(run_download(args=args, **common) == EXIT_OK, "Resume must complete")
        reader, items = read_envelope(output, "broker_splits")
        require(reader.metadata["status"] == "complete" and len(items) == 2, "Resumed export wrong")
        require(reader.metadata["entity_status"]["CCC"]["status"] == "empty", "Empty status lost")
    for value, expected in [(Fraction(1, 4), "0.25"), (120.0, "120"), (Decimal("1.50"), "1.5"), (-3, "-3")]:
        require(decimal_text(value) == expected, "decimal_text changed")
    require(backoff_seconds(0) == 2 and backoff_seconds(10) == 60 and backoff_seconds(0, 30) == 30, "Backoff changed")
    logger.info("Download driver self-test passed")
