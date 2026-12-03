# Question Design v6: Three Difficulty Levels and Distractor Rules

Dec 2, 2026 · @Henry

## Overview

Each question asks a method to return the IDs of the records needed to answer it. Scoring is exact set match against the gold IDs.

| Level | Shape | Gold | Broker | EDGAR |
| --- | --- | --- | --- | --- |
| L1 | 1 entity × 1 series × 1 date | 1 | One firm's report on one ticker on one date | One metric, one period, one filing |
| L2 | 2 entities × 1 series × latest | 2 | One firm's latest report on two tickers | One metric's latest version for two companies |
| L3 | 1 entity × 2 series × 2 dates | 4 | Two firms' first and last reports on one ticker | Two metrics in two fiscal years for one company |

## Distractor rules: all levels

Every distractor must pass all of these checks. The level sections below list which distractors to generate.

- Pairs with one gold record and differs from it in exactly one field: entity, series, period or date/version.
- Has a different value from its paired gold record.
- Is not equivalent to any gold record. Firm aliases, share classes (GOOG/GOOGL), merged revenue concepts and same-day duplicates count as equivalent.
- Leaves the gold unchanged when added to the context.
- At least one distractor per question changes `private_answer` when swapped in for its paired gold. Otherwise the question is rejected.
- Where available, distractors fall both before and after the gold dates.
- Selection is deterministic: rank by answer-flipping first, then days from gold, then SHA-256 hash.

## Generation parameters

A context is the gold records plus every pool distractor dated within *r* days of any gold date, for each radius *r*. Contexts nest by radius; a context over the size cap is rejected, never trimmed.

| Parameter | Broker | EDGAR |
| --- | --- | --- |
| Radii *r* (days) | 0, 7, 14, 30, 60, 90, 180, 300, 365, 600, 730, 900 | 0, 7, 14, 30, 60, 90, 180, 300, 365, 600, 730, 900 |
| Date used for the radius | report `date` | `filed` |
| Max context size | 60 | 60 |
| Stop a level when every size 5–50 has | 30 examples | 30 examples |
| Stall stop | 20,000 candidates with no progress | 20,000 candidates with no progress |
| Candidate cap per level | 400,000 | 200,000 |
| Entity cap (`--entity-distractors`) | 5 other tickers | 15 other companies |
| Series cap (`--series-distractors`) | 6 third firms (L3) | 20 other metrics |
| Post-cutoff distractors | off (`--include-post-cutoff`) | off (`--include-post-cutoff`) |
| Window lengths | `QUESTION_WINDOW_DAYS = (30, 90, 180, 365)` (L3) | — |
| Fiscal year | — | `ANNUAL_DAYS = (350, 378)`: period length in days |
| Max fiscal-year gap | — | `MAX_FY_GAP = 3` (L3) |

The distractor mix under each level comes from the synthetic self-test data. Replace it with real figures from `python distractor_mix.py <file>.parquet`.

## Broker

Every broker question starts with this preamble. Dates are inclusive.

```text
Rules: Each record is one analyst price-target report with a date, ticker, firm, current target and prior target. A report's revision is 100 × (current target − prior target) / prior target. "As of" a date means reports dated on or before that date. A firm's "latest" report is its report with the most recent date. Return only the IDs of the records needed to answer; do not compute the answer.
```

### L1: point lookup (1 gold)

```text
What price target did {firm} set for {ticker} in its report dated {report_date}, and did it raise, cut or maintain its prior target? Return the ID of the 1 report needed.
```

Proposal: one report picked by hash from all reports; its ticker, firm and date fill the template. No cutoff.

Gold: the report matching (ticker, firm, report\_date). Rejected if the firm has two reports on that ticker that day, or the firm's name has an alias on that ticker.

Distractors (all pair with the one gold report):

- **Date:** every other report by the same firm on the same ticker, from both earlier and later dates.
- **Series:** every report by other firms on the same ticker, any date. Firms equal to the gold firm after removing case and punctuation are excluded.
- **Entity:** every report by the same firm on up to 5 other tickers with a different CIK. Tickers are ranked by the firm's nearest report to the gold date, ties broken by hash.

Mix (synthetic): date 8.7%, series 37.5%, entity 53.9%. All change the answer; mean context size 24.9.

### L2: latest report on two tickers (2 gold)

```text
As of {cutoff}, take {firm}'s latest report on {ticker_a} and its latest report on {ticker_b}. In which of the two reports did {firm} revise its target by the larger percentage? Return the IDs of the 2 reports needed.
```

Proposal: the cutoff is a hash-picked day between the first and last report dates. The firm is hash-picked among firms covering at least 2 tickers. `ticker_a` is hash-picked among tickers the firm covered by the cutoff; `ticker_b` among those with a different CIK.

Gold: the firm's latest report on each ticker as of the cutoff. Rejected on a same-day tie or equal revisions.

Distractors (per ticker, paired with that ticker's gold report unless stated):

- **Date:** every earlier report by the firm on the ticker, dated on or before the cutoff.
- **Post-cutoff (flag only):** the firm's first report on the ticker after the cutoff.
- **Series:** every report by other firms on the ticker as of the cutoff.
- **Entity:** every report by the firm as of the cutoff on up to 5 other tickers (different CIK, nearest report to the cutoff first). Pairs with whichever gold it flips.

Mix (synthetic): date 9.5%, series 52.3%, entity 38.3%. 47.7% change the answer; mean context size 26.7.

### L3: two firms' change of view on one ticker (4 gold)

```text
Between {window_start} and {window_end}, which firm turned more bullish on {ticker}: {firm_1} or {firm_2}? Measure each firm's change as the percentage change in its current target from its first report in that period to its last. Return the IDs of the 4 reports needed.
```

Proposal: one report picked by hash sets the ticker and `window_end` (its date). The window length is hash-picked from `QUESTION_WINDOW_DAYS = (30, 90, 180, 365)` days; `window_start` = `window_end` − length. Two firms are hash-picked among firms with at least 2 report dates on the ticker in the window.

Gold: each firm's first and last report in the window. A smaller cut counts as more bullish. Rejected on equal changes, or if a stock split of the ticker falls after `window_start` and on or before `window_end`.

Distractors (per firm, paired with its first or last gold report, whichever it flips):

- **Date (inside):** every other report by the firm on the ticker inside the window.
- **Date (boundary):** the firm's last report before `window_start` and first report after `window_end`.
- **Series:** every report in the window by up to 6 third firms on the ticker (hash order).
- **Entity:** the firm's first and last in-window report on up to 5 other tickers (different CIK, nearest report to `window_end` first) that have 2 distinct report dates in the window.

Mix (synthetic): date inside 18.2%, date boundary 4.2%, series 45.0%, entity 32.5%. 47.3% change the answer; mean context size 32.0.

## EDGAR

Every EDGAR question starts with this preamble. `{metric}` is the item family's label, for example "Revenue".

```text
Rules: Each record is one value of one financial metric, for one company and one period, as reported in one SEC filing (10-K, 10-K/A, 10-Q or 10-Q/A). The same period can be reported in several filings with different values; each is a version. A "fiscal year ending in YYYY" is a period of 350 to 378 days whose end date falls in calendar year YYYY. "As of" a date means filings filed on or before that date. The "latest version" of a figure is the record for that exact company, metric, unit and period with the most recent filed date as of the cutoff. Return only the IDs of the records needed to answer; do not compute the answer.
```

### L1: point lookup (1 gold)

```text
In the {form} filed on {filed} (accession {accn}), what {metric} did {company} report for the period {period_start} to {period_end}? Return the ID of the 1 record needed.
```

Proposal: a series (company, concept, unit, period) is hash-picked among series with at least 2 distinct values across filings; one of its filings is hash-picked. No cutoff.

Gold: the record for that series in that accession. Rejected if the same filing reports another concept of the same metric family for the same period.

Distractors (all pair with the one gold record):

- **Version:** every other filing of the same series, earlier and later.
- **Period:** the same concept for every other period in the same filing.
- **Series:** up to 20 other metric families for the same period in the same filing (hash order).
- **Entity:** every version of the same metric family, unit and exact period from up to 15 other companies, nearest filing to the gold first.

Mix (synthetic): entity 49.9%, series 39.5%, period 5.4%, version 5.3%. All change the answer; mean context size 12.3.

### L2: latest annual figure for two companies (2 gold)

```text
As of {cutoff}, using the latest version of each figure, which reported the higher {metric} for its fiscal year ending in {fy}: {company_a} or {company_b}? Return the IDs of the 2 records needed.
```

Proposal: a (metric family, fiscal year) is hash-picked among those where at least 2 companies have exactly one annual series. Two companies are hash-picked. The cutoff is hash-picked among the two series' filing days on or after each one's first filing.

Gold: the latest version of each company's annual figure as of the cutoff. One metric only, not a ratio. Rejected on equal values, or if a company has two annual concepts or periods for that year.

Distractors (per company, paired with its gold unless stated):

- **Version:** every earlier version of the same figure filed on or before the cutoff.
- **Post-cutoff (flag only):** the first version filed after the cutoff.
- **Period:** the latest version as of the cutoff of the same concept for fiscal years `fy` − 1 and `fy` + 1, and of every quarterly or year-to-date period ending in `fy`.
- **Series:** every version, as of the cutoff, of up to 20 other metric families with the identical fiscal-year period (hash order).
- **Entity:** every version, as of the cutoff, of the same figure for up to 15 other companies, nearest filing to a gold first. Pairs with whichever gold it flips.

Mix (synthetic): series 62.4%, entity 18.0%, period 16.8%, version 2.7%. 50.4% change the answer; mean context size 24.2.

### L3: two metrics' growth for one company (4 gold)

```text
As of {cutoff}, using the latest version of each figure, did {company}'s {metric_1} grow faster or slower than its {metric_2} from its fiscal year ending in {fy_start} to its fiscal year ending in {fy_end}? Return the IDs of the 4 records needed.
```

Proposal: a (company, metric pair) is hash-picked among pairs both reported in two fiscal years at most `MAX_FY_GAP = 3` apart. `fy_end` is hash-picked among such years, `fy_start` among shared years 1–3 before it, and the cutoff among the four series' filing days.

Metric pairs (`METRIC_PAIRS`): revenue vs cost of revenue; revenue vs SG&A expense (operating leverage); revenue vs R&D expense; revenue vs operating income; revenue vs net income; net income vs operating cash flow (earnings quality); operating cash flow vs capital expenditure; gross profit vs SG&A expense.

Gold: the latest version of both metrics in both fiscal years. Rejected if a start value is zero or negative, or growth rates are equal.

Distractors (per metric, paired with the start or end gold, whichever it flips):

- **Version:** every earlier version of each of the four figures.
- **Post-cutoff (flag only):** the first version of each figure filed after the cutoff.
- **Period:** the latest version of the same concept for `fy_start` − 1, `fy_end` + 1 and every year between, plus every quarterly or year-to-date period ending in `fy_start` or `fy_end`.
- **Series:** every version, as of the cutoff, of up to 20 other metric families reported for both identical fiscal-year periods (hash order).

Mix (synthetic): series 56.4%, period 36.9%, version 6.7%. 69.4% change the answer; mean context size 26.0.

## Sources

- [Financial-Agentic-Memory-V6 repository](https://github.com/henry09027/Financial-Agentic-Memory-V6)
- [QUESTION\_DESIGN.md](https://github.com/henry09027/Financial-Agentic-Memory-V6/blob/main/QUESTION_DESIGN.md)
