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

## Broker

Every broker question starts with this preamble. Dates are inclusive.

```text
Rules: Each record is one analyst price-target report with a date, ticker, firm, current target and prior target. A report's revision is 100 × (current target − prior target) / prior target. "As of" a date means reports dated on or before that date. A firm's "latest" report is its report with the most recent date. Return only the IDs of the records needed to answer; do not compute the answer.
```

### L1: point lookup (1 gold)

```text
What price target did {firm} set for {ticker} in its report dated {report_date}, and did it raise, cut or maintain its prior target? Return the ID of the 1 report needed.
```

Gold: the report matching (ticker, firm, report\_date). Rejected if the firm has two reports on that ticker that day.

Distractors:

- **Date:** the same firm's other reports on the same ticker, from both earlier and later dates.
- **Series:** other firms' reports on the same ticker on the same day or nearest days.
- **Entity:** the same firm's reports on other tickers on the same day or nearest days.

### L2: latest report on two tickers (2 gold)

```text
As of {cutoff}, take {firm}'s latest report on {ticker_a} and its latest report on {ticker_b}. In which of the two reports did {firm} revise its target by the larger percentage? Return the IDs of the 2 reports needed.
```

Gold: the firm's latest report on each ticker as of the cutoff. Rejected on a same-day tie or equal revisions.

Distractors (per ticker):

- **Date:** the firm's second-latest and earlier reports on the ticker, dated on or before the cutoff.
- **Post-cutoff (optional flagged variant):** the firm's first report on the ticker after the cutoff.
- **Series:** other firms' latest reports on the ticker as of the cutoff.
- **Entity:** the firm's latest report on a third ticker as of the cutoff.

### L3: two firms' change of view on one ticker (4 gold)

```text
Between {window_start} and {window_end}, which firm turned more bullish on {ticker}: {firm_1} or {firm_2}? Measure each firm's change as the percentage change in its current target from its first report in that period to its last. Return the IDs of the 4 reports needed.
```

Gold: each firm's first and last report in the window. A smaller cut counts as more bullish. Rejected on equal changes, or if the window spans a stock split.

Distractors (per firm):

- **Date (inside):** the firm's second and second-to-last reports in the window.
- **Date (boundary):** the firm's last report before `window_start` and first report after `window_end`.
- **Series:** a third firm's first and last reports on the ticker in the window.
- **Entity:** the same firm's first and last reports on another ticker in the window.

## EDGAR

Every EDGAR question starts with this preamble. `{metric}` is the item family's label, for example "Revenue".

```text
Rules: Each record is one value of one financial metric, for one company and one period, as reported in one SEC filing (10-K, 10-K/A, 10-Q or 10-Q/A). The same period can be reported in several filings with different values; each is a version. A "fiscal year ending in YYYY" is a period of 350 to 378 days whose end date falls in calendar year YYYY. "As of" a date means filings filed on or before that date. The "latest version" of a figure is the record for that exact company, metric, unit and period with the most recent filed date as of the cutoff. Return only the IDs of the records needed to answer; do not compute the answer.
```

### L1: point lookup (1 gold)

```text
In the {form} filed on {filed} (accession {accn}), what {metric} did {company} report for the period {period_start} to {period_end}? Return the ID of the 1 record needed.
```

Gold: the record matching (cik, item, unit, start, end, accn). Kept only if the period has at least 2 versions with distinct values.

Distractors:

- **Version:** the same figure from other filings, both earlier and later.
- **Period:** the same metric for other periods in the same filing, such as the prior year or a quarter.
- **Series:** a different metric for the same period in the same filing.

### L2: latest annual figure for two companies (2 gold)

```text
As of {cutoff}, using the latest version of each figure, which reported the higher {metric} for its fiscal year ending in {fy}: {company_a} or {company_b}? Return the IDs of the 2 records needed.
```

Gold: the latest version of each company's annual figure as of the cutoff. Use a single metric, not a ratio.

Distractors (per company):

- **Version:** earlier versions of the same annual figure.
- **Post-cutoff (optional flagged variant):** the first version filed after the cutoff.
- **Period:** the same metric for the adjacent fiscal year, and for quarterly or year-to-date periods ending in `{fy}`.
- **Series:** a different metric for the same fiscal year.
- **Entity:** a third company's latest version of the same annual figure.

### L3: two metrics' growth for one company (4 gold)

```text
As of {cutoff}, using the latest version of each figure, did {company}'s {metric_1} grow faster or slower than its {metric_2} from its fiscal year ending in {fy_start} to its fiscal year ending in {fy_end}? Return the IDs of the 4 records needed.
```

Gold: the latest version of both metrics in both fiscal years. Rejected if a start value is zero or growth rates are equal. Recommended metric pairs: Revenue vs SG&A expense (operating leverage) and Net income vs Operating cash flow (earnings quality).

Distractors (per metric):

- **Version:** earlier versions of each of the two annual figures.
- **Post-cutoff (optional flagged variant):** the first version filed after the cutoff.
- **Period:** the fiscal years just outside the range (`fy_start` − 1, `fy_end` + 1) and any in between, plus quarterly periods ending in either fiscal year.
- **Series:** a third, related metric in the same two fiscal years.

## Sources

- [Financial-Agentic-Memory-V6 repository](https://github.com/henry09027/Financial-Agentic-Memory-V6)
- [QUESTION\_DESIGN.md](https://github.com/henry09027/Financial-Agentic-Memory-V6/blob/main/QUESTION_DESIGN.md)
