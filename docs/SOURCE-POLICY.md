# Source policy

Nothing in this repository derives from employer-confidential material.

Every design decision here traces to publicly documented engineering practice or
to original work in `src/`. Targets, thresholds and catalogues are *data*, not
vendor figures — they are typical industry values chosen to make the code
demonstrable, and every one of them is a parameter you are expected to replace.

## Excluded from any public repository

- Customer names attached to solution designs, bid strategy or pricing
- Vendor part numbers, model numbers or internal specifications
- Interface specs, message schemas or protocol details from a customer programme
- Site locations, network topology, credentials, IP ranges, hostnames
- Anything sourced from an internal knowledge base or customer deliverable,
  **regardless of how heavily it has been paraphrased**

## Why this exists

A portfolio exists to get its author hired. A portfolio that leaks a current
employer's operational material does the opposite, permanently. The transferable
asset is the engineering judgement — and demonstrating it never requires naming
a customer or reproducing a runbook.

## Gate

`scripts/check-sources.sh` runs in CI on every push. It fails the build on any
restricted identifier. It is not advisory.
