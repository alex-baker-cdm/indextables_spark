# latency regression

Clone the pinned commit and run `python case_search.py watch --once --dry-run` against the same dataset and JAR. Compare only the affected route and config, separating first-call startup from warm queries; check whether workload, errors or runtime changed before attributing the regression. Select one real lever and run `python case_search.py round candidates/<file>.yaml --iterations 9`; bring back before/after p95, estimated cost and parity, including evidence if the result does not reproduce.
