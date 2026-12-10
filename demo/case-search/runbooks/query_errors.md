# query errors

Clone the pinned commit, reproduce the named probe with `python case_search.py watch --once --dry-run`, and record its error class and affected route. Check whether other routes complete and whether the error also occurs with an unchanged router; inspect authentication, prerequisites and endpoint reachability before blaming query code. Return a minimal repro or, if transient, when it cleared; do not include credentials or raw payloads in evidence.
