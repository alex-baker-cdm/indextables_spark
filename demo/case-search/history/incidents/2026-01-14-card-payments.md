# 2026-01-14 card payments: gateway timeout

## Alert

`payment_failure_spike` fired for `card/payments` on 2026-01-14 in the synthetic `payment-events/v1` dataset. The daily summary showed 503 failures in 23,810 attempts (2.1126%), up from 23 failures (0.0966%) on each of the previous 13 days. There were 480 excess failures; p95 latency was 162 ms.

## Parallel investigation

| Hypothesis | Verdict | Evidence |
| --- | --- | --- |
| [Processor timeout](https://devin-gtm.devinenterprise.com/sessions/9b33b4c9ed3a4b42bf33b4621c3dad4e) | Confirmed | All 480 `PROCESSOR_TIMEOUT` events were failed card payments on January 14. They took 350 ms against the 200 ms limit and account for all 480 excess failures. The other 23 failures were ordinary declines. The timeouts affected about 2% of attempts, so they were visible in the tail (p98 was 350 ms), not at p95. |
| [Gateway upgrade](https://devin-gtm.devinenterprise.com/sessions/c70b2906da9445f9b5fc29bd0659ab79) | Ruled out | None of the 100 upgrade events failed. They appeared on all 14 days and across products, and 72 timeouts occurred before the first upgrade event. |
| [Retry queue](https://devin-gtm.devinenterprise.com/sessions/4d1475e8aa7e42c9be92d657464c62ec) | Ruled out | All 101 retry-queue matches were `ok`; none accounted for the 480 excess failures. |

## Fix and replay

Raise `gateway_timeout_ms` from 200 to 500 in [payment-service.yaml](../../payment-service.yaml). The generator fails an event when its latency exceeds that limit; raising it leaves the simulated latency unchanged.

The 2,000,000-event replay at `s3://devin-capone-support-search-438468714515/payment-events/replay-timeout-500-9b33b4c9` returned `alerts: []`. January 14 card payments returned to 23 failures in 23,810 attempts (0.0966%); the 480 calls still took 350 ms and returned `ok`.
