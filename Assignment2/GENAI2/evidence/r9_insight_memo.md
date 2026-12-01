# R9 — Delivery mix shift insight memo

Source: `hop.analytics.r9_mix_shift` (built from `hop.analytics.fact_orders`, delivered orders only).

## Question

Average delivery time across all delivered orders fell from 2026-07 to 2026-08. Did the instant and standard delivery classes each actually get faster, or is the overall number hiding something?

## Overall

Averaging across every delivered order, delivery got markedly faster month over month:

- 2026-07: 4,642 delivered orders, avg actual 31.94 minutes
- 2026-08: 4,567 delivered orders, avg actual 24.24 minutes
- Change: -7.70 minutes (-24%) — on the surface, a big operational win.

## By delivery class

Split the same delivered orders by delivery class and the picture reverses — both classes got **slower**:

| Class | 2026-07 delivered / avg minutes | 2026-08 delivered / avg minutes | Avg change |
| --- | --- | --- | --- |
| instant | 927 / 11.44 | 2,455 / 12.21 | +0.76 min |
| standard | 3,715 / 37.05 | 2,112 / 38.23 | +1.18 min |
| all | 4,642 / 31.94 | 4,567 / 24.24 | -7.70 min |

Instant orders nearly tripled (927 → 2,455) while standard orders shrank by 43% (3,715 → 2,112). Instant's share of delivered orders jumped from 19.97% in 2026-07 to 53.76% in 2026-08.

## Why the overall number misleads

The overall average is a volume-weighted blend of two very different populations: instant deliveries average ~11–12 minutes while standard deliveries average ~37–38 minutes. Between 2026-07 and 2026-08 the **mix** shifted heavily toward instant, and mix — not speed — produced the entire 7.70-minute improvement. Every operational segment actually regressed: instant slowed by 0.76 minutes and standard slowed by 1.18 minutes. This is a classic Simpson's-paradox pattern: the aggregate trend is driven by the changing proportion of fast short-distance orders, not by better fulfilment. Treating the -7.70 minutes as an operations win would credit teams for performance they did not deliver, and it would mask a genuine service-level decline in both classes.

## Recommendation

Track avg actual minutes **within each delivery class**, never only blended: report instant and standard side by side with an explicit mix-share column, so a growing instant share can never masquerade as a speed improvement. Both classes regressed month over month (instant +0.76, standard +1.18 minutes), so investigate what slowed each class in 2026-08 — rider allocation, prep times, or zone load — before celebrating the blended number. Capacity planning should also account for the instant share more than doubling, since instant orders carry the tightest promise and the highest late risk.
