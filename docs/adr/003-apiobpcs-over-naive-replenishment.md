# ADR 003: APIOBPCS Controller over Naive Order-Up-To Replenishment

## Status
Accepted

## Context
- Multi-echelon supply chains suffer from the Bullwhip Effect: upstream variance amplification where $\text{BWR}_k = \frac{\text{Var}(O_t^{(k)})}{\text{Var}(D_t)} > 1.0$.
- Classical Naive Order-Up-To (OUT) policies ($O_t = D_t + (S - I_t - W_t)$) react proportionally to single-period demand shocks, causing high-amplitude order oscillations upstream ($\text{BWR} > 2.0$, reaching $> 300$ in 4-echelon networks).
- Supply chain stability requires dampening order variance while maintaining zero long-term inventory drift.

## Decision
- Replace reactive OUT ordering with APIOBPCS (Automatic Pipeline, Inventory and Order Based Production Control System).
- Replenishment decision equation:
  $$O_t = \max\left(0.0, \hat{D}_t + \frac{\text{TIN} - I_t}{T_i} + \frac{\text{DWIP}_t - W_t}{T_w}\right)$$
- Control parameters:
  - $\hat{D}_t = \alpha D_t + (1 - \alpha) \hat{D}_{t-1}$ (EWMA demand smoothing, $\alpha = 0.1$)
  - $T_i = 40.0$ (Inventory recovery time constant)
  - $T_w = 2.0$ (Pipeline work-in-progress feedback time constant)
  - $\text{DWIP}_t = \hat{D}_t \times L$ (Dynamic work-in-progress target based on lead time $L$)

## Technical Consequences & Guarantees
- **Bullwhip Dampening**: Factory order variance is strictly controlled: $\text{BWR}_{\text{APIOBPCS}} \le 1.0$ under step-demand shocks ($D_t: 100 \to 200$) and sinusoidal volatility.
- **Pipeline Feedback Stability**: Explicit pipeline error term $\frac{\text{DWIP}_t - W_t}{T_w}$ prevents open-loop over-ordering during transit lead-time delays.
- **Chaos Resilience**: System maintains $\text{BWR} \le 1.0$ under 3x transit delays, duplicate dispatches, and transient demand pulses.
