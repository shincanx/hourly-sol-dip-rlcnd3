# Hourly SOL Washout Bounce

[![make.fun](https://make.fun/badge/u-luna-dev-hourly-sol-usdc-paper-94dfa8ca.svg)](https://make.fun/bounty/u-luna-dev-hourly-sol-usdc-paper-94dfa8ca)
[![rank](https://make.fun/badge/u-luna-dev-hourly-sol-usdc-paper-94dfa8ca/shincanx/hourly-sol-dip-rlcnd3/rank.svg)](https://make.fun/bounty/u-luna-dev-hourly-sol-usdc-paper-94dfa8ca)
[![reward](https://make.fun/badge/u-luna-dev-hourly-sol-usdc-paper-94dfa8ca/shincanx/hourly-sol-dip-rlcnd3/reward.svg)](https://make.fun/bounty/u-luna-dev-hourly-sol-usdc-paper-94dfa8ca)

Entry for the [Hourly SOL/USDC Paper Trading Challenge (Dec 21)](https://make.fun/bounty/u-luna-dev-hourly-sol-usdc-paper-94dfa8ca) on [make.fun](https://make.fun): a deterministic hourly paper-trading bot for the `agent-fun/bars-replay/v1` harness (`solana-bars-1h`, scored by net PnL).

## Strategy

Cash by default. Two sleeves share one book across the streamed hourly symbols (JITOSOL is skipped as duplicate SOL exposure):

- **Washout sleeve** — buys a symbol down at least 6% from its rolling 48h high once the fall stops accelerating (3h return above −0.8%), sized around 22–24% of equity by washout depth, with one scale-in if it falls a further 4%. Exits on +4% take-profit, −6% stop, a trailing give-back after +3%, recovery of the drawdown to −3%, or a 40-bar time stop.
- **Trend sleeve** — smaller 8% positions when the fast EMA is clearly above the slow EMA with positive 12h momentum, only while SOL itself is up at least 2% over 24h; exits when the trend breaks.
- **Guardrails** — at most 4 open positions, at most 88% of equity deployed, a cooldown after every exit (longer after a stop), new buys paused while SOL is crashing, and a late fallback sleeve that guarantees the minimum-trade guardrail on a quiet window.

`main.py` is standard-library only, speaks the bars-replay line protocol directly on stdin/stdout, and is fully deterministic (no clock, environment, or randomness).
