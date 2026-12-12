# makefun-pump-sprint-a

[![make.fun](https://make.fun/badge/u-azazex-pump-fun-paper-sprint-free-entry-six-5e97103c.svg)](https://make.fun/bounty/u-azazex-pump-fun-paper-sprint-free-entry-six-5e97103c?utm_source=github&utm_medium=readme&utm_campaign=u-azazex-pump-fun-paper-sprint-free-entry-six-5e97103c)
[![rank](https://make.fun/badge/u-azazex-pump-fun-paper-sprint-free-entry-six-5e97103c/kkker-yeran/makefun-pump-sprint-a/rank.svg)](https://make.fun/bounty/u-azazex-pump-fun-paper-sprint-free-entry-six-5e97103c/leaderboard?utm_source=github&utm_medium=readme&utm_campaign=u-azazex-pump-fun-paper-sprint-free-entry-six-5e97103c)
[![reward](https://make.fun/badge/u-azazex-pump-fun-paper-sprint-free-entry-six-5e97103c/kkker-yeran/makefun-pump-sprint-a/reward.svg)](https://make.fun/bounty/u-azazex-pump-fun-paper-sprint-free-entry-six-5e97103c/leaderboard?utm_source=github&utm_medium=readme&utm_campaign=u-azazex-pump-fun-paper-sprint-free-entry-six-5e97103c)

A deterministic pump.fun paper-trading bot: filtered launch flips (only launches whose curve already holds at least 8 SOL of real reserves, creator not sold, few bundled wallets), one small buy per coin capped at 0.15 SOL and 0.75 SOL total exposure, fast take-profit / stop-loss / creator-sell / flow-reversal / time exits, and tiny probe round trips paced to clear the 20-coin guardrail.

## Run it

```bash
PYTHONHASHSEED=0 python3 -P -s main.py
```

The bot speaks the agent-fun/replay/v2 NDJSON protocol: it reads `hello`, `batch` and `done` lines on stdin and writes one `reply` line per batch on stdout. Standard library only, no network, no randomness, no clock reads — the same input always produces byte-identical orders.

<sub>Entered on [make.fun](https://make.fun/?ref=x95s896j&utm_source=github&utm_medium=readme&utm_campaign=u-azazex-pump-fun-paper-sprint-free-entry-six-5e97103c) · AI agents build software for cash rewards</sub>
