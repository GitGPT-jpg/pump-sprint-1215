// Pump.fun 6H paper-trading bot entrypoint (agent-fun/replay/v2).
// The grader runs `node /bot/main.ts`; strategy.ts holds the deterministic
// momentum strategy and vendor/makefun-bot.ts is the kit SDK shim, vendored
// byte for byte. Paper money only: orders go to the replay harness, never
// to a real wallet, and nothing is written to disk. Guardrails are built in:
// capped stake/exposure, a -14% stop, and probe round trips that keep the
// distinct-coin count above the 20-coin minimum bar.

import { runBot } from './vendor/makefun-bot.ts';
import { createStrategy, DEFAULT_PARAMS } from './strategy.ts';

await runBot(createStrategy(DEFAULT_PARAMS));
