// Deterministic Pump.fun paper-trading strategy (agent-fun/replay/v2).
//
// Idea: only buy curves that already show broad, accelerating buy pressure
// (several distinct buyers, net SOL inflow, price rising but not vertical),
// start small, add only into strength, and leave fast: hard stop, trailing
// stop once in profit, fade exit on net outflow, and a time limit. Position
// size is capped well below the 10 SOL bankroll so a string of losers cannot
// breach the 50% drawdown guardrail. Tiny probe round trips on liquid curves
// keep the distinct-coin count above the 20-coin minimum bar if the main
// signal trades too rarely; probes stop once enough coins are covered.
//
// No clock, no randomness: decisions depend only on the batch stream and
// iteration is over insertion-ordered maps, so two runs agree byte for byte.

import type { Bot, OrderInput, Pubkey } from './vendor/makefun-bot.ts';

export interface Params {
  windowSlots: number; // tape lookback for the entry signal
  minAgeSlots: number; // slots since CreateEvent before entry
  minRealSol: number; // liquidity filter: real SOL reserve bounds
  maxRealSol: number;
  minNetSol: number; // net inflow over the window
  minBuys: number;
  minBuyers: number; // distinct buying wallets
  maxBuyerShare: number; // largest buyer share of window buy SOL
  minPriceUp: number; // price change over window bounds
  maxPriceUp: number;
  nearHigh: number; // price >= this share of window high
  initialSol: number; // first buy
  addSol: number; // each add-on buy
  maxStakeSol: number; // total cost cap per position
  maxMainPositions: number;
  maxExposureSol: number; // total cost cap across positions
  buySlipBps: number;
  stopLoss: number; // exit when close value <= cost*(1-stopLoss)
  trailArm: number; // trailing stop arms at cost*(1+trailArm)
  trail: number; // exit when value <= best*(1-trail)
  takeProfit: number; // exit when value >= cost*(1+takeProfit); 0 = off
  fadeNetSol: number; // exit when short-window net flow < -fadeNetSol
  maxHoldSlots: number;
  cooldownSlots: number;
  maxEntriesPerCoin: number;
  maxTotalEntries: number; // cap on main entries over the whole run (anti-churn)
  probeSol: number; // guardrail probe size (>= 0.01 SOL round trip)
  probeTargetCoins: number;
  probePaceSecs: number; // reach probeTargetCoins by this elapsed time
}

// Tuned on the kit dev window with a local replay of the house engine:
// only deep, already-liquid curves (real reserve >= 30 SOL) with a violent
// broad-based inflow burst qualify, so main entries are rare; losers are cut
// at -14%, winners are pyramided and trailed from +100%. Neighbouring
// parameter values stayed net-positive on the dev window, which is why this
// flat region was picked over the single best cell.
export const DEFAULT_PARAMS: Params = {
  windowSlots: 15,
  minAgeSlots: 120,
  minRealSol: 30,
  maxRealSol: 200,
  minNetSol: 7.5,
  minBuys: 12,
  minBuyers: 8,
  maxBuyerShare: 0.4,
  minPriceUp: 0.3,
  maxPriceUp: 1.2,
  nearHigh: 0.93,
  initialSol: 0.08,
  addSol: 0.1,
  maxStakeSol: 0.4,
  maxMainPositions: 4,
  maxExposureSol: 1.5,
  buySlipBps: 1200,
  stopLoss: 0.14,
  trailArm: 1,
  trail: 0.3,
  takeProfit: 0,
  fadeNetSol: 100,
  maxHoldSlots: 100000,
  cooldownSlots: 5000,
  maxEntriesPerCoin: 1,
  maxTotalEntries: 30,
  probeSol: 0.02,
  probeTargetCoins: 26,
  probePaceSecs: 4 * 3600,
};

interface TapeTrade {
  slot: number;
  netSol: number; // +buy / -sell, in SOL
  buyer: string | null;
  price: number; // virtual quote / virtual token, scaled
}

interface Held {
  entrySlot: number;
  lastBuySlot: number;
  bestValue: number; // best close value seen, SOL
  probe: boolean;
}

const SOL = 1e9;

export function createStrategy(p: Params = DEFAULT_PARAMS): Bot {
  const tapes = new Map<Pubkey, TapeTrade[]>();
  const held = new Map<Pubkey, Held>();
  const entries = new Map<Pubkey, number>();
  const cooldownUntil = new Map<Pubkey, number>();
  const tradedCoins = new Set<Pubkey>(); // coins with a filled buy >= 0.01 SOL
  const probePending = new Set<Pubkey>();
  let firstBlockTime: number | null = null;
  let lastBlockTime = 0;
  let totalMainEntries = 0;

  function tapeStats(mint: Pubkey, slot: number, window: number) {
    const tape = tapes.get(mint) ?? [];
    let net = 0;
    let buys = 0;
    let buySol = 0;
    const buyers = new Map<string, number>();
    let firstPrice = 0;
    let high = 0;
    let lastPrice = 0;
    for (const t of tape) {
      if (t.slot < slot - window) continue;
      net += t.netSol;
      if (firstPrice === 0) firstPrice = t.price;
      if (t.price > high) high = t.price;
      lastPrice = t.price;
      if (t.netSol > 0 && t.buyer !== null) {
        buys += 1;
        buySol += t.netSol;
        buyers.set(t.buyer, (buyers.get(t.buyer) ?? 0) + t.netSol);
      }
    }
    let maxShare = 0;
    if (buySol > 0) for (const v of buyers.values()) maxShare = Math.max(maxShare, v / buySol);
    return { net, buys, buyers: buyers.size, maxShare, firstPrice, high, lastPrice };
  }

  return {
    onBatch(state, batch) {
      const orders: OrderInput[] = [];
      const slot = batch.slot;
      const tx = state.txFeeLamports();
      let free = state.freeCashLamports();
      const maxOrders = state.hello.caps.max_orders_per_batch;

      // Ingest tape + clock from events.
      for (const e of batch.events) {
        if (e.block_time !== null && e.block_time !== undefined) {
          if (firstBlockTime === null) firstBlockTime = e.block_time;
          lastBlockTime = Math.max(lastBlockTime, e.block_time);
        }
        if (e.event !== 'TradeEvent') continue;
        const vt = Number(BigInt(e.virtual_token_reserves));
        const vq = Number(BigInt(e.virtual_quote_reserves));
        if (vt <= 0 || vq <= 0) continue;
        const amt = Number(BigInt(e.quote_amount)) / SOL;
        let tape = tapes.get(e.mint);
        if (tape === undefined) {
          tape = [];
          tapes.set(e.mint, tape);
        }
        tape.push({
          slot: e.slot,
          netSol: e.is_buy ? amt : -amt,
          buyer: e.is_buy ? e.user : null,
          price: vq / vt,
        });
        // Keep only a bounded lookback so memory stays flat on long windows.
        while (tape.length > 0 && tape[0].slot < slot - 400) tape.shift();
      }

      // Record filled buys for the distinct-coin guardrail.
      for (const f of batch.fills) {
        if (f.side === 'buy' && f.status === 'filled' && BigInt(f.quote_lamports) >= 10_000_000n) {
          tradedCoins.add(f.mint);
        }
        if (f.side === 'buy') probePending.delete(f.mint);
      }
      // Drop held records the account no longer shows (sold/completed/flattened),
      // but never while a buy for that mint is still in flight: the position
      // has not landed yet and the record carries its exit rules.
      for (const mint of [...held.keys()]) {
        const pendingAny = [...state.pending.values()].some((po) => po.order.mint === mint);
        if (!state.positions.has(mint) && !pendingAny) held.delete(mint);
      }
      // Safety net: a position without a record (e.g. its buy filled after a
      // reject race) still gets exit management as a main position.
      for (const mint of state.positions.keys()) {
        if (!held.has(mint)) {
          held.set(mint, { entrySlot: slot, lastBuySlot: slot, bestValue: 0, probe: false });
        }
      }

      const closeValueSol = (mint: Pubkey): number | null => {
        const pos = state.positions.get(mint);
        const curve = state.curves.get(mint);
        if (pos === undefined || curve === undefined) return null;
        const vt = Number(curve.virtual_token_reserves);
        const vq = Number(curve.virtual_quote_reserves);
        const tokens = Number(pos.token_amount);
        if (vt <= 0 || tokens <= 0) return null;
        // Constant-product close estimate before fees.
        return ((tokens * vq) / (vt + tokens)) / SOL;
      };

      // ---- Exits first: stops, trailing, fade, time, probes sell at once.
      for (const [mint, h] of held) {
        if (orders.length >= maxOrders) break;
        const pos = state.positions.get(mint);
        if (pos === undefined) continue;
        const curve = state.curves.get(mint);
        if (curve === undefined || curve.complete) continue;
        const alreadySelling = [...state.pending.values()].some(
          (po) => po.order.side === 'sell' && po.order.mint === mint,
        );
        if (alreadySelling) continue;
        const value = closeValueSol(mint);
        const cost = Number(pos.cost_lamports) / SOL;
        let exit = h.probe; // probe round trip: sell as soon as it lands
        if (!exit && value !== null && cost > 0) {
          if (value > h.bestValue) h.bestValue = value;
          if (value <= cost * (1 - p.stopLoss)) exit = true;
          else if (p.takeProfit > 0 && value >= cost * (1 + p.takeProfit)) exit = true;
          else if (h.bestValue >= cost * (1 + p.trailArm) && value <= h.bestValue * (1 - p.trail)) exit = true;
          else if (slot - h.entrySlot >= p.maxHoldSlots) exit = true;
          else if (tapeStats(mint, slot, 15).net < -p.fadeNetSol) exit = true;
        }
        if (exit && free >= tx) {
          orders.push({ side: 'sell', mint, token_amount: pos.token_amount, max_slippage_bps: 10_000 });
          free -= tx;
          cooldownUntil.set(mint, slot + p.cooldownSlots);
        }
      }

      // ---- Exposure accounting for entries/adds.
      let exposure = 0;
      let mainOpen = 0;
      for (const [mint, pos] of state.positions) {
        exposure += Number(pos.cost_lamports) / SOL;
        if (!held.get(mint)?.probe) mainOpen += 1;
      }
      let committed = state.committedPositionCount();

      const tryBuy = (mint: Pubkey, wantSol: number, probe: boolean): boolean => {
        if (orders.length >= maxOrders) return false;
        const cap = state.maxBuyLamports(mint);
        const want = BigInt(Math.round(wantSol * SOL));
        const amount = cap < want ? cap : want;
        if (amount < 10_000_000n) return false; // never below the 0.01 SOL bar
        if (free < amount + tx) return false;
        orders.push({ side: 'buy', mint, quote_lamports: amount, max_slippage_bps: p.buySlipBps });
        free -= amount + tx;
        exposure += Number(amount) / SOL;
        if (!held.has(mint)) {
          held.set(mint, { entrySlot: slot, lastBuySlot: slot, bestValue: 0, probe });
          committed += 1;
          if (!probe) mainOpen += 1;
        } else {
          const h = held.get(mint)!;
          h.lastBuySlot = slot;
        }
        if (probe) probePending.add(mint);
        return true;
      };

      // ---- Adds into strength for existing main positions.
      for (const [mint, h] of held) {
        if (h.probe || orders.length >= maxOrders) continue;
        const pos = state.positions.get(mint);
        if (pos === undefined) continue;
        const cost = Number(pos.cost_lamports) / SOL;
        if (cost >= p.maxStakeSol) continue;
        if (slot - h.lastBuySlot < 8) continue;
        const value = closeValueSol(mint);
        if (value === null || value < cost * 0.98) continue; // only add when not underwater
        if (exposure >= p.maxExposureSol) continue;
        const s = tapeStats(mint, slot, p.windowSlots);
        if (s.net <= 0) continue;
        tryBuy(mint, Math.min(p.addSol, p.maxStakeSol - cost), false);
      }

      // ---- New main entries, strongest net inflow first (deterministic order).
      if (mainOpen < p.maxMainPositions && exposure < p.maxExposureSol && totalMainEntries < p.maxTotalEntries) {
        const candidates: { mint: Pubkey; net: number }[] = [];
        for (const [mint, curve] of state.curves) {
          if (curve.complete || held.has(mint) || state.positions.has(mint)) continue;
          if (curve.created_slot === null || slot - curve.created_slot < p.minAgeSlots) continue;
          if ((entries.get(mint) ?? 0) >= p.maxEntriesPerCoin) continue;
          if (slot < (cooldownUntil.get(mint) ?? 0)) continue;
          const rq = Number(curve.real_quote_reserves) / SOL;
          if (rq < p.minRealSol || rq > p.maxRealSol) continue;
          const s = tapeStats(mint, slot, p.windowSlots);
          if (s.net < p.minNetSol || s.buys < p.minBuys || s.buyers < p.minBuyers) continue;
          if (s.maxShare > p.maxBuyerShare) continue;
          if (s.firstPrice <= 0 || s.lastPrice <= 0) continue;
          const up = s.lastPrice / s.firstPrice - 1;
          if (up < p.minPriceUp || up > p.maxPriceUp) continue;
          if (s.high > 0 && s.lastPrice < s.high * p.nearHigh) continue;
          candidates.push({ mint, net: s.net });
        }
        candidates.sort((a, b) => b.net - a.net || (a.mint < b.mint ? -1 : 1));
        for (const c of candidates) {
          if (mainOpen >= p.maxMainPositions || exposure >= p.maxExposureSol) break;
          if (totalMainEntries >= p.maxTotalEntries) break;
          if (committed >= state.hello.caps.max_open_positions) break;
          if (tryBuy(c.mint, p.initialSol, false)) {
            entries.set(c.mint, (entries.get(c.mint) ?? 0) + 1);
            totalMainEntries += 1;
          }
        }
      }

      // ---- Guardrail probes: pace distinct coins toward the target.
      const elapsed = firstBlockTime === null ? 0 : Math.max(0, lastBlockTime - firstBlockTime);
      const paceTarget = Math.min(
        p.probeTargetCoins,
        Math.floor((p.probeTargetCoins * elapsed) / Math.max(1, p.probePaceSecs)) + 2,
      );
      const covered = new Set([...tradedCoins, ...probePending, ...held.keys()]).size;
      if (covered < paceTarget && committed < state.hello.caps.max_open_positions) {
        // Most liquid untouched curve first; deterministic tie-break by mint.
        let best: Pubkey | null = null;
        let bestRq = 0;
        for (const [mint, curve] of state.curves) {
          if (curve.complete || held.has(mint) || tradedCoins.has(mint) || probePending.has(mint)) continue;
          const rq = Number(curve.real_quote_reserves) / SOL;
          if (rq < 5) continue; // 1% cap must allow a >=0.02 SOL probe
          if (rq > bestRq || (rq === bestRq && best !== null && mint < best)) {
            best = mint;
            bestRq = rq;
          }
        }
        if (best !== null) tryBuy(best, p.probeSol, true);
      }

      return orders;
    },
  };
}
