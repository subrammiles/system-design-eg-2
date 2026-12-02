// The table as a DETERMINISTIC STATE MACHINE (no-limit Texas Hold'em).
//   decide(state, command, ctx) -> events        validation + rules; may throw GameError
//   apply(state, event)         -> state         pure; the ONLY way state changes
//   replay(events)              =  the table      (crash recovery, audit, hand history)
// Randomness enters only through HAND_STARTED.serverSeed (a CSPRNG value recorded IN the event), so a
// replay deals exactly the same cards.
import { commitment, compare, evaluate, shuffle } from './cards.js';

export class GameError extends Error { constructor(code, message) { super(message); this.code = code; } }
const clone = (x) => structuredClone(x);

export function initTable(id, { sb = 5, bb = 10, maxSeats = 6, minBuyIn = 200, maxBuyIn = 2000 } = {}) {
  return { id, cfg: { sb, bb, maxSeats, minBuyIn, maxBuyIn }, seats: Array(maxSeats).fill(null), button: -1, handNo: 0, hand: null, last: null, version: 0 };
}
// ------------------------------------------------------------------ seat helpers
const order = (st, from) => Array.from({ length: st.cfg.maxSeats }, (_, i) => (from + 1 + i) % st.cfg.maxSeats); // seats after `from`, wrapping
const nextOf = (st, from, ok) => order(st, from).find(ok);
const inHand = (h, s) => h.seatsIn.includes(s) && !h.folded.includes(s);
const canAct = (st, s) => inHand(st.hand, s) && !st.hand.allIn.includes(s);
export const pot = (h) => Object.values(h.committed).reduce((a, b) => a + b, 0);
export const seatOf = (st, user) => st.seats.findIndex((x) => x?.user === user);

/** Who still has to act this betting round (null = round over). */
function nextToAct(st, from) {
  const h = st.hand;
  const contenders = h.seatsIn.filter((s) => !h.folded.includes(s));
  if (contenders.length <= 1) return null;
  const needs = (s) => canAct(st, s) && (!h.acted.includes(s) || (h.bets[s] ?? 0) < h.currentBet);
  const actors = contenders.filter((s) => !h.allIn.includes(s));
  // one player left with chips who already matches the bet: nobody to bet against
  if (actors.length <= 1 && actors.every((s) => (h.bets[s] ?? 0) >= h.currentBet)) return null;
  return nextOf(st, from, needs) ?? null;
}

// ------------------------------------------------------------------ decide
export function decide(st, cmd, ctx = {}) {
  const h = st.hand;
  switch (cmd.type) {
    case 'SIT': {
      if (seatOf(st, cmd.user) >= 0) throw new GameError('ALREADY_SEATED', 'already at this table');
      const seat = cmd.seat ?? st.seats.findIndex((x) => x === null);
      if (seat < 0 || seat >= st.cfg.maxSeats || st.seats[seat]) throw new GameError('SEAT_TAKEN', 'no free seat');
      if (cmd.stack < st.cfg.minBuyIn || cmd.stack > st.cfg.maxBuyIn) throw new GameError('BAD_BUYIN', `buy-in must be ${st.cfg.minBuyIn}-${st.cfg.maxBuyIn}`);
      return [{ type: 'SEATED', seat, user: cmd.user, name: cmd.name, stack: cmd.stack, clientSeed: cmd.clientSeed, ip: cmd.ip ?? null, txn: cmd.txn ?? null }];
    }
    case 'LEAVE': {
      const s = seatOf(st, cmd.user);
      if (s < 0) throw new GameError('NOT_SEATED', 'not at this table');
      const pre = h && inHand(h, s) ? actEvents(st, s, { action: 'fold' }, true) : [];
      let after = st; for (const e of pre) after = apply(after, e);
      return [...pre, { type: 'LEFT', seat: s, user: cmd.user, stack: after.seats[s].stack }];
    }
    case 'SIT_OUT': case 'SIT_IN': {
      const s = seatOf(st, cmd.user);
      if (s < 0) return [];
      const out = cmd.type === 'SIT_OUT';
      if (st.seats[s].sittingOut === out) return [];
      const ev = [{ type: out ? 'SAT_OUT' : 'SAT_IN', seat: s }];
      if (out && h && h.toAct === s) return [...ev, ...actEvents(apply(st, ev[0]), s, { action: 'fold' }, true)];
      return ev;
    }
    case 'START': {
      if (h) return [];
      const ready = st.seats.map((x, i) => (x && !x.sittingOut && x.stack > 0 ? i : -1)).filter((i) => i >= 0);
      if (ready.length < 2) return [];
      const button = nextOf(st, st.button, (i) => ready.includes(i));
      const serverSeed = ctx.serverSeed; // from the OS CSPRNG, supplied by the table actor
      if (!serverSeed) throw new Error('START needs a server seed');
      const started = { type: 'HAND_STARTED', handNo: st.handNo + 1, button, seatsIn: ready, serverSeed, commitment: commitment(serverSeed),
        clientSeeds: ready.map((i) => st.seats[i].clientSeed ?? '') };
      return [started, ...settle(apply(st, started))]; // blinds may put everyone all-in: run the board out
    }
    case 'ACT': {
      if (!h) throw new GameError('NO_HAND', 'no hand in progress');
      const s = seatOf(st, cmd.user);
      if (s !== h.toAct) throw new GameError('NOT_YOUR_TURN', 'not your turn');
      if (cmd.turnSeq != null && cmd.turnSeq !== h.turnSeq) throw new GameError('STALE', 'that decision has already passed');
      return actEvents(st, s, cmd, false);
    }
    case 'TIMEOUT': {
      if (!h || h.toAct !== cmd.seat || h.turnSeq !== cmd.turnSeq) return []; // the player acted in time
      const toCall = h.currentBet - (h.bets[cmd.seat] ?? 0);
      return actEvents(st, cmd.seat, { action: toCall > 0 ? 'fold' : 'check' }, true);
    }
    default: throw new GameError('BAD_COMMAND', `unknown command ${cmd.type}`);
  }
}

/** Validate one betting action, then append everything that follows from it (streets, showdown). */
function actEvents(st, s, { action, amount }, auto) {
  const h = st.hand;
  const seat = st.seats[s];
  const bet = h.bets[s] ?? 0;
  const toCall = h.currentBet - bet;
  const allInTo = bet + seat.stack;
  let to;
  switch (action) {
    case 'fold': to = bet; break;
    case 'check': if (toCall > 0) throw new GameError('ILLEGAL', `cannot check, ${toCall} to call`); to = bet; break;
    case 'call': if (toCall <= 0) throw new GameError('ILLEGAL', 'nothing to call, check instead'); to = Math.min(h.currentBet, allInTo); break;
    case 'allin': to = allInTo; break;
    case 'bet': case 'raise': {
      to = Number(amount);
      if (!Number.isInteger(to)) throw new GameError('ILLEGAL', 'amount = the total you are raising TO');
      if (h.acted.includes(s)) throw new GameError('ILLEGAL', 'a short all-in does not reopen the betting: call or fold');
      if (to > allInTo) throw new GameError('ILLEGAL', `you only have ${seat.stack}`);
      if (to <= h.currentBet) throw new GameError('ILLEGAL', `must raise above ${h.currentBet}`);
      if (to - h.currentBet < h.minRaise && to !== allInTo) throw new GameError('ILLEGAL', `minimum raise is to ${h.currentBet + h.minRaise}`);
      break;
    }
    default: throw new GameError('ILLEGAL', `unknown action ${action}`);
  }
  if (action === 'allin' && to > h.currentBet && h.acted.includes(s)) throw new GameError('ILLEGAL', 'a short all-in does not reopen the betting: call or fold');
  const acted = { type: 'ACTED', seat: s, action, to, auto };
  return [acted, ...settle(apply(st, acted))];
}

/** After any event: while nobody has to act, deal the next street or finish the hand. */
function settle(st) {
  const events = [];
  let next = st;
  while (next.hand && next.hand.toAct === null) {
    const nh = next.hand;
    const contenders = nh.seatsIn.filter((x) => !nh.folded.includes(x));
    const e = contenders.length === 1 || nh.street === 'river' ? endHand(next) : { type: 'STREET', street: { preflop: 'flop', flop: 'turn', turn: 'river' }[nh.street] };
    events.push(e);
    next = apply(next, e);
  }
  return events;
}

/** Showdown (or uncontested win): side pots by contribution level, each won by the best eligible hand. */
function endHand(st) {
  const h = st.hand;
  const contenders = h.seatsIn.filter((s) => !h.folded.includes(s));
  const results = {};
  if (contenders.length === 1) {
    return { type: 'HAND_ENDED', showdown: false, pots: [{ amount: pot(h), eligible: contenders, winners: contenders, payouts: { [contenders[0]]: pot(h) } }], hands: {}, serverSeed: h.serverSeed };
  }
  for (const s of contenders) results[s] = evaluate([...h.holes[s], ...h.board]);
  const levels = [...new Set(Object.values(h.committed))].filter((v) => v > 0).sort((a, b) => a - b);
  const pots = [];
  let prev = 0;
  for (const lvl of levels) {
    const amount = Object.values(h.committed).reduce((a, c) => a + Math.max(0, Math.min(c, lvl) - prev), 0);
    const eligible = contenders.filter((s) => h.committed[s] >= lvl);
    prev = lvl;
    if (!amount) continue;
    const last = pots.at(-1);
    if (last && last.eligible.join() === eligible.join()) last.amount += amount; // same contenders: one pot
    else pots.push({ amount, eligible });
  }
  // chips from a level nobody still in the hand reached (e.g. a folded player's big bet) go to the pot below
  for (let i = pots.length - 1; i > 0; i--) if (!pots[i].eligible.length) { pots[i - 1].amount += pots[i].amount; pots.splice(i, 1); }
  const clockwise = order(st, h.button); // odd chips go to the first winner left of the button
  for (const p of pots) {
    const best = p.eligible.reduce((b, s) => (!b.length || compare(results[s].score, results[b[0]].score) > 0 ? [s] : compare(results[s].score, results[b[0]].score) === 0 ? [...b, s] : b), []);
    const winners = clockwise.filter((s) => best.includes(s));
    const share = Math.floor(p.amount / winners.length);
    p.winners = winners;
    p.payouts = Object.fromEntries(winners.map((w, i) => [w, share + (i < p.amount - share * winners.length ? 1 : 0)]));
  }
  return { type: 'HAND_ENDED', showdown: true, pots, hands: Object.fromEntries(contenders.map((s) => [s, { cards: h.holes[s], name: results[s].name }])), serverSeed: h.serverSeed };
}

// ------------------------------------------------------------------ apply (pure)
export function apply(prev, e) {
  const st = clone(prev);
  st.version++;
  const h = st.hand;
  switch (e.type) {
    case 'SEATED': st.seats[e.seat] = { user: e.user, name: e.name, stack: e.stack, clientSeed: e.clientSeed ?? '', ip: e.ip, sittingOut: false }; break;
    case 'LEFT': st.seats[e.seat] = null; break;
    case 'SAT_OUT': st.seats[e.seat].sittingOut = true; break;
    case 'SAT_IN': st.seats[e.seat].sittingOut = false; break;
    case 'HAND_STARTED': {
      st.handNo = e.handNo; st.button = e.button;
      const deck = shuffle(e.serverSeed, e.clientSeeds, e.handNo);
      const hand = { no: e.handNo, button: e.button, seatsIn: e.seatsIn, serverSeed: e.serverSeed, commitment: e.commitment, clientSeeds: e.clientSeeds,
        deck, pos: 0, holes: {}, board: [], street: 'preflop', bets: {}, committed: {}, folded: [], allIn: [], acted: [], currentBet: 0, minRaise: st.cfg.bb, toAct: null, turnSeq: 0 };
      st.hand = hand;
      // deal one card at a time, starting left of the button
      const dealOrder = order(st, e.button).filter((s) => e.seatsIn.includes(s));
      for (let r = 0; r < 2; r++) for (const s of dealOrder) (hand.holes[s] ??= []).push(deck[hand.pos++]);
      const heads = dealOrder.length === 2;
      const sbSeat = heads ? e.button : dealOrder[0];
      const bbSeat = nextOf(st, sbSeat, (s) => e.seatsIn.includes(s));
      const post = (s, amt) => { const a = Math.min(amt, st.seats[s].stack); st.seats[s].stack -= a; hand.bets[s] = a; hand.committed[s] = a; if (!st.seats[s].stack) hand.allIn.push(s); };
      post(sbSeat, st.cfg.sb); post(bbSeat, st.cfg.bb);
      hand.currentBet = Math.max(hand.bets[sbSeat], hand.bets[bbSeat]);
      hand.sb = sbSeat; hand.bb = bbSeat;
      hand.toAct = nextToAct(st, bbSeat);
      break;
    }
    case 'ACTED': {
      const s = e.seat; const bet = h.bets[s] ?? 0;
      if (e.action === 'fold') h.folded.push(s);
      else {
        const add = e.to - bet;
        st.seats[s].stack -= add; h.bets[s] = e.to; h.committed[s] = (h.committed[s] ?? 0) + add;
        if (e.to > h.currentBet) {
          const inc = e.to - h.currentBet;
          if (inc >= h.minRaise) { h.minRaise = inc; h.acted = []; } // a full raise reopens the action
          h.currentBet = e.to;
        }
        if (st.seats[s].stack === 0 && !h.allIn.includes(s)) h.allIn.push(s);
      }
      if (!h.acted.includes(s)) h.acted.push(s);
      h.turnSeq++;
      h.toAct = nextToAct(st, s);
      break;
    }
    case 'STREET': {
      h.pos++; // burn
      const n = e.street === 'flop' ? 3 : 1;
      for (let i = 0; i < n; i++) h.board.push(h.deck[h.pos++]);
      h.street = e.street; h.bets = {}; h.currentBet = 0; h.minRaise = st.cfg.bb; h.acted = []; h.turnSeq++;
      h.toAct = nextToAct(st, h.button);
      break;
    }
    case 'HAND_ENDED': {
      for (const p of e.pots) for (const [s, amt] of Object.entries(p.payouts)) st.seats[s].stack += amt;
      st.last = { handNo: h.no, board: h.board, showdown: e.showdown, pots: e.pots.map((p) => ({ amount: p.amount, winners: p.winners.map((w) => st.seats[w]?.name) })),
        hands: Object.fromEntries(Object.entries(e.hands).map(([s, x]) => [st.seats[s].name, x])), serverSeed: e.serverSeed, commitment: h.commitment, clientSeeds: h.clientSeeds };
      for (const x of st.seats) if (x && x.stack === 0) x.sittingOut = true; // busted: sits out until they top up or leave
      st.hand = null;
      break;
    }
    default: throw new Error(`unknown event ${e.type}`);
  }
  return st;
}
export const replay = (events, init) => events.reduce(apply, init);

// ------------------------------------------------------------------ views (what each client may see)
export function view(st, user = null) {
  const h = st.hand;
  const me = user ? seatOf(st, user) : -1;
  const out = {
    table: st.id, version: st.version, handNo: st.handNo, blinds: [st.cfg.sb, st.cfg.bb], button: st.button,
    seats: st.seats.map((x, i) => x && { seat: i, name: x.name, stack: x.stack, sittingOut: x.sittingOut,
      bet: h?.bets[i] ?? 0, folded: h ? h.folded.includes(i) : false, allIn: h ? h.allIn.includes(i) : false, inHand: h ? h.seatsIn.includes(i) : false }),
    hand: h && { no: h.no, street: h.street, board: h.board, pot: pot(h), currentBet: h.currentBet, toAct: h.toAct, turnSeq: h.turnSeq, commitment: h.commitment },
    you: me >= 0 ? { seat: me, cards: h?.holes[me] ?? null } : null, // only YOUR hole cards, never anyone else's
    last: st.last,
  };
  if (h && me >= 0 && h.toAct === me) {
    const toCall = h.currentBet - (h.bets[me] ?? 0);
    out.you.options = { toCall, canCheck: toCall === 0, minRaiseTo: Math.min(h.currentBet + h.minRaise, (h.bets[me] ?? 0) + st.seats[me].stack), maxRaiseTo: (h.bets[me] ?? 0) + st.seats[me].stack };
  }
  return out;
}
