import assert from 'node:assert/strict';
import { test } from 'node:test';
import { DECK, commitment, compare, evaluate, shuffle } from '../src/shared/cards.js';
import { GameError, apply, decide, initTable, pot, replay, view } from '../src/shared/engine.js';

const ev = (s) => evaluate(s.split(' '));
const beats = (a, b) => compare(ev(a).score, ev(b).score) > 0;

test('evaluator: the notes\' examples and the tricky cases', () => {
  assert.equal(ev('As Ks Qs Js Ts 3d 8c').name, 'Royal Flush'); // A♠ K♠ + Q♠ J♠ 10♠ 3♦ 8♣
  assert.ok(beats('As Ad Ac 7h 2d 9s Jc', 'Ks Kd Ac 7h 2d 9s Jc'), 'three aces beat a pair of kings');
  assert.equal(ev('9s 9d 9c 5h 5d 5s Kc').name, 'Full House');
  assert.ok(beats('9s 9d 9c 5h 5d Ks Kc', '9s 9d 9c 5h 5d 5s 2c'), 'nines full of KINGS > nines full of fives');
  assert.ok(beats('9s 9d 9c 5h 5d 5s Kc', '9s 9d 9c 4h 4d 4s Kc'), 'two trips: the higher second trips is the pair');
  assert.ok(beats('2h 3h 4h 5h 6h 9c 9d', 'Ah 2h 3h 4h 5h 9c 9d'), '6-high straight flush > wheel straight flush');
  assert.deepEqual(ev('Ah 2c 3d 4s 5h 9c Kd').score, [4, 5], 'A-2-3-4-5 is a 5-high straight');
  assert.ok(beats('Ah Kh 2h 7h 9h Qc Qd', 'Qs Qc Qd Jh Th 9c 2d'), 'flush > three of a kind');
  assert.ok(beats('As Ad Ks Kd 2c 3c Qh', 'As Ad Ks Kd 2c 3c Jh'), 'two pair: kicker decides');
  assert.equal(compare(ev('2c 3d Ah Kh Qh Jh Th').score, ev('4c 5d Ah Kh Qh Jh Th').score), 0, 'board plays: split');
  assert.ok(beats('As Ah Ad Ac Kd 2c 3c', 'Ks Kh Kd Kc Ad 2c 3c'), 'quad aces > quad kings');
});

test('fair shuffle: deterministic from the seeds, a real permutation, commitment checks, roughly uniform', () => {
  const d = shuffle('server-seed', ['alice', 'bob'], 1);
  assert.deepEqual(shuffle('server-seed', ['alice', 'bob'], 1), d);
  assert.equal(new Set(d).size, 52); assert.deepEqual([...d].sort(), [...DECK].sort());
  assert.notDeepEqual(shuffle('server-seed', ['alice', 'BOB'], 1), d, 'a player\'s seed changes the deck: the server alone cannot choose it');
  assert.notDeepEqual(shuffle('server-seed', ['alice', 'bob'], 2), d);
  assert.equal(commitment('abc'), 'ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad');
  const first = new Map();
  for (let i = 0; i < 26000; i++) { const c = shuffle(`s${i}`, [], 1)[0]; first.set(c, (first.get(c) ?? 0) + 1); }
  const counts = [...first.values()];
  assert.equal(first.size, 52);
  assert.ok(Math.min(...counts) > 380 && Math.max(...counts) < 620, `first-card counts ${Math.min(...counts)}..${Math.max(...counts)} (expected ~500)`);
});

// ---- helpers: seat players, start a hand, optionally rig the cards (tests only)
function table(stacks, cfg) {
  let st = initTable('T', { sb: 5, bb: 10, maxSeats: 6, minBuyIn: 1, maxBuyIn: 100000, ...cfg });
  stacks.forEach((stack, i) => { st = apply(st, decide(st, { type: 'SIT', user: `p${i}`, name: `p${i}`, stack, seat: i })[0]); });
  return st;
}
const run = (st, evs) => evs.reduce(apply, st);
const start = (st, seed = 'seed') => run(st, decide(st, { type: 'START' }, { serverSeed: seed }));
function rig(st, holes, board) {
  const s = structuredClone(st);
  const h = s.hand;
  h.holes = Object.fromEntries(Object.entries(holes).map(([k, v]) => [k, v.split(' ')]));
  const b = board.split(' ');
  h.deck = [...h.deck.slice(0, h.pos), 'Xx', b[0], b[1], b[2], 'Xx', b[3], 'Xx', b[4]];
  return s;
}
const act = (st, user, action, amount) => run(st, decide(st, { type: 'ACT', user, action, amount }));
const chips = (st) => st.seats.reduce((a, x) => a + (x?.stack ?? 0), 0) + (st.hand ? pot(st.hand) : 0);

test('heads-up: the button posts the small blind and acts first preflop, last after the flop', () => {
  let st = start(table([1000, 1000]));
  assert.equal(st.hand.sb, st.button); assert.equal(st.hand.toAct, st.button);
  const btn = `p${st.button}`; const other = `p${1 - st.button}`;
  assert.throws(() => act(st, other, 'call'), (e) => e instanceof GameError && e.code === 'NOT_YOUR_TURN');
  assert.throws(() => act(st, btn, 'check'), /cannot check, 5 to call/);
  assert.throws(() => act(st, btn, 'raise', 15), /minimum raise is to 20/);
  st = act(st, btn, 'call');
  st = act(st, other, 'check');
  assert.equal(st.hand.street, 'flop'); assert.equal(st.hand.toAct, 1 - st.button);
});

test('side pots: a short stack all-in can only win what it matched', () => {
  let st = start(table([100, 300, 300]));
  // whatever the positions, get everyone all-in preflop
  const seatUser = (s) => `p${s}`;
  st = rig(st, { 0: 'As Ah', 1: 'Ks Kh', 2: 'Qs Qh' }, '2c 7d 9s Jc 3h');
  while (st.hand?.street === 'preflop') st = act(st, seatUser(st.hand.toAct), 'allin');
  const ended = st.last;
  assert.equal(st.hand, null);
  assert.deepEqual(ended.pots.map((p) => [p.amount, p.winners]), [[300, ['p0']], [400, ['p1']]], 'aces win the main pot (3x100), kings the side pot (2x200)');
  assert.deepEqual(st.seats.filter(Boolean).map((x) => x.stack), [300, 400, 0]);
  assert.ok(st.seats[2].sittingOut, 'busted player sits out');
});

test('a short all-in does not reopen the betting', () => {
  let st = table([1000, 1000, 150]);
  st = start(st); // button = seat 0, sb = 1, bb = 2; first to act = 0
  assert.deepEqual([st.button, st.hand.sb, st.hand.bb, st.hand.toAct], [0, 1, 2, 0]);
  st = act(st, 'p0', 'raise', 100);
  st = act(st, 'p1', 'call');
  st = act(st, 'p2', 'allin'); // to 150: +50, less than the 90 minimum raise
  assert.equal(st.hand.toAct, 0);
  assert.throws(() => act(st, 'p0', 'raise', 400), /short all-in does not reopen/);
  st = act(st, 'p0', 'call');
  st = act(st, 'p1', 'call');
  assert.equal(st.hand.street, 'flop');
  assert.equal(pot(st.hand), 450);
});

test('timeouts: auto-check when free, auto-fold when facing a bet; a stale timer does nothing', () => {
  let st = start(table([1000, 1000]));
  const btn = st.button;
  const late = decide(st, { type: 'TIMEOUT', seat: btn, turnSeq: st.hand.turnSeq + 5 });
  assert.deepEqual(late, []);
  const e = decide(st, { type: 'TIMEOUT', seat: btn, turnSeq: st.hand.turnSeq });
  assert.deepEqual([e[0].action, e[0].auto], ['fold', true]);
  st = act(st, `p${btn}`, 'call');
  const e2 = decide(st, { type: 'TIMEOUT', seat: st.hand.toAct, turnSeq: st.hand.turnSeq });
  assert.equal(e2[0].action, 'check');
});

test('fuzz: 300 hands of random legal play - chips conserved, no negative stacks, replay == live state', () => {
  let r = 12345; const rnd = () => (r = (r * 1103515245 + 12345) % 2 ** 31) / 2 ** 31;
  let hands = 0;
  for (let session = 0; hands < 300; session++) { // a new table whenever all but one player is broke
    const init = table([1000, 1000, 1000, 1000]);
    let st = init; const log = []; const total = chips(init);
    while (st.seats.filter((x) => x && x.stack > 0).length >= 2) {
      let evs = decide(st, { type: 'START' }, { serverSeed: `seed${session}-${hands}` });
      for (const e of evs) { st = apply(st, e); log.push(e); }
      hands++;
      while (st.hand) {
        const s = st.hand.toAct; const v = view(st, `p${s}`).you.options;
        const pick = rnd();
        const cmd = pick < 0.15 ? { action: 'fold' } : pick < 0.65 ? (v.canCheck ? { action: 'check' } : { action: 'call' })
          : pick < 0.97 ? { action: 'raise', amount: v.minRaiseTo + Math.floor(rnd() * 3) * 10 } : { action: 'allin' };
        try { evs = decide(st, { type: 'ACT', user: `p${s}`, ...cmd }); } catch { evs = decide(st, { type: 'ACT', user: `p${s}`, action: v.canCheck ? 'check' : 'fold' }); }
        for (const e of evs) { st = apply(st, e); log.push(e); }
        assert.equal(chips(st), total, 'chips are conserved at every step');
        assert.ok(st.seats.every((x) => !x || x.stack >= 0));
      }
    }
    assert.deepEqual(replay(log, init), st, 'replaying the event log rebuilds the exact same table');
  }
  assert.ok(hands >= 300);
});

test('views hide other players\' hole cards', () => {
  const st = start(table([1000, 1000, 1000]));
  const v = view(st, 'p1');
  assert.equal(v.you.cards.length, 2);
  for (const other of [0, 2]) for (const c of st.hand.holes[other]) assert.ok(!JSON.stringify(v).includes(`"${c}"`) || v.you.cards.includes(c) || st.hand.board.includes(c), `p1 must not see ${c}`);
  assert.equal(view(st).you, null, 'spectator: no cards at all');
  assert.ok(!JSON.stringify(view(st)).includes('serverSeed'), 'the server seed is never shown before the hand ends');
});
