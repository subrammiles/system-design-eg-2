// Pure SFU / client media logic (unit-tested in test/rules.test.js).
import { seqDiff } from './rtp.js';

/**
 * Simulcast layer for a subscriber: the highest layer such that every forwarded video fits in the
 * receiver's estimated bandwidth (minus audio). Layer 0 is the floor.
 */
export function chooseLayer(estimateBps, videoCount, layers, audioBps = 3 * 40_000) {
  if (!videoCount) return layers.length - 1;
  const perVideo = (estimateBps * 0.9 - audioBps) / videoCount;
  let best = 0;
  layers.forEach((l, i) => { if (l.kbps * 1000 <= perVideo) best = i; });
  return best;
}

/**
 * How many videos fit at all: if even the lowest layer of every forwarded video exceeds the
 * subscriber's bandwidth, the least relevant videos are paused ("video paused - poor connection")
 * instead of starving all of them. Audio always has priority.
 */
export function videosThatFit(estimateBps, wanted, layers, audioBps = 3 * 40_000) {
  return Math.max(0, Math.min(wanted, Math.floor((estimateBps * 0.9 - audioBps) / (layers[0].kbps * 1000))));
}

/** Order participants by "who spoke last" (dominant speaker first). Silent ones keep join order. */
export function speakerOrder(participants, lastSpokeAt) {
  return [...participants].sort((a, b) => (lastSpokeAt.get(b) ?? 0) - (lastSpokeAt.get(a) ?? 0));
}

/**
 * What one subscriber receives in a room:
 *   small room (<= smallRoom): every audio and every video
 *   big room: audio of the `audioSpeakers` most recent speakers, video of the `lastN` most recent,
 *             screen shares always; the subscriber never receives itself.
 */
export function forwardingPlan(subscriber, participants, order, { smallRoom, lastN, audioSpeakers }) {
  const others = participants.filter((p) => p !== subscriber);
  if (participants.length <= smallRoom) return { audio: new Set(others), video: new Set(others) };
  const ranked = order.filter((p) => p !== subscriber);
  return { audio: new Set(ranked.slice(0, audioSpeakers)), video: new Set(ranked.slice(0, lastN)) };
}

/**
 * One outgoing video stream (subscriber <- publisher). Publishers send 3 simulcast SSRCs; the
 * subscriber sees ONE continuous stream. Switching layers is only possible at a key frame of the
 * target layer (a delta frame of another layer is undecodable), and sequence numbers / timestamps
 * are offset so the receiver sees no jump.
 */
export class StreamRewriter {
  constructor(initialLayer) {
    this.current = null;      // layer being forwarded (null until the first key frame)
    this.target = initialLayer;
    this.seqOffset = 0; this.tsOffset = 0;
    this.lastOutSeq = -1; this.lastOutTs = 0;
    this.switches = 0;
  }
  /** -> {seq, ts} to send, or null to drop this packet. */
  map(layer, seq, ts, isKeyframeStart) {
    if (layer !== this.current) {
      if (layer !== this.target || !isKeyframeStart) return null;
      // switch here: continue the outgoing numbering
      const nextSeq = this.lastOutSeq < 0 ? seq : (this.lastOutSeq + 1) & 0xffff;
      this.seqOffset = (nextSeq - seq) & 0xffff;
      const nextTs = this.lastOutSeq < 0 ? ts : (this.lastOutTs + 3000) >>> 0;
      this.tsOffset = (nextTs - ts) >>> 0;
      if (this.current !== null) this.switches++;
      this.current = layer;
    }
    const outSeq = (seq + this.seqOffset) & 0xffff;
    const outTs = (ts + this.tsOffset) >>> 0;
    if (this.lastOutSeq < 0 || seqDiff(outSeq, this.lastOutSeq) > 0) { this.lastOutSeq = outSeq; this.lastOutTs = outTs; }
    return { seq: outSeq, ts: outTs };
  }
}

/**
 * Receiver-side bandwidth estimate (a simplified Google Congestion Control), sent to the SFU as REMB:
 *   overuse (queueing delay rising > 60 ms above the path's base delay) or loss > 10%
 *                 -> back off to what actually arrived (x0.85, or x(1 - loss/2))
 *   loss < 2%, no overuse, not within 3 s of the last back-off
 *                 -> probe up 8% per report (the SFU switching to a higher layer IS the probe),
 *                    only 1.5% when near the capacity measured at the last overuse (GCC "near max")
 *   otherwise     -> hold
 * A receiver-only estimator capped at "what I received" could never discover headroom while the SFU
 * sends it the low layer (see README).
 */
export function nextEstimate(prev, { receivedBps, lossFraction, queueDelayMs = 0, sinceDecreaseMs = Infinity, capacity = null }, max = 8e6) {
  if (queueDelayMs > 60) return { estimate: Math.max(100_000, receivedBps * 0.85), decreased: true, capacity: receivedBps };
  if (lossFraction > 0.1) return { estimate: Math.max(100_000, receivedBps * (1 - 0.5 * lossFraction)), decreased: true, capacity: receivedBps };
  if (lossFraction < 0.02 && sinceDecreaseMs > 3000) {
    // near the capacity found at the last overuse: creep (+1.5%); far from it: multiplicative probing (+8%)
    const near = capacity && prev > 0.7 * capacity && prev < 1.5 * capacity;
    return { estimate: Math.min(prev * (near ? 1.015 : 1.08), max), decreased: false, capacity };
  }
  return { estimate: prev, decreased: false, capacity };
}

/**
 * Jitter buffer for one RTP stream: packets arrive out of order and with variable delay; release them
 * in sequence order once each has waited `delayMs` (adaptive: ~3x the measured jitter). A gap older
 * than maxWaitMs is given up on (lost).
 */
export class JitterBuffer {
  constructor({ minDelayMs = 20, maxWaitMs = 300 } = {}) {
    Object.assign(this, { minDelayMs, maxWaitMs, packets: new Map(), next: null, jitter: 0, lastTransit: null, lost: 0, reordered: 0, highest: null });
  }
  get delayMs() { return Math.min(this.maxWaitMs, Math.max(this.minDelayMs, 3 * this.jitter)); }
  push(seq, arrivalMs, sendMs, item) {
    if (this.next !== null && seqDiff(seq, this.next) < 0) return; // too late / duplicate
    if (this.highest !== null && seqDiff(seq, this.highest) < 0) this.reordered++;
    if (this.highest === null || seqDiff(seq, this.highest) > 0) this.highest = seq;
    if (this.next === null) this.next = seq;
    const transit = arrivalMs - sendMs;   // RFC 3550 interarrival jitter
    if (this.lastTransit !== null) this.jitter += (Math.abs(transit - this.lastTransit) - this.jitter) / 16;
    this.lastTransit = transit;
    this.packets.set(seq, { at: arrivalMs, item });
  }
  /** Release in-order packets whose playout time has come. */
  pop(nowMs) {
    const out = [];
    while (this.next !== null) {
      const p = this.packets.get(this.next);
      if (p) {
        if (nowMs - p.at < this.delayMs) break;
        this.packets.delete(this.next); out.push(p.item); this.next = (this.next + 1) & 0xffff;
        continue;
      }
      // gap: wait for retransmission up to maxWaitMs (measured from the oldest buffered packet)
      const oldest = Math.min(...[...this.packets.values()].map((x) => x.at));
      if (!this.packets.size || nowMs - oldest < this.maxWaitMs) break;
      this.lost++; this.next = (this.next + 1) & 0xffff;
    }
    return out;
  }
  missing(limit = 50) {
    if (this.next === null || this.highest === null) return [];
    const out = [];
    for (let s = this.next; seqDiff(s, this.highest) < 0 && out.length < limit; s = (s + 1) & 0xffff) if (!this.packets.has(s)) out.push(s);
    return out;
  }
}
