const env = (k, d) => process.env[k] ?? d;
const num = (k, d) => Number(env(k, d));

export const config = {
  port: num('PORT', 8290),
  authSecret: env('AUTH_SECRET', 'dev-only-auth-secret'),
  serviceToken: env('SERVICE_TOKEN', 'dev-only-service-token'),    // recorder -> signaling
  databaseUrl: env('DATABASE_URL', 'postgres://zm:zm@localhost:5432/zoom'),
  redisUrl: env('REDIS_URL', 'redis://localhost:6379'),
  recordingsDir: env('RECORDINGS_DIR', '/recordings'),
  signalingUrl: env('SIGNALING_URL', 'http://localhost:8290'),

  // SFU fleet: one per region. internal = how SFUs/TURN reach it, public = what clients are told.
  sfus: JSON.parse(env('SFUS', JSON.stringify([
    { id: 'sfu-asia', region: 'asia', internal: { host: '127.0.0.1', port: 10000 }, public: { host: '127.0.0.1', port: 10000 }, http: 'http://127.0.0.1:8291' },
    { id: 'sfu-us', region: 'us', internal: { host: '127.0.0.1', port: 10001 }, public: { host: '127.0.0.1', port: 10001 }, http: 'http://127.0.0.1:8292' },
  ]))),
  sfuId: env('SFU_ID', 'sfu-asia'),
  stun: { host: env('STUN_HOST', '127.0.0.1'), port: num('STUN_PORT', 3478) },
  turn: { host: env('TURN_HOST', '127.0.0.1'), port: num('TURN_PORT', 3479) },

  media: {
    // simulcast layers a publisher sends; the SFU forwards ONE per subscriber
    layers: [{ name: '180p', kbps: 220 }, { name: '360p', kbps: 520 }, { name: '720p', kbps: 1500 }], // measured from the encodes
    lastN: num('LAST_N', 4),             // video of the N most recent active speakers is forwarded
    audioSpeakers: num('AUDIO_SPEAKERS', 3), // only the loudest 3 audio streams are forwarded in big rooms
    smallRoom: 6,                        // up to this many participants: everything is forwarded
  },
  sfuHeartbeatMs: 1000,
  sfuDeadMs: num('SFU_DEAD_MS', 3000),
  consentTimeoutMs: 10_000,              // no ICE consent (STUN) from a client for 10 s -> gone
};
export const sfuById = (id) => config.sfus.find((s) => s.id === id);
