const env = (k, d) => process.env[k] ?? d;
const num = (k, d) => Number(env(k, d));

export const config = {
  port: num('PORT', 3000),
  authSecret: env('AUTH_SECRET', 'dev-only-auth-secret'),
  databaseUrl: env('DATABASE_URL', 'postgres://shop:shop@localhost:5432/amazon'),
  redisUrl: env('REDIS_URL', 'redis://localhost:6379'),
  kafkaBrokers: env('KAFKA_BROKERS', 'localhost:9092').split(','),
  esUrl: env('ES_URL', 'http://localhost:9200'),
  topics: { catalog: 'catalog', checkout: 'checkout', payments: 'payments', orderEvents: 'order-events' },
  partitions: num('KAFKA_PARTITIONS', 6),
  cache: { productTtlS: 300, searchTtlS: num('SEARCH_CACHE_S', 30) },
  rateLimit: { checkout: { burst: 5, perSec: 1 }, api: { burst: 100, perSec: 50 } },
  payments: {
    gatewayUrl: env('PAYGW_URL', 'http://localhost:4000'),
    webhookUrl: env('WEBHOOK_URL', 'http://localhost:3000/webhooks/payment'),
    webhookSecret: env('WEBHOOK_SECRET', 'dev-only-webhook-secret'),
    holdSeconds: num('PAYMENT_HOLD_S', 600), // how long stock stays reserved waiting for payment
  },
  fulfilment: { stepMs: num('SHIP_STEP_MS', 60_000) },
  cities: {
    Mumbai: [19.076, 72.877], Delhi: [28.614, 77.209], Bengaluru: [12.972, 77.594], Pune: [18.52, 73.856], Chennai: [13.083, 80.27], Jaipur: [26.912, 75.787],
  },
};
