-- Owned by vault_svc. The card number is stored encrypted (envelope encryption): a random data
-- key encrypts the PAN, and the master key (a KMS/HSM in production) encrypts the data key.
CREATE TABLE IF NOT EXISTS vault.cards (
  id           text PRIMARY KEY,          -- pm_...
  fingerprint  text NOT NULL,             -- HMAC(PAN): "same card" without storing it in clear
  brand        text NOT NULL,
  last4        text NOT NULL,
  exp_month    int NOT NULL,
  exp_year     int NOT NULL,
  pan_cipher   bytea NOT NULL,
  data_key     bytea NOT NULL,            -- the data key, encrypted with the master key
  created_at   timestamptz NOT NULL DEFAULT now()
  -- no CVC column: PCI DSS forbids storing it after authorization, ever
);
