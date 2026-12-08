// Money rules (pure). Amounts are ALWAYS integers in the currency's minor unit (cents, paise):
// 0.1 + 0.2 !== 0.3 in floating point, and a payment system can't be off by a cent.
export const CURRENCIES = { usd: 2, eur: 2, inr: 2, jpy: 0 }; // minor-unit digits (JPY has none)
export const MIN_AMOUNT = 50;

/** Platform fee: 2.9% + 30 minor units, rounded half-up to the minor unit. */
export const feeFor = (amount) => Math.round(amount * 0.029) + 30;

export function validateAmount(amount, currency) {
  if (!(currency in CURRENCIES)) return `unsupported currency ${currency}`;
  if (!Number.isSafeInteger(amount)) return 'amount must be an integer in the minor unit (e.g. cents)';
  if (amount < MIN_AMOUNT) return `amount must be at least ${MIN_AMOUNT}`;
  if (amount > 99_999_999) return 'amount too large';
  return null;
}

export const format = (amount, currency) => {
  const d = CURRENCIES[currency] ?? 2;
  return `${(amount / 10 ** d).toFixed(d)} ${currency.toUpperCase()}`;
};
