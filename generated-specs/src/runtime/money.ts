/* Exact money (gherkin-ai K-03): an amount in minor units (bigint) and its ISO 4217 currency. Never a float. */

/** Decimals of an ISO 4217 currency (2 unless listed). */
const SCALES: Record<string, number> = {"BIF":0,"CLP":0,"DJF":0,"GNF":0,"ISK":0,"JPY":0,"KMF":0,"KRW":0,"PYG":0,"RWF":0,"UGX":0,"UYI":0,"VND":0,"VUV":0,"XAF":0,"XOF":0,"XPF":0,"BHD":3,"IQD":3,"JOD":3,"KWD":3,"LYD":3,"OMR":3,"TND":3,"CLF":4,"UYW":4};
export const scaleOf = (currency: string): number => SCALES[currency.toUpperCase()] ?? 2;

const AMOUNT = /^(-)?(\d{1,18})(?:\.(\d+))?$/;
const POW = (n: number) => 10n ** BigInt(n);

export class Money {
  private constructor(readonly minor: bigint, readonly currency: string) {}

  /** "1250.5" COP → 1250.50 COP; more decimals than the currency has is an error. */
  static of(amount: string, currency: string): Money {
    const code = currency.toUpperCase();
    if (!/^[A-Z]{3}$/.test(code)) throw new Error(`${currency} is not an ISO 4217 currency code`);
    const m = AMOUNT.exec(amount.trim());
    if (!m) throw new Error(`${amount} is not a decimal amount`);
    const scale = scaleOf(code);
    const decimals = m[3] ?? '';
    if (decimals.length > scale) throw new Error(`${code} has ${scale} decimals: ${amount}`);
    const minor = BigInt(m[2]) * POW(scale) + BigInt((decimals + '0'.repeat(scale)).slice(0, scale) || '0');
    return new Money(m[1] ? -minor : minor, code);
  }

  static ofMinor(minor: bigint, currency: string): Money {
    return new Money(minor, currency.toUpperCase());
  }

  static zero(currency: string): Money {
    return new Money(0n, currency.toUpperCase());
  }

  get scale(): number {
    return scaleOf(this.currency);
  }

  private same(other: Money): void {
    if (other.currency !== this.currency) throw new Error(`Cannot combine ${this.currency} and ${other.currency}`);
  }

  plus(other: Money): Money {
    this.same(other);
    return new Money(this.minor + other.minor, this.currency);
  }

  minus(other: Money): Money {
    this.same(other);
    return new Money(this.minor - other.minor, this.currency);
  }

  /** Multiplies by a decimal factor ("0.19" for a tax) and rounds to the currency's decimals, half to even. */
  times(factor: string): Money {
    const m = AMOUNT.exec(factor.trim());
    if (!m) throw new Error(`${factor} is not a decimal factor`);
    const den = POW((m[3] ?? '').length);
    const num = BigInt(m[2] + (m[3] ?? '')) * (m[1] ? -1n : 1n);
    const product = this.minor * num;
    let q = product / den;
    const r = product % den;
    const twice = (r < 0n ? -r : r) * 2n;
    if (twice > den || (twice === den && q % 2n !== 0n)) q += product < 0n ? -1n : 1n;
    return new Money(q, this.currency);
  }

  compareTo(other: Money): number {
    this.same(other);
    return this.minor === other.minor ? 0 : this.minor < other.minor ? -1 : 1;
  }

  isNegative(): boolean {
    return this.minor < 0n;
  }

  /** The amount as text with the currency's decimals: "1250.50". */
  get amount(): string {
    const negative = this.minor < 0n;
    const digits = (negative ? -this.minor : this.minor).toString().padStart(this.scale + 1, '0');
    const whole = this.scale ? digits.slice(0, -this.scale) : digits;
    return `${negative ? '-' : ''}${whole}${this.scale ? '.' + digits.slice(-this.scale) : ''}`;
  }

  toString(): string {
    return `${this.amount} ${this.currency}`;
  }

  toJSON(): { amount: string; currency: string } {
    return { amount: this.amount, currency: this.currency };
  }
}
