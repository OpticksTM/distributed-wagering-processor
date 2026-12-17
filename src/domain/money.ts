import Decimal from 'decimal.js';

const ExactDecimal = Decimal.clone({ precision: 80 });
const MAX_AMOUNT = new ExactDecimal('999999999999999999999999999999999999.99');
const CURRENCIES = new Set(Intl.supportedValuesOf('currency'));

export interface MoneyProps {
  readonly amount: string;
  readonly currency: string;
}

export class Money {
  private constructor(
    private readonly value: Decimal,
    readonly currency: string,
  ) {
    Object.freeze(this);
  }

  static from(props: MoneyProps): Money {
    if (typeof props.amount !== 'string' || !/^\d+(?:\.\d{1,2})?$/.test(props.amount) ||
        typeof props.currency !== 'string' || !CURRENCIES.has(props.currency)) {
      throw new RangeError('Invalid money amount or unsupported ISO 4217 currency');
    }
    const value = new ExactDecimal(props.amount);
    if (value.gt(MAX_AMOUNT)) throw new RangeError('Amount exceeds numeric(38,2)');
    return new Money(value, props.currency);
  }

  static zero(currency: string): Money {
    return Money.from({ amount: '0.00', currency });
  }

  add(other: Money): Money {
    this.assertSameCurrency(other);
    return new Money(this.value.plus(other.value), this.currency);
  }

  subtract(other: Money): Money {
    this.assertSameCurrency(other);
    return new Money(this.value.minus(other.value), this.currency);
  }

  negate(): Money {
    return new Money(this.value.negated(), this.currency);
  }

  isZero(): boolean {
    return this.value.isZero();
  }

  isNegative(): boolean {
    return this.value.lt('0');
  }

  isPositive(): boolean {
    return this.value.gt('0');
  }

  exceedsStorageLimit(): boolean {
    return this.value.abs().gt(MAX_AMOUNT);
  }

  isLessThan(other: Money): boolean {
    this.assertSameCurrency(other);
    return this.value.lt(other.value);
  }

  equals(other: Money): boolean {
    return this.currency === other.currency && this.value.eq(other.value);
  }

  toJSON(): MoneyProps {
    return { amount: this.value.toFixed(2), currency: this.currency };
  }

  toString(): string {
    return this.value.toFixed(2);
  }

  private assertSameCurrency(other: Money): void {
    if (this.currency !== other.currency) throw new RangeError('Currency mismatch');
  }
}
