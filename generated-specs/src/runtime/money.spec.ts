import { Money } from './money';

describe('Money', () => {
  it('keeps exact decimals with the currency scale', () => {
    expect(Money.of('1250.5', 'COP').amount).toBe('1250.50');
    expect(Money.of('1250', 'JPY').amount).toBe('1250');
    expect(Money.of('0.1', 'USD').plus(Money.of('0.2', 'USD')).amount).toBe('0.30');
    expect(Money.of('-3.75', 'EUR').minus(Money.of('1.25', 'EUR')).amount).toBe('-5.00');
  });

  it('refuses more decimals than the currency has, and mixed currencies', () => {
    expect(() => Money.of('10.5', 'JPY')).toThrow(/0 decimals/);
    expect(() => Money.of('1e3', 'USD')).toThrow(/not a decimal/);
    expect(() => Money.of('1', 'USD').plus(Money.of('1', 'EUR'))).toThrow(/Cannot combine/);
  });

  it('rounds half to even', () => {
    expect(Money.of('0.25', 'USD').times('0.5').amount).toBe('0.12');
    expect(Money.of('0.35', 'USD').times('0.5').amount).toBe('0.18');
    expect(Money.of('100.00', 'COP').times('0.19').amount).toBe('19.00');
    expect(Money.of('-0.25', 'USD').times('0.5').amount).toBe('-0.12');
  });
});
