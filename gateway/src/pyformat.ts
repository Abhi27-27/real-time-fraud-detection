/**
 * Small helpers that copy exactly how Python / pandas / NumPy behave, so the gateway's features match
 * the notebook bit for bit. Each one exists because a "normal" JavaScript version gives a slightly
 * different answer.
 */

/**
 * Python's str() of a float: 315 -> "315.0", 72.5 -> "72.5", -13 -> "-13.0".
 * JavaScript writes 315 as "315", which would build a different customer ID (card_id).
 */
export function pyFloatStr(x: number): string {
  if (!Number.isFinite(x)) return Number.isNaN(x) ? "nan" : x > 0 ? "inf" : "-inf";
  if (Number.isInteger(x) && Math.abs(x) < 1e16) return (Object.is(x, -0) ? "-0" : String(x)) + ".0";
  const abs = Math.abs(x);
  if (abs >= 1e16 || abs < 1e-4) {
    // Python switches to scientific notation earlier than JavaScript: 1e-05, 1.5e+16
    const [mant, exp] = x.toExponential().split("e");
    const e = Number(exp);
    return `${mant}e${e < 0 ? "-" : "+"}${String(Math.abs(e)).padStart(2, "0")}`;
  }
  return String(x); // both languages print the shortest digits that read back to the same number
}

/**
 * NumPy's rounding: halves go to the nearest even number (2.5 -> 2, 3.5 -> 4).
 * JavaScript's Math.round always rounds halves up.
 */
export function roundHalfEven(y: number): number {
  const r = Math.round(y);
  return Math.abs(y % 1) === 0.5 ? 2 * Math.round(y / 2) : r;
}

/** np.round(x, decimals) for decimals > 0: multiply, round half-even, divide (exactly NumPy's steps). */
export function npRound(x: number, decimals: number): number {
  const f = 10 ** decimals;
  return roundHalfEven(x * f) / f;
}

/**
 * Running total the way pandas' groupby().cumsum() adds numbers: Kahan (compensated) summation.
 * It carries the tiny rounding error forward, so long sums stay accurate. A plain `total += x`
 * gives a different last digit after a few thousand payments.
 */
export interface KahanSum {
  sum: number;
  comp: number;
}

export function kahanAdd(acc: KahanSum, value: number): KahanSum {
  const y = value - acc.comp;
  const t = acc.sum + y;
  return { sum: t, comp: t - acc.sum - y };
}
