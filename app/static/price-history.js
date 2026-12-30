import {esc, money} from './format.js';

export function priceMovement(points) {
  if (points.length < 2) return {text: '—', direction: 'unknown'};
  const previous = Number(points.at(-2).price_eur);
  const current = Number(points.at(-1).price_eur);
  const change = current - previous;
  if (Math.abs(change) < 0.005) return {text: '→ No change', direction: 'flat'};
  const arrow = change > 0 ? '↑' : '↓';
  const percent = previous ? ` (${change > 0 ? '+' : ''}${(change / previous * 100).toFixed(1)}%)` : '';
  return {text: `${arrow} ${change > 0 ? '+' : '−'}${money(Math.abs(change))}${percent}`, direction: change > 0 ? 'up' : 'down'};
}

export function priceHistoryChart(points) {
  if (!points.length) return '<div class="pms-history-empty">No price decisions recorded for this stay date</div>';
  const values = points.map(point => Number(point.price_eur));
  const min = Math.min(...values), max = Math.max(...values), span = Math.max(1, max - min);
  const coords = values.map((value, index) => {
    const x = values.length === 1 ? 140 : 12 + index * 256 / (values.length - 1);
    const y = 72 - (value - min) / span * 56;
    return `${x.toFixed(1)},${y.toFixed(1)}`;
  });
  const last = coords.at(-1).split(',');
  const start = new Date(points[0].decided_at).toLocaleTimeString('en-GB', {hour:'2-digit', minute:'2-digit'});
  const end = new Date(points.at(-1).decided_at).toLocaleTimeString('en-GB', {hour:'2-digit', minute:'2-digit'});
  return `<div class="pms-history-chart"><svg viewBox="0 0 280 88" role="img" aria-label="${points.length} recommended prices, from ${esc(money(values[0]))} to ${esc(money(values.at(-1)))}"><path class="pms-chart-grid" d="M8 16H272 M8 44H272 M8 72H272"/><polyline class="pms-chart-line" points="${coords.join(' ')}"/><circle class="pms-chart-dot" cx="${last[0]}" cy="${last[1]}" r="3"/></svg><div class="pms-history-range"><span>${esc(start)} · ${esc(money(values[0]))}</span><strong>${points.length} decisions</strong><span>${esc(end)} · ${esc(money(values.at(-1)))}</span></div></div>`;
}
