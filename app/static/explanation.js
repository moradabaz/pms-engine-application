import {esc, exactMoney, percent, readable, moment} from "./format.js";

export function priceBreakdown(decision,booked=false){
  if(!decision)return '<p class="pms-breakdown-intro">A current recommendation is not available for this apartment and night. Its calculation is pending.</p>';
  const c=decision.calculation||{},cost=decision.cost_inputs||{},market=decision.market_inputs||{},output=decision.output||{};
  const tile=(label,value)=>`<div><span>${esc(label)}</span><strong>${esc(value)}</strong></div>`;
  const grid=items=>`<div class="pms-breakdown-grid">${items.map(([label,value])=>tile(label,value)).join('')}</div>`;
  const lines=Array.isArray(c.decision_components)?c.decision_components:[];
  const costs=Array.isArray(cost.cost_breakdown)?cost.cost_breakdown:[];
  const channels=Array.isArray(c.channel_price_matrix)?c.channel_price_matrix:[];
  const stays=Array.isArray(c.los_floor_matrix)?c.los_floor_matrix:[];
  const override=c.manual_override;
  const table=(headers,rows)=>`<div class="pms-breakdown-table-wrap"><table><thead><tr>${headers.map(h=>`<th scope="col">${esc(h)}</th>`).join('')}</tr></thead><tbody>${rows.map(row=>`<tr>${row.map(cell=>`<td>${esc(cell)}</td>`).join('')}</tr>`).join('')}</tbody></table></div>`;
  let html=`<p class="pms-breakdown-intro">Recommendation for ${esc(decision.target_date||'selected night')} · calculated ${esc(moment(decision.decided_at))}. Market observations and costs are simulated in this demo.${booked?' This is the current recommendation, separate from the reservation’s agreed rate.':''}</p>`;
  html+=grid([['Recommended nightly price',exactMoney(output.suggested_price_eur)],['Applied rule',readable(c.rule_applied)],['Break-even price',exactMoney(c.break_even_revenue_eur)],['Profitability floor',exactMoney(c.profitable_floor_eur)]]);
  if(override){html+=`<p class="pms-breakdown-warning"><strong>Manual price${Number(override.expected_loss_eur)>0?' · below floor':''}</strong><br>${esc(exactMoney(override.override_price_eur))} · ${esc(override.reason||'No reason provided')}<br>Set by ${esc(override.authorized_by||'Unknown')} · expires ${esc(moment(override.valid_until))}${Number(override.expected_loss_eur)>0?` · ${esc(exactMoney(override.expected_loss_eur))} below the calculated minimum`:''}</p>`;}
  html+='<h3>Why the engine chose this price</h3>'+(lines.length?`<ul>${lines.map(x=>`<li>${esc(x.label||readable(x.code))}</li>`).join('')}</ul>`:'<p class="pms-breakdown-intro">Decision factors are not available.</p>');
  html+='<h3>Market and pricing strategy</h3>';
  html+=grid([['Market area',market.market_area||'—'],['Raw market average',exactMoney(market.avg_nightly_rate_eur)],['Property reference price',exactMoney(c.property_reference_price_eur)],['Adjusted market reference',exactMoney(c.market_reference_price_eur)],['Market occupancy',percent(market.occupancy_rate)],['Market sample',market.sample_size==null?'—':`${market.sample_size} listings`],['Market collected',moment(market.collected_at)],['Days to arrival',c.days_to_arrival??'—'],['Target margin',percent(c.target_margin)],['Competitive discount',percent(c.competitiveness_discount)],['Strategy version',c.pricing_strategy_version==null?'—':`v${c.pricing_strategy_version}`],['Effective margin on cost',percent(output.effective_margin)]]);
  html+='<p class="pms-breakdown-intro">Effective margin is measured against cost, not revenue. Market values are observations for the relevant segment and night.</p>';
  html+='<h3>Costs used by the engine</h3>';
  html+=grid([['Fixed and allocated',exactMoney(cost.fixed_and_allocated_costs_eur)],['Per booking',exactMoney(cost.per_booking_cost_eur)],['Percentage costs',percent(cost.p)],['Cost records',cost.cost_lines_count??'—'],['Billing period',cost.billing_period?.start&&cost.billing_period?.end?`${cost.billing_period.start} – ${cost.billing_period.end}`:'—']]);
  html+='<p class="pms-breakdown-intro">Fixed and allocated costs are per day; per-booking costs and percentage costs have different bases. Cost categories are shown as provided by the engine.</p>';
  if(costs.length)html+=table(['Cost category','Scope','Amount','Calculation base'],costs.map(x=>[readable(x.concept),readable(x.scope),exactMoney(x.amount_eur),readable(x.calculation_base)]));
  if(channels.length){html+='<h3>By booking channel</h3>';html+=table(['Channel','Market average','Commission','Suggested / night','Rule'],channels.map(x=>[readable(x.platform),exactMoney(x.avg_nightly_rate_eur),percent(x.commission_pct),exactMoney(x.suggested_price_eur),readable(x.rule_applied)]));}
  if(stays.length){html+='<h3>By length of stay</h3>';html+=table(['Nights','Minimum / night','Suggested / night','Rule'],stays.map(x=>[x.stay_length??'—',exactMoney(x.minimum_price_eur),exactMoney(x.suggested_price_eur),readable(x.rule_applied)]));}
  return html;
}

export function explainPrice(decision, booked){
  if(!decision)return '<section class="pms-panel pms-explain-step"><div class="pms-explain-number">!</div><div><h2>Recommendation pending</h2><p>The engine has not provided a current price for this night. The explanation will appear when a valid recommendation is available.</p></div></section>';
  const market=decision.market_inputs||{},cost=decision.cost_inputs||{},calc=decision.calculation||{},output=decision.output||{};
  const value=(label,content)=>`<div class="pms-explain-value"><span>${esc(label)}</span><strong>${esc(content)}</strong></div>`;
  const step=(number,title,description,values)=>`<section class="pms-panel pms-explain-step"><div class="pms-explain-number">${number}</div><div><h2>${esc(title)}</h2><p>${esc(description)}</p><div class="pms-explain-values">${values.map(([label,content])=>value(label,content)).join('')}</div></div></section>`;
  let conclusion;
  switch(calc.rule_applied){
    case 'market_competitive': conclusion='The market-based candidate met the minimum profitable price, so the engine selected the market-based candidate.';break;
    case 'minimum_floor': conclusion='The market-based candidate was below the minimum profitable price. The engine selected the minimum instead.';break;
    case 'minimum_profitable_price': conclusion='The minimum profitable price exceeded the property market reference. The engine selected the minimum to protect the configured floor.';break;
    default: conclusion='The engine has returned the price below. Its decision rule is not available for this recommendation.';
  }
  let hero=`<div class="pms-explain-hero"><span>Recommended price for this night</span><strong>${esc(exactMoney(output.suggested_price_eur))}</strong><p>${esc(conclusion)}${booked?' This recommendation is separate from the rate agreed on the existing reservation.':''}</p></div>`;
  if(calc.manual_override){const o=calc.manual_override;hero+=`<p class="pms-breakdown-warning">A manager set a manual price of <strong>${esc(exactMoney(o.override_price_eur))}</strong> after the automatic calculation${Number(o.expected_loss_eur)>0?` · ${esc(exactMoney(o.expected_loss_eur))} below the calculated minimum`:''}. Reason: ${esc(o.reason||'Not provided')}. Set by ${esc(o.authorized_by||'Unknown')}; expires ${esc(moment(o.valid_until))}.</p>`;}
  const marketText='The engine starts with the average for similar properties in this market. It adjusts that reference for the apartment and booking window, then applies the competitiveness discount to obtain a market-based candidate.';
  const costText='The engine combines the fixed and allocated cost per night, booking costs, percentage costs and the target margin to calculate the minimum profitable price. These cost and market inputs are simulated for this demo.';
  const decisionText='The engine compares the market-based candidate with the minimum profitable price. If a manager sets a manual price, that exception is applied afterwards.';
  return hero+
    step('1','Start with the market',marketText,[['Market average',exactMoney(market.avg_nightly_rate_eur)],['Property reference after adjustments',exactMoney(calc.property_reference_price_eur)],['Competitive discount',percent(calc.competitiveness_discount)],['Market-based candidate',exactMoney(calc.market_reference_price_eur)]])+
    step('2','Calculate the minimum',costText,[['Fixed and allocated / night',exactMoney(cost.fixed_and_allocated_costs_eur)],['Per-booking costs',exactMoney(cost.per_booking_cost_eur)],['Percentage costs',percent(cost.p)],['Target margin',percent(calc.target_margin)],['Minimum profitable price',exactMoney(calc.profitable_floor_eur)]])+
    step('3','Choose the price',decisionText,[['Market-based candidate',exactMoney(calc.market_reference_price_eur)],['Minimum profitable price',exactMoney(calc.profitable_floor_eur)],['Recommended price',exactMoney(output.suggested_price_eur)]]);
}
