const {JSDOM} = require('jsdom');
const assert = require('assert');
const fs = require('fs');
const html = fs.readFileSync('app/static/index.html', 'utf8');
const script = ['format.js', 'explanation.js', 'price-history.js', 'app.js']
  .map(name => fs.readFileSync(`app/static/${name}`, 'utf8')
    .replace(/^import .*;\n/gm, '')
    .replace(/^export /gm, ''))
  .join('\n');
const tomorrow = new Date(Date.now() - new Date().getTimezoneOffset() * 60000 + 86400000).toISOString().slice(0, 10);
const next = new Date(Date.parse(tomorrow + 'T00:00:00Z') + 86400000).toISOString().slice(0,10);
const apartment = {apartment_id:'A-1', name:'Test apartment', city:'Barcelona', neighborhood:'Gràcia', latitude:41.4, longitude:2.16};
const decision = {
  apartment_id:'A-1', target_date:tomorrow, decided_at:'2026-12-28T10:00:00Z',
  output:{suggested_price_eur:123.45, effective_margin:0.25},
  cost_inputs:{fixed_and_allocated_costs_eur:30, per_booking_cost_eur:12, p:0.1, cost_lines_count:1,
    billing_period:{start:'2026-12-01',end:'2026-12-31'},cost_breakdown:[{concept:'cleaning',scope:'booking',amount_eur:12,calculation_base:'fixed_amount'}]},
  market_inputs:{market_area:'Barcelona/Gràcia',avg_nightly_rate_eur:150,occupancy_rate:0.6,sample_size:20,collected_at:'2026-12-28T09:00:00Z'},
  calculation:{rule_applied:'market_competitive',break_even_revenue_eur:40,profitable_floor_eur:50,
    target_margin:0.2,competitiveness_discount:0.05,pricing_strategy_version:2,property_reference_price_eur:140,market_reference_price_eur:123.45,
    decision_components:[{code:'test',label:'Market clears the floor <script>alert(1)</script>'}],
    channel_price_matrix:[{platform:'airbnb',avg_nightly_rate_eur:160,commission_pct:0.12,suggested_price_eur:132.15,rule_applied:'market_competitive'}],
    los_floor_matrix:[{stay_length:2,minimum_price_eur:45,suggested_price_eur:115.25,rule_applied:'market_competitive'}]}
};
const reservation = {reservation_id:'booking-1',apartment_id:'A-1',check_in:tomorrow,check_out:next,revenue_eur:80,channel:'direct',status:'confirmed',source:'simulated'};
const dom = new JSDOM(html, {url:'http://localhost/',runScripts:'outside-only',pretendToBeVisual:true});
dom.window.fetch = async path => {
  let value;
  if(path==='/api/portfolios')value=[{property_manager_id:1,company_name:'Demo'}];
  else if(path.startsWith('/api/overview'))value={apartments:1,confirmed_reservations:1,cancelled_reservations:0};
  else if(path.startsWith('/api/calendar'))value={apartments:[apartment],reservations:[reservation],prices:{[`A-1|${tomorrow}`]:decision},total_apartments:1,pricing_connected:true};
  else if(path.startsWith('/api/market-pulse'))value={connected:true,segments:[]};
  else if(path.includes('/price-history'))value={points:[]};
  else if(path.startsWith('/api/operational-metrics'))value={};
  else throw Error(`Unexpected request: ${path}`);
  return {ok:true,json:async()=>value};
};
const wait = async fn => {for(let i=0;i<100;i++){if(fn())return;await new Promise(r=>setTimeout(r,10))}throw Error('Timed out waiting for breakdown')};
(async()=>{
  dom.window.eval(script);
  const doc=dom.window.document;
  await wait(()=>doc.querySelector('#pms-property-price')?.textContent.includes('123.45'));
  doc.querySelector('#pms-property-explain').click();
  await wait(()=>!doc.querySelector('#pms-explanation').hidden && doc.querySelector('#pms-explanation-content').textContent.includes('Start with the market'));
  const explanation=doc.querySelector('#pms-explanation-content');
  for(const text of ['123.45','150.00','50.00','5.0%','Calculate the minimum','Choose the price'])assert(explanation.textContent.includes(text),text);
  const breakdown=doc.querySelector('#pms-explanation-technical-content');
  for(const text of ['123.45','50.00','40.00','25.0%','cleaning','airbnb','115.25','Market clears the floor'])assert(breakdown.textContent.includes(text),text);
  assert.equal(breakdown.querySelector('script'),null,'decision labels must be escaped');
  assert(doc.querySelector('#pms-explanation-subtitle').textContent.includes('Test apartment'));
  const floorDecision=JSON.parse(JSON.stringify(decision));
  floorDecision.calculation.rule_applied='minimum_floor';
  assert(dom.window.explainPrice(floorDecision,false).includes('selected the minimum'));
  floorDecision.calculation.rule_applied='minimum_profitable_price';
  assert(dom.window.explainPrice(floorDecision,false).includes('exceeded the property market reference'));
  floorDecision.calculation.manual_override={override_price_eur:10,expected_loss_eur:40,reason:'Special rate',authorized_by:'Manager',valid_until:'2099-01-01T00:00:00Z'};
  assert(dom.window.explainPrice(floorDecision,false).includes('below the calculated minimum'));
  doc.querySelector('#pms-explanation-back').click();
  assert.equal(doc.querySelector('#pms-apartments').hidden,false);
  doc.querySelector('.pms-nav[data-screen="calendar"]').click();
  await wait(()=>doc.querySelectorAll('#pms-calendar-rows .pms-day').length===7);
  doc.querySelector('#pms-calendar-rows .pms-day').click();
  assert(doc.querySelector('#pms-night-price').textContent.includes('80'));
  doc.querySelector('#pms-calendar-explain').click();
  await wait(()=>!doc.querySelector('#pms-explanation').hidden && doc.querySelector('#pms-explanation-content').textContent.includes('separate from the rate agreed'));
  doc.querySelector('#pms-explanation-back').click();
  await wait(()=>!doc.querySelector('#pms-calendar').hidden);
  doc.querySelectorAll('#pms-calendar-rows .pms-day')[1].click();
  doc.querySelector('#pms-calendar-explain').click();
  await wait(()=>doc.querySelector('#pms-explanation-content').textContent.includes('Recommendation pending'));
  assert(doc.querySelector('#pms-explanation-technical').hidden);
  await new Promise(r=>setTimeout(r,50));
  console.log('OK: price breakdown, costs, drivers, channels, booked-rate distinction, pending and escaping');
  dom.window.close();
})().catch(err=>{console.error(err);dom.window.close();process.exitCode=1});
