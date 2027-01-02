const assert=require('node:assert/strict');
const {openDemo,waitFor}=require('./ui_session.cjs');
(async()=>{
 const session=await openDemo('http://127.0.0.1:8090/calendar');
 try {
  const {dom,doc}=session;
  await waitFor(()=>doc.querySelectorAll('#pms-calendar-rows tr').length===10);
  doc.querySelector('#pms-today').click();
  const today=new Intl.DateTimeFormat('sv-SE',{timeZone:'Europe/Madrid'}).format(new Date());
  const cells=()=>[...doc.querySelectorAll(`#pms-calendar-rows .pms-day[data-day="${today}"]`)];
  async function check(count) {
   await waitFor(()=>cells().length===count&&cells().every(cell=>cell.querySelector('strong').textContent!=='—'));
  }
  await check(10);
  doc.querySelector('#pms-calendar-next').click();await check(5);
  const portfolio=doc.querySelector('#pms-portfolio');
  portfolio.value='2';portfolio.dispatchEvent(new dom.window.Event('change',{bubbles:true}));
  await check(10);
  doc.querySelector('#pms-calendar-next').click();await check(5);
  assert.equal(doc.querySelector('#pms-error').textContent,'');
  console.log('PASS: today prices or agreed booking rates rendered for all 30 apartments in both portfolios');
 } finally {await session.close()}
})().catch(error=>{console.error(error);process.exit(1)});
