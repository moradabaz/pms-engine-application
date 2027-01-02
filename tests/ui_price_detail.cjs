const assert=require('node:assert/strict');
const {openDemo,waitFor}=require('./ui_session.cjs');
(async()=>{
 const session=await openDemo('http://127.0.0.1:8090/apartments');
 try {
  const {dom,doc}=session;
  await waitFor(()=>doc.querySelectorAll('#pms-apartment-prices .pms-price-row').length===10);
  const night=doc.querySelector('#pms-night');
  night.value=new Intl.DateTimeFormat('sv-SE',{timeZone:'Europe/Madrid'}).format(new Date());
  night.dispatchEvent(new dom.window.Event('change',{bubbles:true}));
  await waitFor(()=>doc.querySelector('#pms-property-price').textContent!=='—');
  await waitFor(()=>doc.querySelector('#pms-price-history svg'));
  await waitFor(()=>doc.querySelector('#pms-zone-average').textContent!=='—');
  assert(doc.querySelector('#pms-zone-average-updated').textContent.startsWith('Updated'));
  doc.querySelector('#pms-property-explain').click();
  await waitFor(()=>!doc.querySelector('#pms-explanation').hidden);
  await waitFor(()=>doc.querySelector('#pms-explanation-content').textContent.length>100);
  assert.equal(doc.querySelector('#pms-error').textContent,'');
  console.log('PASS: live nightly price, SVG history, weighted zone average/update time and price explanation view');
 } finally {await session.close()}
})().catch(error=>{console.error(error);process.exit(1)});
