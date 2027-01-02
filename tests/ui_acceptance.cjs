const assert=require('node:assert/strict');
const {openDemo,waitFor}=require('./ui_session.cjs');
(async()=>{
 let session;
 try {
  session=await openDemo();
  let {dom,doc}=session;
  await waitFor(()=>doc.querySelectorAll('#pms-home-prices .pms-price-row').length===10);
  assert.equal(doc.documentElement.lang,'en');
  assert.equal(doc.title,'Bravo Manager');
  for(const name of ['calendar','apartments','metrics','rules']) {
   doc.querySelector(`.pms-nav[data-screen="${name}"]`).click();
   assert.equal(dom.window.location.pathname,`/${name}`);
   assert.equal(doc.querySelector(`#pms-${name}`).hidden,false);
  }
  doc.querySelector('.pms-nav[data-screen="calendar"]').click();
  await waitFor(()=>doc.querySelectorAll('#pms-calendar-rows tr').length===10);
  assert.equal(doc.querySelectorAll('#pms-calendar-rows .pms-day').length,70);
  assert(doc.querySelectorAll('#pms-calendar-rows .pms-reserved').length>0);
  assert.equal(doc.querySelector('#pms-error').textContent,'');
  await session.close();session=null;
  for(const name of ['calendar','apartments','metrics','rules']) {
   session=await openDemo(`http://127.0.0.1:8090/${name}`);
   await waitFor(()=>session.doc.querySelectorAll('#pms-home-prices .pms-price-row').length===10);
   assert.equal(session.doc.querySelector(`#pms-${name}`).hidden,false);
   assert.equal(session.dom.window.location.pathname,`/${name}`);
   await session.close();session=null;
  }
  console.log('PASS: live English UI, 10x7 grid, navigation and direct-route reloads');
 } finally {if(session)await session.close()}
})().catch(error=>{console.error(error);process.exit(1)});
