// Run the actual ES modules in a DOM harness; this is not a visual browser test.
const {JSDOM, VirtualConsole} = require('jsdom');
const vm = require('node:vm');
const fs = require('node:fs/promises');
const path = require('node:path');
async function openDemo(url='http://127.0.0.1:8090/') {
  const errors=[];
  const virtualConsole=new VirtualConsole();
  virtualConsole.on('jsdomError', error=>errors.push(error.message));
  const dom=await JSDOM.fromURL(url, {runScripts:'outside-only',pretendToBeVisual:true,virtualConsole});
  let pending=0;
  const intervals=[];
  const interval=dom.window.setInterval.bind(dom.window);
  dom.window.setInterval=(...args)=>{const id=interval(...args);intervals.push(id);return id};
  dom.window.fetch=async(url,options)=>{
    pending++;
    try {
      const response=await fetch(new URL(url,dom.window.location.href),options);
      const text=await response.text();
      return {ok:response.ok,status:response.status,json:async()=>JSON.parse(text)};
    } finally {pending--}
  };
  const context=dom.getInternalVMContext();
  const root=path.resolve(__dirname,'../app/static');
  const modules=new Map();
  async function load(filename) {
    if(!filename.startsWith(root+path.sep))throw Error('Module outside static directory');
    if(modules.has(filename))return modules.get(filename);
    const module=new vm.SourceTextModule(await fs.readFile(filename,'utf8'),{context,identifier:filename});
    modules.set(filename,module);
    await module.link((specifier,parent)=>load(path.resolve(path.dirname(parent.identifier),specifier)));
    return module;
  }
  await (await load(path.join(root,'app.js'))).evaluate();
  async function close() {
    intervals.forEach(id=>dom.window.clearInterval(id));
    await waitFor(()=>pending===0);
    await new Promise(resolve=>setTimeout(resolve,100));
    dom.window.close();
  }
  return {dom,doc:dom.window.document,errors,close};
}
async function waitFor(test) {
  for(let i=0;i<200;i++) {
    if(test())return;
    await new Promise(resolve=>setTimeout(resolve,50));
  }
  throw Error('Timed out waiting for live UI');
}
module.exports={openDemo,waitFor};
