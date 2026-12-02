// UI capture in the existing Chrome session; no browser profile is launched.
const fs=require('node:fs'),path=require('node:path');
function findChromium(){
 for(const candidate of [process.env.PLAYWRIGHT_MODULE,'playwright'].filter(Boolean)){
  try{return require(candidate).chromium}catch{}
 }
 if(process.env.LOCALAPPDATA){
  const cache=path.join(process.env.LOCALAPPDATA,'npm-cache/_npx');
  if(fs.existsSync(cache))for(const name of fs.readdirSync(cache)){
   try{return require(path.join(cache,name,'node_modules/playwright')).chromium}catch{}
  }
 }
 return null;
}
const chromium=findChromium();
const directory=path.resolve(process.argv[2]),out=path.join(directory,'ui');
fs.mkdirSync(out,{recursive:true});
const get=async url=>{const r=await fetch(url,{signal:AbortSignal.timeout(10000)});if(!r.ok)throw new Error('HTTP '+r.status);return r.json()};
const duration=s=>Date.parse(s.completionTime.replace(/GMT$/,'Z'))-Date.parse(s.submissionTime.replace(/GMT$/,'Z'));
(async()=>{
 const expected=JSON.parse(fs.readFileSync(path.join(directory,'application.json'),'utf8'));
 let browser,page,raw=false;
 try{
  try{if(!chromium)throw new Error('Playwright unavailable');browser=await chromium.connectOverCDP('http://127.0.0.1:9222',{timeout:8000});}
  catch{raw=true;browser=await require('./cdp_helpers.cjs').connectOverCDP('http://127.0.0.1:9222');}
  page=await browser.contexts()[0].newPage();await page.setViewportSize({width:1440,height:1000});
  const apps=await get('http://127.0.0.1:4040/api/v1/applications');
  const app=apps.find(x=>x.id===expected.application_id);
  if(!app||app.name!==expected.name)throw new Error('Application identity mismatch');
  const stages=JSON.parse(fs.readFileSync(path.join(directory,'stages.json'),'utf8'));
  const completed=stages.filter(s=>s.status==='COMPLETE'&&s.submissionTime&&s.completionTime);
  completed.sort((a,b)=>duration(b)-duration(a));
  const slow=completed[0];
  const routes=[['jobs','/jobs/'],['stages','/stages/']];
  if(slow)routes.push(['slowest-stage',`/stages/stage/?id=${slow.stageId}&attempt=${slow.attemptId}`]);
  if(app.name.includes('stream'))routes.push(['streaming','/StreamingQuery/']);
  const manifest={application_id:app.id,name:app.name,captured_at:new Date().toISOString(),slowest_stage:slow?.stageId,stage_wall_seconds:slow?duration(slow)/1000:null,files:[]};
  for(const [name,route] of routes){
   await page.goto('http://127.0.0.1:4040'+route,{waitUntil:'domcontentloaded',timeout:20000});
   if(raw)await page.waitForFrontend();else await page.waitForLoadState('networkidle',{timeout:10000}).catch(()=>{});
   fs.writeFileSync(path.join(out,name+'.txt'),await page.locator('body').innerText());
   await page.bringToFront();
   try{await page.screenshot({path:path.join(out,name+'.png'),fullPage:true,timeout:15000});manifest.files.push(name+'.png')}
   catch(e){manifest[name+'_error']=e.message}
  }
  fs.writeFileSync(path.join(out,'manifest.json'),JSON.stringify(manifest,null,2));
  console.log(JSON.stringify(manifest));
 }finally{fs.writeFileSync(path.join(directory,'release_ui'),'capture complete');if(page)await page.close();if(browser)await browser.close();}
})().catch(e=>{console.error(e.message);process.exitCode=1});
