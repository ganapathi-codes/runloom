// Real Go APIs and isolated file storage; synthetic login and seeded run records.
// No Temporal executions, model calls, or writes to the user's local cluster.
import assert from 'node:assert/strict';
const backend=process.env.RUNLOOM_PROMPT_API || 'http://127.0.0.1:17290';
const fixture=await (await fetch(backend+'/fixture')).json();
assert(fixture.other_team,'Start TestPromptBrowserAPI with RUNLOOM_DASHBOARD_BROWSER=1');
const {chromium}=await import(process.env.RUNLOOM_PLAYWRIGHT_MODULE || 'playwright');
const browser=await chromium.launch({headless:true,...(process.env.RUNLOOM_CHROME?{executablePath:process.env.RUNLOOM_CHROME}:{})});
const page=await browser.newPage({viewport:{width:1600,height:1050}});
page.setDefaultTimeout(15000);
let token='admin';const errors=[];page.on('pageerror',e=>errors.push(e.message));
const call=(path,body,team=fixture.team,credential=token)=>fetch(backend+'/api/v1/studio/'+path,{method:body===undefined?'GET':'POST',headers:{authorization:'Bearer '+credential,'X-Runloom-Team':team,'Content-Type':'application/json'},body:body===undefined?undefined:JSON.stringify(body)});
// Set runsHook to delay or fail the next request for a later page (it carries a cursor); it can return a response to send instead.
let runsHook=null;
// Set apiHook to {match(url,request),reply()} to watch, delay or replace the next matching request; reply can return a response to send instead.
let apiHook=null;
let countRequests=0;
await page.route('**/api/**',async route=>{
 const url=new URL(route.request().url());
 if(runsHook&&url.pathname.endsWith('/runs')&&url.searchParams.has('cursor')){const replacement=await runsHook();if(replacement)return route.fulfill(replacement);}
 if(url.pathname.endsWith('/run-counts'))countRequests++;
 if(apiHook?.match(url,route.request())){const {reply}=apiHook;apiHook=null;const replacement=await reply(url);if(replacement)return route.fulfill(replacement);}
 if(url.pathname.endsWith('/auth/config'))return route.fulfill({status:503,json:{}});
 if(url.pathname.endsWith('/health'))return route.fulfill({json:{temporal:true,database:true}});
 const response=await route.fetch({url:backend+url.pathname+url.search,headers:{...route.request().headers(),authorization:'Bearer '+token}});
 return route.fulfill({response});
});
const component=(selector,expression)=>page.evaluate(({selector,expression})=>new Function('c',`return (${expression})`)(window.ng.getComponent(document.querySelector(selector))),{selector,expression});
const shell=expression=>component('app-root',expression);
const library=page.locator('runloom-prompt-library');
const runs=page.locator('runloom-run-history');
try {
 await page.goto(process.env.RUNLOOM_UI_URL || 'http://localhost:4420');
 await page.waitForFunction(()=>window.ng?.getComponent(document.querySelector('app-root'))?.auth.ready());
 await page.evaluate(({team,org,other_team})=>{const shell=window.ng.getComponent(document.querySelector('app-root')),auth=shell.auth;shell.error='';auth.bearer=async()=>'synthetic';auth.profile.set({user:{id:'admin',email:'admin@example.test',name:'Tester'},organizations:[{id:org,name:'Runloom test',role:'owner',teams:[{id:team,name:'Product',role:'admin'},{id:other_team,name:'Other team',role:'admin'}]}]});auth.organizationId.set(org);auth.teamId.set(team);auth.signedIn.set(true);},fixture);
 await page.locator('runloom-studio').waitFor();await page.waitForTimeout(500);
 await page.getByRole('button',{name:'Prompt library',exact:true}).click();
 await library.getByRole('button',{name:'New prompt',exact:true}).click();
 await library.getByRole('textbox',{name:'Prompt ID',exact:true}).fill('greeting');
 await library.getByRole('textbox',{name:'Prompt name',exact:true}).fill('Customer greeting');
 await library.getByRole('textbox',{name:'Prompt template',exact:true}).fill('Hello ${vars.value1}');
 await library.getByRole('button',{name:'Add input',exact:true}).click();
 await page.getByRole('button',{name:'Run history',exact:true}).click();
 await page.getByRole('dialog').getByRole('button',{name:'Keep editing',exact:true}).click();
 assert.equal(await library.getByRole('textbox',{name:'Prompt name',exact:true}).inputValue(),'Customer greeting');
 const guard=await component('runloom-prompt-library',"(()=>{const e=new Event('beforeunload',{cancelable:true});c.beforeUnload(e);return e.defaultPrevented;})()");assert(guard);
 await library.getByRole('button',{name:'Save draft',exact:true}).click();
 await page.waitForFunction(()=>window.ng.getComponent(document.querySelector('runloom-prompt-library')).draft?.revision===1);
 await library.getByRole('button',{name:'Publish prompt',exact:true}).click();
 await page.waitForFunction(()=>window.ng.getComponent(document.querySelector('runloom-prompt-library')).draft?.version===1);
 await library.getByText('Preview with sample inputs',{exact:true}).click();
 await library.getByRole('textbox',{name:'Sample inputs (JSON)',exact:true}).fill('{"value1":"Avery"}');
 await library.getByRole('button',{name:'Preview prompt',exact:true}).click();
 await library.locator('pre').filter({hasText:'Hello Avery'}).waitFor();
 const published=await (await call('prompts/greeting?version=1')).json();assert.equal(published.template.text,'Hello ${vars.value1}');
 const latest=await (await call('prompts/greeting')).json();latest.name='Concurrent update';assert.equal((await call('prompts/greeting/save',latest)).status,200);
 await library.getByRole('textbox',{name:'Prompt template',exact:true}).fill('Unsaved concurrent change');
 await library.getByRole('button',{name:'Save draft',exact:true}).click();
 await library.locator('runloom-notice').filter({hasText:/changed|conflict|revision/i}).waitFor();
 assert.equal(await library.getByRole('textbox',{name:'Prompt template',exact:true}).inputValue(),'Unsaved concurrent change');
 await library.getByRole('button',{name:'Close editor',exact:true}).click();
 await page.getByRole('dialog').getByRole('button',{name:'Discard changes',exact:true}).click();
 await library.getByRole('button',{name:'Refresh library',exact:true}).click();
 await library.getByRole('button',{name:'Open prompt Concurrent update',exact:true}).click();
 await library.getByRole('checkbox',{name:'Required',exact:true}).uncheck();
 await library.getByRole('checkbox',{name:'Provide default value',exact:true}).check();
 await library.getByRole('button',{name:'Save draft',exact:true}).click();
 await page.waitForFunction(()=>{const c=window.ng.getComponent(document.querySelector('runloom-prompt-library'));return !c.busy&&!c.dirty;});
 const emptyDefault=await (await call('prompts/greeting')).json();assert.equal(emptyDefault.template.variables[0].default,'');
 assert.equal((await (await call('prompts/greeting?version=1')).json()).template.variables[0].required,true);
 await library.getByRole('searchbox',{name:'Search prompts',exact:true}).fill('unmatched');
 await library.getByText('No prompts match your filters.',{exact:true}).waitFor();
 await library.getByRole('searchbox',{name:'Search prompts',exact:true}).fill('');
 await page.getByRole('button',{name:'Run history',exact:true}).click();
 await runs.locator('tbody tr').first().waitFor();
 const next=runs.getByRole('button',{name:'Next runs',exact:true});
 const pageRows=async n=>{await runs.locator('.pagination span').filter({hasText:`Page ${n} of`}).waitFor();await page.waitForFunction(()=>!window.ng.getComponent(document.querySelector('runloom-run-history')).busy);return runs.locator('small.run-id').allTextContents();};
 // 32 seeded runs, 10 per page from the server: pages of 10, 10, 10 and 2.
 for(const [n,size] of [[1,10],[2,10],[3,10],[4,2]]){if(n>1)await next.click();assert.equal((await pageRows(n)).length,size);}
 assert(await next.isDisabled());
 // Filters run on the server over every stored run: the 11 failed runs are a page of 10, then 1,
 // with totals for all of them, and Previous shows page 1 unchanged.
 const status=runs.getByRole('combobox',{name:'Status',exact:true});
 await status.selectOption('failed');const firstFailed=await pageRows(1);assert.equal(firstFailed.length,10);
 await runs.locator('.pagination span').filter({hasText:'Page 1 of 2'}).waitFor();
 await runs.getByText('11 matching runs',{exact:false}).waitFor();
 await next.click();const olderFailed=await pageRows(2);assert.equal(olderFailed.length,1);assert(await next.isDisabled());
 assert.equal(new Set([...firstFailed,...olderFailed]).size,11);
 const countsBefore=countRequests;
 await runs.getByRole('button',{name:'Previous runs',exact:true}).click();assert.deepEqual(await pageRows(1),firstFailed);
 assert.equal(countRequests,countsBefore,'Previous reuses the totals instead of counting again');
 // Workflow and run type filters are server-side too: 8 runs of workflow-1, 16 test runs.
 await runs.getByRole('button',{name:'Clear filters',exact:true}).click();await pageRows(1);
 await runs.getByRole('combobox',{name:'Workflow',exact:true}).selectOption('workflow-1');assert.equal((await pageRows(1)).length,8);
 assert(await next.isDisabled());
 await runs.getByRole('button',{name:'Clear filters',exact:true}).click();await pageRows(1);
 await runs.getByRole('combobox',{name:'Run type',exact:true}).selectOption('test');assert.equal((await pageRows(1)).length,10);
 await next.click();assert.equal((await pageRows(2)).length,6);
 await runs.getByRole('button',{name:'Clear filters',exact:true}).click();assert.equal((await pageRows(1)).length,10);
 // Sorting orders each page; pages stay newest first and never repeat a run.
 await runs.getByRole('button',{name:'Sort by started'}).click();await runs.locator('th[aria-sort="ascending"]').filter({hasText:'Started'}).waitFor();
 const seen=[];for(let n=1;;n++){const ids=await pageRows(n);assert.deepEqual(ids,[...ids].sort());seen.push(...ids);if(await next.isDisabled())break;await next.click();}
 assert.equal(seen.length,32);assert.equal(new Set(seen).size,32);
 await runs.getByRole('button',{name:'Sort by started'}).click();await runs.locator('th[aria-sort="descending"]').filter({hasText:'Started'}).waitFor();
 // A failed page load keeps the page shown, says so beside the buttons, and the next click retries.
 await runs.getByRole('button',{name:'Clear filters',exact:true}).click();await pageRows(1);
 await status.selectOption('failed');assert.deepEqual(await pageRows(1),firstFailed);
 runsHook=()=>{runsHook=null;return {status:503,json:{detail:'Run history is temporarily unavailable.'}};};
 const pageStatus=runs.locator('.pagination [role="status"]');
 await next.click();await runs.getByText('Run history is temporarily unavailable.').waitFor();assert.deepEqual(await pageRows(1),firstFailed);
 await pageStatus.filter({hasText:'Couldn’t load this page. Select Next runs or Previous runs to try again.'}).waitFor();
 assert(!(await next.isDisabled()));await next.click();assert.deepEqual(await pageRows(2),olderFailed);
 // A refreshed page whose runs all left the filter (here: page 2's failed run changed status) returns to the last page with runs.
 runsHook=()=>{runsHook=null;return {json:[]};};
 await runs.getByRole('button',{name:'Refresh runs',exact:true}).click();assert.deepEqual(await pageRows(1),firstFailed);
 // Changing a filter while a page is still loading shows the new page 1, not the late response.
 let release;const held=new Promise(arrived=>{runsHook=()=>{runsHook=null;arrived();return new Promise(resolve=>release=resolve);};});
 await next.click();await held;
 await pageStatus.filter({hasText:'Loading runs…'}).waitFor();
 assert(await runs.getByRole('button',{name:'Refresh runs',exact:true}).isDisabled(),'Refresh keeps its label while a page loads');
 await status.selectOption('');release();assert.equal((await pageRows(1)).length,10);
 await runs.locator('.pagination span').filter({hasText:'Page 1 of 4'}).waitFor();
 // Totals load apart from the rows: slow totals don't hold the rows back, and totals for older filters are dropped.
 const shown=(n,p)=>page.waitForFunction(([n,p])=>{const c=window.ng.getComponent(document.querySelector('runloom-run-history'));return !c.busy&&c.page===p&&c.runs.length===n;},[n,p]);
 const failedTotals=url=>url.pathname.endsWith('/run-counts')&&url.searchParams.get('status')==='failed';
 let releaseCounts;const countsHeld=new Promise(arrived=>{apiHook={match:failedTotals,reply:()=>{arrived();return new Promise(resolve=>releaseCounts=resolve);}};});
 await status.selectOption('failed');await countsHeld;await shown(10,0);
 await runs.getByText('— matching runs',{exact:false}).waitFor();assert(!(await next.isDisabled()));
 await status.selectOption('');await runs.locator('.pagination span').filter({hasText:'Page 1 of 4'}).waitFor();
 releaseCounts({json:{total:99,completed:0,open:0,failed:99,capped:false}});await page.waitForTimeout(500);
 await runs.getByText('32 matching runs',{exact:false}).waitFor();
 // A refresh on the same filters must not keep the old total or page count if counting fails.
 apiHook={match:url=>url.pathname.endsWith('/run-counts'),reply:()=>({status:503,json:{detail:'Totals are unavailable.'}})};
 await runs.getByRole('button',{name:'Refresh runs',exact:true}).click();
 await shown(10,0);
 await runs.getByText('— matching runs',{exact:false}).waitFor();
 await runs.getByText('Page 1',{exact:true}).waitFor();
 assert(!(await next.isDisabled()));
 // Failed totals leave the rows and Next working, without an error.
 apiHook={match:failedTotals,reply:()=>({status:503,json:{detail:'Totals are unavailable.'}})};
 await status.selectOption('failed');await shown(10,0);await runs.getByText('— matching runs',{exact:false}).waitFor();
 await next.click();await shown(1,1);assert.equal(await component('runloom-run-history','c.error'),'');
 await runs.getByRole('button',{name:'Clear filters',exact:true}).click();await pageRows(1);
 await runs.getByRole('button',{name:'Sort by duration'}).click();await runs.locator('th[aria-sort="descending"]').filter({hasText:'Duration'}).waitFor();
 await runs.getByRole('button',{name:/^Open run /}).first().click();
 await runs.getByRole('dialog',{name:'Run details'}).locator('pre').filter({hasText:'Test customer'}).waitFor();
 await runs.getByText('workflow.completed',{exact:true}).waitFor();
 assert.equal((await call('runs/dashboard-run-31/history',undefined,fixture.other_team)).status,404);
 for(const theme of ['light','dark']){await page.evaluate(theme=>document.documentElement.setAttribute('data-theme',theme),theme);await page.waitForTimeout(300);if(process.env.RUNLOOM_SCREENSHOT_PREFIX)await page.screenshot({path:`${process.env.RUNLOOM_SCREENSHOT_PREFIX}-runs-${theme}.png`,fullPage:true});}
 await shell(`c.selectTeam('${fixture.other_team}')`);
 await runs.getByText('No workflow runs yet. Test a workflow from the builder to get started.',{exact:true}).waitFor();
 assert.equal(await runs.getByRole('dialog',{name:'Run details'}).count(),0);
 await shell(`c.selectTeam('${fixture.team}')`);
 // A team switch drops the old team's page, cursors and totals: after a failed first load, Refresh asks for the new team's page 1 without a cursor.
 await pageRows(1);await next.click();await pageRows(2);
 const otherRuns=(url,request)=>url.pathname.endsWith('/runs')&&request.headers()['x-runloom-team']===fixture.other_team;
 apiHook={match:otherRuns,reply:()=>({status:503,json:{detail:'Run history is temporarily unavailable.'}})};
 await shell(`c.selectTeam('${fixture.other_team}')`);await runs.getByText('Run history is temporarily unavailable.').waitFor();
 assert.equal(await component('runloom-run-history','c.page'),0);assert.notEqual(await component('runloom-run-history','c.counts?.total'),32);
 let refreshed;apiHook={match:otherRuns,reply:url=>{refreshed=url;}};
 await runs.getByRole('button',{name:'Refresh runs',exact:true}).click();
 await runs.getByText('No workflow runs yet. Test a workflow from the builder to get started.',{exact:true}).waitFor();
 assert(refreshed&&!refreshed.searchParams.has('cursor'),'Refresh after a failed team switch starts without the old cursor');
 await shell(`c.selectTeam('${fixture.team}')`);
 // Terminating a run from page 2 keeps page 2 and refreshes the totals. The fixture has no running runs,
 // so the opened run's details report it running and the terminate request is answered here.
 await pageRows(1);await next.click();const secondPage=await pageRows(2);
 apiHook={match:url=>url.pathname.endsWith('/history'),reply:async url=>{const history=await (await call(url.pathname.replace('/api/v1/studio/','')+url.search)).json();history.run.temporal_status='running';return {json:history};}};
 await runs.getByRole('button',{name:/^Open run /}).first().click();
 const details=runs.getByRole('dialog',{name:'Run details'});
 await details.getByRole('button',{name:'Terminate run',exact:true}).click();
 await details.getByRole('textbox',{name:'Termination reason'}).fill('Smoke test');
 apiHook={match:url=>url.pathname.endsWith('/terminate'),reply:()=>({json:{}})};
 const countsBeforeTerminate=countRequests;
 await details.getByRole('button',{name:'Confirm termination',exact:true}).click();
 await details.getByText('Run terminated.',{exact:true}).waitFor();
 await page.waitForFunction(()=>!window.ng.getComponent(document.querySelector('runloom-run-history')).busy);
 await component('runloom-run-history','c.close()');
 assert.deepEqual(await pageRows(2),secondPage);assert(countRequests>countsBeforeTerminate,'Terminate refreshes the totals');
 await page.getByRole('button',{name:'Prompt library',exact:true}).click();
 await library.getByRole('button',{name:'Open prompt Concurrent update',exact:true}).click();
 token='viewer';
 await shell("(()=>{const p=structuredClone(c.auth.profile());p.user={id:'viewer',email:'viewer@example.test'};p.organizations[0].role='member';p.organizations[0].teams[0].role='viewer';c.auth.profile.set(p);})()");
 await page.waitForFunction(()=>[...document.querySelectorAll('runloom-prompt-library button')].find(b=>b.textContent.trim()==='New prompt')?.disabled);
 assert(await library.getByRole('button',{name:'New prompt',exact:true}).isDisabled());assert(await library.getByRole('button',{name:'Save draft',exact:true}).isDisabled());
 assert.equal((await call('prompts/greeting/save',emptyDefault,fixture.team,'viewer')).status,403);
 assert.equal((await call('runs/dashboard-run-31/history',undefined,fixture.team,'viewer')).status,200);
 assert.deepEqual(errors,[]);
 console.log('PASS real-API prompt CRUD/publish/history/preview/conflicts, empty defaults, guarded navigation, run filters/sort/pages/audits, team isolation and viewer permissions');
} finally {await page.unrouteAll({behavior:'ignoreErrors'});await browser.close();await fetch(backend+'/done',{method:'POST'});}
