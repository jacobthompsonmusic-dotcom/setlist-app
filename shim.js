/* Stands in for Claude's storage so the Setlist page runs on its own.
   Every document lives on this device (IndexedDB). If sync is set up, one JSON file in a private GitHub repository is merged with it.
   Merge rule: newest edit wins, field by field, so edits made offline on two devices both survive unless they touch the same field. */
/* Object.hasOwn arrived in Safari 15.4 */
if(!Object.hasOwn)Object.defineProperty(Object,'hasOwn',{value:(o,k)=>Object.prototype.hasOwnProperty.call(Object(o),k),configurable:true,writable:true});
(()=>{
const DB='setlist',ST='kv';let docs=new Map(),clock=0,subs=new Set(),idb=null;
const clone=x=>x===undefined?undefined:JSON.parse(JSON.stringify(x));
const freeze=o=>{if(o&&typeof o==='object'){Object.values(o).forEach(freeze);Object.freeze(o)}return o};
const open=()=>new Promise((ok,no)=>{const r=indexedDB.open(DB,1);r.onupgradeneeded=()=>r.result.createObjectStore(ST);r.onsuccess=()=>ok(r.result);r.onerror=()=>no(r.error)});
const tx=(mode,fn)=>new Promise((ok,no)=>{const t=idb.transaction(ST,mode),q=fn(t.objectStore(ST));t.oncomplete=()=>ok(q&&q.result);t.onerror=t.onabort=()=>no(t.error||{code:'quota_exceeded'})});
const tick=()=>clock=Math.max(Date.now(),clock+1);
/* entry: {d:data, t:time of the last full write, f:{field:time of a later edit}} or {x:time deleted} */
const age=(e,k)=>(e.f&&e.f[k])||e.t;
const newest=e=>e.x||Math.max(e.t,...Object.values(e.f||{}));
function mergeDoc(a,b){if(!a)return b;if(!b)return a;
 if(a.x||b.x){if(a.x&&b.x)return a.x>=b.x?a:b;const del=a.x?a:b,live=a.x?b:a;return newest(live)>del.x?live:del}
 const d={},f={},t=Math.max(a.t,b.t);
 for(const k of new Set([...Object.keys(a.d),...Object.keys(b.d),...Object.keys(a.f||{}),...Object.keys(b.f||{})])){const ta=age(a,k),tb=age(b,k);
  const w=ta===tb?(JSON.stringify(a.d[k]??null)>=JSON.stringify(b.d[k]??null)?a:b):ta>tb?a:b,tw=Math.max(ta,tb);
  if(k in w.d)d[k]=w.d[k];if(tw!==t)f[k]=tw}
 return{d,t,f}}
const canon=e=>e.x?'x'+e.x:JSON.stringify([e.t,Object.keys(e.d).sort().map(k=>[k,e.d[k]]),Object.entries(e.f||{}).filter(([,v])=>v!==e.t).sort()]);
const collOf=p=>p.slice(0,p.lastIndexOf('/'));
/* several windows or tabs share the store: each write merges with what is stored, and the others are told */
const ch='BroadcastChannel'in self?new BroadcastChannel('setlist'):null;
let chain=Promise.resolve();
async function commit(entries,tell=true){const changed=[];
 await new Promise((ok,no)=>{const t=idb.transaction(ST,'readwrite'),s=t.objectStore(ST);
  for(const[p,e]of entries){const g=s.get('d:'+p);g.onsuccess=()=>{const m=mergeDoc(g.result,e);if(!g.result||canon(g.result)!==canon(m)){s.put(m,'d:'+p)}const was=docs.get(p);if(!was||canon(was)!==canon(m)){docs.set(p,m);changed.push(p)}}}
  t.oncomplete=ok;t.onerror=t.onabort=()=>no({code:(t.error&&t.error.name)==='QuotaExceededError'?'quota_exceeded':'unavailable'})});
 if(changed.length){const c=new Set(changed.map(collOf)),p=new Set(changed);subs.forEach(s=>{if(s.doc?p.has(s.path):c.has(s.path))s.fire()});if(tell&&ch)ch.postMessage(changed)}
 return changed}
if(ch)ch.onmessage=e=>{chain=chain.then(async()=>{const es=[];for(const p of e.data){const v=await tx('readonly',s=>s.get('d:'+p));if(v)es.push([p,v])}await commit(es,false)}).catch(console.warn)};
const write=(p,make)=>{const r=chain.then(async()=>{await ready;await commit([[p,make(docs.get(p))]]);sync.soon()});chain=r.catch(()=>{});return r};
const snapOf=p=>{const e=docs.get(p),on=!!(e&&!e.x);return{id:p.slice(p.lastIndexOf('/')+1),exists:on,metadata:{fromCache:false,hasPendingWrites:false},data:()=>on?freeze(clone(e.d)):undefined}};
const listOf=p=>({metadata:{fromCache:false,hasPendingWrites:false},docs:[...docs.keys()].filter(k=>collOf(k)===p&&!docs.get(k).x).map(snapOf)});
const watch=(path,doc,cb,err)=>{let q=false;const s={path,doc,fire(){if(q)return;q=true;queueMicrotask(()=>{q=false;if(subs.has(s))try{cb(doc?snapOf(path):listOf(path))}catch(e){console.error(e)}})}};subs.add(s);ready.then(()=>s.fire(),err);return()=>subs.delete(s)};
const id=()=>{const a='ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789';return Array.from(crypto.getRandomValues(new Uint8Array(20)),x=>a[x%62]).join('')};
const doc=p=>({id:p.slice(p.lastIndexOf('/')+1),path:p,
 get:async()=>{await ready;await chain;return snapOf(p)},
 set:d=>{d=clone(d);return write(p,()=>({d,t:tick(),f:{}}))},
 update:d=>{d=clone(d);return write(p,o=>{if(!o||o.x)throw{code:'invalid_argument'};const t=tick(),f={...(o.f||{})};Object.keys(d).forEach(k=>f[k]=t);return{d:{...o.d,...d},t:o.t,f}})},
 delete:()=>write(p,()=>({x:tick()})),
 onSnapshot:(cb,err)=>watch(p,true,cb,err)});
const db={doc,collection:p=>({doc:i=>doc(p+'/'+(i||id())),get:async()=>{await ready;await chain;return listOf(p)},onSnapshot:(cb,err)=>watch(p,false,cb,err)})};
const ready=(async()=>{idb=await open();await new Promise((ok,no)=>{const r=idb.transaction(ST).objectStore(ST).openCursor(IDBKeyRange.bound('d:','d:\uffff'));r.onsuccess=()=>{const c=r.result;if(!c)return ok();docs.set(c.key.slice(2),c.value);clock=Math.max(clock,newest(c.value));c.continue()};r.onerror=()=>no(r.error)});
 if(navigator.storage&&navigator.storage.persist)navigator.storage.persist().catch(()=>{})})();

/* ---------- sync through one file in a private GitHub repository ---------- */
const FILE='setlist-data.json',API=window.SETLIST_API||'https://api.github.com';
const enc=s=>{const b=new TextEncoder().encode(s);let o='';for(let i=0;i<b.length;i+=32768)o+=String.fromCharCode(...b.subarray(i,i+32768));return btoa(o)};
const dec=s=>new TextDecoder().decode(Uint8Array.from(atob(s.replace(/\s/g,'')),c=>c.charCodeAt(0)));
const pack=m=>JSON.stringify({v:1,docs:Object.fromEntries([...m].sort(([a],[b])=>a<b?-1:1))});
const okEntry=e=>e&&typeof e==='object'&&(typeof e.x==='number'||(typeof e.t==='number'&&e.d&&typeof e.d==='object'&&!Array.isArray(e.d)));
const okPath=p=>/^[^/]+\/[^/]+$/.test(p);
const sync={state:'off',at:0,cfg:null,timer:null,running:false,again:false,
 soon(){if(!this.cfg)return;clearTimeout(this.timer);this.timer=setTimeout(()=>this.run(),2500)},
 async api(path,o={}){const r=await fetch(API+'/repos/'+this.cfg.repo+path,{...o,cache:'no-store',headers:{Accept:'application/vnd.github+json',Authorization:'Bearer '+this.cfg.token}});return r},
 async pull(){const r=await this.api('/contents/'+FILE);if(r.status===404){const q=await this.api('');if(!q.ok)throw{code:q.status===401?'token':'repo'};const j=await q.json();if(!j.private)throw{code:'public'};return{sha:null,map:new Map()}}
  if(r.status===401)throw{code:'token'};if(!r.ok)throw{code:'http',status:r.status};
  const j=await r.json();let c=j.content;if(!c){const b=await this.api('/git/blobs/'+j.sha);if(!b.ok)throw{code:'http',status:b.status};c=(await b.json()).content}
  const o=JSON.parse(dec(c));if(o.v!==1||!o.docs)throw{code:'format'};return{sha:j.sha,map:new Map(Object.entries(o.docs).filter(([p,e])=>okPath(p)&&okEntry(e)))}},
 async run(){if(!this.cfg)return;if(this.running){this.again=true;return}this.running=true;this.set('busy');
  try{await ready;let n=0;for(;;){const{sha,map}=await this.pull();
    for(const e of map.values())clock=Math.max(clock,newest(e));
    chain=chain.then(()=>commit(map)).catch(e=>{throw e});const mine=chain;chain=chain.catch(()=>{});await mine;
    const same=map.size===docs.size&&[...docs].every(([p,e])=>map.has(p)&&canon(map.get(p))===canon(e));if(same)break;
    const r=await this.api('/contents/'+FILE,{method:'PUT',body:JSON.stringify({message:'Setlist sync',content:enc(pack(docs)),...(sha?{sha}:{})})});
    if(r.ok)break;if((r.status===409||r.status===422)&&++n<5){await new Promise(z=>setTimeout(z,300*n+Math.random()*400));continue}
    throw{code:r.status===401?'token':r.status===403||r.status===404?'write':'http',status:r.status}}
   this.at=Date.now();localStorage.setItem('setlist.syncAt',this.at);this.set('ok')}
  catch(e){console.warn('sync',e);this.set(e&&e.code&&e.code!=='http'?e.code:navigator.onLine===false||e instanceof TypeError?'offline':'error')}
  finally{this.running=false;if(this.again){this.again=false;this.soon()}}},
 set(s){this.state=s;paint()}};
/* ---------- the sync and backup box at the foot of the sidebar ---------- */
const MSG={off:'Saved on this device only.',busy:'Syncing…',offline:'Offline. Changes are saved here and sync later.',error:'Couldn’t sync just now. Will try again.',token:'GitHub didn’t accept the key. Make a new one and set up sync again.',repo:'Can’t find that repository with this key.',public:'That repository is public. Use a private one.',write:'The key can’t save. Give it Contents: Read and write.',format:'The synced file can’t be read.'};
let el;function paint(){if(!el)return;const t=sync.at?new Date(sync.at).toLocaleTimeString([],{hour:'numeric',minute:'2-digit'}):'';
 el.querySelector('#syMsg').textContent=sync.state==='ok'?'Synced at '+t+'.':MSG[sync.state]||'';el.querySelector('#sySet').textContent=sync.cfg?'Stop syncing':'Set up sync';el.querySelector('#syNow').hidden=!sync.cfg}
const say=m=>{el.querySelector('#syMsg').textContent=m};
function exportFile(){const a=document.createElement('a');a.href=URL.createObjectURL(new Blob([pack(docs)],{type:'application/json'}));a.download='setlist-backup-'+new Date().toLocaleDateString('en-CA')+'.json';a.click();setTimeout(()=>URL.revokeObjectURL(a.href),5000)}
async function importText(s){let o;try{o=JSON.parse(s)}catch(e){throw Error('That isn’t a Setlist file.')}if(!o||o.v!==1||!o.docs)throw Error('That isn’t a Setlist file.');const es=Object.entries(o.docs).filter(([p,e])=>okPath(p)&&okEntry(e));await ready;const r=chain.then(()=>commit(es));chain=r.catch(()=>{});const n=(await r).length;sync.soon();return n}
function mount(){el=document.createElement('div');el.id='sy';el.innerHTML=`<style>#sy{margin-bottom:10px}#sy p{margin:0 0 6px}#sy button,#sy label.b{border:1px solid #2e3037;background:none;color:#f1f1f3;border-radius:8px;min-height:36px;padding:4px 10px;margin:0 4px 6px 0;cursor:pointer;display:inline-flex;align-items:center;font-size:13px}#sy input.t{width:100%;min-height:42px;font-size:16px;margin:0 0 8px;padding:8px 10px;border-radius:8px;border:1px solid #2e3037;background:#1f2126;color:#f1f1f3}#sy [hidden]{display:none}</style>
<p id="syMsg" role="status"></p><button type="button" id="syNow">Sync now</button><button type="button" id="sySet"></button><button type="button" id="syOut">Back up</button><label class="b">Load backup<input type="file" id="syIn" accept=".json,application/json" hidden></label>
<form id="syF" hidden><label>Private repository<input class="t" id="syRepo" placeholder="name/setlist-data" autocapitalize="off" autocorrect="off" spellcheck="false"></label><label>GitHub key<input class="t" id="syTok" type="password" autocomplete="off"></label><button>Start syncing</button></form>`;
 document.querySelector('#desk').before(el);const $=s=>el.querySelector(s);
 $('#syNow').onclick=()=>sync.run();$('#syOut').onclick=exportFile;
 $('#sySet').onclick=()=>{if(sync.cfg){sync.cfg=null;localStorage.removeItem('setlist.sync');sync.set('off')}else $('#syF').hidden=!$('#syF').hidden};
 $('#syF').onsubmit=e=>{e.preventDefault();const repo=$('#syRepo').value.trim().replace(/^https:\/\/github\.com\//,'').replace(/\/$/,''),token=$('#syTok').value.trim();if(!/^[\w.-]+\/[\w.-]+$/.test(repo)||!token){say('Enter the repository as name/repository, and the key.');return}
  sync.cfg={repo,token};sync.run().then(()=>{if(sync.state==='ok'){localStorage.setItem('setlist.sync',JSON.stringify(sync.cfg));$('#syF').hidden=true;$('#syTok').value=''}else{const s=sync.state;sync.cfg=null;paint();say(MSG[s]||'')}})};
 $('#syIn').onchange=async e=>{const f=e.target.files[0];e.target.value='';if(!f)return;try{const n=await importText(await f.text());say('Loaded '+n+' items.')}catch(x){say(x.message||'Couldn’t load that file.')}};
 try{sync.cfg=JSON.parse(localStorage.getItem('setlist.sync'))}catch(e){}sync.at=+localStorage.getItem('setlist.syncAt')||0;sync.set(sync.cfg?'busy':'off');if(sync.cfg)sync.run();
 addEventListener('online',()=>sync.run());document.addEventListener('visibilitychange',()=>sync.run());setInterval(()=>{if(document.visibilityState==='visible')sync.run()},60000)}
document.addEventListener('DOMContentLoaded',mount);
window.claude={use:async n=>{if(n!=='db')return null;await ready;return db}};
window.SETLIST={birthdays:async()=>{await ready;const s=snapOf('meta/birthdays');return s.exists?s.data().list||[]:[]},importText,sync,merge:mergeDoc,canon};
if('serviceWorker'in navigator)navigator.serviceWorker.register('sw.js').catch(e=>console.warn(e));
})();
