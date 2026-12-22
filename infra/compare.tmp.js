const path=require('path'),fs=require('fs'),os=require('os');
const kinds=['hosted','selfhost','native'];
if(process.argv[2]==='diff'){
  const [b,a]=process.argv.slice(3);
  const load=(d,k)=>Object.fromEntries(fs.readdirSync(path.join(d,k)).filter(f=>f.endsWith('.json')&&!/manifest|tree|assets/.test(f)).map(f=>[f,JSON.parse(fs.readFileSync(path.join(d,k,f)))]));
  const walk=(x,y,p,out)=>{ if(JSON.stringify(x)===JSON.stringify(y))return; if(x&&y&&typeof x==='object'&&typeof y==='object'&&!Array.isArray(x)){for(const k of new Set([...Object.keys(x),...Object.keys(y)]))walk(x[k],y[k],p+'/'+k,out);} else out.push(p+': '+(x===undefined?'ADDED':y===undefined?'REMOVED':'CHANGED '+JSON.stringify(x).slice(0,160)+' => '+JSON.stringify(y).slice(0,400)));};
  for(const k of kinds){const x=load(b,k),y=load(a,k),out=[];walk(x,y,'',out);console.log('== '+k+' ('+Object.keys(x).length+' templates): '+out.length+' differences');out.forEach(l=>console.log('  '+l));}
  const live=load(a,'live'); const f=Object.entries(live).find(([n])=>n.includes('firewall'))[1];
  const acl=Object.values(f.Resources).find(r=>r.Type==='AWS::WAFv2::WebACL'); console.log('RULES '+JSON.stringify(acl.Properties.Rules));
  process.exit(0);
}
const [infra,out,steps]=process.argv.slice(2);
const st=fs.mkdtempSync(path.join(os.tmpdir(),'s-'));
for(const d of ['gateway','worker','mcp','dash']){fs.mkdirSync(path.join(st,d));fs.writeFileSync(path.join(st,d,d==='mcp'?'handler.js':d==='dash'?'index.html':'bootstrap'),'x')}
Object.assign(process.env,{GATEWAY_ZIP:st+'/gateway',WORKER_ZIP:st+'/worker',MCP_PROXY_DIR:st+'/mcp',CODERHELM_COMMIT:'c'.repeat(40)});
const cdk=require(infra+'/node_modules/aws-cdk-lib');
const {buildApp}=require(infra+'/dist/lib/app');const {resolveConfig,loadConfigFile}=require(infra+'/dist/lib/config');const {buildNative}=require(infra+'/dist/lib/native/build');
const A='111122223333';
const hosted=loadConfigFile(infra+'/config/hosted.prod.json',{CDK_DEFAULT_ACCOUNT:A}).raw;
const v={hosted,selfhost:loadConfigFile(infra+'/config/selfhost.example.json',{CDK_DEFAULT_ACCOUNT:A}).raw};
if(steps)v.live={...hosted,edge:{firewall:'block',apiFront:'live',originLock:'enforce'}};
for(const [k,raw] of Object.entries(v)){const app=new cdk.App({outdir:path.join(out,k),analyticsReporting:false,context:{[`hosted-zone:account=${A}:domainName=coderhelm.com:region=us-east-1`]:{Id:'/hostedzone/Z',Name:'coderhelm.com.'}}});buildApp(app,resolveConfig(raw));app.synth();}
const n=buildNative('v9.8.7',fs.mkdtempSync(path.join(os.tmpdir(),'n-')),{dashboardDir:st+'/dash',commit:'c'.repeat(40),releasedAt:'2026-11-01T12:00:00Z'});
fs.mkdirSync(path.join(out,'native'),{recursive:true});for(const [k,t] of Object.entries({parent:n.parent,access:n.access,...n.children}))if(t)fs.writeFileSync(path.join(out,'native',k+'.json'),JSON.stringify(t));
