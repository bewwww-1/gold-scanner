/* Public gold prices. pick() uses the first source this network can reach:
   the busiest first, PAXG last because it can sit still for many seconds. */
const GoldFeed=(()=>{
 const row=a=>({t:+a[0],o:+a[1],h:+a[2],l:+a[3],c:+a[4]});
 async function get(u,ms=8000){const a=new AbortController(),o=setTimeout(()=>a.abort(),ms);try{const r=await fetch(u,{signal:a.signal});if(!r.ok)throw Error('HTTP '+r.status);return await r.json()}finally{clearTimeout(o)}}
 // page(tf,limit,before) -> bars oldest first; before = only bars opening earlier than this time
 async function hist(page,max,cap,tf,n){let out=await page(tf,Math.min(n,max));n=Math.min(n,cap);
  while(out.length&&out.length<n){const m=await page(tf,Math.min(n-out.length,max),out[0].t);if(!m.length)break;out=m.concat(out)}return out}
 function keep(url,hello,read,ping){let wait=1000;(function go(){let w,p;try{w=new WebSocket(url)}catch{return}
  w.onopen=()=>{if(hello)w.send(hello);if(ping)p=setInterval(()=>w.readyState===1&&w.send(ping),2e4)};
  w.onmessage=e=>{let j;try{j=JSON.parse(e.data)}catch{return}if(read(j))wait=1000};
  w.onclose=()=>{clearInterval(p);setTimeout(go,wait);wait=Math.min(wait*2,6e4)}})()}
 const binance=(name,api,ws,sym)=>({name,
  hist:(tf,n)=>hist(async(t,l,b)=>(await get(`${api}/klines?symbol=${sym}&interval=${t}&limit=${l}${b?'&endTime='+(b-1):''}`)).map(row),1000,5000,tf,n),
  conn:(tfs,on)=>keep(`${ws}/stream?streams=${tfs.map(t=>sym.toLowerCase()+'@kline_'+t).join('/')}`,'',j=>{const k=j.data?.k;if(!k)return false;on(k.i,row([k.t,k.o,k.h,k.l,k.c]));return true})});
 const up=t=>t.replace('h','H');
 const okx={name:'XAU · OKX',
  hist:(tf,n)=>hist(async(t,l,b)=>{const j=await get(`https://www.okx.com/api/v5/market/candles?instId=XAU-USDT-SWAP&bar=${up(t)}&limit=${l}${b?'&after='+b:''}`);if(j.code!=='0')throw Error(j.msg);return j.data.map(row).reverse()},300,1000,tf,n),
  conn:(tfs,on)=>keep('wss://ws.okx.com:8443/ws/v5/business',JSON.stringify({op:'subscribe',args:tfs.map(t=>({channel:'candle'+up(t),instId:'XAU-USDT-SWAP'}))}),j=>{if(!j.data)return false;const t=j.arg.channel.slice(6).toLowerCase();j.data.forEach(a=>on(t,row(a)));return true},'ping')};
 const list=[binance('XAU · Binance','https://fapi.binance.com/fapi/v1','wss://fstream.binance.com/market','XAUUSDT'),okx,binance('PAXG · Binance','https://data-api.binance.vision/api/v3','wss://data-stream.binance.vision','PAXGUSDT')];
 async function pick(){for(const s of list)try{if((await s.hist('1m',5)).length)return s}catch{}throw new TypeError('no source')}
 return{list,pick}
})();
