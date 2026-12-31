// One process per deployment. The host owns the simulation, the relay owns membership.
'use strict';
const http=require('node:http');
const {WebSocketServer,WebSocket}=require('ws');
function createRelay(origins=process.env.ALLOWED_ORIGINS||'https://hankpuyang.github.io'){
  const allowed=new Set(origins.split(',').map(s=>s.trim()));
  const hosts=new Map();
  const server=http.createServer((req,res)=>{
    if(req.url!=='/health'&&req.url!=='/'){res.writeHead(404);res.end();return}
    res.writeHead(200,{'Content-Type':'text/plain','Cache-Control':'no-store'});
    res.end('Iron Hollow relay v2');
  });
  const wss=new WebSocketServer({noServer:true,maxPayload:32768,perMessageDeflate:false});
  server.on('upgrade',(req,socket,head)=>{
    if(req.url!=='/rooms'||!allowed.has(req.headers.origin)||wss.clients.size>=160){
      socket.end('HTTP/1.1 403 Forbidden\r\nConnection: close\r\n\r\n');return;
    }
    wss.handleUpgrade(req,socket,head,c=>wss.emit('connection',c));
  });
  function send(c,msg){
    if(c.readyState!==WebSocket.OPEN)return;
    if(c.bufferedAmount>512*1024){c.terminate();return}
    c.send(JSON.stringify(msg));
  }
  function reject(c,reason){send(c,['error',reason]);c.close(1008,reason)}
  wss.on('connection',c=>{
    c.alive=true;
    c.on('pong',()=>c.alive=true);
    c.on('error',()=>c.terminate());
    const deadline=setTimeout(()=>c.terminate(),10000);
    let count=0,since=Date.now(),bytes=0;
    c.on('message',(data,binary)=>{
      if(c.readyState!==WebSocket.OPEN)return;
      if(Date.now()-since>=1000){count=bytes=0;since=Date.now()}
      if(binary||++count>400||(bytes+=data.length)>850000)return reject(c,'rate-limit');
      let msg;try{msg=JSON.parse(data)}catch{return reject(c,'invalid')}
      if(!Array.isArray(msg))return reject(c,'invalid');
      const [op,id,body]=msg;
      if(!c.host&&!c.members){
        if(typeof id!=='string'||!/^ih(?:1944-v2-|\-campaign-7-)[A-HJ-NP-Z2-9]{6}$/.test(id))return reject(c,'invalid');
        clearTimeout(deadline);
        if(op==='host'){
          if(hosts.has(id))return reject(c,'unavailable-id');
          c.key=id;c.members=new Map();c.serial=0;hosts.set(id,c);send(c,['open',2]);return;
        }
        if(op!=='join')return reject(c,'invalid');
        const host=hosts.get(id);
        if(!host||host.readyState!==WebSocket.OPEN)return reject(c,'peer-unavailable');
        if(host.members.size>=(id.startsWith('ih1944')?11:3))return reject(c,'full');
        c.host=host;c.id=++host.serial;host.members.set(c.id,c);
        send(c,['connected',c.id]);send(host,['guest',c.id]);return;
      }
      // A single authoritative frame can be shared by all admitted match clients.
      if(op==='frame'&&c.members&&c.key.startsWith('ih1944')&&body?.t==='frame'&&Array.isArray(id)&&id.length<=11){
        for(const key of new Set(id)){
          const guest=c.members.get(key);
          if(guest)send(guest,['data',key,body]);
        }
        return;
      }
      const other=c.host||c.members.get(id);
      if(!other)return;
      if(op==='close'){(c.host?c:other).close();return}
      if(op!=='data'||!body||typeof body.t!=='string')return reject(c,'invalid');
      send(other,['data',c.host?c.id:id,body]);
    });
    c.on('close',()=>{
      clearTimeout(deadline);
      if(c.members){
        hosts.delete(c.key);
        for(const guest of c.members.values())guest.close(1001,'Host left');
      }else if(c.host){c.host.members.delete(c.id);send(c.host,['left',c.id])}
    });
  });
  const heartbeat=setInterval(()=>{
    for(const c of wss.clients){
      if(!c.alive)c.terminate();
      else{c.alive=false;c.ping()}
    }
  },20000);
  heartbeat.unref();
  server.stop=()=>{clearInterval(heartbeat);for(const c of wss.clients)c.terminate();wss.close();server.close()};
  return server;
}
module.exports={createRelay};
if(require.main===module)createRelay().listen(Number(process.env.PORT||8080),'0.0.0.0',()=>console.log('Iron Hollow relay ready'));

