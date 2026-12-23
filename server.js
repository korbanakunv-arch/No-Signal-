const http=require('http'),fs=require('fs'),path=require('path'),{WebSocketServer}=require('ws');
const web=http.createServer((q,r)=>{
  if(q.url.split('?')[0]!=='/'){r.writeHead(404);return r.end()}
  r.writeHead(200,{'Content-Type':'text/html; charset=utf-8'});
  fs.createReadStream(path.join(__dirname,'index.html')).pipe(r);
});
const wss=new WebSocketServer({server:web,maxPayload:1<<20}),peers=new Map();
const send=(ws,m)=>{if(ws&&ws.readyState===1)ws.send(JSON.stringify(m))};
wss.on('connection',ws=>{
  ws.links=new Set();ws.alive=true;
  ws.on('pong',()=>ws.alive=true);
  ws.on('error',()=>{});
  ws.on('message',raw=>{
    let m;try{m=JSON.parse(raw)}catch(e){return}
    if(!m)return;
    if(m.o==='reg'){
      const id=String(m.id).slice(0,64);
      if(ws.id)return;
      if(peers.has(id))return send(ws,{o:'err',type:'unavailable-id'});
      ws.id=id;peers.set(id,ws);return send(ws,{o:'open',id});
    }
    if(!ws.id)return;
    const t=peers.get(m.to);
    if(m.o==='con'){
      if(!t||t===ws)return send(ws,{o:'err',type:'peer-unavailable'});
      ws.links.add(t.id);t.links.add(ws.id);
      send(t,{o:'in',from:ws.id});send(ws,{o:'ok',from:t.id});
    }else if(t&&ws.links.has(t.id)){
      if(m.o==='d')send(t,{o:'d',from:ws.id,d:m.d});
      if(m.o==='x'){ws.links.delete(t.id);t.links.delete(ws.id);send(t,{o:'x',from:ws.id})}
    }
  });
  ws.on('close',()=>{
    if(!ws.id||peers.get(ws.id)!==ws)return;
    peers.delete(ws.id);
    ws.links.forEach(id=>{const t=peers.get(id);if(t){t.links.delete(ws.id);send(t,{o:'x',from:ws.id})}});
  });
});
setInterval(()=>wss.clients.forEach(ws=>{if(!ws.alive)return ws.terminate();ws.alive=false;ws.ping()}),15000);
web.listen(process.env.PORT||8080,()=>console.log('Server jalan'));
