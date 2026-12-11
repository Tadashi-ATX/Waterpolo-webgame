// Retro Water Polo: static file server + WebSocket relay (rooms). Run: npm install && npm start
const http=require('http'),fs=require('fs'),path=require('path'),{WebSocketServer}=require('ws');
const PORT=process.env.PORT||3000,rooms=new Map();
const srv=http.createServer((req,res)=>{
  if(req.url=='/'||req.url.startsWith('/?')||req.url=='/index.html'){res.writeHead(200,{'Content-Type':'text/html; charset=utf-8'});fs.createReadStream(path.join(__dirname,'index.html')).pipe(res)}
  else if(req.url=='/health'){res.writeHead(200);res.end('ok')}
  else{res.writeHead(404);res.end('not found')}});
const wss=new WebSocketServer({server:srv,maxPayload:8192});
const send=(ws,o)=>{if(ws.readyState===1)ws.send(JSON.stringify(o))};
wss.on('connection',ws=>{
  ws.room=null;ws.alive=true;ws.on('pong',()=>{ws.alive=true});
  ws.on('message',raw=>{
    let m;try{m=JSON.parse(raw)}catch(e){return}
    if(m.t=='join'&&!ws.room){
      if(typeof m.room!='string'||!/^[a-z0-9][a-z0-9_.-]{0,47}$/.test(m.room)||typeof m.id!='string'||!/^[a-z0-9]{4,16}$/.test(m.id))return ws.close();
      let r=rooms.get(m.room);if(!r){r=new Set();rooms.set(m.room,r)}
      if(r.size>=32)return ws.close();
      ws.room=m.room;ws.id=m.id;r.add(ws);
      send(ws,{t:'joined',peers:[...r].map(x=>x.id)});
      for(const x of r)if(x!==ws)send(x,{t:'joinedp',id:ws.id});
    }else if(m.t=='msg'&&ws.room){
      if(typeof m.topic!='string'||!/^[a-z][a-z0-9_.-]{0,47}$/.test(m.topic))return;
      const out=JSON.stringify({t:'msg',topic:m.topic,data:m.data,from:ws.id});
      if(out.length>6000)return;
      for(const x of rooms.get(ws.room))if(x.readyState===1)x.send(out);
    }});
  ws.on('close',()=>{const r=ws.room&&rooms.get(ws.room);if(!r)return;r.delete(ws);
    if(!r.size)rooms.delete(ws.room);else for(const x of r)send(x,{t:'left',id:ws.id})});
});
setInterval(()=>{for(const ws of wss.clients){if(!ws.alive)return ws.terminate();ws.alive=false;ws.ping()}},30000);
srv.listen(PORT,()=>console.log('Retro Water Polo on http://localhost:'+PORT));
