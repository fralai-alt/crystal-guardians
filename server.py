from aiohttp import web
import os, asyncio, json, random, math, secrets, time
from pathlib import Path
rooms={}; types=[(100,180,25,.55),(150,165,45,1.25),(120,155,14,.8),(200,175,32,.9),(180,145,12,1),(160,125,38,.7),(170,160,42,1),(180,280,65,1.4),(160,180,18,.25)]
slots=[(x,y) for x in (300,390,570,660) for y in (150,390)]+[(x,y) for x in (300,660) for y in (230,310)]
def dist(a,b): return math.hypot(a['x']-b['x'],a['y']-b['y'])
def player(role): return dict(x=480,y=330,hp=100,cd=0,role=role,coins=250,xp=0,level=1,power=1,speed=1,haste=1,skill=0,dead=0,dx=0,dy=0,choices=[],online=True,seen=time.monotonic())
def hit(r,a,e,d):
 e['hp']-=d;r['shots'].append(dict(x=a['x'],y=a['y'],ex=e['x'],ey=e['y'],life=.2));r['fx'].append(dict(x=e['x'],y=e['y'],n=round(d),life=.65,col='#fff1a0'))
def tick(r,dt):
 if not r['started'] or r['end']: return
 ps=[p for p in r['players'].values() if p['online']]; es=r['enemies'];r['shots']=[s for s in r['shots'] if s['life']>dt];r['fx']=[s for s in r['fx'] if s['life']>dt]
 for s in r['shots']+r['fx']:s['life']-=dt
 for p in ps:
  p['skill']=max(0,p['skill']-dt);p['cd']-=dt
  if p['dead']:
   p['dead']=max(0,p['dead']-dt)
   if not p['dead']:p.update(x=480,y=330,hp=100)
   continue
  if time.monotonic()-p['seen']>1:p['dx']=p['dy']=0
  for k,v,lim in [('x','dx',960),('y','dy',540)]:p[k]=max(15,min(lim-15,p[k]+p[v]*210*p['speed']*dt))
  targets=sorted([e for e in es if e['hp']>0 and dist(p,e)<[75,155,200,125,320,320,320][p['role']]],key=lambda e:dist(p,e))
  if targets and p['cd']<=0:hit(r,p,targets[0],[30,23,19,25,150,150,150][p['role']]*p['power']);p['cd']=.55*p['haste']
 for t in r['towers']:
  t['cd']-=dt
  if t['cd']>0:continue
  _,reach,d,delay=types[t['type']];d*=1+.45*(t['lv']-1)
  if t['type']==4:
   for p in ps:
    if not p['dead'] and dist(t,p)<reach:p['hp']=min(100,p['hp']+d)
  else:
   targets=sorted([e for e in es if e['hp']>0 and dist(t,e)<reach],key=lambda e:dist(t,e))
   if not targets:continue
   for e in (targets[:3] if t['type']==3 else [e for e in targets if dist(e,targets[0])<65] if t['type'] in (1,6) else targets[:1]):
    hit(r,t,e,d)
    if t['type']==2:e['slow']=2
  t['cd']=delay/(1+.08*(t['lv']-1))
 if r['remaining']:
  r['spawn']-=dt
  if r['spawn']<=0:
   r['spawn']=.65;r['remaining']-=1;x,y=random.choice([(480,0),(960,270),(480,540),(0,270)]);boss=r['wave']%5==0 and not r['remaining'];kind=3 if boss else random.randrange(min(3,1+r['wave']//3));hp=(45+r['wave']*12)*(5 if boss else 1.7 if kind==2 else 1)*(1+.4*(len(ps)-1));es.append(dict(x=x,y=y,hp=hp,max=hp,boss=boss,kind=kind,slow=0))
 for e in es:
  if e['hp']<=0:
   for p in ps:p['coins']+=80 if e['boss'] else 15;p['xp']+=5 if e['boss'] else 1
   continue
  e['slow']=max(0,e['slow']-dt);target=min([p for p in ps if not p['dead'] and dist(p,e)<48],key=lambda p:dist(p,e),default=None);a=target or dict(x=480,y=270);d=dist(a,e)
  if d>25:
   v=[48,78,32,40][e['kind']]*(.5 if e['slow'] else 1);e['x']+=(a['x']-e['x'])/d*v*dt;e['y']+=(a['y']-e['y'])/d*v*dt
  elif target:
   target['hp']=max(0,target['hp']-12*dt)
   if not target['hp']:target['dead']=10
  else:r['base']=max(0,r['base']-(35 if e['boss'] else 10)*dt)
 r['enemies']=[e for e in es if e['hp']>0]
 for p in ps:
  if not p['choices'] and p['xp']>=p['level']*5:p['xp']-=p['level']*5;p['level']+=1;p['choices']=random.sample(range(5),3)
 if not r['base']:r['end']='基地失守'
 elif r['wave']==20 and not r['remaining'] and not r['enemies']:r['end']='守護成功'
async def loop(app):
 while True:
  await asyncio.sleep(.05)
  for code,r in list(rooms.items()):
   if not r['sockets'] and time.monotonic()-r['seen']>600:rooms.pop(code);continue
   if not r['sockets']:continue
   tick(r,.05)
   for uid,ws in list(r['sockets'].items()):
    try:await ws.send_json({**{k:r[k] for k in ('started','base','wave','remaining','enemies','towers','shots','fx','end','host')},'players':{k:{a:b for a,b in p.items() if a!='seen'} for k,p in r['players'].items()},'id':uid,'code':code})
    except Exception:pass
async def socket(req):
 ws=web.WebSocketResponse(heartbeat=15,max_msg_size=4096);await ws.prepare(req);r=None;uid=None
 try:
  async for msg in ws:
   if msg.type!=web.WSMsgType.TEXT:continue
   try:
    m=json.loads(msg.data);a=m['a']
    if r is None:
     role=int(m.get('role',0));assert 0<=role<7
     if a=='create':
      code=str(random.randrange(100000,1000000))
      while code in rooms:code=str(random.randrange(100000,1000000))
      rooms[code]=dict(players={},sockets={},host=None,started=False,base=1000,wave=0,remaining=0,spawn=0,enemies=[],towers=[],shots=[],fx=[],end='',seen=time.monotonic())
     else:code=str(m.get('code',''))
     q=rooms.get(code);assert q is not None,'房間不存在';token=m.get('token');resume=token in q['players'] and token not in q['sockets'];assert resume or (not q['started'] and len(q['players'])<4),'房間已滿或已開始';r=q;uid=token if resume else secrets.token_hex(16)
     if not resume:r['players'][uid]=player(role)
     r['players'][uid]['online']=True;r['sockets'][uid]=ws
     if not r['host'] or r['host'] not in r['sockets']:r['host']=uid
     await ws.send_json(dict(joined=True,token=uid,code=code));continue
    p=r['players'][uid];p['seen']=time.monotonic()
    if a=='start' and uid==r['host'] and not r['started']:r['started']=True
    if not r['started'] or r['end']:continue
    if a=='move':
     x,y=float(m['x']),float(m['y']);assert math.isfinite(x) and math.isfinite(y);d=max(1,math.hypot(x,y));p['dx']=x/d;p['dy']=y/d
    elif a=='wave' and uid==r['host'] and not r['remaining'] and not r['enemies'] and r['wave']<20:r['wave']+=1;r['remaining']=6+r['wave']*2;r['spawn']=0
    elif a=='skill' and not p['dead'] and not p['skill']:
     role=p['role']
     if role>=4:
      p['skill']=12*p['haste'];p['hp']=100;r['base']=min(1000,r['base']+200)
      for e in r['enemies']:
       if e['hp']>0:hit(r,p,e,600*p['power']);e['slow']=5
      r['shots'].append(dict(x=p['x'],y=p['y'],ultimate=role,life=1.5));continue
     p['skill']=8*p['haste'];reach=[110,210,260,160][role]
     for e in r['enemies']:
      if dist(p,e)<reach:hit(r,p,e,[100,90,75,55][role]*p['power'])
     if role==0:p['hp']=min(100,p['hp']+25)
     if role==3:r['base']=min(1000,r['base']+80)
    elif a=='build' and not p['dead']:
     x,y=min(slots,key=lambda s:math.hypot(p['x']-s[0],p['y']-s[1]));assert math.hypot(p['x']-x,p['y']-y)<=100,'請靠近建塔點';t=next((t for t in r['towers'] if (t['x'],t['y'])==(x,y)),None)
     if t:
      assert t['owner']==uid and t['lv']<5,'只能升級自己的塔';cost=math.ceil(types[t['type']][0]*.65*t['lv']);assert p['coins']>=cost,'金幣不足';p['coins']-=cost;t['lv']+=1
     else:
      i=int(m['type']);assert 0<=i<9 and (i<5 or i==p['role']+5 or p['role']>=4);cost=types[i][0];assert p['coins']>=cost,'金幣不足';p['coins']-=cost;r['towers'].append(dict(x=x,y=y,type=i,lv=1,cd=0,owner=uid))
    elif a=='upgrade':
     i=int(m['i']);assert i in p['choices'];p['choices']=[]
     if i==0:p['power']*=1.25
     if i==1:p['speed']*=1.15
     if i==2:p['haste']*=.85
     if i==3:r['base']=min(1000,r['base']+150)
     if i==4:p['coins']+=100
   except Exception as e:await ws.send_json({'error':str(e) or '操作無效'})
 finally:
  if r and uid:r['sockets'].pop(uid,None);r['players'][uid].update(online=False,dx=0,dy=0);r['seen']=time.monotonic();r['host']=next(iter(r['sockets']),uid) if r['host']==uid else r['host']
 return ws
async def index(req):return web.FileResponse(Path(__file__).with_name('index.html'))
async def startup(app):app['task']=asyncio.create_task(loop(app))
async def cleanup(app):app['task'].cancel()
app=web.Application();app.router.add_get('/',index);app.router.add_get('/ws',socket);app.on_startup.append(startup);app.on_cleanup.append(cleanup)
if __name__=='__main__':web.run_app(app,host='0.0.0.0',port=int(os.environ.get("PORT", "8080")))
