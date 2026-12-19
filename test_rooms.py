import asyncio
from aiohttp import web, ClientSession
from server import app
async def until(ws, predicate):
    while True:
        d=await ws.receive_json(timeout=5)
        if predicate(d): return d
async def main():
    runner=web.AppRunner(app); await runner.setup(); site=web.TCPSite(runner,'127.0.0.1',18765); await site.start()
    try:
        async with ClientSession() as s:
            url='http://127.0.0.1:18765/ws'; w=[await s.ws_connect(url) for _ in range(5)]
            await w[0].send_json({'a':'create','role':4}); j=await until(w[0],lambda d:d.get('joined')); code=j['code']; tokens=[j['token']]
            for i in range(1,4):
                await w[i].send_json({'a':'join','code':code,'role':i+3}); tokens.append((await until(w[i],lambda d:d.get('joined')))['token'])
            await w[4].send_json({'a':'join','code':code}); await until(w[4],lambda d:'error' in d); print('PASS four players and fifth rejected')
            await w[0].send_json({'a':'start'}); await w[0].send_json({'a':'wave'}); await w[1].send_json({'a':'move','x':1,'y':0})
            for ws in w[:4]: await until(ws,lambda d:d.get('wave')==1 and len(d.get('players',{}))==4 and d['players'][tokens[1]]['x']>490 and len(d['enemies'])>0)
            print('PASS start, wave, movement and enemy sync across four clients')
            await w[1].close(); await until(w[0],lambda d:not d.get('players',{}).get(tokens[1],{}).get('online',True)); ws=await s.ws_connect(url); await ws.send_json({'a':'join','code':code,'token':tokens[1]}); assert (await until(ws,lambda d:d.get('joined')))['token']==tokens[1]; print('PASS reconnect')
            await w[0].close(); await until(ws,lambda d:d.get('host') in tokens[1:]); print('PASS host transfer')
            for x in w[2:]+[ws]: await x.close()
    finally: await runner.cleanup()
asyncio.run(main())
