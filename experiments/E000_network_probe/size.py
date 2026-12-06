# Throwaway: capture N seconds, write long-format Parquet, report compressed bytes/row.
import asyncio, json, sys, time, ssl, certifi, websockets, os
import pyarrow as pa, pyarrow.parquet as pq
DUR=int(sys.argv[1]); CTX=ssl.create_default_context(cafile=certifi.where())
S=["btcusdt","ethusdt","solusdt"]
D="wss://fstream.binance.com/public/stream?streams="+"/".join(f"{s}@depth@100ms" for s in S)
T="wss://fstream.binance.com/market/stream?streams="+"/".join(f"{s}@aggTrade" for s in S)
depth={k:[] for k in "recv_ns E T s U u pu side price qty".split()}
trd={k:[] for k in "recv_ns E T s a p q f l m".split()}
rawb={"d":0,"t":0}
async def go(url, kind):
    async with websockets.connect(url, ssl=CTX, max_size=2**22) as ws:
        t0=time.time()
        while time.time()-t0<DUR:
            raw=await ws.recv(); r=time.time_ns(); d=json.loads(raw)["data"]; rawb[kind]+=len(raw)
            if kind=="d":
                for side,key in ((0,"b"),(1,"a")):
                    for p,q in d[key]:
                        for k,v in zip(depth,(r,d["E"],d["T"],d["s"],d["U"],d["u"],d["pu"],side,p,q)): depth[k].append(v)
            else:
                for k,v in zip(trd,(r,d["E"],d["T"],d["s"],d["a"],d["p"],d["q"],d["f"],d["l"],d["m"])): trd[k].append(v)
async def main(): await asyncio.gather(go(D,"d"),go(T,"t"))
asyncio.run(main())
def tbl(c, strcols):
    cols={}
    for k,v in c.items():
        if k=="s": cols[k]=pa.array(v).dictionary_encode()
        elif k in strcols: cols[k]=pa.array([float(x) for x in v])
        elif k=="side": cols[k]=pa.array(v,pa.int8())
        elif k=="m": cols[k]=pa.array(v,pa.bool_())
        else: cols[k]=pa.array(v,pa.int64())
    return pa.table(cols)
for name,c,sc,rb in (("depth",depth,{"price","qty"},rawb["d"]),("trades",trd,{"p","q"},rawb["t"])):
    t=tbl(c,sc); n=t.num_rows
    for comp in ("snappy","zstd"):
        f=f"{name}_{comp}.parquet"; pq.write_table(t,f,compression=comp,row_group_size=1_000_000); sz=os.path.getsize(f)
        print(f"{name:6s} {comp:6s} rows={n:8d} rows/s={n/DUR:7.1f} bytes/row={sz/n:5.2f} parquet MB/day={sz/DUR*86400/1e6:8.0f}  rawJSON MB/day={rb/DUR*86400/1e6:8.0f}")
