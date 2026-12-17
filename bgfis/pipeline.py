"""BGFIS collector: dated observations, no synthetic prices. Python 3.11+ stdlib."""
import argparse, csv, json, html, math, io, re, time, subprocess
from datetime import datetime, timedelta, timezone
from pathlib import Path
from concurrent.futures import ThreadPoolExecutor
from urllib.parse import quote
from zoneinfo import ZoneInfo
import xml.etree.ElementTree as ET

IST = ZoneInfo("Asia/Kolkata")
ROOT = Path(__file__).resolve().parent.parent
ARCHIVE = "https://archives.nseindia.com"
NOW = datetime.now(timezone.utc)
TODAY = NOW.astimezone(IST).date()
ROWS, AUDIT, NEWS = [], [], []
GROUPS = {
 "Americas": "^GSPC ^DJI ^IXIC ^RUT ^GSPTSE ^BVSP ^MXX",
 "Europe": "^FTSE ^GDAXI ^FCHI ^STOXX50E ^SSMI ^IBEX ^AEX",
 "Asia-Pacific": "^N225 ^HSI 000001.SS 399001.SZ ^KS11 ^TWII ^AXJO ^STI ^JKSE ^NZ50",
 "Middle East / Africa": "^TASI.SR ^TA125.TA ^JN0U.JO",
 "US sector ETF proxies": "XLK XLF XLE XLV XLI XLP XLY XLU XLB XLRE XLC",
 "US leading stocks": "AAPL MSFT NVDA AMZN GOOGL META JPM XOM JNJ WMT",
 "Europe leading stocks": "ASML.AS SAP.DE NESN.SW MC.PA SHEL.L",
 "Asia leading stocks": "7203.T 005930.KS 2330.TW 0700.HK 9988.HK",
 "Energy futures": "CL=F BZ=F NG=F",
 "Metals futures": "GC=F SI=F HG=F PL=F PA=F",
 "Agriculture futures": "ZW=F ZC=F ZS=F KC=F SB=F CT=F CC=F",
 "FX": "INR=X DX-Y.NYB EURUSD=X GBPUSD=X JPY=X AUDUSD=X CAD=X CHF=X CNY=X",
 "Risk / index futures": "^VIX ES=F NQ=F YM=F"
}
LABELS = {"^GSPC":"S&P 500","^DJI":"Dow Jones","^IXIC":"Nasdaq Composite","^RUT":"Russell 2000","^N225":"Nikkei 225","^HSI":"Hang Seng","^FTSE":"FTSE 100","^GDAXI":"DAX","^FCHI":"CAC 40","^KS11":"KOSPI","^TWII":"TAIEX","^AXJO":"ASX 200","^VIX":"CBOE VIX","GC=F":"Gold","SI=F":"Silver","CL=F":"WTI","BZ=F":"Brent","NG=F":"Natural gas","HG=F":"Copper","INR=X":"USD/INR","DX-Y.NYB":"Dollar Index"}
FRED = {"DGS2":"US 2Y yield","DGS10":"US 10Y yield","DGS30":"US 30Y yield","BAMLH0A0HYM2":"US high-yield credit spread","BAMLC0A0CM":"US investment-grade credit spread","DFF":"Effective Fed funds rate","CPIAUCSL":"US CPI index","UNRATE":"US unemployment rate","GDP":"US nominal GDP, USD billions","SP500":"S&P 500","DJIA":"Dow Jones","NASDAQCOM":"Nasdaq Composite","VIXCLS":"CBOE VIX","DEXINUS":"USD/INR","DEXUSEU":"EUR/USD","DEXUSUK":"GBP/USD","DEXJPUS":"USD/JPY","DCOILWTICO":"WTI spot, USD/bbl","DCOILBRENTEU":"Brent spot, USD/bbl","DHHNGSP":"Henry Hub spot, USD/MMBtu"}

def fetch(url, timeout=18, http1=False, agent=None):
    # curl has consistent TLS/redirect handling on GitHub's Linux runner.
    p = subprocess.run(["curl","--fail","--silent","--show-error","--location","--max-time",str(timeout)] + (["--http1.1"] if http1 else []) + (["--user-agent",agent] if agent else []) + [url],capture_output=True,timeout=timeout+3)
    if p.returncode: raise ValueError("HTTP/transport failure ("+str(p.returncode)+")")
    return p.stdout.decode("utf-8-sig")

def table(text, expected):
    reader=csv.DictReader(io.StringIO(text))
    if not reader.fieldnames or not set(expected).issubset({x.strip() for x in reader.fieldnames}):
        raise ValueError("Unexpected CSV schema")
    return [{k.strip(): (v.strip() if isinstance(v,str) else v) for k,v in row.items() if k is not None} for row in reader]

def num(x):
    try:
        v=float(str(x).replace(",",""))
        return v if math.isfinite(v) else None
    except (ValueError,TypeError): return None

def ret(a,b):
    return (a/b-1)*100 if a is not None and b not in (None,0) else None

def record(group,symbol,price,daily,obs,source,status,weekly=None,monthly=None,volume=None,**kw):
    if price is None or not obs: return
    ROWS.append(dict(group=group,symbol=symbol,price=price,daily=daily,weekly=weekly,monthly=monthly,volume=volume,
                     observation=str(obs),source=source,status=status,**kw))

def audit(module,status,detail):
    AUDIT.append(dict(module=module,status=status,detail=str(detail)))

def archive_file(pattern,expected,date_col,max_days=8):
    for off in range(max_days):
        day=TODAY-timedelta(days=off)
        if day.weekday()>=5 or (off==0 and NOW.astimezone(IST).hour<16): continue
        for host in (ARCHIVE,"https://nsearchives.nseindia.com"):
            url=host+pattern.format(day=day.strftime("%d%m%Y"))
            try:
                data=table(fetch(url,12),expected)
                if not data: raise ValueError("empty file")
                dates={datetime.strptime(r[date_col],"%d-%m-%Y").date() if re.fullmatch(r"\d{2}-\d{2}-\d{4}",r[date_col]) else datetime.strptime(r[date_col],"%d-%b-%Y").date() for r in data}
                if dates!={day}: raise ValueError("file date mismatch")
                return data,day,url
            except Exception as ex: last=ex
    raise ValueError("No dated archive found: "+str(locals().get("last","no recent weekday")))

def nse_indices():
    try:
        data,day,url=archive_file("/content/indices/ind_close_all_{day}.csv",["Index Name","Index Date","Closing Index Value","Change(%)"],"Index Date")
        for r in data:
            record("India indices",r["Index Name"],num(r["Closing Index Value"]),num(r["Change(%)"]),day,url,
                   "Official dated NSE close" if day==TODAY else "Official prior-session NSE close",volume=num(r.get("Volume")),points=num(r.get("Points Change")),turnover_cr=num(r.get("Turnover (Rs. Cr.)")))
        audit("NSE indices","official",f"{len(data)} dated index records; latest available file {day}")
    except Exception as e: audit("NSE indices","missing",e)

def nse_stocks():
    members={}
    for url in ("https://archives.nseindia.com/content/indices/ind_nifty500list.csv","https://www.niftyindices.com/IndexConstituent/ind_nifty500list.csv","https://nsearchives.nseindia.com/content/indices/ind_nifty500list.csv"):
        try:
            data=table(fetch(url,12),["Symbol","Industry","Series"])
            members={(r["Symbol"],r["Series"]):r["Industry"] for r in data if r["Symbol"]}
            if not 490<=len(members)<=510: raise ValueError("membership outside expected range")
            audit("Nifty 500 membership","official",f"{len(members)} symbols; {url}; current membership only")
            break
        except Exception: members={}
    if not members: audit("Nifty 500 membership","missing","NSE / Nifty Indices list inaccessible; broader EQ universe used, not labeled Nifty 500")
    try:
        data,day,url=archive_file("/products/content/sec_bhavdata_full_{day}.csv",["SYMBOL","SERIES","DATE1","PREV_CLOSE","CLOSE_PRICE","TTL_TRD_QNTY"],"DATE1")
        equities=[r for r in data if r["SERIES"]=="EQ" and num(r["CLOSE_PRICE"]) and num(r["PREV_CLOSE"])]
        advance=sum(num(r["CLOSE_PRICE"])>num(r["PREV_CLOSE"]) for r in equities)
        decline=sum(num(r["CLOSE_PRICE"])<num(r["PREV_CLOSE"]) for r in equities)
        audit("NSE EQ breadth","official",f"{day}: {advance} advances / {decline} declines / {len(equities)-advance-decline} flat; exchange EQ series")
        selected=[r for r in data if (r["SYMBOL"],r["SERIES"]) in members and num(r["CLOSE_PRICE"]) and num(r["PREV_CLOSE"])] if members else sorted(equities,key=lambda r:abs(ret(num(r["CLOSE_PRICE"]),num(r["PREV_CLOSE"]))),reverse=True)[:60]
        for r in selected:
            c,p=num(r["CLOSE_PRICE"]),num(r["PREV_CLOSE"])
            record("India stocks / "+members.get((r["SYMBOL"],r["SERIES"]),"EQ movers (not Nifty 500)"),r["SYMBOL"],c,ret(c,p),day,url,
                   "Official dated NSE close" if day==TODAY else "Official prior-session NSE close",volume=num(r["TTL_TRD_QNTY"]),series=r["SERIES"],turnover_lacs=num(r.get("TURNOVER_LACS")))
        audit("NSE stocks","official",f"{len(selected)} displayed of {len(equities)} EQ records; {day}; membership coverage {len(selected) if members else 0}/{len(members) or 500}")
    except Exception as e: audit("NSE stocks","missing",e)

def yahoo_one(item):
    group,symbol=item
    for host in ("query1.finance.yahoo.com","query2.finance.yahoo.com"):
        url=f"https://{host}/v8/finance/chart/{quote(symbol,safe='')}?range=3mo&interval=1d"
        try:
            obj=json.loads(fetch(url,12,agent="Mozilla/5.0"))["chart"]["result"][0]
            meta=obj["meta"]; dates=obj["timestamp"]; q=obj["indicators"]["quote"][0]
            bars=[(datetime.fromtimestamp(t,timezone.utc),float(c),v) for t,c,v in zip(dates,q["close"],q["volume"]) if c is not None and math.isfinite(c)]
            if len(bars)<2: raise ValueError("insufficient dated bars")
            t,c,v=bars[-1]; local=ZoneInfo(meta.get("exchangeTimezoneName","UTC"))
            obs=t.astimezone(local).date()
            if obs>TODAY+timedelta(days=1): raise ValueError("future observation")
            return dict(group=group,symbol=LABELS.get(symbol,symbol),price=c,daily=ret(c,bars[-2][1]),weekly=ret(c,bars[-6][1]) if len(bars)>=6 else None,monthly=ret(c,bars[-22][1]) if len(bars)>=22 else None,volume=v,observation=str(obs),source=url,status="Provider daily bar; may be partial/delayed; not official close",ticker=symbol,currency=meta.get("currency"),quote_timestamp=datetime.fromtimestamp(meta["regularMarketTime"],timezone.utc).isoformat() if meta.get("regularMarketTime") else None)
        except Exception: pass
    return None

def global_assets(smoke=False):
    items=[(g,s) for g,v in GROUPS.items() for s in v.split()]
    if smoke: items=items[:3]
    with ThreadPoolExecutor(max_workers=5) as pool:
        results=list(pool.map(yahoo_one,items))
    for row in results:
        if row: ROWS.append(row)
    for group in sorted({g for g,s in items}):
        expected=sum(g==group for g,s in items); actual=sum(r is not None and r["group"]==group for r in results)
        audit(group,"provider" if actual else "missing",f"{actual}/{expected} provider daily bars; not manually cross-verified")

def fred_one(item):
    series,label=item
    url="https://fred.stlouisfed.org/graph/fredgraph.csv?id="+series
    try:
        d=table(fetch(url,20,http1=True),[series]); dates=[(r.get("observation_date") or r.get("DATE"),num(r[series])) for r in d]; good=[(a,b) for a,b in dates if a and b is not None]
        if not good: raise ValueError("no observations")
        date,p=good[-1]
        if date>TODAY.isoformat(): raise ValueError("future observation")
        rates=series.startswith("DGS") or series.startswith("BAML") or series in ("DFF","UNRATE")
        change=ret(p,good[-2][1]) if len(good)>1 and not rates else None
        return dict(group="Official macro / FRED",symbol=label,price=p,daily=change,weekly=None,monthly=None,volume=None,observation=date,source=url,status="Latest released FRED observation; frequency varies",unit="%" if rates else "",change_bp=(p-good[-2][1])*100 if rates and len(good)>1 else None)
    except Exception as e: return (series,str(e))

def fred(smoke=False):
    items=list(FRED.items())[:4] if smoke else list(FRED.items())
    with ThreadPoolExecutor(max_workers=5) as pool:
        for r in pool.map(fred_one,items):
            if isinstance(r,dict): ROWS.append(r)
            else: audit("FRED "+r[0],"missing",r[1])
    audit("FRED","released data" if any(r["group"]=="Official macro / FRED" for r in ROWS) else "missing",f"{sum(r['group']=='Official macro / FRED' for r in ROWS)}/{len(items)} series")

def treasury():
    url="https://home.treasury.gov/resource-center/data-chart-center/interest-rates/pages/xml?data=daily_treasury_yield_curve&field_tdr_date_value="+str(TODAY.year)
    try:
        root=ET.fromstring(fetch(url,20))
        series=[]
        for props in root.findall(".//{http://schemas.microsoft.com/ado/2007/08/dataservices/metadata}properties"):
            row={x.tag.split("}")[-1]:x.text for x in props}
            date=(row.get("NEW_DATE") or "")[:10]
            if date and date<=TODAY.isoformat(): series.append((date,row))
        series.sort(key=lambda row:row[0])
        if not series: raise ValueError("No dated curve")
        date,row=series[-1]
        previous=series[-2][1] if len(series)>1 else {}
        for key,label in [("BC_1MONTH","1M"),("BC_3MONTH","3M"),("BC_6MONTH","6M"),("BC_1YEAR","1Y"),("BC_2YEAR","2Y"),("BC_3YEAR","3Y"),("BC_5YEAR","5Y"),("BC_7YEAR","7Y"),("BC_10YEAR","10Y"),("BC_20YEAR","20Y"),("BC_30YEAR","30Y")]:
            v=num(row.get(key)); prev=num(previous.get(key))
            record("US Treasury yield curve",label,v,None,date,url,"Official daily par yield",unit="%",change_bp=(v-prev)*100 if v is not None and prev is not None else None)
        audit("US Treasury","official",f"{date}: {sum(r['group']=='US Treasury yield curve' for r in ROWS)} maturity points")
    except Exception as e: audit("US Treasury","missing",e)

def fii_dii():
    url="https://www.nseindia.com/api/fiidiiTradeReact"
    try:
        d=json.loads(fetch(url,15))
        n=0
        for r in d:
            date=datetime.strptime(r["date"],"%d-%b-%Y").date()
            if date>TODAY: continue
            value=num(r["netValue"])
            if value is None: continue
            record("India institutional flow",r["category"],value,None,date,url,"Official provisional cash-market net flow",unit="INR crore",buy=num(r.get("buyValue")),sell=num(r.get("sellValue")))
            n+=1
        if not n: raise ValueError("No dated institutional flows")
        audit("FII/DII","official",f"{n} reported categories")
    except Exception as e: audit("FII/DII","missing",e)

def crypto():
    url="https://api.coingecko.com/api/v3/coins/markets?vs_currency=usd&per_page=100&page=1&price_change_percentage=7d%2C30d"
    try:
        d=json.loads(fetch(url,20)); assert isinstance(d,list)
        for r in d:
            stamp=r.get("last_updated")
            if not stamp or datetime.fromisoformat(stamp.replace("Z","+00:00"))>NOW+timedelta(minutes=10): continue
            record("Crypto (USD)",r["name"],num(r["current_price"]),num(r.get("price_change_percentage_24h")),stamp,url,"Provider rolling 24h / 7d / 30d",num(r.get("price_change_percentage_7d_in_currency")),num(r.get("price_change_percentage_30d_in_currency")),num(r.get("total_volume")))
        audit("Crypto","provider",f"{sum(r['group']=='Crypto (USD)' for r in ROWS)}/100 timestamped coins")
    except Exception as e: audit("Crypto","missing",e)
    url="https://api.coingecko.com/api/v3/global"
    try:
        d=json.loads(fetch(url,20))["data"]; stamp=datetime.fromtimestamp(d["updated_at"],timezone.utc).isoformat()
        record("Crypto overview","Global market cap USD",num(d["total_market_cap"]["usd"]),num(d["market_cap_change_percentage_24h_usd"]),stamp,url,"Provider rolling 24h")
        record("Crypto overview","BTC dominance %",num(d["market_cap_percentage"]["btc"]),None,stamp,url,"Provider snapshot")
    except Exception as e: audit("Crypto overview","missing",e)

def news():
    for label,url in [("Federal Reserve","https://www.federalreserve.gov/feeds/press_all.xml"),("EIA","https://www.eia.gov/rss/todayinenergy.xml"),("ECB","https://www.ecb.europa.eu/rss/press.html")]:
        try:
            root=ET.fromstring(fetch(url,15)); items=root.findall(".//item")
            for item in items[:5]:
                NEWS.append(dict(source=label,title=item.findtext("title") or "",date=item.findtext("pubDate") or "Source timestamp unavailable",link=item.findtext("link") or url))
            audit(label+" news","provider",f"{len(items[:5])} feed headlines")
        except Exception as e: audit(label+" news","missing",e)

def crosschecks():
    names={"Nifty 50":"^NSEI","Nifty Bank":"^NSEBANK","India VIX":"^INDIAVIX"}
    official=[r for r in ROWS if r["group"]=="India indices" and r["symbol"] in names]
    for r in official:
        other=yahoo_one(("India cross-check",names[r["symbol"]]))
        if other and r["observation"]==other["observation"]:
            delta=abs(ret(other["price"],r["price"]))
            r["crosscheck_pct"]=delta
            r["status"]+="; secondary match" if delta<=.1 else "; secondary discrepancy"
            audit(r["symbol"]+" cross-check","match" if delta<=.1 else "discrepancy",f"{delta:.3f}% difference")
        else: audit(r["symbol"]+" cross-check","not matched","Secondary same-date quote unavailable")

def history_returns(history):
    # Calculate 5/21 observed exchange sessions only when enough distinct dated snapshots exist.
    old={}
    for path in sorted(history.glob("*.json")):
        try:
            for r in json.loads(path.read_text())["rows"]:
                if r["group"].startswith("India ") and "Official" in r["status"]:
                    old.setdefault((r["group"],r["symbol"]),{})[r["observation"]]=r["price"]
        except (ValueError,KeyError,OSError): continue
    for r in ROWS:
        pairs=sorted((d,p) for d,p in old.get((r["group"],r["symbol"]),{}).items() if d<r["observation"])
        # Missing snapshots might skip sessions; label observation-based return, not exact trading-session return.
        if len(pairs)>=5: r["weekly"]=ret(r["price"],pairs[-5][1]); r["history_basis"]="5/21 stored observations; may skip sessions"
        if len(pairs)>=21: r["monthly"]=ret(r["price"],pairs[-21][1])

def render(out):
    esc=lambda s:html.escape(str(s),quote=True)
    def fmt(v): return "—" if v is None else f"{v:,.2f}"
    def pct(v): return "—" if v is None else f"{v:+.2f}%"
    def tile(r):
        v=r["daily"]; c="#38465c" if v is None else ("#136944" if v>0 else "#8b303e" if v<0 else "#415166")
        bp=r.get("change_bp"); change=pct(v) if bp is None else f"{bp:+.1f} bp"
        return f'<article style="background:{c}"><b>{esc(r["symbol"])}</b><strong>{esc(change)}</strong><span>{fmt(r["price"])} {esc(r.get("currency") or r.get("unit") or "")}</span><small>{esc(r["observation"])}<br>{esc(r["status"])}</small><small>5D/7D {pct(r["weekly"])} · 21D/30D {pct(r["monthly"])} · Vol {fmt(r["volume"])}</small><a href="{esc(r["source"])}">Source</a></article>'
    page=['<!doctype html><html><head><meta charset="utf-8"><meta name="viewport" content="width=device-width, initial-scale=1"><title>BGFIS | Market intelligence</title><style>body{font:15px system-ui;background:#101826;color:#e5edf7;margin:0;padding:24px}main{max-width:1500px;margin:auto}h1{font-size:2rem;margin:0}h2{margin-top:35px}p,small{color:#bbcadb}a{color:#bce5ff}nav{display:flex;gap:12px;flex-wrap:wrap;margin:18px 0}.grid{display:grid;grid-template-columns:repeat(auto-fit,minmax(155px,1fr));gap:8px}article{border-radius:9px;padding:12px;display:flex;flex-direction:column;gap:5px;overflow-wrap:anywhere}strong{font-size:1.5rem}small{font-size:11px}table{border-collapse:collapse;width:100%}td,th{text-align:left;padding:9px;border-bottom:1px solid #344154}input{padding:12px;background:#1b293d;color:white;border:1px solid #56677d;border-radius:8px;width:min(95%,450px)}.audit{overflow-x:auto}li{margin:10px 0}</style></head><body><main>']
    page.append(f'<h1>BGFIS · Global markets</h1><p>Collected {esc(NOW.astimezone(IST).isoformat())}. {len(ROWS)} observations. Each tile has its own date; provider bars may be partial. Official NSE records are not automatically second-source verified.</p>')
    page.append('<nav><a href="#audit">Coverage audit</a><a href="#news">News</a><a href="https://www.tradingview.com/heatmap/stock/?market=india">India heatmap</a><a href="https://www.tradingview.com/heatmap/stock/?market=america">US heatmap</a><a href="https://www.tradingview.com/markets/indices/">Global indices</a><a href="https://www.tradingview.com/economic-calendar/">Calendar</a></nav><input id="filter" placeholder="Filter markets or securities" aria-label="Filter markets or securities">')
    groups=sorted({r["group"] for r in ROWS})
    curve=[r for r in ROWS if r["group"]=="US Treasury yield curve"]
    y2=next((r["price"] for r in curve if r["symbol"]=="2Y"),None)
    y10=next((r["price"] for r in curve if r["symbol"]=="10Y"),None)
    if y2 is not None and y10 is not None:
        page.append(f'<h2>US yield curve: 10Y − 2Y = {(y10-y2)*100:+.1f} bp</h2><p>Official Treasury date {esc(curve[0]["observation"])}</p>')
        maximum=max(r["price"] for r in curve)
        for r in curve:
            page.append(f'<div style="display:flex;align-items:center;gap:8px;margin:5px 0"><span style="width:45px">{esc(r["symbol"])}</span><div style="height:16px;width:{r["price"]/maximum*70:.1f}%;background:#5588b4;border-radius:4px"></div><b>{r["price"]:.2f}%</b></div>')
    for g in groups:
        rows=sorted([r for r in ROWS if r["group"]==g],key=lambda r:r["daily"] if r["daily"] is not None else -1e10,reverse=True)
        page.append(f'<section><h2>{esc(g)} · {len(rows)}</h2><div class="grid">'+''.join(tile(r) for r in rows)+'</div></section>')
    page.append('<h2 id="news">Official-source news</h2><ul>'+''.join(f'<li>{esc(n["source"])} · {esc(n["date"])} · <a href="{esc(n["link"] if n["link"].startswith("https://") else "https://www.federalreserve.gov/")}">{esc(n["title"])}</a></li>' for n in NEWS)+'</ul>')
    page.append('<h2 id="audit">Coverage & provenance</h2><div class="audit"><table><tr><th>Module</th><th>Status</th><th>Details</th></tr>'+''.join('<tr>'+''.join(f'<td>{esc(a[k])}</td>' for k in ("module","status","detail"))+'</tr>' for a in AUDIT)+'</table></div>')
    page.append('<p>Global daily-bar returns use prior 1/5/21 bars, crypto rolling 24h/7d/30d. FRED latest observation may be lagged; rate changes are basis points, not returns. Indian historical return periods use distinct stored observations, not necessarily consecutive sessions. No trading signals.</p><script>document.getElementById("filter").addEventListener("input",e=>{let q=e.target.value.toLowerCase();document.querySelectorAll("section").forEach(s=>{let any=false;s.querySelectorAll("article").forEach(a=>{let hit=(s.querySelector("h2").textContent+" "+a.textContent).toLowerCase().includes(q);a.hidden=!hit;any|=hit});s.hidden=!any})})</script><style>[hidden]{display:none!important}</style></main></body></html>')
    (out/"index.html").write_text("".join(page),encoding="utf-8")

def main():
    p=argparse.ArgumentParser(); p.add_argument("--smoke",action="store_true"); p.add_argument("--out",type=Path,default=ROOT/"output"); p.add_argument("--history",type=Path,default=ROOT/"history"); args=p.parse_args()
    args.out.mkdir(parents=True,exist_ok=True); args.history.mkdir(parents=True,exist_ok=True)
    nse_indices(); nse_stocks(); global_assets(args.smoke); fred(args.smoke); treasury(); fii_dii(); crypto(); news()
    if not args.smoke: crosschecks()
    history_returns(args.history)
    for module in ("MCX contract prices","GIFT Nifty","Non-US sovereign curves","Full foreign constituents / sector indices","Oil inventory series","Economic / earnings calendar"):
        audit(module,"not implemented","Requires additional validated provider/adapter")
    payload=dict(collected_at=NOW.isoformat(),rows=ROWS,audit=AUDIT,news=NEWS)
    (args.out/"snapshot.json").write_text(json.dumps(payload,ensure_ascii=False,allow_nan=False),encoding="utf-8")
    # Store only compact derived market observations, not raw downloaded exchange files.
    if ROWS and not args.smoke:
        (args.history/(TODAY.isoformat()+".json")).write_text(json.dumps(payload,ensure_ascii=False,allow_nan=False),encoding="utf-8")
    render(args.out)
    print(json.dumps({"observations":len(ROWS),"audit":AUDIT},ensure_ascii=False))
    if not ROWS: raise SystemExit("No market observations retrieved")

if __name__=="__main__": main()
