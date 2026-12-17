"""BGFIS collector: dated observations, no synthetic prices. Python 3.11+ stdlib."""
import argparse, csv, json, html, math, io, re, time, subprocess
from datetime import datetime, timedelta, timezone
from pathlib import Path
from concurrent.futures import ThreadPoolExecutor
from urllib.parse import quote
from zoneinfo import ZoneInfo
import xml.etree.ElementTree as ET
from html.parser import HTMLParser

IST = ZoneInfo("Asia/Kolkata")
ROOT = Path(__file__).resolve().parent.parent
ARCHIVE = "https://archives.nseindia.com"
NOW = datetime.now(timezone.utc)
TODAY = NOW.astimezone(IST).date()
ROWS, AUDIT, NEWS, EVENTS = [], [], [], []
GROUPS = {
 "Americas": "^GSPC ^DJI ^IXIC ^RUT ^GSPTSE ^BVSP ^MXX",
 "Europe": "^FTSE ^GDAXI ^FCHI ^STOXX50E ^SSMI ^IBEX ^AEX",
 "Asia-Pacific": "^N225 ^HSI 000001.SS 399001.SZ ^KS11 ^TWII ^AXJO ^STI ^JKSE ^NZ50",
 "Middle East / Africa": "^TASI.SR ^TA125.TA ^JN0U.JO",
 "US sector ETF proxies": "XLK XLF XLE XLV XLI XLP XLY XLU XLB XLRE XLC",
 "Europe sector ETF proxies": "EXV1.DE EXV3.DE EXV4.DE EXV5.DE EXV6.DE EXV7.DE EXV8.DE EXV9.DE EXH1.DE EXH2.DE EXH3.DE EXH4.DE EXH5.DE",
 "Japan sector ETF proxies": "1617.T 1618.T 1619.T 1620.T 1621.T 1622.T 1623.T 1624.T 1625.T 1626.T 1627.T 1628.T 1629.T 1630.T 1631.T 1632.T 1633.T",
 "Hong Kong thematic ETF proxies": "3033.HK",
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
    company_names={}
    for url in ("https://archives.nseindia.com/content/indices/ind_nifty500list.csv","https://www.niftyindices.com/IndexConstituent/ind_nifty500list.csv","https://nsearchives.nseindia.com/content/indices/ind_nifty500list.csv"):
        try:
            data=table(fetch(url,12),["Symbol","Industry","Series"])
            members={(r["Symbol"],r["Series"]):r["Industry"] for r in data if r["Symbol"]}
            company_names={(r["Symbol"],r["Series"]):r.get("Company Name") for r in data if r["Symbol"]}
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
                   "Official dated NSE close" if day==TODAY else "Official prior-session NSE close",volume=num(r["TTL_TRD_QNTY"]),series=r["SERIES"],company_name=company_names.get((r["SYMBOL"],r["SERIES"])),turnover_lacs=num(r.get("TURNOVER_LACS")))
        audit("NSE stocks","official",f"{len(selected)} displayed of {len(equities)} EQ records; {day}; membership coverage {len(selected) if members else 0}/{len(members) or 500}")
    except Exception as e: audit("NSE stocks","missing",e)

def yahoo_one(item, target_date=None):
    group,symbol=item
    for host in ("query1.finance.yahoo.com","query2.finance.yahoo.com"):
        url=f"https://{host}/v8/finance/chart/{quote(symbol,safe='')}?range=3mo&interval=1d"
        try:
            obj=json.loads(fetch(url,12,agent="Mozilla/5.0"))["chart"]["result"][0]
            meta=obj["meta"]; dates=obj["timestamp"]; q=obj["indicators"]["quote"][0]
            bars=[(datetime.fromtimestamp(t,timezone.utc),float(c),v) for t,c,v in zip(dates,q["close"],q["volume"]) if c is not None and math.isfinite(c)]
            if len(bars)<2: raise ValueError("insufficient dated bars")
            local=ZoneInfo(meta.get("exchangeTimezoneName","UTC"))
            if target_date:
                bars=[b for b in bars if b[0].astimezone(local).date().isoformat()<=target_date]
                if len(bars)<2: continue
            t,c,v=bars[-1]
            obs=t.astimezone(local).date()
            if obs>TODAY+timedelta(days=1): raise ValueError("future observation")
            return dict(group=group,symbol=LABELS.get(symbol,symbol),price=c,daily=ret(c,bars[-2][1]),weekly=ret(c,bars[-6][1]) if len(bars)>=6 else None,monthly=ret(c,bars[-22][1]) if len(bars)>=22 else None,volume=v,observation=str(obs),source=url,status="Provider daily bar; may be partial/delayed; not official close",ticker=symbol,currency=meta.get("currency"),provider_name=meta.get("longName"),quote_timestamp=datetime.fromtimestamp(meta["regularMarketTime"],timezone.utc).isoformat() if meta.get("regularMarketTime") and not target_date else None)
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
    errors=[]
    for url in ("https://www.nseindia.in/api/fiidiiTradeReact","https://www.nseindia.com/api/fiidiiTradeReact"):
        try:
            d=json.loads(fetch(url,15,http1=True,agent="Mozilla/5.0"))
            valid=[]
            for r in d:
                date=datetime.strptime(r["date"],"%d-%b-%Y").date()
                value,buy,sell=(num(r[k]) for k in ("netValue","buyValue","sellValue"))
                if date>TODAY or None in (value,buy,sell) or abs(buy-sell-value)>.03: continue
                valid.append((r["category"],value,buy,sell,date))
            if len(valid)<2: raise ValueError("Incomplete dated flow categories")
            for symbol,value,buy,sell,date in valid:
                record("India institutional flow",symbol,value,None,date,url,"Official provisional cash-market net flow; not FPI settlement flows",unit="INR crore",buy=buy,sell=sell)
            audit("FII/DII","official",f"{len(valid)} categories; {valid[0][-1]}; net=buy−sell validated")
            return
        except Exception as e: errors.append(str(e))
    audit("FII/DII","missing","; ".join(errors))

def mcx():
    names={"GOLD":("Gold","INR/10 g"),"SILVER":("Silver","INR/kg"),"CRUDEOIL":("Crude oil","INR/barrel"),"NATURALGAS":("Natural gas","INR/MMBtu"),"COPPER":("Copper","INR/kg"),"ZINC":("Zinc","INR/kg"),"ALUMINIUM":("Aluminium","INR/kg"),"LEAD":("Lead","INR/kg"),"NICKEL":("Nickel","INR/kg")}
    errors=[]
    # The public secondary archive republishes exchange bhavcopies. At 16:30 IST MCX is still trading,
    # so only use prior dated completed-session files, never relabel as live quotes.
    for off in range(1,6):
        date=TODAY-timedelta(days=off)
        if date.weekday()>=5: continue
        url=f"https://mtf.trading/api/v1/mcx?date={date}&instr=FUTCOM&format=csv&limit=100000"
        try:
            d=table(fetch(url,15,http1=True,agent="Mozilla/5.0"),["Date","Symbol","InstrumentName","ExpiryDate","Close","PreviousClose","Volume","OpenInterest"])
            if not d or {r["Date"] for r in d}!={date.isoformat()}: raise ValueError("Missing or mismatched archive date")
            found=0
            for symbol,(name,unit) in names.items():
                candidates=[]
                for r in d:
                    if r["Symbol"]!=symbol or r["InstrumentName"]!="FUTCOM": continue
                    expiry=datetime.strptime(r["ExpiryDate"],"%d%b%Y").date()
                    if expiry<date or not num(r["Close"]) or not num(r["PreviousClose"]) or not num(r["Volume"]): continue
                    candidates.append((expiry,r))
                if not candidates: continue
                expiry,r=min(candidates,key=lambda x:x[0])
                c,prev=num(r["Close"]),num(r["PreviousClose"])
                record("MCX futures",name,c,ret(c,prev),date,url,"Secondary MCX bhavcopy archive; prior completed session; nearest traded standard futures, not live",unit=unit,ticker=symbol,expiry=str(expiry),open=num(r.get("Open")),high=num(r.get("High")),low=num(r.get("Low")),previous_close=prev,volume=num(r["Volume"]),open_interest=num(r["OpenInterest"]))
                found+=1
            if not found: raise ValueError("No traded standard futures")
            audit("MCX contract prices","provider",f"{found}/{len(names)} standard contracts; {date}; secondary archive only, primary direct feed not verified")
            return
        except Exception as e: errors.append(str(e))
    audit("MCX contract prices","missing","No recent valid secondary bhavcopy; "+"; ".join(errors))

def gift_nifty():
    url="https://www.niftytrader.in/gift-nifty-live"
    try:
        page=fetch(url,20,http1=True,agent="Mozilla/5.0")
        m=re.search(r'<script[^>]*id="__NEXT_DATA__"[^>]*>(.*?)</script>',page,re.S)
        if not m: raise ValueError("No public futures table payload")
        rows=json.loads(m.group(1))["props"]["pageProps"]["initialTableData"]
        valid=[]
        for r in rows:
            if r.get("symbol_name")!="NIFTY" or not str(r.get("trading_symbol","")).endswith("FUT"): continue
            expiry=datetime.fromisoformat(r["expiry"]).date()
            stamp=datetime.fromisoformat(r["created_at"][:10]+"T"+r["time"]).replace(tzinfo=IST)
            price,prev=num(r["last_price"]),num(r["prev_close"])
            if expiry<stamp.date() or stamp.astimezone(timezone.utc)>NOW+timedelta(minutes=2) or stamp.date()<TODAY-timedelta(days=5) or not price or not prev: continue
            valid.append((expiry,stamp,r,price,prev))
        if not valid: raise ValueError("No recent valid timestamped NIFTY futures")
        expiry,stamp,r,price,prev=min(valid,key=lambda x:x[0])
        record("GIFT Nifty futures","GIFT Nifty (near month)",price,ret(price,prev),stamp.isoformat(),url,"Secondary provider contract table timestamp (IST); may be delayed/partial; not official NSE IX settlement",unit="index points (USD contract)",ticker=r["trading_symbol"],expiry=str(expiry),quote_timestamp=stamp.isoformat(),previous_close=prev,open=num(r.get("open")),high=num(r.get("high")),low=num(r.get("low")),volume=num(r.get("valume")),open_interest=num(r.get("oi")))
        audit("GIFT Nifty","provider",f"{stamp.isoformat()}; expiry {expiry}; secondary contract table; official quote not independently matched")
    except Exception as e: audit("GIFT Nifty","missing",e)

class RowsParser(HTMLParser):
    def __init__(self):super().__init__();self.rows=[];self.r=[];self.c="";self.incell=False
    def handle_starttag(self,t,a):
        if t=="tr":self.r=[]
        if t in ("td","th"):self.incell=True;self.c=""
    def handle_data(self,d):
        if self.incell:self.c+=d
    def handle_endtag(self,t):
        if t in ("td","th") and self.incell:self.r.append(self.c.strip());self.incell=False
        if t=="tr" and self.r:self.rows.append(self.r[:])

def oil_inventory():
    url="https://www.eia.gov/dnav/pet/hist/LeafHandler.ashx?n=PET&s=WCESTUS1&f=W"
    try:
        parser=RowsParser();parser.feed(fetch(url,20,http1=True,agent="Mozilla/5.0"))
        observations=[]
        for r in parser.rows:
            if not r or not re.fullmatch(r"\d{4}-[A-Za-z]{3}",r[0]): continue
            for day,value in zip(r[1::2],r[2::2]):
                if not re.fullmatch(r"\d{2}/\d{2}",day) or num(value) is None: continue
                date=datetime.strptime(r[0][:4]+"/"+day,"%Y/%m/%d").date()
                if date<=TODAY: observations.append((date,num(value)))
        observations.sort()
        if len(observations)<2: raise ValueError("No dated inventory figures")
        date,p=observations[-1];prev=observations[-2][1]
        record("Energy inventories","US commercial crude stocks",p/1000,ret(p,prev),date,url,"Official EIA weekly release; week ending; change vs prior week",unit="million barrels",inventory_change=(p-prev)/1000)
        audit("Oil inventory series","official",f"Week ending {date}; change {(p-prev)/1000:+.3f}m barrels")
    except Exception as e: audit("Oil inventory series","missing",e)

def economic_calendar():
    url="https://www.bls.gov/schedule/news_release/bls.ics"
    try:
        raw=fetch(url,20,http1=True,agent="Mozilla/5.0")
        if "BEGIN:VCALENDAR" not in raw: raise ValueError("Not an iCalendar feed")
        raw=re.sub(r"\r?\n[ \t]","",raw)
        for event in re.findall(r"BEGIN:VEVENT(.*?)END:VEVENT",raw,re.S):
            start=re.search(r"(?m)^DTSTART(?:;TZID=([^:]+))?:([^\r\n]+)",event)
            title=re.search(r"(?m)^SUMMARY:([^\r\n]+)",event)
            if not start or not title: continue
            zone,stamp=start.groups()
            if not re.fullmatch(r"\d{8}T\d{6}Z?",stamp): continue
            if stamp.endswith("Z"):dt=datetime.strptime(stamp,"%Y%m%dT%H%M%SZ").replace(tzinfo=timezone.utc)
            elif zone in ("US-Eastern","America/New_York","US/Eastern"):dt=datetime.strptime(stamp,"%Y%m%dT%H%M%S").replace(tzinfo=ZoneInfo("America/New_York"))
            else: continue
            if NOW<=dt<=NOW+timedelta(days=45):
                EVENTS.append(dict(source="US Bureau of Labor Statistics",title=title.group(1).replace("\\, ",", ").replace("\\, ",", "),date=dt.isoformat(),link=url))
        EVENTS.sort(key=lambda x:x["date"])
        audit("Economic calendar (US BLS)","official",f"{len(EVENTS)} upcoming timed releases in next 45 days; published calendar, subject to revisions")
    except Exception as e: audit("Economic calendar (US BLS)","missing",e)

def earnings_calendar():
    url="https://www.nseindia.in/api/event-calendar?index=equities"
    try:
        data=json.loads(fetch(url,20,http1=True,agent="Mozilla/5.0"))
        n=0
        for r in data:
            purpose=str(r.get("purpose",""))
            if "financial results" not in purpose.lower():continue
            date=datetime.strptime(r["date"],"%d-%b-%Y").date()
            if not TODAY<=date<=TODAY+timedelta(days=45):continue
            EVENTS.append(dict(source="NSE board meeting calendar",title=r["company"]+" · "+purpose,date=date.isoformat(),link=url,description="Board meeting date, release time not verified"))
            n+=1
        EVENTS.sort(key=lambda x:x["date"])
        audit("Indian earnings calendar","official",f"{n} upcoming financial-results board meeting dates; announcement time unavailable")
    except Exception as e:audit("Indian earnings calendar","missing",e)

def bea_calendar():
    url="https://www.bea.gov/news/schedule"
    try:
        p=RowsParser();p.feed(fetch(url,20,http1=True,agent="Mozilla/5.0"))
        year=None;n=0
        for r in p.rows:
            if not r:continue
            m=re.fullmatch(r"Year (\d{4})",r[0])
            if m:year=m.group(1);continue
            if not year or len(r)<3:continue
            m=re.match(r"([A-Za-z]+ \d+)",r[0])
            if not m:continue
            date=datetime.strptime(year+" "+m.group(1),"%Y %B %d").date()
            if TODAY<=date<=TODAY+timedelta(days=45):
                EVENTS.append(dict(source="US Bureau of Economic Analysis",title=r[2],date=date.isoformat(),link=url,description="Published BEA date; timezone not independently verified for displayed time"))
                n+=1
        EVENTS.sort(key=lambda x:x["date"])
        audit("Economic calendar (US BEA)","official",f"{n} upcoming releases; dates only")
    except Exception as e:audit("Economic calendar (US BEA)","missing",e)

def crypto():
    url="https://api.coingecko.com/api/v3/coins/markets?vs_currency=usd&per_page=100&page=1&price_change_percentage=7d%2C30d"
    try:
        d,authenticated=cg_request(url); assert isinstance(d,list)
        for r in d:
            stamp=r.get("last_updated")
            if not stamp or datetime.fromisoformat(stamp.replace("Z","+00:00"))>NOW+timedelta(minutes=10): continue
            record("Crypto (USD)",r["name"],num(r["current_price"]),num(r.get("price_change_percentage_24h")),stamp,url,("Authenticated CoinGecko API" if authenticated else "Public CoinGecko endpoint")+"; rolling 24h / 7d / 30d",num(r.get("price_change_percentage_7d_in_currency")),num(r.get("price_change_percentage_30d_in_currency")),num(r.get("total_volume")))
        audit("Crypto","provider",f"{sum(r['group']=='Crypto (USD)' for r in ROWS)}/100 timestamped coins; "+("authenticated" if authenticated else "public fallback"))
    except Exception as e: audit("Crypto","missing",e)
    url="https://api.coingecko.com/api/v3/global"
    try:
        payload,authenticated=cg_request(url); d=payload["data"]; stamp=datetime.fromtimestamp(d["updated_at"],timezone.utc).isoformat()
        record("Crypto overview","Global market cap USD",num(d["total_market_cap"]["usd"]),num(d["market_cap_change_percentage_24h_usd"]),stamp,url,"Provider rolling 24h")
        record("Crypto overview","BTC dominance %",num(d["market_cap_percentage"]["btc"]),None,stamp,url,"Provider snapshot"); audit("CoinGecko global","provider","Authenticated" if authenticated else "Public fallback")
    except Exception as e: audit("Crypto overview","missing",e)

def news():
    for label,url in [("Federal Reserve","https://www.federalreserve.gov/feeds/press_all.xml"),("EIA","https://www.eia.gov/rss/todayinenergy.xml"),("ECB","https://www.ecb.europa.eu/rss/press.html")]:
        try:
            root=ET.fromstring(fetch(url,15)); items=root.findall(".//item")
            for item in items[:5]:
                NEWS.append(dict(source=label,title=item.findtext("title") or "",date=item.findtext("pubDate") or "Source timestamp unavailable",link=item.findtext("link") or url))
            audit(label+" news","provider",f"{len(items[:5])} feed headlines")
        except Exception as e: audit(label+" news","missing",e)

def recover_dated(history):
    # Keep prior official observations available when a cloud IP is blocked.
    # Never change observation dates or claim the current fetch succeeded.
    candidates=[]
    for path in [ROOT/"bgfis"/"recovery_seed.json",*sorted(history.glob("*.json"),reverse=True)[:8]]:
        try:
            snap=json.loads(path.read_text())
            collected=datetime.fromisoformat(snap["collected_at"])
            if timedelta(0)<=NOW-collected<=timedelta(days=7):
                candidates.append(snap)
        except (ValueError,KeyError,OSError,TypeError): continue
    modules=[
      ("NSE indices",lambda r:r["group"]=="India indices"),
      ("NSE stocks",lambda r:r["group"].startswith("India stocks /")),
      ("FII/DII",lambda r:r["group"]=="India institutional flow")]
    for module,select in modules:
        if any(select(r) for r in ROWS): continue
        batches=[]
        for snap in candidates:
            records=[r for r in snap["rows"] if select(r) and "Official" in r["status"] and r.get("source") and r.get("observation","")[:10]>=(TODAY-timedelta(days=7)).isoformat()]
            if records: batches.append((max(r["observation"] for r in records),snap["collected_at"],records,snap))
        if not batches: continue
        obs,collected,records,snap=max(batches,key=lambda x:(x[0],x[1]))
        for original in records:
            r=dict(original);r["cached_collected_at"]=r.get("cached_collected_at",collected)
            r["status"]=r["status"].split("; cached")[0]+"; cached official data — retrieved "+r["cached_collected_at"]+"; current source request failed"
            if "crosscheck_pct" in r: r.pop("crosscheck_pct",None);r.pop("crosscheck_source",None)
            ROWS.append(r)
        audit(module+" recovery","cached",f"{len(records)} prior official rows; observation {obs}; original retrieval retained; no fresh quote implied")
        if module=="NSE stocks":
            for a in snap.get("audit",[]):
                if a["module"]=="NSE EQ breadth":
                    audit("NSE EQ breadth recovery","cached",a["detail"])
    for module,source in [("Economic calendar (US BLS)","US Bureau of Labor Statistics"),("Indian earnings calendar","NSE board meeting calendar")]:
        if any(e.get("source")==source for e in EVENTS): continue
        for snap in sorted(candidates,key=lambda x:x["collected_at"],reverse=True):
            events=[e for e in snap.get("events",[]) if e.get("source")==source and e.get("date","")[:10]>=TODAY.isoformat() and e.get("cached_collected_at",snap["collected_at"])[:10]>=(TODAY-timedelta(days=7)).isoformat()]
            if not events: continue
            for e in events:
                d=dict(e);d["cached_collected_at"]=d.get("cached_collected_at",snap["collected_at"])
                d["description"]=(d.get("description","").split("; cached")[0]+"; cached calendar — current refresh failed").strip("; ")
                EVENTS.append(d)
            audit(module+" recovery","cached",f"{len(events)} published dates retained; calendar may have changed")
            break

def crosschecks():
    names={"Nifty 50":"^NSEI","Nifty Bank":"^NSEBANK","India VIX":"^INDIAVIX"}
    official=[r for r in ROWS if r["group"]=="India indices" and r["symbol"] in names]
    for r in official:
        other=yahoo_one(("India cross-check",names[r["symbol"]]),r["observation"])
        if other and r["observation"]==other["observation"]:
            delta=abs(ret(other["price"],r["price"]))
            r["crosscheck_pct"]=delta
            r["crosscheck_source"]=other["source"]
            r["status"]+="; secondary match" if delta<=.1 else "; secondary discrepancy"
            audit(r["symbol"]+" cross-check","match" if delta<=.1 else "discrepancy",f"{delta:.3f}% difference")
        else: audit(r["symbol"]+" cross-check","not matched","Secondary same-date quote unavailable")

    benchmarks={"S&P 500","Dow Jones","Nasdaq Composite","CBOE VIX"}
    for official_row in [r for r in ROWS if r["group"]=="Official macro / FRED" and r["symbol"] in benchmarks]:
        candidates=[r for r in ROWS if r.get("ticker") and r["symbol"]==official_row["symbol"] and r["observation"]==official_row["observation"]]
        if not candidates:
            audit(official_row["symbol"]+" feed cross-check","not matched","No same-date secondary value");continue
        for r in candidates:
            delta=abs(ret(r["price"],official_row["price"]))
            r["crosscheck_pct"]=delta;r["crosscheck_source"]=official_row["source"]
            r["status"]+="; same-date FRED match" if delta<=.1 else "; same-date FRED discrepancy"
            audit(r["symbol"]+" feed cross-check","match" if delta<=.1 else "discrepancy",f"{r['observation']}: {delta:.3f}% difference; distribution feeds may share underlying index source")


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

# Readable labels are presentation-only; keep underlying identifiers and historical data intact.
DISPLAY = {
 "EXV1.DE":("Banks",None),
 "EXV3.DE":("Technology",None),
 "EXV4.DE":("Healthcare",None),
 "EXV5.DE":("Autos & parts",None),
 "EXV6.DE":("Basic resources",None),
 "EXV7.DE":("Chemicals",None),
 "EXV8.DE":("Construction & materials",None),
 "EXV9.DE":("Travel & leisure",None),
 "EXH1.DE":("Oil & gas",None),
 "EXH2.DE":("Financial services",None),
 "EXH3.DE":("Food & beverage",None),
 "EXH4.DE":("Industrial goods & services",None),
 "EXH5.DE":("Insurance",None),
 "1617.T":("Foods",None),
 "1618.T":("Energy resources",None),
 "1619.T":("Construction & materials",None),
 "1620.T":("Raw materials & chemicals",None),
 "1621.T":("Pharmaceuticals",None),
 "1622.T":("Autos & transport equipment",None),
 "1623.T":("Steel & nonferrous metals",None),
 "1624.T":("Machinery",None),
 "1625.T":("Electric & precision instruments",None),
 "1626.T":("IT & services",None),
 "1627.T":("Electric power & gas",None),
 "1628.T":("Transportation & logistics",None),
 "1629.T":("Wholesale trade",None),
 "1630.T":("Retail trade",None),
 "1631.T":("Banks",None),
 "1632.T":("Financials ex banks",None),
 "1633.T":("Real estate",None),
 "3033.HK":("Hang Seng technology",None),

 "CC=F":("Cocoa","USD/metric tonne"),"SB=F":("Sugar","US¢/lb"),"CT=F":("Cotton","US¢/lb"),
 "ZW=F":("Wheat","US¢/bushel"),"ZC=F":("Corn","US¢/bushel"),"ZS=F":("Soybeans","US¢/bushel"),"KC=F":("Coffee","US¢/lb"),
 "PL=F":("Platinum","USD/troy oz"),"PA=F":("Palladium","USD/troy oz"),
 "GC=F":("Gold","USD/troy oz"),"SI=F":("Silver","USD/troy oz"),"HG=F":("Copper","USD/lb"),
 "CL=F":("WTI crude oil","USD/barrel"),"BZ=F":("Brent crude oil","USD/barrel"),"NG=F":("Natural gas","USD/MMBtu"),
 "^GSPTSE":("Canada · TSX Composite",None),"^BVSP":("Brazil · Bovespa",None),"^MXX":("Mexico · IPC",None),
 "^STOXX50E":("Euro Stoxx 50",None),"^SSMI":("Switzerland · SMI",None),"^IBEX":("Spain · IBEX 35",None),"^AEX":("Netherlands · AEX",None),
 "000001.SS":("Shanghai Composite",None),"399001.SZ":("Shenzhen Component",None),"^STI":("Singapore · Straits Times",None),
 "^JKSE":("Indonesia · Jakarta Composite",None),"^NZ50":("New Zealand · NZX 50",None),
 "^TASI.SR":("Saudi Arabia · Tadawul",None),"^TA125.TA":("Israel · TA-125",None),"^JN0U.JO":("South Africa · provider benchmark",None),
 "XLK":("Technology",None),"XLF":("Financials",None),"XLE":("Energy",None),"XLV":("Healthcare",None),"XLI":("Industrials",None),
 "XLP":("Consumer staples",None),"XLY":("Consumer discretionary",None),"XLU":("Utilities",None),"XLB":("Materials",None),"XLRE":("Real estate",None),"XLC":("Communication services",None),
 "AAPL":("Apple",None),"MSFT":("Microsoft",None),"NVDA":("NVIDIA",None),"AMZN":("Amazon",None),"GOOGL":("Alphabet",None),
 "META":("Meta Platforms",None),"JPM":("JPMorgan Chase",None),"XOM":("Exxon Mobil",None),"JNJ":("Johnson & Johnson",None),"WMT":("Walmart",None),
 "ASML.AS":("ASML",None),"SAP.DE":("SAP",None),"NESN.SW":("Nestlé",None),"MC.PA":("LVMH",None),"SHEL.L":("Shell",None),
 "7203.T":("Toyota",None),"005930.KS":("Samsung Electronics",None),"2330.TW":("TSMC",None),"0700.HK":("Tencent",None),"9988.HK":("Alibaba",None),
 "EURUSD=X":("EUR/USD",None),"GBPUSD=X":("GBP/USD",None),"JPY=X":("USD/JPY",None),"AUDUSD=X":("AUD/USD",None),
 "CAD=X":("USD/CAD",None),"CHF=X":("USD/CHF",None),"CNY=X":("USD/CNY",None),
 "ES=F":("S&P 500 futures",None),"NQ=F":("Nasdaq 100 futures",None),"YM=F":("Dow futures",None),
}

def render(out):
    rows=[]
    for r in ROWS:
        d=dict(r)
        ticker=r.get("ticker") or r["symbol"]
        label,unit=DISPLAY.get(ticker,(r["symbol"],None))
        d["display_name"]=label
        if r.get("company_name"): d["description"]=r["company_name"]
        # The Yahoo USX code denotes US cents. Futures-specific descriptions retain contract units.
        d["display_unit"]=unit or r.get("currency") or r.get("unit") or ("INR" if r["group"].startswith("India stocks /") else "USD" if r["group"]=="Crypto (USD)" else "")
        if r["group"].endswith("futures") and r["group"] not in ("Risk / index futures","MCX futures","GIFT Nifty futures"):
            d["description"]="Continuous/front contract futures feed; expiry may roll. Not spot or MCX."
        if "ETF proxies" in r["group"]:
            d["description"]=(r.get("provider_name") or label)+"; ETF proxy, not the official sector index."
            if ticker not in DISPLAY: d["display_name"]=r.get("provider_name") or label
        if r["group"]=="Crypto overview": d["display_unit"]="%" if "dominance" in r["symbol"] else "USD"
        rows.append(d)
    payload=json.dumps(dict(collected_at=NOW.isoformat(),rows=rows,audit=AUDIT,news=NEWS,events=EVENTS),ensure_ascii=False,allow_nan=False)
    # Avoid script breakout even when feed strings contain HTML-like markup.
    payload=payload.replace("<","\\u003c").replace(">","\\u003e").replace("&","\\u0026")
    template=(ROOT/"bgfis"/"dashboard.html").read_text(encoding="utf-8")
    if template.count("__BGFIS_DATA__")!=1: raise ValueError("Invalid dashboard template")
    (out/"index.html").write_text(template.replace("__BGFIS_DATA__",payload),encoding="utf-8")


# Authenticated providers: secrets are available only to the collector, never the HTML or audit.
import os
from urllib.parse import urlencode
from urllib.request import Request, build_opener, HTTPRedirectHandler
from urllib.error import HTTPError

class NoSecretRedirect(HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None

def api_json(base, params=None, headers=None):
    # No redirect forwarding and no response bodies/URLs in exception messages.
    url=base+("?" + urlencode(params) if params else "")
    req=Request(url,headers={"Accept":"application/json","User-Agent":"BGFIS/1.0",**(headers or {})})
    try:
        with build_opener(NoSecretRedirect()).open(req,timeout=18) as response:
            return json.load(response)
    except HTTPError as e:
        raise ValueError("Provider HTTP "+str(e.code)) from None
    except Exception:
        raise ValueError("Provider transport or JSON failure") from None

EXTRA_FRED={
 "WALCL":("Fed total assets","USD million","weekly"),
 "WTREGEN":("US Treasury general account","USD million","weekly"),
 "RRPONTSYD":("Fed reverse repo","USD billion","daily"),
 "M2SL":("US M2 money supply","USD billion","monthly"),
 "PAYEMS":("US nonfarm payrolls","thousand persons","monthly"),
 "ICSA":("US initial jobless claims","claims","weekly"),
 "PCEPI":("US PCE price index","index","monthly"),
 "CPILFESL":("US core CPI index","index","monthly"),
 "INDPRO":("US industrial production","index","monthly"),
 "RSAFS":("US retail sales","USD million","monthly"),
 "T10Y2Y":("US 10Y–2Y spread","percentage points","daily"),
 "DFII10":("US 10Y real yield","%","daily"),
 "T10YIE":("US 10Y breakeven inflation","%","daily"),
 "ECBDFR":("ECB deposit facility rate","%","daily"),
 "IRLTLT01GBM156N":("UK 10Y sovereign yield","%","monthly"),
 "IRLTLT01JPM156N":("Japan 10Y sovereign yield","%","monthly"),
 "IRLTLT01DEM156N":("Germany 10Y sovereign yield","%","monthly"),
 "IRLTLT01CAM156N":("Canada 10Y sovereign yield","%","monthly"),
 "IRLTLT01AUM156N":("Australia 10Y sovereign yield","%","monthly"),
}
FRED_PERIOD={"CPIAUCSL":"monthly","UNRATE":"monthly","GDP":"quarterly"}
FRED_UNITS={"GDP":"USD billion","CPIAUCSL":"index","UNRATE":"%","DFF":"%","DEXINUS":"INR/USD","DEXUSEU":"USD/EUR","DEXUSUK":"USD/GBP","DEXJPUS":"JPY/USD","DCOILWTICO":"USD/barrel","DCOILBRENTEU":"USD/barrel","DHHNGSP":"USD/MMBtu"}

def fred_authenticated(smoke=False):
    key=os.environ.get("FRED_API_KEY","").strip()
    if not key:
        audit("FRED API","missing","FRED_API_KEY unavailable; using public CSV fallback")
        fred(smoke)
        return
    config={s:(label,FRED_UNITS.get(s,"%" if s.startswith(("DGS","BAML")) else ""),FRED_PERIOD.get(s,"daily")) for s,label in FRED.items()}
    config.update(EXTRA_FRED)
    if smoke: config=dict(list(config.items())[:4]+list(EXTRA_FRED.items())[:2])
    def one(item):
        series,(label,unit,freq)=item
        try:
            data=api_json("https://api.stlouisfed.org/fred/series/observations",{"series_id":series,"api_key":key,"file_type":"json","sort_order":"desc","limit":120})
            good=sorted([(r["date"],num(r["value"])) for r in data["observations"] if r["date"]<=TODAY.isoformat() and num(r["value"]) is not None])
            if not good: raise ValueError("No valid dated observations")
            date,p=good[-1]
            prev=good[-2][1] if len(good)>1 else None
            rate=unit in ("%","percentage points")
            return dict(group="Official macro / FRED",symbol=label,price=p,daily=ret(p,prev) if freq=="daily" and not rate else None,weekly=ret(p,good[-6][1]) if freq=="daily" and not rate and len(good)>=6 else None,monthly=ret(p,good[-22][1]) if freq=="daily" and not rate and len(good)>=22 else None,volume=None,observation=date,source="https://fred.stlouisfed.org/series/"+series,status="Authenticated FRED API; "+freq+" observation; latest released, not necessarily today's value",unit=unit,change_bp=(p-prev)*100 if rate and freq=="daily" and prev is not None else None,period_change=(p-prev) if prev is not None else None,description="Change versus preceding published "+freq+" observation (not a daily move for lower-frequency series).",history_basis="5/21 published observations where shown",series_id=series)
        except Exception:
            return series
    with ThreadPoolExecutor(max_workers=3) as pool:
        results=list(pool.map(one,config.items()))
    success=[r for r in results if isinstance(r,dict)]
    ROWS.extend(success)
    for r in results:
        if isinstance(r,str):
            audit("FRED API "+r,"missing","Authenticated observation unavailable")
            if r in FRED:
                datum=fred_one((r,FRED[r]))
                if isinstance(datum,dict):
                    datum["status"]+="; public CSV fallback"
                    if FRED_PERIOD.get(r,"daily")!="daily":
                        datum["daily"]=None;datum["change_bp"]=None
                    ROWS.append(datum)
    audit("FRED API","provider" if success else "missing",f"{len(success)}/{len(config)} authenticated series; public CSV fallback separately marked; source frequency preserved")
    # The release-date endpoint includes tentative future dates; no guesses at timestamps/consensus.
    try:
        n=0
        until=(TODAY+timedelta(days=45)).isoformat()
        data=api_json("https://api.stlouisfed.org/fred/releases/dates",{"api_key":key,"file_type":"json","realtime_start":TODAY.isoformat(),"realtime_end":until,"include_release_dates_with_no_data":"true","sort_order":"asc","limit":1000})
        for e in data["release_dates"]:
            date=e["date"]; title=e["release_name"]
            if TODAY.isoformat()<=date<=until and any(x in title.lower() for x in ("employment","consumer price","producer price","gross domestic","personal income","retail","industrial production","monetary","interest rate","housing","trade","business")):
                EVENTS.append(dict(source="FRED release calendar",title=title,date=date,link="https://fred.stlouisfed.org/release?rid="+str(int(e["release_id"])),description="Published date only; time and consensus not verified"))
                n+=1
        audit("FRED API calendar","provider" if n else "missing",f"{n} selected upcoming releases; date only")
    except Exception:
        audit("FRED API calendar","missing","Release-date request unavailable")

def eia_authenticated():
    key=os.environ.get("EIA_API_KEY","").strip()
    if not key:
        audit("EIA API","missing","EIA_API_KEY unavailable; public oil inventory retained")
        return
    # Official weekly legacy IDs translated by EIA's v2 seriesid route.
    specs={
      "PET.WCESTUS1.W":("US commercial crude inventories (API)","thousand barrels"),
      "PET.WCSSTUS1.W":("US strategic petroleum reserve","thousand barrels"),
      "PET.WGTSTUS1.W":("US gasoline stocks","thousand barrels"),
      "PET.WDISTUS1.W":("US distillate stocks","thousand barrels"),
      "PET.WCRFPUS2.W":("US crude production","thousand barrels/day"),
      "PET.WCRIMUS2.W":("US crude imports","thousand barrels/day"),
      "NG.NW2_EPG0_SWO_R48_BCF.W":("US lower-48 working gas storage","billion cubic feet")
    }
    found=0
    for series,(label,unit) in specs.items():
        try:
            base="https://api.eia.gov/v2/seriesid/"+series
            data=api_json(base,{"api_key":key,"length":10,"sort[0][column]":"period","sort[0][direction]":"desc"})["response"]["data"]
            good=sorted([(r["period"],num(r["value"])) for r in data if re.fullmatch(r"\d{4}-\d{2}-\d{2}",r.get("period","")) and r["period"]<=TODAY.isoformat() and num(r["value"]) is not None])
            if not good: raise ValueError("No dated weekly values")
            date,p=good[-1];prev=good[-2][1] if len(good)>1 else None
            record("Energy inventories",label,p,None,date,base,"Authenticated EIA weekly observation; week ending; not daily return",unit=unit,inventory_change=p-prev if prev is not None else None,description="Change versus previous published weekly observation in displayed units.")
            found+=1
        except Exception:
            audit("EIA API "+label,"missing","Authenticated weekly series unavailable")
    audit("EIA API","official" if found else "missing",f"{found}/{len(specs)} authenticated weekly series")

def cg_request(url):
    key=os.environ.get("COINGECKO_API_KEY","").strip()
    if key:
        try:
            base,_,query=url.partition("?")
            # Keep query string intact; API key goes exclusively in request header.
            return api_json(base+"?"+query if query else base,headers={"x-cg-demo-api-key":key}),True
        except Exception:
            audit("CoinGecko API","missing","Authenticated request unavailable; trying public endpoint")
    else:
        audit("CoinGecko API","missing","COINGECKO_API_KEY unavailable; public fallback")
    return json.loads(fetch(url,20)),False

def main():
    p=argparse.ArgumentParser(); p.add_argument("--smoke",action="store_true"); p.add_argument("--out",type=Path,default=ROOT/"output"); p.add_argument("--history",type=Path,default=ROOT/"history"); args=p.parse_args()
    args.out.mkdir(parents=True,exist_ok=True); args.history.mkdir(parents=True,exist_ok=True)
    nse_indices(); nse_stocks(); global_assets(args.smoke); fred_authenticated(args.smoke); treasury(); fii_dii(); mcx(); gift_nifty(); crypto(); news(); oil_inventory(); eia_authenticated(); economic_calendar(); earnings_calendar(); bea_calendar()
    EVENTS.sort(key=lambda e:e["date"])
    recover_dated(args.history)
    if not args.smoke: crosschecks()
    history_returns(args.history)
    for module in ("Full non-US sovereign yield curves (monthly 10Y benchmarks may be available)","Full foreign constituents / sector indices","Full global economic / company earnings calendar"):
        audit(module,"not implemented","Requires additional validated provider/adapter")
    payload=dict(collected_at=NOW.isoformat(),rows=ROWS,audit=AUDIT,news=NEWS,events=EVENTS)
    (args.out/"snapshot.json").write_text(json.dumps(payload,ensure_ascii=False,allow_nan=False),encoding="utf-8")
    # Store only compact derived market observations, not raw downloaded exchange files.
    if ROWS and not args.smoke:
        (args.history/(TODAY.isoformat()+".json")).write_text(json.dumps(payload,ensure_ascii=False,allow_nan=False),encoding="utf-8")
    render(args.out)
    print(json.dumps({"observations":len(ROWS),"audit":AUDIT},ensure_ascii=False))
    if not ROWS: raise SystemExit("No market observations retrieved")

if __name__=="__main__": main()
