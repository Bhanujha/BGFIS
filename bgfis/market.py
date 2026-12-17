import pandas as pd
import yfinance as yf
import requests, plotly.express as px
from pathlib import Path
from datetime import datetime, timezone
OUT=Path('output'); OUT.mkdir(exist_ok=True)
GROUPS={'India indices':'^NSEI ^BSESN ^NSEBANK ^INDIAVIX','Americas':'^GSPC ^DJI ^IXIC ^RUT ^GSPTSE ^BVSP ^MXX','Europe':'^FTSE ^GDAXI ^FCHI ^STOXX50E ^SSMI','Asia Pacific':'^N225 ^HSI 000001.SS 399001.SZ ^KS11 ^TWII ^AXJO ^STI ^JKSE','Middle East Africa':'^TASI.SR ^TA125.TA ^JN0U.JO','US sectors':'XLK XLF XLE XLV XLI XLP XLY XLU XLB XLRE XLC','US stocks':'AAPL MSFT NVDA AMZN GOOGL META JPM XOM JNJ WMT','Commodities':'GC=F SI=F HG=F PL=F PA=F CL=F BZ=F NG=F ZW=F ZC=F ZS=F KC=F SB=F CT=F CC=F','FX':'INR=X DX-Y.NYB EURUSD=X GBPUSD=X JPY=X AUDUSD=X CAD=X CHF=X CNY=X','Risk and futures':'^VIX ES=F NQ=F YM=F ^TNX ^TYX ^IRX'}
def main():
    now=pd.Timestamp.now(tz='UTC'); rows=[]; audit=[]
    groups=GROUPS.copy()
    try:
        r=requests.get('https://www.niftyindices.com/IndexConstituent/ind_nifty500list.csv',timeout=30); r.raise_for_status(); from io import StringIO
        c=pd.read_csv(StringIO(r.text)); assert {'Symbol','Industry'}.issubset(c.columns)
        for sector,g in c.groupby('Industry'): groups['India / '+sector]=' '.join(g.Symbol.astype(str)+'.NS')
        audit.append({'source':'Nifty 500 membership','status':f'{len(c)} rows','detail':'Current membership, not historical'})
    except Exception as e: audit.append({'source':'Nifty 500 membership','status':'failed','detail':str(e)})
    for group,syms in groups.items():
        symbols=syms.split()
        for start in range(0,len(symbols),50):
            batch=symbols[start:start+50]
            try: data=yf.download(batch,period='3mo',interval='1d',auto_adjust=False,progress=False,threads=4,group_by='ticker')
            except Exception as e: audit.append({'source':group,'status':'failed','detail':str(e)}); continue
            for s in batch:
                try:
                    d=data[s].dropna(subset=['Close']); p=d.Close; assert len(p)>=2
                    rows.append(dict(group=group,symbol=s,price=float(p.iloc[-1]),daily=float((p.iloc[-1]/p.iloc[-2]-1)*100),weekly=float((p.iloc[-1]/p.iloc[-6]-1)*100) if len(p)>=6 else None,monthly=float((p.iloc[-1]/p.iloc[-22]-1)*100) if len(p)>=22 else None,volume=float(d.Volume.iloc[-1]),bar_date=str(p.index[-1].date()),retrieved_utc=str(now),source='Yahoo Finance via yfinance',status='Daily bar; may be incomplete or delayed; not independently verified'))
                except Exception as e: audit.append({'source':s,'status':'missing','detail':str(e)})
    try:
        r=requests.get('https://api.coingecko.com/api/v3/coins/markets',params={'vs_currency':'usd','per_page':100,'page':1,'price_change_percentage':'7d,30d'},timeout=30); r.raise_for_status()
        for c in r.json(): rows.append(dict(group='Crypto',symbol=c['id'],price=c['current_price'],daily=c['price_change_percentage_24h'],weekly=c.get('price_change_percentage_7d_in_currency'),monthly=c.get('price_change_percentage_30d_in_currency'),volume=c['total_volume'],bar_date=c['last_updated'],retrieved_utc=str(now),source='CoinGecko',status='Rolling 24h; provider timestamp; single source'))
        r=requests.get('https://api.coingecko.com/api/v3/global',timeout=30); r.raise_for_status(); g=r.json()['data']; pd.DataFrame([{'market_cap_usd':g['total_market_cap']['usd'],'btc_dominance':g['market_cap_percentage']['btc'],'updated_at':g['updated_at']}]).to_csv(OUT/'crypto_global.csv',index=False)
    except Exception as e: audit.append({'source':'CoinGecko','status':'failed','detail':str(e)})
    for series in ['DGS2','DGS10','DGS30','BAMLH0A0HYM2','BAMLC0A0CM','CPIAUCSL','UNRATE','GDP','DFF']:
        try:
            d=pd.read_csv('https://fred.stlouisfed.org/graph/fredgraph.csv?id='+series).dropna(); d.to_csv(OUT/(series+'.csv'),index=False)
        except Exception as e: audit.append({'source':series,'status':'failed','detail':str(e)})
    df=pd.DataFrame(rows); df.to_csv(OUT/'quotes.csv',index=False)
    pd.DataFrame(audit,columns=['source','status','detail']).to_csv(OUT/'audit.csv',index=False)
    html=['<meta charset=utf-8><h1>BGFIS — '+str(now)+'</h1><p>Single-source observations, not independently verified. Daily bars may be partial. Weekly/monthly = 5/21 sessions for exchange assets.</p>']
    if not df.empty:
        for group,d in df.groupby('group'):
            d=d.dropna(subset=['daily']);
            if d.empty: continue
            fig=px.treemap(d,path=['symbol'],color='daily',color_continuous_scale='RdYlGn',color_continuous_midpoint=0,hover_data=['price','bar_date','source','status'],title=group); fig.update_traces(texttemplate='%{label}<br>%{color:.2f}%'); html.append(fig.to_html(full_html=False,include_plotlyjs='cdn'))
    html.append('<h2>Retrieval audit</h2>'+pd.DataFrame(audit).to_html(index=False)); (OUT/'dashboard.html').write_text(''.join(html),encoding='utf-8')
if __name__=='__main__': main()
