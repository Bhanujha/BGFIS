"""Strict scanner calculations; no fabricated or inferred fundamentals."""
import math
RULES = [
 ("sales_growth_3y",">",10),("profit_growth_3y",">",15),
 ("avg_roce_5y",">",15),("avg_roe_5y",">",15),
 ("debt_equity","<",0.5),("interest_coverage",">",3),
 ("pledged_pct","=",0),("market_cap_cr",">",1000),
 ("cash_operations_last_year_cr",">",0),("roce",">",15),
 ("roe",">",12),("quarterly_sales_yoy",">",0),
 ("quarterly_profit_yoy",">",0),("sales_growth_5y",">",10),
 ("profit_growth_5y",">",10)]
def numeric(v):
    return isinstance(v,(int,float)) and not isinstance(v,bool) and math.isfinite(v)
def fundamentals(values):
    checks={}
    for key,op,limit in RULES:
        v=values.get(key)
        checks[key]=None if not numeric(v) else (v>limit if op==">" else v<limit if op=="<" else v==limit)
    return {"checks":checks,"passed":sum(v is True for v in checks.values()),
            "status":"fail" if False in checks.values() else "unknown" if None in checks.values() else "pass"}
def relative_volume(current, previous):
    if len(previous)!=30 or not numeric(current) or current<0 or any(not numeric(v) or v<0 for v in previous):
        return None
    avg=sum(previous)/30
    return current/avg*100 if avg>0 else None
