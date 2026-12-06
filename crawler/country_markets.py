import os
import re

DEFAULT_COUNTRY_MARKETS = (
    'vn,th,id,us,jp,kr,sg,my,ph,tw,hk,in,au,nz,gb,de,fr,it,es,nl,se,no,fi,dk,pl,ca,mx,br,ar,cl,co,pe,za,'
    'tr,at,be,ch,pt,ie,gr,cz,hu,ro,bg,ua,eg,sa,ae,il,ng,ke,ma,pk,lk,kh,kz,rs,hr,sk,lt,lv,ee,is,lu,'
    'mt,cy,do,ec,cr,pa,uy,gt,hn,sv,bo,py'
)


def configured_country_markets():
    values = os.getenv('COUNTRY_MARKETS', DEFAULT_COUNTRY_MARKETS).split(',')
    markets = [value.strip().lower() for value in values]
    if any(not re.fullmatch('[a-z]{2}', market) for market in markets):
        raise ValueError('Invalid country ISO in COUNTRY_MARKETS')
    return tuple(dict.fromkeys(markets))
