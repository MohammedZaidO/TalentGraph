import time
from datetime import datetime
import requests

def validate(row):
    if not isinstance(row,(tuple,list)) or len(row)!=6:
        return "invalid_shape"
    event,actor,login,repo,kind,occurred=row
    if not all(isinstance(v,str) and v.strip() for v in (event,login,repo,kind)):
        return "missing_text"
    if type(actor) is not int or not -(2**63)<=actor<2**63:
        return "invalid_actor"
    try:
        dt=occurred if isinstance(occurred,datetime) else datetime.fromisoformat(occurred.replace("Z","+00:00"))
        if dt.tzinfo is None:
            return "missing_timezone"
    except (ValueError,TypeError,AttributeError):
        return "invalid_timestamp"
    return None

def retry_get(url, attempts=4, sleep=time.sleep, get=requests.get):
    if attempts<1:
        raise ValueError("attempts must be positive")
    for i in range(attempts):
        try:
            response=get(url,stream=True,timeout=(15,120))
            if response.status_code in (429,500,502,503,504):
                try:
                    response.raise_for_status()
                finally:
                    response.close()
            try:
                response.raise_for_status()
            except requests.HTTPError:
                response.close()
                raise
            return response
        except (requests.ConnectionError,requests.Timeout,requests.HTTPError) as exc:
            if isinstance(exc,requests.HTTPError) and (exc.response is None or exc.response.status_code not in (429,500,502,503,504)):
                raise
            if i==attempts-1:
                raise
            sleep(2**i)
