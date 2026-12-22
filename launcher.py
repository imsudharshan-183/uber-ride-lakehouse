"""Start just one app from Explorer, or request a graceful shutdown."""
import json
import sys
import time
import webbrowser
from pathlib import Path
from urllib.request import build_opener, ProxyHandler

ROOT = Path(__file__).resolve().parent
URL = "http://127.0.0.1:8765/"
LOCAL = build_opener(ProxyHandler({}))


def running():
    try:
        with LOCAL.open(URL + "api/dashboard",timeout=3) as response:
            result = json.load(response)
        return "silver_obt" in result["tables"] and "engine" in result
    except (OSError, ValueError, KeyError):
        return False


if __name__ == "__main__":
    if "--stop" in sys.argv:
        if running():
            (ROOT/"runtime"/"stop.request").touch()
            from services import ready
            for _ in range(85):
                time.sleep(1)
                if not any(ready(port) for port in (8765, 19092, 19093, 4200)):
                    break
            else:
                sys.exit("Still running. Check server.log and try again.")
        print("Dashboard stopped.")
    elif running():
        webbrowser.open(URL)
    else:
        from api import serve
        serve(open_browser=True)
