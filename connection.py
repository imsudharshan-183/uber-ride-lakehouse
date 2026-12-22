"""Send one synthetic booking through the same Kafka-backed endpoint as the UI."""
import json
from urllib.request import Request, ProxyHandler, build_opener


def send_demo():
    request = Request("http://127.0.0.1:8765/book",data=b'{"city":3,"vehicle":2,"payment":4}',
                      headers={"Content-Type":"application/json"})
    with build_opener(ProxyHandler({})).open(request,timeout=25) as response:
        return json.load(response)


if __name__=="__main__":
    print(json.dumps(send_demo(),indent=2))
