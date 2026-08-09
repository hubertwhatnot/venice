import concurrent.futures
import json
import urllib.request
import urllib.parse


CONTROLLER = "http://venice-controller:5555"
CLUSTER = "venice-cluster0"


def get(url):
    return json.load(urllib.request.urlopen(url, timeout=30))


leader = get(f"{CONTROLLER}/leader_controller?cluster_name={CLUSTER}")["url"]
names = get(f"{leader}/list_stores?cluster_name={CLUSTER}")["stores"]


def load(name):
    query = urllib.parse.urlencode({"cluster_name": CLUSTER, "store_name": name})
    store = get(f"{leader}/store?{query}")["store"]
    return {
        "name": name,
        "partitionCount": store["partitionCount"],
        "currentVersion": store["currentVersion"],
        "compressionStrategy": store["compressionStrategy"],
    }


with concurrent.futures.ThreadPoolExecutor(max_workers=12) as executor:
    print(json.dumps(list(executor.map(load, names))))
