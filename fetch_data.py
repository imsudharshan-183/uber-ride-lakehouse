"""Download the synthetic ride dataset from a pinned public GitHub revision."""
import hashlib
import json
from pathlib import Path
from urllib.request import Request, urlopen

REVISION = "55510e80c8a9bcdf82714651685008f756a31d97"
# A stable repository ID keeps the download working across GitHub account renames.
SOURCE_REPOSITORY_ID = 1168634821
BASE = f"https://api.github.com/repositories/{SOURCE_REPOSITORY_ID}/contents/Data/"
ROOT = Path(__file__).resolve().parent
CHECKSUMS = {
    "bulk_rides": "c8fdc9b67456d1268f9dfa6703cbad6196c7eff46bcd8eb5543eef477324a15b",
    "map_cancellation_reasons": "c0231dfbd7ae956fb3fc85425d532e354032b35e07369de09e7354f9e0e96bcc",
    "map_cities": "d9892998f19d0355f4c2c0e24e8c10f2902effbba52d727572c1883962ea6b51",
    "map_payment_methods": "8ec2a1fcc7a241216c6b88b1b0019f27b0a6aeb85f1f8ea1d426dda9806dcf22",
    "map_ride_statuses": "347b6950175dc95351132766a6009f6d84d60346289426df90238bd1c5cb3c7c",
    "map_vehicle_makes": "9bd2338f822a995914105e46d9bc64775a4ef9d7d354fcba316023b7f2d37e5b",
    "map_vehicle_types": "55b59bd48b90f35a140df1d8344d508e67da83e28587467baf97d843e9e311fe",
}


def fetch():
    manifest = json.loads((ROOT / "files_array.json").read_text(encoding="utf8"))
    if {item["file"] for item in manifest} != CHECKSUMS.keys():
        raise ValueError("Source manifest and checksum list disagree")
    folder = ROOT / "Data"
    folder.mkdir(exist_ok=True)
    for name, expected in CHECKSUMS.items():
        path = folder / (name + ".json")
        if path.exists():
            print("Keeping existing", path.name)
            continue
        request = Request(f"{BASE}{path.name}?ref={REVISION}",
                          headers={"Accept": "application/vnd.github.raw+json"})
        with urlopen(request, timeout=90) as response:
            payload = response.read()
        if hashlib.sha256(payload.replace(b"\r\n", b"\n")).hexdigest() != expected:
            raise ValueError(f"Checksum mismatch for {path.name}")
        temp = path.with_suffix(".part")
        temp.write_bytes(payload)
        temp.replace(path)
        print("Verified", path.name)


if __name__ == "__main__":
    fetch()
