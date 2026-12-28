"""Lấy số liệu kinh tế thế giới, so với bản cũ, ghi vào data.json.
Chỉ dùng thư viện có sẵn của Python. GitHub Actions tự chạy file này mỗi ngày.

Nguyên tắc:
- Nguồn nào lỗi thì giữ nguyên số cũ của nguồn đó và ghi trạng thái lỗi.
- Mỗi con số luôn đi kèm kỳ số liệu.
- Kỳ mới và số bị điều chỉnh đều được ghi vào danh sách thay đổi.
"""
import csv, datetime as dt, io, json, os, re, sys, time
import urllib.error, urllib.request
from concurrent.futures import ThreadPoolExecutor

FILE = os.environ.get("DATA_FILE", "data.json")
FRED_KEY = os.environ.get("FRED_API_KEY", "").strip()
NOW = dt.datetime.now(dt.timezone.utc)
START_YEAR = 2010
LIMITS = {"stop": float("inf")}  # hạn chót của nguồn đang lấy
SOURCE_SECONDS = 75               # mỗi nguồn được tối đa chừng này giây
MAX_CHANGES = 300
ALERT_DAYS = 3  # nguồn lỗi quá số ngày này thì GitHub gửi email báo

ISO3 = set((
               "ABW AFG AGO AIA ALA ALB AND ARE ARG ARM ASM ATA ATF ATG AUS AUT AZE BDI BEL BEN BES BFA "
               "BGD BGR BHR BHS BIH BLM BLR BLZ BMU BOL BRA BRB BRN BTN BVT BWA CAF CAN CCK CHE CHL CHN "
               "CIV CMR COD COG COK COL COM CPV CRI CUB CUW CXR CYM CYP CZE DEU DJI DMA DNK DOM DZA ECU "
               "EGY ERI ESH ESP EST ETH FIN FJI FLK FRA FRO FSM GAB GBR GEO GGY GHA GIB GIN GLP GMB GNB "
               "GNQ GRC GRD GRL GTM GUF GUM GUY HKG HMD HND HRV HTI HUN IDN IMN IND IOT IRL IRN IRQ ISL "
               "ISR ITA JAM JEY JOR JPN KAZ KEN KGZ KHM KIR KNA KOR KWT LAO LBN LBR LBY LCA LIE LKA LSO "
               "LTU LUX LVA MAC MAF MAR MCO MDA MDG MDV MEX MHL MKD MLI MLT MMR MNE MNG MNP MOZ MRT MSR "
               "MTQ MUS MWI MYS MYT NAM NCL NER NFK NGA NIC NIU NLD NOR NPL NRU NZL OMN PAK PAN PCN PER "
               "PHL PLW PNG POL PRI PRK PRT PRY PSE PYF QAT REU ROU RUS RWA SAU SDN SEN SGP SGS SHN SJM "
               "SLB SLE SLV SMR SOM SPM SRB SSD STP SUR SVK SVN SWE SWZ SXM SYC SYR TCA TCD TGO THA TJK "
               "TKL TKM TLS TON TTO TUN TUR TUV TWN TZA UGA UKR UMI URY USA UZB VAT VCT VEN VGB VIR VNM "
               "VUT WLF WSM XKK XKX YEM ZAF ZMB ZWE ").split()) | {"EMU"}

# Các nước lấy số liệu tháng từ BIS (mã 2 ký tự của BIS -> mã 3 ký tự). XM = khu vực euro.
BIS = dict(p.split(":") for p in (
    "US:USA XM:EMU CN:CHN JP:JPN KR:KOR IN:IND ID:IDN TH:THA MY:MYS SG:SGP PH:PHL VN:VNM "
    "GB:GBR AU:AUS RU:RUS CA:CAN BR:BRA MX:MEX ZA:ZAF TR:TUR CH:CHE SE:SWE NO:NOR DK:DNK "
    "PL:POL CZ:CZE HU:HUN NZ:NZL SA:SAU IL:ISR CL:CHL CO:COL PE:PER HK:HKG "
    "DE:DEU FR:FRA IT:ITA ES:ESP NL:NLD").split())

INDICATORS = [
    dict(id="gdp", name="Tăng trưởng GDP thực", unit="%", freq="A", src="World Bank",
         wb="NY.GDP.MKTP.KD.ZG", note="Tăng trưởng cả năm. Các năm dự báo lấy từ IMF."),
    dict(id="cpi", name="Lạm phát bình quân năm", unit="%", freq="A", src="World Bank",
         wb="FP.CPI.TOTL.ZG", note="CPI bình quân năm. Các năm dự báo lấy từ IMF."),
    dict(id="cpim", name="Lạm phát theo tháng", unit="%", freq="M", src="BIS",
         bis=("WS_LONG_CPI", "M.{}.771"), note="CPI so với cùng kỳ năm trước."),
    dict(id="rate", name="Lãi suất điều hành", unit="%", freq="M", src="BIS",
         bis=("WS_CBPOL", "M.{}"), note="Lãi suất chính sách của ngân hàng trung ương, cuối tháng."),
    dict(id="unemp", name="Thất nghiệp", unit="%", freq="A", src="World Bank",
         wb="SL.UEM.TOTL.ZS", note="Ước tính theo mô hình ILO, có thể khác số quốc gia công bố."),
    dict(id="debt", name="Nợ công/GDP", unit="% GDP", freq="A", src="IMF",
         imf="GGXWDG_NGDP", note="Tổng nợ chính phủ chung theo IMF."),
    dict(id="ca", name="Cán cân vãng lai/GDP", unit="% GDP", freq="A", src="World Bank",
         wb="BN.CAB.XOKA.GD.ZS", note="Dương là thặng dư, âm là thâm hụt."),
]
FORECASTS = {"gdp": "NGDP_RPCH", "cpi": "PCPIPCH"}  # dự báo IMF nối tiếp số thực tế

MARKETS = [
    dict(id="us10y", name="Lợi suất trái phiếu Mỹ 10 năm", unit="%", dec=2, src="FRED", fred="DGS10"),
    dict(id="usd", name="Chỉ số USD (rổ rộng)", unit="", dec=2, src="FRED", fred="DTWEXBGS",
         note="Chỉ số của Fed, tháng 1/2006 = 100. Không phải DXY."),
    dict(id="brent", name="Dầu Brent", unit="USD/thùng", dec=2, src="FRED", fred="DCOILBRENTEU"),
    dict(id="eurusd", name="EUR/USD", unit="", dec=4, src="FRED", fred="DEXUSEU"),
    dict(id="usdvnd", name="USD/VND (tham khảo)", unit="đồng", dec=0, src="Currency-api",
         note="Tỷ giá tổng hợp từ dự án mở, không phải tỷ giá NHNN hay ngân hàng thương mại."),
]


def redact(text):
    text = str(text)
    if FRED_KEY:
        text = text.replace(FRED_KEY, "***")
    return re.sub(r"api_key=[^&\s]+", "api_key=***", text)[:200]


def get(url, tries=2):
    """Tải một địa chỉ. Quá hạn chót của nguồn thì bỏ, để một nguồn treo không chặn cả lần chạy."""
    for i in range(tries):
        left = LIMITS["stop"] - time.monotonic()
        if left <= 0:
            raise TimeoutError("Nguồn phản hồi quá chậm")
        try:
            req = urllib.request.Request(url, headers={
                "User-Agent": "Mozilla/5.0 (compatible; personal-macro-dashboard/1.0)",
                "Accept": "*/*"})
            with urllib.request.urlopen(req, timeout=min(30, left)) as r:
                parts = []
                while chunk := r.read1(65536):
                    parts.append(chunk)
                    if time.monotonic() > LIMITS["stop"]:
                        raise TimeoutError("Nguồn phản hồi quá chậm")
                return b"".join(parts).decode("utf-8-sig")
        except urllib.error.HTTPError as e:
            if e.code in (400, 401, 403, 404) or i == tries - 1:
                raise
        except Exception:
            if i == tries - 1:
                raise
        time.sleep(2)


def num(v, dec=2):
    try:
        f = float(v)
        return round(f, dec) if f == f and abs(f) != float("inf") else None
    except (TypeError, ValueError):
        return None


def world_bank(code):
    out, page = {}, 1
    while True:
        j = json.loads(get(f"https://api.worldbank.org/v2/country/all/indicator/{code}"
                           f"?format=json&per_page=10000&date={START_YEAR}:{NOW.year}&page={page}"))
        if len(j) < 2 or not j[1]:
            raise ValueError("World Bank trả về rỗng")
        for r in j[1]:
            c, v = r.get("countryiso3code"), num(r.get("value"))
            if c in ISO3 and v is not None:
                out.setdefault(c, {})[r["date"]] = v
        if page >= int(j[0]["pages"]):
            return out
        page += 1


def imf(code):
    raw = json.loads(get(f"https://www.imf.org/external/datamapper/api/v1/{code}"))["values"][code]
    out = {}
    for c, series in raw.items():
        c = {"EURO": "EMU", "UVK": "XKX"}.get(c, c)
        if c in ISO3:
            d = {y: num(v) for y, v in series.items()
                 if START_YEAR <= int(y) <= NOW.year + 2 and num(v) is not None}
            if d:
                out[c] = d
    if not out:
        raise ValueError("IMF trả về rỗng")
    return out


def imf_first_forecast(code):
    """Năm đầu tiên IMF coi là dự báo. Không đọc được thì coi năm nay là dự báo."""
    try:
        j = json.loads(get("https://www.imf.org/external/datamapper/api/v2/indicators"))
        return str(int(j["indicators"][code]["projection-year"]))
    except Exception:
        return str(NOW.year)


def bis(flow, key):
    start = f"{NOW.year - 8}-01"

    def read(url):
        out = {}
        for r in csv.DictReader(io.StringIO(get(url, 1))):
            c, v = BIS.get((r.get("REF_AREA") or "")[:2]), num(r.get("OBS_VALUE"), 3)
            p = r.get("TIME_PERIOD") or ""
            if c and v is not None and re.fullmatch(r"\d{4}-\d\d", p) and p >= start:
                out.setdefault(c, {})[p] = v
        return out

    def url(version, k):
        path = f"v2/data/dataflow/BIS/{flow}/1.0" if version == 2 else f"v1/data/{flow}"
        return f"https://stats.bis.org/api/{path}/{k}?startPeriod={start}&format=csv"

    # Cách nhanh: một yêu cầu cho tất cả các nước.
    last = None
    try:
        out = read(url(1, key.format("+".join(BIS))))
        if len(out) >= 5:
            return out
    except Exception as e:
        last = e

    # Cách dự phòng: hỏi từng nước, 8 nước cùng lúc.
    def one(c2):
        nonlocal last
        for version in (2, 1):
            try:
                if d := read(url(version, key.format(c2))):
                    return d
            except Exception as e:  # nước không có trong BIS sẽ trả lỗi: bỏ qua
                last = e
        return {}

    out = {}
    with ThreadPoolExecutor(8) as pool:
        for d in pool.map(one, BIS):
            out.update(d)
    if len(out) < 5:
        raise ValueError(f"BIS chỉ trả về {len(out)} nước. Lỗi cuối: {last}")
    return out


def fred(series):
    if not FRED_KEY:
        raise ValueError("Chưa có FRED_API_KEY trong mục Secrets")
    j = json.loads(get("https://api.stlouisfed.org/fred/series/observations"
                       f"?series_id={series}&api_key={FRED_KEY}&file_type=json"
                       f"&observation_start={NOW.year - 2}-01-01"))
    d = {o["date"]: num(o["value"], 4) for o in j["observations"] if num(o["value"], 4) is not None}
    if not d:
        raise ValueError("FRED trả về rỗng")
    return d


def usdvnd(old):
    """Lần đầu lấy 1 điểm mỗi tuần trong 1 năm; sau đó bổ sung các ngày còn thiếu gần đây."""
    today = NOW.date()
    days = [today - dt.timedelta(days=i) for i in range(0, 8)]
    if len(old) < 20:
        days += [today - dt.timedelta(days=7 * i) for i in range(2, 54)]
    last = None

    def one(s):
        nonlocal last
        for u in (f"https://cdn.jsdelivr.net/npm/@fawazahmed0/currency-api@{s}/v1/currencies/usd.json",
                  f"https://{s}.currency-api.pages.dev/v1/currencies/usd.json"):
            try:
                j = json.loads(get(u, 1))
                v = num(j["usd"]["vnd"], 0)
                if v and 10000 < v < 100000:
                    return j["date"], v
            except Exception as e:
                last = e

    need = sorted({d.isoformat() for d in days} - set(old))
    with ThreadPoolExecutor(8) as pool:
        out = dict(r for r in pool.map(one, need) if r)
    if not out and today.isoformat() in need:
        raise ValueError(f"Không lấy được tỷ giá mới. Lỗi cuối: {last}")
    return out


def stamp(old, error=None):
    t = NOW.isoformat(timespec="seconds")
    if error is None:
        return {"ok": True, "last_ok": t, "error": None}
    return {"ok": False, "last_ok": old.get("last_ok"), "error": redact(error),
            "fail_since": old.get("fail_since") or t}


def merge(meta, old, new, changes):
    """Gộp số mới vào số cũ; ghi lại kỳ mới và số bị điều chỉnh."""
    result = {c: dict(s) for c, s in old.items()}
    for c, series in new.items():
        before = old.get(c, {})
        latest = max(before, default="")
        for p, v in series.items():
            if before and p > latest:
                kind = "new"
            elif p in before and before[p] != v and int(p[:4]) >= NOW.year - 3:
                kind = "rev"
            else:
                continue
            changes.append(dict(t=NOW.date().isoformat(), k=kind, i=meta["id"], c=c, p=p, v=v,
                                o=before[p] if kind == "rev" else before.get(latest)))
        result[c] = {**before, **series}
    return {c: dict(sorted(s.items())) for c, s in sorted(result.items())}


def load():
    try:
        with open(FILE, encoding="utf-8") as f:
            return json.load(f)
    except FileNotFoundError:
        return {}


def update():
    old = load()
    oi, om = old.get("indicators", {}), old.get("markets", {})
    changes, inds, mkts = [], {}, {}

    def attempt(label, fn, prev_status):
        t0 = time.monotonic()
        LIMITS["stop"] = t0 + SOURCE_SECONDS
        try:
            data = fn()
            print(f"OK    {label} ({time.monotonic() - t0:.0f} giây)", flush=True)
            return data, stamp(prev_status)
        except Exception as e:
            print(f"::warning::{label}: {redact(e)}", flush=True)
            return None, stamp(prev_status, e)

    for m in INDICATORS:
        prev = oi.get(m["id"], {})
        fn = ((lambda: world_bank(m["wb"])) if "wb" in m else
              (lambda: imf(m["imf"])) if "imf" in m else (lambda: bis(*m["bis"])))
        new, st = attempt(f'{m["src"]} {m["name"]}', fn, prev.get("status", {}))
        series, fc = prev.get("series", {}), prev.get("forecast", {})
        if new and "imf" in m:  # tách số thực tế và số dự báo của IMF
            cut = imf_first_forecast(m["imf"])
            fc = {c: {y: v for y, v in s.items() if y >= cut} for c, s in new.items()}
            new = {c: {y: v for y, v in s.items() if y < cut} for c, s in new.items()}
        if new:
            series = merge(m, series, new, changes)
        row = {k: m[k] for k in ("name", "unit", "freq", "src", "note")}
        row.update(series=series, status=st)
        if m["id"] in FORECASTS:
            f, fst = attempt(f'IMF dự báo {m["name"]}', lambda: imf(FORECASTS[m["id"]]),
                             prev.get("fstatus", {}))
            fs = f if f else prev.get("forecast", {})
            # chỉ giữ các năm chưa có số thực tế
            row["forecast"] = {c: d for c, s in fs.items() if (d := {
                y: v for y, v in s.items() if y > max(series.get(c, {}), default=str(NOW.year - 2))})}
            row["fstatus"] = fst
        elif "imf" in m:
            row["forecast"] = fc
        inds[m["id"]] = row

    for m in MARKETS:
        prev = om.get(m["id"], {})
        before = prev.get("series", {})
        fn = (lambda: fred(m["fred"])) if "fred" in m else (lambda: usdvnd(before))
        new, st = attempt(f'{m["src"]} {m["name"]}', fn, prev.get("status", {}))
        s = dict(sorted({**before, **(new or {})}.items())[-800:])
        mkts[m["id"]] = dict(name=m["name"], unit=m["unit"], dec=m["dec"], src=m["src"],
                             note=m.get("note", ""), series=s, status=st)

    out = dict(updated=NOW.isoformat(timespec="seconds"), indicators=inds, markets=mkts,
               changes=(sorted(changes, key=lambda x: (x["k"], x["p"]), reverse=False)
                        + old.get("changes", []))[:MAX_CHANGES])
    tmp = FILE + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(out, f, ensure_ascii=False, separators=(",", ":"))
    os.replace(tmp, FILE)
    print(f"Xong: {len(changes)} thay đổi, {os.path.getsize(FILE) // 1024} KB")


def check():
    """Báo lỗi (GitHub gửi email) khi có nguồn hỏng nhiều ngày liên tục."""
    d, bad = load(), []
    for r in [*d.get("indicators", {}).values(), *d.get("markets", {}).values()]:
        for src, st in ((r["src"], r["status"]), ("IMF dự báo", r.get("fstatus"))):
            if st and not st["ok"]:
                days = (NOW - dt.datetime.fromisoformat(st["fail_since"])).days
                if days >= ALERT_DAYS:
                    bad.append(f'{src} / {r["name"]}: lỗi {days} ngày. {st["error"]}')
    for b in bad:
        print(f"::error::{b}")
    sys.exit(1 if bad else 0)


if __name__ == "__main__":
    check() if "--check" in sys.argv else update()
