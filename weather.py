# -*- coding: utf-8 -*-
"""Multi-source weather for Amman districts.

Forecasts are model estimates, not station observations. Data are cached for
5 minutes. Amman Weather's public About/Terms pages identify Open-Meteo and
MET Norway as its forecast providers; this module uses those public APIs
rather than scraping Amman Weather pages or private endpoints.
"""
import json
import math
import logging
import os
import threading
import time
from datetime import datetime, timezone
from zoneinfo import ZoneInfo

import requests

log = logging.getLogger("amman_weather")
TZ = ZoneInfo("Asia/Amman")
CACHE_SECONDS = 5 * 60
TIMEOUT = (5, 18)
RETRIES = 2
# Fixed application identity for MET Norway; no Render environment variable needed.
USER_AGENT = "ACEStoreWeatherBot/1.0 (contact: sospu07@gmail.com)"

# Approximate district centroids and terrain heights (metres ASL).
# Coordinates/elevations are representative, not official survey points.
AREAS = {
    "عمّان": (31.9539, 35.9106, 757),
    "خلدا": (31.9955, 35.8510, 950),
    "الجبيهة": (32.0250, 35.8970, 990),
    "صويلح": (32.0350, 35.8310, 1050),
    "تلاع العلي": (31.9990, 35.8720, 980),
    "وسط البلد": (31.9516, 35.9340, 760),
    "عبدون": (31.9360, 35.8880, 900),
    "مرج الحمام": (31.8880, 35.8550, 900),
    "طبربور": (32.0050, 35.9590, 900),
}

AREA_LABELS = list(AREAS)
_cache = {}
_model_cache = {}
_provider_cooldown = {}
_request_lock = threading.RLock()
_cache_lock = threading.RLock()
_session = requests.Session()
_session.headers.update({"User-Agent": USER_AGENT, "Accept": "application/json"})


def _get_json(url, params=None, headers=None):
    provider = url.split("/")[2]
    if time.time() < _provider_cooldown.get(provider, 0):
        raise RuntimeError("Provider cooldown after HTTP 429")
    last = None
    for attempt in range(RETRIES):
        try:
            response = _session.get(url, params=params, headers=headers, timeout=TIMEOUT)
            # A 429 is a provider quota/rate-limit response: do not retry
            # immediately and worsen the limit; let the next provider run.
            if response.status_code == 429:
                retry = response.headers.get("Retry-After", "")
                delay = max(900, int(retry)) if retry.isdigit() else 1800
                _provider_cooldown[provider] = time.time() + delay
                raise RuntimeError("HTTP 429: provider rate limit; switching to fallback")
            if response.status_code in (500, 502, 503, 504):
                response.raise_for_status()
            response.raise_for_status()
            data = response.json()
            if not isinstance(data, dict):
                raise ValueError("Unexpected weather response")
            return data
        except Exception as exc:
            last = exc
            if attempt + 1 < RETRIES and "429" not in str(exc):
                time.sleep(1.0 * (attempt + 1))
    raise RuntimeError(str(last or "Weather request failed"))


def _stamp():
    return datetime.now(TZ).strftime("%Y-%m-%d %H:%M")


def _weather_ar(code):
    try:
        code = int(code)
    except (TypeError, ValueError):
        return "غير محددة"
    if code == 0: return "سماء صافية"
    if code in (1, 2): return "غائم جزئياً"
    if code == 3: return "غائم"
    if code in (45, 48): return "ضباب"
    if code in (51, 53, 55): return "رذاذ"
    if code in (56, 57): return "رذاذ متجمد"
    if code in (61, 63, 65): return "أمطار"
    if code in (66, 67): return "مطر متجمد"
    if code in (71, 73, 75, 77): return "ثلوج"
    if code in (80, 81, 82): return "زخات مطر"
    if code in (85, 86): return "زخات ثلج"
    if code in (95, 96, 99): return "عواصف رعدية"
    return "متغير"


def _open_meteo(lat, lon, altitude, model="best_match"):
    params = {
        "latitude": lat, "longitude": lon,
        "timezone": "Asia/Amman", "forecast_days": 7,
        "wind_speed_unit": "kmh",
        "current": ",".join([
            "temperature_2m", "relative_humidity_2m", "apparent_temperature",
            "is_day", "precipitation", "rain", "showers", "weather_code",
            "wind_speed_10m", "wind_direction_10m"
        ]),
        "hourly": ",".join([
            "temperature_2m", "apparent_temperature", "relative_humidity_2m",
            "precipitation_probability", "precipitation", "rain", "weather_code",
            "wind_speed_10m", "wind_direction_10m"
        ]),
        "daily": ",".join([
            "weather_code", "temperature_2m_max", "temperature_2m_min",
            "sunrise", "sunset", "precipitation_sum",
            "precipitation_probability_max", "wind_speed_10m_max"
        ]),
    }
    if model != "best_match":
        params["models"] = model
    return _get_json("https://api.open-meteo.com/v1/forecast", params)


def _from_open_meteo(data, area, source):
    current = data.get("current") or {}
    hourly = data.get("hourly") or {}
    daily = data.get("daily") or {}
    times = hourly.get("time") or []
    now = datetime.now(TZ)
    # Prefer the API's current 15-minute model value; reject stale timestamps.
    raw_current_time = current.get("time")
    if raw_current_time:
        current_time = datetime.fromisoformat(raw_current_time)
        if current_time.tzinfo is None:
            current_time = current_time.replace(tzinfo=TZ)
        if abs((now - current_time).total_seconds()) > 1800:
            raise ValueError("Current weather timestamp is outside the expected interval")
    next_hours = []
    for i, raw in enumerate(times):
        try:
            dt = datetime.fromisoformat(raw).replace(tzinfo=TZ) if "+" not in raw else datetime.fromisoformat(raw)
            if dt < now:
                continue
            next_hours.append({
                "time": dt.strftime("%H:%M"),
                "temp": _at(hourly, "temperature_2m", i),
                "rain_prob": _at(hourly, "precipitation_probability", i),
                "rain_mm": _at(hourly, "precipitation", i),
                "code": _at(hourly, "weather_code", i),
            })
            if len(next_hours) >= 24:
                break
        except Exception:
            continue
    days = []
    for i, day in enumerate(daily.get("time") or []):
        days.append({
            "date": day,
            "code": _at(daily, "weather_code", i),
            "max": _at(daily, "temperature_2m_max", i),
            "min": _at(daily, "temperature_2m_min", i),
            "rain_mm": _at(daily, "precipitation_sum", i),
            "rain_prob": _at(daily, "precipitation_probability_max", i),
            "sunrise": _at(daily, "sunrise", i),
            "sunset": _at(daily, "sunset", i),
        })
    today = days[0] if days else {}
    return {
        "area": area, "source": source, "fallback": source != "Open-Meteo Best Match",
        "updated": _stamp(), "current": {
            "temp": current.get("temperature_2m"),
            "feels": current.get("apparent_temperature"),
            "humidity": current.get("relative_humidity_2m"),
            "wind": current.get("wind_speed_10m"),
            "wind_dir": current.get("wind_direction_10m"),
            "rain_mm": current.get("precipitation"),
            "code": current.get("weather_code"),
        },
        "today": today, "days": days, "hours": next_hours,
        "elevation": data.get("elevation"),
    }


def _at(mapping, key, index):
    values = mapping.get(key) or []
    return values[index] if index < len(values) else None


def _from_metno(data, area):
    series = (data.get("properties") or {}).get("timeseries") or []
    if not series:
        raise ValueError("MET Norway returned no forecast points")
    now = datetime.now(timezone.utc)
    future = []
    samples = []
    for item in series:
        instant = datetime.fromisoformat(item["time"].replace("Z", "+00:00"))
        if True:
            details = item.get("data", {}).get("instant", {}).get("details", {})
            next_data = item.get("data", {}).get("next_1_hours", {}).get("details", {})
            summary = item.get("data", {}).get("next_1_hours", {}).get("summary", {})
            samples.append((instant, details, next_data, summary))
            if instant >= now:
                future.append((instant, details, next_data, summary))
    if not future:
        raise ValueError("MET Norway returned no future forecast points")
    instant, details, precip, summary = min(samples, key=lambda x: abs((x[0]-now).total_seconds()))
    symbol = summary.get("symbol_code", "")
    rain_mm = precip.get("precipitation_amount")
    # Only report full-day extrema when the available samples cover the day.
    grouped = {}
    for t, d, p, s in samples:
        day = t.astimezone(TZ).date().isoformat()
        if day >= now.astimezone(TZ).date().isoformat():
            grouped.setdefault(day, []).append((t, d, p, s))
    days = []
    for day, rows in sorted(grouped.items())[:7]:
        values = [d.get("air_temperature") for t,d,p,s in rows if isinstance(d.get("air_temperature"), (int,float))]
        complete = rows[0][0].astimezone(TZ).hour == 0 and rows[-1][0].astimezone(TZ).hour >= 21
        probs = [p.get("probability_of_precipitation") for t,d,p,s in rows]
        amounts = [p.get("precipitation_amount") for t,d,p,s in rows]
        hourly_complete = complete and len(rows) == 24
        codes = {"clearsky":0,"fair":1,"partlycloudy":2,"cloudy":3,"fog":45,"rain":61,"lightrain":61,"heavyrain":65,"snow":71}
        midday = min(rows, key=lambda row: abs(row[0].astimezone(TZ).hour-12))
        days.append({"date":day,"max":max(values) if values and complete else None,
                     "min":min(values) if values and complete else None,
                     "code":codes.get(midday[3].get("symbol_code","").split("_")[0]),
                     "rain_prob":max(probs) if hourly_complete and all(isinstance(v,(int,float)) for v in probs) else None,
                     "rain_mm":sum(amounts) if hourly_complete and all(isinstance(v,(int,float)) for v in amounts) else None})
    temp, humidity, wind = (details.get(k) for k in ("air_temperature","relative_humidity","wind_speed"))
    feels = None
    if all(isinstance(v,(int,float)) for v in (temp,humidity,wind)):
        vapor = humidity / 100 * 6.105 * math.exp(17.27 * temp / (237.7 + temp))
        feels = round(temp + 0.33 * vapor - 0.70 * wind - 4, 1)
    today = days[0] if days and days[0]["date"] == now.astimezone(TZ).date().isoformat() else {}
    symbols = {"clearsky": "سماء صافية", "fair": "صحو غالباً", "partlycloudy": "غائم جزئياً", "cloudy": "غائم", "rain": "أمطار", "lightrain": "أمطار خفيفة", "heavyrain": "أمطار غزيرة", "fog": "ضباب", "snow": "ثلوج"}
    base = symbol.split("_")[0]
    symbol = symbols.get(base, "توقعات جوية متغيرة") + (" ليلاً" if symbol.endswith("_night") else "")
    hours = []
    for instant, d, p, s in future[:24]:
        hours.append({
            "time": instant.astimezone(TZ).strftime("%H:%M"),
            "temp": d.get("air_temperature"),
            "rain_prob": p.get("probability_of_precipitation"),
            "rain_mm": p.get("precipitation_amount"),
            "code": None,
        })
    return {
        "area": area, "source": "MET Norway Locationforecast 2.0",
        "fallback": True, "updated": _stamp(),
        "current": {
            "temp": details.get("air_temperature"),
            "feels": feels, "humidity": details.get("relative_humidity"),
            "wind": details["wind_speed"] * 3.6 if details.get("wind_speed") is not None else None,
            "wind_dir": details.get("wind_from_direction"),
            "rain_mm": rain_mm, "code": None, "symbol": symbol,
        },
        "today": today, "days": days, "hours": hours,
        "elevation": None,
    }


def get_weather(area="عمّان", force=False):
    with _request_lock:
        return _get_weather_locked(area, force)


def _get_weather_locked(area="عمّان", force=False):
    if area not in AREAS:
        area = "عمّان"
    with _cache_lock:
        cached = _cache.get(area)
        if cached and time.time() - cached["cached_at"] < (300 if force else CACHE_SECONDS):
            result = dict(cached["data"])
            result["cache"] = True
            return result

    lat, lon, altitude = AREAS[area]
    errors = []
    result = None
    try:
        payload = _open_meteo(lat, lon, altitude, "ecmwf_ifs")
        result = _from_open_meteo(payload, area, "Open-Meteo ECMWF")
        result["fallback"] = False
    except Exception as exc:
        errors.append("Open-Meteo: " + str(exc)[:180])
        log.warning("Open-Meteo failed for %s: %s", area, exc)

    if result is None:
        try:
            payload = _open_meteo(lat, lon, altitude, "best_match")
            result = _from_open_meteo(payload, area, "Open-Meteo Best Match")
            result["fallback"] = True
        except Exception as exc:
            errors.append("Best Match: " + str(exc)[:180])

    if result is None:
        try:
            if not USER_AGENT or not (
                "@" in USER_AGENT or "http://" in USER_AGENT or "https://" in USER_AGENT
            ):
                raise RuntimeError(
                    "يجب أن يحتوي WEATHER_USER_AGENT على بريد تواصل أو رابط تعريفي صالح"
                )
            _session.headers.update({"User-Agent": USER_AGENT})
            url = "https://api.met.no/weatherapi/locationforecast/2.0/complete"
            payload = _get_json(
                url,
                {"lat": round(lat, 4), "lon": round(lon, 4), "altitude": int(altitude)},
                headers={
                    "User-Agent": USER_AGENT,
                    "Accept": "application/json",
                },
            )
            result = _from_metno(payload, area)
        except Exception as exc:
            errors.append("MET Norway: " + str(exc)[:180])
            log.warning("MET Norway failed for %s: %s", area, exc)

    if result is None:
        with _cache_lock:
            cached = _cache.get(area)
        if cached:
            result = dict(cached["data"])
            result["stale"] = True
            result["errors"] = errors
            return result
        raise RuntimeError("تعذّر جلب الطقس من جميع المصادر: " + " | ".join(errors))

    if result.get("source") == "Open-Meteo ECMWF":
        try:
            icon = _from_open_meteo(_open_meteo(lat, lon, altitude, "icon_global"), area, "Open-Meteo ICON")
            humidity = icon["current"].get("humidity")
            if humidity is not None:
                result["current"]["humidity"] = humidity
                result["humidity_source"] = "ICON"
            icon_days = {d["date"]: d for d in icon["days"]}
            for day in result["days"]:
                other = icon_days.get(day["date"], {})
                if other.get("rain_prob") is not None:
                    day["rain_prob"] = other["rain_prob"]
                    day["rain_source"] = "ICON"
        except Exception as exc:
            errors.append("ICON: " + str(exc)[:180])
    result["errors"] = errors
    result["cache"] = False
    with _cache_lock:
        _cache[area] = {"cached_at": time.time(), "data": result}
    return result


def get_model_comparison(area="عمّان", force=False):
    with _request_lock:
        return _get_model_comparison_locked(area, force)


def _get_model_comparison_locked(area="عمّان", force=False):
    """Fetch independent ECMWF/ICON/GFS model forecasts for comparison."""
    if area not in AREAS:
        area = "عمّان"
    with _cache_lock:
        cached = _model_cache.get(area)
        if cached and time.time() - cached["cached_at"] < CACHE_SECONDS:
            return dict(cached["data"])
    lat, lon, altitude = AREAS[area]
    models = [
        ("ECMWF", "ecmwf_ifs"),
        ("ICON", "icon_global"),
        ("GFS", "ncep_gfs_global"),
    ]
    results, errors = [], []
    for label, model in models:
        try:
            data = _open_meteo(lat, lon, altitude, model)
            current = data.get("current") or {}
            daily = data.get("daily") or {}
            results.append({
                "model": label,
                "temp": current.get("temperature_2m"),
                "humidity": current.get("relative_humidity_2m"),
                "time": current.get("time"),
                "high": _at(daily, "temperature_2m_max", 0),
                "low": _at(daily, "temperature_2m_min", 0),
                "rain": _at(daily, "precipitation_probability_max", 0),
                "rain_mm": _at(daily, "precipitation_sum", 0),
            })
        except Exception as exc:
            errors.append(label + ": " + str(exc)[:100])
            log.warning("%s comparison unavailable: %s", label, exc)
    temps = [x["temp"] for x in results if isinstance(x.get("temp"), (int, float))]
    spread = round(max(temps) - min(temps), 1) if len(temps) >= 2 else None
    result = {"models": results, "spread": spread, "errors": errors, "updated": _stamp()}
    with _cache_lock:
        _model_cache[area] = {"cached_at": time.time(), "data": result}
    return result


def _v(value, suffix="", digits=1):
    if value is None:
        return "—"
    try:
        return ("{:.%df}" % digits).format(float(value)) + suffix
    except (TypeError, ValueError):
        return "—"


def _direction(value):
    if value is None:
        return "—"
    try:
        names = ["شمال", "شمال شرقي", "شرق", "جنوب شرقي", "جنوب", "جنوب غربي", "غرب", "شمال غربي"]
        return names[int((float(value) % 360 + 22.5) // 45) % 8]
    except Exception:
        return "—"


def format_current(data):
    c, today = data.get("current") or {}, data.get("today") or {}
    lines = [
        "طقس " + data.get("area", "عمّان"),
        "الحرارة حالياً: " + _v(c.get("temp"), "°", 0),
        "أعلى حرارة: " + _v(today.get("max"), "°", 0),
        "أقل حرارة: " + _v(today.get("min"), "°", 0),
        "نسبة المطر: " + _v(today.get("rain_prob"), "%", 0),
        "الرطوبة: " + _v(c.get("humidity"), "%", 0),
    ]
    if data.get("stale"):
        lines.append("بيانات قديمة: " + data.get("updated", ""))
    lines.append("المصدر: " + data.get("source", "غير معروف"))
    if data.get("humidity_source") or today.get("rain_source"):
        fields = []
        if today.get("rain_source"): fields.append("المطر")
        if data.get("humidity_source"): fields.append("الرطوبة")
        lines.append("ICON: " + " / ".join(fields))
    return "\n".join(lines)


def format_today_tomorrow(data):
    days = data.get("days") or []
    lines = ["📅 توقعات اليوم والغد — " + data.get("area", "عمّان")]
    for label, item in zip(("اليوم", "الغد"), days[:2]):
        lines.append(
            "{}: {} | العظمى {}° / الصغرى {}° | المطر {}، الكمية {}".format(
                label, _weather_ar(item.get("code")), _v(item.get("max")),
                _v(item.get("min")), _v(item.get("rain_prob"), "%", 0),
                _v(item.get("rain_mm"), " ملم")
            )
        )
    if len(days) < 2:
        lines.append("تفاصيل الأيام غير متاحة من المصدر الاحتياطي.")
    return "\n".join(lines)


def format_hours(data):
    lines = ["🕒 الساعات الـ24 القادمة — " + data.get("area", "عمّان")]
    for item in (data.get("hours") or [])[:24]:
        lines.append(
            "{} | {}° | مطر {} · {}".format(
                item.get("time", "--:--"), _v(item.get("temp")),
                _v(item.get("rain_prob"), "%", 0), _v(item.get("rain_mm"), " ملم")
            )
        )
    return "\n".join(lines)


def format_week(data):
    lines = ["📅 توقعات 7 أيام — " + data.get("area", "عمّان")]
    for item in (data.get("days") or [])[:7]:
        lines.append(
            "{} | {} | {}° / {}° | مطر {} · {}".format(
                item.get("date", ""), _weather_ar(item.get("code")),
                _v(item.get("max")), _v(item.get("min")),
                _v(item.get("rain_prob"), "%", 0), _v(item.get("rain_mm"), " ملم")
            )
        )
    if not data.get("days"):
        lines.append("التفاصيل اليومية غير متاحة من المصدر الاحتياطي.")
    return "\n".join(lines)


def format_comparison(data):
    lines = ["🧭 مقارنة النماذج (ليست متوسطاً مدمجاً)"]
    for item in data.get("models", []):
        lines.append("{}: {}° | عظمى {}° / صغرى {}° | مطر {}".format(
            item["model"], _v(item.get("temp")), _v(item.get("high")),
            _v(item.get("low")), _v(item.get("rain"), "%", 0)
        ))
    if data.get("spread") is not None:
        lines.append("مدى اختلاف الحرارة الحالية بين النماذج: {}°".format(data["spread"]))
    else:
        lines.append("لا تتوفر بيانات كافية لحساب اختلاف النماذج.")
    if data.get("errors"):
        lines.append("مصادر مقارنة غير متاحة: " + "؛ ".join(data["errors"]))
    lines.append("بيانات النماذج عبر Open-Meteo. الاختلاف لا يحدد النموذج الأدق دون قياسات رصد.")
    return "\n".join(lines)
