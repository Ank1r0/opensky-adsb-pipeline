import pyModeS as pms


def decode_message(raw: str) -> dict:
    """Decode a raw hex Mode S / ADS-B message into readable fields."""
    result = {}
    try:
        df = pms.df(raw)
        result["DF"] = df
        result["ICAO"] = pms.icao(raw)

        if df == 17 or df == 18:  # ADS-B
            tc = pms.adsb.typecode(raw)
            result["TypeCode"] = tc

            if 1 <= tc <= 4:  # Callsign
                result["Callsign"] = pms.adsb.callsign(raw).strip("_")

            elif 9 <= tc <= 18:  # Airborne position (barometric alt)
                result["Altitude_ft"] = pms.adsb.altitude(raw)

            elif tc == 19:  # Airborne velocity
                velocity = pms.adsb.velocity(raw)
                if velocity:
                    result["Speed_kt"] = velocity[0]
                    result["Heading_deg"] = velocity[1]
                    result["VertRate_fpm"] = velocity[2]
                    result["SpeedType"] = velocity[3]

            elif 5 <= tc <= 8:  # Surface position
                result["SurfaceMovement"] = "surface position"

        elif df == 20 or df == 21:  # Comm-B
            result["Altitude_ft"] = pms.common.altcode(raw)

        elif df == 5:
            result["Squawk"] = pms.common.idcode(raw)

    except Exception as e:
        result["DecodeError"] = str(e)

    return result
