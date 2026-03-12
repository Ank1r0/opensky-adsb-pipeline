# Flight Trajectory Reconstruction
### Based on the OpenSky Network ADS-B Dataset
### Team: s22734
---

## Project Overview

This project uses raw Mode S / ADS-B transponder messages collected by the **OpenSky Network** to reconstruct flight trajectories — where aircraft flew, how fast, and at what altitude.

The general direction is to decode raw sensor data, group it per aircraft, and build meaningful flight-level analytics from it.

---

## Project Goals & Research Questions

1. **Can we reconstruct full flight paths from raw sensor messages?**
   Decode position, velocity, and identification messages per aircraft and stitch them into time-ordered trajectories.

2. **What does air traffic look like over a given region and time window?**
   Visualize all flights captured in the dataset on an interactive map, colored by altitude or speed.

3. **Which aircraft are climbing, cruising, or descending?**
   Use vertical rate and altitude data to classify flight phases for each trajectory.

4. **How reliable is the sensor network?**
   Analyze signal strength (RSSI), SNR, and message confidence across sensors to identify coverage gaps or noisy receivers.

5. **Can we detect anomalous flight behavior?**
   Flag aircraft with unusual altitude drops, emergency squawk codes (7700), or erratic speed/heading changes.

---

## Dataset Information

| Property          | Details                                                    |
|-------------------|------------------------------------------------------------|
| **Name**          | OpenSky Network — Raw Mode S / ADS-B Messages              |
| **Format**        | Apache Avro (schema: `org.opensky.avro.v2`)                |
| **Origin**        | OpenSky Network                                            |
| **URL**           | https://opensky-network.org/datasets/#raw/                 |
| **License**       | [ODbL 1.0](https://opendatacommons.org/licenses/odbl/1-0/) |
| **Time window**   | 2017-01-09 16:00:00 UTC                                    |
| **Receiver type** | dump1090 (open-source ADS-B decoder)                       |

---

## Data Schema

### Raw Avro Fields

| Field                | Type      | Description                                                    |
|----------------------|-----------|----------------------------------------------------------------|
| `sensorType`         | `string`  | Receiver software type (e.g. `dump1090`)                      |
| `sensorLatitude`     | `float?`  | Latitude of the ground receiver                                |
| `sensorLongitude`    | `float?`  | Longitude of the ground receiver                               |
| `sensorAltitude`     | `float?`  | Altitude of the ground receiver (meters)                       |
| `timeAtServer`       | `float`   | UTC Unix timestamp when the server received the message        |
| `timeAtSensor`       | `float?`  | UTC Unix timestamp recorded at the sensor                      |
| `timestamp`          | `float?`  | Internal hardware timestamp of the sensor                      |
| `rawMessage`         | `string`  | **Hex-encoded raw Mode S / ADS-B message** (the core payload) |
| `sensorSerialNumber` | `int`     | Unique identifier of the ground receiver station               |
| `RSSIPacket`         | `float?`  | Received signal strength of the full packet (dBm)             |
| `RSSIPreamble`       | `float?`  | Received signal strength of the preamble (dBm)                |
| `SNR`                | `float?`  | Signal-to-noise ratio (dB)                                     |
| `confidence`         | `float?`  | Decoding confidence score (0–100)                              |

> **Note:** Fields marked `?` are nullable — ground receivers often omit location metadata.

---

### Decoded Fields (extracted from `rawMessage` via `pyModeS`)

| Field             | Type     | Source (DF/TC)          | Description                                          |
|-------------------|----------|--------------------------|------------------------------------------------------|
| `ICAO`            | `string` | All messages             | Unique 24-bit aircraft hex ID (e.g. `394c0f`)        |
| `DF`              | `int`    | All messages             | Downlink Format — message category (see below)       |
| `TypeCode`        | `int`    | DF 17/18                 | ADS-B subtype (determines what data is inside)       |
| `Callsign`        | `string` | DF 17/18, TC 1–4         | Flight callsign / ICAO flight number (e.g. `TAP432`) |
| `Altitude_ft`     | `int`    | DF 17/18 TC 9–18, DF 20  | Barometric altitude in feet                          |
| `Speed_kt`        | `int`    | DF 17/18, TC 19          | Ground speed in knots                                |
| `Heading_deg`     | `float`  | DF 17/18, TC 19          | Track angle in degrees (0 = North, clockwise)        |
| `VertRate_fpm`    | `int`    | DF 17/18, TC 19          | Vertical rate in ft/min (positive = climbing)        |
| `SpeedType`       | `string` | DF 17/18, TC 19          | `GS` = Ground Speed, `TAS` = True Airspeed           |
| `Squawk`          | `string` | DF 5/21                  | 4-digit transponder code (`7700` = emergency)        |
| `SurfaceMovement` | `string` | DF 17/18, TC 5–8         | Indicates aircraft is on the ground                  |

#### Downlink Format (DF) Reference

| DF  | Meaning                                  |
|-----|------------------------------------------|
| 0   | Short air-air surveillance (ACAS/TCAS)   |
| 4   | Surveillance altitude reply              |
| 5   | Surveillance identity reply (Squawk)     |
| 11  | All-call reply                           |
| 17  | ADS-B long squitter *(most informative)* |
| 18  | TIS-B long squitter                      |
| 20  | Comm-B altitude reply                    |
| 21  | Comm-B identity reply                    |
