"""Tests du producteur, sans Kafka ni Internet : python -m unittest discover work/tests"""

import csv
import io
import sys
import unittest
from pathlib import Path
from unittest.mock import Mock, patch

import requests

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "scripts"))
import firms_producer as fp  # noqa: E402

SCHEMA = [
    "event_id", "source", "satellite", "latitude", "longitude", "acq_date",
    "acq_time", "brightness", "confidence", "frp", "ingestion_ts",
]
VIIRS = """latitude,longitude,bright_ti4,scan,track,acq_date,acq_time,satellite,confidence,version,bright_ti5,frp,daynight
50.33715,19.28739,332.55,0.4,0.37,2026-12-15,47,N20,n,2.0NRT,275.57,6.54,N
"""
MODIS = """latitude,longitude,brightness,scan,track,acq_date,acq_time,satellite,confidence,version,bright_t31,frp,daynight
43.44761,4.89786,301.16,3.03,1.66,2026-12-15,0450,A,85,6.1NRT,276.28,44.3,N
"""


def rows(text):
    return list(csv.DictReader(io.StringIO(text)))


class ConversionTest(unittest.TestCase):
    def test_viirs(self):
        event = fp.to_event(rows(VIIRS)[0], "VIIRS_NOAA20_NRT")
        self.assertEqual(list(event), SCHEMA)
        self.assertEqual(event["acq_time"], "0047")
        self.assertEqual(event["satellite"], "NOAA-20")
        self.assertEqual(event["confidence"], "nominal")

    def test_modis(self):
        event = fp.to_event(rows(MODIS)[0], "MODIS_NRT")
        self.assertEqual(event["brightness"], 301.16)
        self.assertEqual(event["satellite"], "Aqua")
        self.assertEqual(event["confidence"], "high")

    def test_identifiant_stable(self):
        first = fp.to_event(rows(VIIRS)[0], "VIIRS_NOAA20_NRT")
        second = fp.to_event(rows(VIIRS)[0], "VIIRS_NOAA20_SP")
        self.assertEqual(first["event_id"], second["event_id"])

    def test_ligne_invalide_ignoree(self):
        broken = VIIRS + "abc,19.2,,,,2026-12-15,47,N20,n,,,,N\n"
        with self.assertLogs("firms_producer", "WARNING"):
            self.assertEqual(len(fp.rows_to_events(rows(broken), "TEST")), 1)

    def test_demo(self):
        events = fp.load_demo()
        self.assertGreater(len(events), 100)
        self.assertEqual({event["source"] for event in events}, {"DEMO"})


class ApiTest(unittest.TestCase):
    def fetch(self):
        return fp.fetch_api("CLESECRETE", "VIIRS_NOAA20_NRT", "world", 1)

    def test_reponse_correcte(self):
        with patch.object(fp.requests, "get", return_value=Mock(status_code=200, text=VIIRS)):
            self.assertEqual(len(self.fetch()), 1)

    def test_fichier_public_et_zone(self):
        with patch.object(fp.requests, "get", return_value=Mock(status_code=200, text=VIIRS)):
            self.assertEqual(len(fp.fetch_public("VIIRS_NOAA20_NRT", "world")), 1)
            self.assertEqual(len(fp.fetch_public("VIIRS_NOAA20_NRT", "10,40,30,60")), 1)
            self.assertEqual(len(fp.fetch_public("VIIRS_NOAA20_NRT", "-10,40,10,60")), 0)

    def test_la_cle_reste_cachee(self):
        error = requests.ConnectionError("échec sur https://.../CLESECRETE/...")
        reply = Mock(status_code=200, text="Invalid key CLESECRETE")
        for options in ({"side_effect": error}, {"return_value": reply}):
            with patch.object(fp.requests, "get", **options):
                with self.assertRaises(fp.FirmsError) as raised:
                    self.fetch()
            self.assertNotIn("CLESECRETE", str(raised.exception))


class PublishTest(unittest.TestCase):
    def test_pas_de_renvoi(self):
        producer, seen = Mock(), {}
        events = fp.load_demo()
        self.assertEqual(fp.publish(producer, "fire-events", events, seen), len(events))
        self.assertEqual(fp.publish(producer, "fire-events", events, seen), 0)


if __name__ == "__main__":
    unittest.main()
