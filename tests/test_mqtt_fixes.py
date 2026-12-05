"""Tests for the MQTT routing / location-level Away fixes (kfiducia fork)."""
import json
from types import SimpleNamespace

import paho.mqtt.client as mqtt

from pyeconet.api import EcoNetApiInterface
from pyeconet.equipment.water_heater import WaterHeater

ACCOUNT = "acct1"
LOCATION = "1eb107b3-f6f8-ac3e-fa4b-803ca21370e1"
DEVICE = "7837232326143024"
SERIAL = "SER-123"


class FakeClient:
    def __init__(self, connected=True):
        self.published = []
        self.connected = connected

    def publish(self, topic, payload):
        self.published.append((topic, json.loads(payload)))
        return SimpleNamespace(rc=mqtt.MQTT_ERR_SUCCESS if self.connected else mqtt.MQTT_ERR_NO_CONN)

    def is_connected(self):
        return self.connected


def make_api(with_location=True):
    api = EcoNetApiInterface("e@example.com", "pw", account_id=ACCOUNT, user_token="tok")
    heater = WaterHeater({
        "device_name": DEVICE, "serial_number": SERIAL, "device_type": "WH",
        "@NAME": {"value": "Electric Water Heater"}, "@AWAY": False, "@AWAYCONFIG": True,
    }, api)
    api._equipment[SERIAL] = heater
    if with_location:
        api._locations = [{"location_id": LOCATION, "equiptments": [{"device_name": DEVICE, "serial_number": SERIAL}]}]
    api._mqtt_client = FakeClient()
    return api, heater


def msg(topic, body):
    return SimpleNamespace(topic=f"user/{ACCOUNT}/device/{topic}", payload=json.dumps(body).encode())


def test_away_is_location_level_like_the_app():
    api, heater = make_api()
    assert heater.set_away_mode(True) is True
    (topic, body), = api._mqtt_client.published
    assert topic == f"user/{ACCOUNT}/device/desired"
    assert body["location_id"] == LOCATION and body["@AWAY"] is True
    assert "device_name" not in body and "serial_number" not in body


def test_away_reports_not_sent_when_disconnected():
    api, heater = make_api()
    api._mqtt_client.connected = False
    assert heater.set_away_mode(True) is False


def test_desired_echo_does_not_change_state():
    api, heater = make_api()
    api._on_message(None, None, msg("desired", {"@AWAY": True, "device_name": DEVICE, "serial_number": SERIAL}))
    assert heater.away is False          # our own command echoed back is not the heater's state
    api._on_message(None, None, msg("reported", {"@AWAY": True, "device_name": DEVICE, "serial_number": SERIAL}))
    assert heater.away is True


def test_report_with_only_device_name_is_routed():
    api, heater = make_api()
    api._on_message(None, None, msg("reported", {"@AWAY_MSG": True, "@AWAY": True, "device_name": DEVICE}))
    assert heater.away is True


def test_location_id_learned_from_traffic_when_rest_has_none():
    api, heater = make_api(with_location=False)
    assert api.location_id_for(heater) is None
    api._on_message(None, None, msg("desired", {"@AWAY": True, "location_id": LOCATION}))
    assert api.location_id_for(heater) == LOCATION


def test_refused_connect_is_recorded_and_not_subscribed():
    api, _ = make_api()
    subscribed = []
    client = SimpleNamespace(subscribe=subscribed.append)
    api._on_connect(client, None, {}, 5)
    assert api.last_connect_rc == 5 and subscribed == []
    api._on_connect(client, None, {}, 0)
    assert api.last_connect_rc == 0 and len(subscribed) == 2


def test_unexpected_disconnect_does_not_call_reconnect():
    api, _ = make_api()

    class Client:
        def reconnect(self):
            raise AssertionError("must not reconnect from inside the callback")

    api._on_disconnect(Client(), None, 7)
