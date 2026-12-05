"""Tests for the MQTT routing / location-level Away fixes (kfiducia fork)."""
import json
from pathlib import Path
from types import SimpleNamespace

import paho.mqtt.client as mqtt

from pyeconet.api import EcoNetApiInterface
from pyeconet.equipment.thermostat import Thermostat
from pyeconet.equipment.water_heater import WaterHeater

EXAMPLES = Path(__file__).parent.parent / "src" / "pyeconet" / "example_responses"
ACCOUNT = "acct1"


class FakeClient:
    def __init__(self, connected=True):
        self.published = []
        self.connected = connected

    def publish(self, topic, payload):
        self.published.append((topic, json.loads(payload)))
        return SimpleNamespace(rc=mqtt.MQTT_ERR_SUCCESS if self.connected else mqtt.MQTT_ERR_NO_CONN)

    def is_connected(self):
        return self.connected


def make_api(fixture="get_locations_water_heater.json"):
    """An api loaded from a real getUserDataForApp response, with a fake MQTT client."""
    api = EcoNetApiInterface("e@example.com", "pw", account_id=ACCOUNT, user_token="tok")
    api._locations = json.loads((EXAMPLES / fixture).read_text())["results"]["locations"]
    for loc in api._locations:
        for eq in loc["equiptments"]:
            cls = WaterHeater if eq.get("device_type") == "WH" else Thermostat
            obj = cls(eq, api)
            api._equipment[obj.serial_number] = obj
    api._mqtt_client = FakeClient()
    return api


def heater_of(api):
    return next(e for e in api._equipment.values() if isinstance(e, WaterHeater))


def msg(topic, body):
    return SimpleNamespace(topic=f"user/{ACCOUNT}/device/{topic}", payload=json.dumps(body).encode())


def test_location_id_comes_from_the_rest_response():
    api = make_api()
    assert api.location_id_for(heater_of(api)) == api._locations[0]["location_id"]


def test_away_is_location_level_for_water_heaters_like_the_app():
    api = make_api()
    heater = heater_of(api)
    heater._equipment_info["@AWAYCONFIG"] = True
    assert heater.set_away_mode(True) is True
    (topic, body), = api._mqtt_client.published
    assert topic == f"user/{ACCOUNT}/device/desired"
    assert body["location_id"] == api._locations[0]["location_id"] and body["@AWAY"] is True
    assert "device_name" not in body and "serial_number" not in body


def test_away_not_sent_when_disconnected():
    api = make_api()
    heater = heater_of(api)
    heater._equipment_info["@AWAYCONFIG"] = True
    api._mqtt_client.connected = False
    assert heater.set_away_mode(True) is False


def test_thermostat_keeps_device_level_away():
    api = make_api("get_locations_hvac.json")
    stat = next(e for e in api._equipment.values() if isinstance(e, Thermostat))
    stat._equipment_info["@AWAYCONFIG"] = True
    assert stat.set_away_mode(True) is True
    (_, body), = api._mqtt_client.published
    assert body["device_name"] == stat.device_id and "location_id" not in body


def test_desired_echo_does_not_change_state_but_reported_does():
    api = make_api()
    heater = heater_of(api)
    ids = {"device_name": heater.device_id, "serial_number": heater.serial_number}
    api._on_message(None, None, msg("desired", {"@AWAY": True, **ids}))
    assert heater.away is False          # our own command echoed back is not the heater's state
    api._on_message(None, None, msg("reported", {"@AWAY": True, **ids}))
    assert heater.away is True


def test_desired_echo_can_be_applied_when_asked():
    api = make_api()
    api.apply_desired_echo = True
    heater = heater_of(api)
    api._on_message(None, None, msg("desired", {"@AWAY": True, "device_name": heater.device_id,
                                                "serial_number": heater.serial_number}))
    assert heater.away is True


def test_dialog_on_desired_still_reaches_the_equipment():
    api = make_api()
    heater = heater_of(api)
    heater._awaiting_resume_confirmation = True
    dialog = {"message": {"@SCHEDULERESUME": "resume"}}
    api._on_message(None, None, msg("desired", {"dialog": dialog, "device_name": heater.device_id,
                                                "serial_number": heater.serial_number}))
    assert heater._awaiting_resume_confirmation is False      # confirmed by re-publishing
    assert api._mqtt_client.published[-1][1]["@SCHEDULERESUME"] == "resume"


def test_report_with_only_device_name_is_routed():
    api = make_api()
    heater = heater_of(api)
    api._on_message(None, None, msg("reported", {"@AWAY_MSG": True, "@AWAY": True, "device_name": heater.device_id}))
    assert heater.away is True


def test_ambiguous_device_name_is_not_routed():
    api = make_api()
    heater = heater_of(api)
    twin = WaterHeater(dict(heater._equipment_info, serial_number="OTHER-SERIAL"), api)
    api._equipment[twin.serial_number] = twin
    api._on_message(None, None, msg("reported", {"@AWAY": True, "device_name": heater.device_id}))
    assert heater.away is False and twin.away is False


def test_learned_location_used_only_on_single_location_accounts():
    api = make_api()
    heater = heater_of(api)
    api._locations = [{"location_id": "", "equiptments": []}]          # REST gave no id
    api._on_message(None, None, msg("reported", {"@AWAY": True, "location_id": "LOC-A"}))
    assert api.location_id_for(heater) == "LOC-A"
    api._on_message(None, None, msg("reported", {"@AWAY": True, "location_id": "LOC-A"}))
    api._learned_location_ids["other-device"] = "LOC-B"                # a second home
    assert api.location_id_for(heater) is None


def test_refused_connect_is_recorded_and_not_subscribed():
    api = make_api()
    subscribed = []
    client = SimpleNamespace(subscribe=subscribed.append)
    api._on_connect(client, None, {}, 5)
    assert api.last_connect_rc == 5 and subscribed == []
    api._on_connect(client, None, {}, 0)
    assert api.last_connect_rc == 0 and len(subscribed) == 2


def test_unexpected_disconnect_does_not_call_reconnect():
    api = make_api()
    calls = []

    class Client:
        def reconnect(self):
            calls.append("reconnect")

    api._on_disconnect(Client(), None, 7)
    assert calls == []
