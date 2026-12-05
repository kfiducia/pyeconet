from datetime import datetime
import time
import json
from typing import Type, TypeVar, List, Dict, Optional
import logging

from pyeconet.errors import (
    PyeconetError,
    InvalidCredentialsError,
    GenericHTTPError,
    InvalidResponseFormat,
)
from pyeconet.equipment import Equipment, EquipmentType
from pyeconet.equipment.water_heater import WaterHeater
from pyeconet.equipment.thermostat import Thermostat

import aiohttp
from aiohttp.client_exceptions import ClientError
import paho.mqtt.client as mqtt

DEFAULT_HOST = "rheem.rheemconnect.com"
REST_PATH = "/api/v/1"
CLEAR_BLADE_SYSTEM_KEY = "e2e699cb0bb0bbb88fc8858cb5a401"
CLEAR_BLADE_SYSTEM_SECRET = "E2E699CB0BE6C6FADDB1B0BC9A20"
HEADERS = {
    "ClearBlade-SystemKey": CLEAR_BLADE_SYSTEM_KEY,
    "ClearBlade-SystemSecret": CLEAR_BLADE_SYSTEM_SECRET,
    "Content-Type": "application/json; charset=UTF-8",
}

_LOGGER = logging.getLogger(__name__)

ApiType = TypeVar("ApiType", bound="EcoNetApiInterface")

class EcoNetApiInterface:
    """
    API interface object.
    """

    def __init__(
            self,
            email: str,
            password: str,
            account_id: str = None,
            user_token: str = None
    ) -> None:
        """
        Create the EcoNet API interface object.
        Args:
            email (str): EcoNet account email address.
            password (str): EcoNet account password.

        """
        self.email: str = email
        self.password: str = password
        self._user_token: str = user_token
        self._rest_url: str = f"https://{DEFAULT_HOST}{REST_PATH}"
        self._account_id: str = account_id
        self._locations: List = []
        self._equipment: Dict = {}
        self._mqtt_client = None
        # location ids seen in MQTT traffic, by device_name ("*" = any)
        self._learned_location_ids: Dict[str, str] = {}
        # Commands published to .../device/desired (by us or by an app) are echoed back
        # to every subscriber. They are requests, not equipment state, so by default
        # only .../device/reported updates equipment state.
        self.apply_desired_echo: bool = False
        # last MQTT CONNACK result (0 = connected); None before the first attempt
        self.last_connect_rc: Optional[int] = None

    @property
    def user_token(self) -> str:
        """Return the current user token"""
        return self._user_token

    @property
    def account_id(self) -> str:
        """Return the current user token"""
        return self._account_id

    @classmethod
    async def login(cls: Type[ApiType], email: str, password: str) -> ApiType:
        """Create an EcoNetApiInterface object using email and password
        Args:
            email (str): EcoNet account email address.
            password (str): EcoNet account password.

        """
        this_class = cls(email, password)
        await this_class._authenticate({"email": email, "password": password})
        return this_class

    async def reauthenticate(self) -> None:
        """Log in again to get a fresh user token.

        The MQTT client authenticates with the user token, and every reconnect reuses
        it. Once the token stops being accepted, every reconnect is refused and no
        updates arrive, so long-running clients should call this before subscribe().
        On failure the previous token is kept and the error is raised.
        """
        await self._authenticate({"email": self.email, "password": self.password})

    @property
    def mqtt_connected(self) -> bool:
        """Return True if the MQTT client is currently connected."""
        return self._mqtt_client is not None and self._mqtt_client.is_connected()

    def check_mode_enum(self, equip, enumtext=None):
        # Fix enumeration of Emergency Heat in Thermostat, maybe others?
        if "@MODE" in equip and isinstance(equip["@MODE"], Dict):
            if 'constraints' in equip["@MODE"]:
                enumtext = equip["@MODE"]['constraints']['enumText']
            status = equip["@MODE"].get('status')
            if enumtext and status:
                value = equip["@MODE"]['value']
                try:
                    enumtext_index_by_status = enumtext.index(status)
                    if value != enumtext_index_by_status:
                        _LOGGER.debug("Enum value mismatch: "
                                      f"{enumtext[value]} != "
                                      f"{equip['@MODE']['status']}")
                        equip["@MODE"]['value'] = enumtext_index_by_status
                except ValueError:
                    # friedrich seems to return cool vs cooling which causes this issue but the value (index)
                    # is still right so maybe we can ignore it?
                    _LOGGER.debug("Enum value mismatch: "
                                  f"{enumtext[value]} != "
                                  f"{equip['@MODE']['status']}")

        return equip, enumtext

    def check_update_enum(self, equip, update):
        # Update messages only have the status and value, so get the enumtext
        equip, enumtext = self.check_mode_enum(equip)
        # Fix the update
        update, __ = self.check_mode_enum(update, enumtext)
        return equip, update

    def subscribe(self):
        """Subscribe to the MQTT updates"""
        if not self._equipment:
            _LOGGER.error(
                "Equipment list is empty, did you call get_equipment before subscribing?"
            )
            return False

        if self._mqtt_client is not None:
            self.unsubscribe()
        self.last_connect_rc = None

        self._mqtt_client = mqtt.Client(
            callback_api_version=mqtt.CallbackAPIVersion.VERSION1,
            client_id=self._get_client_id(),
            clean_session=True,
            userdata=None,
            protocol=mqtt.MQTTv311,
        )
        self._mqtt_client.username_pw_set(
            self._user_token, password=CLEAR_BLADE_SYSTEM_KEY
        )
        self._mqtt_client.enable_logger()

        self._mqtt_client.tls_set()
        self._mqtt_client.tls_insecure_set(False)

        self._mqtt_client.on_connect = self._on_connect
        self._mqtt_client.on_message = self._on_message
        self._mqtt_client.on_disconnect = self._on_disconnect
        self._mqtt_client.connect_async(DEFAULT_HOST, 1884, 60)
        self._mqtt_client.loop_start()

    def publish(self, payload: Dict, device_id: str, serial_number: str):
        """Publish payload to the specified topic"""
        date_time = datetime.now().strftime("%Y-%m-%dT%H:%M:%S")
        transaction_id = f"ANDROID_{date_time}"
        publish_payload = {
            "transactionId": transaction_id,
            "device_name": device_id,
            "serial_number": serial_number,
        }
        publish_payload.update(payload)
        self._mqtt_client.publish(
            f"user/{self._account_id}/device/desired",
            payload=json.dumps(publish_payload),
        )

    def publish_location(self, payload: Dict, location_id: str) -> bool:
        """Publish a location-level command, as the EcoNet app does for Away.

        Returns False if the MQTT client isn't connected (the message is dropped).
        """
        date_time = datetime.now().strftime("%Y-%m-%dT%H:%M:%S")
        publish_payload = {"transactionId": f"ANDROID_{date_time}", "location_id": location_id}
        publish_payload.update(payload)
        client = self._mqtt_client  # unsubscribe() may clear it from another thread
        if client is None:
            return False
        info = client.publish(
            f"user/{self._account_id}/device/desired",
            payload=json.dumps(publish_payload),
        )
        return info.rc == mqtt.MQTT_ERR_SUCCESS

    def location_id_for(self, equipment: Equipment) -> Optional[str]:
        """Return the location id an equipment belongs to, if known."""
        for _location in self._locations:
            for _equip in _location.get("equiptments") or []:
                if (_equip.get("serial_number") == equipment.serial_number
                        or _equip.get("device_name") == equipment.device_id):
                    for _key in ("location_id", "id", "_id"):
                        if _location.get(_key):
                            return _location[_key]
        if self._learned_location_ids.get(equipment.device_id):
            return self._learned_location_ids[equipment.device_id]
        # a location-level message has no device_name: only trust it when the account
        # has a single location, so Away can never be sent to the wrong home
        known = {loc.get("location_id") for loc in self._locations if loc.get("location_id")}
        known |= set(self._learned_location_ids.values())
        return next(iter(known)) if len(known) == 1 else None

    def unsubscribe(self) -> None:
        """Disconnect and stop the MQTT client, if any."""
        if self._mqtt_client is None:
            return
        try:
            self._mqtt_client.disconnect()
        finally:
            self._mqtt_client.loop_stop()
            self._mqtt_client = None

    def _get_client_id(self) -> str:
        time_string = str(time.time()).replace(".", "")[:13]
        return f"{self.email}{time_string}_android"

    async def _get_equipment(self) -> None:
        """Get a list of all the equipment for this user"""
        _locations: List = await self._get_location()
        for _location in _locations:
            # They spelled it wrong...
            for _equip in _location.get("equiptments"):
                # Early exit if server returned error code
                if "error" in _equip:
                    _LOGGER.debug("EcoNet equipment error message"
                                  f": {_equip.get('error')}")
                    continue
                _equip, __ = self.check_mode_enum(_equip)
                _equip_obj: Equipment = None
                if (
                        Equipment._coerce_type_from_string(_equip.get("device_type"))
                        == EquipmentType.WATER_HEATER
                ):
                    _equip_obj = WaterHeater(_equip, self)
                    self._equipment[_equip_obj.serial_number] = _equip_obj
                elif (
                        Equipment._coerce_type_from_string(_equip.get("device_type"))
                        == EquipmentType.THERMOSTAT
                ):
                    _equip_obj = Thermostat(_equip, self)
                    self._equipment[_equip_obj.serial_number] = _equip_obj
                    for zoning_device in _equip.get("zoning_devices", []):
                        _equip_obj = Thermostat(zoning_device, self)
                        self._equipment[_equip_obj.serial_number] = _equip_obj

    async def refresh_equipment(self) -> None:
        """Get a list of all the equipment for this user"""
        _locations: List = await self._get_location()
        for _location in _locations:
            # They spelled it wrong...
            for _equip in _location.get("equiptments"):
                serial = _equip.get("serial_number")
                equipment = self._equipment.get(serial)
                if equipment:
                    _equip, __ = self.check_mode_enum(_equip)
                    equipment.update_equipment_info(_equip)

    async def get_equipment_by_type(self, equipment_type: List) -> Dict:
        """Get a list of equipment by the equipment EquipmentType"""
        if not self._equipment:
            await self._get_equipment()
        _equipment = {}
        for _equip_type in equipment_type:
            _equipment[_equip_type] = []
        for value in self._equipment.values():
            if value.type in equipment_type:
                _equipment[value.type].append(value)
        return _equipment

    async def _get_location(self) -> List[Dict]:
        _headers = HEADERS.copy()
        _headers["ClearBlade-UserToken"] = self._user_token
        payload = {"resource": "friedrich"}
        # payload = {"location_only": False, "type": "com.econet.econetconsumerandroid", "version": "6.0.0-375-01b4870e"}

        async with aiohttp.request(
                'POST',
                f"{self._rest_url}/code/{CLEAR_BLADE_SYSTEM_KEY}/getUserDataForApp",
                json=payload,
                headers=_headers
        ) as resp:
            if resp.status == 200:
                _json = await resp.json()
                _LOGGER.debug(json.dumps(_json, indent=2))
                if _json.get("success"):
                    self._locations = _json["results"]["locations"]
                    return self._locations
                else:
                    raise InvalidResponseFormat()
            else:
                raise GenericHTTPError(resp.status)

    async def get_dynamic_action(self, payload: Dict) -> Dict:
        _headers = HEADERS.copy()
        _headers["ClearBlade-UserToken"] = self._user_token

        async with aiohttp.request(
                'POST',
                f"{self._rest_url}/code/{CLEAR_BLADE_SYSTEM_KEY}/dynamicAction",
                json=payload,
                headers=_headers,
        ) as resp:
            if resp.status == 200:
                _json = await resp.json()
                _LOGGER.debug(json.dumps(_json, indent=2))
                if _json.get("success"):
                    return _json

                raise InvalidResponseFormat()

            raise GenericHTTPError(resp.status)

    async def _authenticate(self, payload: dict) -> None:

        async with aiohttp.request(
                'POST',
                f"{self._rest_url}/user/auth",
                json=payload,
                headers=HEADERS
        ) as resp:
            if resp.status == 200:
                _json = await resp.json()
                _LOGGER.debug(json.dumps(_json, indent=2))
                if _json.get("options")["success"]:
                    self._user_token = _json.get("user_token")
                    self._account_id = _json.get("options").get("account_id")
                else:
                    raise InvalidCredentialsError(_json.get("options")["message"])
            else:
                raise GenericHTTPError(resp.status)

    def _on_connect(self, client, userdata, flags, rc):
        self.last_connect_rc = rc
        if rc != 0:
            # e.g. 5 = not authorized: the user token is no longer accepted. paho keeps
            # retrying with the same token, so call reauthenticate() and subscribe().
            _LOGGER.warning("EcoNet MQTT connection refused (result code %s)", rc)
            return
        _LOGGER.debug("Connected with result code: %s", rc)
        client.subscribe(f"user/{self._account_id}/device/reported")
        client.subscribe(f"user/{self._account_id}/device/desired")

    def _on_disconnect(self, client, userdata, rc):
        _LOGGER.debug(f"Disconnected with result code: {str(rc)}")
        if rc != 0:
            # loop_start()'s network thread reconnects by itself; calling reconnect()
            # from inside this callback can raise and leave the client stopped.
            _LOGGER.warning("EcoNet MQTT unexpected disconnect (result code %s); reconnecting", rc)

    def _on_message(self, client, userdata, msg):
        """When a MQTT message comes in push that update to the specified equipment"""
        try:
            unpacked_json = json.loads(msg.payload)
            _LOGGER.debug("MQTT message from topic: %s", msg.topic)
            _LOGGER.debug(json.dumps(unpacked_json, indent=2))
            _name = unpacked_json.get("device_name")
            _serial = unpacked_json.get("serial_number")
            if isinstance(unpacked_json, dict) and unpacked_json.get("location_id"):
                self._learned_location_ids[_name or "*"] = unpacked_json["location_id"]
            if (msg.topic.endswith("/desired") and not self.apply_desired_echo
                    and "dialog" not in unpacked_json):
                # a command (ours or an app's), not equipment state; the equipment's
                # answer follows on .../reported. Confirmation dialogs still pass.
                return
            if not _serial and _name and "@SIGNAL" not in str(unpacked_json):
                # some reports carry only device_name; route them by it, but only when it
                # is unambiguous (zoning devices can share a device_name)
                _matches = [e for e in self._equipment.values() if e.device_id == _name]
                if len(_matches) == 1:
                    _serial = _matches[0].serial_number
            key = _serial
            _equipment = self._equipment.get(key)
            if _equipment is not None:
                _equipment._equipment_info, unpacked_json = self.check_update_enum(_equipment._equipment_info,
                                                                                   unpacked_json)
                _equipment.update_equipment_info(unpacked_json)
            # Nasty hack to push signal updates to the device it belongs to
            elif "@SIGNAL" in str(unpacked_json):
                for _equipment in self._equipment.values():
                    if _equipment.device_id == _name:
                        # Don't break after update for multi zone HVAC systems
                        _equipment.update_equipment_info(unpacked_json)
            else:
                _LOGGER.debug(
                    "Received update for non-existent equipment with device name: %s and serial number %s",
                    _name,
                    _serial,
                )
        except Exception as e:
            _LOGGER.exception(e)
            _LOGGER.error("Failed to parse the following MQTT message: %s", msg.payload)
