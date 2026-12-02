import fnmatch
import json
import tomllib
from pathlib import Path

_DEFAULTS = {
    "irc": {
        "host": "irc.libera.chat",
        "port": 6667,
        "use_ssl": False,
        "nick": "BookBot",
        "alt_nicks": ["BookBot_", "BookBot__"],
        "sasl_user": "",
        "sasl_pass": "",
        "nickserv_pass": "",
        "nickserv_method": "REGAIN",
        "channel": "#rpg-books",
        "trigger": "@bookbot",
    },
    "fserve": {
        "share_dir": "~/share",
        "ad_interval": 900,
        "max_concurrent_sends": 2,
        "max_queue_per_user": 5,
        "passive_dcc": True,
        "dcc_port_start": 50000,
        "dcc_port_end": 50050,
    },
    "reconnect": {
        "base_delay": 5,
        "max_delay": 300,
        "ping_timeout": 180,
    },
    "admin": {
        "admins": [],
    },
}


def _load_external() -> dict:
    toml_path = Path("config.toml")
    json_path = Path("config.json")

    if toml_path.is_file():
        with toml_path.open("rb") as f:
            return tomllib.load(f)
    if json_path.is_file():
        with json_path.open("r", encoding="utf-8") as f:
            return json.load(f)
    return {}


def reload():
    global HOST, PORT, USE_SSL, NICK, ALT_NICKS, SASL_USER, SASL_PASS
    global NICKSERV_PASS, NICKSERV_METHOD, CHANNEL, TRIGGER
    global SHARE_DIR, AD_INTERVAL, MAX_CONCURRENT_SENDS, MAX_QUEUE_PER_USER
    global PASSIVE_DCC, DCC_PORT_RANGE
    global RECONNECT_BASE_DELAY, RECONNECT_MAX_DELAY, PING_TIMEOUT
    global ADMINS

    user_cfg = _load_external()
    irc = {**_DEFAULTS["irc"], **user_cfg.get("irc", {})}
    fserve = {**_DEFAULTS["fserve"], **user_cfg.get("fserve", {})}
    reconnect = {**_DEFAULTS["reconnect"], **user_cfg.get("reconnect", {})}
    admin = {**_DEFAULTS["admin"], **user_cfg.get("admin", {})}

    HOST = irc["host"]
    PORT = int(irc["port"])
    USE_SSL = bool(irc["use_ssl"])

    NICK = irc["nick"]
    ALT_NICKS = list(irc["alt_nicks"])
    SASL_USER = irc["sasl_user"]
    SASL_PASS = irc["sasl_pass"]
    NICKSERV_PASS = irc["nickserv_pass"] or irc["sasl_pass"]
    NICKSERV_METHOD = irc["nickserv_method"].upper()

    CHANNEL = irc["channel"]
    TRIGGER = irc["trigger"]

    SHARE_DIR = Path(fserve["share_dir"]).resolve()
    AD_INTERVAL = int(fserve["ad_interval"])
    MAX_CONCURRENT_SENDS = int(fserve["max_concurrent_sends"])
    MAX_QUEUE_PER_USER = int(fserve["max_queue_per_user"])
    PASSIVE_DCC = bool(fserve["passive_dcc"])
    DCC_PORT_RANGE = range(int(fserve["dcc_port_start"]), int(fserve["dcc_port_end"]))

    RECONNECT_BASE_DELAY = int(reconnect["base_delay"])
    RECONNECT_MAX_DELAY = int(reconnect["max_delay"])
    PING_TIMEOUT = int(reconnect["ping_timeout"])

    ADMINS = [a.lower() for a in admin["admins"]]


def is_admin(nick: str, full_prefix: str) -> bool:
    """Match against plain nick or full nick!user@host wildcard patterns."""
    nick_l = nick.lower()
    prefix_l = full_prefix.lstrip(":").lower()
    for pattern in ADMINS:
        if "!" in pattern or "@" in pattern:
            if fnmatch.fnmatch(prefix_l, pattern):
                return True
        elif nick_l == pattern:
            return True
    return False


# Initialize on import
reload()






