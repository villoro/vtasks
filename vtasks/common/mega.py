# Minimal read-only MEGA client (pure python).
#
# Supports the v2 login (no 2FA) and reading files from the account tree,
# including folders shared with the account. Only what is needed to download a file.
import base64
import hashlib
import json
import struct

import backoff
import requests
from cryptography.hazmat.primitives import ciphers
from cryptography.hazmat.primitives import hashes
from cryptography.hazmat.primitives.ciphers import algorithms
from cryptography.hazmat.primitives.ciphers import modes
from cryptography.hazmat.primitives.ciphers.aead import AESGCM
from cryptography.hazmat.primitives.kdf.hkdf import HKDF

from vtasks.common.logs import get_logger
from vtasks.common.secrets import read_secret

API_URL = "https://g.api.mega.co.nz/cs"
TIMEOUT = 60

NODE_FILE = 0
NODE_FOLDER = 1

# Records of the ^!keys attribute (key manager)
TAG_SHAREKEYS = 48

ERRORS = {
    -1: "EINTERNAL",
    -2: "EARGS",
    -3: "EAGAIN (try again)",
    -6: "ETOOMANY",
    -8: "EEXPIRED",
    -9: "ENOENT (not found)",
    -11: "EACCESS",
    -13: "EEXIST",
    -14: "EINCOMPLETE",
    -15: "EKEY",
    -16: "EBLOCKED",
    -17: "EOVERQUOTA",
    -18: "ETEMPUNAVAIL",
    -26: "EMFAREQUIRED (2FA is enabled for this account)",
}


class MegaError(Exception):
    pass


class MegaAgain(MegaError):
    """Temporary server error, worth retrying"""


# ---------------------------------------------------------------- crypto helpers
def _b64_decode(data):
    data = data.replace("-", "+").replace("_", "/")
    return base64.b64decode(data + "=" * (-len(data) % 4))


def _b64_encode(data):
    return base64.urlsafe_b64encode(data).decode().rstrip("=")


def _aes_ecb_decrypt(data, key):
    decryptor = ciphers.Cipher(algorithms.AES(key), modes.ECB()).decryptor()
    return decryptor.update(data) + decryptor.finalize()


def _decrypt_attributes(data, key):
    """Decrypt the node attributes (json prefixed by 'MEGA')"""
    decryptor = ciphers.Cipher(algorithms.AES(key), modes.CBC(b"\0" * 16)).decryptor()
    text = (decryptor.update(data) + decryptor.finalize()).rstrip(b"\0")

    if not text.startswith(b"MEGA"):
        raise MegaError("Could not decrypt node attributes (wrong key)")
    return json.loads(text[4:].decode("utf-8", errors="replace"))


def _split_node_key(key):
    """A file key has 32 bytes: AES key (16) is key[:16] xor key[16:], iv is key[16:24]"""
    a32 = struct.unpack(">8I", key)
    aes_key = struct.pack(">4I", *(a32[i] ^ a32[i + 4] for i in range(4)))
    iv = struct.pack(">2I", a32[4], a32[5]) + b"\0" * 8
    return aes_key, iv


class Mega:
    def __init__(self, email=None, password=None):
        """By default uses the read only account stored in the secrets"""

        self.email = (email or read_secret("MEGA_USER")).lower()
        self.sid = None
        self.master_key = None
        self.user_handle = None
        self.nodes = {}
        self._request_id = 0

        self._login(password or read_secret("MEGA_PASSWORD"))
        self._load_nodes()

    @backoff.on_exception(backoff.expo, MegaAgain, max_tries=5)
    def _api_request(self, params):
        """Call the MEGA API (with the session id once logged in)"""

        self._request_id += 1
        query = {"id": self._request_id}
        if self.sid:
            query["sid"] = self.sid

        response = requests.post(
            API_URL, params=query, data=json.dumps([params]), timeout=TIMEOUT
        )
        response.raise_for_status()
        data = response.json()

        if isinstance(data, int):
            data = [data]
        result = data[0]

        if isinstance(result, int) and result < 0:
            message = ERRORS.get(result, "unknown error")
            if result == -3:
                raise MegaAgain(message)
            raise MegaError(f"MEGA API error {result}: {message} ({params['a']=})")
        return result

    def _login(self, password):
        logger = get_logger()
        logger.info("Logging in to MEGA")

        info = self._api_request({"a": "us0", "user": self.email})
        if info.get("v") != 2:
            raise MegaError(f"Unsupported MEGA account version {info.get('v')=}")

        derived = hashlib.pbkdf2_hmac(
            "sha512", password.encode(), _b64_decode(info["s"]), 100_000, 32
        )
        password_key, user_hash = derived[:16], _b64_encode(derived[16:])

        response = self._api_request({"a": "us", "user": self.email, "uh": user_hash})
        self.master_key = _aes_ecb_decrypt(_b64_decode(response["k"]), password_key)
        self.user_handle = response["u"]

        self.sid = self._decrypt_session_id(response)
        logger.info("Logged in to MEGA")

    def _decrypt_session_id(self, response):
        """The session id comes RSA encrypted (csid) with a key stored in privk"""

        privk = self._decrypt_key(response["privk"], self.master_key)

        # privk has 4 MPIs (2 bytes with the bit length + value): p, q, d and u
        numbers = []
        for _ in range(4):
            length = (int.from_bytes(privk[:2], "big") + 7) // 8
            numbers.append(int.from_bytes(privk[2 : 2 + length], "big"))
            privk = privk[2 + length :]
        p, q, d, _ = numbers

        csid = _b64_decode(response["csid"])
        encrypted = int.from_bytes(csid[2:], "big")

        decrypted = pow(encrypted, d, p * q)
        sid = decrypted.to_bytes((decrypted.bit_length() + 7) // 8, "big")
        return _b64_encode(sid[:43])

    def _load_share_keys(self):
        """Keys of the folders shared with this account, stored in the ^!keys attribute.

        Accounts with a key manager don't get the share keys with the nodes.
        Format: HKDF(master key) -> AES-GCM(version 20, reserved, iv 12, data + tag)
        with records [tag 1][length 3][value] and share keys [node handle 6][key 16][flags 1]
        """
        logger = get_logger()
        logger.info("Loading the share keys from the ^!keys attribute")

        response = self._api_request(
            {"a": "uga", "u": self.user_handle, "ua": "^!keys", "v": 1}
        )
        data = _b64_decode(response["av"])
        if data[0] != 20:
            raise MegaError(f"Unsupported ^!keys version {data[0]}")

        key = HKDF(hashes.SHA256(), 16, None, b"\x01").derive(self.master_key)
        container = AESGCM(key).decrypt(data[2:14], data[14:], None)

        share_keys = {}
        offset = 0
        while offset + 4 <= len(container):
            tag = container[offset]
            length = int.from_bytes(container[offset + 1 : offset + 4], "big")
            value = container[offset + 4 : offset + 4 + length]
            offset += 4 + length

            if tag == TAG_SHAREKEYS:
                for i in range(0, len(value), 23):
                    handle = _b64_encode(value[i : i + 6])
                    share_keys[handle] = value[i + 6 : i + 22]

        logger.info(f"{len(share_keys)} share keys loaded")
        return share_keys

    def _load_nodes(self):
        logger = get_logger()
        share_keys = self._load_share_keys()

        logger.info("Loading the MEGA file tree")
        response = self._api_request({"a": "f", "c": 1, "r": 1})

        # Roots of shared folders may carry the share key, so they must be processed first
        raw_nodes = sorted(response["f"], key=lambda x: "sk" not in x)

        legacy_keys = {}
        for raw in raw_nodes:
            node = self._decode_node(raw, share_keys, legacy_keys)
            if node:
                self.nodes[raw["h"]] = node

        logger.info(f"{len(self.nodes)} nodes loaded from MEGA")

    def _decode_node(self, raw, share_keys, legacy_keys):
        """Decrypt a node. Returns None for nodes that can't be read (roots, trash...)"""

        if raw["t"] not in (NODE_FILE, NODE_FOLDER) or not raw.get("k"):
            return None

        keys = dict(part.split(":", 1) for part in raw["k"].split("/") if ":" in part)
        key = None

        if raw["u"] in keys:  # own nodes
            key = self._decrypt_key(keys[raw["u"]], self.master_key)

        else:  # shared folders (key manager first, old style share keys after)
            if "su" in raw and "sk" in raw:
                share_key = self._decrypt_key(raw["sk"], self.master_key)
                legacy_keys.setdefault(raw["su"], {})[raw["h"]] = share_key

            candidates = {
                **share_keys,
                **legacy_keys.get(raw["su"] if "su" in raw else raw["u"], {}),
            }
            for handle, share_key in candidates.items():
                if handle in keys:
                    key = self._decrypt_key(keys[handle], share_key)
                    break

        if key is None:
            return None

        attr_key = key if raw["t"] == NODE_FOLDER else _split_node_key(key)[0]
        attributes = _decrypt_attributes(_b64_decode(raw["a"]), attr_key)

        return {
            "name": attributes.get("n", ""),
            "type": raw["t"],
            "parent": raw.get("p"),
            "size": raw.get("s"),
            "key": key,
        }

    @staticmethod
    def _decrypt_key(encrypted, key):
        data = _b64_decode(encrypted)
        return b"".join(
            _aes_ecb_decrypt(data[i : i + 16], key) for i in range(0, len(data), 16)
        )

    def path(self, handle):
        """Full path of a node starting at the (shared) root folder visible to the account"""
        parts = []
        while handle in self.nodes:
            parts.append(self.nodes[handle]["name"])
            handle = self.nodes[handle]["parent"]
        return "/".join(reversed(parts))

    def ls(self):
        """All readable file paths with their handle"""
        return {
            self.path(handle): handle
            for handle, node in self.nodes.items()
            if node["type"] == NODE_FILE
        }

    def read_file(self, path):
        """Download and decrypt a file given its path (as in `ls`)"""
        logger = get_logger()
        logger.info(f"Looking for {path=} in MEGA")

        files = self.ls()
        if path not in files:
            raise MegaError(f"{path=} not found in MEGA. Available: {sorted(files)}")

        handle = files[path]
        node = self.nodes[handle]

        logger.info(f"Downloading {path=} from MEGA ({node['size'] / 1024:.1f} KB)")
        response = self._api_request({"a": "g", "g": 1, "n": handle})

        aes_key, iv = _split_node_key(node["key"])
        download = requests.get(response["g"], timeout=TIMEOUT)
        download.raise_for_status()

        decryptor = ciphers.Cipher(algorithms.AES(aes_key), modes.CTR(iv)).decryptor()
        data = decryptor.update(download.content) + decryptor.finalize()

        if len(data) != node["size"]:
            raise MegaError(f"Wrong size for {path=}: {len(data)=} vs {node['size']=}")
        return data
