# This is a runZero Custom Integration, please see https://github.com/runZeroInc/runzero-custom-integrations for details.
# This script was generated with AI.

CONFIG = {
    "id": "runzero-sros-vprn-arp",
    "name": "SR OS VPRN ARP",
    "type": "inbound",
    "description": "Reads the ARP and IPv6 neighbor tables of every VPRN on SR OS routers (7750 SR, 7250 IXR, 7210 SAS) over SNMPv3 and imports the IP-to-MAC pairs as endpoint assets, so hosts behind VRFs the Explorer cannot reach at layer 2 still get a MAC address.",
    "version": "1",
    "maturity": "alpha",
    "minVersion": "5.1.260818.0",
    "validationMode": "compile",
    # The router records carry the SNMP engine ID, which is stable for the
    # life of the chassis, so it may drive a merge; a management address or
    # system name that changes must not veto one.
    "matchBehavior": "no-mac-break no-ip-break no-name-break",
    # An ARP entry has no identifier but its MAC, so the endpoint id must
    # neither drive nor block a merge. Correlation falls back to the MAC and
    # the addresses, which is exactly what an off-subnet scan is missing.
    "assetTypeBehavior": {
        "endpoint": "no-id-match no-id-break",
    },
    # One page is one GETBULK round trip. A 100k entry ARP table at the
    # default repetition count is roughly 8k pages per router.
    "maxPages": 200000,
    "params": [
        {
            "key": "hosts",
            "label": "Routers",
            "type": "textarea",
            "required": True,
            "placeholder": "10.0.0.1\n10.0.0.2:161\npe3.example.net",
            "description": "SR OS routers to poll, one per line or comma separated, as host or host:port. Each needs UDP/161 reachable from the Explorer running this task.",
        },
        {
            "key": "port",
            "label": "Default SNMP port",
            "type": "int",
            "required": False,
            "default": 161,
            "min": 1,
            "max": 65535,
        },
        {
            "key": "username",
            "label": "SNMPv3 user",
            "type": "string",
            "required": True,
            "description": "USM user whose access group can read the system context and the VPRN contexts (context 'vprn' with prefix match).",
        },
        {
            "key": "auth_protocol",
            "label": "Authentication protocol",
            "type": "enum",
            "required": True,
            "default": "sha1",
            "options": ["sha1", "sha256", "md5"],
            "aliases": {"sha": "sha1", "hmac-sha1-96": "sha1", "hmac192-sha256": "sha256", "hmac-md5-96": "md5"},
            "description": "Must match the user's authentication key type on the router. SR OS calls SHA-1 'sha'.",
        },
        {
            "key": "auth_password",
            "label": "Authentication password",
            "type": "secret",
            "required": True,
        },
        {
            "key": "include_base_router",
            "label": "Include the Base router",
            "type": "bool",
            "required": False,
            "default": True,
            "description": "Also read the ARP table of the Base routing instance (the default SNMP context).",
        },
        {
            "key": "vprn_ids",
            "label": "VPRN service IDs",
            "type": "string",
            "required": False,
            "placeholder": "100, 200, 2345",
            "description": "Comma separated VPRN service IDs to poll. Leave empty to discover every VPRN from the router. Also used as the VPRN list when the user cannot read TIMETRA-VRTR-MIB.",
        },
        {
            "key": "collect_interfaces",
            "label": "Resolve interface names",
            "type": "bool",
            "required": False,
            "default": True,
            "description": "Walk ifName and ifPhysAddress in each context to name the interface an entry was learned on and to drop the router's own interface addresses. One extra small walk per VPRN.",
        },
        {
            "key": "report_routers",
            "label": "Report the routers as assets",
            "type": "bool",
            "required": False,
            "default": True,
            "description": "Also import one asset per router with its system name, SR OS version and the list of VPRNs that were read.",
        },
        {
            "key": "scope",
            "label": "Asset id scope",
            "type": "string",
            "required": False,
            "default": "default",
            "description": "Namespace for the asset ids this integration emits. Only change it when running several copies against unrelated networks.",
        },
        {
            "key": "max_repetitions",
            "label": "GETBULK max-repetitions",
            "type": "int",
            "required": False,
            "default": 25,
            "min": 1,
            "max": 200,
            "description": "Rows requested per GETBULK. SR OS answers with as many as fit its configured SNMP packet size (1500 bytes by default), so values above 40 rarely help.",
        },
        {
            "key": "max_addresses_per_mac",
            "label": "Addresses per MAC before an entry is treated as shared",
            "type": "int",
            "required": False,
            "default": 32,
            "min": 1,
            "max": 1024,
            "description": "A MAC seen with more addresses than this across all contexts is a gateway, proxy-ARP or anycast address rather than one host, and is skipped.",
        },
        {
            "key": "timeout",
            "label": "SNMP timeout (seconds)",
            "type": "int",
            "required": False,
            "default": 5,
            "min": 1,
            "max": 60,
        },
        {
            "key": "retries",
            "label": "SNMP retries",
            "type": "int",
            "required": False,
            "default": 2,
            "min": 0,
            "max": 10,
        },
    ],
}

load("runzero.types", "ImportAsset", "to_custom_attributes")
load("socket", "udp")
load("net", "network_interface", "mac_key", "routable_ip", "clean_hostnames", "ip_address", "resolve")
load("kwargs", "require", "get_string", "get_int", "get_bool")
load("crypto", "md5", "sha1", "sha256", "hmac")
load("hex", hex_decode="decode")
load("time", "now")
load("runzero.progress", progress_report="report")

VENDOR = "sros-vprn-arp"
ATTR_PREFIX = "sros"
ATTR_SEPARATOR = "_"

# Standard MIB-2 objects. The IP-MIB tables are read in each VPRN's SNMP
# context, which is how SR OS scopes them to one routing instance.
OID_SYS_DESCR = "1.3.6.1.2.1.1.1.0"
OID_SYS_OBJECT_ID = "1.3.6.1.2.1.1.2.0"
OID_SYS_NAME = "1.3.6.1.2.1.1.5.0"
OID_IF_DESCR = "1.3.6.1.2.1.2.2.1.2"
OID_IF_PHYS_ADDRESS = "1.3.6.1.2.1.2.2.1.6"
OID_IF_NAME = "1.3.6.1.2.1.31.1.1.1.1"
OID_NET_TO_PHYSICAL_PHYS = "1.3.6.1.2.1.4.35.1.4"
OID_NET_TO_PHYSICAL_TYPE = "1.3.6.1.2.1.4.35.1.6"
OID_NET_TO_MEDIA_PHYS = "1.3.6.1.2.1.4.22.1.2"
OID_NET_TO_MEDIA_TYPE = "1.3.6.1.2.1.4.22.1.4"

# TIMETRA-VRTR-MIB vRtrConfTable, one row per virtual router, read from the
# system (default) context. vRtrServiceId is the VPRN service id, and the SNMP
# context that exposes that VPRN is named "vprn<service id>".
OID_VRTR_NAME = "1.3.6.1.4.1.6527.3.1.2.3.1.1.4"
OID_VRTR_TYPE = "1.3.6.1.4.1.6527.3.1.2.3.1.1.28"
OID_VRTR_SERVICE_ID = "1.3.6.1.4.1.6527.3.1.2.3.1.1.29"
VRTR_TYPE_BASE = 1
VRTR_TYPE_VPRN = 2

# USM and SNMPv3 report counters (RFC 3414, RFC 3412).
REPORT_UNSUPPORTED_LEVEL = "1.3.6.1.6.3.15.1.1.1.0"
REPORT_NOT_IN_TIME_WINDOW = "1.3.6.1.6.3.15.1.1.2.0"
REPORT_UNKNOWN_USER = "1.3.6.1.6.3.15.1.1.3.0"
REPORT_UNKNOWN_ENGINE = "1.3.6.1.6.3.15.1.1.4.0"
REPORT_WRONG_DIGEST = "1.3.6.1.6.3.15.1.1.5.0"
REPORT_DECRYPTION_ERROR = "1.3.6.1.6.3.15.1.1.6.0"
REPORT_UNKNOWN_CONTEXT = "1.3.6.1.6.3.12.1.5.0"

# BER tags.
TAG_INTEGER = 0x02
TAG_OCTET_STRING = 0x04
TAG_NULL = 0x05
TAG_OID = 0x06
TAG_SEQUENCE = 0x30
TAG_IPADDRESS = 0x40
TAG_COUNTER32 = 0x41
TAG_GAUGE32 = 0x42
TAG_TIMETICKS = 0x43
TAG_OPAQUE = 0x44
TAG_COUNTER64 = 0x46
TAG_NO_SUCH_OBJECT = 0x80
TAG_NO_SUCH_INSTANCE = 0x81
TAG_END_OF_MIB_VIEW = 0x82
PDU_GET = 0xA0
PDU_RESPONSE = 0xA2
PDU_GET_BULK = 0xA5
PDU_REPORT = 0xA8

SNMP_ERR_TOO_BIG = 1

MSG_FLAG_AUTH = 0x01
MSG_FLAG_REPORTABLE = 0x04
MSG_MAX_SIZE = 65507
USM_SECURITY_MODEL = 3
RECV_BUFFER = 65536
M32 = 0xffffffff

# ipNetToPhysicalType / ipNetToMediaType.
ENTRY_TYPES = {1: "other", 2: "invalid", 3: "dynamic", 4: "static", 5: "local"}

# Authentication protocol table: digest size, HMAC truncation (RFC 3414 and
# RFC 7860) and the native hash used for the 1 MiB password expansion.
AUTH_PROTOCOLS = {
    "md5": {"digest": 16, "mac": 12, "hmac": "md5"},
    "sha1": {"digest": 20, "mac": 12, "hmac": "sha1"},
    "sha256": {"digest": 32, "mac": 24, "hmac": "sha256"},
}

MD5_S = [7, 12, 17, 22] * 4 + [5, 9, 14, 20] * 4 + [4, 11, 16, 23] * 4 + [6, 10, 15, 21] * 4
MD5_K = [
    0xd76aa478, 0xe8c7b756, 0x242070db, 0xc1bdceee, 0xf57c0faf, 0x4787c62a, 0xa8304613, 0xfd469501,
    0x698098d8, 0x8b44f7af, 0xffff5bb1, 0x895cd7be, 0x6b901122, 0xfd987193, 0xa679438e, 0x49b40821,
    0xf61e2562, 0xc040b340, 0x265e5a51, 0xe9b6c7aa, 0xd62f105d, 0x02441453, 0xd8a1e681, 0xe7d3fbc8,
    0x21e1cde6, 0xc33707d6, 0xf4d50d87, 0x455a14ed, 0xa9e3e905, 0xfcefa3f8, 0x676f02d9, 0x8d2a4c8a,
    0xfffa3942, 0x8771f681, 0x6d9d6122, 0xfde5380c, 0xa4beea44, 0x4bdecfa9, 0xf6bb4b60, 0xbebfbc70,
    0x289b7ec6, 0xeaa127fa, 0xd4ef3085, 0x04881d05, 0xd9d4d039, 0xe6db99e5, 0x1fa27cf8, 0xc4ac5665,
    0xf4292244, 0x432aff97, 0xab9423a7, 0xfc93a039, 0x655b59c3, 0x8f0ccc92, 0xffeff47d, 0x85845dd1,
    0x6fa87e4f, 0xfe2ce6e0, 0xa3014314, 0x4e0811a1, 0xf7537e82, 0xbd3af235, 0x2ad7d2bb, 0xeb86d391,
]
SHA256_K = [
    0x428a2f98, 0x71374491, 0xb5c0fbcf, 0xe9b5dba5, 0x3956c25b, 0x59f111f1, 0x923f82a4, 0xab1c5ed5,
    0xd807aa98, 0x12835b01, 0x243185be, 0x550c7dc3, 0x72be5d74, 0x80deb1fe, 0x9bdc06a7, 0xc19bf174,
    0xe49b69c1, 0xefbe4786, 0x0fc19dc6, 0x240ca1cc, 0x2de92c6f, 0x4a7484aa, 0x5cb0a9dc, 0x76f988da,
    0x983e5152, 0xa831c66d, 0xb00327c8, 0xbf597fc7, 0xc6e00bf3, 0xd5a79147, 0x06ca6351, 0x14292967,
    0x27b70a85, 0x2e1b2138, 0x4d2c6dfc, 0x53380d13, 0x650a7354, 0x766a0abb, 0x81c2c92e, 0x92722c85,
    0xa2bfe8a1, 0xa81a664b, 0xc24b8b70, 0xc76c51a3, 0xd192e819, 0xd6990624, 0xf40e3585, 0x106aa070,
    0x19a4c116, 0x1e376c08, 0x2748774c, 0x34b0bcb5, 0x391c0cb3, 0x4ed8aa4a, 0x5b9cca4f, 0x682e6ff3,
    0x748f82ee, 0x78a5636f, 0x84c87814, 0x8cc70208, 0x90befffa, 0xa4506ceb, 0xbef9a3f7, 0xc67178f2,
]


# ---------------------------------------------------------------------------
# Byte helpers. Everything on the wire is handled as lists of ints: the
# runtime's bytes value cannot be concatenated and str() of a bytes value
# re-encodes anything above 0x7f, so lists are the only lossless form.
# ---------------------------------------------------------------------------

def to_ints(value):
    """Return value as a list of byte values. Accepts bytes, str and lists."""
    if type(value) == "bytes":
        return list(value.elems())
    if type(value) == "string":
        return list(value.elem_ords())
    return list(value)

def hex2(value):
    """Two digit lowercase hex. The runtime's % operator has no width flags."""
    return ("0" + "%x" % value)[-2:]

def ints_to_hex(values):
    return "".join([hex2(v) for v in values])

def hex_to_ints(text):
    return to_ints(hex_decode(text))

def ints_to_text(values):
    """Decode a DisplayString, dropping bytes that are not printable ASCII."""
    out = []
    for v in values:
        if v >= 0x20 and v < 0x7f:
            out.append(chr(v))
    return "".join(out).strip()

def ints_to_mac(values):
    if len(values) != 6:
        return ""
    return ":".join([hex2(v) for v in values])


# ---------------------------------------------------------------------------
# Pure Starlark digests, used only to localize the authentication key
# (RFC 3414 A.2). Ku = H(password expanded to 1 MiB) is computed natively, but
# Kul = H(Ku || engineID || Ku) hashes raw bytes and the native hash builtins
# only accept text. Per-packet HMACs use the native hmac() builtin.
# ---------------------------------------------------------------------------

def _rotl32(x, n):
    return ((x << n) | (x >> (32 - n))) & M32

def _rotr32(x, n):
    return ((x >> n) | (x << (32 - n))) & M32

def _md_pad(msg, big_endian):
    data = list(msg) + [0x80]
    for _ in range(64):
        if len(data) % 64 == 56:
            break
        data.append(0)
    bits = len(msg) * 8
    if big_endian:
        return data + [(bits >> (8 * (7 - i))) & 0xff for i in range(8)]
    return data + [(bits >> (8 * i)) & 0xff for i in range(8)]

def digest_md5(msg):
    data = _md_pad(msg, False)
    a0, b0, c0, d0 = 0x67452301, 0xefcdab89, 0x98badcfe, 0x10325476
    for off in range(0, len(data), 64):
        m = [data[off + 4 * i] | (data[off + 4 * i + 1] << 8) | (data[off + 4 * i + 2] << 16) | (data[off + 4 * i + 3] << 24) for i in range(16)]
        a, b, c, d = a0, b0, c0, d0
        for i in range(64):
            if i < 16:
                f = (b & c) | ((b ^ M32) & d)
                g = i
            elif i < 32:
                f = (d & b) | ((d ^ M32) & c)
                g = (5 * i + 1) % 16
            elif i < 48:
                f = b ^ c ^ d
                g = (3 * i + 5) % 16
            else:
                f = c ^ (b | (d ^ M32))
                g = (7 * i) % 16
            f = (f + a + MD5_K[i] + m[g]) & M32
            a = d
            d = c
            c = b
            b = (b + _rotl32(f, MD5_S[i])) & M32
        a0 = (a0 + a) & M32
        b0 = (b0 + b) & M32
        c0 = (c0 + c) & M32
        d0 = (d0 + d) & M32
    out = []
    for v in [a0, b0, c0, d0]:
        out += [v & 0xff, (v >> 8) & 0xff, (v >> 16) & 0xff, (v >> 24) & 0xff]
    return out

def digest_sha1(msg):
    data = _md_pad(msg, True)
    h = [0x67452301, 0xEFCDAB89, 0x98BADCFE, 0x10325476, 0xC3D2E1F0]
    for off in range(0, len(data), 64):
        w = [(data[off + 4 * i] << 24) | (data[off + 4 * i + 1] << 16) | (data[off + 4 * i + 2] << 8) | data[off + 4 * i + 3] for i in range(16)]
        for i in range(16, 80):
            w.append(_rotl32(w[i - 3] ^ w[i - 8] ^ w[i - 14] ^ w[i - 16], 1))
        a, b, c, d, e = h[0], h[1], h[2], h[3], h[4]
        for i in range(80):
            if i < 20:
                f = (b & c) | ((b ^ M32) & d)
                k = 0x5A827999
            elif i < 40:
                f = b ^ c ^ d
                k = 0x6ED9EBA1
            elif i < 60:
                f = (b & c) | (b & d) | (c & d)
                k = 0x8F1BBCDC
            else:
                f = b ^ c ^ d
                k = 0xCA62C1D6
            temp = (_rotl32(a, 5) + f + e + k + w[i]) & M32
            e = d
            d = c
            c = _rotl32(b, 30)
            b = a
            a = temp
        h = [(h[0] + a) & M32, (h[1] + b) & M32, (h[2] + c) & M32, (h[3] + d) & M32, (h[4] + e) & M32]
    out = []
    for v in h:
        out += [(v >> 24) & 0xff, (v >> 16) & 0xff, (v >> 8) & 0xff, v & 0xff]
    return out

def digest_sha256(msg):
    data = _md_pad(msg, True)
    h = [0x6a09e667, 0xbb67ae85, 0x3c6ef372, 0xa54ff53a, 0x510e527f, 0x9b05688c, 0x1f83d9ab, 0x5be0cd19]
    for off in range(0, len(data), 64):
        w = [(data[off + 4 * i] << 24) | (data[off + 4 * i + 1] << 16) | (data[off + 4 * i + 2] << 8) | data[off + 4 * i + 3] for i in range(16)]
        for i in range(16, 64):
            s0 = _rotr32(w[i - 15], 7) ^ _rotr32(w[i - 15], 18) ^ (w[i - 15] >> 3)
            s1 = _rotr32(w[i - 2], 17) ^ _rotr32(w[i - 2], 19) ^ (w[i - 2] >> 10)
            w.append((w[i - 16] + s0 + w[i - 7] + s1) & M32)
        a, b, c, d, e, f, g, hh = h[0], h[1], h[2], h[3], h[4], h[5], h[6], h[7]
        for i in range(64):
            e1 = _rotr32(e, 6) ^ _rotr32(e, 11) ^ _rotr32(e, 25)
            ch = (e & f) ^ ((e ^ M32) & g)
            t1 = (hh + e1 + ch + SHA256_K[i] + w[i]) & M32
            e0 = _rotr32(a, 2) ^ _rotr32(a, 13) ^ _rotr32(a, 22)
            maj = (a & b) ^ (a & c) ^ (b & c)
            t2 = (e0 + maj) & M32
            hh = g
            g = f
            f = e
            e = (d + t1) & M32
            d = c
            c = b
            b = a
            a = (t1 + t2) & M32
        h = [(h[0] + a) & M32, (h[1] + b) & M32, (h[2] + c) & M32, (h[3] + d) & M32,
             (h[4] + e) & M32, (h[5] + f) & M32, (h[6] + g) & M32, (h[7] + hh) & M32]
    out = []
    for v in h:
        out += [(v >> 24) & 0xff, (v >> 16) & 0xff, (v >> 8) & 0xff, v & 0xff]
    return out

def digest_native_hex(protocol, text):
    if protocol == "md5":
        return md5(text)
    if protocol == "sha256":
        return sha256(text)
    return sha1(text)

def digest_pure(protocol, values):
    if protocol == "md5":
        return digest_md5(values)
    if protocol == "sha256":
        return digest_sha256(values)
    return digest_sha1(values)

def localize_key(protocol, password, engine_id):
    """RFC 3414 A.2: Ku from the 1 MiB password expansion, then Kul bound to
    the authoritative engine. Returns the localized key as bytes."""
    expanded = (password * (1048576 // len(password) + 1))[:1048576]
    ku = hex_to_ints(digest_native_hex(protocol, expanded))
    kul = digest_pure(protocol, ku + list(engine_id) + ku)
    return bytes(kul)


# ---------------------------------------------------------------------------
# BER encoding (lists of ints in, list of ints out).
# ---------------------------------------------------------------------------

def ber_length(n):
    if n < 0x80:
        return [n]
    out = []
    for _ in range(8):
        if n == 0:
            break
        out.insert(0, n & 0xff)
        n = n >> 8
    return [0x80 | len(out)] + out

def ber_tlv(tag, body):
    return [tag] + ber_length(len(body)) + body

def ber_int(value):
    if value == 0:
        return [TAG_INTEGER, 1, 0]
    out = []
    if value > 0:
        n = value
        for _ in range(16):
            if n == 0:
                break
            out.insert(0, n & 0xff)
            n = n >> 8
        if out[0] & 0x80:
            out.insert(0, 0)
    else:
        size = 1
        for _ in range(16):
            if value >= -(1 << (8 * size - 1)):
                break
            size += 1
        n = (1 << (8 * size)) + value
        for _ in range(size):
            out.insert(0, n & 0xff)
            n = n >> 8
    return ber_tlv(TAG_INTEGER, out)

def ber_octets(value):
    return ber_tlv(TAG_OCTET_STRING, to_ints(value))

def ber_null():
    return [TAG_NULL, 0]

def ber_seq(body):
    return ber_tlv(TAG_SEQUENCE, body)

def oid_parts(oid):
    if type(oid) == "list":
        return list(oid)
    return [int(p) for p in oid.split(".") if p != ""]

def oid_text(parts):
    return ".".join([str(p) for p in parts])

def _base128(n):
    out = [n & 0x7f]
    n = n >> 7
    for _ in range(10):
        if n == 0:
            break
        out.insert(0, 0x80 | (n & 0x7f))
        n = n >> 7
    return out

def ber_oid(oid):
    parts = oid_parts(oid)
    if len(parts) < 2:
        parts = parts + [0] * (2 - len(parts))
    body = _base128(40 * parts[0] + parts[1])
    for sub in parts[2:]:
        body += _base128(sub)
    return ber_tlv(TAG_OID, body)

def ber_varbinds(oids):
    body = []
    for oid in oids:
        body += ber_seq(ber_oid(oid) + ber_null())
    return ber_seq(body)

def pdu_get(request_id, oids):
    return ber_tlv(PDU_GET, ber_int(request_id) + ber_int(0) + ber_int(0) + ber_varbinds(oids))

def pdu_get_bulk(request_id, max_repetitions, oids):
    return ber_tlv(PDU_GET_BULK, ber_int(request_id) + ber_int(0) + ber_int(max_repetitions) + ber_varbinds(oids))


# ---------------------------------------------------------------------------
# BER decoding over a list of ints.
# ---------------------------------------------------------------------------

def ber_read(data, pos, end):
    """Read one TLV header. Returns (tag, value_start, value_end) or None."""
    if pos + 2 > end:
        return None
    tag = data[pos]
    length = data[pos + 1]
    header = 2
    if length & 0x80:
        count = length & 0x7f
        if count == 0 or count > 4 or pos + 2 + count > end:
            return None
        length = 0
        for i in range(count):
            length = (length << 8) | data[pos + 2 + i]
        header = 2 + count
    start = pos + header
    stop = start + length
    if stop > end:
        return None
    return (tag, start, stop)

def ber_read_int(data, start, stop):
    if start >= stop:
        return 0
    value = 0
    for i in range(start, stop):
        value = (value << 8) | data[i]
    if data[start] & 0x80:
        value -= 1 << (8 * (stop - start))
    return value

def ber_read_uint(data, start, stop):
    value = 0
    for i in range(start, stop):
        value = (value << 8) | data[i]
    return value

def ber_read_oid(data, start, stop):
    subids = []
    n = 0
    for i in range(start, stop):
        n = (n << 7) | (data[i] & 0x7f)
        if not (data[i] & 0x80):
            subids.append(n)
            n = 0
    if not subids:
        return []
    first = subids[0]
    if first < 40:
        head = [0, first]
    elif first < 80:
        head = [1, first - 40]
    else:
        head = [2, first - 80]
    return head + subids[1:]

def ber_read_value(data, tag, start, stop):
    """Decode a varbind value by tag. Octet strings come back as int lists."""
    if tag == TAG_INTEGER:
        return ber_read_int(data, start, stop)
    if tag in (TAG_COUNTER32, TAG_GAUGE32, TAG_TIMETICKS, TAG_COUNTER64):
        return ber_read_uint(data, start, stop)
    if tag == TAG_OID:
        return oid_text(ber_read_oid(data, start, stop))
    if tag in (TAG_OCTET_STRING, TAG_IPADDRESS, TAG_OPAQUE):
        return data[start:stop]
    return None

def parse_v3_message(raw):
    """Parse an SNMPv3 message with a plaintext scoped PDU.

    Returns (message dict, error string). The dict carries the header, the USM
    parameters, the offset of the authentication parameters inside the raw
    message (needed to verify the HMAC), and the decoded PDU.
    """
    data = to_ints(raw)
    end = len(data)
    outer = ber_read(data, 0, end)
    if outer == None or outer[0] != TAG_SEQUENCE:
        return None, "not a BER sequence"
    pos, end = outer[1], outer[2]

    t = ber_read(data, pos, end)
    if t == None or t[0] != TAG_INTEGER:
        return None, "missing version"
    version = ber_read_int(data, t[1], t[2])
    if version != 3:
        return None, "unexpected SNMP version {}".format(version)
    pos = t[2]

    hdr = ber_read(data, pos, end)
    if hdr == None or hdr[0] != TAG_SEQUENCE:
        return None, "missing header"
    msg = {}
    hpos = hdr[1]
    fields = []
    for _ in range(4):
        f = ber_read(data, hpos, hdr[2])
        if f == None:
            return None, "truncated header"
        fields.append(f)
        hpos = f[2]
    msg["msg_id"] = ber_read_int(data, fields[0][1], fields[0][2])
    msg["max_size"] = ber_read_int(data, fields[1][1], fields[1][2])
    msg["flags"] = data[fields[2][1]] if fields[2][2] > fields[2][1] else 0
    msg["security_model"] = ber_read_int(data, fields[3][1], fields[3][2])
    pos = hdr[2]

    sec = ber_read(data, pos, end)
    if sec == None or sec[0] != TAG_OCTET_STRING:
        return None, "missing security parameters"
    usm = ber_read(data, sec[1], sec[2])
    if usm == None or usm[0] != TAG_SEQUENCE:
        return None, "malformed USM parameters"
    upos = usm[1]
    ufields = []
    for _ in range(6):
        f = ber_read(data, upos, usm[2])
        if f == None:
            return None, "truncated USM parameters"
        ufields.append(f)
        upos = f[2]
    msg["engine_id"] = data[ufields[0][1]:ufields[0][2]]
    msg["engine_boots"] = ber_read_int(data, ufields[1][1], ufields[1][2])
    msg["engine_time"] = ber_read_int(data, ufields[2][1], ufields[2][2])
    msg["user"] = data[ufields[3][1]:ufields[3][2]]
    msg["auth_params"] = data[ufields[4][1]:ufields[4][2]]
    msg["auth_offset"] = ufields[4][1]
    pos = sec[2]

    scoped = ber_read(data, pos, end)
    if scoped == None:
        return None, "missing scoped PDU"
    if scoped[0] != TAG_SEQUENCE:
        return None, "scoped PDU is encrypted; this integration only supports authNoPriv"
    spos = scoped[1]
    ce = ber_read(data, spos, scoped[2])
    if ce == None:
        return None, "missing context engine id"
    msg["context_engine_id"] = data[ce[1]:ce[2]]
    cn = ber_read(data, ce[2], scoped[2])
    if cn == None:
        return None, "missing context name"
    msg["context_name"] = ints_to_text(data[cn[1]:cn[2]])
    pdu = ber_read(data, cn[2], scoped[2])
    if pdu == None:
        return None, "missing PDU"
    msg["pdu_type"] = pdu[0]
    ppos = pdu[1]
    pfields = []
    for _ in range(3):
        f = ber_read(data, ppos, pdu[2])
        if f == None:
            return None, "truncated PDU"
        pfields.append(f)
        ppos = f[2]
    msg["request_id"] = ber_read_int(data, pfields[0][1], pfields[0][2])
    msg["error_status"] = ber_read_int(data, pfields[1][1], pfields[1][2])
    msg["error_index"] = ber_read_int(data, pfields[2][1], pfields[2][2])
    vbl = ber_read(data, ppos, pdu[2])
    varbinds = []
    if vbl != None and vbl[0] == TAG_SEQUENCE:
        vpos = vbl[1]
        for _ in range(100000):
            if vpos >= vbl[2]:
                break
            vb = ber_read(data, vpos, vbl[2])
            if vb == None or vb[0] != TAG_SEQUENCE:
                break
            name = ber_read(data, vb[1], vb[2])
            if name == None or name[0] != TAG_OID:
                break
            val = ber_read(data, name[2], vb[2])
            if val == None:
                break
            varbinds.append((ber_read_oid(data, name[1], name[2]), val[0], ber_read_value(data, val[0], val[1], val[2])))
            vpos = vb[2]
    msg["varbinds"] = varbinds
    msg["raw"] = data
    return msg, None


# ---------------------------------------------------------------------------
# SNMPv3 USM session (authNoPriv).
# ---------------------------------------------------------------------------

def new_session(host, port, cfg):
    seed = (now().unix * 7919) % 0x7fff0000
    return {
        "host": host,
        "port": port,
        "label": "{}:{}".format(host, port),
        "sock": None,
        "timeout": cfg["timeout"],
        "retries": cfg["retries"],
        "max_repetitions": cfg["max_repetitions"],
        "user": to_ints(cfg["username"]),
        "auth_protocol": cfg["auth_protocol"],
        "auth_password": cfg["auth_password"],
        "auth_key": None,
        "auth_len": AUTH_PROTOCOLS[cfg["auth_protocol"]]["mac"],
        "engine_id": [],
        "engine_boots": 0,
        "engine_time": 0,
        "synced_at": now().unix,
        "msg_id": seed,
        "request_id": seed + 1000,
        "requests": 0,
        "timeouts": 0,
    }

def next_msg_id(sess):
    sess["msg_id"] = (sess["msg_id"] + 1) % 0x7fffffff
    if sess["msg_id"] == 0:
        sess["msg_id"] = 1
    return sess["msg_id"]

def next_request_id(sess):
    sess["request_id"] = (sess["request_id"] + 1) % 0x7fffffff
    if sess["request_id"] == 0:
        sess["request_id"] = 1
    return sess["request_id"]

def engine_time_now(sess):
    return sess["engine_time"] + (now().unix - sess["synced_at"])

def compute_mac(sess, message):
    digest = hmac(AUTH_PROTOCOLS[sess["auth_protocol"]]["hmac"], sess["auth_key"], bytes(message), output="bytes")
    return to_ints(digest)[:sess["auth_len"]]

def build_v3_message(sess, msg_id, pdu, authenticated, context):
    """Serialize one SNMPv3 message. With authentication the HMAC is computed
    over the whole message with zeroed authentication parameters and then
    spliced into place; the offset is known from the encoding itself."""
    flags = MSG_FLAG_REPORTABLE
    if authenticated:
        flags = flags | MSG_FLAG_AUTH
    header = ber_seq(ber_int(msg_id) + ber_int(MSG_MAX_SIZE) + ber_octets([flags]) + ber_int(USM_SECURITY_MODEL))
    engine_id = sess["engine_id"] if authenticated else []
    user = sess["user"] if authenticated else []
    boots = sess["engine_boots"] if authenticated else 0
    etime = engine_time_now(sess) if authenticated else 0
    auth_len = sess["auth_len"] if authenticated else 0
    usm_head = ber_octets(engine_id) + ber_int(boots) + ber_int(etime) + ber_octets(user)
    usm_body = usm_head + ber_tlv(TAG_OCTET_STRING, [0] * auth_len) + ber_octets([])
    usm_seq = ber_seq(usm_body)
    security = ber_octets(usm_seq)
    scoped = ber_seq(ber_octets(engine_id) + ber_octets(context) + pdu)
    body = ber_int(3) + header + security + scoped
    message = ber_seq(body)
    if not authenticated:
        return bytes(message)
    offset = (1 + len(ber_length(len(body))) + len(ber_int(3)) + len(header) +
              1 + len(ber_length(len(usm_seq))) +
              1 + len(ber_length(len(usm_body))) +
              len(usm_head) + 2)
    mac = compute_mac(sess, message)
    return bytes(message[:offset] + mac + message[offset + auth_len:])

def verify_v3_message(sess, msg):
    data = msg["raw"]
    off = msg["auth_offset"]
    n = sess["auth_len"]
    if len(msg["auth_params"]) != n:
        return False
    zeroed = data[:off] + [0] * n + data[off + n:]
    return compute_mac(sess, zeroed) == msg["auth_params"]

def report_oid(msg):
    if msg["pdu_type"] != PDU_REPORT or not msg["varbinds"]:
        return ""
    return oid_text(msg["varbinds"][0][0])

def snmp_exchange(sess, pdu, authenticated, context):
    """Send one PDU and return the parsed reply, retrying on silence.

    Returns (message, error). Replies that do not match the outstanding msgID
    are stale retransmissions and are skipped. Authenticated data replies must
    carry a valid HMAC; only Report PDUs are accepted unauthenticated, which is
    how the agent answers engine discovery and a wrong digest.
    """
    sock = sess["sock"]
    last_error = "no response"
    for attempt in range(sess["retries"] + 1):
        msg_id = next_msg_id(sess)
        wire = build_v3_message(sess, msg_id, pdu, authenticated, context)
        sock.send(wire)
        sess["requests"] += 1
        for _ in range(8):
            raw = sock.recv(max=RECV_BUFFER, timeout=sess["timeout"])
            if len(raw) == 0:
                last_error = "no response after {} attempt(s)".format(attempt + 1)
                sess["timeouts"] += 1
                break
            msg, err = parse_v3_message(raw)
            if err != None:
                last_error = "unparseable reply: {}".format(err)
                continue
            if msg["msg_id"] != msg_id:
                continue
            if msg["flags"] & MSG_FLAG_AUTH:
                if sess["auth_key"] == None or not verify_v3_message(sess, msg):
                    return None, "reply failed HMAC verification"
            elif authenticated and msg["pdu_type"] != PDU_REPORT:
                return None, "unauthenticated data reply rejected"
            return msg, None
    return None, last_error

def describe_report(oid):
    if oid == REPORT_UNKNOWN_USER:
        return "unknown SNMPv3 user (usmStatsUnknownUserNames)"
    if oid == REPORT_WRONG_DIGEST:
        return "authentication failed, wrong password or protocol (usmStatsWrongDigests)"
    if oid == REPORT_UNSUPPORTED_LEVEL:
        return "the user does not allow auth-no-priv (usmStatsUnsupportedSecLevels)"
    if oid == REPORT_UNKNOWN_ENGINE:
        return "engine id rejected (usmStatsUnknownEngineIDs)"
    if oid == REPORT_UNKNOWN_CONTEXT:
        return "unknown context (snmpUnknownContexts)"
    if oid == REPORT_DECRYPTION_ERROR:
        return "decryption error reported (usmStatsDecryptionErrors)"
    if oid == REPORT_NOT_IN_TIME_WINDOW:
        return "engine time out of window (usmStatsNotInTimeWindows)"
    return "report {}".format(oid)

def snmp_request(sess, context, oids, bulk, max_repetitions=0):
    """Issue a GET or GETBULK with time-window resync and tooBig backoff.

    Returns (message, error) where a Report PDU is surfaced as an error
    string, except for a recoverable time window report which is retried once
    after adopting the agent's clock.
    """
    resynced = False
    reps = max_repetitions
    for _ in range(6):
        request_id = next_request_id(sess)
        if bulk:
            pdu = pdu_get_bulk(request_id, reps, oids)
        else:
            pdu = pdu_get(request_id, oids)
        msg, err = snmp_exchange(sess, pdu, True, context)
        if err != None:
            return None, err
        if msg["pdu_type"] == PDU_REPORT:
            oid = report_oid(msg)
            if oid == REPORT_NOT_IN_TIME_WINDOW and not resynced:
                sess["engine_boots"] = msg["engine_boots"]
                sess["engine_time"] = msg["engine_time"]
                sess["synced_at"] = now().unix
                resynced = True
                continue
            return None, describe_report(oid)
        if msg["pdu_type"] != PDU_RESPONSE:
            return None, "unexpected PDU type 0x" + hex2(msg["pdu_type"])
        if msg["request_id"] != request_id:
            return None, "request id mismatch"
        if msg["error_status"] == SNMP_ERR_TOO_BIG and bulk and reps > 1:
            reps = max(1, reps // 2)
            continue
        if msg["error_status"] != 0:
            return None, "snmp error status {} at index {}".format(msg["error_status"], msg["error_index"])
        return msg, None
    return None, "gave up after repeated retries"

def snmp_discover(sess):
    """Engine discovery (RFC 3414 4): an unauthenticated request with an empty
    engine id draws a usmStatsUnknownEngineIDs report carrying the agent's
    engine id, boots and time."""
    request_id = next_request_id(sess)
    msg, err = snmp_exchange(sess, pdu_get(request_id, []), False, "")
    if err != None:
        return err
    if not msg["engine_id"]:
        return "discovery reply carried no engine id"
    sess["engine_id"] = msg["engine_id"]
    sess["engine_boots"] = msg["engine_boots"]
    sess["engine_time"] = msg["engine_time"]
    sess["synced_at"] = now().unix
    sess["auth_key"] = localize_key(sess["auth_protocol"], sess["auth_password"], sess["engine_id"])
    return None

def snmp_get(sess, context, oids):
    """GET a list of scalars. Returns (dict oid -> (tag, value), error)."""
    msg, err = snmp_request(sess, context, oids, False)
    if err != None:
        return None, err
    out = {}
    for oid, tag, value in msg["varbinds"]:
        out[oid_text(oid)] = (tag, value)
    return out, None

def oid_has_prefix(oid, base):
    if len(oid) <= len(base):
        return False
    for i in range(len(base)):
        if oid[i] != base[i]:
            return False
    return True

def oid_greater(a, b):
    n = min(len(a), len(b))
    for i in range(n):
        if a[i] != b[i]:
            return a[i] > b[i]
    return len(a) > len(b)

def snmp_walk(sess, context, columns, label):
    """Walk one or more columns of the same table with GETBULK.

    Returns ({index suffix: [(tag, value) per column or None]}, [suffixes in
    order], error). Columns advance in lockstep, one varbind per column per
    row, so a two column walk costs the same round trips as one. A column ends
    at endOfMibView or when the agent steps outside its subtree; a trailing
    partial row (the agent trimmed the reply to its packet size) is refetched.
    """
    bases = [oid_parts(c) for c in columns]
    cursors = [list(b) for b in bases]
    finished = [False for _ in columns]
    rows = {}
    order = []
    p = pager("walk {} {}".format(context or "base", label))
    while p.next():
        active = [i for i in range(len(columns)) if not finished[i]]
        if not active:
            break
        msg, err = snmp_request(sess, context, [cursors[i] for i in active], True, sess["max_repetitions"])
        if err != None:
            return None, None, err
        varbinds = msg["varbinds"]
        ncols = len(active)
        nrows = len(varbinds) // ncols
        if nrows == 0:
            break
        progressed = False
        for r in range(nrows):
            for j in range(ncols):
                i = active[j]
                if finished[i]:
                    continue
                oid, tag, value = varbinds[r * ncols + j]
                if tag == TAG_END_OF_MIB_VIEW or tag == TAG_NO_SUCH_OBJECT or tag == TAG_NO_SUCH_INSTANCE:
                    finished[i] = True
                    continue
                if not oid_has_prefix(oid, bases[i]) or not oid_greater(oid, cursors[i]):
                    finished[i] = True
                    continue
                cursors[i] = oid
                progressed = True
                suffix = oid_text(oid[len(bases[i]):])
                if suffix not in rows:
                    rows[suffix] = [None for _ in columns]
                    order.append(suffix)
                rows[suffix][i] = (tag, value)
        if not progressed:
            break
    return rows, order, None


# ---------------------------------------------------------------------------
# SR OS collection.
# ---------------------------------------------------------------------------

def parse_hosts(text, default_port):
    """Split the hosts textarea into (host, port) pairs, de-duplicated."""
    out = []
    seen = {}
    for raw in text.replace("\n", ",").replace(";", ",").replace(" ", ",").split(","):
        entry = raw.strip()
        if not entry or entry.startswith("#"):
            continue
        host = entry
        port = default_port
        if entry.startswith("["):
            close = entry.find("]")
            if close > 0:
                host = entry[1:close]
                rest = entry[close + 1:]
                if rest.startswith(":") and rest[1:].isdigit():
                    port = int(rest[1:])
        elif entry.count(":") == 1:
            name, _, p = entry.partition(":")
            if p.isdigit():
                host = name
                port = int(p)
        key = "{}:{}".format(host, port)
        if key in seen:
            continue
        seen[key] = True
        out.append((host, port))
    return out

def parse_vprn_ids(text):
    ids = []
    for raw in text.replace("\n", ",").replace(" ", ",").split(","):
        entry = raw.strip()
        if entry.isdigit():
            ids.append(int(entry))
    return ids

def sros_version(sys_descr):
    """'TiMOS-C-22.10.R1 cpm/hops64 ...' -> '22.10.R1'."""
    for token in sys_descr.split(" "):
        if token.startswith("TiMOS-"):
            parts = token.split("-")
            return parts[-1]
    return ""

def discover_vprns(sess):
    """Read vRtrConfTable from the system context.

    Returns ([{"id", "name", "type", "service_id"}], error). The Base router
    is type 1 with service id 0; VPRNs are type 2 and their SNMP context is
    "vprn<service id>".
    """
    rows, order, err = snmp_walk(sess, "", [OID_VRTR_NAME, OID_VRTR_TYPE, OID_VRTR_SERVICE_ID], "vRtrConfTable")
    if err != None:
        return None, err
    routers = []
    for suffix in order:
        name_v, type_v, svc_v = rows[suffix]
        if type_v == None:
            continue
        routers.append({
            "id": suffix,
            "name": ints_to_text(name_v[1]) if name_v != None and type(name_v[1]) == "list" else "",
            "type": type_v[1],
            "service_id": svc_v[1] if svc_v != None and type(svc_v[1]) == "int" else 0,
        })
    return routers, None

def walk_interfaces(sess, context):
    """ifName (ifDescr as fallback) and ifPhysAddress for one context.

    Returns ({ifIndex: name}, {ifIndex: mac}, error).
    """
    rows, order, err = snmp_walk(sess, context, [OID_IF_NAME, OID_IF_PHYS_ADDRESS], "interfaces")
    if err != None:
        return None, None, err
    names = {}
    macs = {}
    for suffix in order:
        name_v, mac_v = rows[suffix]
        if name_v != None and type(name_v[1]) == "list":
            names[suffix] = ints_to_text(name_v[1])
        if mac_v != None and type(mac_v[1]) == "list" and len(mac_v[1]) == 6:
            macs[suffix] = ints_to_mac(mac_v[1])
    if not names:
        drows, dorder, derr = snmp_walk(sess, context, [OID_IF_DESCR], "ifDescr")
        if derr == None:
            for suffix in dorder:
                v = drows[suffix][0]
                if v != None and type(v[1]) == "list":
                    names[suffix] = ints_to_text(v[1])
    return names, macs, None

def inet_from_suffix(parts):
    """Decode an ipNetToPhysicalTable index tail: addrType.addrLen.addr..."""
    if len(parts) < 2:
        return ""
    addr_type = parts[0]
    addr_len = parts[1]
    addr = parts[2:2 + addr_len]
    if len(addr) != addr_len:
        return ""
    if addr_type in (1, 3) and addr_len >= 4:
        return ".".join([str(b) for b in addr[:4]])
    if addr_type in (2, 4) and addr_len >= 16:
        return ":".join(["%x" % ((addr[2 * i] << 8) | addr[2 * i + 1]) for i in range(8)])
    return ""

def walk_neighbors(sess, context):
    """ARP and ND entries for one context as [(ifIndex, ip, mac, type)].

    ipNetToPhysicalTable (RFC 4293) carries both families; routers that only
    implement the older ipNetToMediaTable are read through that instead.
    """
    entries = []
    rows, order, err = snmp_walk(sess, context, [OID_NET_TO_PHYSICAL_PHYS, OID_NET_TO_PHYSICAL_TYPE], "ipNetToPhysicalTable")
    if err != None:
        return None, "ipNetToPhysicalTable", err
    table = "ipNetToPhysicalTable"
    for suffix in order:
        phys_v, type_v = rows[suffix]
        parts = oid_parts(suffix)
        if len(parts) < 3 or phys_v == None:
            continue
        ip = inet_from_suffix(parts[1:])
        mac = ints_to_mac(phys_v[1]) if type(phys_v[1]) == "list" else ""
        etype = type_v[1] if type_v != None and type(type_v[1]) == "int" else 0
        entries.append((str(parts[0]), ip, mac, etype))
    if not entries:
        rows, order, err = snmp_walk(sess, context, [OID_NET_TO_MEDIA_PHYS, OID_NET_TO_MEDIA_TYPE], "ipNetToMediaTable")
        if err != None:
            return None, "ipNetToMediaTable", err
        table = "ipNetToMediaTable"
        for suffix in order:
            phys_v, type_v = rows[suffix]
            parts = oid_parts(suffix)
            if len(parts) != 5 or phys_v == None:
                continue
            ip = ".".join([str(b) for b in parts[1:5]])
            mac = ints_to_mac(phys_v[1]) if type(phys_v[1]) == "list" else ""
            etype = type_v[1] if type_v != None and type(type_v[1]) == "int" else 0
            entries.append((str(parts[0]), ip, mac, etype))
    return entries, table, None

def endpoint_record(index, order, mac):
    if mac not in index:
        index[mac] = {
            "mac": mac,
            "ips": [],
            "routers": [],
            "contexts": [],
            "vprn_ids": [],
            "interfaces": [],
            "types": [],
        }
        order.append(mac)
    return index[mac]

def _append(record, key, value):
    text = str(value).strip() if value != None else ""
    if text and text not in record[key]:
        record[key].append(text)

def fold_context(cfg, sess, router, target, index, order, stats):
    """Read one context (Base or a VPRN) and fold its entries into the index.
    Returns an error string when the context could not be read at all."""
    context = target["context"]
    names = {}
    own_macs = {}
    if cfg["collect_interfaces"]:
        names, own_macs, err = walk_interfaces(sess, context)
        if err != None:
            # A context the agent does not know, or the group may not read,
            # fails every table the same way; do not retry it on the ARP walk.
            if "unknown context" in err or "snmp error status" in err or "failed HMAC" in err:
                return err
            print("{}: {}: interface table not readable ({}); entries keep their ifIndex".format(sess["label"], target["label"], err))
            names = {}
            own_macs = {}
    entries, table, err = walk_neighbors(sess, context)
    if err != None:
        return err
    kept = 0
    for if_index, ip, mac, etype in entries:
        stats["entries"] += 1
        if etype == 2 or etype == 5:
            stats["skipped_type"] += 1
            continue
        if not mac:
            stats["skipped_mac"] += 1
            continue
        if own_macs.get(if_index, "") == mac:
            stats["skipped_self"] += 1
            continue
        key = mac_key(mac)
        if not key:
            stats["skipped_mac"] += 1
            continue
        first = int(key[0:2], 16)
        if first & 1:
            stats["skipped_mac"] += 1
            continue
        addr = routable_ip(ip)
        if not addr:
            stats["skipped_ip"] += 1
            continue
        record = endpoint_record(index, order, key)
        _append(record, "ips", addr)
        _append(record, "routers", router["name"] or sess["host"])
        _append(record, "contexts", target["label"])
        if target["service_id"]:
            _append(record, "vprn_ids", target["service_id"])
        iface = names.get(if_index, "")
        _append(record, "interfaces", "{}:{}".format(target["label"], iface if iface else "ifIndex " + if_index))
        _append(record, "types", ENTRY_TYPES.get(etype, str(etype)))
        kept += 1
    print("{}: {} ({}): {} entries, {} kept".format(sess["label"], target["label"], table, len(entries), kept))
    stats["contexts"] += 1
    return None

def collect_router(cfg, host, port, index, order, stats, progress):
    """Poll one router. Returns (router record or None, error string or None).
    progress is (router number, router count) for the task progress bar."""
    sess = new_session(host, port, cfg)
    sess["sock"] = udp(host, port, timeout=cfg["timeout"])
    err = snmp_discover(sess)
    if err != None:
        sess["sock"].close()
        return None, "engine discovery failed: {}".format(err)

    scalars, err = snmp_get(sess, "", [OID_SYS_NAME, OID_SYS_DESCR, OID_SYS_OBJECT_ID])
    if err != None:
        sess["sock"].close()
        return None, "system group read failed: {}".format(err)
    sys_name = ""
    sys_descr = ""
    sys_object_id = ""
    v = scalars.get(OID_SYS_NAME)
    if v != None and type(v[1]) == "list":
        sys_name = ints_to_text(v[1])
    v = scalars.get(OID_SYS_DESCR)
    if v != None and type(v[1]) == "list":
        sys_descr = ints_to_text(v[1])
    v = scalars.get(OID_SYS_OBJECT_ID)
    if v != None and type(v[1]) == "string":
        sys_object_id = v[1]
    router = {
        "host": host,
        "port": port,
        "name": sys_name,
        "descr": sys_descr,
        "object_id": sys_object_id,
        "engine_id": ints_to_hex(sess["engine_id"]),
        "vprns": [],
        "contexts_read": 0,
        "contexts_failed": [],
    }
    if not sys_object_id.startswith("1.3.6.1.4.1.6527."):
        print("{}: sysObjectID {} is not a SR OS enterprise OID; continuing, but VPRN discovery needs TIMETRA-VRTR-MIB".format(sess["label"], sys_object_id))

    wanted = cfg["vprn_ids"]
    routers, err = discover_vprns(sess)
    targets = []
    if err != None or routers == None or len(routers) == 0:
        reason = err if err != None else "no rows returned"
        if not wanted:
            sess["sock"].close()
            print("{}: vRtrConfTable (TIMETRA-VRTR-MIB) could not be read: {}. Grant the SNMPv3 user's access group read access to 1.3.6.1.4.1.6527.3.1.2.3.1 in the system context, or list the VPRN service ids in vprn_ids.".format(sess["label"], reason))
            return None, "VPRN discovery failed: {}".format(reason)
        print("{}: vRtrConfTable not readable ({}); using the configured vprn_ids".format(sess["label"], reason))
        for sid in wanted:
            targets.append({"context": "vprn{}".format(sid), "label": "vprn{}".format(sid), "service_id": sid, "name": "vprn{}".format(sid)})
    else:
        for r in routers:
            if r["type"] == VRTR_TYPE_VPRN and r["service_id"] > 0:
                if wanted and r["service_id"] not in wanted:
                    continue
                label = r["name"] if r["name"] else "vprn{}".format(r["service_id"])
                targets.append({"context": "vprn{}".format(r["service_id"]), "label": label, "service_id": r["service_id"], "name": r["name"]})
    if cfg["include_base_router"]:
        targets.insert(0, {"context": "", "label": "Base", "service_id": 0, "name": "Base"})

    if not targets:
        sess["sock"].close()
        print("{}: no VPRNs found and the Base router is excluded; nothing to read".format(sess["label"]))
        return router, None

    for n, target in enumerate(targets):
        pct = int(100 * (progress[0] + float(n) / len(targets)) / progress[1])
        progress_report(pct, "{} {} ({}/{})".format(sess["label"], target["label"], n + 1, len(targets)))
        cerr = fold_context(cfg, sess, router, target, index, order, stats)
        if cerr != None:
            router["contexts_failed"].append("{}: {}".format(target["label"], cerr))
            print("{}: context {} ({}) failed: {}".format(sess["label"], target["label"], target["context"] or "default", cerr))
            continue
        router["contexts_read"] += 1
        if target["service_id"]:
            router["vprns"].append("{} ({})".format(target["label"], target["service_id"]))
    sess["sock"].close()
    stats["requests"] += sess["requests"]
    stats["timeouts"] += sess["timeouts"]

    if router["contexts_read"] == 0:
        print("{}: every SNMP context failed. For VPRN access the user's access group needs a context entry such as 'context vprn prefix-match' in config>system>security>snmp>access.".format(sess["label"]))
        return router, "no context could be read ({})".format("; ".join(router["contexts_failed"][:3]))
    return router, None


# ---------------------------------------------------------------------------
# Asset mapping.
# ---------------------------------------------------------------------------

def build_endpoint_asset(cfg, record):
    nic = network_interface(mac=record["mac"], ips=record["ips"])
    if nic == None:
        return None
    attrs = {
        "mac": record["mac"],
        "addresses": record["ips"],
        "routers": record["routers"],
        "contexts": record["contexts"],
        "vprn_ids": record["vprn_ids"],
        "interfaces": record["interfaces"],
        "entry_types": record["types"],
    }
    return ImportAsset(
        # The MAC is the only identifier an ARP entry has. The endpoint type is
        # declared no-id-match no-id-break, so this id never drives a merge and
        # a reassigned or randomized MAC cannot pull another device onto an
        # existing asset.
        id="{}:{}:endpoint:{}".format(VENDOR, cfg["scope"], record["mac"]),
        hostnames=[],
        networkInterfaces=[nic],
        tags=["sros-vprn-arp"],
        assetType="endpoint",
        customAttributes=to_custom_attributes(attrs, prefix=ATTR_PREFIX, separator=ATTR_SEPARATOR),
    )

def build_router_asset(cfg, router):
    ips = []
    if ip_address(router["host"]) != None:
        ips.append(router["host"])
    else:
        ips = [str(ip) for ip in resolve(router["host"])]
    nic = network_interface(mac=None, ips=ips)
    attrs = {
        "engine_id": router["engine_id"],
        "sys_descr": router["descr"],
        "sys_object_id": router["object_id"],
        "vprns": router["vprns"],
        "contexts_read": router["contexts_read"],
        "contexts_failed": router["contexts_failed"],
    }
    return ImportAsset(
        # The SNMP engine id is generated from the chassis and persists across
        # reboots and renames, so it is a stable per-device identity.
        id="{}:{}:router:{}".format(VENDOR, cfg["scope"], router["engine_id"]),
        hostnames=clean_hostnames([router["name"]]),
        networkInterfaces=[nic] if nic != None else [],
        os="SR OS",
        osVersion=sros_version(router["descr"]),
        deviceType="Router",
        tags=["sros-vprn-arp"],
        assetType="router",
        customAttributes=to_custom_attributes(attrs, prefix=ATTR_PREFIX, separator=ATTR_SEPARATOR),
    )


def main(*args, **kwargs):
    require(kwargs, "hosts", "username", "auth_password")
    cfg = {
        "username": get_string(kwargs, "username"),
        "auth_protocol": get_string(kwargs, "auth_protocol", default="sha1").lower(),
        "auth_password": get_string(kwargs, "auth_password"),
        "include_base_router": get_bool(kwargs, "include_base_router", default=True),
        "vprn_ids": parse_vprn_ids(get_string(kwargs, "vprn_ids", default="")),
        "collect_interfaces": get_bool(kwargs, "collect_interfaces", default=True),
        "report_routers": get_bool(kwargs, "report_routers", default=True),
        "scope": get_string(kwargs, "scope", default="default").strip() or "default",
        "max_repetitions": get_int(kwargs, "max_repetitions", default=25),
        "max_addresses_per_mac": get_int(kwargs, "max_addresses_per_mac", default=32),
        "timeout": get_int(kwargs, "timeout", default=5),
        "retries": get_int(kwargs, "retries", default=2),
    }
    if cfg["auth_protocol"] not in AUTH_PROTOCOLS:
        fail("sros-vprn-arp: unsupported auth_protocol {}; use sha1, sha256 or md5".format(cfg["auth_protocol"]))
    if not cfg["auth_password"]:
        fail("sros-vprn-arp: auth_password is required for SNMPv3 authNoPriv")
    hosts = parse_hosts(get_string(kwargs, "hosts"), get_int(kwargs, "port", default=161))
    if not hosts:
        fail("sros-vprn-arp: no routers configured; add at least one host to hosts")

    index = {}
    order = []
    stats = {"entries": 0, "skipped_type": 0, "skipped_self": 0, "skipped_mac": 0, "skipped_ip": 0,
             "contexts": 0, "requests": 0, "timeouts": 0}
    failures = []
    reported = 0
    for n, (host, port) in enumerate(hosts):
        progress_report(int(100 * n / len(hosts)), "polling {}:{}".format(host, port))
        router, err = collect_router(cfg, host, port, index, order, stats, (n, len(hosts)))
        if err != None:
            failures.append("{}:{}: {}".format(host, port, err))
        if router != None and cfg["report_routers"]:
            reported += report_asset(build_router_asset(cfg, router))

    shared = 0
    endpoints = 0
    for mac in order:
        record = index[mac]
        if len(record["ips"]) > cfg["max_addresses_per_mac"]:
            shared += 1
            if shared <= 20:
                print("sros-vprn-arp: skipping {} seen with {} addresses (gateway, proxy-ARP or anycast)".format(mac, len(record["ips"])))
            continue
        asset = build_endpoint_asset(cfg, record)
        if asset == None:
            continue
        endpoints += report_asset(asset)
    reported += endpoints

    print("sros-vprn-arp: {} routers, {} contexts, {} ARP/ND entries read, {} endpoints reported ({} type-filtered, {} router-owned, {} unusable MAC, {} unusable address, {} shared MACs skipped), {} SNMP requests, {} timeouts".format(
        len(hosts), stats["contexts"], stats["entries"], endpoints, stats["skipped_type"], stats["skipped_self"],
        stats["skipped_mac"], stats["skipped_ip"], shared, stats["requests"], stats["timeouts"]))
    progress_report(100, "done")

    if failures:
        # Assets already streamed are kept; the task still ends in error so a
        # router that could not be read is not mistaken for one with no hosts.
        fail("sros-vprn-arp: {} of {} routers could not be read: {}".format(len(failures), len(hosts), "; ".join(failures)))
    return None
