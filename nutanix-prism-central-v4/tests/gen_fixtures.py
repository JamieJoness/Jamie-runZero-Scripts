"""Regenerate tests/fixtures/*.json. Every response body is modelled on the
published Nutanix v4 OpenAPI specs (see the README's documentation links), not
captured from a live Prism Central.

    python3 tests/gen_fixtures.py
"""
import json, os

OUT = os.path.join(os.path.dirname(os.path.abspath(__file__)), "fixtures")
os.makedirs(OUT, exist_ok=True)

PC = "00000000-0000-4000-8000-00000000pc01"
CA = "0005e1c1-aaaa-4000-8000-00000000000a"
CB = "0005e1c1-bbbb-4000-8000-00000000000b"
H1 = "aaaaaaaa-0000-4000-8000-000000000001"
H2 = "aaaaaaaa-0000-4000-8000-000000000002"
H3 = "aaaaaaaa-0000-4000-8000-000000000003"
CAT_ENV = "cccccccc-0000-4000-8000-000000000001"
CAT_TIER = "cccccccc-0000-4000-8000-000000000002"
CAT_MISSING = "cccccccc-0000-4000-8000-0000000000ff"

V = "/api/vmm/v4.0/ahv/config/vms"
VE = "/api/vmm/v4.0/esxi/config/vms"
CL = "/api/clustermgmt/v4.0/config/clusters"
HO = "/api/clustermgmt/v4.0/config/hosts"
CT = "/api/prism/v4.0/config/categories"


def nics_path(c, h):
    return "%s/%s/hosts/%s/host-nics" % (CL, c, h)


def ip4(v):
    return {"ipv4": {"value": v, "prefixLength": 24}}


def envelope(rows, total=None):
    body = {"data": rows, "metadata": {"totalAvailableResults": len(rows) if total is None else total,
                                       "links": [{"href": "https://pc/api", "rel": "self"}]},
            "$objectType": "list"}
    return body


def route(path, responses, query=None, exhausted="repeat_last"):
    m = {"method": "GET", "path": path}
    if query:
        m["query_contains"] = query
    return {"match": m, "responses": responses, "when_exhausted": exhausted}


def ok(body):
    return {"status": 200, "json": body}


CLUSTERS = [
    {"extId": PC, "name": "pc-01", "config": {"clusterFunction": ["PRISM_CENTRAL"], "buildInfo": {"version": "pc.2024.3"}}},
    {"extId": CA, "name": "Cluster A", "config": {"clusterFunction": ["AOS"], "hypervisorTypes": ["AHV"],
                                                 "buildInfo": {"version": "7.0", "fullVersion": "el8.5-release-fraser-7.0"}},
     "network": {"externalAddress": ip4("10.10.0.5")}, "nodes": {"numberOfNodes": 2}},
    {"extId": CB, "name": "cluster-b", "config": {"clusterFunction": ["AOS"], "hypervisorTypes": ["ESX"],
                                                 "buildInfo": {"version": "6.8"}}},
]

CATEGORIES = [
    {"extId": CAT_ENV, "key": "Environment", "value": "Production", "type": "USER"},
    {"extId": CAT_TIER, "key": "AppTier", "value": "Web Front", "type": "USER"},
]


def host(ext, cluster, cname, name, mgmt, cvm, ipmi, hv_type="AHV", full="AHV 10.0.1", **extra):
    h = {"extId": ext, "hostName": name, "hostType": "HYPER_CONVERGED",
         "cluster": {"uuid": cluster, "name": cname},
         "hypervisor": {"externalAddress": ip4(mgmt), "fullName": full, "type": hv_type,
                        "state": "ACROPOLIS_NORMAL", "numberOfVms": 3, "acropolisConnectionState": "CONNECTED"},
         "controllerVm": {"externalAddress": ip4(cvm), "backplaneAddress": ip4("192.168.5.2"), "natPort": 2222},
         "ipmi": {"ip": ip4(ipmi), "username": "ADMIN"},
         "blockModel": "NX-3170-G8", "blockSerial": "21SM6K440123",
         "bootTimeUsecs": 1765000000000000, "cpuModel": "Intel(R) Xeon(R) Gold 6338",
         "numberOfCpuCores": 32, "numberOfCpuSockets": 2, "numberOfCpuThreads": 64,
         "memorySizeBytes": 549755813888, "maintenanceState": "normal", "nodeStatus": "NORMAL",
         "isDegraded": False, "isSecureBooted": True, "isRebootPending": False}
    h.update(extra)
    return h


HOSTS = [
    host(H1, CA, "Cluster A", "NTNX-21SM6K440123-A", "10.10.0.11", "10.10.0.21", "10.10.1.11"),
    host(H2, CA, "Cluster A", "NTNX-21SM6K440123-B", "10.10.0.12", "10.10.0.22", "10.10.1.12",
         bootTimeUsecs=9999999999000000),
    host(H3, CB, "cluster-b", "esx-node-3", "10.20.0.13", "10.20.0.23", "10.20.1.13", hv_type="ESX",
         full="VMware ESXi 8.0.2"),
    # No cluster reference: cannot be namespaced, must be skipped.
    {"extId": "aaaaaaaa-0000-4000-8000-0000000000ee", "hostName": "orphan"},
    "not-an-object",
]

HOST_NICS = {
    (CA, H1): [
        {"extId": "n1", "name": "eth0", "macAddress": "0c:c4:7a:00:00:01", "interfaceStatus": "UP",
         "linkSpeedInKbps": 25000000, "ipv4Addresses": [], "nodeUuid": H1},
        {"extId": "n2", "name": "eth1", "macAddress": "0c:c4:7a:00:00:02", "interfaceStatus": "UP",
         "ipv4Addresses": [ip4("169.254.10.1")], "nodeUuid": H1},
    ],
    (CA, H2): [
        {"extId": "n3", "name": "eth0", "macAddress": "0c:c4:7a:00:00:03", "interfaceStatus": "UP", "nodeUuid": H2},
    ],
}


def ahv_nic(mac, learned=(), configured=None, secondary=()):
    net = {"nicType": "NORMAL_NIC", "subnet": {"extId": "dddddddd-0000-4000-8000-000000000001"}}
    if learned:
        net["ipv4Info"] = {"learnedIpAddresses": [{"value": v, "prefixLength": 32} for v in learned]}
    if configured or secondary:
        net["ipv4Config"] = {"shouldAssignIp": True}
        if configured:
            net["ipv4Config"]["ipAddress"] = {"value": configured, "prefixLength": 32}
        if secondary:
            net["ipv4Config"]["secondaryIpAddressList"] = [{"value": v} for v in secondary]
    return {"extId": "nic-" + mac.replace(":", ""), "backingInfo": {"macAddress": mac, "isConnected": True, "model": "VIRTIO"},
            "networkInfo": net}


VM1 = "bbbbbbbb-0000-4000-8000-000000000001"
VM2 = "bbbbbbbb-0000-4000-8000-000000000002"
VM3 = "bbbbbbbb-0000-4000-8000-000000000003"
VM4 = "bbbbbbbb-0000-4000-8000-000000000004"
VM7 = "bbbbbbbb-0000-4000-8000-000000000007"
VME = "eeeeeeee-0000-4000-8000-000000000001"

AHV_VMS = [
    {"extId": VM1, "name": "web-01", "description": "frontend", "powerState": "ON",
     "cluster": {"extId": CA}, "host": {"extId": H1},
     "categories": [{"extId": CAT_ENV}, {"extId": CAT_TIER}],
     "guestTools": {"guestOsVersion": "Windows Server 2022"},
     "machineType": "Q35", "biosUuid": "bbbbbbbb-0000-4000-8000-0000000000b1",
     "memorySizeBytes": 8589934592, "numSockets": 2, "numCoresPerSocket": 2, "numThreadsPerCore": 1,
     "createTime": "2025-03-01T10:00:00Z", "updateTime": "2026-12-01T10:00:00Z",
     "nics": [ahv_nic("50:6b:8d:00:00:01", learned=["10.10.50.11"], configured="10.10.50.11", secondary=["10.10.50.12"]),
              ahv_nic("50:6b:8d:00:00:02", learned=["10.10.60.11"])]},
    # Powered off: a MAC and no address at all.
    {"extId": VM2, "name": "db-02", "powerState": "OFF", "cluster": {"extId": CA},
     "categories": [{"extId": CAT_ENV}],
     "nics": [ahv_nic("50:6b:8d:00:00:03")]},
    # v4.1 shape: the polymorphic nicBackingInfo / nicNetworkInfo, with IPv6.
    {"extId": VM3, "name": "app-03", "powerState": "ON", "cluster": {"extId": CA}, "host": {"extId": H2},
     "nics": [{"extId": "nic-v41",
               "nicBackingInfo": {"$objectType": "vmm.v4.ahv.config.VirtualEthernetNic", "macAddress": "50:6b:8d:00:00:04"},
               "nicNetworkInfo": {"$objectType": "vmm.v4.ahv.config.VirtualEthernetNicNetworkInfo",
                                  "ipv4Info": {"learnedIpAddresses": [{"value": "10.20.50.13"}]},
                                  "ipv6Info": {"learnedIpv6Addresses": [{"value": "2001:db8:20::13"},
                                                                        {"value": "fe80::526b:8dff:fe00:4"}]}}}]},
    # Only meaningless addresses: the interface keeps its MAC and nothing else.
    {"extId": VM4, "name": "lab-04", "powerState": "ON", "cluster": {"extId": CA},
     "nics": [ahv_nic("50:6b:8d:00:00:05", learned=["169.254.3.4", "127.0.0.1"])]},
    # Missing extId, and not an object: both skipped.
    {"name": "ghost", "powerState": "ON", "cluster": {"extId": CA}},
    "not-an-object",
    # A category reference the categories list does not contain.
    {"extId": VM7, "name": "edge-07", "powerState": "PAUSED", "cluster": {"extId": CA},
     "categories": [{"extId": CAT_MISSING}], "nics": [ahv_nic("50:6b:8d:00:00:07", learned=["10.10.50.17"])]},
]

ESXI_VMS = [
    {"extId": VME, "name": "vcenter-guest-01", "powerState": "ON", "cluster": {"extId": CB}, "host": {"extId": H3},
     "guestOsName": "Ubuntu Linux (64-bit)", "numCpus": 4, "virtualHardwareVersion": 19,
     "categories": [{"extId": CAT_TIER}],
     "nics": [{"backingInfo": {"macAddress": "00:50:56:aa:00:01", "isConnected": True, "adapterType": "VMXNET3"},
               "networkInfo": {"portGroupInfo": {"name": "VM Network"},
                               "ipAddressInfo": {"ipv4Addresses": [{"value": "10.20.70.21", "prefixLength": 24}],
                                                 "ipv6Addresses": ["2001:db8:70::21"]}}}]},
]


def base_routes(vms=AHV_VMS, esxi=ESXI_VMS, hosts=HOSTS, categories=None):
    r = [route(CL, [ok(envelope(CLUSTERS))]),
         route(CT, [categories or ok(envelope(CATEGORIES))]),
         route(HO, [ok(envelope(hosts))])]
    for (c, h), rows in HOST_NICS.items():
        r.append(route(nics_path(c, h), [ok(envelope(rows))]))
    r.append(route(nics_path(CB, H3), [{"status": 404, "json": {"error": "not found"}}]))
    r.append(route(V, [ok(envelope(vms))]))
    r.append(route(VE, [ok(envelope(esxi))]))
    return r


KW = {"url": "$BASE", "username": "fixture-viewer", "password": "fixture-password", "tls_disable_validation": "true"}


def vm_id(c, v):
    return "nutanix:%s:vm:%s" % (c, v)


def host_id(c, h):
    return "nutanix:%s:host:%s" % (c, h)


def write(name, scenario):
    scenario = dict({"name": name}, **scenario)
    with open(os.path.join(OUT, name + ".json"), "w") as f:
        json.dump(scenario, f, indent=2)
        f.write("\n")


write("happy", {
    "description": "Prism Central managing two AOS clusters (Cluster A on AHV, cluster-b on ESXi), plus the PC entry the clusters list includes for itself. Three hosts, one host record with no cluster and one that is not an object (both skipped); host NICs give H1 and H2 their MACs, while H3's NIC call returns 404 and must only cost that host its MACs. H1's 169.254 NIC address is dropped and its CVM and IPMI addresses are recorded but never attached. H2's bootTimeUsecs is in the future and must be clamped. AHV VMs cover a multi-NIC guest with learned, configured and secondary addresses plus two categories (one with a space in its value), a powered-off MAC-only guest, a v4.1-shaped NIC with IPv6 (link-local dropped), a guest with only link-local and loopback addresses, a VM with no extId and a non-object (both skipped) and a VM whose category is not in the categories list. One ESXi VM with IPv4, string-form IPv6 and guestOsName. Controller VMs are off by default.",
    "kwargs": KW,
    "routes": base_routes(),
    "expect": {
        "asset_count": 9,
        "ids": [host_id(CA, H1), host_id(CA, H2), host_id(CB, H3),
                vm_id(CA, VM1), vm_id(CA, VM2), vm_id(CA, VM3), vm_id(CA, VM4), vm_id(CA, VM7), vm_id(CB, VME)],
        "ids_absent": ["nutanix:%s:cvm:%s" % (CA, H1)],
        "assets": [
            {"id": host_id(CA, H1), "comment": "Management address only; CVM and IPMI addresses recorded, not attached. MACs from host-nics; the 169.254 NIC address dropped.",
             "fields": {"_attrType": "host", "hostnames": "NTNX-21SM6K440123-A", "ipAddresses": "10.10.0.11",
                        "macAddresses": "0c:c4:7a:00:00:01\t0c:c4:7a:00:00:02", "os": "Nutanix AHV", "osVersion": "10.0.1",
                        "deviceType": "Hypervisor", "model": "NX-3170-G8",
                        "nutanix_addresses_not_imported": "10.10.0.21,10.10.1.11",
                        "nutanix_boot_time_normalized": "2025-12-06T05:46:40Z",
                        "tags": "cluster=Cluster_A\thypervisor\tnutanix\tstate=acropolis_normal"}},
            {"id": host_id(CB, H3), "comment": "Host NIC call 404s: the host keeps its management address and loses only its MACs.",
             "fields": {"os": "VMware ESXi", "osVersion": "8.0.2", "ipAddresses": "10.20.0.13"},
             "fields_absent": ["macAddresses"]},
            {"id": vm_id(CA, VM1),
             "fields": {"_attrType": "vm", "hostnames": "web-01", "os": "Windows Server 2022",
                        "ipAddresses": "10.10.50.11\t10.10.50.12\t10.10.60.11",
                        "macPairs": "50:6b:8d:00:00:01=10.10.50.11\t50:6b:8d:00:00:01=10.10.50.12\t50:6b:8d:00:00:02=10.10.60.11",
                        "tags": "AppTier=Web_Front\tEnvironment=Production\tcluster=Cluster_A\tnutanix\tpower=on\tvm",
                        "nutanix_host_name": "NTNX-21SM6K440123-A", "nutanix_categories": "Environment=Production,AppTier=Web_Front"}},
            {"id": vm_id(CA, VM2), "fields": {"macAddresses": "50:6b:8d:00:00:03"}, "fields_absent": ["ipAddresses", "os"]},
            {"id": vm_id(CA, VM3), "fields": {"ipAddresses": "10.20.50.13\t2001:db8:20::13", "macAddresses": "50:6b:8d:00:00:04"}},
            {"id": vm_id(CA, VM4), "fields": {"macAddresses": "50:6b:8d:00:00:05"}, "fields_absent": ["ipAddresses"]},
            {"id": vm_id(CB, VME),
             "fields": {"os": "Ubuntu Linux (64-bit)", "manufacturer": "VMware", "nutanix_hypervisor": "esxi",
                        "ipAddresses": "10.20.70.21\t2001:db8:70::21", "macAddresses": "00:50:56:aa:00:01"}},
        ],
        "requests_include": [
            {"method": "GET", "path": CL, "query_contains": "$page=0&$limit=100"},
            {"path": CT}, {"path": HO}, {"path": nics_path(CA, H1)}, {"path": V}, {"path": VE},
            {"header_contains": "Basic"},
        ],
        "log_contains": ["Prism Central manages 2 clusters", "could not read NICs of host " + H3,
                         "skipping VM with no extId or cluster: name=ghost", "skipping host with no extId or cluster: name=orphan",
                         "1 category references unresolved"],
    },
    "check_determinism": True,
})

write("paged", {
    "description": "page_size 2 with five AHV VMs over three pages. totalAvailableResults is 5, so the walk stops after page 2 without asking for page 3. Proves $page is 0-based and advances, and $limit carries page_size.",
    "kwargs": dict(KW, page_size="2", import_hosts="false", import_esxi_vms="false", categories_as_tags="false"),
    "routes": [route(CL, [ok(envelope(CLUSTERS))]),
               route(V, [ok(envelope([AHV_VMS[0], AHV_VMS[1]], total=5))], query="$page=0&$limit=2"),
               route(V, [ok(envelope([AHV_VMS[2], AHV_VMS[3]], total=5))], query="$page=1&$limit=2"),
               route(V, [ok(envelope([AHV_VMS[6]], total=5))], query="$page=2&$limit=2"),
               route(V, [{"status": 500, "json": {"error": "page 3 must not be requested"}}], query="$page=3")],
    "expect": {
        "asset_count": 5,
        "ids": [vm_id(CA, VM1), vm_id(CA, VM2), vm_id(CA, VM3), vm_id(CA, VM4), vm_id(CA, VM7)],
        "requests_include": [{"path": V, "query_contains": "$page=0&$limit=2"},
                             {"path": V, "query_contains": "$page=1&$limit=2"},
                             {"path": V, "query_contains": "$page=2&$limit=2"}],
        "requests_absent": [{"path": V, "query_contains": "$page=3"}, {"path": HO}, {"path": CT}, {"path": VE}],
    },
})

write("auth-failure", {
    "description": "Prism Central refuses the credential on the first call. The task must end in error naming the credential, and nothing else may be requested with it.",
    "kwargs": KW,
    "routes": [route(CL, [{"status": 401, "json": {"data": {"error": [{"message": "Authentication required."}]}}}])],
    "expect": {
        "asset_count": 0,
        "error_contains": ["Prism Central rejected the credential", "status 401"],
        "requests_absent": [{"path": V}, {"path": HO}, {"path": CT}],
    },
})

write("empty", {
    "description": "A Prism Central with no managed clusters and no VMs. The v4 list APIs omit data on an empty result. Zero assets and a successful run.",
    "kwargs": KW,
    "routes": [route(CL, [ok({"data": [CLUSTERS[0]], "metadata": {"totalAvailableResults": 1}})]),
               route(CT, [ok({"metadata": {"totalAvailableResults": 0}})]),
               route(HO, [ok({"metadata": {"totalAvailableResults": 0}})]),
               route(V, [ok({"metadata": {"totalAvailableResults": 0}})]),
               route(VE, [ok({"metadata": {"totalAvailableResults": 0}})])],
    "expect": {"asset_count": 0, "log_contains": ["Prism Central manages 0 clusters", "no assets retrieved"]},
})

write("vm-page-failure", {
    "description": "The VM walk fails on page 1 with a non-retryable 400. The two VMs from page 0 are kept, and the task still ends in error so a truncated estate is never filed as complete.",
    "kwargs": dict(KW, page_size="2", import_hosts="false", import_esxi_vms="false", categories_as_tags="false"),
    "routes": [route(CL, [ok(envelope(CLUSTERS))]),
               route(V, [ok(envelope([AHV_VMS[0], AHV_VMS[1]], total=5))], query="$page=0"),
               route(V, [{"status": 400, "json": {"error": "bad request"}}], query="$page=1")],
    "expect": {"asset_count": 2, "ids": [vm_id(CA, VM1), vm_id(CA, VM2)],
               "error_contains": ["ahv-vms page 1", "status 400"]},
})

write("optional-failures", {
    "description": "Categories return 403 and the ESXi VM list returns 404. Both are optional, so AHV VMs and hosts still import without category tags, the two failures are logged, and the run succeeds.",
    "kwargs": dict(KW, import_host_nics="false"),
    "routes": [route(CL, [ok(envelope(CLUSTERS))]),
               route(CT, [{"status": 403, "json": {"error": "forbidden"}}]),
               route(HO, [ok(envelope(HOSTS[:3]))]),
               route(V, [ok(envelope(AHV_VMS[:1]))]),
               route(VE, [{"status": 404, "json": {"error": "not found"}}])],
    "expect": {"asset_count": 4,
               "log_contains": ["could not read categories", "could not read ESXi VMs"],
               "requests_absent": [{"path_contains": "host-nics"}]},
})

write("cvms", {
    "description": "import_cvms on: each host with a CVM address also yields a Controller VM asset keyed on its host, carrying the CVM external address and the cluster AOS version.",
    "kwargs": dict(KW, import_cvms="true", import_vms="false", import_esxi_vms="false", import_host_nics="false"),
    "routes": [route(CL, [ok(envelope(CLUSTERS))]), route(CT, [ok(envelope(CATEGORIES))]),
               route(HO, [ok(envelope(HOSTS[:3]))])],
    "expect": {"asset_count": 6,
               "assets": [{"id": "nutanix:%s:cvm:%s" % (CA, H1),
                           "fields": {"_attrType": "cvm", "ipAddresses": "10.10.0.21", "os": "Nutanix AOS", "osVersion": "7.0"},
                           "fields_absent": ["macAddresses", "hostnames"]},
                          {"id": host_id(CA, H1), "fields": {"ipAddresses": "10.10.0.11"}}],
               "ids": [host_id(CA, H1), "nutanix:%s:cvm:%s" % (CA, H1), "nutanix:%s:cvm:%s" % (CA, H2),
                       "nutanix:%s:cvm:%s" % (CB, H3)]},
})

write("identity-after-migration", {
    "description": "web-01 after a live migration to H2, a rename and a new address. It must keep the id it had in happy: the id carries the cluster and VM extId only.",
    "kwargs": dict(KW, import_hosts="false", import_esxi_vms="false", categories_as_tags="false"),
    "routes": [route(CL, [ok(envelope(CLUSTERS))]),
               route(V, [ok(envelope([dict(AHV_VMS[0], name="web-01-renamed", host={"extId": H2},
                                           nics=[ahv_nic("50:6b:8d:00:00:01", learned=["10.10.80.11"])])]))])],
    "expect": {"asset_count": 1, "ids": [vm_id(CA, VM1)]},
})
write("duplicate-rows", {
    "description": "web-01 appears on page 0 and again on page 1, as offset paging can return when a VM is created between two page reads. It must be reported once, and the drop counted in the summary.",
    "kwargs": dict(KW, page_size="2", import_hosts="false", import_esxi_vms="false", categories_as_tags="false"),
    "routes": [route(CL, [ok(envelope(CLUSTERS))]),
               route(V, [ok(envelope([AHV_VMS[0], AHV_VMS[1]], total=4))], query="$page=0&$limit=2"),
               route(V, [ok(envelope([AHV_VMS[2], AHV_VMS[0]], total=4))], query="$page=1&$limit=2")],
    "expect": {"asset_count": 3, "ids": [vm_id(CA, VM1), vm_id(CA, VM2), vm_id(CA, VM3)],
               "log_contains": ["1 duplicate records dropped"]},
})

VM_DUP_NAME = "bbbbbbbb-0000-4000-8000-0000000000d1"
write("similar-names", {
    "description": "Two different VMs share the name web-01 and an address, one on each cluster. Their extIds differ, so they must stay two assets with two ids.",
    "kwargs": dict(KW, import_hosts="false", import_esxi_vms="false", categories_as_tags="false"),
    "routes": [route(CL, [ok(envelope(CLUSTERS))]),
               route(V, [ok(envelope([
                   dict(AHV_VMS[0], categories=[]),
                   {"extId": VM_DUP_NAME, "name": "web-01", "powerState": "ON", "cluster": {"extId": CB},
                    "nics": [ahv_nic("50:6b:8d:00:00:d1", learned=["10.10.50.11"])]}]))])],
    "expect": {"asset_count": 2, "ids": [vm_id(CA, VM1), vm_id(CB, VM_DUP_NAME)],
               "assets": [{"id": vm_id(CB, VM_DUP_NAME), "fields": {"hostnames": "web-01", "macAddresses": "50:6b:8d:00:00:d1"}}]},
})

write("rate-limited", {
    "description": "The VM list answers 429 with Retry-After: 1 once, then succeeds. get_json's built-in retry must absorb it: the VM is imported, the run succeeds, and the list is requested twice.",
    "kwargs": dict(KW, import_hosts="false", import_esxi_vms="false", categories_as_tags="false"),
    "routes": [route(CL, [ok(envelope(CLUSTERS))]),
               route(V, [{"status": 429, "headers": {"Retry-After": "1"}, "json": {"error": "too many requests"}},
                         ok(envelope(AHV_VMS[:1]))])],
    "expect": {"asset_count": 1, "ids": [vm_id(CA, VM1)], "request_count": 3},
})
print("ok")
