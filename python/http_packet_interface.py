# Copied to the Reticulum storage interfaces directory as HttpPacket.py
# during reticulum_wrapper.initialize (same deployment pattern as other Columba RNS plugins).

from RNS.Interfaces.Interface import Interface
import RNS


class HttpPacketInterface(Interface):
    """
    Stub Columba interface: stores a URL and logs when process_incoming receives bytes.
    Does not perform HTTP I/O yet; extend here to connect polling/webhooks to Transport.inbound.
    """

    DEFAULT_IFAC_SIZE = 16

    def __init__(self, owner, configuration):
        super().__init__()
        c = Interface.get_config_obj(configuration)
        self.owner = owner
        self.name = c["name"]
        self.url = (c.get("url") or "").strip()
        self.IN = True
        self.online = True
        self.HW_MTU = 500

    def process_incoming(self, data):
        preview = data[:64].hex() if data else ""
        RNS.log(
            f"HttpPacket[{self.name}] received {len(data)} bytes url={self.url!r} hex_preview={preview}",
            RNS.LOG_INFO,
        )

    def process_outgoing(self, data):
        pass

    def __str__(self):
        return f"HttpPacket[{self.name}]"


interface_class = HttpPacketInterface
