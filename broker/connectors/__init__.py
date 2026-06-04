"""Source connectors. Add a government API by dropping a new module here."""

from .datagovau import DataGovAuConnector
from .fake import FlakyConnector
from .nsw import DataNswConnector

__all__ = ["DataGovAuConnector", "DataNswConnector", "FlakyConnector"]
