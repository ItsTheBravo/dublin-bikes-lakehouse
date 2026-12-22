"""Canonical Smart Dublin / data.gov.ie CC BY 4.0 resource registry (Jul 2025 – Jun 2026)."""
from __future__ import annotations

from dataclasses import dataclass

DATASET_PACKAGE_ID = "dublinbikes-api"
DATASET_PORTAL_URL = "https://data.gov.ie/dataset/dublinbikes-api"
DATASET_LICENCE = "Creative Commons Attribution 4.0 International (CC BY 4.0)"

STATIONS_RESOURCE_URL = (
    "https://data.smartdublin.ie/dataset/33ec9fe2-4957-4e9a-ab55-c5e917c7a9ab/"
    "resource/2dec86ed-76ed-47a3-ae28-646db5c5b965/download/dublin.csv"
)


@dataclass(frozen=True)
class MonthlyStatusResource:
    source_month: str  # YYYY-MM
    resource_id: str
    filename: str

    @property
    def url(self) -> str:
        return (
            "https://data.smartdublin.ie/dataset/33ec9fe2-4957-4e9a-ab55-c5e917c7a9ab/"
            f"resource/{self.resource_id}/download/{self.filename}"
        )


MONTHLY_STATUS_RESOURCES: tuple[MonthlyStatusResource, ...] = (
    MonthlyStatusResource("2025-07", "5b5afbcc-61e0-48d0-870e-a22df2ea4793", "dublin-bikes_station_status_072025.csv"),
    MonthlyStatusResource("2025-08", "1cb1e957-3600-4cfc-abf7-6d5749108d4e", "dublin-bikes_station_status_082025.csv"),
    MonthlyStatusResource("2025-09", "921175fc-4182-4616-b981-35da50dacea1", "dublin-bikes_station_status_092025.csv"),
    MonthlyStatusResource("2025-10", "c9556189-9df4-4391-a0c4-18c3b8bc9f54", "dublin-bikes_station_status_102025.csv"),
    MonthlyStatusResource("2025-11", "e432e75f-ad0d-44ff-8e09-2a5ab88972e5", "dublin-bikes_station_status_112025.csv"),
    MonthlyStatusResource("2025-12", "89b9cc0c-e1da-4993-ba99-b64c70953d4e", "dublin-bikes_station_status_122025.csv"),
    MonthlyStatusResource("2026-01", "afff7586-654b-40e3-8c65-e76ce88a1ccc", "dublin-bikes_station_status_012026.csv"),
    MonthlyStatusResource("2026-02", "91098ee8-7ea7-4c70-b96d-face618a02b6", "dublin-bikes_station_status_022026.csv"),
    MonthlyStatusResource("2026-03", "33bbe7a6-3b30-49cf-a13d-0ef622dbedb1", "dublin-bikes_station_status_032026.csv"),
    MonthlyStatusResource("2026-04", "92857912-1a36-4c8e-bd85-d26177609dbf", "dublin-bikes_station_status_042026.csv"),
    MonthlyStatusResource("2026-05", "03dd67ef-33b0-4102-8329-42c67fdbf53e", "dublin-bikes_station_status_052026.csv"),
    MonthlyStatusResource("2026-06", "fdce169c-3164-46b3-bc71-fb8684e50ef4", "dublin-bikes_station_status_062026.csv"),
)

# Official Irish public holidays falling inside Jul 2025 – Jun 2026 (Citizens Information / Workplace Relations Commission)
IRISH_PUBLIC_HOLIDAYS_2025_2026: tuple[str, ...] = (
    "2025-08-04",  # August Bank Holiday
    "2025-10-27",  # October Bank Holiday
    "2025-12-25",  # Christmas Day
    "2025-12-26",  # St Stephen's Day
    "2026-01-01",  # New Year's Day
    "2026-02-02",  # St Brigid's Day
    "2026-03-17",  # St Patrick's Day
    "2026-04-06",  # Easter Monday
    "2026-05-04",  # May Bank Holiday
    "2026-06-01",  # June Bank Holiday
)
