from __future__ import annotations

from datetime import date
from faker import Faker


REGIONS = ["Gauteng", "Western Cape", "KwaZulu-Natal", "Eastern Cape", "Limpopo"]
SEGMENTS = ["Retail", "Premium", "SME", "Agriculture"]
STATUSES = ["active", "inactive", "suspended"]


def generate_customers(count: int, seed: int, as_of: date) -> list[dict]:
    faker = Faker("en_US")
    faker.seed_instance(seed)
    rows = []
    for index in range(1, count + 1):
        created = date(2018, 1, 1).replace(
            month=((index * 7) % 12) + 1,
            day=((index * 11) % 27) + 1,
        )
        rows.append(
            {
                "customer_id": f"C{index:08d}",
                "synthetic_name": faker.name(),
                "region": REGIONS[index % len(REGIONS)],
                "segment": SEGMENTS[index % len(SEGMENTS)],
                "status": "active" if index % 20 else "inactive",
                "created_at": f"{created.isoformat()}T08:00:00Z",
                "updated_at": f"{as_of.isoformat()}T00:00:00Z",
            }
        )
    return rows
