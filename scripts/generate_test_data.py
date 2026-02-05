#!/usr/bin/env python3
"""
Test Data Generator for Property Tax Pipeline

Generates test data for:
- 10K properties across 4 tenants
- 70K demands with multiple tax heads
- Simulates update scenarios (property status changes, owner changes, payment updates)
"""

import json
import random
import uuid
import os
import sys
from datetime import datetime, timedelta
from decimal import Decimal
from typing import List, Dict, Any, Optional
import argparse
from dataclasses import dataclass, field

# Kafka producer (optional - can also output to files)
try:
    from kafka import KafkaProducer
    KAFKA_AVAILABLE = True
except ImportError:
    KAFKA_AVAILABLE = False

# ClickHouse client for direct insertion
try:
    import clickhouse_connect
    CLICKHOUSE_AVAILABLE = True
except ImportError:
    CLICKHOUSE_AVAILABLE = False


# Configuration
TENANTS = ['pb.amritsar', 'pb.ludhiana', 'pb.jalandhar', 'pb.patiala']
PROPERTY_TYPES = ['BUILTUP', 'VACANT', 'BUILTUP.INDEPENDENTPROPERTY', 'BUILTUP.SHAREDPROPERTY']
USAGE_CATEGORIES = ['RESIDENTIAL', 'COMMERCIAL', 'INDUSTRIAL', 'MIXED', 'INSTITUTIONAL']
OWNERSHIP_CATEGORIES = ['INDIVIDUAL', 'JOINT', 'INSTITUTIONAL', 'GOVERNMENT']
PROPERTY_STATUSES = ['ACTIVE', 'INWORKFLOW', 'INACTIVE']
UNIT_TYPES = ['FLAT', 'ROOM', 'SHOP', 'GODOWN', 'RESIDENTIAL', 'COMMERCIAL']
OCCUPANCY_TYPES = ['SELFOCCUPIED', 'RENTED', 'UNOCCUPIED']
OWNER_TYPES = ['CITIZEN', 'INSTITUTIONAL']
GENDERS = ['MALE', 'FEMALE', 'OTHER']
TAX_HEADS = [
    'PT_TAX', 'PT_TIME_PENALTY', 'PT_TIME_INTEREST', 'PT_FIRE_CESS',
    'PT_CANCER_CESS', 'PT_OWNER_EXEMPTION', 'PT_REBATE', 'PT_ADVANCE_CARRYFORWARD',
    'PT_UNIT_USAGE_EXEMPTION', 'PT_ARREAR'
]
BUSINESS_SERVICE = 'PT'
FINANCIAL_YEARS = ['2022-23', '2023-24', '2024-25']
LOCALITIES = [
    ('LOC001', 'Market Area'), ('LOC002', 'Industrial Zone'), ('LOC003', 'Residential Colony'),
    ('LOC004', 'Old City'), ('LOC005', 'New Township'), ('LOC006', 'Commercial Hub'),
    ('LOC007', 'Railway Station Area'), ('LOC008', 'University Area'),
]
WARDS = ['W01', 'W02', 'W03', 'W04', 'W05', 'W06', 'W07', 'W08', 'W09', 'W10']
ZONES = ['ZONE-A', 'ZONE-B', 'ZONE-C', 'ZONE-D']

FIRST_NAMES = ['Amit', 'Priya', 'Raj', 'Neha', 'Vikram', 'Sunita', 'Arun', 'Kavita', 'Suresh', 'Anita']
LAST_NAMES = ['Sharma', 'Singh', 'Kumar', 'Gupta', 'Verma', 'Patel', 'Jain', 'Agarwal', 'Rao', 'Reddy']


@dataclass
class GeneratorConfig:
    """Configuration for test data generation."""
    num_properties: int = 10000
    num_demands: int = 70000
    update_percentage: float = 0.3  # 30% of properties will have updates
    kafka_bootstrap_servers: str = 'localhost:9092'
    clickhouse_host: str = 'localhost'
    clickhouse_port: int = 8123
    clickhouse_user: str = 'admin'
    clickhouse_password: str = 'admin123'
    clickhouse_database: str = 'property_tax'
    output_mode: str = 'clickhouse'  # 'clickhouse', 'kafka', 'file'
    output_dir: str = './test_data'


class DateTimeEncoder(json.JSONEncoder):
    """JSON encoder that handles datetime objects."""
    def default(self, obj):
        if isinstance(obj, datetime):
            return int(obj.timestamp() * 1000)
        if isinstance(obj, Decimal):
            return float(obj)
        return super().default(obj)


def random_phone() -> str:
    return f"9{random.randint(100000000, 999999999)}"


def random_email(name: str) -> str:
    domains = ['gmail.com', 'yahoo.com', 'outlook.com', 'example.com']
    return f"{name.lower().replace(' ', '.')}{random.randint(1, 999)}@{random.choice(domains)}"


def random_date_between(start: datetime, end: datetime) -> datetime:
    delta = end - start
    random_days = random.randint(0, delta.days)
    return start + timedelta(days=random_days)


def generate_property_id(tenant_id: str) -> str:
    return f"PT-{tenant_id.split('.')[-1].upper()}-{random.randint(100000, 999999)}"


def generate_demand_id() -> str:
    return str(uuid.uuid4())


class PropertyGenerator:
    """Generates property events."""

    def __init__(self, config: GeneratorConfig):
        self.config = config
        self.generated_properties: List[Dict] = []
        self.base_date = datetime(2022, 4, 1)  # Start of FY 2022-23

    def generate_owner(self, index: int = 0) -> Dict:
        """Generate a single owner."""
        is_institutional = random.random() < 0.1
        first_name = random.choice(FIRST_NAMES)
        last_name = random.choice(LAST_NAMES)
        name = f"{first_name} {last_name}"

        owner = {
            'uuid': str(uuid.uuid4()),
            'ownerType': 'INSTITUTIONAL' if is_institutional else 'CITIZEN',
            'name': name,
            'mobileNumber': random_phone(),
            'emailId': random_email(name),
            'gender': random.choice(GENDERS) if not is_institutional else None,
            'fatherOrHusbandName': f"{random.choice(FIRST_NAMES)} {last_name}" if not is_institutional else None,
            'relationship': random.choice(['FATHER', 'HUSBAND']) if not is_institutional else None,
            'identifierType': 'AADHAAR',
            'identifierNumber': str(random.randint(100000000000, 999999999999)),
            'ownerShipPercentage': 100 if index == 0 else random.randint(10, 50),
            'isPrimaryOwner': index == 0,
            'status': 'ACTIVE',
            'active': True,
        }

        if is_institutional:
            owner['institutionName'] = f"{random.choice(['ABC', 'XYZ', 'PQR'])} Corporation"
            owner['institutionType'] = random.choice(['PRIVATE', 'PUBLIC', 'GOVERNMENT'])
            owner['institutionDesignation'] = random.choice(['Director', 'Manager', 'CEO'])

        return owner

    def generate_unit(self, floor_no: int) -> Dict:
        """Generate a single unit."""
        built_up_area = random.randint(500, 5000)
        return {
            'id': str(uuid.uuid4()),
            'floorNo': floor_no,
            'unitType': random.choice(UNIT_TYPES),
            'usageCategory': random.choice(USAGE_CATEGORIES),
            'occupancyType': random.choice(OCCUPANCY_TYPES),
            'occupancyDate': random_date_between(
                datetime(2015, 1, 1), datetime(2024, 1, 1)
            ).timestamp() * 1000,
            'constructionDetail': {
                'builtUpArea': built_up_area,
                'carpetArea': int(built_up_area * 0.8),
            },
            'arv': random.randint(10000, 500000),
            'active': True,
        }

    def generate_address(self, tenant_id: str) -> Dict:
        """Generate property address."""
        locality = random.choice(LOCALITIES)
        return {
            'doorNo': f"{random.randint(1, 999)}/{random.choice('ABCDEFGH')}",
            'buildingName': f"{random.choice(['Green', 'Blue', 'Royal', 'Park'])} {random.choice(['Apartments', 'Tower', 'Villa', 'House'])}",
            'street': f"{random.choice(['Main', 'Market', 'Station', 'Temple'])} Road",
            'landmark': f"Near {random.choice(['School', 'Hospital', 'Temple', 'Park', 'Mall'])}",
            'city': tenant_id.split('.')[-1].title(),
            'pincode': str(random.randint(140001, 149999)),
            'geoLocation': {
                'latitude': round(30.5 + random.random() * 2, 6),
                'longitude': round(74.5 + random.random() * 2, 6),
            },
            'locality': {
                'code': locality[0],
                'name': locality[1],
            },
            'ward': {
                'code': random.choice(WARDS),
            },
            'zone': {
                'code': random.choice(ZONES),
            },
        }

    def generate_property(self, is_update: bool = False, previous_property: Optional[Dict] = None) -> Dict:
        """Generate a property event."""
        if is_update and previous_property:
            # Generate an update to existing property
            property_event = previous_property.copy()

            # Simulate different update scenarios
            update_type = random.choice(['status_change', 'owner_change', 'area_update', 'unit_add'])

            now = datetime.now()
            property_event['auditDetails']['lastModifiedTime'] = int(now.timestamp() * 1000)
            property_event['auditDetails']['lastModifiedBy'] = 'system'
            property_event['version'] = property_event.get('version', 1) + 1

            if update_type == 'status_change':
                property_event['status'] = random.choice(['ACTIVE', 'INACTIVE'])
            elif update_type == 'owner_change':
                # Change primary owner
                if property_event.get('owners'):
                    property_event['owners'][0]['name'] = f"{random.choice(FIRST_NAMES)} {random.choice(LAST_NAMES)}"
                    property_event['owners'][0]['mobileNumber'] = random_phone()
            elif update_type == 'area_update':
                property_event['landArea'] = property_event.get('landArea', 1000) + random.randint(-100, 500)
                property_event['superBuiltUpArea'] = property_event.get('superBuiltUpArea', 800) + random.randint(-50, 300)
            elif update_type == 'unit_add':
                if 'units' in property_event:
                    property_event['units'].append(self.generate_unit(len(property_event['units'])))

            return property_event

        # Generate new property
        tenant_id = random.choice(TENANTS)
        property_id = generate_property_id(tenant_id)
        created_time = random_date_between(self.base_date, datetime.now())
        fy = FINANCIAL_YEARS[min(2, (created_time.year - 2022) + (1 if created_time.month >= 4 else 0))]

        num_floors = random.randint(1, 5)
        num_owners = random.choice([1, 1, 1, 2, 2, 3])  # Weighted towards single owner

        land_area = random.randint(500, 10000)

        property_event = {
            'propertyId': property_id,
            'tenantId': tenant_id,
            'propertyType': random.choice(PROPERTY_TYPES),
            'usageCategory': random.choice(USAGE_CATEGORIES),
            'usageSubCategory': '',
            'propertySubType': '',
            'ownershipCategory': random.choice(OWNERSHIP_CATEGORIES),
            'status': random.choice(PROPERTY_STATUSES),
            'landArea': land_area,
            'superBuiltUpArea': int(land_area * random.uniform(0.6, 1.5)),
            'noOfFloors': num_floors,
            'source': 'MUNICIPAL_RECORDS',
            'channel': 'SYSTEM',
            'acknowldgementNumber': f"ACK-{property_id}",
            'assessmentNumber': f"ASS-{property_id}",
            'financialYear': fy,
            'address': self.generate_address(tenant_id),
            'owners': [self.generate_owner(i) for i in range(num_owners)],
            'units': [self.generate_unit(i) for i in range(num_floors)],
            'auditDetails': {
                'createdTime': int(created_time.timestamp() * 1000),
                'lastModifiedTime': int(created_time.timestamp() * 1000),
                'createdBy': 'system',
                'lastModifiedBy': 'system',
            },
            'version': 1,
        }

        self.generated_properties.append(property_event)
        return property_event

    def generate_batch(self) -> List[Dict]:
        """Generate all property events including updates."""
        events = []

        # Generate new properties
        num_new = self.config.num_properties
        print(f"Generating {num_new} new properties...")

        for i in range(num_new):
            events.append(self.generate_property())
            if (i + 1) % 1000 == 0:
                print(f"  Generated {i + 1} properties")

        # Generate updates
        num_updates = int(num_new * self.config.update_percentage)
        print(f"Generating {num_updates} property updates...")

        properties_to_update = random.sample(self.generated_properties, min(num_updates, len(self.generated_properties)))
        for i, prop in enumerate(properties_to_update):
            events.append(self.generate_property(is_update=True, previous_property=prop))
            if (i + 1) % 1000 == 0:
                print(f"  Generated {i + 1} updates")

        return events


class DemandGenerator:
    """Generates demand events."""

    def __init__(self, config: GeneratorConfig, properties: List[Dict]):
        self.config = config
        self.properties = properties
        self.generated_demands: List[Dict] = []

    def generate_demand_details(self, total_tax: float, is_partial_payment: bool = False) -> List[Dict]:
        """Generate demand details with multiple tax heads."""
        details = []

        # Main tax
        main_tax = total_tax * 0.7
        collected = main_tax if not is_partial_payment else main_tax * random.uniform(0, 0.8)
        details.append({
            'taxHeadMasterCode': 'PT_TAX',
            'taxHeadMasterId': str(uuid.uuid4()),
            'taxAmount': round(main_tax, 2),
            'collectionAmount': round(collected, 2),
        })

        # Additional tax heads
        remaining_tax = total_tax * 0.3
        selected_heads = random.sample(TAX_HEADS[1:], k=random.randint(2, 5))

        for head in selected_heads:
            head_amount = remaining_tax / len(selected_heads)
            collected = head_amount if not is_partial_payment else head_amount * random.uniform(0, 0.8)

            # Rebates and exemptions are negative
            if 'REBATE' in head or 'EXEMPTION' in head:
                head_amount = -abs(head_amount) * 0.5
                collected = head_amount

            details.append({
                'taxHeadMasterCode': head,
                'taxHeadMasterId': str(uuid.uuid4()),
                'taxAmount': round(head_amount, 2),
                'collectionAmount': round(collected, 2),
            })

        return details

    def generate_demand(self, property_event: Dict, is_update: bool = False, previous_demand: Optional[Dict] = None) -> Dict:
        """Generate a demand event."""
        if is_update and previous_demand:
            demand = previous_demand.copy()
            now = datetime.now()

            # Simulate payment update
            demand['auditDetails']['lastModifiedTime'] = int(now.timestamp() * 1000)
            demand['version'] = demand.get('version', 1) + 1

            # Update collection amounts
            if 'demandDetails' in demand:
                for detail in demand['demandDetails']:
                    if detail['collectionAmount'] < detail['taxAmount']:
                        # Add partial payment
                        remaining = detail['taxAmount'] - detail['collectionAmount']
                        payment = min(remaining, remaining * random.uniform(0.3, 1.0))
                        detail['collectionAmount'] = round(detail['collectionAmount'] + payment, 2)

                # Check if fully paid
                total_tax = sum(d['taxAmount'] for d in demand['demandDetails'])
                total_collected = sum(d['collectionAmount'] for d in demand['demandDetails'])
                if total_collected >= total_tax * 0.99:
                    demand['isPaymentCompleted'] = True
                    demand['status'] = 'PAID'

            return demand

        # Generate new demand
        tenant_id = property_event['tenantId']
        property_id = property_event['propertyId']
        demand_id = generate_demand_id()

        # Random financial year
        fy = random.choice(FINANCIAL_YEARS)
        fy_start_year = int(fy.split('-')[0])
        tax_period_from = datetime(fy_start_year, 4, 1)
        tax_period_to = datetime(fy_start_year + 1, 3, 31)

        created_time = random_date_between(tax_period_from, min(tax_period_to, datetime.now()))

        total_tax = random.randint(5000, 200000)
        is_partial = random.random() < 0.4  # 40% partial payment
        is_paid = random.random() < 0.3  # 30% fully paid

        owner = property_event.get('owners', [{}])[0]

        demand = {
            'id': demand_id,
            'tenantId': tenant_id,
            'consumerCode': f"{property_id}:{fy}",
            'businessService': BUSINESS_SERVICE,
            'taxPeriodFrom': int(tax_period_from.timestamp() * 1000),
            'taxPeriodTo': int(tax_period_to.timestamp() * 1000),
            'billExpiryTime': int((tax_period_to + timedelta(days=30)).timestamp() * 1000),
            'status': 'PAID' if is_paid else ('PARTIAL' if is_partial else 'ACTIVE'),
            'isPaymentCompleted': is_paid,
            'minimumAmountPayable': round(total_tax * 0.5, 2),
            'payer': {
                'name': owner.get('name', ''),
                'mobileNumber': owner.get('mobileNumber', ''),
                'emailId': owner.get('emailId', ''),
            },
            'demandDetails': self.generate_demand_details(total_tax, is_partial and not is_paid),
            'auditDetails': {
                'createdTime': int(created_time.timestamp() * 1000),
                'lastModifiedTime': int(created_time.timestamp() * 1000),
                'createdBy': 'system',
                'lastModifiedBy': 'system',
            },
            'version': 1,
        }

        self.generated_demands.append(demand)
        return demand

    def generate_batch(self) -> List[Dict]:
        """Generate all demand events."""
        events = []

        # Calculate demands per property
        demands_per_property = self.config.num_demands // len(self.properties)
        extra_demands = self.config.num_demands % len(self.properties)

        print(f"Generating {self.config.num_demands} demands...")

        demand_count = 0
        for i, prop in enumerate(self.properties):
            num_demands = demands_per_property + (1 if i < extra_demands else 0)

            for _ in range(num_demands):
                events.append(self.generate_demand(prop))
                demand_count += 1

                if demand_count % 10000 == 0:
                    print(f"  Generated {demand_count} demands")

        # Generate payment updates (30% of demands)
        num_updates = int(len(self.generated_demands) * 0.3)
        print(f"Generating {num_updates} demand updates (payments)...")

        demands_to_update = random.sample(self.generated_demands, min(num_updates, len(self.generated_demands)))
        for i, demand in enumerate(demands_to_update):
            events.append(self.generate_demand(None, is_update=True, previous_demand=demand))
            if (i + 1) % 5000 == 0:
                print(f"  Generated {i + 1} payment updates")

        return events


class DataWriter:
    """Writes generated data to various outputs."""

    def __init__(self, config: GeneratorConfig):
        self.config = config
        self.kafka_producer = None
        self.ch_client = None

    def init_kafka(self):
        """Initialize Kafka producer."""
        if not KAFKA_AVAILABLE:
            raise RuntimeError("kafka-python not installed")

        self.kafka_producer = KafkaProducer(
            bootstrap_servers=self.config.kafka_bootstrap_servers,
            value_serializer=lambda v: json.dumps(v, cls=DateTimeEncoder).encode('utf-8'),
        )

    def init_clickhouse(self):
        """Initialize ClickHouse client."""
        if not CLICKHOUSE_AVAILABLE:
            raise RuntimeError("clickhouse-connect not installed")

        self.ch_client = clickhouse_connect.get_client(
            host=self.config.clickhouse_host,
            port=self.config.clickhouse_port,
            username=self.config.clickhouse_user,
            password=self.config.clickhouse_password,
            database=self.config.clickhouse_database,
        )

    def write_to_kafka(self, property_events: List[Dict], demand_events: List[Dict]):
        """Write events to Kafka topics."""
        self.init_kafka()

        print("Writing property events to Kafka...")
        for i, event in enumerate(property_events):
            self.kafka_producer.send('property-events', event)
            if (i + 1) % 1000 == 0:
                print(f"  Sent {i + 1} property events")

        print("Writing demand events to Kafka...")
        for i, event in enumerate(demand_events):
            self.kafka_producer.send('demand-events', event)
            if (i + 1) % 1000 == 0:
                print(f"  Sent {i + 1} demand events")

        self.kafka_producer.flush()
        print("Kafka write complete")

    def write_to_clickhouse_raw(self, property_events: List[Dict], demand_events: List[Dict]):
        """Write events directly to ClickHouse raw tables."""
        self.init_clickhouse()

        print("Writing property events to ClickHouse raw store...")
        batch_size = 1000
        for i in range(0, len(property_events), batch_size):
            batch = property_events[i:i + batch_size]
            rows = [
                [str(uuid.uuid4()), json.dumps(event, cls=DateTimeEncoder), datetime.now(), 0, 0, False, datetime(1970, 1, 1)]
                for event in batch
            ]
            self.ch_client.insert(
                'property_event_raw',
                rows,
                column_names=['event_id', 'message', 'ingestion_time', 'kafka_offset', 'kafka_partition', 'processed', 'processing_time']
            )
            print(f"  Inserted {min(i + batch_size, len(property_events))} property events")

        print("Writing demand events to ClickHouse raw store...")
        for i in range(0, len(demand_events), batch_size):
            batch = demand_events[i:i + batch_size]
            rows = [
                [str(uuid.uuid4()), json.dumps(event, cls=DateTimeEncoder), datetime.now(), 0, 0, False, datetime(1970, 1, 1)]
                for event in batch
            ]
            self.ch_client.insert(
                'demand_event_raw',
                rows,
                column_names=['event_id', 'message', 'ingestion_time', 'kafka_offset', 'kafka_partition', 'processed', 'processing_time']
            )
            print(f"  Inserted {min(i + batch_size, len(demand_events))} demand events")

        print("ClickHouse write complete")

    def write_to_files(self, property_events: List[Dict], demand_events: List[Dict]):
        """Write events to JSON files."""
        os.makedirs(self.config.output_dir, exist_ok=True)

        property_file = os.path.join(self.config.output_dir, 'property_events.json')
        demand_file = os.path.join(self.config.output_dir, 'demand_events.json')

        print(f"Writing property events to {property_file}...")
        with open(property_file, 'w') as f:
            json.dump(property_events, f, cls=DateTimeEncoder, indent=2)

        print(f"Writing demand events to {demand_file}...")
        with open(demand_file, 'w') as f:
            json.dump(demand_events, f, cls=DateTimeEncoder, indent=2)

        print("File write complete")

    def write(self, property_events: List[Dict], demand_events: List[Dict]):
        """Write events based on configured output mode."""
        if self.config.output_mode == 'kafka':
            self.write_to_kafka(property_events, demand_events)
        elif self.config.output_mode == 'clickhouse':
            self.write_to_clickhouse_raw(property_events, demand_events)
        elif self.config.output_mode == 'file':
            self.write_to_files(property_events, demand_events)
        else:
            raise ValueError(f"Unknown output mode: {self.config.output_mode}")


def main():
    parser = argparse.ArgumentParser(description='Generate test data for Property Tax Pipeline')
    parser.add_argument('--properties', type=int, default=10000, help='Number of properties to generate')
    parser.add_argument('--demands', type=int, default=70000, help='Number of demands to generate')
    parser.add_argument('--update-pct', type=float, default=0.3, help='Percentage of records to update (0-1)')
    parser.add_argument('--output', choices=['kafka', 'clickhouse', 'file'], default='clickhouse', help='Output mode')
    parser.add_argument('--output-dir', default='./test_data', help='Output directory for file mode')
    parser.add_argument('--kafka-servers', default='localhost:9092', help='Kafka bootstrap servers')
    parser.add_argument('--ch-host', default='localhost', help='ClickHouse host')
    parser.add_argument('--ch-port', type=int, default=8123, help='ClickHouse port')
    parser.add_argument('--ch-user', default='admin', help='ClickHouse user')
    parser.add_argument('--ch-password', default='admin123', help='ClickHouse password')
    parser.add_argument('--ch-database', default='property_tax', help='ClickHouse database')

    args = parser.parse_args()

    config = GeneratorConfig(
        num_properties=args.properties,
        num_demands=args.demands,
        update_percentage=args.update_pct,
        kafka_bootstrap_servers=args.kafka_servers,
        clickhouse_host=args.ch_host,
        clickhouse_port=args.ch_port,
        clickhouse_user=args.ch_user,
        clickhouse_password=args.ch_password,
        clickhouse_database=args.ch_database,
        output_mode=args.output,
        output_dir=args.output_dir,
    )

    print("=" * 60)
    print("Property Tax Test Data Generator")
    print("=" * 60)
    print(f"Properties: {config.num_properties}")
    print(f"Demands: {config.num_demands}")
    print(f"Update percentage: {config.update_percentage * 100}%")
    print(f"Output mode: {config.output_mode}")
    print("=" * 60)

    # Generate properties
    property_gen = PropertyGenerator(config)
    property_events = property_gen.generate_batch()
    print(f"Total property events: {len(property_events)}")

    # Generate demands
    demand_gen = DemandGenerator(config, property_gen.generated_properties)
    demand_events = demand_gen.generate_batch()
    print(f"Total demand events: {len(demand_events)}")

    # Write output
    writer = DataWriter(config)
    writer.write(property_events, demand_events)

    print("=" * 60)
    print("Data generation complete!")
    print("=" * 60)


if __name__ == '__main__':
    main()
