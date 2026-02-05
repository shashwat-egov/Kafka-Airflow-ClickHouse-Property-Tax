"""
Property Transformer

Transforms raw property JSON events into CollapsingMergeTree-compatible rows.
Handles flattening of units, owners, and address arrays.
Generates +1/-1 rows based on INSERT vs UPDATE detection.
"""

import json
import logging
from typing import List, Dict, Any, Optional, Tuple
from datetime import datetime
from decimal import Decimal
import uuid

logger = logging.getLogger(__name__)


class PropertyTransformer:
    """
    Transforms property events into collapsing merge tree rows.

    Mutation Strategy:
    - If createdTime == lastModifiedTime -> INSERT (single +1 row)
    - If createdTime != lastModifiedTime -> UPDATE (one -1 row for previous state, one +1 row for new state)
    """

    def __init__(self, clickhouse_client=None):
        self.ch_client = clickhouse_client

    def parse_timestamp(self, ts: Any) -> Optional[datetime]:
        """Parse timestamp from various formats."""
        if ts is None:
            return None
        if isinstance(ts, datetime):
            return ts
        if isinstance(ts, (int, float)):
            # Assume milliseconds epoch
            return datetime.fromtimestamp(ts / 1000)
        if isinstance(ts, str):
            try:
                return datetime.fromisoformat(ts.replace('Z', '+00:00'))
            except ValueError:
                try:
                    return datetime.fromtimestamp(int(ts) / 1000)
                except ValueError:
                    return None
        return None

    def parse_date(self, d: Any) -> Optional[str]:
        """Parse date from various formats."""
        if d is None:
            return None
        if isinstance(d, str):
            return d[:10] if len(d) >= 10 else d
        if isinstance(d, datetime):
            return d.strftime('%Y-%m-%d')
        if isinstance(d, (int, float)):
            return datetime.fromtimestamp(d / 1000).strftime('%Y-%m-%d')
        return None

    def safe_decimal(self, value: Any, default: Decimal = Decimal('0')) -> Decimal:
        """Safely convert value to Decimal."""
        if value is None:
            return default
        try:
            return Decimal(str(value))
        except (ValueError, TypeError):
            return default

    def safe_int(self, value: Any, default: int = 0) -> int:
        """Safely convert value to int."""
        if value is None:
            return default
        try:
            return int(value)
        except (ValueError, TypeError):
            return default

    def is_insert_operation(self, event: Dict) -> bool:
        """
        Determine if this is an INSERT or UPDATE operation.

        Returns True if createdTime == lastModifiedTime (INSERT)
        Returns False if createdTime != lastModifiedTime (UPDATE)
        """
        created = self.parse_timestamp(event.get('auditDetails', {}).get('createdTime'))
        modified = self.parse_timestamp(event.get('auditDetails', {}).get('lastModifiedTime'))

        if created is None or modified is None:
            # Default to INSERT if we can't determine
            return True

        # Compare timestamps (allow small tolerance for same-second operations)
        diff = abs((modified - created).total_seconds())
        return diff < 1  # Within 1 second = INSERT

    def transform_property(
        self,
        event: Dict,
        existing_state: Optional[Dict] = None
    ) -> List[Dict]:
        """
        Transform a property event into CollapsingMergeTree rows.

        Args:
            event: Parsed property JSON event
            existing_state: Current state from ClickHouse (for UPDATE operations)

        Returns:
            List of rows (1 for INSERT, 2 for UPDATE)
        """
        rows = []
        is_insert = self.is_insert_operation(event)

        tenant_id = event.get('tenantId', '')
        property_id = event.get('propertyId', '')

        audit = event.get('auditDetails', {})
        created_time = self.parse_timestamp(audit.get('createdTime')) or datetime.now()
        modified_time = self.parse_timestamp(audit.get('lastModifiedTime')) or created_time

        # Build the new state row
        new_row = {
            'tenant_id': tenant_id,
            'property_id': property_id,
            'property_type': event.get('propertyType', ''),
            'usage_category': event.get('usageCategory', ''),
            'usage_sub_category': event.get('usageSubCategory', ''),
            'property_sub_type': event.get('propertySubType', ''),
            'ownership_category': event.get('ownershipCategory', ''),
            'status': event.get('status', ''),
            'land_area': self.safe_decimal(event.get('landArea')),
            'super_built_up_area': self.safe_decimal(event.get('superBuiltUpArea')),
            'no_of_floors': self.safe_int(event.get('noOfFloors')),
            'locality_code': event.get('address', {}).get('locality', {}).get('code', ''),
            'ward_code': event.get('address', {}).get('ward', {}).get('code', ''),
            'zone_code': event.get('address', {}).get('zone', {}).get('code', ''),
            'created_time': created_time,
            'last_modified_time': modified_time,
            'created_by': audit.get('createdBy', ''),
            'last_modified_by': audit.get('lastModifiedBy', ''),
            'acknowledgement_number': event.get('acknowldgementNumber', ''),
            'assessment_number': event.get('assessmentNumber', ''),
            'financial_year': event.get('financialYear', ''),
            'source': event.get('source', ''),
            'channel': event.get('channel', ''),
            'version': self.safe_int(event.get('version', 1)),
            'sign': 1
        }

        if not is_insert and existing_state:
            # For UPDATE: first add -1 row for previous state
            cancel_row = existing_state.copy()
            cancel_row['sign'] = -1
            rows.append(cancel_row)

        rows.append(new_row)
        return rows

    def transform_units(
        self,
        event: Dict,
        existing_units: Optional[List[Dict]] = None
    ) -> List[Dict]:
        """
        Transform property units into CollapsingMergeTree rows.

        Args:
            event: Parsed property JSON event
            existing_units: Current unit states from ClickHouse

        Returns:
            List of unit rows with appropriate signs
        """
        rows = []
        is_insert = self.is_insert_operation(event)

        tenant_id = event.get('tenantId', '')
        property_id = event.get('propertyId', '')
        units = event.get('units', []) or []

        audit = event.get('auditDetails', {})
        created_time = self.parse_timestamp(audit.get('createdTime')) or datetime.now()
        modified_time = self.parse_timestamp(audit.get('lastModifiedTime')) or created_time

        # Create a map of existing units by unit_id for UPDATE handling
        existing_map = {}
        if existing_units:
            for unit in existing_units:
                existing_map[unit.get('unit_id', '')] = unit

        processed_unit_ids = set()

        for unit in units:
            unit_id = unit.get('id', str(uuid.uuid4()))
            processed_unit_ids.add(unit_id)

            new_row = {
                'tenant_id': tenant_id,
                'property_id': property_id,
                'unit_id': unit_id,
                'floor_no': self.safe_int(unit.get('floorNo', 0)),
                'unit_type': unit.get('unitType', ''),
                'usage_category': unit.get('usageCategory', ''),
                'occupancy_type': unit.get('occupancyType', ''),
                'occupancy_date': self.parse_date(unit.get('occupancyDate')),
                'constructed_area': self.safe_decimal(unit.get('constructionDetail', {}).get('builtUpArea')),
                'carpet_area': self.safe_decimal(unit.get('constructionDetail', {}).get('carpetArea')),
                'arv': self.safe_decimal(unit.get('arv')),
                'active': unit.get('active', True),
                'created_time': created_time,
                'last_modified_time': modified_time,
                'version': self.safe_int(event.get('version', 1)),
                'sign': 1
            }

            if not is_insert and unit_id in existing_map:
                # Cancel previous state
                cancel_row = existing_map[unit_id].copy()
                cancel_row['sign'] = -1
                rows.append(cancel_row)

            rows.append(new_row)

        # Handle removed units (in existing but not in new)
        if not is_insert and existing_units:
            for unit in existing_units:
                unit_id = unit.get('unit_id', '')
                if unit_id and unit_id not in processed_unit_ids:
                    # Unit was removed - add -1 row
                    cancel_row = unit.copy()
                    cancel_row['sign'] = -1
                    rows.append(cancel_row)

        return rows

    def transform_owners(
        self,
        event: Dict,
        existing_owners: Optional[List[Dict]] = None
    ) -> List[Dict]:
        """
        Transform property owners into CollapsingMergeTree rows.
        """
        rows = []
        is_insert = self.is_insert_operation(event)

        tenant_id = event.get('tenantId', '')
        property_id = event.get('propertyId', '')
        owners = event.get('owners', []) or []

        audit = event.get('auditDetails', {})
        created_time = self.parse_timestamp(audit.get('createdTime')) or datetime.now()
        modified_time = self.parse_timestamp(audit.get('lastModifiedTime')) or created_time

        existing_map = {}
        if existing_owners:
            for owner in existing_owners:
                existing_map[owner.get('owner_uuid', '')] = owner

        processed_owner_ids = set()

        for owner in owners:
            owner_uuid = owner.get('uuid', str(uuid.uuid4()))
            processed_owner_ids.add(owner_uuid)

            new_row = {
                'tenant_id': tenant_id,
                'property_id': property_id,
                'owner_uuid': owner_uuid,
                'owner_type': owner.get('ownerType', ''),
                'name': owner.get('name', ''),
                'mobile_number': owner.get('mobileNumber', ''),
                'email_id': owner.get('emailId', ''),
                'gender': owner.get('gender', ''),
                'father_or_husband_name': owner.get('fatherOrHusbandName', ''),
                'relationship': owner.get('relationship', ''),
                'id_type': owner.get('identifierType', ''),
                'id_number': owner.get('identifierNumber', ''),
                'ownership_percentage': self.safe_decimal(owner.get('ownerShipPercentage', 100)),
                'is_primary_owner': owner.get('isPrimaryOwner', False),
                'status': owner.get('status', ''),
                'active': owner.get('active', True),
                'institution_name': owner.get('institutionName', ''),
                'institution_type': owner.get('institutionType', ''),
                'institution_designation': owner.get('institutionDesignation', ''),
                'created_time': created_time,
                'last_modified_time': modified_time,
                'version': self.safe_int(event.get('version', 1)),
                'sign': 1
            }

            if not is_insert and owner_uuid in existing_map:
                cancel_row = existing_map[owner_uuid].copy()
                cancel_row['sign'] = -1
                rows.append(cancel_row)

            rows.append(new_row)

        # Handle removed owners
        if not is_insert and existing_owners:
            for owner in existing_owners:
                owner_uuid = owner.get('owner_uuid', '')
                if owner_uuid and owner_uuid not in processed_owner_ids:
                    cancel_row = owner.copy()
                    cancel_row['sign'] = -1
                    rows.append(cancel_row)

        return rows

    def transform_address(
        self,
        event: Dict,
        existing_address: Optional[Dict] = None
    ) -> List[Dict]:
        """
        Transform property address into CollapsingMergeTree rows.
        """
        rows = []
        is_insert = self.is_insert_operation(event)

        tenant_id = event.get('tenantId', '')
        property_id = event.get('propertyId', '')
        address = event.get('address', {}) or {}

        if not address:
            return rows

        audit = event.get('auditDetails', {})
        created_time = self.parse_timestamp(audit.get('createdTime')) or datetime.now()
        modified_time = self.parse_timestamp(audit.get('lastModifiedTime')) or created_time

        geo = address.get('geoLocation', {}) or {}
        locality = address.get('locality', {}) or {}

        new_row = {
            'tenant_id': tenant_id,
            'property_id': property_id,
            'door_no': address.get('doorNo', ''),
            'building_name': address.get('buildingName', ''),
            'street': address.get('street', ''),
            'landmark': address.get('landmark', ''),
            'city': address.get('city', ''),
            'pincode': address.get('pincode', ''),
            'latitude': self.safe_decimal(geo.get('latitude', 0)),
            'longitude': self.safe_decimal(geo.get('longitude', 0)),
            'locality_code': locality.get('code', ''),
            'locality_name': locality.get('name', ''),
            'created_time': created_time,
            'last_modified_time': modified_time,
            'version': self.safe_int(event.get('version', 1)),
            'sign': 1
        }

        if not is_insert and existing_address:
            cancel_row = existing_address.copy()
            cancel_row['sign'] = -1
            rows.append(cancel_row)

        rows.append(new_row)
        return rows

    def transform_event(self, raw_message: str) -> Dict[str, List[Dict]]:
        """
        Transform a raw JSON event into all related entity rows.

        Args:
            raw_message: Raw JSON string from Kafka

        Returns:
            Dictionary with keys: 'property', 'units', 'owners', 'address'
            Each value is a list of rows to insert
        """
        try:
            event = json.loads(raw_message)
        except json.JSONDecodeError as e:
            logger.error(f"Failed to parse JSON: {e}")
            return {'property': [], 'units': [], 'owners': [], 'address': []}

        # Get existing states if this is an update
        existing_property = None
        existing_units = None
        existing_owners = None
        existing_address = None

        if self.ch_client and not self.is_insert_operation(event):
            tenant_id = event.get('tenantId', '')
            property_id = event.get('propertyId', '')

            # Fetch existing property state
            existing_property = self.ch_client.get_existing_record(
                'property_ch',
                ['tenant_id', 'property_id'],
                {'tenant_id': tenant_id, 'property_id': property_id}
            )

            # Fetch existing units
            existing_units = self._get_existing_units(tenant_id, property_id)

            # Fetch existing owners
            existing_owners = self._get_existing_owners(tenant_id, property_id)

            # Fetch existing address
            existing_address = self.ch_client.get_existing_record(
                'address_ch',
                ['tenant_id', 'property_id'],
                {'tenant_id': tenant_id, 'property_id': property_id}
            )

        return {
            'property': self.transform_property(event, existing_property),
            'units': self.transform_units(event, existing_units),
            'owners': self.transform_owners(event, existing_owners),
            'address': self.transform_address(event, existing_address)
        }

    def _get_existing_units(self, tenant_id: str, property_id: str) -> List[Dict]:
        """Fetch existing units for a property."""
        if not self.ch_client:
            return []

        query = """
            SELECT *
            FROM unit_ch
            WHERE tenant_id = {tenant_id:String}
              AND property_id = {property_id:String}
            GROUP BY tenant_id, property_id, unit_id
            HAVING sum(sign) > 0
        """
        return self.ch_client.query(query, {
            'tenant_id': tenant_id,
            'property_id': property_id
        })

    def _get_existing_owners(self, tenant_id: str, property_id: str) -> List[Dict]:
        """Fetch existing owners for a property."""
        if not self.ch_client:
            return []

        query = """
            SELECT *
            FROM owner_ch
            WHERE tenant_id = {tenant_id:String}
              AND property_id = {property_id:String}
            GROUP BY tenant_id, property_id, owner_uuid
            HAVING sum(sign) > 0
        """
        return self.ch_client.query(query, {
            'tenant_id': tenant_id,
            'property_id': property_id
        })

    def batch_transform(
        self,
        events: List[Dict]
    ) -> Tuple[List[Dict], List[Dict], List[Dict], List[Dict]]:
        """
        Transform a batch of events.

        Args:
            events: List of dicts with 'event_id', 'message', 'ingestion_time'

        Returns:
            Tuple of (property_rows, unit_rows, owner_rows, address_rows)
        """
        all_properties = []
        all_units = []
        all_owners = []
        all_addresses = []

        for event in events:
            result = self.transform_event(event['message'])
            all_properties.extend(result['property'])
            all_units.extend(result['units'])
            all_owners.extend(result['owners'])
            all_addresses.extend(result['address'])

        return all_properties, all_units, all_owners, all_addresses
