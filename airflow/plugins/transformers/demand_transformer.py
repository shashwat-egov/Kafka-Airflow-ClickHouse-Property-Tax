"""
Demand Transformer

Transforms raw demand JSON events into CollapsingMergeTree-compatible rows.
Handles flattening of demandDetails array.
Generates +1/-1 rows based on INSERT vs UPDATE detection.
"""

import json
import logging
from typing import List, Dict, Any, Optional, Tuple
from datetime import datetime
from decimal import Decimal
import uuid

logger = logging.getLogger(__name__)


class DemandTransformer:
    """
    Transforms demand events into collapsing merge tree rows.

    Mutation Strategy:
    - If createdTime == lastModifiedTime -> INSERT (single +1 row)
    - If createdTime != lastModifiedTime -> UPDATE (one -1 row, one +1 row)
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
        """
        created = self.parse_timestamp(event.get('auditDetails', {}).get('createdTime'))
        modified = self.parse_timestamp(event.get('auditDetails', {}).get('lastModifiedTime'))

        if created is None or modified is None:
            return True

        diff = abs((modified - created).total_seconds())
        return diff < 1

    def transform_demand(
        self,
        event: Dict,
        existing_state: Optional[Dict] = None
    ) -> List[Dict]:
        """
        Transform a demand event into CollapsingMergeTree rows.
        """
        rows = []
        is_insert = self.is_insert_operation(event)

        tenant_id = event.get('tenantId', '')
        demand_id = event.get('id', '')

        audit = event.get('auditDetails', {})
        created_time = self.parse_timestamp(audit.get('createdTime')) or datetime.now()
        modified_time = self.parse_timestamp(audit.get('lastModifiedTime')) or created_time

        payer = event.get('payer', {}) or {}

        new_row = {
            'tenant_id': tenant_id,
            'demand_id': demand_id,
            'property_id': event.get('consumerCode', '').split(':')[0] if ':' in event.get('consumerCode', '') else event.get('consumerCode', ''),
            'consumer_code': event.get('consumerCode', ''),
            'business_service': event.get('businessService', ''),
            'tax_period_from': self.parse_date(event.get('taxPeriodFrom')),
            'tax_period_to': self.parse_date(event.get('taxPeriodTo')),
            'bill_expiry_time': self.parse_timestamp(event.get('billExpiryTime')),
            'financial_year': self._extract_financial_year(event.get('taxPeriodFrom')),
            'status': event.get('status', ''),
            'is_payment_completed': event.get('isPaymentCompleted', False),
            'minimum_amount_payable': self.safe_decimal(event.get('minimumAmountPayable')),
            'payer_name': payer.get('name', ''),
            'payer_mobile': payer.get('mobileNumber', ''),
            'payer_email': payer.get('emailId', ''),
            'created_time': created_time,
            'last_modified_time': modified_time,
            'created_by': audit.get('createdBy', ''),
            'last_modified_by': audit.get('lastModifiedBy', ''),
            'version': self.safe_int(event.get('version', 1)),
            'sign': 1
        }

        if not is_insert and existing_state:
            cancel_row = existing_state.copy()
            cancel_row['sign'] = -1
            rows.append(cancel_row)

        rows.append(new_row)
        return rows

    def transform_demand_details(
        self,
        event: Dict,
        existing_details: Optional[List[Dict]] = None
    ) -> List[Dict]:
        """
        Transform demand details into CollapsingMergeTree rows.
        """
        rows = []
        is_insert = self.is_insert_operation(event)

        tenant_id = event.get('tenantId', '')
        demand_id = event.get('id', '')
        property_id = event.get('consumerCode', '').split(':')[0] if ':' in event.get('consumerCode', '') else event.get('consumerCode', '')
        details = event.get('demandDetails', []) or []

        audit = event.get('auditDetails', {})
        created_time = self.parse_timestamp(audit.get('createdTime')) or datetime.now()
        modified_time = self.parse_timestamp(audit.get('lastModifiedTime')) or created_time

        existing_map = {}
        if existing_details:
            for detail in existing_details:
                existing_map[detail.get('tax_head_code', '')] = detail

        processed_tax_heads = set()

        for detail in details:
            tax_head_code = detail.get('taxHeadMasterCode', '')
            processed_tax_heads.add(tax_head_code)

            new_row = {
                'tenant_id': tenant_id,
                'demand_id': demand_id,
                'tax_head_code': tax_head_code,
                'property_id': property_id,
                'tax_head_master_id': detail.get('taxHeadMasterId', ''),
                'tax_head_category': self._categorize_tax_head(tax_head_code),
                'tax_amount': self.safe_decimal(detail.get('taxAmount')),
                'collection_amount': self.safe_decimal(detail.get('collectionAmount')),
                'tax_period_from': self.parse_date(event.get('taxPeriodFrom')),
                'tax_period_to': self.parse_date(event.get('taxPeriodTo')),
                'financial_year': self._extract_financial_year(event.get('taxPeriodFrom')),
                'created_time': created_time,
                'last_modified_time': modified_time,
                'version': self.safe_int(event.get('version', 1)),
                'sign': 1
            }

            if not is_insert and tax_head_code in existing_map:
                cancel_row = existing_map[tax_head_code].copy()
                cancel_row['sign'] = -1
                rows.append(cancel_row)

            rows.append(new_row)

        # Handle removed details
        if not is_insert and existing_details:
            for detail in existing_details:
                tax_head_code = detail.get('tax_head_code', '')
                if tax_head_code and tax_head_code not in processed_tax_heads:
                    cancel_row = detail.copy()
                    cancel_row['sign'] = -1
                    rows.append(cancel_row)

        return rows

    def _extract_financial_year(self, tax_period_from: Any) -> str:
        """Extract financial year from tax period."""
        if tax_period_from is None:
            return ''

        dt = None
        if isinstance(tax_period_from, datetime):
            dt = tax_period_from
        elif isinstance(tax_period_from, (int, float)):
            dt = datetime.fromtimestamp(tax_period_from / 1000)
        elif isinstance(tax_period_from, str):
            try:
                dt = datetime.fromisoformat(tax_period_from.replace('Z', '+00:00'))
            except ValueError:
                try:
                    dt = datetime.fromtimestamp(int(tax_period_from) / 1000)
                except ValueError:
                    return ''

        if dt is None:
            return ''

        # Financial year: April to March
        year = dt.year
        month = dt.month

        if month >= 4:
            return f"{year}-{(year + 1) % 100:02d}"
        else:
            return f"{year - 1}-{year % 100:02d}"

    def _categorize_tax_head(self, tax_head_code: str) -> str:
        """Categorize tax head based on code pattern."""
        code_upper = tax_head_code.upper()

        if 'PENALTY' in code_upper:
            return 'PENALTY'
        elif 'INTEREST' in code_upper:
            return 'INTEREST'
        elif 'REBATE' in code_upper:
            return 'REBATE'
        elif 'EXEMPTION' in code_upper:
            return 'EXEMPTION'
        elif 'CESS' in code_upper:
            return 'CESS'
        elif 'ADVANCE' in code_upper:
            return 'ADVANCE'
        elif 'ARREAR' in code_upper:
            return 'ARREAR'
        else:
            return 'TAX'

    def transform_event(self, raw_message: str) -> Dict[str, List[Dict]]:
        """
        Transform a raw JSON event into demand and demand_detail rows.
        """
        try:
            event = json.loads(raw_message)
        except json.JSONDecodeError as e:
            logger.error(f"Failed to parse JSON: {e}")
            return {'demand': [], 'demand_details': []}

        existing_demand = None
        existing_details = None

        if self.ch_client and not self.is_insert_operation(event):
            tenant_id = event.get('tenantId', '')
            demand_id = event.get('id', '')

            existing_demand = self.ch_client.get_existing_record(
                'demand_ch',
                ['tenant_id', 'demand_id'],
                {'tenant_id': tenant_id, 'demand_id': demand_id}
            )

            existing_details = self._get_existing_details(tenant_id, demand_id)

        return {
            'demand': self.transform_demand(event, existing_demand),
            'demand_details': self.transform_demand_details(event, existing_details)
        }

    def _get_existing_details(self, tenant_id: str, demand_id: str) -> List[Dict]:
        """Fetch existing demand details."""
        if not self.ch_client:
            return []

        query = """
            SELECT *
            FROM demand_detail_ch
            WHERE tenant_id = {tenant_id:String}
              AND demand_id = {demand_id:String}
            GROUP BY tenant_id, demand_id, tax_head_code
            HAVING sum(sign) > 0
        """
        return self.ch_client.query(query, {
            'tenant_id': tenant_id,
            'demand_id': demand_id
        })

    def batch_transform(
        self,
        events: List[Dict]
    ) -> Tuple[List[Dict], List[Dict]]:
        """
        Transform a batch of demand events.

        Returns:
            Tuple of (demand_rows, demand_detail_rows)
        """
        all_demands = []
        all_details = []

        for event in events:
            result = self.transform_event(event['message'])
            all_demands.extend(result['demand'])
            all_details.extend(result['demand_details'])

        return all_demands, all_details
