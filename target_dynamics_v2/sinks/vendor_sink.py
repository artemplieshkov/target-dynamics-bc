from typing import List

from target_dynamics_v2.client import DynamicsClient
from target_dynamics_v2.mappers.vendor_schema_mapper import VendorSchemaMapper
from target_dynamics_v2.sinks.base_sinks import DynamicsBaseBatchSinkBatchUpsert

class VendorSink(DynamicsBaseBatchSinkBatchUpsert):
    name = "Vendors"
    record_type = "Vendors"

    def _get_output_currency(self, record: dict, payload: dict, company: dict):
        if currency_id := payload.get("currencyId"):
            found_currency = next(
                (currency for currency in company.get("currencies", []) if currency.get("id") == currency_id),
                None
            )
            if found_currency:
                return found_currency.get("code") or found_currency.get("displayName") or found_currency.get("id")

        if currency_code := payload.get("currencyCode"):
            return currency_code

        return record.get("currency") or record.get("currencyName") or record.get("currencyId")

    def preprocess_batch(self, records: List[dict]):
        # fetch reference data related to existing vendors
        filter_mappings = [
            {"field_from": "id", "field_to": "id", "should_quote": False},
            {"field_from": "vendorNumber", "field_to": "number", "should_quote": True}
        ]

        existing_company_vendors = self.dynamics_client.get_existing_entities_for_records(
            self._target.reference_data.get("companies", []),
            self.record_type,
            records,
            filter_mappings,
            expand="defaultDimensions"
        )

        self.reference_data = {**self._target.reference_data, self.name: existing_company_vendors}

    def process_batch_record(self, record: dict) -> dict:
        # perform the mapping
        mapped_record = VendorSchemaMapper(record, self, self.reference_data)
        payload = mapped_record.to_dynamics()

        request_params = DynamicsClient.get_entity_upsert_request_params(self.record_type, mapped_record.company["id"], payload.get("id"))

        default_dimensions_requests = []
        if mapped_record.existing_record and payload.get("defaultDimensions"):
            default_dimensions = payload.pop("defaultDimensions")
            default_dimensions_requests = DynamicsClient.create_default_dimensions_requests(
                self.record_type,
                mapped_record.company["id"],
                payload["id"],
                default_dimensions
            )

        records = [{"payload": payload, "request_params": request_params }]
        records += default_dimensions_requests

        # BC resets city and state when it receives postalCode or a new country, so they have to be sent again
        address_to_resend = {}
        if "postalCode" in payload or "country" in payload:
            address = mapped_record.get_source_address()
            existing_vendor = mapped_record.existing_record or {}
            for field in ("city", "state"):
                if value := address.get(field) or existing_vendor.get(field):
                    address_to_resend[field] = value

        return {
            "records": records,
            "address_to_resend": address_to_resend,
            "state_fields": {
                "name": record.get("vendorName"),
                "mapField": self._get_output_currency(record, payload, mapped_record.company),
                "companyId": mapped_record.company["id"],
            },
        }

    def handle_non_atomic_batch_response(self, responses: List[dict], records: List[dict], raw_records: List[dict]) -> dict:
        self._resend_address(responses, records)
        return super().handle_non_atomic_batch_response(responses, records, raw_records)

    def _resend_address(self, responses: List[dict], records: List[dict]) -> None:
        """Sends city and state in a separate PATCH for vendors saved with a postalCode or country."""
        requests_data = []
        for response, record in zip(responses, records):
            if record["address_to_resend"] and response["status"] in [200, 201]:
                request_params = DynamicsClient.get_entity_upsert_request_params(
                    self.record_type, record["state_fields"]["companyId"], response["body"]["id"]
                )
                requests_data.append({**request_params, "body": record["address_to_resend"]})

        # The vendors are already saved: a failure here must not lose their ids
        try:
            for response in self.dynamics_client.make_batch_request(requests_data):
                if response["status"] >= 400:
                    self.logger.error(f"Could not resend vendor city/state: {response.get('body')}")
        except Exception as exc:
            self.logger.error(f"Could not resend vendor city/state: {exc}")
