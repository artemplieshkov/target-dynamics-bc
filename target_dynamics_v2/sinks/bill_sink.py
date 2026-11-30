import json
from typing import Dict, List

from target_dynamics_v2.client import DynamicsClient
from target_dynamics_v2.mappers.bill_schema_mapper import BillSchemaMapper
from target_dynamics_v2.sinks.base_sinks import DynamicsBaseBatchSinkSingleUpsert
from target_hotglue.common import HGJSONEncoder


class BillSink(DynamicsBaseBatchSinkSingleUpsert):
    name = "Bills"
    record_type = "purchaseInvoices"

    def preprocess_batch(self, records: List[dict]):
        # fetch reference data related to existing customers
        # get bills for company, filter by id, number, vendorInvoiceNumber
        bill_filter_mappings = [
            {"field_from": "id", "field_to": "id", "should_quote": False},
            {"field_from": "transactionNumber", "field_to": "number", "should_quote": True},
            {"field_from": "billNumber", "field_to": "vendorInvoiceNumber", "should_quote": True},
        ]
        existing_company_bills = self.dynamics_client.get_existing_entities_for_records(
            self._target.reference_data.get("companies", []),
            self.record_type,
            records,
            bill_filter_mappings,
            expand="dimensionSetLines, purchaseInvoiceLines($expand=dimensionSetLines), attachments"
        )

        # get vendors for company, filter by id, number, displayName
        vendor_filter_mappings = [
            {"field_from": "vendorId", "field_to": "id", "should_quote": False},
            {"field_from": "vendorExternalId", "field_to": "number", "should_quote": True},
            {"field_from": "vendorName", "field_to": "displayName", "should_quote": True},
        ]
        existing_company_vendors = self.dynamics_client.get_existing_entities_for_records(
            self._target.reference_data.get("companies", []),
            "Vendors",
            records,
            vendor_filter_mappings
        )

        # get items
        items_set = set()
        # remove duplicated items across all records
        for record in records:
            items_set.update((line_item.get("itemId"), line_item.get("itemExternalId"), line_item.get("itemName"), record.get("subsidiaryId"), record.get("subsidiaryName")) for line_item in record.get("lineItems", []))
        # make a list of unique items
        items = [{"itemId": item[0], "itemExternalId": item[1], "itemName": item[2], "subsidiaryId": item[3], "subsidiaryName": item[4]} for item in items_set]
        sorted_items = sorted(items, key=lambda item: (item.get("itemId"), item.get("itemExternalId"), item.get("itemName"), item.get("subsidiaryId"), item.get("subsidiaryName")))
        item_filter_mappings = [
            {"field_from": "itemId", "field_to": "id", "should_quote": False},
            {"field_from": "itemExternalId", "field_to": "number", "should_quote": True},
            {"field_from": "itemName", "field_to": "displayName", "should_quote": True},
        ]
        existing_company_items = self.dynamics_client.get_existing_entities_for_records(
            self._target.reference_data.get("companies", []),
            "Items",
            sorted_items,
            item_filter_mappings
        ) if items else []

        self.reference_data = {**self._target.reference_data, self.name: existing_company_bills, "Vendors": existing_company_vendors, "Items": existing_company_items}

    def process_batch_record(self, record: dict) -> dict:
        # perform the mapping
        return BillSchemaMapper(record, self, self.reference_data).to_dynamics()

    def upsert_record(self, record: Dict) -> tuple[str, bool, Dict]:
        state = {}
        externalId = record.pop("externalId", None)
        payload = record["payload"]


        if externalId:
            state["externalId"] = externalId
        
        company_id = record["company_id"]
        company_name = record.get("company_name")
        header_odata_fields = record.get("header_odata_fields") or {}
        page_service = self.config.get("purchase_invoice_page_service")
        purchase_documents_service = self.config.get("purchase_documents_service")
        if header_odata_fields and not company_name:
            state["error"] = f"Cannot write {sorted(header_odata_fields)}: BC company name unknown for company {company_id}"
            state["record"] = json.dumps(record, cls=HGJSONEncoder, sort_keys=True)
            return None, False, state
        doc_amount_fields = sorted({"docAmountInclVat", "docAmountVat"} & set(header_odata_fields))
        if doc_amount_fields and not page_service:
            # Fail before creating anything rather than leave a BC invoice without the amount.
            state["error"] = (
                f"{', '.join(doc_amount_fields)} set but target config 'purchase_invoice_page_service' is missing - "
                "publish Page 51 (Purchase Invoice) as an OData web service in BC and put its Service Name there"
            )
            state["record"] = json.dumps(record, cls=HGJSONEncoder, sort_keys=True)
            return None, False, state
        if "yourReference" in header_odata_fields and not purchase_documents_service:
            # Fail before creating anything rather than leave a BC invoice without Your Reference.
            state["error"] = (
                "yourReference is set but target config 'purchase_documents_service' is missing - "
                "put the Service Name of the purchaseDocuments OData web service from BC Web Services there"
            )
            state["record"] = json.dumps(record, cls=HGJSONEncoder, sort_keys=True)
            return None, False, state

        bill_id = payload.pop("id", None)
        is_update = bill_id is not None
        bill_dimensions = payload.pop("dimensionSetLines", [])
        bill_lines = payload.pop("purchaseInvoiceLines", [])
        attachments = payload.pop("attachments", [])

        # create/update bill
        request_params = DynamicsClient.get_entity_upsert_request_params(self.record_type, company_id, bill_id)
        bill_upsert_request_data = [{ **request_params, "body": payload }]
        bill_upsert_response = self.dynamics_client.make_batch_request(bill_upsert_request_data)[0]

        if bill_upsert_response.get("status") not in [200, 201]:
            state["error"] = bill_upsert_response.get("body", {}).get("error")
            state["record"] = json.dumps(record, cls=HGJSONEncoder, sort_keys=True)
            # Not send bill_id on error responses
            return None, False, state
        
        bill_id = bill_upsert_response["body"]["id"]

        # we have to re-fetch the bill otherwise we don't get the inherited dimensionSetLines from the Vendor
        _, _, bills = self.dynamics_client.get_entities(self.record_type, url_params={"companyId": company_id}, filters={"id": [bill_id]}, expand="dimensionSetLines")
        upserted_bill = bills[0]

        # header fields the API v2.0 purchaseInvoice doesn't expose (ODataV4 web services)
        odata_errors = []
        if "yourReference" in header_odata_fields:
            odata_errors.append(self.dynamics_client.update_purchase_document_your_reference(
                company_name, purchase_documents_service, bill_id, header_odata_fields["yourReference"]
            ))
        if doc_amount_fields:
            odata_errors.append(self.dynamics_client.update_purchase_invoice_doc_amounts(
                company_name,
                page_service,
                upserted_bill["number"],
                amount_incl_vat=header_odata_fields.get("docAmountInclVat"),
                amount_vat=header_odata_fields.get("docAmountVat"),
            ))
        odata_errors = [error for error in odata_errors if error]
        if odata_errors:
            state["error"] = "\n".join(odata_errors)
            state["record"] = json.dumps(record, cls=HGJSONEncoder, sort_keys=True)
            if not is_update:
                self.delete_bill(bill_id, company_id)
            return None, False, state

        # create/update bill dimensions
        if bill_dimensions:
            existing_bill_dimensions = upserted_bill.get("dimensionSetLines", [])
            bill_dimensions_requests = DynamicsClient.create_dimension_set_lines_requests("purchaseInvoicesDimensionSetLines", company_id, bill_id, bill_dimensions, existing_bill_dimensions)
            bill_dimensions_upsert_responses = self.dynamics_client.make_batch_request(bill_dimensions_requests)

            for bill_dimensions_upsert_response in bill_dimensions_upsert_responses:
                if bill_dimensions_upsert_response["status"] not in [200, 201]:
                    state["error"] = bill_dimensions_upsert_response.get("body", {}).get("error")
                    state["record"] = json.dumps(record, cls=HGJSONEncoder, sort_keys=True)
                    if not is_update:
                        self.delete_bill(bill_id, company_id)
                    return None, False, state
        
        bill_lines_dimensions = []
        bill_lines_star_refs = []
        if bill_lines:
            # create/update lines
            bill_lines_upsert_request_data = []
            url_params = {"parentId": bill_id}
            for index, bill_line in enumerate(bill_lines):
                bill_line_id = bill_line.pop("id", None)
                request_id = bill_line_id or f"temp_{index}"
                if bill_line_dimensions := bill_line.pop("dimensionSetLines", []):
                    bill_lines_dimensions.append({
                        "request_id": request_id,
                        "dimension_set_lines": bill_line_dimensions
                    })

                # starClientRef/starJobRef don't belong to purchaseInvoiceLine itself - they
                # ride along on the payload only so they survive to this point, then get
                # PATCHed separately onto purchaseInvoiceLineRefs below.
                star_client_ref = bill_line.pop("starClientRef", None)
                star_job_ref = bill_line.pop("starJobRef", None)
                if star_client_ref is not None or star_job_ref is not None:
                    bill_lines_star_refs.append({
                        "request_id": request_id,
                        "star_client_ref": star_client_ref,
                        "star_job_ref": star_job_ref,
                    })

                request_params = DynamicsClient.get_entity_upsert_request_params("purchaseInvoiceLines", company_id, entity_id=bill_line_id, url_params=url_params, request_id=request_id)
                bill_lines_upsert_request_data.append({ **request_params, "body": bill_line })


            bill_lines_upsert_responses = self.dynamics_client.make_batch_request(bill_lines_upsert_request_data) if bill_lines_upsert_request_data else []
            for bill_lines_upsert_response in bill_lines_upsert_responses:
                if bill_lines_upsert_response.get("status") not in [200, 201]:
                    state["error"] = bill_lines_upsert_response.get("body", {}).get("error")
                    state["record"] = json.dumps(record, cls=HGJSONEncoder, sort_keys=True)
                    if not is_update:
                        self.delete_bill(bill_id, company_id)
                    return None, False, state

            for bill_line_star_refs in bill_lines_star_refs:
                bill_line_id = next(
                    bill_line_upsert_response["body"]["id"]
                    for bill_line_upsert_response in bill_lines_upsert_responses
                    if bill_line_upsert_response["id"] == bill_line_star_refs["request_id"]
                )
                self.dynamics_client.update_purchase_invoice_line_ref(
                    company_id,
                    bill_line_id,
                    bill_line_star_refs["star_client_ref"],
                    bill_line_star_refs["star_job_ref"],
                )

        if bill_lines_dimensions:
            # we have to re-fetch the bill otherwise we don't get the inherited dimensionSetLines from the Vendor
            _, _, bills = self.dynamics_client.get_entities(self.record_type, url_params={"companyId": company_id}, filters={"id": [bill_id]}, expand="dimensionSetLines, purchaseInvoiceLines($expand=dimensionSetLines)")
            upserted_bill = bills[0]

            # create/update lines dimensions
            bill_lines_dimensions_requests = []
            for bill_line_dimensions in bill_lines_dimensions:
                request_id = bill_line_dimensions["request_id"]
                bill_line_dimension_set_lines = bill_line_dimensions["dimension_set_lines"]

                if not bill_line_dimension_set_lines:
                    continue

                bill_line_id = next(bill_line_upsert_response["body"]["id"] for bill_line_upsert_response in bill_lines_upsert_responses if bill_line_upsert_response["id"] == request_id)

                upserted_bill_line = next((bill_line for bill_line in upserted_bill["purchaseInvoiceLines"] if bill_line["id"] == bill_line_id), None)
                existing_bill_line_dimensions = upserted_bill_line.get("dimensionSetLines", [])

                bill_lines_dimensions_requests += DynamicsClient.create_dimension_set_lines_requests("purchaseInvoiceLinesDimensionSetLines", company_id, bill_line_id, bill_line_dimension_set_lines, existing_bill_line_dimensions)
            
            bill_lines_dimensions_upsert_responses = self.dynamics_client.make_batch_request(bill_lines_dimensions_requests)

            for bill_lines_dimensions_upsert_response in bill_lines_dimensions_upsert_responses:
                if bill_lines_dimensions_upsert_response["status"] not in [200, 201]:
                    state["error"] = bill_lines_dimensions_upsert_response.get("body", {}).get("error")
                    state["record"] = json.dumps(record, cls=HGJSONEncoder, sort_keys=True)
                    if not is_update:
                        self.delete_bill(bill_id, company_id)
                    return None, False, state
                

        if attachments:
            attachments_content_requests = []
            attachments_requests = []
            request_params = DynamicsClient.get_entity_upsert_request_params("Attachments", company_id, url_params={"parentId": bill_id})
            new_attachments = [a for a in attachments if not a.get("payload", {}).get("id")]
            identified_attachments = [a for a in attachments if a.get("payload", {}).get("id")]
            for attachment in new_attachments:
                attachments_requests.append(
                    { **request_params, 
                     "body": {
                         "parentId": bill_id, 
                         "fileName": attachment.get("payload", {}).get("fileName"), 
                         "parentType": "Purchase Invoice",
                         } 
                    }
                )
            attachments_post_responses = self.dynamics_client.make_batch_request(attachments_requests)
            for attachments_post_response, attachment in zip(attachments_post_responses, new_attachments):
                DynamicsClient.log_attachment_call(
                    "POST",
                    attachment.get("payload", {}).get("fileName"),
                    request_params["url"],
                    attachments_post_response.get("status"),
                    attachments_post_response.get("body"),
                    detail=f"parentId={bill_id} attachmentId={(attachments_post_response.get('body') or {}).get('id')}",
                )
                if attachments_post_response["status"] not in [200, 201]:
                    state["error"] = attachments_post_response.get("body", {}).get("error")
                    state["record"] = json.dumps(record, cls=HGJSONEncoder, sort_keys=True)
                    if not is_update:
                        self.delete_bill(bill_id, company_id)
                    return None, False, state
                attachment["payload"]["id"] = attachments_post_response["body"]["id"]
                identified_attachments.append(attachment)
                
            # Now we patch the attachment content
            for attachment in identified_attachments:
                attachment_id = attachment.get("payload", {}).get("id")
                attachment_content = attachment.get("payload", {}).get("attachmentContent")
                request_params = DynamicsClient.get_entity_upsert_request_params("AttachmentsContent", company_id, url_params={"parentId": attachment_id})
                request_params["headers"] = {"Content-Type": "application/octet-stream", "If-Match": "*"}
                response = self.dynamics_client._make_request(request_params["url"], "PATCH", data=attachment_content, headers=request_params["headers"], should_dump_json=False)
                DynamicsClient.log_attachment_call(
                    "PATCH content",
                    attachment.get("payload", {}).get("fileName"),
                    request_params["url"],
                    response.status_code,
                    response.text,
                    detail=f"size={len(attachment_content or b'')}",
                )
                if response.status_code not in [200, 201, 204]:
                    state["error"] = response.json().get("error") if response.text else "Unparsed error"
                    state["record"] = json.dumps(record, cls=HGJSONEncoder, sort_keys=True)
                    if not is_update:
                        self.delete_bill(bill_id, company_id)
                    return None, False, state
                

        if is_update:
            state["is_updated"] = True

        return bill_id, True, state
    



    def delete_bill(self, bill_id: str, company_id: str):
        request_params = DynamicsClient.get_entity_upsert_request_params(self.record_type, company_id, bill_id)
        bill_delete_request_data = [{ **request_params, "method": "DELETE" }]
        self.dynamics_client.make_batch_request(bill_delete_request_data)


