"""
Auditable normalization rules for US 311 datasets:
  1. `normalize_field_name(raw_name)` maps raw municipal column names to a
     canonical semantic field (or None when the attribute is city-unique).
  2. `normalize_category(raw_category)` maps municipal request/complaint
     labels to a 14-bucket canonical urban-issue taxonomy.

Every rule is deterministic and stored in `normalization_map_311` so
researchers can audit or override any mapping.
"""

import re

# Ordered list of (canonical_field, semantic_group, regex_patterns, note).
# First match wins; rules operate on lowercase alphanumeric+underscore tokens.
FIELD_RULES = (
    ("gis_object_id", "technical", (
        r"^(objectid|object_id|fid|gid|global_?id|cartodb_id|id_oid|oid|"
        r"esri_oid|shape(_?area|_?length|_?len|__area|__length)?)$",
    ), "GIS/database surrogate key or computed geometry length/area"),
    ("gis_edit_meta", "technical", (
        r"^(creator|editor|edit_?date|created_user|last_edited_user|"
        r"last_edited_date|creation_user|modified_by)$",
    ), "ArcGIS/database internal editor tracking metadata"),
    ("request_id", "identifier", (
        r"^(unique_key|case_id|case_number|case_no|casenumber|caseno|"
        r"case_enquiry_id|service_request_id|service_request_number|"
        r"servicerequestid|servicerequestnumber|sr_number|sr_id|srnumber|"
        r"srid|request_id|requestid|request_number|ticket_id|ticket_number|"
        r"issue_id|incident_id|work_order_id|master_sr_number|reference_id|"
        r"id|object_key|caseid|sr_no|call_id|record_id|number|req_id|"
        r"case_reference|service_call_id|servicerequest_id|request_no|"
        r"service_request_num|sr_record_id|csm_caseno|report_id)$",
        r"(service_?request|case|ticket|sr|issue)_(id|num|number|no|key)$",
    ), "Municipality-assigned 311 service request identifier"),
    ("created_at", "timestamp", (
        r"^(created_date|created_at|createddate|created|createdate|open_dt|"
        r"open_date|opened|opened_date|date_created|date_opened|case_opened|"
        r"date_time_opened|datetimeinit|date_time_init|datetimein|"
        r"date_received|received_date|recordeddate|recorded_date|"
        r"reported_date|report_date|requested_datetime|requesteddatetime|"
        r"requested_date|request_date|creation_date|create_date|"
        r"create_date_et|create_date_utc|created_datetime|created_time|"
        r"createdtime|adddate|adddttm|date_added|submit_date|submitted_date|"
        r"submitdt|entry_date|entry_date_calc|call_date|calldttm|date_called|"
        r"service_request_date|initiated_date|open_datetime|start_date|"
        r"startdate|started|date_start|sr_create_date|sr_created_date|srdate|"
        r"created_on|date_in|created_dt|date_open|date_time_received|"
        r"date_reported|datetime_opened|date_submitted|open_dttm|"
        r"case_created_date|case_created_dttm|ticket_created_date_time|"
        r"created_at_local|date_request_received|inc_date_create|probdttm|"
        r"date_logged|datetime_initiated|user_opened_date|entered_da|"
        r"creationdate|applied_date|date_requested|date_request_opened|"
        r"entered_date|date_entered|date_entered_real|request_date_only|"
        r"obsvddt|date)$",
        r"^(case_|sr_|ticket_)?(created|opened|open|received|reported|"
        r"submitted|requested|init)"
        r"(_?date|_?dt|_?time|_?datetime|_?date_time|_?dttm|_?on|_?at|_?timestamp)"
        r"(_local|_et|_utc)?(_converted)?$",
    ), "Timestamp when the 311 request was created or received"),
    ("closed_at", "timestamp", (
        r"^(closed_date|closed_date_et|closed_date_utc|closed_at|closeddate|"
        r"closed|closed_dt|close_date|close_date_calc|date_closed|case_closed|"
        r"date_time_closed|datetimeclosed|datetimecl|closeddatetime|completed_date|"
        r"completion_date|resolved_date|resolved_at|resolution_date|"
        r"resolutiondate|sr_close_date|sr_closed_date|date_completed|"
        r"finish_date|end_date|enddate|date_end|actual_end_date|"
        r"closed_datetime|closed_on|date_resolved|close_dt|closed_dttm|"
        r"case_closed_date|case_closed_dttm|ticket_closed_date_time|"
        r"closed_at_local|datetime_closed|user_closed_date)$",
        r"^(case_|sr_|ticket_)?(closed|close|completed|completion|resolved|resolution)"
        r"(_?date|_?dt|_?time|_?datetime|_?date_time|_?dttm|_?on|_?at|_?timestamp)"
        r"(_local|_et|_utc)?(_converted)?$",
    ), "Timestamp when the 311 request was closed or completed"),
    ("updated_at", "timestamp", (
        r"^(updated_date|updated_at|updateddate|updated|last_updated|"
        r"last_modified|modified_date|date_modified|mod_date|status_date|status_datetime|"
        r"last_modified_date|updated_datetime|updateddatetime|updated_on|"
        r"date_updated|status_change_date|acknowledged_at|acknowledged_at_local|"
        r"last_activity_date|last_action_date|latestupdatedate|lastupdated_date|"
        r"sr_updated_date|sr_status_date|ticket_last_updated_date_time)$",
        r"^(updated|modified|last_updated|last_modified|status_change)"
        r"(_?date|_?dt|_?time|_?datetime|_?on|_?at)$",
    ), "Timestamp of most recent status or record update"),
    ("reopened_at", "timestamp", (
        r"^(reopened_at|reopened_date|reopen_date|date_reopened)$",
    ), "Timestamp when a previously closed request was reopened"),
    ("due_at", "timestamp", (
        r"^(due_date|due_at|duedate|case_due_date|sla_target_dt|target_date|"
        r"expected_date|expectedclosedate|expected_close_date|"
        r"sla_due_date|sla_expires_at|est_completion_date|prjcompletedate|"
        r"estimated_completion_date|service_due_date|serviceduedate|due_dt|"
        r"target_close_date|sla_date|resolution_action_updated_date)$",
        r"^(due|target|sla_?due|sla_?expires|expected_?completion)"
        r"(_?date|_?dt|_?time|_?at)?$",
    ), "Target Service Level Agreement (SLA) due date"),
    ("sla_ontime", "workflow", (
        r"^(ontime|on_time|sla_met|within_sla|met_sla|is_overdue|overdue|"
        r"late|sla_status|sla_days|sla|service_level_agreement)$",
    ), "Service Level Agreement compliance flag or target duration"),
    ("days_open", "workflow", (
        r"^(days_to_close|daystoclose|days_to_complete|duration_days|"
        r"resolution_days|time_to_close|calendar_days|business_days|"
        r"days_to_resolution|response_time)$",
    ), "Precomputed duration to close a completed request"),
    ("comments_count", "engagement", (
        r"^(comments_count|comment_count|num_comments|votes|vote_count|"
        r"upvotes)$",
    ), "Public comment, vote or engagement count"),
    ("status", "workflow", (
        r"^(status|case_status|sr_status|sr_status_desc|request_status|"
        r"current_status|status_description|statusdesc|state_status|"
        r"service_request_status|servicerequeststatusname|service_status|"
        r"serviceorderstatus|work_order_status|issue_status|"
        r"call_status|open_closed|ticket_status|status_code|status_name|"
        r"csm_status|status_desc|user_record_status)$",
    ), "Current workflow status (e.g., Open, Closed, In Progress)"),
    ("status_notes", "workflow", (
        r"^(status_notes|resolution_description|resolution|outcome|"
        r"closure_reason|close_reason|closed_reason|resolution_notes|"
        r"resolution_code|closure_comments|comments_resolution|"
        r"action_taken|actiontaken|disposition|outcome_description|"
        r"status_detail|publicresolution)$",
    ), "Resolution summary, outcome code, or closing comments"),
    ("priority", "workflow", (
        r"^(priority|priority_level|urgency|severity|sr_priority)$",
    ), "Request priority or urgency level"),
    ("category", "taxonomy", (
        r"^(complaint_type|service_name|servicename|service_type|sr_type|"
        r"request_type|requesttype|request_type_name|case_title|title|type|"
        r"typename|category|categories|category_name|category_id|issue_type|"
        r"issue|subject|request_category|report_category|issue_concern_type|"
        r"service_request_type|servicerequesttype|sr_short_code|"
        r"type_of_service_request|problem|problem_type|problemtype|"
        r"probtype|probtypeshort|problem_text|problem_code|problemcode|"
        r"problemcod|prob|case_type|casetype|case_type_desc|call_type|"
        r"call_type_description|reason|topic|topicname|request_class|"
        r"work_group|service_code_description|servicecodedescription|"
        r"servicetypecodedescription|service_category|request_name|"
        r"issue_category|sr_type_desc|service_description|summary|"
        r"case_summary|case_request|nature|nature_of_call|work_type|"
        r"category1|reqcategory|plain_english_name_for_problemcode|"
        r"activity|webintakeservicerequests|user_record_type|pe_desc)$",
        r"(complaint|service|request|case|issue|call|problem)"
        r"_(type|name|cat|category)$",
    ), "Primary 311 request type or complaint category"),
    ("subcategory", "taxonomy", (
        r"^(descriptor|subcategory|sub_category|sub_type|subtype|"
        r"service_subtype|sr_subtype|request_subtype|detail|details|"
        r"request_detail|category2|category_2|issue_sub_type|"
        r"problem_detail|service_details|secondary_category|"
        r"additional_details|sub_reason|case_subtype|casesubtype|"
        r"type_detail|case_topic)$",
        r"(sub_?type|sub_?category|descriptor)$",
    ), "Secondary issue descriptor or subcategory"),
    ("description", "taxonomy", (
        r"^(description|comments|notes|request_description|"
        r"issue_description|public_description|sr_description|"
        r"case_description|caller_comments|problem_description|"
        r"text|body|remarks|callcomments)$",
    ), "Free-text description submitted with the request"),
    ("agency", "organization", (
        r"^(agency|agency_name|agency_id|agency_responsible|department|dept|"
        r"department_name|departmentname|department_to|deptname|"
        r"owner_department|owning_department|assigned_department|"
        r"responsible_agency|division|bureau|organization|org_name|"
        r"organizationacronym|owner|case_owner|assigned_to|"
        r"workgroup|work_group|service_department|servicedepartment|"
        r"handling_department|queue|group_name|dept_name|agency_code|"
        r"assigned_agency|office|sr_department_desc|submitto|"
        r"user_dept_division)$",
        r"^(owning|assigned|responsible|handling)?_?(dept|department|agency|division|bureau)$",
    ), "Responsible municipal agency, department or division"),
    ("channel", "intake", (
        r"^(source|case_source|method_received|methodreceivedname|"
        r"source_of_request|howentered|entered_via|created_via|"
        r"sr_method_received_desc|intake_method|channel|origin|origination|"
        r"request_origin|creation_method|report_source|submission_source|"
        r"entry_method|input_source|reported_via|contact_method|"
        r"call_source|request_source|requestsource|open_data_channel_type|"
        r"via|intake_channel|submit_method|submission_channel|reported_by|"
        r"src)$",
    ), "Intake channel (phone, mobile app, web portal, email, etc.)"),
    ("address", "location", (
        r"^(address|incident_address|incident_address_1|location|locdesc|"
        r"street_address|streetaddress|full_address|case_address|site_addr|"
        r"service_address|sr_location|request_address|site_address|"
        r"probaddress|problem_address|generallocation|address_full|"
        r"location_address|block_address|address_block|approx_address|"
        r"reported_address|intersection|cross_street|cross_street_1|"
        r"cross_street_2|location_description|location_text|nearest_address|"
        r"match_addr|longlabel|property_address|csm_address|addressline1)$",
    ), "Street address, block address or intersection"),
    ("street", "location", (
        r"^(street|street_name|streetname|st_name|road_name|street_number|"
        r"streetnum|st_num|house_number|housenumber|street_direction|"
        r"street_type|street_prefix|street_suffix|sttype|addnum|addrange|"
        r"block|sr_location_street_name|sr_location_street_number)$",
    ), "Parsed street component (name, number, direction)"),
    ("city", "location", (
        r"^(city|cityname|municipality|town|incident_city|city_name|"
        r"comm_name|sr_location_city)$",
    ), "Municipality or city name"),
    ("state", "location", (
        r"^(state|state_code|state_abbr|st)$",
    ), "State name or abbreviation"),
    ("zip_code", "location", (
        r"^(zip|zip_code|zipcode|incident_zip|incident_zip_code|site_zip|"
        r"postal_code|postal|location_zip|sr_zip|"
        r"sr_location_zip_code|probzip|prob_zip_code_number|zip5|zip_5)$",
    ), "5-digit ZIP / postal code"),
    ("county", "location", (
        r"^(county|county_name|parish|borough|sr_location_county)$",
    ), "County, parish or borough"),
    ("neighborhood", "location", (
        r"^(neighborhood|neighborhood_name|neighbourhood|community_area|"
        r"community_board|community|planning_area|subarea|village|"
        r"neighborhood_services_district|neighborhood_council|ncname|"
        r"analysis_neighborhood|nsa|nta|nhood|nbrhd|area_name|"
        r"neighborhood_profile_area|community_reporting_area)$",
    ), "Neighborhood, community area or planning area"),
    ("ward_district", "location", (
        r"^(ward|council_?district|councildistrict|council|district|"
        r"citydistrict|supervisor_?district|commission_?district|"
        r"commissioner_?district|aldermanic_?district|"
        r"city_council_?district|precinct|police_?district|police_?precinct|"
        r"police_?beat|quadrant|sector|zone|service_?area|tract|"
        r"census_?tract|census_?block|fire_?district|sanitation_?district|"
        r"prc_coun_dist|township)$",
        r"(council|supervisor|commission|police|aldermanic|senate|house)_?district$",
    ), "Administrative, electoral, police or census district"),
    ("latitude", "coordinates", (
        r"^(lat|latitude|lat_1|lat_degree|y|y_coord|y_coordinate|point_y|lat_y|"
        r"sr_latitude|sr_location_lat|(geo)?location_latitude|geocoded_lat|"
        r"ycoord|northing|displayy)$",
    ), "Latitude or Y coordinate"),
    ("longitude", "coordinates", (
        r"^(lon|lng|long|long_1|longitude|long_degree|x|x_coord|x_coordinate|"
        r"point_x|lon_x|sr_longitude|sr_location_long|(geo)?location_longitude|"
        r"geocoded_lon|geocoded_lng|xcoord|easting|displayx)$",
    ), "Longitude or X coordinate"),
    ("geometry", "coordinates", (
        r"^(geom|geometry|the_geom|shape|point|location_point|geocoded|"
        r"geo_point|geo_point_2d|geo_shape|coordinates|wkt|lat_long|"
        r"sr_location_lat_long|latitude_longitude|location_1|"
        r"geocoded_column|geolocation|geographies)$",
    ), "Structured point or geospatial geometry field"),
    ("parcel_id", "location", (
        r"^(bbl|parcel|parcel_id|parcel_number|apn|pin|tax_id|block_lot|"
        r"property_id|assessor_parcel|prclid|pid)$",
    ), "Tax parcel or Borough-Block-Lot (BBL) identifier"),
    ("photo_url", "media", (
        r"^(media_url|photo|photo_url|image|image_url|image_square_url|"
        r"attachment|attachment_url|picture|picture_url|img_url|has_photo|"
        r"submitted_photo|closed_photo)$",
    ), "Resident-submitted photo or media attachment"),
    ("request_url", "media", (
        r"^(url|request_url|issue_url|html_url|web_url|link|portal_url|"
        r"case_url|public_url)$",
    ), "Direct web link to the public 311 request"),
)

# 14 canonical urban-issue categories for cross-city normalization.
# First match wins. Subjects (homelessness, noise, animals) come before the
# places they happen in, so "Noise - Street/Sidewalk" is noise, and cleaning
# comes before streets_potholes, so "Street and Sidewalk Cleaning" is
# trash_sanitation. Short words need word boundaries: a bare "bin" would also
# match "plumbing", and "tent" would match "attention".
CATEGORY_RULES = (
    ("homelessness_encampments", (
        r"^(?!animal).*(homeless|encampment|unhoused|panhandl)|\btents?\b",
        r"\bliving\s*(on|in)\b",
    )),
    ("graffiti_vandalism", (
        r"graf+it|vandal|\btagging\b|defac",
    )),
    ("noise", (
        r"\bnois[ey]|\bloud\b|\bbark|helicopter",
    )),
    ("animals_pests", (
        r"\banimals?\b|\brodents?\b|\brats?\b|\bmouse\b|\bmice\b|\bpests?\b|"
        r"mosquito|\binsects?\b|\bstray\b|\bdogs?\b|\bcats?\b|\bpets?\b|"
        r"wildlife|\bbees?\b|beehive|\bwasps?\b|\b(cock)?roach(es)?\b|"
        r"\bbed\s*bugs?\b|coyote|raccoon|\bdeer\b|\bbites?\b|livestock",
    )),
    ("snow_weather", (
        r"\bsnow|\bice\b|\bicy\b|plow|\bsalt|\bsleet\b|\bwinter\b|shovel|"
        r"storm\s*damage\b",
    )),
    ("streetlights_signals", (
        r"street\s*light|\bst\.?\s*light|(?<!city )(?<!red )\blight(s|ing)?\b|"
        r"\blamps?\b|relamp|\bsignals?\b|crosswalk",
        r"^(?!.*(illegal|advertis|snipe|violation|\bzon|code\s*enf|temporary|"
        r"dumping)).*\b(signs?|signage)\b",
    )),
    ("parking_vehicles", (
        r"\bparking\b|\bparked\b|\btow(s|ed|ing)?\b|blocked\s*driveway|"
        r"derelict\s*(veh|bi)|inoperable|scooter|bike\s*share|dockless|"
        r"pay\s*station|"
        r"\bboot(ed|ing)?\b",
        r"abandoned\b.*\b(veh|cars?\b|autos?\b|bikes?\b|bicycles?\b|boats?\b)",
        r"^(?!.*(for\s*hire|taxi|sanitation|\bdmv\b|autonomous|accident|speeding|"
        r"repair\s*order|registration)).*\bvehicles?\b",
        r"\bjunk(ed)?\s*(cars?|autos?)\b",
    )),
    ("trees_parks", (
        r"\btrees?\b|\bbranch(es)?\b|\bstumps?\b|\blimbs?\b|forest|"
        r"\broots?\b|\bparks?\b|playground|\bweeds?\b|overgr|\bgrass|"
        r"\bmow(ed|ing)?\b|\blawns?\b|vegetation|\bbrush\b|landscap|"
        r"\btrails?\b|\bhgw\b|yard/lot|^maintenance or facility$",
    )),
    ("water_sewer_drainage", (
        r"(?<!hot )(?<!hot/)\bwater|\bwtr\b|\bsew(er|age)|waste\s*water|\bdrain|"
        r"catch\s*basin|storm\s*(water|drain)|hydrant|\bflood|manhole|"
        r"(?<!gas )\bleak|main\s*break|culvert|\bback.?up\b|\binlets?\b|"
        r"runoff|puddle|\bditch|\bmeter\s*(exchange|lid|box|/)",
    )),
    ("trash_sanitation", (
        r"trash|garbage|\brefuse\b|rubbish|\bwaste\b|recycl|dumping|dumped|"
        r"dumpster|dump\s*site|discarded|illdump|\bbaskets?\b|\btires?\b|"
        r"supercan|\blitter|\bdebris\b|\bbulky?\b|\bjunk\b|mtl-?frn|"
        r"missed\s*(collect|pick)|collection\s*(complaint|issue)|"
        r"\bcarts?\b|\bbins?\b|\bcontainers?\b|"
        r"\bdisposal\b|compost|sanitation|\bdirty\b|large\s*item|"
        r"household\s*appliance|white\s*goods|\belectronics\b|\bneedles?\b|"
        r"\b(leaf|leaves)\b|(street|sidewalk|alley)\s*(sweep|clean)|^sw\b|"
        r"\bitem\s*pick|receptacle|^service not complete$|^esd collections$",
    )),
    ("streets_potholes", (
        r"pot\s*holes?|"
        r"\b(street|road|highway)s?\s*(repair|defect|condition|maint|crack)|"
        r"\broads?\s*(&|and)\s*(bridge|street)|footway|"
        r"\bpav(e|ed|ing|ement)\b|asphalt|sidewalk|"
        r"\bcurbs?\b|\balleys?\b|\bbridges?\b|roadway|sinkhole|cave.?in|"
        r"resurfac|\bbi(ke|cycle)s?\b|guardrail|barricade|driveway|"
        r"\bobstructions?\b|(right.of.way|^row)\s*maint|"
        r"^(other\s*)?\(?streets?\)?$",
    )),
    ("housing_buildings", (
        r"\bheat|hot\s*water|plumb|unsanitary|\b(out)?buildings?\b|"
        r"\bhousing\b|landlord|tenant|\bpaint|plaster|\bmold\b|elevator|"
        r"\bboilers?\b|door/window|flooring|^appliance$|^lead$|"
        r"\blead\s*(paint|insp|hazard|dust)|construction|structural|zoning|"
        r"\b(un)?permit(s|ted|ting)?\b|\bblight|\bvacant\b|unsafe\s*build|"
        r"\brentals?\b|substandard|derelict\s*struc",
        r"\bcode\s*(enf|concern|violation|compliance|officer)|"
        r"\bproperty\s*(maint|violation|concern|alteration)|"
        r"\b(maint\w*|conditions?)\s*of\s*(a\s*)?property",
    )),
    ("utilities_public_safety", (
        r"electric|power\s*(out|line)|\bwires?\b|\bpoles?\b|gas\s*leak|"
        r"\bodou?rs?\b|\bfire|\bsmoke\b|\balarms?\b|\bpolice\b|"
        r"non.?emergency|\bcrim(e|es|inal)\b|\bdrugs?\b|prostitut|"
        r"traffic\s*calm|speed\s*(hump|bump|camera)|speeding|red\s*light|"
        r"hazard|(?<!food )\bsafety\b|disturbance",
    )),
    ("general_inquiry", (
        r"\bgeneral\b|information|\binfo\b|\binquir|\binq\b|\bquestions?\b|"
        r"\btransfers?\b|\brefer(ral|red|s)?\b|feedback|compliment|\bmisc|"
        r"(?<!traffic \()\bothers?\b|\bunknown\b|\btax(es)?\b|billing|\blicens|"
        r"human\s*service|social\s*service|on\s*first\s*call|^nsr\b|^ww - ",
    )),
)
# New York's housing agency files these in capitals, and no other city does.
_HOUSING_AGENCY_LABELS = frozenset({"GENERAL", "SAFETY", "WATER LEAK"})
_CATEGORY_MATCHERS = tuple(
    (name, re.compile("|".join(f"(?:{p})" for p in patterns)))
    for name, patterns in CATEGORY_RULES
)


def normalize_token(raw_name: str) -> str:
    """Lowercase, strip punctuation/Salesforce suffixes -> snake_case token."""
    text = re.sub(r"[^a-zA-Z0-9]+", "_", (raw_name or "").strip()).strip("_")
    # Split acronym+Word (SRStatus -> SR_Status) and camelCase (createdDate -> created_Date)
    text = re.sub(r"([A-Z]+)([A-Z][a-z])", r"\1_\2", text)
    text = re.sub(r"([a-z0-9])([A-Z])", r"\1_\2", text)
    text = re.sub(r"_+", "_", text).lower()
    # Strip trailing Salesforce custom-field markers (__c / _c / __s / _s)
    text = re.sub(r"_+(c|s)$", "", text)
    return text


def normalize_field_name(raw_name: str):
    """
    (canonical_field, semantic_group, rule_note) or (None, None, None) if
    the column does not match any cross-city canonical concept.
    """
    tok = normalize_token(raw_name)
    if not tok:
        return None, None, None
    for canonical, group, patterns, note in FIELD_RULES:
        for pat in patterns:
            if re.search(pat, tok):
                return canonical, group, note
    return None, None, None


def normalize_category(raw_category: str) -> str:
    """Map a raw 311 request/complaint type into one of 14 canonical groups."""
    label = " ".join((raw_category or "").split())
    if not label:
        return "other_unclassified"
    if label in _HOUSING_AGENCY_LABELS:
        return "housing_buildings"
    text = label.lower()
    for canonical, matcher in _CATEGORY_MATCHERS:
        if matcher.search(text):
            return canonical
    return "other_unclassified"
