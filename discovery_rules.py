"""Evidence used to suggest sites for the curated Google Maps lists."""

import re
from dataclasses import dataclass

FORT = r"forts?|fortress|citadel|qila|kila|garhi|castle"
PALACE = r"palaces?|mahal|rajwada"
TEMPLE = r"temples?|mandir|koil|kovil|devast?hanam"
BUDDHIST = r"buddhis[tm]|stupas?|viharas?|chaityas?|gompas?|pagodas?"
STEPWELL = r"step\s*wells?|baoli|baori|bawdi|baodi|vav|bawari|pushkarini"
MOSQUE = r"mosques?|masjids?"
HISTORIC = r"ancient|historic|medieval|heritage|colonial|(?:1[0-9]|[1-9])(?:st|nd|rd|th) century|1[0-8][0-9]{2}"
RUIN = r"ruins?|remains|destruction|destroyed|demolished|razed|dismantled|buried|excavated"
PATRONS = ("asi monuments of national importance", "state protected monuments", "unesco world heritage sites")


# Evidence about the thing at the pin, independent of why it fits a curated list.
SITE_NAME = re.compile(
    rf"\b(?:{FORT}|{PALACE}|{TEMPLE}|{STEPWELL}|{MOSQUE}|"
    r"arch(?:ae|e)ological (?:sites?|parks?|complex(?:es)?)|excavation sites?|ruins?|rock shelters?|"
    r"(?:indus valley|harappan) (?:civilization )?sites?|prehistoric sites?|"
    r"buildings?|compounds?|church(?:es)?|cathedrals?|synagogues?|gurdwaras?|shrines?|"
    r"stupas?|monaster(?:y|ies)|viharas?|gompas?|chaityas?|pagodas?|basadis?|"
    r"caves?|caravansera[yi]|mounds?|megaliths?|dolmens?|cemeter(?:y|ies)|"
    r"tombs?|gumbaz|mausoleums?|maqbaras?|dargahs?|necropolis|"
    r"inscriptions?|edicts?|pillars?|monuments?|memorials?|"
    r"museums?|havelis?|wadas?|houses?|halls?|hotels?|"
    r"gateways?|gates?|arches?|toranas?|bridges?|aqueducts?|"
    r"dams?|reservoirs?|cisterns?|step tanks?|embankments?)\b", re.IGNORECASE,
)
LOCALITY = re.compile(
    r"\b(?:cit(?:y|ies)|towns?|villages?|hamlets?|suburbs?|neighbou?rhoods?|districts?|"
    r"regions?|provinces?|count(?:ry|ries)|municipalit(?:y|ies)|townships?|localit(?:y|ies)|"
    r"settlements?|mandals?|tehsils?|taluks?)\b",
    re.IGNORECASE,
)
GENERIC_SETTLEMENT = re.compile(r"^human settlement$", re.IGNORECASE)
SUBJECT_END = re.compile(
    r"[,;.!?]|\b(?:in|of|at|on|by|along|near|within|outside|where|which|located|situated|"
    r"containing|surrounding|known for|famous for|home to)\b", re.IGNORECASE,
)
LEAD_DEFINITION = re.compile(r"^[^.!?\n]{1,160}?\s(?:is|was|are|were)\s+((?:a|an|the)\s+[^.!?\n]+)", re.IGNORECASE)
BROAD_COORDINATES = {"city", "town", "village", "country", "state", "region", "adm1", "adm2", "adm3"}
BROAD_TITLE = re.compile(
    r"^(?:lists? of|history of|architecture of|battle of|siege of|(?:city|town|village|district) of)\b",
    re.IGNORECASE,
)
AREA_TAG = re.compile(r"(?:^|;\s*)(?:boundary=administrative|place=(?:city|town|village|hamlet|suburb|district))\b", re.IGNORECASE)
CENTROID_TAG = re.compile(r"(?:^|;\s*)location=[^;]*centroid\b", re.IGNORECASE)
TYPED_SITE_FEEDS = {
    "osm archaeological sites", "osm buddhist temples", "osm churches", "osm forts", "osm hindu temples",
    "osm jain temples", "osm mosques", "osm sikh gurdwaras", "osm stepwells", "tn hrce temples",
}
GOOGLE_SITE_TYPES = {
    "historical_place", "historical_landmark", "cultural_landmark", "monument", "castle", "museum",
    "art_museum", "history_museum", "hindu_temple", "buddhist_temple", "shinto_shrine", "mosque",
    "church", "synagogue", "place_of_worship",
    "bridge",
}
GOOGLE_AREA_TYPES = {
    "locality", "sublocality", "neighborhood", "country", "political", "postal_code",
    "administrative_area_level_1", "administrative_area_level_2", "administrative_area_level_3",
    "administrative_area_level_4", "administrative_area_level_5", "administrative_area_level_6",
    "administrative_area_level_7", "colloquial_area", "postal_town",
}


def subject_kind(description):
    subject = SUBJECT_END.split(description, maxsplit=1)[0].strip()
    if GENERIC_SETTLEMENT.match(subject):
        return "unspecified"
    site = SITE_NAME.search(subject)
    locality = LOCALITY.search(subject)
    if locality and (not site or locality.start() < site.start()):
        return "locality"
    return "site" if site else "unspecified"


def lead_subject(extract):
    definition = LEAD_DEFINITION.match(extract)
    return subject_kind(definition.group(1)) if definition else "unspecified"


def specific_site(record, source):
    name = record["name"]
    tags = record.get("tags") or ""
    if BROAD_TITLE.match(name) or AREA_TAG.search(tags) or CENTROID_TAG.search(tags):
        return False
    if source == "wikipedia":
        if record.get("coordinate_type") in BROAD_COORDINATES:
            return False
        description = subject_kind(record.get("note") or "")
        lead = record.get("lead_subject")
        if "locality" in (description, lead):
            return False
        return bool(SITE_NAME.search(name) or "site" in (description, lead))
    if source == "google maps":
        types = set(record.get("google_types", ()))
        return not GOOGLE_AREA_TYPES.intersection(types) and (
            bool(GOOGLE_SITE_TYPES.intersection(types))
            or "tourist_attraction" in types and bool(SITE_NAME.search(name))
        )
    return (source in TYPED_SITE_FEEDS or source == "openstreetmap" and record.get("osm_site_type")
            or bool(SITE_NAME.search(name)))


@dataclass(frozen=True)
class Rule:
    query: str
    match: str
    feeds: tuple = ()
    evidence: str = ""
    scope: str = "india"
    review: str = ""
    default_area: str = ""

    def __post_init__(self):
        for field in ("match", "evidence"):
            pattern = getattr(self, field)
            if pattern:
                object.__setattr__(self, field, re.compile(rf"\b(?:{pattern})\b", re.IGNORECASE))


RULES = {
    "ancient indian infrastructure": Rule(
        '(ancient OR medieval) (dam OR reservoir OR canal) India', r"dams?|reservoirs?|canals?|aqueducts?|bridges?|roads?|tanks?|embankments?",
        evidence=r"ancient|medieval|historic|chola|maurya|harappan", review="Verify the structure's date and original function."),
    "archaeological sites": Rule(
        '"archaeological site" India', r"archaeological sites?|excavations?|excavated|rock shelters?|megaliths?",
        ("osm archaeological sites",)),
    "arches in ancient india": Rule(
        '(torana OR gateway) ancient India', r"arch(es)?|gateways?|toran[as]*", evidence=HISTORIC,
        review="Verify the date and that the arch or gateway is the feature shown."),
    "british colonial monuments": Rule(
        '(colonial OR British) (building OR monument) India', r"british|colonial|british raj|east india company",
        review="Verify the building dates to British rule."),
    "british destruction locations": Rule(
        '("destroyed by the British" OR "demolished by the British" OR "razed by the British") India', RUIN, evidence=r"british|east india company",
        review="Verify the documented event, who was responsible, and its exact location."),
    "buddhist sites in india": Rule(
        '(stupa OR vihara OR "Buddhist monastery") India', BUDDHIST, ("osm buddhist temples",)),
    "buddhist sites outside india": Rule(
        '(stupa OR "Buddhist monastery") (Nepal OR "Sri Lanka" OR Myanmar OR Thailand OR China OR Japan)', BUDDHIST, scope="outside",
        review="Confirm the country and the site's Buddhist association."),
    "cave temples": Rule(
        '"rock-cut" (temple OR cave) India', r"caves?|rock[ -]cut", evidence=r"temples?|buddhis[tm]|jain|shrines?|chaityas?|viharas?"),
    "forts of india": Rule('(fort OR fortress OR citadel) India', FORT, ("osm forts",)),
    "harappan sites": Rule(
        '(Harappan OR "Indus Valley") (settlement OR excavation)', r"harappan|indus valley|indus civili[sz]ation|mature harappan",
        scope="any", review="Verify that the settlement or excavation has an attested Harappan phase."),
    "hindu temple ruins": Rule(
        'temple (ruined OR ruins OR demolished) India', TEMPLE, evidence=RUIN,
        review="Confirm the remains survive at this location and verify the religious attribution."),
    "hindu temples outside india": Rule(
        "Hindu temple", TEMPLE, scope="outside",
        evidence=r"hindu|hinduism|shiva|vishnu|ganesha|durga",
        review="Verify Hindu affiliation and country.", default_area="Cambodia"),
    "indian frescos": Rule(
        '(frescoes OR murals) (India OR temple OR cave)', r"frescoe?s?|murals?|wall paintings?", scope="any",
        review="Verify the mural is at the site and belongs to the tradition of interest."),
    "indian painting": Rule(
        '"Indian painting" (museum OR collection OR murals)', r"paintings?|frescoe?s?|murals?", scope="any",
        review="Verify the collection or artwork is associated with the mapped site."),
    "islamic tombs in india": Rule(
        '(tomb OR mausoleum) (Mughal OR Sultanate) India', r"tombs?|mausoleums?|dargahs?|maqbaras?|mazars?",
        review="Verify the monument's Islamic affiliation."),
    "maratha architecture": Rule(
        'Maratha (fort OR palace OR temple)', r"maratha|peshwa|shivaji|holkar|scindia|gaekwad|bhonsle",
        review="Verify the structure's Maratha patronage or period."),
    "new hindu temples": Rule(
        '"Hindu temple" (inaugurated OR opened) India', TEMPLE, ("osm hindu temples", "tn hrce temples"),
        evidence=r"contemporary|modern|recently|inaugurated|19[5-9][0-9]|20[0-2][0-9]|21st century",
        review="Verify the opening or construction date and Hindu affiliation."),
    "old hindu temples": Rule(
        '"Hindu temple" (ancient OR historic OR medieval) India', TEMPLE, ("osm hindu temples", "tn hrce temples"),
        evidence=HISTORIC + r"|pallava|chola|chalukya|pala|hoysala|gupta",
        review="Verify the temple's date and Hindu affiliation."),
    "old mosques in india": Rule(
        'mosque (oldest OR historic) India', MOSQUE, ("osm mosques",),
        evidence=HISTORIC, review="Verify the mosque's date."),
    "palaces of india": Rule('(palace OR mahal) India', PALACE),
    "silk road": Rule(
        '"Silk Road" (caravanserai OR "archaeological site" OR "trading post")', r"silk roads?|caravansera[yi]|caravan routes?",
        scope="any", review="Verify the named site and its connection to a documented Silk Road route."),
    "stepwells": Rule('(stepwell OR baoli OR vav) India', STEPWELL, ("osm stepwells",)),
    "torans": Rule('torana (gateway OR arch) India', r"toranas?", review="Verify the gateway is a torana."),
    "vernacular architecture": Rule(
        '"vernacular architecture" (India OR house)', r"vernacular|traditional (?:houses?|architecture)|havelis?|nalukettu|wadas?|kath kuni|bhungas?",
        review="Verify the building or settlement represents a local building tradition."),
}

FAVOURITES = {
    "favourite buddhist sites in india": "buddhist sites in india",
    "favourite forts of india": "forts of india",
    "favourite hindu temples": "old hindu temples",
    "favourite palaces of india": "palaces of india",
    "favourite stepwells": "stepwells",
}

# Text Search takes natural-language place searches, so use terms specific to
# each list rather than MediaWiki search operators.
GOOGLE_QUERIES = {
    "ancient indian infrastructure": "historic dams, canals and reservoirs",
    "archaeological sites": "archaeological heritage sites",
    "arches in ancient india": "historic toranas and monument gateways",
    "british colonial monuments": "British colonial heritage buildings",
    "british destruction locations": "ruined monuments destroyed during British rule",
    "buddhist sites in india": "Buddhist stupas and monasteries",
    "buddhist sites outside india": "Buddhist stupas and monasteries",
    "cave temples": "rock-cut cave temples",
    "forts of india": "historic forts",
    "harappan sites": "Harappan archaeological sites",
    "hindu temple ruins": "ruined Hindu temples",
    "hindu temples outside india": "Hindu temples",
    "indian frescos": "historic buildings with Indian frescoes and murals",
    "indian painting": "museums with Indian painting collections",
    "islamic tombs in india": "historic Islamic tombs and mausoleums",
    "maratha architecture": "Maratha forts and heritage buildings",
    "new hindu temples": "recently built Hindu temples",
    "old hindu temples": "historic Hindu temples",
    "old mosques in india": "historic mosques",
    "palaces of india": "historic palaces",
    "silk road": "Silk Road caravanserai ruins",
    "stepwells": "historic stepwells and baolis",
    "torans": "historic torana gateways",
    "vernacular architecture": "traditional heritage houses and havelis",
}
