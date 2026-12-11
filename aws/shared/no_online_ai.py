"""no_online_ai - documents whose figures may never be sent to or processed by an online AI service.

WSTS (World Semiconductor Trade Statistics), 2026-12-11, to Khalid: its public monthly figures may be used with AI only
through a non-commercial AI tool running entirely on the owner's own machine; never through an online AI service,
including online versions of AI tools. data/wsts-chip-sales.json carries those figures and the chip cycle reading
derived from them.

Any engine that hands documents to an AI model (a router picking feeds, a page explainer, a chat) asks this module
first and leaves out what it refuses. tests/deployment/test_wsts_no_online_ai.py checks that no engine with an AI path
names these documents at all.
"""

NO_ONLINE_AI = frozenset({
    "data/wsts-chip-sales.json",
})
PREFIXES = ("wsts-bank/",)


def allowed(key):
    """True when the document may be given to an online AI service."""
    k = str(key or "").lstrip("/")
    return k not in NO_ONLINE_AI and not k.startswith(PREFIXES) and "wsts" not in k.lower()
