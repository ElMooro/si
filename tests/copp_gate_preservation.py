"""The newest layer of the engines' preserved sources: the one block that puts an engine behind the Copp switch (aws/shared/copp_gate_docs.py,
Khalid, 2027-01-02). Older release gates compare what was there before it; any other edit still fails them."""
import re

BLOCK = re.compile(r"try:  # [^\n]*\(aws/shared/copp_gate_docs\.py\)\n|try:  # no stock or fund goes out as a buy while Copp says no[^\n]*\n")
REST = "    import copp_gate_docs\n    copp_gate_docs.install()\nexcept ImportError:\n    pass\n"


CLOSURE = "        closure-={'copp_gate.py','copp_gate_docs.py'}  # 2027-01-02: the Copp switch, every engine that suggests buying carries it\n"
KHALID = "    from network_preservation import without_copp_gate; text = without_copp_gate(text)  # 2027-01-02: the Copp switch\n"


def without(text):
    text = text.replace(CLOSURE, "", 1).replace(KHALID, "", 1)
    m = BLOCK.search(text)
    if not m:
        return text
    assert len(BLOCK.findall(text)) == 1 and text[m.end():].startswith(REST)
    return text[:m.start()] + text[m.end() + len(REST):]
