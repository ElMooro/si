"""Tests for justhodl-stakes-harvest's reading of a Schedule 13D / 13G, on documents shaped as filed in 2026-11 (ops 7093).
Run: python run_tests.py"""
import os
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, "..", "source"))
import sk_parse as P  # noqa: E402

D13 = """<?xml version="1.0"?><edgarSubmission xmlns="http://www.sec.gov/edgar/schedule13D" xmlns:com="http://www.sec.gov/edgar/common">
<headerData><submissionType>SCHEDULE 13D/A</submissionType><filerInfo><filer><filerCredentials><cik>0001999999</cik><ccc>XXXXXXXX</ccc></filerCredentials></filer></filerInfo></headerData>
<formData><coverPageHeader><amendmentNo>4</amendmentNo><securitiesClassTitle>Common Stock, par value $1 per share</securitiesClassTitle><dateOfEvent>11/24/2026</dateOfEvent>
<previouslyFiledFlag>false</previouslyFiledFlag><issuerInfo><issuerCIK>0001770450</issuerCIK><issuerCusips><issuerCusipNumber>98421M106</issuerCusipNumber></issuerCusips>
<issuerName>Xerox Holdings Corp</issuerName><address><com:street1>201 Merritt 7</com:street1></address></issuerInfo></coverPageHeader>
<reportingPersons><reportingPersonInfo><reportingPersonCIK>0001999999</reportingPersonCIK><reportingPersonName>STARTEEPO SICAV a.s.</reportingPersonName><memberOfGroup>a</memberOfGroup>
<fundType>OO</fundType><citizenshipOrOrganization>2N</citizenshipOrOrganization><soleVotingPower>0.00</soleVotingPower><sharedVotingPower>1440000.00</sharedVotingPower>
<aggregateAmountOwned>1440000.00</aggregateAmountOwned><percentOfClass>1.05</percentOfClass><typeOfReportingPerson>OO</typeOfReportingPerson></reportingPersonInfo>
<reportingPersonInfo><reportingPersonNoCIK>Y</reportingPersonNoCIK><reportingPersonName>Frantisek Bostl</reportingPersonName><memberOfGroup>a</memberOfGroup><fundType>PF</fundType>
<aggregateAmountOwned>1742800.00</aggregateAmountOwned><percentOfClass>1.27</percentOfClass><typeOfReportingPerson>IN</typeOfReportingPerson></reportingPersonInfo></reportingPersons>
<items1To7><item4><transactionPurpose>The Reporting Persons acquired the shares for investment and may seek board representation. CUSIP 98421M106 is the class.</transactionPurpose></item4></items1To7>
</formData></edgarSubmission>"""

G13 = """<?xml version="1.0"?><edgarSubmission xmlns="http://www.sec.gov/edgar/schedule13g"><headerData><submissionType>SCHEDULE 13G</submissionType></headerData>
<formData><coverPageHeader><securitiesClassTitle>Common Stock, $0.001 par value per share</securitiesClassTitle><eventDateRequiresFilingThisStatement>11/20/2026</eventDateRequiresFilingThisStatement>
<issuerInfo><issuerCik>0001083301</issuerCik><issuerName>TERAWULF INC.</issuerName><issuerCusips><issuerCusipNumber>88080T104</issuerCusipNumber></issuerCusips></issuerInfo></coverPageHeader>
<coverPageHeaderReportingPersonDetails><reportingPersonName>JANE STREET GROUP, LLC</reportingPersonName><citizenshipOrOrganization>DE</citizenshipOrOrganization>
<reportingPersonBeneficiallyOwnedNumberOfShares><soleVotingPower>0.00</soleVotingPower><sharedVotingPower>29658142.00</sharedVotingPower></reportingPersonBeneficiallyOwnedNumberOfShares>
<reportingPersonBeneficiallyOwnedAggregateNumberOfShares>29658142.00</reportingPersonBeneficiallyOwnedAggregateNumberOfShares><classPercent>5.9</classPercent><typeOfReportingPerson>HC</typeOfReportingPerson></coverPageHeaderReportingPersonDetails>
<coverPageHeaderReportingPersonDetails><reportingPersonName>Jane Street Capital, LLC</reportingPersonName>
<reportingPersonBeneficiallyOwnedAggregateNumberOfShares>24067311.00</reportingPersonBeneficiallyOwnedAggregateNumberOfShares><classPercent>4.8</classPercent><typeOfReportingPerson>BD</typeOfReportingPerson></coverPageHeaderReportingPersonDetails>
<items><item5><notApplicableFlag>true</notApplicableFlag></item5></items></formData></edgarSubmission>"""

INDEX = """Form Type   Company Name                                                  CIK         Date Filed  File Name
---------------------------------------------------------------------------------------------------------------------------------------------
SC TO-I         Some Fund                                                     1111111     2026-11-27  edgar/data/1111111/0001111111-26-000001.txt
SCHEDULE 13D    Beyman Ezra                                                   2000001     2026-11-27  edgar/data/2000001/0001493152-26-046811.txt
SCHEDULE 13D    Reliance Global Group, Inc.                                   1812727     2026-11-27  edgar/data/1812727/0001493152-26-046811.txt
SCHEDULE 13D/A  Xerox Holdings Corp                                           1770450     2026-11-27  edgar/data/1770450/0001104659-26-123456.txt
SCHEDULE 13G    TERAWULF INC.                                                 1083301     2026-11-20  edgar/data/1083301/0001595097-26-000777.txt
SCHEDULE 13G/A  OLD FILING CO                                                 1234567     2026-10-02  edgar/data/1234567/0000000000-26-000009.txt
"""


def test_the_index_gives_each_stake_filing_once():
    got = P.form_index(INDEX, "2026-11-01")
    assert sorted(got) == ["0001104659-26-123456", "0001493152-26-046811", "0001595097-26-000777"]              # listed under the filer and under the company: once
    assert got["0001493152-26-046811"] == ("SCHEDULE 13D", 2000001, "2026-11-27", "edgar/data/2000001/0001493152-26-046811.txt")
    assert len(P.form_index(INDEX)) == 4 and P.form_index("") == {}
    assert P.document_path("edgar/data/1770450/0001104659-26-123456.txt") == "edgar/data/1770450/000110465926123456/primary_doc.xml"


def test_a_13d_gives_the_stake_the_intent_and_no_cusip():
    r = P.parse(D13, "0001104659-26-123456", "SCHEDULE 13D/A", "2026-11-27")
    assert r["issuer_cik"] == 1770450 and r["issuer"] == "Xerox Holdings Corp" and r["event"] == "2026-11-24" and r["amendment"] == 4 and r["form"] == "SCHEDULE 13D/A"
    assert r["filer"] == "STARTEEPO SICAV a.s." and r["filer_cik"] == 1999999 and r["persons"] == 2 and r["group"] is True
    assert r["shares"] == 1742800.0 and r["pct"] == 1.27 and r["filer_type"] == "IN" and r["funds"] == "PF"      # the group's stake is the largest reported, not the sum
    assert "board representation" in r["purpose"] and "98421M106" not in str(r) and r["names"] == ["STARTEEPO SICAV a.s.", "Frantisek Bostl"]
    assert sorted(r) == sorted(P.COLS)


def test_a_13g_gives_the_stake_under_its_own_tags():
    r = P.parse(G13, "0001595097-26-000777", "SCHEDULE 13G", "2026-11-27")
    assert r["issuer_cik"] == 1083301 and r["issuer"] == "TERAWULF INC." and r["event"] == "2026-11-20" and r["amendment"] is None
    assert r["filer"] == "JANE STREET GROUP, LLC" and r["shares"] == 29658142.0 and r["pct"] == 5.9 and r["persons"] == 2 and r["below_5"] is False and r["purpose"] is None
    assert "88080T104" not in str(r)
    low = P.parse(G13.replace("<classPercent>5.9</classPercent>", "<classPercent>3.1</classPercent>").replace("29658142.00</reportingPersonBeneficiallyOwnedAggregate", "15000000.00</reportingPersonBeneficiallyOwnedAggregate"),
                  "x", "SCHEDULE 13G/A", "2026-11-27")
    assert low["below_5"] is True and low["amendment"] == 0 and low["pct"] == 4.8                               # the lead is now the second person; under 5% it is an exit


def test_what_is_not_a_structured_schedule_is_refused_and_texts_are_cleaned():
    for bad in ("<html><body>Access denied</body></html>", "", D13.replace("reportingPersonInfo", "nobody")):
        try:
            P.parse(bad, "a", "SCHEDULE 13D", "2026-11-27")
        except P.NotHandled:
            continue
        raise AssertionError("read: %r" % bad[:40])
    assert P.number("1,440,000.00") == 1440000.0 and P.number("9.9  %") == 9.9 and P.number("n/a") is None and P.iso_us("1/5/2026") == "2026-01-05" and P.iso_us("soon") is None
    assert P.no_ids("class 98421M106 and US98421M1062 of Xerox") == "class and of Xerox" and P.flat("<b>A &amp; B</b>\n  Co") == "A & B Co"


if __name__ == "__main__":
    tests = [v for k, v in sorted(globals().items()) if k.startswith("test_")]
    for t in tests:
        t()
    print("%d tests passed" % len(tests))
