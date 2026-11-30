"""Tests for justhodl-13f-harvest's reading of a 13F filing, on submission files written here in EDGAR's layout
(the managers, securities and identifiers are made up). Run: python run_tests.py"""
import io
import os
import sys
import zipfile

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, "..", "source"))
import hv_parse as P  # noqa: E402

ID_A, ID_B, ID_C = "00000A105", "00000B103", "00000C101"          # shaped like identifiers; none is a real security's


def info_table(rows, prefix=""):
    p = prefix + ":" if prefix else ""
    xmlns = (' xmlns:%s="http://www.sec.gov/edgar/document/thirteenf/informationtable"' % prefix) if prefix else ' xmlns="http://www.sec.gov/edgar/document/thirteenf/informationtable"'
    body = ""
    for name, cls, cusip, value, amount, kind, putcall in rows:
        body += "<%sinfoTable><%snameOfIssuer>%s</%snameOfIssuer><%stitleOfClass>%s</%stitleOfClass><%scusip>%s</%scusip><%svalue>%s</%svalue>" % (p, p, name, p, p, cls, p, p, cusip, p, p, value, p)
        body += "<%sshrsOrPrnAmt><%ssshPrnamt>%s</%ssshPrnamt><%ssshPrnamtType>%s</%ssshPrnamtType></%sshrsOrPrnAmt>" % (p, p, amount, p, p, kind, p, p)
        if putcall:
            body += "<%sputCall>%s</%sputCall>" % (p, putcall, p)
        body += "<%sinvestmentDiscretion>SOLE</%sinvestmentDiscretion><%svotingAuthority><%sSole>%s</%sSole><%sShared>0</%sShared><%sNone>0</%sNone></%svotingAuthority></%sinfoTable>\n" % (p, p, p, p, amount, p, p, p, p, p, p, p)
    return '<?xml version="1.0" encoding="UTF-8"?>\n<%sinformationTable%s>\n%s</%sinformationTable>' % (p, xmlns, body, p)


def submission(acc, form, period, filed, name, rows, amend=None, prefix="", report="13F HOLDINGS REPORT", table=True):
    amend_xml = "<isAmendment>true</isAmendment><amendmentNo>1</amendmentNo><amendmentInfo><amendmentType>%s</amendmentType></amendmentInfo>" % amend if amend else "<isAmendment>false</isAmendment>"
    cover = ('<?xml version="1.0" encoding="UTF-8"?><edgarSubmission xmlns="http://www.sec.gov/edgar/thirteenffiler" xmlns:com="http://www.sec.gov/edgar/common"><headerData><submissionType>%s</submissionType>'
             '<filerInfo><periodOfReport>%s</periodOfReport></filerInfo></headerData><formData><coverPage><reportCalendarOrQuarter>%s</reportCalendarOrQuarter>%s<filingManager><name>%s</name>'
             '<address><com:street1>1 Main St</com:street1><com:city>Springfield</com:city></address></filingManager><reportType>%s</reportType><form13FFileNumber>028-00001</form13FFileNumber></coverPage>'
             '<signatureBlock><name>A Signer</name></signatureBlock><summaryPage><tableEntryTotal>%d</tableEntryTotal></summaryPage></formData></edgarSubmission>') % (
        form, "%s-%s-%s" % (period[5:7], period[8:10], period[:4]), "%s-%s-%s" % (period[5:7], period[8:10], period[:4]), amend_xml, name, report, len(rows))
    text = "<SEC-DOCUMENT>%s.txt : %s\n<SEC-HEADER>%s.hdr.sgml : %s\n<ACCEPTANCE-DATETIME>%s161500\nACCESSION NUMBER:\t\t%s\nCONFORMED SUBMISSION TYPE:\t%s\nPUBLIC DOCUMENT COUNT:\t\t2\n" % (
        acc, filed.replace("-", ""), acc, filed.replace("-", ""), filed.replace("-", ""), acc, form)
    text += "CONFORMED PERIOD OF REPORT:\t%s\nFILED AS OF DATE:\t\t%s\nEFFECTIVENESS DATE:\t\t%s\n\nFILER:\n\n\tCOMPANY DATA:\t\n\t\tCOMPANY CONFORMED NAME:\t\t\t%s\n\t\tCENTRAL INDEX KEY:\t\t\t0000001234\n</SEC-HEADER>\n" % (
        period.replace("-", ""), filed.replace("-", ""), filed.replace("-", ""), name.upper())
    text += "<DOCUMENT>\n<TYPE>%s\n<SEQUENCE>1\n<FILENAME>primary_doc.xml\n<TEXT>\n<XML>\n%s\n</XML>\n</TEXT>\n</DOCUMENT>\n" % (form, cover)
    if table:
        text += "<DOCUMENT>\n<TYPE>INFORMATION TABLE\n<SEQUENCE>2\n<FILENAME>infotable.xml\n<TEXT>\n<XML>\n%s\n</XML>\n</TEXT>\n</DOCUMENT>\n" % info_table(rows, prefix)
    return text + "</SEC-DOCUMENT>\n"


ROWS = [("ALPHA INC", "COM", ID_A, "5000000", "100000", "SH", ""), ("BETA &amp; SONS CORP", "CL A", ID_B, "250000", "5000", "SH", "Put"), ("GAMMA TR", "NOTE 1.5% 2030", ID_C, "990000", "1000000", "PRN", "")]
ACC = "0000001234-26-000777"
PATH = "edgar/data/1234/%s.txt" % ACC


def test_the_form_index_lists_holdings_reports_and_only_them():
    idx = ("Form Type   Company Name                                                  CIK         Date Filed  File Name\n" + "-" * 120 + "\n"
           "13F-HR      ALPHA CAPITAL MANAGEMENT LLC                                  1234        2026-11-13  edgar/data/1234/0000001234-26-000777.txt\n"
           "13F-HR      OLD FILER & CO                                                99          2026-08-14  edgar/data/99/0000000099-26-000001.txt\n"
           "13F-HR/A    BETA 13F PARTNERS, L.P.                                       777888      2026-11-20  edgar/data/777888/0000777888-26-000002.txt\n"
           "13F-NT      GAMMA NOTICE FILER                                            555         2026-11-12  edgar/data/555/0000000555-26-000003.txt\n"
           "13FCONP     SOMEONE                                                       556         2026-11-12  edgar/data/556/0000000556-26-000004.txt\n"
           "4           AN INSIDER                                                    557         2026-11-12  edgar/data/557/0000000557-26-000005.txt\n")
    got = P.form_index(idx, since="2026-09-01")
    assert got == [("13F-HR", 1234, "2026-11-13", "edgar/data/1234/0000001234-26-000777.txt"), ("13F-HR/A", 777888, "2026-11-20", "edgar/data/777888/0000777888-26-000002.txt")], got
    assert len(P.form_index(idx)) == 3 and P.accession_of(got[0][3]) == ACC


def test_a_filing_is_read_into_the_data_sets_columns():
    f = P.parse_filing(submission(ACC, "13F-HR", "2026-09-30", "2026-11-13", "Alpha Capital Management LLC", ROWS), "13F-HR", 1234, "2026-11-13", PATH)
    assert f["sub"] == [ACC, "2026-11-13", "13F-HR", "1234", "2026-09-30"] and f["period"] == "2026-09-30" and f["n"] == 3
    assert f["cover"] == [ACC, "2026-09-30", "N", "", "", "Alpha Capital Management LLC", "13F HOLDINGS REPORT", "028-00001"], f["cover"]
    a, b, c = f["info"]
    assert a == [ACC, ACC + "-1", "ALPHA INC", "COM", ID_A, "5000000", "100000", "SH", "", "SOLE", "100000", "0", "0"], a
    assert b[2] == "BETA & SONS CORP" and b[3] == "CL A" and b[8] == "Put" and c[7] == "PRN" and c[3] == "NOTE 1.5% 2030", (b, c)
    assert len(P.SUB_COLS) == len(f["sub"]) and len(P.COVER_COLS) == len(f["cover"]) and len(P.INFO_COLS) == len(a)
    assert "Alpha Capital Management LLC" == f["name"], "the manager's name is the filing manager's, not the signer's or the street's"


def test_an_amendment_says_what_kind_and_a_prefixed_table_reads_the_same():
    f = P.parse_filing(submission(ACC, "13F-HR/A", "2026-09-30", "2026-11-20", "Alpha Capital Management LLC", ROWS[:1], amend="NEW HOLDINGS", prefix="ns1"), "13F-HR/A", 1234, "2026-11-20", PATH)
    assert f["sub"][2] == "13F-HR/A" and f["cover"][2:5] == ["Y", "1", "NEW HOLDINGS"] and f["n"] == 1 and f["info"][0][4] == ID_A
    g = P.parse_filing(submission(ACC, "13F-HR/A", "2026-09-30", "2026-11-20", "Alpha", ROWS, amend="RESTATEMENT"), "13F-HR/A", 1234, "2026-11-20", PATH)
    assert g["cover"][4] == "RESTATEMENT" and g["amend"] == "Y"


def test_a_table_the_xml_reader_refuses_is_still_read():
    text = submission(ACC, "13F-HR", "2026-09-30", "2026-11-13", "Alpha", ROWS).replace("<nameOfIssuer>ALPHA INC</nameOfIssuer>", "<nameOfIssuer>ALPHA & CO \x0b INC</nameOfIssuer>")
    f = P.parse_filing(text, "13F-HR", 1234, "2026-11-13", PATH)
    assert f["n"] == 3 and f["info"][0][2] == "ALPHA & CO INC" and f["info"][1][2] == "BETA & SONS CORP" and f["info"][2][6] == "1000000", f["info"]


def test_a_filing_with_no_holdings_and_a_file_that_is_not_one():
    f = P.parse_filing(submission(ACC, "13F-HR", "2026-09-30", "2026-11-13", "Alpha", [], table=False), "13F-HR", 1234, "2026-11-13", PATH)
    assert f["n"] == 0 and f["info"] == [] and f["sub"][4] == "2026-09-30", "a report of nothing is a report: its cover is kept"
    for bad, why in (("<html>Request Rate Threshold Exceeded</html>", "not a submission file"), (submission("0000009999-26-000001", "13F-HR", "2026-09-30", "2026-11-13", "X", ROWS), "another filing's")):
        try:
            P.parse_filing(bad, "13F-HR", 1234, "2026-11-13", PATH)
            raise AssertionError("read a file that is not this filing")
        except P.NotHandled as exc:
            assert why in str(exc), exc


def test_figures_and_text_are_kept_as_filed_and_fit_a_tab_separated_line():
    rows = [("TAB\tAND\nNEWLINE  CORP", "COM", "00000a10 5", "1,234,567", " 1000 ", "sh", "call"), ("NO NUMBER", "COM", ID_B, "n/a", "", "SH", "")]
    f = P.parse_filing(submission(ACC, "13F-HR", "2026-09-30", "2026-11-13", "Alpha", rows), "13F-HR", 1234, "2026-11-13", PATH)
    a, b = f["info"]
    assert a[2] == "TAB AND NEWLINE CORP" and a[4] == ID_A and a[5] == "1234567" and a[6] == "1000" and a[7] == "SH" and a[8] == "Call", a
    assert b[5] == "" and b[6] == "", "what is not a number is left empty, not guessed"
    short = P.parse_filing(submission(ACC, "13F-HR", "2026-09-30", "2026-11-13", "Alpha", [("SHORT ID CO", "COM", "1234567", "10", "1", "SH", "")]), "13F-HR", 1234, "2026-11-13", PATH)
    assert short["info"][0][4] == "1234567", "an identifier is kept as filed: no digit is added to it"
    text = P.tsv([f["sub"]]) + P.tsv(f["info"])
    assert text.count("\n") == 3 and all(line.count("\t") in (4, 12) for line in text.strip().split("\n"))


def test_the_institutions_engine_reads_a_harvest_as_it_reads_the_secs_own_file():
    sys.path.insert(0, os.path.join(HERE, "..", "..", "justhodl-institutions", "source"))
    import inst_build as B
    filings = [P.parse_filing(submission("0000001234-26-00000%d" % i, "13F-HR", "2026-09-30", "2026-11-1%d" % i, "Manager %d" % i, ROWS), "13F-HR", 1000 + i, "2026-11-1%d" % i, "edgar/data/%d/0000001234-26-00000%d.txt" % (1000 + i, i))
               for i in range(1, 4)]
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as zf:
        zf.writestr("SUBMISSION.tsv", "\t".join(P.SUB_COLS) + "\n" + P.tsv([f["sub"] for f in filings]))
        zf.writestr("COVERPAGE.tsv", "\t".join(P.COVER_COLS) + "\n" + P.tsv([f["cover"] for f in filings]))
        zf.writestr("INFOTABLE.tsv", "\t".join(P.INFO_COLS) + "\n" + "".join(P.tsv(f["info"]) for f in filings))
    zf = zipfile.ZipFile(io.BytesIO(buf.getvalue()))
    subs = B.filings_of(zf)
    assert [(s[1], s[2], s[3], s[4]) for s in subs] == [(1001, "2026-11-11", "13F-HR", "2026-09-30"), (1002, "2026-11-12", "13F-HR", "2026-09-30"), (1003, "2026-11-13", "13F-HR", "2026-09-30")], subs
    db = B.open_db(":memory:")
    got = B.load_window(db, zf, "harvest-2026-09-01.zip", {"2026-09-30"})
    assert got["filings"] == 3 and got["rows"] == 9 and got["rows_without_identifier"] == 0, got
    assert db.execute("SELECT COUNT(*), SUM(value), SUM(shares) FROM info WHERE cusip=?", (ID_A,)).fetchone() == (3, 15000000.0, 300000.0)
    assert db.execute("SELECT name, report, amend FROM cover ORDER BY acc").fetchone() == ("Manager 1", "13F HOLDINGS REPORT", "N")
    assert db.execute("SELECT putcall, kind FROM info WHERE cusip=? LIMIT 1", (ID_B,)).fetchone() == ("Put", "SH")
    again = B.load_window(db, zf, "another window with the same filings", {"2026-09-30"})
    assert again["filings"] == 0 and again["rows"] == 0, "a filing in two windows is counted once"


if __name__ == "__main__":
    tests = [v for k, v in sorted(globals().items()) if k.startswith("test_")]
    for t in tests:
        t()
    print("%d tests passed" % len(tests))
